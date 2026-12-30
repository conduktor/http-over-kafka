package gateway

import (
	"container/list"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultAsyncCacheSize = 262144
	defaultAsyncCacheTTL  = time.Hour
	asyncRequestsPrefix   = "/_hok/requests/"

	asyncStatusTopic      = "http.async-status"
	typeAsyncStatus       = "async-status.v1"
	signDomainAsyncStatus = "http-over-kafka/async-status/v1"
	asyncCatchUpTimeout   = 30 * time.Second
)

func asyncStatusTopicDef() kafkaenv.Topic {
	policy := "compact,delete"
	retention := "86400000"
	maxBytes := strconv.Itoa(kafkaenv.MaxMessageBytes)
	return kafkaenv.Topic{
		Name:       asyncStatusTopic,
		Partitions: 1,
		Configs: map[string]*string{
			"cleanup.policy":    &policy,
			"retention.ms":      &retention,
			"max.message.bytes": &maxBytes,
		},
	}
}

// AsyncStatus is the JSON body returned on 202 Accepted and by
// GET /_hok/requests/{requestId}.
type AsyncStatus struct {
	RequestID   string       `json:"requestId"`
	Status      string       `json:"status"` // "accepted" or "completed"
	Service     string       `json:"service"`
	OperationID string       `json:"operationId"`
	ExpiresAt   string       `json:"expiresAt,omitempty"`
	HTTPStatus  int          `json:"httpStatus,omitempty"`
	Outcome     wire.Outcome `json:"outcome,omitempty"`
	Fault       wire.Fault   `json:"fault,omitempty"`
}

type asyncStatusRecord struct {
	V                 int         `json:"v"`
	CallerApp         string      `json:"callerApp"`
	Status            AsyncStatus `json:"status"`
	CallbackURL       string      `json:"callbackUrl,omitempty"`
	CallbackSecretRef string      `json:"callbackSecretRef,omitempty"`
	UpdatedAt         time.Time   `json:"updatedAt"`
	Origin            string      `json:"origin,omitempty"`
}

type asyncEntry struct {
	callerApp         string
	status            AsyncStatus
	callbackURL       string
	callbackSecretRef string
	evictAt           time.Time
}

type asyncCache struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	lru     *list.List // front = most recent; Value is *asyncItem
	byID    map[string]*list.Element
	evicted atomic.Int64
}

type asyncItem struct {
	id    string
	entry asyncEntry
}

func newAsyncCache(maxSize int, ttl time.Duration) *asyncCache {
	if maxSize <= 0 {
		maxSize = defaultAsyncCacheSize
	}
	if ttl <= 0 {
		ttl = defaultAsyncCacheTTL
	}
	return &asyncCache{
		maxSize: maxSize,
		ttl:     ttl,
		lru:     list.New(),
		byID:    make(map[string]*list.Element),
	}
}

func (c *asyncCache) recordAccepted(callerApp string, st AsyncStatus, cbURL, cbSecretRef string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	if el, exists := c.byID[st.RequestID]; exists {
		it := el.Value.(*asyncItem)
		if it.entry.status.Status == "completed" {
			return
		}
		it.entry = asyncEntry{
			callerApp:         callerApp,
			status:            st,
			callbackURL:       cbURL,
			callbackSecretRef: cbSecretRef,
			evictAt:           now.Add(c.ttl),
		}
		c.lru.MoveToFront(el)
		return
	}
	if c.lru.Len() >= c.maxSize {
		c.evictOneLocked(now)
	}
	el := c.lru.PushFront(&asyncItem{
		id: st.RequestID,
		entry: asyncEntry{
			callerApp:         callerApp,
			status:            st,
			callbackURL:       cbURL,
			callbackSecretRef: cbSecretRef,
			evictAt:           now.Add(c.ttl),
		},
	})
	c.byID[st.RequestID] = el
}

func (c *asyncCache) applyReplicated(ar asyncStatusRecord, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	updatedAt := ar.UpdatedAt
	if updatedAt.IsZero() || updatedAt.After(now) {
		updatedAt = now
	}
	evictAt := updatedAt.Add(c.ttl)
	c.pruneExpiredLocked(now)

	if el, exists := c.byID[ar.Status.RequestID]; exists {
		it := el.Value.(*asyncItem)
		// Never overwrite a "completed" status with an older "accepted" record.
		if it.entry.status.Status == "completed" || ar.Status.Status == "accepted" {
			return
		}
		if now.After(evictAt) {
			c.removeElementLocked(el)
			return
		}
		it.entry.callerApp = ar.CallerApp
		it.entry.status = ar.Status
		if ar.CallbackURL != "" {
			it.entry.callbackURL = ar.CallbackURL
		}
		if ar.CallbackSecretRef != "" {
			it.entry.callbackSecretRef = ar.CallbackSecretRef
		}
		it.entry.evictAt = evictAt
		c.lru.MoveToFront(el)
		return
	}

	if now.After(evictAt) {
		return
	}
	if c.lru.Len() >= c.maxSize {
		c.evictOneLocked(now)
	}
	el := c.lru.PushFront(&asyncItem{
		id: ar.Status.RequestID,
		entry: asyncEntry{
			callerApp:         ar.CallerApp,
			status:            ar.Status,
			callbackURL:       ar.CallbackURL,
			callbackSecretRef: ar.CallbackSecretRef,
			evictAt:           evictAt,
		},
	})
	c.byID[ar.Status.RequestID] = el
}

func (c *asyncCache) delete(requestID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.byID[requestID]; ok {
		c.removeElementLocked(el)
	}
}

func (c *asyncCache) serviceOf(requestID string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[requestID]
	if !ok {
		return "", false
	}
	return el.Value.(*asyncItem).entry.status.Service, true
}

func (c *asyncCache) pendingServiceOf(requestID string, now time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[requestID]
	if !ok {
		return "", false
	}
	it := el.Value.(*asyncItem)
	if now.After(it.entry.evictAt) {
		c.removeElementLocked(el)
		return "", false
	}
	if it.entry.status.Status != "accepted" {
		return "", false
	}
	return it.entry.status.Service, true
}

func (c *asyncCache) hasAnyAccepted(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	for el := c.lru.Front(); el != nil; el = el.Next() {
		if el.Value.(*asyncItem).entry.status.Status == "accepted" {
			return true
		}
	}
	return false
}

func (c *asyncCache) complete(resp wire.Response, now time.Time) (entry asyncEntry, transitioned bool, matched bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[resp.RequestID]
	if !ok {
		return asyncEntry{}, false, false
	}
	it := el.Value.(*asyncItem)
	if now.After(it.entry.evictAt) {
		c.removeElementLocked(el)
		return asyncEntry{}, false, false
	}
	if it.entry.status.Status == "completed" {
		return it.entry, false, true
	}
	it.entry.status.Status = "completed"
	it.entry.status.HTTPStatus = resp.Status
	it.entry.status.Outcome = wire.OutcomeOf(resp)
	it.entry.status.Fault = resp.Fault
	it.entry.evictAt = now.Add(c.ttl)
	c.lru.MoveToFront(el)
	return it.entry, true, true
}

func (c *asyncCache) get(requestID string, now time.Time) (asyncEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[requestID]
	if !ok {
		return asyncEntry{}, false
	}
	it := el.Value.(*asyncItem)
	if now.After(it.entry.evictAt) {
		c.removeElementLocked(el)
		return asyncEntry{}, false
	}
	c.lru.MoveToFront(el)
	return it.entry, true
}

func (c *asyncCache) pruneExpiredLocked(now time.Time) {
	for back := c.lru.Back(); back != nil; {
		prev := back.Prev()
		if now.After(back.Value.(*asyncItem).entry.evictAt) {
			c.removeElementLocked(back)
		}
		back = prev
	}
}

func (c *asyncCache) evictOneLocked(now time.Time) {
	// Prefer evicting an older "completed" entry before an in-flight "accepted" entry.
	for el := c.lru.Back(); el != nil; el = el.Prev() {
		it := el.Value.(*asyncItem)
		if it.entry.status.Status == "completed" {
			if now.Before(it.entry.evictAt) {
				c.evicted.Add(1)
			}
			c.removeElementLocked(el)
			return
		}
	}
	if back := c.lru.Back(); back != nil {
		it := back.Value.(*asyncItem)
		if now.Before(it.entry.evictAt) {
			c.evicted.Add(1)
		}
		c.removeElementLocked(back)
	}
}

func (c *asyncCache) removeElementLocked(el *list.Element) {
	it := c.lru.Remove(el).(*asyncItem)
	delete(c.byID, it.id)
}

// AsyncCacheEvictions counts live in-memory async status entries evicted by
// LRU capacity; evicted entries remain queryable via http.async-status within TTL.
func (g *Gateway) AsyncCacheEvictions() int64 { return g.asyncStatuses.evicted.Load() }

func (g *Gateway) encodeAsyncStatus(ar asyncStatusRecord) (*kgo.Record, error) {
	value, err := json.Marshal(ar)
	if err != nil {
		return nil, err
	}
	sig := g.cfg.Signer.Sign(signDomainAsyncStatus, value)
	sigB64 := make([]byte, base64.StdEncoding.EncodedLen(len(sig)))
	base64.StdEncoding.Encode(sigB64, sig)
	return &kgo.Record{
		Topic: asyncStatusTopic,
		Key:   []byte(ar.Status.RequestID),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: wire.HeaderType, Value: []byte(typeAsyncStatus)},
			{Key: wire.HeaderKeyID, Value: []byte(g.cfg.Signer.KeyID())},
			{Key: wire.HeaderSig, Value: sigB64},
		},
	}, nil
}

func (g *Gateway) verifyAsyncStatusSignature(kid string, msg, sig []byte, service string) error {
	selfErr := g.cfg.Signer.Self().Verify(kid, signDomainAsyncStatus, msg, sig)
	if selfErr == nil {
		return nil
	}
	if g.cfg.TrustedGatewayKeys.IsZero() {
		return selfErr
	}
	if service == "" {
		return g.cfg.TrustedGatewayKeys.AnyService().Verify(kid, signDomainAsyncStatus, msg, sig)
	}
	return g.cfg.TrustedGatewayKeys.ForService(service).Verify(kid, signDomainAsyncStatus, msg, sig)
}

func (g *Gateway) decodeAsyncStatus(rec *kgo.Record) (asyncStatusRecord, error) {
	if rec.Topic != asyncStatusTopic {
		return asyncStatusRecord{}, fmt.Errorf("unexpected topic %q", rec.Topic)
	}
	var kid, sigB64 string
	for _, h := range rec.Headers {
		switch h.Key {
		case wire.HeaderKeyID:
			kid = string(h.Value)
		case wire.HeaderSig:
			sigB64 = string(h.Value)
		}
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || len(sig) == 0 {
		return asyncStatusRecord{}, errors.New("missing or malformed signature")
	}
	if err := g.verifyAsyncStatusSignature(kid, rec.Value, sig, ""); err != nil {
		return asyncStatusRecord{}, err
	}
	var ar asyncStatusRecord
	if err := json.Unmarshal(rec.Value, &ar); err != nil {
		return asyncStatusRecord{}, err
	}
	if ar.V != 1 || ar.CallerApp == "" || ar.Status.RequestID == "" || ar.Status.Service == "" {
		return asyncStatusRecord{}, errors.New("invalid async status payload")
	}
	if string(rec.Key) != ar.Status.RequestID {
		return asyncStatusRecord{}, errors.New("record key does not match requestId")
	}
	if ar.Status.Status != "accepted" && ar.Status.Status != "completed" {
		return asyncStatusRecord{}, fmt.Errorf("invalid async status %q", ar.Status.Status)
	}
	if err := g.verifyAsyncStatusSignature(kid, rec.Value, sig, ar.Status.Service); err != nil {
		return asyncStatusRecord{}, err
	}
	return ar, nil
}

func (g *Gateway) applyAsyncStatusRecord(rec *kgo.Record, skipOrigin string, now time.Time) {
	// Ignore status records belonging to other services sharing the Kafka
	// cluster before verifying service-scoped keys; records claiming a service
	// hosted by this gateway must pass full Ed25519 signature verification.
	var peek struct {
		Status struct {
			Service string `json:"service"`
		} `json:"status"`
	}
	if json.Unmarshal(rec.Value, &peek) == nil && peek.Status.Service != "" {
		if _, serves := g.lookupService(peek.Status.Service); !serves {
			return
		}
	}
	ar, err := g.decodeAsyncStatus(rec)
	if err != nil {
		g.log.Error("async status record not authentic or invalid, dropped",
			"key", string(rec.Key), "offset", rec.Offset, "err", err)
		return
	}
	if skipOrigin != "" && ar.Origin == skipOrigin {
		return
	}
	g.asyncStatuses.applyReplicated(ar, now)
}

func (g *Gateway) resetAsyncAppliedOffset() {
	g.asyncProgressMu.Lock()
	g.asyncAppliedOffset.Store(0)
	g.asyncProgressMu.Unlock()
}

func (g *Gateway) setAsyncAppliedOffset(off int64) {
	g.asyncProgressMu.Lock()
	if off > g.asyncAppliedOffset.Load() {
		g.asyncAppliedOffset.Store(off)
		g.asyncProgressCond.Broadcast()
	}
	g.asyncProgressMu.Unlock()
}

func (g *Gateway) wakeAsyncWaiters() {
	g.asyncProgressMu.Lock()
	g.asyncProgressCond.Broadcast()
	g.asyncProgressMu.Unlock()
}

func (g *Gateway) waitAsyncCatchUp(ctx context.Context) {
	producer := g.producer.Load()
	if producer == nil {
		return
	}
	waitBound := min(g.cfg.Timeout, 2*time.Second)
	wctx, cancel := context.WithTimeout(ctx, waitBound)
	defer cancel()

	ends, err := kadm.NewClient(producer).ListEndOffsets(wctx, asyncStatusTopic)
	if err != nil {
		return
	}
	o, ok := ends.Lookup(asyncStatusTopic, 0)
	if !ok || o.Err != nil {
		return
	}
	target := o.Offset
	if g.asyncAppliedOffset.Load() >= target {
		return
	}

	stopWake := context.AfterFunc(wctx, g.wakeAsyncWaiters)
	defer stopWake()

	g.asyncProgressMu.Lock()
	for g.asyncAppliedOffset.Load() < target && wctx.Err() == nil && g.KafkaConnected() {
		g.asyncProgressCond.Wait()
	}
	g.asyncProgressMu.Unlock()
}

func (g *Gateway) catchUpAsyncStatus(ctx context.Context, asyncConsumer *kgo.Client, startOffset, endOffset int64) error {
	if startOffset >= endOffset {
		g.setAsyncAppliedOffset(endOffset)
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, asyncCatchUpTimeout)
	defer cancel()

	pos := startOffset
	for pos < endOffset {
		fs := asyncConsumer.PollFetches(cctx)
		if err := cctx.Err(); err != nil {
			return fmt.Errorf("async status catch-up at %d/%d: %w", pos, endOffset, err)
		}
		var fetchErr error
		fs.EachError(func(_ string, _ int32, err error) {
			if fetchErr == nil {
				fetchErr = err
			}
		})
		if fetchErr != nil {
			return fmt.Errorf("async status catch-up fetch: %w", fetchErr)
		}
		now := time.Now()
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.LogStartOffset > pos {
				pos = fp.LogStartOffset
			}
			for _, rec := range fp.Records {
				if !rec.Attrs.IsControl() {
					g.applyAsyncStatusRecord(rec, "", now)
				}
				if rec.Offset+1 > pos {
					pos = rec.Offset + 1
				}
			}
		})
	}
	g.setAsyncAppliedOffset(max(pos, endOffset))
	return nil
}

func (g *Gateway) scanReplyTopicForAsync(ctx context.Context, producer *kgo.Client, replyTopic string, startOffset, endOffset int64, runID string) error {
	if startOffset >= endOffset || !g.asyncStatuses.hasAnyAccepted(time.Now()) {
		return nil
	}
	sctx, cancel := context.WithTimeout(ctx, asyncCatchUpTimeout)
	defer cancel()

	scanner, err := kgo.NewClient(kafkaenv.ClientOpts(g.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			replyTopic: {0: kgo.NewOffset().At(startOffset)},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return err
	}
	defer scanner.Close()

	var completedRecs []*kgo.Record
	pos := startOffset
	for pos < endOffset {
		fs := scanner.PollFetches(sctx)
		if err := sctx.Err(); err != nil {
			return fmt.Errorf("reply history scan at %d/%d: %w", pos, endOffset, err)
		}
		var fetchErr error
		fs.EachError(func(_ string, _ int32, err error) {
			if fetchErr == nil {
				fetchErr = err
			}
		})
		if fetchErr != nil {
			return fmt.Errorf("reply history scan fetch: %w", fetchErr)
		}
		now := time.Now()
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.LogStartOffset > pos {
				pos = fp.LogStartOffset
			}
			for _, rec := range fp.Records {
				if rec.Offset+1 > pos {
					pos = rec.Offset + 1
				}
				if rec.Offset >= endOffset || rec.Attrs.IsControl() {
					continue
				}
				reqID := string(rec.Key)
				svcName, pending := g.asyncStatuses.pendingServiceOf(reqID, now)
				if !pending {
					continue
				}
				resp, err := wire.DecodeResponseForService(rec, g.cfg.BridgeKeys, svcName)
				if err != nil {
					continue
				}
				entry, transitioned, _ := g.asyncStatuses.complete(resp, now)
				if !transitioned {
					continue
				}
				stRec, err := g.encodeAsyncStatus(asyncStatusRecord{
					V:                 1,
					CallerApp:         entry.callerApp,
					Status:            entry.status,
					CallbackURL:       entry.callbackURL,
					CallbackSecretRef: entry.callbackSecretRef,
					UpdatedAt:         now.UTC(),
					Origin:            runID,
				})
				if err == nil {
					completedRecs = append(completedRecs, stRec)
				}
				g.enqueueAsyncCallback(entry, now)
			}
		})
	}

	if len(completedRecs) > 0 {
		if err := producer.ProduceSync(sctx, completedRecs...).FirstErr(); err != nil {
			return fmt.Errorf("persist recovered async completions: %w", err)
		}
	}
	return nil
}

func (g *Gateway) consumeAsyncStatus(ctx context.Context, asyncConsumer *kgo.Client, runID string) {
	for {
		fs := asyncConsumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fs.EachError(func(t string, p int32, err error) {
			g.log.Error("async status fetch", "topic", t, "partition", p, "err", err)
		})
		now := time.Now()
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.Err != nil {
				return
			}
			advanced := int64(-1)
			if fp.LogStartOffset > g.asyncAppliedOffset.Load() {
				advanced = fp.LogStartOffset
			}
			for _, rec := range fp.Records {
				if !rec.Attrs.IsControl() {
					g.applyAsyncStatusRecord(rec, runID, now)
				}
				if rec.Offset+1 > advanced {
					advanced = rec.Offset + 1
				}
			}
			if advanced > g.asyncAppliedOffset.Load() {
				g.setAsyncAppliedOffset(advanced)
			}
		})
	}
}

func (g *Gateway) publishAsyncStatus(producer *kgo.Client, entry asyncEntry, now time.Time, runID string) {
	rec, err := g.encodeAsyncStatus(asyncStatusRecord{
		V:                 1,
		CallerApp:         entry.callerApp,
		Status:            entry.status,
		CallbackURL:       entry.callbackURL,
		CallbackSecretRef: entry.callbackSecretRef,
		UpdatedAt:         now.UTC(),
		Origin:            runID,
	})
	if err != nil {
		g.log.Error("async status encode failed", "requestId", entry.status.RequestID, "err", err)
		return
	}
	pctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	producer.Produce(pctx, rec, func(_ *kgo.Record, err error) {
		cancel()
		if err != nil {
			g.log.Warn("async status completion produce failed", "requestId", entry.status.RequestID, "err", err)
		}
	})
}

func (g *Gateway) mutateAsync(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller) {
	start := time.Now()
	log := g.log.With("requestId", requestID, "operation", match.Operation.ID)
	producer := g.producer.Load()
	if producer == nil {
		w.Header().Set("Retry-After", "1")
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable: the operation was not applied", "gateway is not connected to Kafka yet")
		return
	}

	cbURL, cbSecretRef, cbOK := g.resolveAsyncCallback(w, r, requestID, match.Operation)
	if !cbOK {
		return
	}

	cmd, cmdRec, ok := g.buildSignedCommand(w, r, requestID, svc, match, caller, start)
	if !ok {
		return
	}

	st := AsyncStatus{
		RequestID:   requestID,
		Status:      "accepted",
		Service:     cmd.Service,
		OperationID: match.Operation.ID,
		ExpiresAt:   cmd.ExpiresAt.UTC().Format(time.RFC3339),
	}
	acceptedStatusRec, err := g.encodeAsyncStatus(asyncStatusRecord{
		V:                 1,
		CallerApp:         caller.Application,
		Status:            st,
		CallbackURL:       cbURL,
		CallbackSecretRef: cbSecretRef,
		UpdatedAt:         cmd.IssuedAt,
		Origin:            g.currentRunID(),
	})
	if err != nil {
		log.Error("async status encode failed", "err", err)
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable: the operation was not applied", "async status could not be encoded")
		return
	}

	// Record before ProduceSync so a fast bridge reply on the reply topic
	// cannot arrive before the status entry exists.
	g.asyncStatuses.recordAccepted(caller.Application, st, cbURL, cbSecretRef, start)

	type asyncProduceOutcome struct {
		cmdErr    error
		statusErr error
	}
	deadline := cmd.Deadline
	produced := make(chan asyncProduceOutcome, 1)
	go func() { //nolint:gosec // G118: D4 async command produce outlives caller disconnect up to command deadline
		pctx, cancel := context.WithDeadline(context.WithoutCancel(r.Context()), deadline)
		defer cancel()
		results := producer.ProduceSync(pctx, cmdRec, acceptedStatusRec)
		var out asyncProduceOutcome
		for _, pr := range results {
			switch pr.Record {
			case cmdRec:
				out.cmdErr = pr.Err
			case acceptedStatusRec:
				out.statusErr = pr.Err
			}
		}
		if out.cmdErr != nil {
			g.asyncStatuses.delete(requestID)
		} else if out.statusErr != nil {
			// cmdRec committed (e.g. an already in-flight batch flushed when a
			// paused broker resumed after deadline): persist the status record
			// under a fresh context so sibling replicas and restarts see it.
			sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
			out.statusErr = producer.ProduceSync(sctx, acceptedStatusRec).FirstErr()
			scancel()
		}
		produced <- out
	}()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case out := <-produced:
		if out.cmdErr != nil {
			if errors.Is(out.cmdErr, kerr.MessageTooLarge) {
				log.Warn("async command rejected by broker max.message.bytes", "err", out.cmdErr)
				writeProblem(w, requestID, http.StatusRequestEntityTooLarge, ProblemPayloadTooLarge,
					"Payload too large: the operation was not applied",
					"the signed command record exceeds the Kafka topic max.message.bytes limit")
				return
			}
			log.Warn("async command produce failed", "err", out.cmdErr)
			writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
				"Transport unavailable: the operation was not applied", "the command could not be published; it is safe to retry")
			return
		}
		if out.statusErr != nil {
			log.Warn("async status produce failed after command publish", "err", out.statusErr)
			detail := "async status could not be persisted; the operation may still be applied until " + cmd.ExpiresAt.Format(time.RFC3339)
			if cmd.IdempotencyKey != "" {
				detail += "; retry with the same Idempotency-Key to get its outcome"
			}
			writeProblem(w, requestID, http.StatusGatewayTimeout, wire.ProblemTypeTimeout,
				"Gateway timeout: the operation may still be applied", detail)
			return
		}
	case <-timer.C:
		detail := fmt.Sprintf("command submission did not complete within %s; the operation may still be applied until %s", g.cfg.Timeout, cmd.ExpiresAt.Format(time.RFC3339))
		if cmd.IdempotencyKey != "" {
			detail += "; retry with the same Idempotency-Key to get its outcome"
		}
		writeProblem(w, requestID, http.StatusGatewayTimeout, wire.ProblemTypeTimeout,
			"Gateway timeout: the operation may still be applied", detail)
		return
	case <-r.Context().Done():
		log.Info("caller left before async submission completed; the command may still be published")
		return
	}

	body, err := json.Marshal(st)
	if err != nil {
		panic(err)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(wire.RequestIDHeader, requestID)
	h.Set("Location", asyncRequestsPrefix+requestID)
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write(body)
}

func (g *Gateway) serveAsyncStatus(w http.ResponseWriter, r *http.Request, requestID string) {
	caller, err := g.cfg.Auth.Authenticate(r)
	if err != nil {
		var ae *authError
		errors.As(err, &ae)
		w.Header().Set("WWW-Authenticate", ae.challenge())
		writeProblem(w, requestID, http.StatusUnauthorized, ProblemUnauthorized, "Unauthorized", ae.detail)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeProblem(w, requestID, http.StatusMethodNotAllowed, ProblemMethodNotAllowed, "Method not allowed",
			r.Method+" is not allowed on async request status")
		return
	}
	targetID, ok := strings.CutPrefix(r.URL.EscapedPath(), asyncRequestsPrefix)
	if !ok || targetID == "" || strings.Contains(targetID, "/") {
		writeProblem(w, requestID, http.StatusNotFound, ProblemNoOperation, "No such request", "async request not found")
		return
	}
	useAsync := g.hasAsync.Load()
	if useAsync && !g.Ready() {
		w.Header().Set("Retry-After", "1")
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable", "async request status store is still restoring from Kafka")
		return
	}
	entry, found := g.asyncStatuses.get(targetID, time.Now())
	if !found && useAsync {
		g.waitAsyncCatchUp(r.Context())
		entry, found = g.asyncStatuses.get(targetID, time.Now())
		if !found && g.asyncStatuses.evicted.Load() > 0 {
			entry, found = g.lookupAsyncStatusFromKafka(r.Context(), targetID)
		}
	}
	if !found || entry.callerApp != caller.Application {
		writeProblem(w, requestID, http.StatusNotFound, ProblemNoOperation, "No such request", "async request not found")
		return
	}
	body, err := json.Marshal(entry.status)
	if err != nil {
		panic(err)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(wire.RequestIDHeader, requestID)
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

// lookupAsyncStatusFromKafka is a bounded fallback used only when the bounded
// in-memory LRU cache has evicted live entries under extreme volume (>maxSize
// active async requests within TTL). It scans http.async-status up to its
// current high watermark for targetID and re-caches the verified record.
func (g *Gateway) lookupAsyncStatusFromKafka(ctx context.Context, targetID string) (asyncEntry, bool) {
	producer := g.producer.Load()
	if producer == nil {
		return asyncEntry{}, false
	}
	qctx, cancel := context.WithTimeout(ctx, min(g.cfg.Timeout, 5*time.Second))
	defer cancel()

	adm := kadm.NewClient(producer)
	starts, err := adm.ListStartOffsets(qctx, asyncStatusTopic)
	if err != nil {
		return asyncEntry{}, false
	}
	ends, err := adm.ListEndOffsets(qctx, asyncStatusTopic)
	if err != nil {
		return asyncEntry{}, false
	}
	so, ok1 := starts.Lookup(asyncStatusTopic, 0)
	eo, ok2 := ends.Lookup(asyncStatusTopic, 0)
	if !ok1 || !ok2 || so.Err != nil || eo.Err != nil || so.Offset >= eo.Offset {
		return asyncEntry{}, false
	}

	cl, err := kgo.NewClient(kafkaenv.ClientOpts(g.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			asyncStatusTopic: {0: kgo.NewOffset().At(so.Offset)},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return asyncEntry{}, false
	}
	defer cl.Close()

	var latest *asyncStatusRecord
	for pos := so.Offset; pos < eo.Offset; {
		fs := cl.PollFetches(qctx)
		if qctx.Err() != nil || fs.Err() != nil {
			break
		}
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.LogStartOffset > pos {
				pos = fp.LogStartOffset
			}
			for _, rec := range fp.Records {
				if rec.Offset+1 > pos {
					pos = rec.Offset + 1
				}
				if rec.Offset >= eo.Offset || rec.Attrs.IsControl() || string(rec.Key) != targetID {
					continue
				}
				ar, err := g.decodeAsyncStatus(rec)
				if err != nil {
					continue
				}
				if _, serves := g.lookupService(ar.Status.Service); !serves {
					continue
				}
				if latest == nil || latest.Status.Status != "completed" || ar.Status.Status == "completed" {
					cp := ar
					latest = &cp
				}
			}
		})
	}
	if latest == nil {
		return asyncEntry{}, false
	}
	now := time.Now()
	updatedAt := latest.UpdatedAt
	if updatedAt.IsZero() || updatedAt.After(now) {
		updatedAt = now
	}
	if now.After(updatedAt.Add(g.asyncStatuses.ttl)) {
		return asyncEntry{}, false
	}
	g.asyncStatuses.applyReplicated(*latest, now)
	return asyncEntry{
		callerApp: latest.CallerApp,
		status:    latest.Status,
		evictAt:   updatedAt.Add(g.asyncStatuses.ttl),
	}, true
}
