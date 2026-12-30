package gateway

import (
	"bytes"
	"cmp"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	gwReadModelRequestsTotal = telemetry.RegisterCounter(
		"hok_gateway_readmodel_requests_total",
		"Materialized read-model GET and HEAD requests handled by the gateway.",
	)
	gwReadModelEntities = telemetry.RegisterGauge(
		"hok_gateway_readmodel_entities",
		"Active entities currently materialized per Kafka event topic.",
	)
	gwReadModelBytes = telemetry.RegisterGauge(
		"hok_gateway_readmodel_bytes",
		"Approximate compressed RAM bytes held per read-model projector topic.",
	)
	gwReadModelEvictionsTotal = telemetry.RegisterCounter(
		"hok_gateway_readmodel_evictions_total",
		"Projected read-model entities evicted due to maxEntities or maxBytes memory bounds.",
	)
	gwReadModelSSEClients = telemetry.RegisterGauge(
		"hok_gateway_readmodel_sse_clients",
		"Active real-time Server-Sent Events subscribers on materialized read-model routes.",
	)
)

const (
	readModelCompressMinBytes = 256
	defaultRefreshInterval    = time.Second
	defaultFetchMaxWait       = 500 * time.Millisecond
)

var (
	projZstdEnc = mustProjZstdEncoder()
	projZstdDec = mustProjZstdDecoder()
)

func mustProjZstdEncoder() *zstd.Encoder {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		panic(err)
	}
	return enc
}

func mustProjZstdDecoder() *zstd.Decoder {
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderMaxMemory(2*uint64(kafkaenv.MaxMessageBytes)),
	)
	if err != nil {
		panic(err)
	}
	return dec
}

type projectedRecord struct {
	data       []byte
	compressed bool
	partition  int32
	offset     int64
	timestamp  time.Time
	ceType     string
}

func newProjectedRecord(raw []byte, partition int32, offset int64, ts time.Time, ceType string) projectedRecord {
	if len(raw) > readModelCompressMinBytes {
		return projectedRecord{
			data:       bytes.Clone(projZstdEnc.EncodeAll(raw, nil)),
			compressed: true,
			partition:  partition,
			offset:     offset,
			timestamp:  ts,
			ceType:     ceType,
		}
	}
	return projectedRecord{
		data:      bytes.Clone(raw),
		partition: partition,
		offset:    offset,
		timestamp: ts,
		ceType:    ceType,
	}
}

func (r projectedRecord) payload() ([]byte, error) {
	if !r.compressed {
		return r.data, nil
	}
	raw, err := projZstdDec.DecodeAll(r.data, nil)
	if err != nil {
		return nil, fmt.Errorf("zstd projection payload: %w", err)
	}
	return raw, nil
}

type partitionProgress struct {
	nextOffset    int64
	initialTarget int64
	stableEnd     int64
	caughtUp      bool
	lagSince      time.Time
	lagTarget     int64
}

func (pp *partitionProgress) updateLag(now time.Time) {
	if pp.nextOffset >= pp.initialTarget {
		pp.caughtUp = true
	}
	if pp.nextOffset >= pp.stableEnd {
		pp.lagSince = time.Time{}
		pp.lagTarget = 0
		return
	}
	if pp.lagSince.IsZero() || pp.nextOffset >= pp.lagTarget {
		pp.lagSince = now
		pp.lagTarget = pp.stableEnd
	}
}

type lruMeta struct {
	key         string
	approxBytes int64
	indexedVals map[string]string
}

type sseEvent struct {
	id        string
	eventType string // "update" or "delete"
	key       string
	ceType    string
	rawJSON   []byte
	fields    map[string]any
}

type sseSubscriber struct {
	collection bool
	targetKey  string
	filters    map[string][]string
	ch         chan sseEvent
}

type topicProjector struct {
	key            string
	topic          string
	brokers        []string
	log            *slog.Logger
	tombstoneTypes map[string]bool
	shallowMerge   bool
	minMaxLag      time.Duration

	mu              sync.RWMutex
	topicID         string
	discovered      bool
	initialCaughtUp bool
	lastPollOK      time.Time
	partitions      map[int32]*partitionProgress
	appliedOffsets  map[int32]int64
	collectionETag  string
	entries         map[string]projectedRecord
	maxEntities     int
	maxBytes        int64
	approxBytes     int64
	lru             *list.List
	lruByKey        map[string]*list.Element
	indexedFields   map[string]bool
	secIndex        map[string]map[string]map[string]struct{} // field -> scalarVal -> set[key]
	subsMu          sync.RWMutex
	subs            map[*sseSubscriber]struct{}
	activeSSE       atomic.Int64
}

func newTopicProjector(key string, rm *apispec.ReadModel, brokers []string, log *slog.Logger, defMaxEntities int, defMaxBytes int64) *topicProjector {
	tomb := map[string]bool{}
	for _, t := range rm.TombstoneOn {
		tomb[t] = true
	}
	maxEnt := defMaxEntities
	if rm.MaxEntities > 0 {
		maxEnt = rm.MaxEntities
	}
	maxB := defMaxBytes
	if rm.MaxBytes > 0 {
		maxB = rm.MaxBytes
	}
	idxFields := map[string]bool{}
	for _, f := range rm.IndexFields {
		idxFields[f] = true
	}
	return &topicProjector{
		key:            key,
		topic:          rm.Topic,
		brokers:        brokers,
		log:            log.With("projectionTopic", rm.Topic, "merge", rm.Merge),
		tombstoneTypes: tomb,
		shallowMerge:   rm.Merge == apispec.MergeShallow,
		partitions:     map[int32]*partitionProgress{},
		appliedOffsets: map[int32]int64{},
		collectionETag: `"proj-col-0"`,
		entries:        map[string]projectedRecord{},
		maxEntities:    maxEnt,
		maxBytes:       maxB,
		lru:            list.New(),
		lruByKey:       map[string]*list.Element{},
		indexedFields:  idxFields,
		secIndex:       map[string]map[string]map[string]struct{}{},
		subs:           map[*sseSubscriber]struct{}{},
	}
}

func (p *topicProjector) registerOp(rm *apispec.ReadModel) {
	p.mu.Lock()
	if rm.MaxLag > 0 && (p.minMaxLag == 0 || rm.MaxLag < p.minMaxLag) {
		p.minMaxLag = rm.MaxLag
	}
	if rm.MaxEntities > 0 && (p.maxEntities == 0 || rm.MaxEntities > p.maxEntities) {
		p.maxEntities = rm.MaxEntities
	}
	if rm.MaxBytes > 0 && (p.maxBytes == 0 || rm.MaxBytes > p.maxBytes) {
		p.maxBytes = rm.MaxBytes
	}
	newFields := false
	for _, f := range rm.IndexFields {
		if !p.indexedFields[f] {
			p.indexedFields[f] = true
			newFields = true
		}
	}
	if newFields && len(p.entries) > 0 {
		p.rebuildSecondaryIndexLocked()
	}
	p.mu.Unlock()
}

func (p *topicProjector) invalidateForRebuild(reason string) {
	p.mu.Lock()
	wasDiscovered := p.discovered
	p.topicID = ""
	p.discovered = false
	p.initialCaughtUp = false
	p.lastPollOK = time.Time{}
	p.partitions = map[int32]*partitionProgress{}
	p.appliedOffsets = map[int32]int64{}
	p.collectionETag = `"proj-col-0"`
	p.entries = map[string]projectedRecord{}
	p.approxBytes = 0
	p.lru.Init()
	p.lruByKey = map[string]*list.Element{}
	p.secIndex = map[string]map[string]map[string]struct{}{}
	p.mu.Unlock()
	if wasDiscovered {
		p.log.Warn("projection source invalidated; clearing view and awaiting rebuild", "reason", reason)
	}
}

func (p *topicProjector) entityCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.entries)
}

func (p *topicProjector) approxMemoryBytes() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.approxBytes
}

func (p *topicProjector) ready() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.discovered && p.initialCaughtUp
}

func (p *topicProjector) markBrokerOK(now time.Time) {
	p.mu.Lock()
	if now.After(p.lastPollOK) {
		p.lastPollOK = now
	}
	p.mu.Unlock()
}

func (p *topicProjector) run(ctx context.Context) {
	p.mu.RLock()
	minLag := p.minMaxLag
	p.mu.RUnlock()
	refreshInterval := defaultRefreshInterval
	fetchMaxWait := defaultFetchMaxWait
	if minLag > 0 {
		cadence := max(minLag/4, 25*time.Millisecond)
		refreshInterval = min(refreshInterval, cadence)
		fetchMaxWait = min(fetchMaxWait, cadence)
	}

	admClient, err := kgo.NewClient(kafkaenv.ClientOpts(p.brokers,
		kgo.MetadataMinAge(50*time.Millisecond),
	)...)
	if err != nil {
		p.log.Error("projection admin client init failed", "err", err)
		return
	}
	defer admClient.Close()
	adm := kadm.NewClient(admClient)

	for ctx.Err() == nil {
		initialConsume, ok := p.discoverLoop(ctx, adm, refreshInterval)
		if !ok {
			return
		}
		if !p.consumeSession(ctx, adm, initialConsume, refreshInterval, fetchMaxWait) {
			return
		}
	}
}

// consumeSession consumes p.topic until ctx ends (returns false) or the source
// topic is deleted or recreated under a new TopicID (invalidates state and
// returns true so run() rediscovers and rebuilds from offset 0).
func (p *topicProjector) consumeSession(
	ctx context.Context,
	adm *kadm.Client,
	initialConsume map[int32]kgo.Offset,
	refreshInterval, fetchMaxWait time.Duration,
) bool {
	sessCtx, cancelSess := context.WithCancel(ctx)
	defer cancelSess()

	consumer, err := kgo.NewClient(kafkaenv.ClientOpts(p.brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{p.topic: initialConsume}),
		// Never project uncommitted or aborted records from transactional derivers.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// Keep control records so trailing transaction COMMIT/ABORT markers at
		// endOffset - 1 advance nextOffset cleanly to LastStableOffset without
		// stalling initial catch-up. Control records are skipped before apply.
		kgo.KeepControlRecords(),
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.MetadataMinAge(50*time.Millisecond),
	)...)
	if err != nil {
		p.log.Error("projection consumer init failed", "err", err)
		return false
	}
	defer consumer.Close()

	checkNow := make(chan struct{}, 1)
	triggerCheck := func() {
		select {
		case checkNow <- struct{}{}:
		default:
		}
	}

	var rebuild atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if p.refreshLoop(sessCtx, adm, consumer, refreshInterval, checkNow) {
			rebuild.Store(true)
			cancelSess()
		}
	}()
	defer wg.Wait()

	for {
		fs := consumer.PollFetches(sessCtx)
		if sessCtx.Err() != nil {
			return rebuild.Load() && ctx.Err() == nil
		}
		now := time.Now()
		var sawFetchErr bool
		var sawTopicLoss bool
		fs.EachError(func(_ string, _ int32, err error) {
			sawFetchErr = true
			if errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
				sawTopicLoss = true
			}
		})
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.Err != nil {
				sawFetchErr = true
				if errors.Is(fp.Err, kerr.UnknownTopicOrPartition) || errors.Is(fp.Err, kerr.UnknownTopicID) {
					sawTopicLoss = true
				}
				return
			}
			p.applyFetchPartition(fp, now)
		})
		if !sawFetchErr {
			p.markBrokerOK(now)
			continue
		}
		if sawTopicLoss {
			triggerCheck()
		}
		// Back off on fetch errors so missing/deleted topics or transient faults
		// never spin tight log loops or falsely refresh lastPollOK.
		select {
		case <-sessCtx.Done():
			return rebuild.Load() && ctx.Err() == nil
		case <-time.After(min(200*time.Millisecond, refreshInterval)):
		}
	}
}

func (p *topicProjector) discoverLoop(ctx context.Context, adm *kadm.Client, maxWait time.Duration) (map[int32]kgo.Offset, bool) {
	maxBackoff := min(500*time.Millisecond, maxWait)
	for backoff := 50 * time.Millisecond; ; backoff = min(backoff*2, maxBackoff) {
		offsets, err := p.discoverOnce(ctx, adm)
		if err == nil {
			return offsets, true
		}
		p.log.Debug("projection waiting for event topic", "err", err, "retryIn", backoff)
		select {
		case <-ctx.Done():
			return nil, false
		case <-time.After(backoff):
		}
	}
}

func (p *topicProjector) discoverOnce(ctx context.Context, adm *kadm.Client) (map[int32]kgo.Offset, error) {
	dctx, cancel := context.WithTimeout(ctx, prepareTimeout)
	defer cancel()

	// D15: the gateway never creates event topics (deriver owns them).
	tds, err := adm.ListTopics(dctx, p.topic)
	if err != nil {
		return nil, err
	}
	td, ok := tds[p.topic]
	if !ok || td.Err != nil || len(td.Partitions) == 0 {
		if ok && td.Err != nil {
			return nil, td.Err
		}
		return nil, fmt.Errorf("topic %s not created yet", p.topic)
	}

	committed, err := adm.ListCommittedOffsets(dctx, p.topic)
	if err != nil {
		return nil, err
	}
	starts, err := adm.ListStartOffsets(dctx, p.topic)
	if err != nil {
		return nil, err
	}

	consume := make(map[int32]kgo.Offset, len(td.Partitions))
	parts := make(map[int32]*partitionProgress, len(td.Partitions))
	now := time.Now()
	allCaughtUp := true
	for partID := range td.Partitions {
		co, ok1 := committed.Lookup(p.topic, partID)
		so, ok2 := starts.Lookup(p.topic, partID)
		if !ok1 || !ok2 || co.Err != nil || so.Err != nil {
			return nil, fmt.Errorf("offsets unavailable for %s[%d]", p.topic, partID)
		}
		caught := so.Offset >= co.Offset
		if !caught {
			allCaughtUp = false
		}
		pp := &partitionProgress{
			nextOffset:    so.Offset,
			initialTarget: co.Offset,
			stableEnd:     co.Offset,
			caughtUp:      caught,
		}
		pp.updateLag(now)
		parts[partID] = pp
		consume[partID] = kgo.NewOffset().At(so.Offset)
	}

	p.mu.Lock()
	p.topicID = td.ID.String()
	p.partitions = parts
	p.appliedOffsets = map[int32]int64{}
	p.collectionETag = `"proj-col-0"`
	p.entries = map[string]projectedRecord{}
	p.discovered = true
	p.initialCaughtUp = allCaughtUp
	p.lastPollOK = now
	p.mu.Unlock()

	p.log.Info("projection discovered event topic", "topicId", td.ID.String(), "partitions", len(parts), "caughtUp", allCaughtUp)
	return consume, nil
}

func (p *topicProjector) refreshLoop(
	ctx context.Context,
	adm *kadm.Client,
	consumer *kgo.Client,
	interval time.Duration,
	checkNow <-chan struct{},
) (rebuild bool) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	check := func() bool {
		rctx, cancel := context.WithTimeout(ctx, prepareTimeout)
		defer cancel()
		tds, err := adm.ListTopics(rctx, p.topic)
		if err != nil {
			// Broker unreachable (e.g. paused): keep serving until maxLag expires.
			return false
		}
		td, ok := tds[p.topic]
		if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) || len(td.Partitions) == 0 {
			p.invalidateForRebuild("source topic deleted")
			return true
		}
		if td.Err != nil {
			return false
		}
		p.mu.RLock()
		wantID := p.topicID
		curPartCount := len(p.partitions)
		p.mu.RUnlock()
		if wantID != "" && td.ID.String() != wantID {
			p.invalidateForRebuild(fmt.Sprintf("source topic recreated (id %s -> %s)", wantID, td.ID.String()))
			return true
		}
		if len(td.Partitions) < curPartCount {
			p.invalidateForRebuild("source topic partition count shrank")
			return true
		}

		committed, err1 := adm.ListCommittedOffsets(rctx, p.topic)
		starts, err2 := adm.ListStartOffsets(rctx, p.topic)
		if err1 != nil || err2 != nil {
			return false
		}
		cMap, ok1 := committed[p.topic]
		sMap, ok2 := starts[p.topic]
		if !ok1 || !ok2 || len(cMap) == 0 {
			return false
		}
		if _, hasTopicErr := cMap[-1]; hasTopicErr {
			return false
		}
		newParts, reset := p.updateWatermarks(cMap, sMap, time.Now())
		if reset {
			p.invalidateForRebuild("source topic offsets regressed")
			return true
		}
		if len(newParts) > 0 {
			consumer.AddConsumePartitions(map[string]map[int32]kgo.Offset{p.topic: newParts})
		}
		return false
	}
	for {
		select {
		case <-ctx.Done():
			return false
		case <-checkNow:
			if check() {
				return true
			}
		case <-ticker.C:
			if check() {
				return true
			}
		}
	}
}

func (p *topicProjector) updateWatermarks(committed, starts map[int32]kadm.ListedOffset, now time.Time) (map[int32]kgo.Offset, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var added map[int32]kgo.Offset
	for partID, co := range committed {
		if partID < 0 || co.Err != nil {
			continue
		}
		so, hasStart := starts[partID]
		startOff := int64(0)
		if hasStart && so.Err == nil {
			startOff = so.Offset
		}
		pp, exists := p.partitions[partID]
		if !exists {
			pp = &partitionProgress{
				nextOffset:    startOff,
				initialTarget: co.Offset,
				stableEnd:     co.Offset,
				caughtUp:      startOff >= co.Offset,
			}
			pp.updateLag(now)
			p.partitions[partID] = pp
			if added == nil {
				added = map[int32]kgo.Offset{}
			}
			added[partID] = kgo.NewOffset().At(startOff)
			continue
		}
		if co.Offset < pp.nextOffset && co.Offset < pp.stableEnd {
			return nil, true
		}
		if startOff > pp.nextOffset {
			pp.nextOffset = startOff
		}
		if co.Offset > pp.stableEnd {
			pp.stableEnd = co.Offset
		}
		pp.updateLag(now)
	}
	if now.After(p.lastPollOK) {
		p.lastPollOK = now
	}
	p.recomputeInitialCatchUpLocked()
	return added, false
}

func entryApproxBytes(key string, rec projectedRecord) int64 {
	return int64(len(key) + len(rec.data) + len(rec.ceType) + 128)
}

func (p *topicProjector) removeIndexForKeyLocked(key string, prevVals map[string]string) {
	for field, val := range prevVals {
		byVal, ok := p.secIndex[field]
		if !ok {
			continue
		}
		set, ok := byVal[val]
		if !ok {
			continue
		}
		delete(set, key)
		if len(set) == 0 {
			delete(byVal, val)
		}
	}
}

func (p *topicProjector) extractIndexedScalarsLocked(raw []byte) (map[string]string, map[string]any) {
	needSubs := p.activeSSE.Load() > 0
	if len(p.indexedFields) == 0 && !needSubs {
		return nil, nil
	}
	fields := decodeTopLevelJSONFields(raw)
	if len(fields) == 0 || len(p.indexedFields) == 0 {
		return nil, fields
	}
	out := make(map[string]string, len(p.indexedFields))
	for f := range p.indexedFields {
		if v, ok := fields[f]; ok {
			if sv, scalar := stringifyJSONScalar(v); scalar {
				out[f] = sv
			}
		}
	}
	return out, fields
}

func (p *topicProjector) rebuildSecondaryIndexLocked() {
	p.secIndex = map[string]map[string]map[string]struct{}{}
	for k, rec := range p.entries {
		raw, err := rec.payload()
		if err != nil {
			continue
		}
		vals, _ := p.extractIndexedScalarsLocked(raw)
		if el, ok := p.lruByKey[k]; ok {
			el.Value.(*lruMeta).indexedVals = vals
		}
		for field, val := range vals {
			byVal, ok := p.secIndex[field]
			if !ok {
				byVal = map[string]map[string]struct{}{}
				p.secIndex[field] = byVal
			}
			set, ok := byVal[val]
			if !ok {
				set = map[string]struct{}{}
				byVal[val] = set
			}
			set[k] = struct{}{}
		}
	}
}

func (p *topicProjector) deleteKeyLocked(key string) {
	if el, ok := p.lruByKey[key]; ok {
		meta := el.Value.(*lruMeta)
		p.approxBytes -= meta.approxBytes
		if p.approxBytes < 0 {
			p.approxBytes = 0
		}
		p.removeIndexForKeyLocked(key, meta.indexedVals)
		p.lru.Remove(el)
		delete(p.lruByKey, key)
	}
	delete(p.entries, key)
}

func (p *topicProjector) evictIfNeededLocked() {
	if p.maxEntities <= 0 && p.maxBytes <= 0 {
		return
	}
	evicted := uint64(0)
	for len(p.entries) > 1 &&
		((p.maxEntities > 0 && len(p.entries) > p.maxEntities) ||
			(p.maxBytes > 0 && p.approxBytes > p.maxBytes)) {
		back := p.lru.Back()
		if back == nil {
			break
		}
		victimKey := back.Value.(*lruMeta).key
		p.deleteKeyLocked(victimKey)
		evicted++
	}
	if evicted > 0 {
		gwReadModelEvictionsTotal.Add(telemetry.Labels{"topic": p.topic}, evicted)
	}
}

func (p *topicProjector) applyFetchPartition(fp kgo.FetchTopicPartition, now time.Time) {
	var notifications []sseEvent

	p.mu.Lock()
	if now.After(p.lastPollOK) {
		p.lastPollOK = now
	}
	pp, ok := p.partitions[fp.Partition]
	if !ok {
		pp = &partitionProgress{}
		p.partitions[fp.Partition] = pp
	}
	if fp.LogStartOffset > pp.nextOffset {
		pp.nextOffset = fp.LogStartOffset
	}
	if fp.LastStableOffset > pp.stableEnd {
		pp.stableEnd = fp.LastStableOffset
	}

	mutated := false
	wantNotify := p.activeSSE.Load() > 0
	for _, rec := range fp.Records {
		if rec.Offset+1 > pp.nextOffset {
			pp.nextOffset = rec.Offset + 1
		}
		if rec.Attrs.IsControl() {
			continue
		}
		changed, ev := p.applyRecordLocked(rec, wantNotify)
		if changed {
			mutated = true
			if wantNotify && ev.eventType != "" {
				notifications = append(notifications, ev)
			}
		}
	}
	if mutated {
		p.collectionETag = computeCollectionETag(len(p.entries), p.appliedOffsets)
	}
	pp.updateLag(now)
	p.recomputeInitialCatchUpLocked()
	p.mu.Unlock()

	if len(notifications) > 0 {
		p.broadcastSSE(notifications)
	}
}

func (p *topicProjector) recomputeInitialCatchUpLocked() {
	if p.initialCaughtUp {
		return
	}
	for _, pp := range p.partitions {
		if !pp.caughtUp {
			return
		}
	}
	p.initialCaughtUp = true
	p.log.Info("projection initial catch-up complete", "entities", len(p.entries))
}

func (p *topicProjector) applyRecordLocked(rec *kgo.Record, buildEvent bool) (bool, sseEvent) {
	if len(rec.Key) == 0 {
		return false, sseEvent{}
	}
	key := string(rec.Key)
	var ceType, ceTime string
	for _, h := range rec.Headers {
		switch h.Key {
		case "ce_type":
			ceType = string(h.Value)
		case "ce_time":
			ceTime = string(h.Value)
		}
	}

	p.appliedOffsets[rec.Partition] = rec.Offset
	evID := strconv.FormatInt(int64(rec.Partition), 10) + ":" + strconv.FormatInt(rec.Offset, 10)

	if len(rec.Value) == 0 || (ceType != "" && p.tombstoneTypes[ceType]) {
		p.deleteKeyLocked(key)
		var ev sseEvent
		if buildEvent {
			ev = sseEvent{id: evID, eventType: "delete", key: key, ceType: ceType}
		}
		return true, ev
	}

	val := stripConfluentJSONWireHeader(rec.Value)
	if p.shallowMerge {
		if prev, exists := p.entries[key]; exists {
			if prevRaw, err := prev.payload(); err == nil {
				val = shallowMergeJSON(prevRaw, val)
			}
		}
	}

	ts := rec.Timestamp
	if ts.IsZero() && ceTime != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, ceTime); err == nil {
			ts = parsed
		}
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	projRec := newProjectedRecord(val, rec.Partition, rec.Offset, ts.UTC(), ceType)
	approx := entryApproxBytes(key, projRec)
	idxVals, parsedFields := p.extractIndexedScalarsLocked(val)

	if el, exists := p.lruByKey[key]; exists {
		meta := el.Value.(*lruMeta)
		p.approxBytes += approx - meta.approxBytes
		p.removeIndexForKeyLocked(key, meta.indexedVals)
		meta.approxBytes = approx
		meta.indexedVals = idxVals
		p.lru.MoveToFront(el)
	} else {
		p.approxBytes += approx
		el := p.lru.PushFront(&lruMeta{key: key, approxBytes: approx, indexedVals: idxVals})
		p.lruByKey[key] = el
	}
	for field, sval := range idxVals {
		byVal, ok := p.secIndex[field]
		if !ok {
			byVal = map[string]map[string]struct{}{}
			p.secIndex[field] = byVal
		}
		set, ok := byVal[sval]
		if !ok {
			set = map[string]struct{}{}
			byVal[sval] = set
		}
		set[key] = struct{}{}
	}

	p.entries[key] = projRec
	p.evictIfNeededLocked()

	var ev sseEvent
	if buildEvent {
		ev = sseEvent{
			id:        evID,
			eventType: "update",
			key:       key,
			ceType:    ceType,
			rawJSON:   bytes.Clone(bytes.TrimSpace(val)),
			fields:    parsedFields,
		}
	}
	return true, ev
}

func (p *topicProjector) isAvailableLocked(maxLag time.Duration, now time.Time) (bool, string) {
	if !p.discovered {
		return false, fmt.Sprintf("event topic %q is not available yet", p.topic)
	}
	if !p.initialCaughtUp {
		return false, fmt.Sprintf("projection of topic %q is still catching up", p.topic)
	}
	if maxLag > 0 {
		if p.lastPollOK.IsZero() || now.Sub(p.lastPollOK) > maxLag {
			return false, fmt.Sprintf("projection of topic %q has been disconnected from Kafka for longer than maxLag (%s)", p.topic, maxLag)
		}
		for partID, pp := range p.partitions {
			if pp.nextOffset < pp.stableEnd && !pp.lagSince.IsZero() && now.Sub(pp.lagSince) > maxLag {
				return false, fmt.Sprintf("projection lag on %s[%d] exceeds maxLag (%s)", p.topic, partID, maxLag)
			}
		}
	}
	return true, ""
}

func (p *topicProjector) lookupEntity(key string, maxLag time.Duration, now time.Time) (rec projectedRecord, found, available bool, reason string) {
	p.mu.RLock()
	bounded := p.maxEntities > 0 || p.maxBytes > 0
	if !bounded {
		defer p.mu.RUnlock()
		if ok, why := p.isAvailableLocked(maxLag, now); !ok {
			return projectedRecord{}, false, false, why
		}
		r, ok := p.entries[key]
		return r, ok, true, ""
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	if ok, why := p.isAvailableLocked(maxLag, now); !ok {
		return projectedRecord{}, false, false, why
	}
	r, ok := p.entries[key]
	if ok {
		if el, hasEl := p.lruByKey[key]; hasEl {
			p.lru.MoveToFront(el)
		}
	}
	return r, ok, true, ""
}

func (p *topicProjector) selectCandidateItemsLocked(filters map[string][]string) []keyedProjectedRecord {
	if len(p.entries) == 0 {
		return nil
	}
	if allowedKeys, hasKeyFilter := filters["$key"]; hasKeyFilter {
		out := make([]keyedProjectedRecord, 0, len(allowedKeys))
		seen := map[string]bool{}
		for _, k := range allowedKeys {
			if seen[k] {
				continue
			}
			seen[k] = true
			if rec, ok := p.entries[k]; ok {
				out = append(out, keyedProjectedRecord{key: k, rec: rec})
			}
		}
		return out
	}

	var bestKeys map[string]struct{}
	for fk, allowed := range filters {
		if !p.indexedFields[fk] {
			continue
		}
		byVal := p.secIndex[fk]
		cand := map[string]struct{}{}
		for _, av := range allowed {
			for k := range byVal[av] {
				cand[k] = struct{}{}
			}
		}
		if len(cand) == 0 {
			return nil
		}
		if bestKeys == nil || len(cand) < len(bestKeys) {
			bestKeys = cand
		}
	}

	if bestKeys != nil {
		out := make([]keyedProjectedRecord, 0, len(bestKeys))
		for k := range bestKeys {
			if rec, ok := p.entries[k]; ok {
				out = append(out, keyedProjectedRecord{key: k, rec: rec})
			}
		}
		return out
	}

	out := make([]keyedProjectedRecord, 0, len(p.entries))
	for k, v := range p.entries {
		out = append(out, keyedProjectedRecord{key: k, rec: v})
	}
	return out
}

func (p *topicProjector) subscribeSSE(sub *sseSubscriber) func() {
	p.subsMu.Lock()
	p.subs[sub] = struct{}{}
	n := len(p.subs)
	p.subsMu.Unlock()
	p.activeSSE.Store(int64(n))
	gwReadModelSSEClients.Set(telemetry.Labels{"topic": p.topic}, float64(n))

	return func() {
		p.subsMu.Lock()
		delete(p.subs, sub)
		rem := len(p.subs)
		p.subsMu.Unlock()
		p.activeSSE.Store(int64(rem))
		gwReadModelSSEClients.Set(telemetry.Labels{"topic": p.topic}, float64(rem))
	}
}

func matchesCollectionFilters(key string, fields map[string]any, filters map[string][]string) bool {
	for fk, allowed := range filters {
		if fk == "$key" {
			if !slices.Contains(allowed, key) {
				return false
			}
			continue
		}
		val, exists := fields[fk]
		if !exists {
			return false
		}
		sv, scalar := stringifyJSONScalar(val)
		if !scalar || !slices.Contains(allowed, sv) {
			return false
		}
	}
	return true
}

func (p *topicProjector) broadcastSSE(events []sseEvent) {
	p.subsMu.RLock()
	defer p.subsMu.RUnlock()
	if len(p.subs) == 0 {
		return
	}
	for sub := range p.subs {
		for _, ev := range events {
			if !sub.collection {
				if ev.key != sub.targetKey {
					continue
				}
			} else if ev.eventType == "update" && len(sub.filters) > 0 {
				fields := ev.fields
				if fields == nil {
					fields = decodeTopLevelJSONFields(ev.rawJSON)
				}
				if !matchesCollectionFilters(ev.key, fields, sub.filters) {
					continue
				}
			}
			select {
			case sub.ch <- ev:
			default:
				// Slow consumer: never stall the Kafka projector goroutine.
			}
		}
	}
}

type keyedProjectedRecord struct {
	key string
	rec projectedRecord
}

func computeCollectionETag(count int, applied map[int32]int64) string {
	if len(applied) == 0 {
		return `"proj-col-0"`
	}
	parts := make([]int32, 0, len(applied))
	for partID := range applied {
		parts = append(parts, partID)
	}
	slices.Sort(parts)
	if len(parts) <= 8 {
		var b strings.Builder
		fmt.Fprintf(&b, `"proj-col-%d`, count)
		for i, partID := range parts {
			if i == 0 {
				b.WriteByte('-')
			} else {
				b.WriteByte('_')
			}
			b.WriteString(strconv.FormatInt(int64(partID), 10))
			b.WriteByte(':')
			b.WriteString(strconv.FormatInt(applied[partID], 10))
		}
		b.WriteByte('"')
		return b.String()
	}
	h := sha256.New()
	var buf [12]byte
	for _, partID := range parts {
		binary.BigEndian.PutUint32(buf[:4], uint32(max(0, partID)))
		binary.BigEndian.PutUint64(buf[4:], uint64(max(0, applied[partID])))
		_, _ = h.Write(buf[:])
	}
	sum := h.Sum(nil)
	return fmt.Sprintf(`"proj-col-%d-%x"`, count, sum[:8])
}

func shallowMergeJSON(existing, incoming []byte) []byte {
	eb := bytes.TrimSpace(existing)
	ib := bytes.TrimSpace(incoming)
	if len(eb) == 0 || eb[0] != '{' || len(ib) == 0 || ib[0] != '{' {
		return bytes.Clone(incoming)
	}
	var baseObj, patchObj map[string]json.RawMessage
	if err := json.Unmarshal(eb, &baseObj); err != nil || baseObj == nil {
		return bytes.Clone(incoming)
	}
	if err := json.Unmarshal(ib, &patchObj); err != nil || patchObj == nil {
		return bytes.Clone(incoming)
	}
	maps.Copy(baseObj, patchObj)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(baseObj); err != nil {
		return bytes.Clone(incoming)
	}
	out := buf.Bytes()
	if len(out) > 0 && out[len(out)-1] == '\n' {
		out = out[:len(out)-1]
	}
	return bytes.Clone(out)
}

// ProjectionReady reports whether all configured read-model projectors for
// topic have discovered the topic and caught up to its initial watermark.
func (g *Gateway) ProjectionReady(topic string) bool {
	g.projMu.RLock()
	defer g.projMu.RUnlock()
	found := false
	for _, p := range g.projectors {
		if p.topic == topic {
			found = true
			if !p.ready() {
				return false
			}
		}
	}
	return found
}

func (g *Gateway) serveReadModel(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller) {
	op := match.Operation
	rm := op.ReadModel
	st := svc.current()
	svcName := st.Spec.Name()
	opLabel := op.ID
	if opLabel == "" {
		opLabel = op.Method + " " + op.PathTemplate
	}

	var key string
	if !rm.Collection {
		var err error
		key, err = evalReadModelKey(rm.Key, r, svc, match.PathParams)
		if err != nil {
			writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", err.Error())
			return
		}
	}

	g.projMu.RLock()
	proj := g.projectors[rm.ProjectionKey()]
	g.projMu.RUnlock()
	now := time.Now()

	handleUnavailable := func(reason string) {
		if rm.OnUnavailable == apispec.OnUnavailablePassthrough {
			gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "fallback"})
			w.Header().Set("X-Projection-Status", "fallback")
			g.passthrough(w, r, requestID, svc, op, caller)
			return
		}
		gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "unavailable"})
		w.Header().Set("Retry-After", "1")
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemProjectionUnavailable,
			"Projection unavailable", reason)
	}

	if proj == nil {
		handleUnavailable(fmt.Sprintf("no projector configured for topic %q", rm.Topic))
		return
	}

	if rm.SSE && wantsSSE(r) {
		g.serveReadModelSSE(w, r, requestID, svcName, opLabel, st, rm, proj, key, now, handleUnavailable)
		return
	}

	if !rm.Collection {
		rec, found, available, reason := proj.lookupEntity(key, rm.MaxLag, now)
		if !available {
			handleUnavailable(reason)
			return
		}
		if !found {
			if rm.OnMiss == apispec.OnMissPassthrough {
				gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "fallback"})
				w.Header().Set("X-Projection-Status", "miss-fallback")
				g.passthrough(w, r, requestID, svc, op, caller)
				return
			}
			gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "miss"})
			w.Header().Set("X-Projection-Status", "miss")
			w.Header().Set("X-Projection-Topic", rm.Topic)
			writeProblem(w, requestID, http.StatusNotFound, ProblemNotFound,
				"Not found", fmt.Sprintf("key %q not found in projection of %s", key, rm.Topic))
			return
		}

		etag := fmt.Sprintf(`"proj-%d-%d"`, rec.partition, rec.offset)
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("ETag", etag)
		h.Set(wire.RequestIDHeader, requestID)
		h.Set("X-Projection-Status", "hit")
		h.Set("X-Projection-Topic", rm.Topic)
		h.Set("X-Projection-Partition", strconv.FormatInt(int64(rec.partition), 10))
		h.Set("X-Projection-Offset", strconv.FormatInt(rec.offset, 10))
		h.Set("X-Projection-Timestamp", rec.timestamp.UTC().Format(time.RFC3339Nano))

		if etagMatches(r.Header.Values("If-None-Match"), etag) {
			gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "304"})
			w.WriteHeader(http.StatusNotModified)
			return
		}

		body, err := rec.payload()
		if err != nil {
			g.log.Error("projection decompress failed", "topic", rm.Topic, "key", key, "err", err)
			handleUnavailable("projected entity could not be decompressed")
			return
		}
		gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "hit"})
		h.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(body)
		}
		return
	}

	// Collection read model: parse optional query controls (limit, offset, sort,
	// and top-level field equality filters), then snapshot and render.
	colQuery, err := parseCollectionQuery(st.Secrets.rawQuery(r.URL.RawQuery))
	if err != nil {
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", err.Error())
		return
	}

	proj.mu.RLock()
	if ok, reason := proj.isAvailableLocked(rm.MaxLag, now); !ok {
		proj.mu.RUnlock()
		handleUnavailable(reason)
		return
	}
	baseETag := proj.collectionETag
	totalCount := len(proj.entries)
	fast304 := !colQuery.active && etagMatches(r.Header.Values("If-None-Match"), baseETag)
	var items []keyedProjectedRecord
	if !fast304 && totalCount > 0 {
		items = proj.selectCandidateItemsLocked(colQuery.filters)
	}
	proj.mu.RUnlock()

	if fast304 {
		h := w.Header()
		h.Set("Content-Type", "application/json")
		h.Set("ETag", baseETag)
		h.Set(wire.RequestIDHeader, requestID)
		h.Set("X-Projection-Status", "hit")
		h.Set("X-Projection-Topic", rm.Topic)
		h.Set("X-Projection-Count", strconv.Itoa(totalCount))
		gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "304"})
		w.WriteHeader(http.StatusNotModified)
		return
	}

	body, returnedCount, err := renderCollectionItems(items, colQuery)
	if err != nil {
		g.log.Error("projection collection render failed", "topic", rm.Topic, "err", err)
		handleUnavailable("projected entity could not be decompressed")
		return
	}

	etag := baseETag
	if colQuery.active {
		sum := sha256.Sum256(body)
		etag = fmt.Sprintf(`"proj-col-q-%d-%x"`, returnedCount, sum[:8])
	}

	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("ETag", etag)
	h.Set(wire.RequestIDHeader, requestID)
	h.Set("X-Projection-Status", "hit")
	h.Set("X-Projection-Topic", rm.Topic)
	h.Set("X-Projection-Count", strconv.Itoa(returnedCount))

	if etagMatches(r.Header.Values("If-None-Match"), etag) {
		gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "304"})
		w.WriteHeader(http.StatusNotModified)
		return
	}

	gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "hit"})
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func wantsSSE(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	for _, hdr := range r.Header.Values("Accept") {
		if strings.Contains(strings.ToLower(hdr), "text/event-stream") {
			return true
		}
	}
	return false
}

func compactOneLineJSON(raw []byte) []byte {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err == nil {
		return buf.Bytes()
	}
	return bytes.ReplaceAll(bytes.ReplaceAll(bytes.TrimSpace(raw), []byte("\r"), nil), []byte("\n"), []byte(" "))
}

func writeSSEFrame(w io.Writer, rc *http.ResponseController, id, event string, data []byte) error {
	if id != "" {
		if _, err := fmt.Fprintf(w, "id: %s\n", id); err != nil {
			return err
		}
	}
	if event != "" {
		if _, err := fmt.Fprintf(w, "event: %s\n", event); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", compactOneLineJSON(data)); err != nil {
		return err
	}
	if rc != nil {
		_ = rc.Flush()
	}
	return nil
}

func (g *Gateway) serveReadModelSSE(
	w http.ResponseWriter,
	r *http.Request,
	requestID, svcName, opLabel string,
	st *serviceState,
	rm *apispec.ReadModel,
	proj *topicProjector,
	key string,
	now time.Time,
	handleUnavailable func(string),
) {
	var colQuery collectionQuery
	if rm.Collection {
		var err error
		colQuery, err = parseCollectionQuery(st.Secrets.rawQuery(r.URL.RawQuery))
		if err != nil {
			writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", err.Error())
			return
		}
	}

	sub := &sseSubscriber{
		collection: rm.Collection,
		targetKey:  key,
		filters:    colQuery.filters,
		ch:         make(chan sseEvent, 64),
	}
	unsub := proj.subscribeSSE(sub)
	defer unsub()

	var (
		snapID   string
		snapBody []byte
	)
	if !rm.Collection {
		rec, found, available, reason := proj.lookupEntity(key, rm.MaxLag, now)
		if !available {
			handleUnavailable(reason)
			return
		}
		if found {
			payload, err := rec.payload()
			if err != nil {
				handleUnavailable("projected entity could not be decompressed")
				return
			}
			snapID = strconv.FormatInt(int64(rec.partition), 10) + ":" + strconv.FormatInt(rec.offset, 10)
			snapBody = payload
		} else {
			snapBody = []byte("null")
		}
	} else {
		proj.mu.RLock()
		ok, reason := proj.isAvailableLocked(rm.MaxLag, now)
		var items []keyedProjectedRecord
		var colETag string
		if ok {
			colETag = strings.Trim(proj.collectionETag, `"`)
			items = proj.selectCandidateItemsLocked(colQuery.filters)
		}
		proj.mu.RUnlock()
		if !ok {
			handleUnavailable(reason)
			return
		}
		rendered, _, err := renderCollectionItems(items, colQuery)
		if err != nil {
			handleUnavailable("projected entity could not be decompressed")
			return
		}
		snapID = colETag
		snapBody = rendered
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	h.Set(wire.RequestIDHeader, requestID)
	h.Set("X-Projection-Topic", rm.Topic)
	h.Set("X-Projection-Status", "sse")
	w.WriteHeader(http.StatusOK)
	gwReadModelRequestsTotal.Inc(telemetry.Labels{"service": svcName, "operation": opLabel, "result": "sse"})

	if err := writeSSEFrame(w, rc, snapID, "snapshot", snapBody); err != nil {
		return
	}

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			_ = rc.Flush()
		case ev := <-sub.ch:
			var payload []byte
			if !rm.Collection {
				if ev.eventType == "delete" {
					payload, _ = json.Marshal(map[string]string{"key": ev.key})
				} else {
					payload = ev.rawJSON
				}
			} else {
				if ev.eventType == "delete" {
					payload, _ = json.Marshal(map[string]string{"key": ev.key})
				} else {
					var buf bytes.Buffer
					buf.WriteString(`{"key":`)
					kb, _ := json.Marshal(ev.key)
					buf.Write(kb)
					if ev.ceType != "" {
						buf.WriteString(`,"type":`)
						tb, _ := json.Marshal(ev.ceType)
						buf.Write(tb)
					}
					buf.WriteString(`,"entity":`)
					buf.Write(compactOneLineJSON(ev.rawJSON))
					buf.WriteByte('}')
					payload = buf.Bytes()
				}
			}
			if err := writeSSEFrame(w, rc, ev.id, ev.eventType, payload); err != nil {
				return
			}
		}
	}
}

type collectionQuery struct {
	active    bool
	hasLimit  bool
	limit     int
	offset    int
	sortField string
	sortDesc  bool
	filters   map[string][]string
}

func parseCollectionQuery(rawQuery string) (collectionQuery, error) {
	if rawQuery == "" {
		return collectionQuery{}, nil
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return collectionQuery{}, fmt.Errorf("malformed query string: %w", err)
	}
	if len(vals) == 0 {
		return collectionQuery{}, nil
	}
	q := collectionQuery{active: true}
	for k, vs := range vals {
		switch k {
		case "limit":
			if len(vs) != 1 {
				return collectionQuery{}, errors.New("query parameter \"limit\" must not be repeated")
			}
			n, err := strconv.Atoi(vs[0])
			if err != nil || n < 1 {
				return collectionQuery{}, errors.New("query parameter \"limit\" must be a positive integer")
			}
			q.hasLimit = true
			q.limit = n
		case "offset":
			if len(vs) != 1 {
				return collectionQuery{}, errors.New("query parameter \"offset\" must not be repeated")
			}
			n, err := strconv.Atoi(vs[0])
			if err != nil || n < 0 {
				return collectionQuery{}, errors.New("query parameter \"offset\" must be a non-negative integer")
			}
			q.offset = n
		case "sort":
			if len(vs) != 1 || strings.TrimSpace(vs[0]) == "" || vs[0] == "-" || vs[0] == "+" {
				return collectionQuery{}, errors.New("query parameter \"sort\" must be a non-empty field name")
			}
			sf := vs[0]
			if strings.HasPrefix(sf, "-") {
				q.sortDesc = true
				sf = sf[1:]
			} else if strings.HasPrefix(sf, "+") {
				sf = sf[1:]
			}
			q.sortField = sf
		default:
			if q.filters == nil {
				q.filters = map[string][]string{}
			}
			q.filters[k] = vs
		}
	}
	return q, nil
}

type decodedCollectionItem struct {
	key    string
	raw    []byte
	fields map[string]any
}

func decodeTopLevelJSONFields(raw []byte) map[string]any {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil
	}
	return obj
}

func stringifyJSONScalar(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	default:
		return "", false
	}
}

func compareCollectionFieldValues(a, b any) int {
	if an, ok1 := a.(json.Number); ok1 {
		if bn, ok2 := b.(json.Number); ok2 {
			if af, err1 := an.Float64(); err1 == nil {
				if bf, err2 := bn.Float64(); err2 == nil {
					return cmp.Compare(af, bf)
				}
			}
		}
	}
	as, ok1 := stringifyJSONScalar(a)
	bs, ok2 := stringifyJSONScalar(b)
	switch {
	case ok1 && ok2:
		return strings.Compare(as, bs)
	case ok1:
		return -1
	case ok2:
		return 1
	default:
		return 0
	}
}

func renderCollectionItems(items []keyedProjectedRecord, q collectionQuery) ([]byte, int, error) {
	if !q.active {
		slices.SortFunc(items, func(a, b keyedProjectedRecord) int {
			return strings.Compare(a.key, b.key)
		})
		var buf bytes.Buffer
		buf.WriteByte('[')
		for i, item := range items {
			raw, err := item.rec.payload()
			if err != nil {
				return nil, 0, err
			}
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.Write(bytes.TrimSpace(raw))
		}
		buf.WriteByte(']')
		return buf.Bytes(), len(items), nil
	}

	needFields := len(q.filters) > 0 || (q.sortField != "" && q.sortField != "$key")
	matched := make([]decodedCollectionItem, 0, len(items))
	for _, item := range items {
		raw, err := item.rec.payload()
		if err != nil {
			return nil, 0, err
		}
		var fields map[string]any
		if needFields {
			fields = decodeTopLevelJSONFields(raw)
		}
		if len(q.filters) > 0 {
			ok := true
			for fk, allowed := range q.filters {
				if fk == "$key" {
					if !slices.Contains(allowed, item.key) {
						ok = false
						break
					}
					continue
				}
				val, exists := fields[fk]
				if !exists {
					ok = false
					break
				}
				sv, scalar := stringifyJSONScalar(val)
				if !scalar || !slices.Contains(allowed, sv) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		matched = append(matched, decodedCollectionItem{
			key:    item.key,
			raw:    bytes.TrimSpace(raw),
			fields: fields,
		})
	}

	slices.SortFunc(matched, func(a, b decodedCollectionItem) int {
		var c int
		if q.sortField != "" && q.sortField != "$key" {
			c = compareCollectionFieldValues(a.fields[q.sortField], b.fields[q.sortField])
		}
		if c == 0 {
			c = strings.Compare(a.key, b.key)
		}
		if q.sortDesc {
			return -c
		}
		return c
	})

	if q.offset >= len(matched) {
		matched = nil
	} else if q.offset > 0 {
		matched = matched[q.offset:]
	}
	if q.hasLimit && q.limit < len(matched) {
		matched = matched[:q.limit]
	}

	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, item := range matched {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(item.raw)
	}
	buf.WriteByte(']')
	return buf.Bytes(), len(matched), nil
}

func evalReadModelKey(e apispec.Expr, r *http.Request, svc *service, pathParams map[string]string) (string, error) {
	if len(e.Steps) == 0 {
		return "", fmt.Errorf("invalid key expression %s", e)
	}
	name := e.Steps[0].Field
	switch e.Source {
	case apispec.RequestPath:
		v, ok := pathParams[name]
		if !ok || v == "" {
			return "", fmt.Errorf("path parameter %q is required", name)
		}
		return v, nil
	case apispec.RequestQuery:
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return "", fmt.Errorf("malformed query string: %w", err)
		}
		switch vs := q[name]; len(vs) {
		case 0:
			return "", fmt.Errorf("query parameter %q is required", name)
		case 1:
			if vs[0] == "" {
				return "", fmt.Errorf("query parameter %q must not be empty", name)
			}
			return vs[0], nil
		default:
			return "", fmt.Errorf("query parameter %q must not be repeated", name)
		}
	case apispec.RequestHeaders:
		hdrs := svc.current().Secrets.requestHeaders(r.Header)
		vs := hdrs[name]
		if len(vs) == 0 || vs[0] == "" {
			return "", fmt.Errorf("header %q is required", name)
		}
		return vs[0], nil
	default:
		return "", fmt.Errorf("unsupported key source %q", e.Source)
	}
}

func etagMatches(ifNoneMatch []string, etag string) bool {
	if len(ifNoneMatch) == 0 || etag == "" {
		return false
	}
	target := strings.TrimPrefix(etag, "W/")
	for _, hdr := range ifNoneMatch {
		if strings.TrimSpace(hdr) == "*" {
			return true
		}
		inQuotes := false
		escaped := false
		start := 0
		for i := 0; i <= len(hdr); i++ {
			if i == len(hdr) || (!inQuotes && hdr[i] == ',') {
				cand := strings.TrimSpace(hdr[start:i])
				cand = strings.TrimPrefix(cand, "W/")
				if cand == "*" || cand == target {
					return true
				}
				start = i + 1
				continue
			}
			ch := hdr[i]
			if escaped {
				escaped = false
				continue
			}
			if inQuotes && ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuotes = !inQuotes
			}
		}
	}
	return false
}

// stripConfluentJSONWireHeader transparently strips the 5-byte Confluent Schema
// Registry wire header ([0x00][4-byte big-endian schemaID]) when projecting
// JSON domain events so CQRS projections work with both header and confluent
// wire framing.
func stripConfluentJSONWireHeader(raw []byte) []byte {
	if len(raw) > 5 && raw[0] == 0x00 && json.Valid(raw[5:]) {
		return raw[5:]
	}
	return raw
}
