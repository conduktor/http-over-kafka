package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	deriverEventsTotal = telemetry.RegisterCounter(
		"hok_deriver_events_total",
		"Business events derived and committed by the deriver.",
	)
	deriverFailuresTotal = telemetry.RegisterCounter(
		"hok_deriver_failures_total",
		"Event derivation failures published to http.event-failures.<service>.",
	)
)

// Record headers. Events use the CloudEvents Kafka binding, binary mode: the
// value is exactly the mapped payload, metadata travels in ce_* headers, so
// consumers need neither our code nor an envelope to read them.
const (
	TypeFailure = "event-failure.v1"

	ceSpecVersion = "ce_specversion"
	ceID          = "ce_id"
	ceSource      = "ce_source"
	ceType        = "ce_type"
	ceTime        = "ce_time"
	ceTraceParent = "ce_traceparent"
	contentType   = "content-type"
)

// FailureTopic receives one record per Result whose mapping applied but could
// not be honoured. It sits under the reserved http. prefix: the deriver is
// infrastructure, and no mapping can name it as an event topic.
func FailureTopic(service string) string { return "http.event-failures." + service }

// GroupID is shared by all deriver instances of a service.
func GroupID(service string) string { return "hok-deriver." + service }

// TransactionalID must be stable per instance across restarts: a restarted
// instance fences its predecessor and aborts its open transaction at once.
// A fresh id leaves that transaction open until it times out, which stalls
// read_committed consumers of the event topics meanwhile.
func TransactionalID(service, instance string) string {
	return "hok-deriver." + service + "." + instance
}

// Topics are the topics the deriver writes to (dedupWindow 0: the default). The result topic is the
// bridge's and is not provisioned here.
func Topics(svc *apispec.Service, partitions int32, dedupWindow time.Duration) []kafkaenv.Topic {
	if dedupWindow == 0 {
		dedupWindow = DefaultDedupWindow
	}
	var names []string
	for _, op := range svc.Operations() {
		if op.Event != nil && !slices.Contains(names, op.Event.Topic) {
			names = append(names, op.Event.Topic)
		}
	}
	out := []kafkaenv.Topic{kafkaenv.EventTopic(FailureTopic(svc.Name()), partitions), dedupTopic(svc.Name(), dedupWindow)}
	for _, n := range names {
		out = append(out, kafkaenv.EventTopic(n, partitions))
	}
	return out
}

// Failure is the value of a FailureTopic record. It points at the Result
// instead of copying it: bodies stay where their retention is decided.
type Failure struct {
	V           int      `json:"v"`
	Reason      string   `json:"reason"`
	Details     []string `json:"details"`
	Service     string   `json:"service"`
	OperationID string   `json:"operationId,omitempty"`
	RequestID   string   `json:"requestId,omitempty"`
	Result      Position `json:"result"`
}

type Position struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

type Config struct {
	Brokers  []string
	Service  *apispec.Service
	Instance string // stable across restarts, see TransactionalID
	// BridgeKeys authenticate Results (D10). Required: without them any
	// writer of the result topic could mint domain events.
	BridgeKeys identity.TrustedKeys
	// GatewayKeys authenticate ObservedResults emitted by the gateway for
	// operations declared x-conduktor-mode: observe. Optional: when zero, any
	// ObservedResult is rejected as not_authentic.
	GatewayKeys identity.TrustedKeys
	Logger      *slog.Logger
	// SessionTimeout (default 10s) bounds how long a dead instance's
	// partitions stay frozen before another instance takes them, and is
	// also the transaction timeout, which bounds how long its open
	// transaction blocks read_committed readers of the event topics. The
	// price of a low value: an instance that stalls longer (VM freeze,
	// network partition) is evicted, its transaction aborted and its batch
	// re-derived elsewhere. That costs a replay, never a duplicate.
	SessionTimeout time.Duration
	// DedupWindow (default DefaultDedupWindow) bounds the dedup memory: a
	// Result completed longer ago than this yields no event, only a
	// beyond_dedup_window failure. It must exceed the longest lag the
	// deriver may have behind the bridge.
	DedupWindow time.Duration
	// Encoder optionally transforms derived JSON event payloads into Avro or
	// Protobuf binary bytes and/or attaches Schema Registry wire framing.
	Encoder PayloadEncoder
}

// Deriver consumes a service's Results and produces its domain events.
//
// Only Results signed by the bridge (D10) are derived from. Anything else on
// the result topic goes to the failure topic as not_authentic.
//
// Guarantee: every Result offset is consumed, and its output (one event, one
// failure record, or nothing) produced, in a single Kafka transaction with the
// offset commit and the dedup entry. For read_committed consumers each Result
// yields its output exactly once, through crashes, restarts and rebalances,
// and a requestId yields at most one event however many copies of its Result
// appear (see dedup.go). read_uncommitted consumers can see records of
// aborted attempts.
type Deriver struct {
	cfg Config
	log *slog.Logger

	// Test hooks: beforeCommit runs after a batch is flushed (fail to
	// simulate a crash, block to hold the transaction open), onEnd sees how
	// each transaction ended.
	beforeCommit func() error
	onEnd        func(committed bool)

	// Owned by the Run goroutine, except needLoad (set by group callbacks),
	// specPtr / encPtr (updated atomically via UpdateSpec*), and ready.
	specPtr    atomic.Pointer[apispec.Service]
	encPtr     atomic.Pointer[PayloadEncoder]
	ready      atomic.Bool
	seen       dedupSet
	needLoad   atomic.Bool
	prunedAt   int
	partitions int32 // of the result topic, for the routing check
	hash       kgo.TopicPartitioner
	now        func() time.Time
}

func New(cfg Config) (*Deriver, error) {
	if cfg.Service == nil || len(cfg.Brokers) == 0 {
		return nil, errors.New("events: service and brokers are required")
	}
	if cfg.BridgeKeys.Role() != identity.RoleBridge {
		return nil, fmt.Errorf("events: bridge keys are required to authenticate results (have %q keys)", cfg.BridgeKeys.Role())
	}
	if !cfg.GatewayKeys.IsZero() && cfg.GatewayKeys.Role() != identity.RoleGateway {
		return nil, fmt.Errorf("events: gateway keys must have %q role (have %q keys)", identity.RoleGateway, cfg.GatewayKeys.Role())
	}
	if err := wire.ValidateName("deriver instance", cfg.Instance); err != nil {
		return nil, err
	}
	if cfg.SessionTimeout == 0 {
		cfg.SessionTimeout = 10 * time.Second
	}
	if cfg.DedupWindow == 0 {
		cfg.DedupWindow = DefaultDedupWindow
	}
	l := cfg.Logger
	if l == nil {
		l = slog.Default()
	}
	d := &Deriver{
		cfg:  cfg,
		log:  l.With("service", cfg.Service.Name(), "instance", cfg.Instance),
		hash: kgo.StickyKeyPartitioner(nil).ForTopic(wire.ResultTopic(cfg.Service.Name())),
		now:  time.Now,
	}
	d.specPtr.Store(cfg.Service)
	if cfg.Encoder != nil {
		enc := cfg.Encoder
		d.encPtr.Store(&enc)
	}
	return d, nil
}

// Ready reports whether the deriver has connected to Kafka and fenced its transactional producer ID.
func (d *Deriver) Ready() bool { return d.ready.Load() }

func (d *Deriver) currentSpec() *apispec.Service { return d.specPtr.Load() }

func (d *Deriver) currentEncoder() PayloadEncoder {
	if p := d.encPtr.Load(); p != nil {
		return *p
	}
	return nil
}

// SetEncoder atomically updates the active payload/wire-format encoder.
func (d *Deriver) SetEncoder(enc PayloadEncoder) {
	if enc == nil {
		d.encPtr.Store(nil)
		return
	}
	d.encPtr.Store(&enc)
}

// UpdateSpec atomically hot-reloads the service's OpenAPI contract after
// ensuring any newly declared event topics exist on Kafka.
func (d *Deriver) UpdateSpec(ctx context.Context, newSpec *apispec.Service, partitions int32) error {
	return d.UpdateSpecWithEncoder(ctx, newSpec, partitions, d.currentEncoder())
}

// UpdateSpecWithEncoder atomically hot-reloads both the service's OpenAPI
// contract and its compiled Schema Registry / Avro / Protobuf payload encoder.
func (d *Deriver) UpdateSpecWithEncoder(ctx context.Context, newSpec *apispec.Service, partitions int32, enc PayloadEncoder) error {
	svcName := d.cfg.Service.Name()
	if newSpec == nil || newSpec.Name() != svcName {
		return fmt.Errorf("events: spec missing or service %q does not match %q", func() string {
			if newSpec == nil {
				return ""
			}
			return newSpec.Name()
		}(), svcName)
	}
	if partitions <= 0 {
		partitions = 6
	}
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(d.cfg.Brokers)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := kafkaenv.EnsureTopics(pctx, kadm.NewClient(cl), Topics(newSpec, partitions, d.cfg.DedupWindow)...); err != nil {
		return err
	}
	d.SetEncoder(enc)
	d.specPtr.Store(newSpec)
	return nil
}

// endTimeout bounds producing and committing one batch. The batch runs on a
// context detached from Run's, so shutdown finishes the batch in hand
// instead of abandoning an open transaction.
const endTimeout = 30 * time.Second

// Run derives until ctx is done (nil) or a non-recoverable error occurs. On
// error the open transaction is left to be aborted by the next instance with
// the same transactional id: restart the process.
func (d *Deriver) Run(ctx context.Context) error {
	svc := d.cfg.Service.Name()
	sess, err := kgo.NewGroupTransactSession(kafkaenv.ClientOpts(d.cfg.Brokers,
		kgo.TransactionalID(TransactionalID(svc, d.cfg.Instance)),
		kgo.TransactionTimeout(d.cfg.SessionTimeout),
		kgo.SessionTimeout(d.cfg.SessionTimeout),
		kgo.HeartbeatInterval(max(d.cfg.SessionTimeout/6, 500*time.Millisecond)),
		kgo.ConsumerGroup(GroupID(svc)),
		kgo.ConsumeTopics(wire.ResultTopic(svc)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.MetadataMinAge(50*time.Millisecond),
		kgo.MetadataMaxAge(2*time.Second),
		// Partitions acquired may have been derived by another instance
		// since the dedup set was loaded.
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { d.needLoad.Store(true) }),
	)...)
	if err != nil {
		return err
	}
	defer sess.Close()
	// Initializing the producer id now fences a predecessor with the same
	// transactional id and aborts its open transaction, before the dedup load
	// would otherwise wait for that transaction to time out.
	initCtx, cancel := context.WithTimeout(ctx, endTimeout)
	_, _, err = sess.Client().ProducerID(initCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("init producer id: %w", err)
	}
	d.ready.Store(true)
	defer d.ready.Store(false)
	d.log.Info("deriving events", "from", wire.ResultTopic(svc), "failures", FailureTopic(svc))

	for {
		fs := sess.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var ferr error
		fs.EachError(func(t string, p int32, err error) {
			ferr = errors.Join(ferr, fmt.Errorf("fetch %s[%d]: %w", t, p, err))
		})
		if ferr != nil {
			return ferr
		}
		if fs.NumRecords() == 0 {
			continue
		}
		if err := d.batch(ctx, sess, fs); err != nil {
			return err
		}
	}
}

type pendingMetrics struct {
	events   []telemetry.Labels
	failures []telemetry.Labels
}

func (d *Deriver) batch(parent context.Context, sess *kgo.GroupTransactSession, fs kgo.Fetches) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), endTimeout)
	defer cancel()
	if d.needLoad.Swap(false) || d.seen == nil {
		seen, err := loadDedup(ctx, d.cfg.Brokers, d.cfg.Service.Name(), d.now().Add(-d.cfg.DedupWindow))
		if err != nil {
			return err
		}
		d.seen = seen
		d.log.Info("dedup set loaded", "entries", len(seen))
	}
	if err := sess.Begin(); err != nil {
		return err
	}
	prod := kgo.AbortingFirstErrPromise(sess.Client())
	pending := dedupSet{}
	var metrics pendingMetrics
	var events, failures int
	fs.EachRecord(func(r *kgo.Record) {
		for _, out := range d.process(ctx, r, pending, &metrics) {
			switch out.Topic {
			case FailureTopic(d.cfg.Service.Name()):
				failures++
			case DedupTopic(d.cfg.Service.Name()):
			default:
				events++
			}
			sess.Produce(ctx, out, prod.Promise())
		}
	})
	if d.beforeCommit != nil {
		if err := sess.Client().Flush(ctx); err != nil {
			return err
		}
		if err := d.beforeCommit(); err != nil {
			return err
		}
	}
	committed, err := sess.End(ctx, prod.Err() == nil)
	if err == nil && d.onEnd != nil {
		d.onEnd(committed)
	}
	switch {
	case err != nil:
		return fmt.Errorf("end transaction: %w", err)
	case prod.Err() != nil:
		return fmt.Errorf("produce (transaction aborted): %w", prod.Err())
	case !committed:
		// Rebalance: aborted, the records will be consumed again by
		// whoever owns their partitions now.
		d.log.Info("batch aborted by rebalance, will be reprocessed", "results", fs.NumRecords())
		return nil
	}
	for _, l := range metrics.events {
		deriverEventsTotal.Inc(l)
	}
	for _, l := range metrics.failures {
		deriverFailuresTotal.Inc(l)
	}
	maps.Copy(d.seen, pending)
	if len(d.seen) > 2*d.prunedAt {
		d.seen.prune(d.now().Add(-d.cfg.DedupWindow))
		d.prunedAt = max(len(d.seen), 1024)
	}
	d.log.Debug("batch committed", "results", fs.NumRecords(), "events", events, "failures", failures)
	return nil
}

// process maps one Result record to its output records: nothing, one
// failure, or one event and its dedup entry.
func (d *Deriver) process(ctx context.Context, r *kgo.Record, pending dedupSet, metrics *pendingMetrics) []*kgo.Record {
	svc := d.cfg.Service.Name()
	pos := Position{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset}
	fail := func(f Failure) []*kgo.Record { return []*kgo.Record{d.failure(f, pos, metrics)} }

	var (
		res      wire.Result
		err      error
		observed = recordType(r) == wire.TypeObservedResult
	)
	if observed {
		res, err = wire.DecodeObservedResult(r, d.cfg.GatewayKeys.ForService(svc))
	} else {
		res, err = wire.DecodeResult(r, d.cfg.BridgeKeys.ForService(svc))
	}
	switch {
	case errors.Is(err, wire.ErrNotAuthentic):
		// Not from the authoritative role: whatever it claims never happened as
		// far as we can prove. Recorded, never derived, never retried.
		details := []string{err.Error()}
		unverified := wire.DecodeResultUnverified
		if observed {
			unverified = wire.DecodeObservedResultUnverified
		}
		if claim, cerr := unverified(r); cerr == nil {
			details = append(details, fmt.Sprintf("claims requestId %s, operation %s, status %d",
				claim.Command.RequestID, claim.Command.OperationID, claim.Response.Status))
		}
		return fail(Failure{Reason: ReasonNotAuthentic, Details: details})
	case err != nil:
		return fail(Failure{Reason: ReasonUndecodableResult, Details: []string{err.Error()}})
	}
	if observed {
		if op, ok := d.currentSpec().Operation(res.Command.OperationID); !ok || op.Mode != apispec.ModeObserve {
			return fail(Failure{
				Reason: ReasonNotAuthentic,
				Details: []string{
					fmt.Sprintf("observed result for non-observe operation %q", res.Command.OperationID),
					fmt.Sprintf("claims requestId %s, operation %s, status %d",
						res.Command.RequestID, res.Command.OperationID, res.Response.Status),
				},
			})
		}
	}
	f := Failure{Service: svc, OperationID: res.Command.OperationID, RequestID: res.Command.RequestID}
	if err := d.routed(ctx, r, res.Command); err != nil {
		f.Reason, f.Details = ReasonMisrouted, []string{err.Error()}
		return fail(f)
	}
	ev, err := Derive(d.currentSpec(), res)
	if err != nil {
		de, ok := AsError(err)
		if !ok {
			de = &Error{Reason: ReasonEvaluationFailed, Details: []string{err.Error()}}
		}
		f.Reason, f.Details = de.Reason, de.Details
		return fail(f)
	}
	if ev == nil {
		return nil
	}
	if enc := d.currentEncoder(); enc != nil {
		if err := enc(res.Command.OperationID, ev); err != nil {
			f.Reason, f.Details = ReasonEvaluationFailed, []string{fmt.Sprintf("schema encode: %v", err)}
			return fail(f)
		}
	}
	id := res.Command.RequestID
	if age := d.now().Sub(res.CompletedAt); age > d.cfg.DedupWindow {
		f.Reason, f.Details = ReasonBeyondDedupWindow, []string{fmt.Sprintf(
			"completed %s ago, dedup window is %s: cannot prove no event was emitted for it", age.Round(time.Second), d.cfg.DedupWindow)}
		return fail(f)
	}
	prev, dup := pending[id]
	if !dup {
		prev, dup = d.seen[id]
	}
	if dup {
		f.Reason, f.Details = ReasonDuplicateResult, []string{fmt.Sprintf(
			"event already derived from %s[%d]@%d", prev.Result.Topic, prev.Result.Partition, prev.Result.Offset)}
		return fail(f)
	}
	e := dedupEntry{V: wire.Version, RequestID: id, CompletedAt: res.CompletedAt, Event: ev.Topic, Result: pos}
	pending[id] = e
	metrics.events = append(metrics.events, telemetry.Labels{"service": svc, "topic": ev.Topic, "type": ev.Type})
	return []*kgo.Record{EventRecord(*ev), dedupRecord(svc, e)}
}

// routed checks the Result sits where the bridge puts it: keyed by its
// command's DedupKey, on that key's partition. A copy written anywhere else
// would escape the owner's dedup set.
func (d *Deriver) routed(ctx context.Context, r *kgo.Record, cmd wire.Command) error {
	if string(r.Key) != cmd.DedupKey() {
		return errors.New("record key is not the command's dedup key")
	}
	for refreshed := false; ; refreshed = true {
		if d.partitions == 0 || refreshed {
			n, err := d.resultPartitions(ctx)
			if err != nil {
				return err
			}
			d.partitions = n
		}
		want := d.hash.Partition(&kgo.Record{Key: r.Key}, int(d.partitions))
		if r.Partition >= 0 && want == int(r.Partition) {
			return nil
		}
		if refreshed {
			return fmt.Errorf("on partition %d, its key routes to partition %d of %d", r.Partition, want, d.partitions)
		}
	}
}

func (d *Deriver) resultPartitions(ctx context.Context) (int32, error) {
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(d.cfg.Brokers)...)
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	topic := wire.ResultTopic(d.cfg.Service.Name())
	td, err := kadm.NewClient(cl).ListTopics(ctx, topic)
	if err != nil {
		return 0, err
	}
	t, ok := td[topic]
	if !ok {
		return 0, fmt.Errorf("metadata of %s unavailable", topic)
	}
	if t.Err != nil {
		return 0, fmt.Errorf("metadata of %s: %w", topic, t.Err)
	}
	n := len(t.Partitions)
	if n <= 0 || n > 1<<30 {
		return 0, fmt.Errorf("metadata of %s: invalid partition count %d", topic, n)
	}
	return int32(n), nil
}

func (d *Deriver) failure(f Failure, pos Position, metrics *pendingMetrics) *kgo.Record {
	f.V, f.Service, f.Result = wire.Version, d.cfg.Service.Name(), pos
	metrics.failures = append(metrics.failures, telemetry.Labels{"service": f.Service, "reason": f.Reason})
	d.log.Warn("event not derived", "reason", f.Reason, "details", f.Details,
		"requestId", f.RequestID, "operationId", f.OperationID, "result", pos)
	value, err := marshalCompact(f)
	if err != nil {
		panic(err) // strings and ints only
	}
	key := f.RequestID
	if key == "" {
		key = fmt.Sprintf("%s/%d/%d", pos.Topic, pos.Partition, pos.Offset)
	}
	return &kgo.Record{
		Topic:   FailureTopic(f.Service),
		Key:     []byte(key),
		Value:   value,
		Headers: []kgo.RecordHeader{{Key: wire.HeaderType, Value: []byte(TypeFailure)}},
	}
}

// EventRecord encodes ev with the CloudEvents Kafka binding (binary mode).
func EventRecord(ev Event) *kgo.Record {
	ct := ev.ContentType
	if ct == "" {
		ct = "application/json"
	}
	h := []kgo.RecordHeader{
		{Key: ceSpecVersion, Value: []byte("1.0")},
		{Key: ceID, Value: []byte(ev.ID)},
		{Key: ceSource, Value: []byte(ev.Source)},
		{Key: ceType, Value: []byte(ev.Type)},
		{Key: ceTime, Value: []byte(ev.Time.UTC().Format(time.RFC3339Nano))},
		{Key: contentType, Value: []byte(ct)},
	}
	if ev.TraceParent != "" {
		h = append(h, kgo.RecordHeader{Key: ceTraceParent, Value: []byte(ev.TraceParent)})
	}
	if len(ev.Headers) > 0 {
		keys := make([]string, 0, len(ev.Headers))
		for k := range ev.Headers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			h = append(h, kgo.RecordHeader{Key: k, Value: []byte(ev.Headers[k])})
		}
	}
	return &kgo.Record{Topic: ev.Topic, Key: ev.Key, Value: ev.Value, Headers: h}
}

func recordType(r *kgo.Record) string {
	for _, h := range r.Headers {
		if h.Key == wire.HeaderType {
			return string(h.Value)
		}
	}
	return ""
}
