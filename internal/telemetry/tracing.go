package telemetry

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	otelEndpointEnv       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	otelTracesEndpointEnv = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	otelServiceNameEnv    = "OTEL_SERVICE_NAME"
	otelScopeName         = "github.com/conduktor/http-over-kafka/internal/telemetry"
)

// SpanKind matches OTLP Trace Span.SpanKind enum numbers.
type SpanKind int

const (
	SpanKindInternal SpanKind = 1
	SpanKindServer   SpanKind = 2
	SpanKindClient   SpanKind = 3
	SpanKindProducer SpanKind = 4
	SpanKindConsumer SpanKind = 5
)

// ParseTraceParent parses a W3C Trace Context traceparent header
// ("00-<32hex-traceId>-<16hex-spanId>-<2hex-flags>"). Uppercase hex, all-zero
// IDs, and version "ff" are rejected per W3C Trace Context §3.2.
func ParseTraceParent(s string) (traceID, parentSpanID string, sampled bool, ok bool) {
	s = strings.TrimSpace(s)
	if len(s) < 55 || s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return "", "", false, false
	}
	ver := s[0:2]
	if !isLowerHex(ver) || ver == "ff" {
		return "", "", false, false
	}
	if ver == "00" && len(s) != 55 {
		return "", "", false, false
	}
	if len(s) > 55 && s[55] != '-' {
		return "", "", false, false
	}
	tid := s[3:35]
	sid := s[36:52]
	flags := s[53:55]
	if !isLowerHex(tid) || isAllZero(tid) || !isLowerHex(sid) || isAllZero(sid) || !isLowerHex(flags) {
		return "", "", false, false
	}
	sampled = (hexNibble(flags[1]) & 0x01) == 1
	return tid, sid, sampled, true
}

// FormatTraceParent formats a version-00 W3C traceparent header.
func FormatTraceParent(traceID, spanID string, sampled bool) string {
	flag := "00"
	if sampled {
		flag = "01"
	}
	return "00-" + traceID + "-" + spanID + "-" + flag
}

// EnsureTraceParent returns incoming (trimmed) along with its traceID and
// parentSpanID when incoming is a valid W3C traceparent; otherwise it generates
// a fresh sampled W3C traceparent ("00-<32hex-traceId>-<16hex-spanId>-01").
func EnsureTraceParent(incoming string) (traceParent, traceID, parentSpanID string) {
	if tid, pid, _, ok := ParseTraceParent(incoming); ok {
		return strings.TrimSpace(incoming), tid, pid
	}
	tid := NewTraceID()
	sid := NewSpanID()
	return FormatTraceParent(tid, sid, true), tid, sid
}

// NewTraceID returns a random non-zero 16-byte lowercase hex trace ID (32 chars).
func NewTraceID() string {
	var b [16]byte
	for {
		_, _ = rand.Read(b[:])
		for _, v := range b {
			if v != 0 {
				return hex.EncodeToString(b[:])
			}
		}
	}
}

// NewSpanID returns a random non-zero 8-byte lowercase hex span ID (16 chars).
func NewSpanID() string {
	var b [8]byte
	for {
		_, _ = rand.Read(b[:])
		for _, v := range b {
			if v != 0 {
				return hex.EncodeToString(b[:])
			}
		}
	}
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return len(s) > 0
}

func isAllZero(s string) bool {
	for i := range len(s) {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

func hexNibble(c byte) byte {
	if c >= '0' && c <= '9' {
		return c - '0'
	}
	return c - 'a' + 10
}

// --- OTLP/HTTP JSON Tracer ---

// TracerConfig configures the asynchronous OTLP/HTTP JSON span exporter.
type TracerConfig struct {
	// Endpoint is the collector base URL (e.g. "http://otel-collector:4318")
	// or full "/v1/traces" URL. When empty, NewTracer returns a disabled no-op tracer.
	Endpoint      string
	ServiceName   string
	FlushInterval time.Duration
	MaxBatchSize  int
	QueueSize     int
	HTTPClient    *http.Client
}

// Tracer batches completed spans in memory and exports OTLP/HTTP JSON to /v1/traces
// asynchronously. A nil *Tracer or a Tracer with an empty Endpoint is a zero-overhead no-op.
type Tracer struct {
	url         string
	serviceName string
	batchSize   int
	interval    time.Duration
	client      *http.Client

	ch       chan otlpSpan
	flushCh  chan chan error
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
	closed   atomic.Bool

	exported atomic.Uint64
	dropped  atomic.Uint64
}

// TracerFromEnv builds a Tracer from OTEL_EXPORTER_OTLP_TRACES_ENDPOINT or
// OTEL_EXPORTER_OTLP_ENDPOINT, using OTEL_SERVICE_NAME (falling back to
// defaultService, then "http-over-kafka"). When no endpoint env var is set,
// it returns nil (zero-overhead no-op).
func TracerFromEnv(defaultService string) *Tracer {
	if full := strings.TrimSpace(os.Getenv(otelTracesEndpointEnv)); full != "" {
		return newTracerWithURL(full, resolveServiceName("", defaultService), TracerConfig{})
	}
	ep := strings.TrimSpace(os.Getenv(otelEndpointEnv))
	if ep == "" {
		return nil
	}
	return NewTracer(TracerConfig{
		Endpoint:    ep,
		ServiceName: resolveServiceName("", defaultService),
	})
}

// NewTracer creates an active asynchronous OTLP/HTTP JSON tracer when
// cfg.Endpoint is non-empty, or returns nil (zero-overhead no-op) when empty.
func NewTracer(cfg TracerConfig) *Tracer {
	ep := strings.TrimSpace(cfg.Endpoint)
	if ep == "" {
		return nil
	}
	url := strings.TrimRight(ep, "/")
	if !strings.HasSuffix(url, "/v1/traces") {
		url += "/v1/traces"
	}
	return newTracerWithURL(url, resolveServiceName(cfg.ServiceName, ""), cfg)
}

func resolveServiceName(explicit, fallback string) string {
	return cmp.Or(strings.TrimSpace(explicit), strings.TrimSpace(os.Getenv(otelServiceNameEnv)), strings.TrimSpace(fallback), "http-over-kafka")
}

func newTracerWithURL(url, serviceName string, cfg TracerConfig) *Tracer {
	batchSize := cfg.MaxBatchSize
	if batchSize <= 0 {
		batchSize = 128
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = 2048
	}
	interval := cfg.FlushInterval
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	cl := cfg.HTTPClient
	if cl == nil {
		cl = &http.Client{Timeout: 5 * time.Second}
	}
	t := &Tracer{
		url:         url,
		serviceName: serviceName,
		batchSize:   batchSize,
		interval:    interval,
		client:      cl,
		ch:          make(chan otlpSpan, queueSize),
		flushCh:     make(chan chan error),
		stopCh:      make(chan struct{}),
		doneCh:      make(chan struct{}),
	}
	go t.loop()
	return t
}

// Enabled reports whether the tracer actively records and exports spans.
func (t *Tracer) Enabled() bool { return t != nil && t.url != "" }

// Exported returns the count of spans successfully accepted by the OTLP endpoint.
func (t *Tracer) Exported() uint64 {
	if t == nil {
		return 0
	}
	return t.exported.Load()
}

// Dropped returns the count of spans dropped due to queue saturation or export error.
func (t *Tracer) Dropped() uint64 {
	if t == nil {
		return 0
	}
	return t.dropped.Load()
}

// Start begins a span linked to traceParent (when valid) or starts a fresh trace.
// When t is nil/disabled, Start returns nil with zero allocations.
func (t *Tracer) Start(traceParent, name string, kind SpanKind) *Span {
	if t == nil || t.url == "" {
		return nil
	}
	return t.start(traceParent, name, kind)
}

func (t *Tracer) start(traceParent, name string, kind SpanKind) *Span {
	if t.closed.Load() {
		return nil
	}
	tid, pid, _, ok := ParseTraceParent(traceParent)
	if !ok {
		tid = NewTraceID()
		pid = ""
	}
	return &Span{
		tracer:       t,
		traceID:      tid,
		spanID:       NewSpanID(),
		parentSpanID: pid,
		name:         name,
		kind:         kind,
		start:        time.Now(),
	}
}

// StartChild begins a child span of parent (or falls back to fallbackTraceParent
// when parent is nil). Returns nil with zero allocations when t is disabled.
func (t *Tracer) StartChild(parent *Span, fallbackTraceParent, name string, kind SpanKind) *Span {
	if t == nil || t.url == "" {
		return nil
	}
	return t.startChild(parent, fallbackTraceParent, name, kind)
}

func (t *Tracer) startChild(parent *Span, fallbackTraceParent, name string, kind SpanKind) *Span {
	if t.closed.Load() {
		return nil
	}
	if parent == nil {
		return t.start(fallbackTraceParent, name, kind)
	}
	return &Span{
		tracer:       t,
		traceID:      parent.traceID,
		spanID:       NewSpanID(),
		parentSpanID: parent.spanID,
		name:         name,
		kind:         kind,
		start:        time.Now(),
	}
}

// Flush exports all currently queued spans synchronously or until ctx expires.
func (t *Tracer) Flush(ctx context.Context) error {
	if !t.Enabled() {
		return nil
	}
	reply := make(chan error, 1)
	select {
	case t.flushCh <- reply:
	case <-t.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-reply:
		return err
	case <-t.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown drains remaining queued spans and stops the background exporter.
func (t *Tracer) Shutdown(ctx context.Context) error {
	if !t.Enabled() {
		return nil
	}
	t.closed.Store(true)
	t.stopOnce.Do(func() { close(t.stopCh) })
	select {
	case <-t.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *Tracer) enqueue(s otlpSpan) {
	if t.closed.Load() {
		return
	}
	select {
	case t.ch <- s:
	default:
		t.dropped.Add(1)
	}
}

func (t *Tracer) loop() {
	defer close(t.doneCh)
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()

	batch := make([]otlpSpan, 0, t.batchSize)
	send := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := t.postBatch(batch)
		clear(batch)
		batch = batch[:0]
		return err
	}
	drainQueue := func() error {
		var firstErr error
		for {
			select {
			case s := <-t.ch:
				batch = append(batch, s)
				if len(batch) >= t.batchSize {
					if err := send(); err != nil && firstErr == nil {
						firstErr = err
					}
				}
			default:
				if err := send(); err != nil && firstErr == nil {
					firstErr = err
				}
				return firstErr
			}
		}
	}

	for {
		select {
		case s := <-t.ch:
			batch = append(batch, s)
			if len(batch) >= t.batchSize {
				_ = send()
			}
		case <-ticker.C:
			_ = send()
		case reply := <-t.flushCh:
			reply <- drainQueue()
		case <-t.stopCh:
			_ = drainQueue()
			return
		}
	}
}

func (t *Tracer) postBatch(spans []otlpSpan) error {
	payload := otlpExportRequest{
		ResourceSpans: []otlpResourceSpan{{
			Resource: otlpResource{
				Attributes: []otlpKeyValue{{
					Key:   "service.name",
					Value: otlpAnyValue{StringValue: &t.serviceName},
				}},
			},
			ScopeSpans: []otlpScopeSpan{{
				Scope: otlpScope{Name: otelScopeName},
				Spans: spans,
			}},
		}},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.dropped.Add(uint64(len(spans)))
		return err
	}
	reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, t.url, bytes.NewReader(body))
	if err != nil {
		t.dropped.Add(uint64(len(spans)))
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		t.dropped.Add(uint64(len(spans)))
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.dropped.Add(uint64(len(spans)))
		return &otlpHTTPError{status: resp.StatusCode}
	}
	t.exported.Add(uint64(len(spans)))
	return nil
}

type otlpHTTPError struct{ status int }

func (e *otlpHTTPError) Error() string { return "otlp export HTTP " + strconv.Itoa(e.status) }

// --- Span ---

// Span represents an in-flight trace span. All methods are nil-safe so disabled
// tracing incurs zero allocations and zero branches in callers.
type Span struct {
	tracer       *Tracer
	traceID      string
	spanID       string
	parentSpanID string
	name         string
	kind         SpanKind
	start        time.Time

	mu      sync.Mutex
	attrs   []otlpKeyValue
	errMsg  string
	isError bool
	ended   bool
}

// TraceID returns the 32-char hex trace ID, or "" when s is nil.
func (s *Span) TraceID() string {
	if s == nil {
		return ""
	}
	return s.traceID
}

// SpanID returns the 16-char hex span ID, or "" when s is nil.
func (s *Span) SpanID() string {
	if s == nil {
		return ""
	}
	return s.spanID
}

// ParentSpanID returns the 16-char hex parent span ID, or "" when s is nil or root.
func (s *Span) ParentSpanID() string {
	if s == nil {
		return ""
	}
	return s.parentSpanID
}

// TraceParent returns a W3C traceparent referencing this span, or fallback when s is nil.
func (s *Span) TraceParent(fallback string) string {
	if s == nil {
		return fallback
	}
	return FormatTraceParent(s.traceID, s.spanID, true)
}

// SetString records a string attribute on s.
func (s *Span) SetString(key, val string) {
	if s != nil {
		s.addAttr(key, otlpAnyValue{StringValue: new(val)})
	}
}

// SetInt records an int64 attribute on s (encoded as decimal string per OTLP JSON).
func (s *Span) SetInt(key string, val int64) {
	if s != nil {
		s.setInt(key, val)
	}
}

func (s *Span) setInt(key string, val int64) {
	sv := strconv.FormatInt(val, 10)
	s.addAttr(key, otlpAnyValue{IntValue: &sv})
}

// SetBool records a bool attribute on s.
func (s *Span) SetBool(key string, val bool) {
	if s != nil {
		s.addAttr(key, otlpAnyValue{BoolValue: new(val)})
	}
}

// SetFloat records a float64 attribute on s.
func (s *Span) SetFloat(key string, val float64) {
	if s != nil {
		s.addAttr(key, otlpAnyValue{DoubleValue: new(val)})
	}
}

func (s *Span) addAttr(key string, val otlpAnyValue) {
	s.mu.Lock()
	if !s.ended {
		s.attrs = append(s.attrs, otlpKeyValue{Key: key, Value: val})
	}
	s.mu.Unlock()
}

// SetError marks the span status as ERROR with message.
func (s *Span) SetError(message string) {
	if s != nil {
		s.setError(message)
	}
}

func (s *Span) setError(message string) {
	s.mu.Lock()
	if !s.ended {
		s.isError = true
		s.errMsg = message
	}
	s.mu.Unlock()
}

// End completes the span and enqueues it non-blockingly for OTLP export.
func (s *Span) End() {
	if s != nil {
		s.end()
	}
}

func (s *Span) end() {
	end := time.Now()
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	status := otlpStatus{Code: 1} // STATUS_CODE_OK
	if s.isError {
		status = otlpStatus{Code: 2, Message: s.errMsg} // STATUS_CODE_ERROR
	}
	out := otlpSpan{
		TraceID:           s.traceID,
		SpanID:            s.spanID,
		ParentSpanID:      s.parentSpanID,
		Name:              s.name,
		Kind:              int(s.kind),
		StartTimeUnixNano: strconv.FormatInt(s.start.UnixNano(), 10),
		EndTimeUnixNano:   strconv.FormatInt(end.UnixNano(), 10),
		Attributes:        s.attrs,
		Status:            status,
	}
	s.mu.Unlock()
	s.tracer.enqueue(out)
}

// --- OTLP Proto3 JSON wire types ---

type otlpExportRequest struct {
	ResourceSpans []otlpResourceSpan `json:"resourceSpans"`
}

type otlpResourceSpan struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	Kind              int            `json:"kind"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            otlpStatus     `json:"status"`
}

type otlpStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
}
