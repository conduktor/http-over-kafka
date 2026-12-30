// Package gateway is the only component application A sees. It authenticates
// the caller, resolves the operation from the service's OpenAPI document,
// sends mutations through Kafka and waits for B's response on this instance's
// reply topic, and proxies GETs straight to B (D8).
//
// What A observes must match a direct call to B: same status, same body bytes,
// same significant headers. Everything the gateway answers on its own (auth,
// routing, timeout, transport) is an RFC 9457 problem carrying X-Request-Id.
package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	gwRequestsTotal = telemetry.RegisterCounter(
		"hok_gateway_requests_total",
		"HTTP requests handled by the gateway, partitioned by service, mode and status.",
	)
	gwRequestDuration = telemetry.RegisterHistogram(
		"hok_gateway_request_duration_seconds",
		"End-to-end HTTP request handling duration in the gateway.",
		nil,
	)
	gwDroppedRepliesTotal = telemetry.RegisterCounter(
		"hok_gateway_dropped_replies_total",
		"Reply records dropped by the gateway (unauthentic, undecodable, or no waiting caller).",
	)
	gwObservedDroppedTotal = telemetry.RegisterCounter(
		"hok_gateway_observed_dropped_total",
		"Observed mutation results dropped without impacting HTTP callers.",
	)
	gwUndeclaredPassthroughsTotal = telemetry.RegisterCounter(
		"hok_gateway_undeclared_passthroughs_total",
		"Requests proxied directly because PassthroughUndeclared was enabled.",
	)
	gwObservedQueueBytes = telemetry.RegisterGauge(
		"hok_gateway_observed_queue_bytes",
		"Approximate bytes currently buffered in the gateway ModeObserve async queue.",
	)
)

var statusCodeStrings = func() [600]string {
	var t [600]string
	for i := 100; i < len(t); i++ {
		t[i] = strconv.Itoa(i)
	}
	return t
}()

func statusString(code int) string {
	if code >= 100 && code < len(statusCodeStrings) {
		return statusCodeStrings[code]
	}
	return strconv.Itoa(code)
}

var bodyBufPool = sync.Pool{
	New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) },
}

func readBoundedBody(r io.Reader) ([]byte, error) {
	buf := bodyBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 64<<10 {
			bodyBufPool.Put(buf)
		}
	}()
	_, err := buf.ReadFrom(r)
	if buf.Len() == 0 {
		return nil, err
	}
	return bytes.Clone(buf.Bytes()), err
}

// Service is one upstream B: its routing table and, for GET/observe/undeclared
// passthrough, its base URL.
type Service struct {
	Spec     *apispec.Service
	Upstream *url.URL
	// Credentials are the service's own credentials, by securityScheme name,
	// injected on passthrough and observe calls whose operation requires them
	// (D12). Never the caller's.
	Credentials apispec.Credentials
	// PassthroughUndeclared proxies paths or methods not declared in Spec
	// straight to Upstream instead of answering 404/405, for brownfield
	// onboarding where the OpenAPI file covers only part of B's surface.
	PassthroughUndeclared bool
}

type Config struct {
	// Instance must be stable across restarts (D11): it names the reply topic.
	Instance string
	Services []Service
	Auth     *Authenticator
	// Signer signs commands and observed results (gateway role).
	Signer *identity.Signer
	// TrustedGatewayKeys optionally trusts peer or rotated gateway public keys
	// (unioned with Signer.Self()) when verifying replicated async status
	// records on http.async-status.
	TrustedGatewayKeys identity.TrustedKeys
	// BridgeKeys authenticate Responses (D10): anything else on the reply
	// topic is dropped and never reaches a caller.
	BridgeKeys identity.TrustedKeys
	Brokers    []string
	// Timeout is how long the caller waits before a 504. The command keeps
	// living after it (D4).
	Timeout time.Duration
	// CommandTTL is how long after issue the bridge may still call B. It must
	// exceed Timeout and stay within wire.DefaultMaxTTL.
	CommandTTL time.Duration
	// Partitions of a service command topic when this gateway creates it.
	// Existing topics are never altered.
	Partitions int32
	// Transport is used for GET/observe passthrough; nil means a pooled default.
	Transport http.RoundTripper
	// UpstreamTLS optionally configures custom CA trust and/or live-reloading
	// client mTLS certificates for outbound HTTPS calls to upstream services.
	UpstreamTLS *tls.Config
	Logger      *slog.Logger
	// OnTiming, when set, receives the gateway-side timing of every mutation
	// that got a response. For latency analysis.
	OnTiming func(Timing)
	// ObserveQueueSize bounds the non-blocking async queue for ModeObserve
	// result records (0 means 4096).
	ObserveQueueSize int
	// ObserveMaxQueueBytes bounds the total approximate memory buffered in the
	// ModeObserve async queue (0 means 64 MiB).
	ObserveMaxQueueBytes int64
	// AsyncCacheSize bounds the LRU status cache for ModeAsync requests
	// (0 means 16384).
	AsyncCacheSize int
	// AsyncCacheTTL is how long ModeAsync status entries remain queryable
	// (0 means 1h).
	AsyncCacheTTL time.Duration
	// AllowEmptyServices permits starting a Gateway with zero static Services
	// when services will be registered dynamically via SyncDynamicServices
	// (e.g. from HOK_DYNAMIC_SPEC_DIR managed by hok-operator).
	AllowEmptyServices bool
	// ReadModelMaxEntities sets a global default entity cap per x-conduktor-read-model
	// topic projector when the OpenAPI operation leaves maxEntities unset (0 = unbounded).
	ReadModelMaxEntities int
	// ReadModelMaxBytes sets a global default compressed memory cap per x-conduktor-read-model
	// topic projector when the OpenAPI operation leaves maxBytes unset (0 = unbounded).
	ReadModelMaxBytes int64
	// WebhookSecrets maps secretRef names declared in x-conduktor-webhook or
	// x-conduktor-callback to active (and optionally rotated) HMAC secrets.
	WebhookSecrets map[string][]string
	// CallbackAllowlist lists permitted host[:port] or *.domain patterns for
	// caller-supplied X-Callback-Url headers on ModeAsync operations.
	CallbackAllowlist []string
}

// Timing splits a mutation's time in the gateway.
type Timing struct {
	// Produce is from handler start to the broker's ack of the command
	// (body read, signing, produce with acks=all).
	Produce time.Duration
	// Total is from handler start to the Response being received. Total minus
	// Produce is the bridge, B, the reply produce and this instance's fetch.
	Total time.Duration
}

type Gateway struct {
	cfg                    Config
	log                    *slog.Logger
	servicesMu             sync.Mutex
	servicesSnap           atomic.Pointer[map[string]*service]
	staticServices         map[string]bool
	projMu                 sync.RWMutex
	projCtx                context.Context
	projWG                 sync.WaitGroup
	projectors             map[string]*topicProjector
	rateLimiter            *callerRateLimiter
	replies                *replies
	asyncStatuses          *asyncCache
	callbackClient         *http.Client
	callbackSem            chan struct{}
	callbackWG             sync.WaitGroup
	observeClient          *http.Client
	observedCh             chan queuedObserved
	obsMaxQueueBytes       int64
	obsQueuedBytes         atomic.Int64
	obsMu                  sync.Mutex
	obsAccepting           bool
	tracer                 *telemetry.Tracer
	kafkaRequired          atomic.Bool
	hasAsync               atomic.Bool
	asyncRuntimeMu         sync.Mutex
	asyncRunning           bool
	asyncConsumer          *kgo.Client
	asyncWG                sync.WaitGroup
	running                atomic.Bool
	runID                  atomic.Pointer[string]
	producer               atomic.Pointer[kgo.Client]
	asyncProgressMu        sync.Mutex
	asyncProgressCond      *sync.Cond
	asyncAppliedOffset     atomic.Int64
	dropped                atomic.Int64
	observedDropped        atomic.Int64
	undeclaredPassthroughs atomic.Int64
}

type serviceState struct {
	Spec    *apispec.Service
	Secrets secretFilter
}

type service struct {
	Service
	state atomic.Pointer[serviceState]
	proxy http.Handler
}

func (s *service) current() *serviceState { return s.state.Load() }

func New(cfg Config) (*Gateway, error) {
	var errs []error
	if err := wire.ValidateName("gateway instance", cfg.Instance); err != nil {
		errs = append(errs, err)
	}
	if cfg.Auth == nil || cfg.Signer == nil || len(cfg.Brokers) == 0 || (len(cfg.Services) == 0 && !cfg.AllowEmptyServices) {
		errs = append(errs, errors.New("auth, signer, brokers and at least one service are required"))
	}
	if cfg.Signer != nil && cfg.Signer.Role() != identity.RoleGateway {
		errs = append(errs, fmt.Errorf("signer has role %q, commands need %q", cfg.Signer.Role(), identity.RoleGateway))
	}
	if !cfg.TrustedGatewayKeys.IsZero() && cfg.TrustedGatewayKeys.Role() != identity.RoleGateway {
		errs = append(errs, fmt.Errorf("trusted gateway keys must have role %q (have %q)", identity.RoleGateway, cfg.TrustedGatewayKeys.Role()))
	}
	if cfg.BridgeKeys.Role() != identity.RoleBridge {
		errs = append(errs, fmt.Errorf("bridge keys required to authenticate responses (have role %q)", cfg.BridgeKeys.Role()))
	}
	if cfg.Timeout <= 0 || cfg.CommandTTL <= cfg.Timeout || cfg.CommandTTL > wire.DefaultMaxTTL {
		errs = append(errs, fmt.Errorf("need 0 < timeout (%s) < command TTL (%s) <= %s", cfg.Timeout, cfg.CommandTTL, wire.DefaultMaxTTL))
	}
	if cfg.Partitions <= 0 {
		errs = append(errs, errors.New("partitions must be positive"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("gateway config: %w", err)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.MaxIdleConnsPerHost = 256
		// As the bridge: the caller's Accept-Encoding is forwarded as is; Go
		// adding its own would decompress and drop Content-Encoding.
		t.DisableCompression = true
		if cfg.UpstreamTLS != nil {
			t.TLSClientConfig = cfg.UpstreamTLS
		}
		cfg.Transport = t
	}
	qSize := cfg.ObserveQueueSize
	if qSize <= 0 {
		qSize = defaultObserveQueueSize
	}
	qBytes := cfg.ObserveMaxQueueBytes
	if qBytes <= 0 {
		qBytes = defaultObserveMaxQueueBytes
	}
	initialServices := make(map[string]*service, len(cfg.Services))
	staticServices := make(map[string]bool, len(cfg.Services))
	g := &Gateway{
		cfg:            cfg,
		log:            cfg.Logger,
		staticServices: staticServices,
		projectors:     map[string]*topicProjector{},
		rateLimiter:    newCallerRateLimiter(),
		replies:        newReplies(),
		asyncStatuses:  newAsyncCache(cfg.AsyncCacheSize, cfg.AsyncCacheTTL),
		callbackClient: &http.Client{Timeout: callbackHTTPTimeout, Transport: cfg.Transport},
		callbackSem:    make(chan struct{}, 32),
		observeClient: &http.Client{
			Transport:     cfg.Transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		observedCh:       make(chan queuedObserved, qSize),
		obsMaxQueueBytes: qBytes,
	}
	g.asyncProgressCond = sync.NewCond(&g.asyncProgressMu)
	if cfg.AllowEmptyServices && len(cfg.Services) == 0 {
		g.kafkaRequired.Store(true)
	}

	for _, s := range cfg.Services {
		name := s.Spec.Name()
		if _, dup := initialServices[name]; dup {
			return nil, fmt.Errorf("gateway config: service %q configured twice", name)
		}
		svc, err := g.buildService(s)
		if err != nil {
			return nil, fmt.Errorf("gateway config: %w", err)
		}
		initialServices[name] = svc
		staticServices[name] = true
		for _, op := range s.Spec.Operations() {
			if op.Transported() {
				if op.Mode == apispec.ModeSync || op.Mode == apispec.ModeAsync {
					g.kafkaRequired.Store(true)
				}
				if op.Mode == apispec.ModeAsync {
					g.hasAsync.Store(true)
				}
			}
			if op.ReadModel == nil {
				continue
			}
			if op.ReadModel.OnUnavailable == apispec.OnUnavailableFail {
				g.kafkaRequired.Store(true)
			}
			projKey := op.ReadModel.ProjectionKey()
			proj, exists := g.projectors[projKey]
			if !exists {
				proj = newTopicProjector(projKey, op.ReadModel, cfg.Brokers, cfg.Logger, cfg.ReadModelMaxEntities, cfg.ReadModelMaxBytes)
				g.projectors[projKey] = proj
			}
			proj.registerOp(op.ReadModel)
		}
	}
	g.servicesSnap.Store(&initialServices)
	// Start the OTLP exporter only after all validation succeeds so a rejected
	// config never leaks a background loop.
	g.tracer = telemetry.TracerFromEnv("hok-gateway")
	return g, nil
}

func (g *Gateway) currentServices() map[string]*service {
	m := g.servicesSnap.Load()
	if m == nil {
		return nil
	}
	return *m
}

func (g *Gateway) lookupService(name string) (*service, bool) {
	m := g.servicesSnap.Load()
	if m == nil {
		return nil, false
	}
	svc, ok := (*m)[name]
	return svc, ok
}

func (g *Gateway) buildService(s Service) (*service, error) {
	if s.Spec == nil {
		return nil, errors.New("service spec is nil")
	}
	name := s.Spec.Name()
	hasUpstream := s.Upstream != nil && s.Upstream.Scheme != "" && s.Upstream.Host != ""
	hasMalformedUpstream := s.Upstream != nil && s.Upstream.String() != "" && !hasUpstream
	if hasMalformedUpstream || (serviceNeedsUpstream(s) && !hasUpstream) {
		return nil, fmt.Errorf("service %q needs an absolute upstream URL", name)
	}
	// The gateway calls B directly only for operations with a direct HTTP
	// path (unmaterialized reads, read-model passthrough fallbacks, and
	// observe-mode mutations); the bridge checks sync/async mutations.
	if err := s.Credentials.Check(s.Spec, opCallsUpstream); err != nil {
		return nil, err
	}
	svc := &service{Service: s}
	svc.state.Store(&serviceState{Spec: s.Spec, Secrets: newSecretFilter(s.Spec.Secrets())})
	if hasUpstream {
		svc.proxy = g.newPassthrough(svc)
	}
	return svc, nil
}

// Close flushes and stops the gateway's background telemetry exporter. Run
// calls Close automatically before returning; callers that construct a Gateway
// with New and never call Run should call Close when done.
func (g *Gateway) Close() error {
	if g.tracer == nil {
		return nil
	}
	sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return g.tracer.Shutdown(sctx)
}

func opCallsUpstream(op *apispec.Operation) bool {
	if op.Transported() {
		return op.Mode == apispec.ModeObserve
	}
	return op.ReadModel == nil ||
		op.ReadModel.OnUnavailable != apispec.OnUnavailableFail ||
		op.ReadModel.OnMiss != apispec.OnMissNotFound
}

func serviceNeedsUpstream(s Service) bool {
	return s.PassthroughUndeclared ||
		len(s.Spec.Operations()) == 0 ||
		slices.ContainsFunc(s.Spec.Operations(), opCallsUpstream)
}

func (g *Gateway) needsKafka() bool { return g.kafkaRequired.Load() }

// UpdateServiceSpec atomically hot-reloads the OpenAPI contract for an
// already-configured service without dropping active HTTP connections. Any
// invalid contract or unsatisfied credential check fails closed while leaving
// the previous contract active.
func (g *Gateway) UpdateServiceSpec(name string, newSpec *apispec.Service) error {
	g.servicesMu.Lock()
	defer g.servicesMu.Unlock()

	svc, ok := g.currentServices()[name]
	if !ok {
		return fmt.Errorf("gateway reload: unknown service %q", name)
	}
	if newSpec == nil || newSpec.Name() != name {
		return fmt.Errorf("gateway reload: spec service mismatch for %q", name)
	}
	cand := svc.Service
	cand.Spec = newSpec
	if serviceNeedsUpstream(cand) && svc.proxy == nil {
		return fmt.Errorf("gateway reload: service %q needs an absolute upstream URL", name)
	}
	if err := svc.Credentials.Check(newSpec, opCallsUpstream); err != nil {
		return fmt.Errorf("gateway reload: %w", err)
	}

	if err := g.activateSpecRuntime(name, newSpec, false); err != nil {
		return fmt.Errorf("gateway reload: %w", err)
	}

	svc.state.Store(&serviceState{
		Spec:    newSpec,
		Secrets: newSecretFilter(newSpec.Secrets()),
	})
	return nil
}

// SyncDynamicServices atomically reconciles the set of dynamically onboarded
// services (for example from BridgedService CRs projected by hok-operator)
// without dropping active HTTP connections or altering static startup services.
// Dynamic services omitted from dynamic are removed; invalid entries preserve
// any previously active dynamic route while returning a joined error.
func (g *Gateway) SyncDynamicServices(dynamic []Service) error {
	g.servicesMu.Lock()
	defer g.servicesMu.Unlock()

	prev := g.currentServices()
	next := make(map[string]*service, len(g.staticServices)+len(dynamic))
	for name := range g.staticServices {
		if svc, ok := prev[name]; ok {
			next[name] = svc
		}
	}

	seenDynamic := make(map[string]bool, len(dynamic))
	var errs []error
	for _, s := range dynamic {
		if s.Spec == nil {
			errs = append(errs, errors.New("dynamic service has nil spec"))
			continue
		}
		name := s.Spec.Name()
		if g.staticServices[name] {
			errs = append(errs, fmt.Errorf("dynamic service %q conflicts with static service", name))
			continue
		}
		if seenDynamic[name] {
			errs = append(errs, fmt.Errorf("dynamic service %q configured twice", name))
			continue
		}
		seenDynamic[name] = true

		svc, err := g.buildService(s)
		if err != nil {
			if oldSvc, wasActive := prev[name]; wasActive {
				next[name] = oldSvc
			}
			errs = append(errs, fmt.Errorf("dynamic service %q: %w", name, err))
			continue
		}
		_, existed := prev[name]
		if err := g.activateSpecRuntime(name, s.Spec, !existed); err != nil {
			if oldSvc, wasActive := prev[name]; wasActive {
				next[name] = oldSvc
			}
			errs = append(errs, fmt.Errorf("dynamic service %q: %w", name, err))
			continue
		}
		next[name] = svc
	}

	g.servicesSnap.Store(&next)
	return errors.Join(errs...)
}

func (g *Gateway) activateSpecRuntime(name string, newSpec *apispec.Service, ensureCmdTopic bool) error {
	producer := g.producer.Load()
	if producer != nil {
		var topics []kafkaenv.Topic
		if ensureCmdTopic {
			topics = append(topics, kafkaenv.CommandTopic(name, g.cfg.Partitions))
		}
		if serviceHasMode(newSpec, apispec.ModeObserve) {
			topics = append(topics, kafkaenv.ResultTopic(name, g.cfg.Partitions))
		}
		if len(topics) > 0 {
			tctx, cancel := context.WithTimeout(context.Background(), prepareTimeout)
			err := kafkaenv.EnsureTopics(tctx, kadm.NewClient(producer), topics...)
			cancel()
			if err != nil {
				return fmt.Errorf("ensure service topics: %w", err)
			}
		}
	}

	needAsync := false
	for _, op := range newSpec.Operations() {
		if op.Transported() {
			if op.Mode == apispec.ModeSync || op.Mode == apispec.ModeAsync {
				g.kafkaRequired.Store(true)
			}
			if op.Mode == apispec.ModeAsync {
				needAsync = true
				g.hasAsync.Store(true)
			}
		}
		if op.ReadModel != nil && op.ReadModel.OnUnavailable == apispec.OnUnavailableFail {
			g.kafkaRequired.Store(true)
		}
	}
	if needAsync && producer != nil {
		if err := g.ensureAsyncRuntime(producer); err != nil {
			return fmt.Errorf("start async status consumer: %w", err)
		}
	}

	g.projMu.Lock()
	for _, op := range newSpec.Operations() {
		if op.ReadModel == nil {
			continue
		}
		projKey := op.ReadModel.ProjectionKey()
		proj, exists := g.projectors[projKey]
		if !exists {
			proj = newTopicProjector(projKey, op.ReadModel, g.cfg.Brokers, g.log, g.cfg.ReadModelMaxEntities, g.cfg.ReadModelMaxBytes)
			proj.registerOp(op.ReadModel)
			g.projectors[projKey] = proj
			if g.projCtx != nil {
				runCtx := g.projCtx
				g.projWG.Add(1)
				go func(p *topicProjector) {
					defer g.projWG.Done()
					p.run(runCtx)
				}(proj)
			}
			continue
		}
		proj.registerOp(op.ReadModel)
	}
	g.projMu.Unlock()
	return nil
}

func (g *Gateway) ensureAsyncRuntime(producer *kgo.Client) error {
	g.asyncRuntimeMu.Lock()
	defer g.asyncRuntimeMu.Unlock()
	if g.asyncRunning {
		return nil
	}
	g.projMu.RLock()
	runCtx := g.projCtx
	g.projMu.RUnlock()
	if runCtx == nil {
		return nil
	}
	tctx, cancel := context.WithTimeout(runCtx, prepareTimeout)
	err := kafkaenv.EnsureTopics(tctx, kadm.NewClient(producer), asyncStatusTopicDef())
	cancel()
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(g.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			asyncStatusTopic: {0: kgo.NewOffset().AtStart()},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return err
	}
	runID := g.currentRunID()
	g.asyncConsumer = cl
	g.asyncRunning = true
	g.asyncWG.Add(1)
	go func() {
		defer g.asyncWG.Done()
		g.consumeAsyncStatus(runCtx, cl, runID)
	}()
	return nil
}

// KafkaConnected reports whether the gateway has provisioned its Kafka topics,
// caught up any replicated async state, and opened its producer and reply
// consumer.
func (g *Gateway) KafkaConnected() bool { return g.producer.Load() != nil }

// Ready reports whether the gateway can serve its configured routes. Services
// using ModeSync, ModeAsync, or fail-closed read models require Kafka; pure
// ModeObserve / passthrough rollouts are ready as soon as Run is active even
// while Kafka is unreachable.
func (g *Gateway) Ready() bool {
	return g.KafkaConnected() || (!g.needsKafka() && g.running.Load())
}

func (g *Gateway) currentRunID() string {
	if p := g.runID.Load(); p != nil {
		return *p
	}
	return ""
}

// Pending is the number of requests waiting for a Response.
func (g *Gateway) Pending() int { return g.replies.len() }

// DroppedReplies counts records read from the reply topic that reached no
// caller: no waiting connection (caller timed out or left, or a previous
// process sent the command), or not an authentic, decodable Response.
func (g *Gateway) DroppedReplies() int64 { return g.dropped.Load() }

// ObservedDropped counts ModeObserve results that could not be queued or
// produced to Kafka. Callers are never affected.
func (g *Gateway) ObservedDropped() int64 { return g.observedDropped.Load() }

// ObservedQueuedBytes reports the approximate bytes buffered in the ModeObserve queue.
func (g *Gateway) ObservedQueuedBytes() int64 { return g.obsQueuedBytes.Load() }

// UndeclaredPassthroughs counts requests proxied directly to B because
// Service.PassthroughUndeclared was enabled and the path or method was not in
// the OpenAPI document.
func (g *Gateway) UndeclaredPassthroughs() int64 { return g.undeclaredPassthroughs.Load() }

// Run connects to Kafka, retrying until it succeeds or ctx ends, then consumes
// this instance's reply topic until ctx ends. Until connected, transported
// sync/async mutations get 503; GETs and ModeObserve never block on Kafka.
func (g *Gateway) Run(ctx context.Context) error {
	defer func() { _ = g.Close() }()
	runID := wire.NewRequestID()
	g.runID.Store(&runID)
	defer g.runID.Store(nil)
	g.running.Store(true)
	defer g.running.Store(false)

	unregObsBytes := gwObservedQueueBytes.Func(telemetry.Labels{"instance": g.cfg.Instance}, func() float64 {
		return float64(g.obsQueuedBytes.Load())
	})
	defer unregObsBytes()

	g.projMu.Lock()
	g.projCtx = ctx
	projectorsByTopic := map[string][]*topicProjector{}
	initialProjs := make([]*topicProjector, 0, len(g.projectors))
	for _, proj := range g.projectors {
		projectorsByTopic[proj.topic] = append(projectorsByTopic[proj.topic], proj)
		initialProjs = append(initialProjs, proj)
	}
	for _, proj := range initialProjs {
		g.projWG.Add(1)
		go func(p *topicProjector) {
			defer g.projWG.Done()
			p.run(ctx)
		}(proj)
	}
	g.projMu.Unlock()

	for topic := range projectorsByTopic {
		t := topic
		unreg := gwReadModelEntities.Func(telemetry.Labels{"topic": t}, func() float64 {
			g.projMu.RLock()
			defer g.projMu.RUnlock()
			best := 0
			for _, p := range g.projectors {
				if p.topic == t {
					best = max(best, p.entityCount())
				}
			}
			return float64(best)
		})
		defer unreg()
		unregBytes := gwReadModelBytes.Func(telemetry.Labels{"topic": t}, func() float64 {
			g.projMu.RLock()
			defer g.projMu.RUnlock()
			best := int64(0)
			for _, p := range g.projectors {
				if p.topic == t {
					best = max(best, p.approxMemoryBytes())
				}
			}
			return float64(best)
		})
		defer unregBytes()
	}
	defer func() {
		g.projMu.Lock()
		g.projCtx = nil
		g.projMu.Unlock()
		g.projWG.Wait()
	}()

	clientOpts := kafkaenv.ClientOpts(g.cfg.Brokers,
		// franz-go lingers 10ms by default: pure latency for a request/reply
		// path. Batching still happens under load while requests are in flight.
		kgo.ProducerLinger(0),
		// Avoid 5s default metadata refresh throttling and 250ms initial retry
		// backoff right after startup topic creation so tight-timeout callers
		// (e.g. 250ms) succeed on the very first produce after Ready().
		kgo.MetadataMinAge(20*time.Millisecond),
		kgo.RetryBackoffFn(func(tries int) time.Duration {
			return min(time.Duration(tries)*20*time.Millisecond, 200*time.Millisecond)
		}),
		// Stated, not inherited: the bridge rejects a command whose partition
		// is not murmur2(key) % N (a signed command copied to another
		// partition would otherwise reach a second consumer and run twice).
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	producer, err := kgo.NewClient(clientOpts...)
	if err != nil {
		return err
	}
	producerClosed := false
	defer func() {
		if !producerClosed {
			producer.Close()
		}
	}()
	replyTopic := wire.ReplyTopic(g.cfg.Instance)

	var (
		offsets       prepareOffsets
		asyncConsumer *kgo.Client
	)
	for backoff := 250 * time.Millisecond; ; backoff = min(backoff*2, maxPrepareBackoff) {
		offsets, asyncConsumer, err = g.prepareAndCatchUp(ctx, producer, replyTopic, runID)
		if err == nil {
			break
		}
		g.log.Warn("kafka not ready, retrying", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}
	start := offsets.replyEnd

	defer func() {
		g.asyncRuntimeMu.Lock()
		ac := g.asyncConsumer
		g.asyncConsumer = nil
		g.asyncRunning = false
		g.asyncRuntimeMu.Unlock()
		if ac != nil {
			ac.Close()
		}
		g.asyncWG.Wait()
		g.callbackWG.Wait()
	}()
	if asyncConsumer != nil {
		g.asyncRuntimeMu.Lock()
		g.asyncConsumer = asyncConsumer
		g.asyncRunning = true
		g.asyncRuntimeMu.Unlock()
	}

	// Start at the end offset read above, not "at end" resolved lazily: any
	// Response to a command produced after Ready is at or past it. Older
	// Responses were already reconciled for ModeAsync above and otherwise
	// belong to sync connections that died with the previous process.
	consumer, err := kgo.NewClient(kafkaenv.ClientOpts(g.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{replyTopic: {0: kgo.NewOffset().At(start)}}),
		// The bridge writes Response, Result and dedup state in one
		// transaction. An aborted one (fenced zombie) is an outcome that never
		// happened: franz-go reads uncommitted by default, which would hand it
		// to A while the system records another.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)...)
	if err != nil {
		return err
	}
	defer consumer.Close()

	var (
		obsLoopWG     sync.WaitGroup
		obsInFlightWG sync.WaitGroup
	)
	g.obsMu.Lock()
	g.obsAccepting = true
	g.obsMu.Unlock()

	g.producer.Store(producer)
	producerClosed = true
	// Reconcile any dynamic service registered between prepare() and producer publication.
	g.servicesMu.Lock()
	for name, svc := range g.currentServices() {
		if !g.staticServices[name] {
			if err := g.activateSpecRuntime(name, svc.current().Spec, true); err != nil {
				g.log.Warn("ensure dynamic service topics after connect failed", "service", name, "err", err)
			}
		}
	}
	g.servicesMu.Unlock()
	defer func() {
		g.producer.Store(nil)
		g.wakeAsyncWaiters()
		obsLoopWG.Wait()
		producer.Close()
		obsInFlightWG.Wait()
	}()

	obsLoopWG.Add(1)
	go func() {
		defer obsLoopWG.Done()
		g.drainObserved(ctx, producer, &obsInFlightWG)
	}()

	if asyncConsumer != nil {
		g.asyncWG.Add(1)
		go func() {
			defer g.asyncWG.Done()
			g.consumeAsyncStatus(ctx, asyncConsumer, runID)
		}()
	}

	g.log.Info("gateway ready", "instance", g.cfg.Instance, "replyTopic", replyTopic, "startOffset", start)

	for {
		fs := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fs.EachError(func(t string, p int32, err error) {
			g.log.Error("reply fetch", "topic", t, "partition", p, "err", err)
		})
		fs.EachRecord(func(rec *kgo.Record) {
			reqID := string(rec.Key)
			var (
				resp wire.Response
				err  error
			)
			if svcName, ok := g.replies.serviceOf(reqID); ok {
				resp, err = wire.DecodeResponseForService(rec, g.cfg.BridgeKeys, svcName)
			} else if svcName, ok := g.asyncStatuses.serviceOf(reqID); ok {
				resp, err = wire.DecodeResponseForService(rec, g.cfg.BridgeKeys, svcName)
			} else {
				resp, err = wire.DecodeResponse(rec, g.cfg.BridgeKeys)
			}
			if err != nil {
				// Forged, altered or undecodable: never delivered, and the
				// waiter keeps waiting for the genuine Response (504 if none
				// comes, which is exactly what the caller should be told).
				g.dropped.Add(1)
				gwDroppedRepliesTotal.Inc(telemetry.Labels{"instance": g.cfg.Instance, "reason": "invalid"})
				msg := "reply undecodable, dropped"
				if errors.Is(err, wire.ErrNotAuthentic) {
					msg = "response not authentic, dropped"
				}
				// The record key is the requestId it claims to answer.
				g.log.Error(msg, "requestId", reqID, "offset", rec.Offset, "err", err)
				return
			}
			if !g.replies.deliver(resp) {
				now := time.Now()
				if entry, transitioned, matched := g.asyncStatuses.complete(resp, now); matched {
					if transitioned {
						g.publishAsyncStatus(producer, entry, now, runID)
						g.enqueueAsyncCallback(entry, now)
					}
					return
				}
				g.dropped.Add(1)
				gwDroppedRepliesTotal.Inc(telemetry.Labels{"instance": g.cfg.Instance, "reason": "unawaited"})
				g.log.Info("reply for no waiting connection dropped (caller timed out, left, or previous process)",
					"requestId", resp.RequestID, "status", resp.Status, "fault", resp.Fault)
			}
		})
	}
}

// Startup retries. A paused broker resumes the hung attempt itself; a dead
// one fails attempts fast, so the gap between Kafka returning and readiness
// is bounded by maxPrepareBackoff (+ prepareTimeout if a connection hangs).
// Topic creation is idempotent: an attempt timing out after the broker
// created the topics leaves the next one with nothing slow to do.
const (
	prepareTimeout    = 3 * time.Second
	maxPrepareBackoff = 2 * time.Second
)

type prepareOffsets struct {
	replyStart int64
	replyEnd   int64
	asyncStart int64
	asyncEnd   int64
}

func (g *Gateway) prepareAndCatchUp(ctx context.Context, producer *kgo.Client, replyTopic, runID string) (prepareOffsets, *kgo.Client, error) {
	offsets, err := g.prepare(ctx, kadm.NewClient(producer), replyTopic)
	if err != nil {
		return prepareOffsets{}, nil, err
	}
	initReq := kmsg.NewPtrInitProducerIDRequest()
	initResp, err := initReq.RequestWith(ctx, producer)
	if err != nil {
		return prepareOffsets{}, nil, err
	}
	if err := kerr.ErrorForCode(initResp.ErrorCode); err != nil {
		return prepareOffsets{}, nil, fmt.Errorf("init producer id: %w", err)
	}
	if !g.hasAsync.Load() {
		return offsets, nil, nil
	}
	g.resetAsyncAppliedOffset()
	asyncConsumer, err := kgo.NewClient(kafkaenv.ClientOpts(g.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			asyncStatusTopic: {0: kgo.NewOffset().AtStart()},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return prepareOffsets{}, nil, err
	}
	if err := g.catchUpAsyncStatus(ctx, asyncConsumer, offsets.asyncStart, offsets.asyncEnd); err != nil {
		asyncConsumer.Close()
		return prepareOffsets{}, nil, err
	}
	if err := g.scanReplyTopicForAsync(ctx, producer, replyTopic, offsets.replyStart, offsets.replyEnd, runID); err != nil {
		asyncConsumer.Close()
		return prepareOffsets{}, nil, err
	}
	return offsets, asyncConsumer, nil
}

func (g *Gateway) prepare(ctx context.Context, adm *kadm.Client, replyTopic string) (prepareOffsets, error) {
	ctx, cancel := context.WithTimeout(ctx, prepareTimeout)
	defer cancel()
	// Each topic has one creator, its producer: the gateway creates the
	// command topics and its reply topic, plus http.results.<svc> only when a
	// service declares at least one ModeObserve operation (where the gateway
	// itself produces TypeObservedResult without needing a bridge), and
	// http.async-status when any service declares at least one ModeAsync
	// operation.
	topics := []kafkaenv.Topic{kafkaenv.ReplyTopic(g.cfg.Instance)}
	for name, svc := range g.currentServices() {
		topics = append(topics, kafkaenv.CommandTopic(name, g.cfg.Partitions))
		if serviceHasMode(svc.current().Spec, apispec.ModeObserve) {
			topics = append(topics, kafkaenv.ResultTopic(name, g.cfg.Partitions))
		}
	}
	useAsync := g.hasAsync.Load()
	if useAsync {
		topics = append(topics, asyncStatusTopicDef())
	}
	if err := kafkaenv.EnsureTopics(ctx, adm, topics...); err != nil {
		return prepareOffsets{}, err
	}
	allTopicNames := make([]string, 0, len(topics))
	for _, tp := range topics {
		allTopicNames = append(allTopicNames, tp.Name)
	}
	offsetTopics := []string{replyTopic}
	if useAsync {
		offsetTopics = append(offsetTopics, asyncStatusTopic)
	}
	starts, err := adm.ListStartOffsets(ctx, offsetTopics...)
	if err != nil {
		return prepareOffsets{}, err
	}
	ends, err := adm.ListEndOffsets(ctx, allTopicNames...)
	if err != nil {
		return prepareOffsets{}, err
	}
	var leaderErr error
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil && leaderErr == nil {
			leaderErr = fmt.Errorf("topic %s partition %d not ready: %w", o.Topic, o.Partition, o.Err)
		}
	})
	if leaderErr != nil {
		return prepareOffsets{}, leaderErr
	}
	rs, ok1 := starts.Lookup(replyTopic, 0)
	re, ok2 := ends.Lookup(replyTopic, 0)
	if !ok1 || !ok2 {
		return prepareOffsets{}, fmt.Errorf("no offsets for %s", replyTopic)
	}
	if err := errors.Join(rs.Err, re.Err); err != nil {
		return prepareOffsets{}, err
	}
	out := prepareOffsets{replyStart: rs.Offset, replyEnd: re.Offset}
	if useAsync {
		as, ok1 := starts.Lookup(asyncStatusTopic, 0)
		ae, ok2 := ends.Lookup(asyncStatusTopic, 0)
		if !ok1 || !ok2 {
			return prepareOffsets{}, fmt.Errorf("no offsets for %s", asyncStatusTopic)
		}
		if err := errors.Join(as.Err, ae.Err); err != nil {
			return prepareOffsets{}, err
		}
		out.asyncStart = as.Offset
		out.asyncEnd = ae.Offset
	}
	return out, nil
}

func serviceHasMode(spec *apispec.Service, m apispec.Mode) bool {
	for _, op := range spec.Operations() {
		if op.Mode == m {
			return true
		}
	}
	return false
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Never derived from the request: a caller choosing ids could collide with
	// another caller's request and receive its response.
	requestID := wire.NewRequestID()
	start := time.Now()

	if strings.HasPrefix(r.URL.EscapedPath(), asyncRequestsPrefix) {
		g.serveAsyncStatus(w, r, requestID)
		return
	}

	svc, ok := g.lookupService(serviceName(r.Host))
	if !ok {
		writeProblem(w, requestID, http.StatusNotFound, ProblemUnknownService, "Unknown service",
			fmt.Sprintf("no service is routed for host %q", r.Host))
		return
	}
	st := svc.current()
	svcName := st.Spec.Name()
	sw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	w = sw
	modeLabel := "rejected"
	span := g.tracer.Start(r.Header.Get("traceparent"), "gateway.http", telemetry.SpanKindServer)
	span.SetString("hok.service", svcName)
	span.SetString("hok.request_id", requestID)
	span.SetString("http.request.method", r.Method)
	defer func() {
		elapsed := time.Since(start)
		codeStr := statusString(sw.status)
		labels := telemetry.Labels{
			"service": svcName,
			"mode":    modeLabel,
			"status":  codeStr,
		}
		gwRequestsTotal.Inc(labels)
		gwRequestDuration.ObserveDuration(telemetry.Labels{"service": svcName, "mode": modeLabel}, elapsed)
		span.SetString("hok.mode", modeLabel)
		span.SetInt("http.response.status_code", int64(sw.status))
		if sw.status >= 500 {
			span.SetError("HTTP " + codeStr)
		}
		span.End()
	}()

	match, resolveErr := st.Spec.Resolve(r.Method, r.URL.EscapedPath())
	if resolveErr != nil && r.Method == http.MethodHead {
		var mna *apispec.MethodNotAllowedError
		if errors.As(resolveErr, &mna) {
			// Serve HEAD via the GET operation only when no explicit HEAD route exists.
			match, resolveErr = st.Spec.Resolve(http.MethodGet, r.URL.EscapedPath())
		}
	}

	var caller wire.Caller
	if resolveErr == nil && match.Operation.Webhook != nil {
		var ok bool
		caller, ok = g.authenticateWebhook(w, r, requestID, svcName, match.Operation.Webhook, start)
		if !ok {
			return
		}
	} else {
		var err error
		caller, err = g.cfg.Auth.Authenticate(r)
		if err != nil {
			var ae *authError
			errors.As(err, &ae)
			w.Header().Set("WWW-Authenticate", ae.challenge())
			writeProblem(w, requestID, http.StatusUnauthorized, ProblemUnauthorized, "Unauthorized", ae.detail)
			return
		}
	}
	if resolveErr != nil {
		err := resolveErr
		if svc.PassthroughUndeclared && (errors.Is(err, apispec.ErrNoOperation) || errors.Is(err, apispec.ErrMethodNotAllowed)) {
			if !g.enforcePolicy(w, r, requestID, svcName, "_undeclared", wire.IsMutation(r.Method), st.Spec.Policy(), caller, start) {
				return
			}
			modeLabel = "undeclared"
			g.undeclaredPassthroughs.Add(1)
			gwUndeclaredPassthroughsTotal.Inc(telemetry.Labels{"instance": g.cfg.Instance, "service": svcName})
			g.passthrough(w, r, requestID, svc, nil, caller)
			return
		}
		var mna *apispec.MethodNotAllowedError
		if errors.As(err, &mna) {
			allow := mna.Allow
			if slices.Contains(allow, http.MethodGet) && !slices.Contains(allow, http.MethodHead) {
				allow = append(slices.Clone(allow), http.MethodHead)
				slices.Sort(allow)
			}
			w.Header().Set("Allow", strings.Join(allow, ", "))
			writeProblem(w, requestID, http.StatusMethodNotAllowed, ProblemMethodNotAllowed, "Method not allowed",
				r.Method+" is not declared on this path")
			return
		}
		writeProblem(w, requestID, http.StatusNotFound, ProblemNoOperation, "No such operation",
			svcName+" declares no operation for this path")
		return
	}
	span.SetString("hok.operation", match.Operation.ID)
	opScope := match.Operation.ID
	if opScope == "" {
		opScope = match.Operation.Method + ":" + match.Operation.PathTemplate
	}
	if !g.enforcePolicy(w, r, requestID, svcName, opScope, match.Operation.Transported(), match.Operation.Policy, caller, start) {
		return
	}
	if !match.Operation.Transported() {
		if match.Operation.ReadModel != nil {
			modeLabel = "readmodel"
			g.serveReadModel(w, r, requestID, svc, match, caller)
			return
		}
		modeLabel = "passthrough"
		g.passthrough(w, r, requestID, svc, match.Operation, caller)
		return
	}
	switch match.Operation.Mode {
	case apispec.ModeObserve:
		modeLabel = "observe"
		g.observe(w, r, requestID, svc, match, caller)
	case apispec.ModeAsync:
		modeLabel = "async"
		g.mutateAsync(w, r, requestID, svc, match, caller)
	default:
		modeLabel = "sync"
		g.mutate(w, r, requestID, svc, match, caller)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	if !sr.wrote {
		sr.status = code
		sr.wrote = true
	}
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(b []byte) (int, error) {
	if !sr.wrote {
		sr.wrote = true
	}
	return sr.ResponseWriter.Write(b)
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter { return sr.ResponseWriter }

func (sr *statusRecorder) Flush() {
	_ = http.NewResponseController(sr.ResponseWriter).Flush()
}

// serviceName maps "orders", "orders:8080" or "orders.internal" to "orders":
// A keeps calling its usual hostname, resolved to the gateway.
func serviceName(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	name, _, _ := strings.Cut(strings.ToLower(host), ".")
	return name
}

func (g *Gateway) buildSignedCommand(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller, start time.Time) (wire.Command, *kgo.Record, bool) {
	log := g.log.With("requestId", requestID, "operation", match.Operation.ID)
	keys := r.Header.Values(wire.IdempotencyKeyHeader)
	if len(keys) > 1 {
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "multiple Idempotency-Key headers")
		return wire.Command{}, nil, false
	}
	var idemKey string
	if len(keys) == 1 {
		idemKey = keys[0]
		if err := wire.ValidateIdempotencyKey(idemKey); err != nil || idemKey == "" {
			writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request",
				"Idempotency-Key must be 1 to 255 printable ASCII characters")
			return wire.Command{}, nil, false
		}
	}
	body, err := readBoundedBody(http.MaxBytesReader(w, r.Body, wire.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeProblem(w, requestID, http.StatusRequestEntityTooLarge, ProblemPayloadTooLarge, "Payload too large",
				fmt.Sprintf("request bodies are limited to %d bytes", wire.MaxBodyBytes))
			return wire.Command{}, nil, false
		}
		log.Info("request body read failed", "err", err)
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "request body could not be read")
		return wire.Command{}, nil, false
	}

	st := svc.current()
	now := start.UTC()
	deadline := now.Add(g.cfg.Timeout)
	cmd := wire.Command{
		V:              wire.Version,
		RequestID:      requestID,
		Service:        st.Spec.Name(),
		OperationID:    match.Operation.ID,
		Method:         r.Method,
		PathTemplate:   match.Operation.PathTemplate,
		Path:           r.URL.EscapedPath(),
		RawQuery:       st.Secrets.rawQuery(r.URL.RawQuery),
		PathParams:     match.PathParams,
		Caller:         caller,
		Headers:        st.Secrets.requestHeaders(r.Header),
		Body:           wire.NewBody(body),
		IdempotencyKey: idemKey,
		TraceParent:    r.Header.Get("traceparent"),
		ReplyTo:        wire.ReplyTopic(g.cfg.Instance),
		Deadline:       deadline,
		IssuedAt:       now,
		ExpiresAt:      now.Add(g.cfg.CommandTTL),
	}
	rec, err := wire.EncodeCommand(cmd, g.cfg.Signer)
	if err != nil {
		// Only reachable with input the HTTP server accepted but the wire
		// contract refuses (e.g. a header name that is not a token).
		log.Info("request refused by wire contract", "err", err)
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", err.Error())
		return wire.Command{}, nil, false
	}
	return cmd, rec, true
}

func (g *Gateway) mutate(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller) {
	start := time.Now()
	log := g.log.With("requestId", requestID, "operation", match.Operation.ID)
	producer := g.producer.Load()
	if producer == nil {
		w.Header().Set("Retry-After", "1")
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable: the operation was not applied", "gateway is not connected to Kafka yet")
		return
	}
	cmd, rec, ok := g.buildSignedCommand(w, r, requestID, svc, match, caller, start)
	if !ok {
		return
	}
	deadline := cmd.Deadline
	idemKey := cmd.IdempotencyKey

	// Registered before producing: the Response cannot overtake its waiter.
	reply := g.replies.register(requestID, cmd.Service)
	defer g.replies.forget(requestID)

	// The command outlives the connection (D4): a caller hanging up must not
	// abort a produce, only stop the wait. Bounded by the deadline: a record
	// not yet sent by then is failed, never written.
	produced := make(chan error, 1)
	go func() {
		pctx, cancel := context.WithDeadline(context.WithoutCancel(r.Context()), deadline)
		defer cancel()
		produced <- producer.ProduceSync(pctx, rec).FirstErr()
	}()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var ackedAt time.Time
	for {
		select {
		case resp := <-reply:
			if g.cfg.OnTiming != nil && !ackedAt.IsZero() {
				g.cfg.OnTiming(Timing{Produce: ackedAt.Sub(start), Total: time.Since(start)})
			}
			writeResponse(w, requestID, resp)
			return
		case err := <-produced:
			if err == nil {
				ackedAt = time.Now()
				produced = nil
				continue
			}
			// The producer is idempotent and never cancels an in-flight
			// record: an error means the command was not written.
			if errors.Is(err, kerr.MessageTooLarge) {
				log.Warn("command rejected by broker max.message.bytes", "err", err)
				writeProblem(w, requestID, http.StatusRequestEntityTooLarge, ProblemPayloadTooLarge,
					"Payload too large: the operation was not applied",
					"the signed command record exceeds the Kafka topic max.message.bytes limit")
				return
			}
			log.Warn("command produce failed", "err", err)
			writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
				"Transport unavailable: the operation was not applied", "the command could not be published; it is safe to retry")
			return
		case <-timer.C:
			detail := fmt.Sprintf("no response within %s; the operation may still be applied until %s", g.cfg.Timeout, cmd.ExpiresAt.Format(time.RFC3339))
			if idemKey != "" {
				detail += "; retry with the same Idempotency-Key to get its outcome"
			}
			writeProblem(w, requestID, http.StatusGatewayTimeout, wire.ProblemTypeTimeout,
				"Gateway timeout: the operation may still be applied", detail)
			return
		case <-r.Context().Done():
			log.Info("caller left before the response; the command keeps running")
			return
		}
	}
}

// writeResponse restitutes B's response: B's headers as transported, the
// body bytes untouched. X-Request-Id is the gateway's and replaces any B set.
func writeResponse(w http.ResponseWriter, requestID string, resp wire.Response) {
	h := w.Header()
	for name, values := range resp.Headers.HTTP() {
		h[name] = values
	}
	h.Set(wire.RequestIDHeader, requestID)
	if resp.ReplayOf != "" {
		// Stripe's convention: this is the stored outcome of an earlier
		// request with the same Idempotency-Key; B was not called again.
		h.Set("Idempotent-Replayed", "true")
	}
	body := resp.Body.Bytes()
	if bodyAllowed(resp.Status) {
		h.Set("Content-Length", strconv.Itoa(len(body)))
	}
	w.WriteHeader(resp.Status)
	if bodyAllowed(resp.Status) && len(body) > 0 {
		_, _ = w.Write(body)
	}
}

func bodyAllowed(status int) bool {
	return status != http.StatusNoContent && status != http.StatusNotModified && status >= 200
}
