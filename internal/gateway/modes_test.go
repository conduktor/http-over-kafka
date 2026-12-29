package gateway_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/demo/orders"
	"github.com/conduktor/http-over-kafka/internal/devidp"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/oklog/ulid/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

func observeOrdersSpec(evTopic string) []byte {
	return []byte(fmt.Sprintf(`
openapi: "3.1.0"
x-conduktor-mode: observe
info:
  title: Orders Observe
  summary: Brownfield Day-1 observe mode
  version: 1.0.0
security:
  - internalKey: []
components:
  securitySchemes:
    internalKey:
      type: apiKey
      in: header
      name: X-Internal-Token
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-event:
        on: 201
        topic: %s
        type: OrderCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          customerId: $.request.body.customerId
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              properties:
                customerId: { type: ["string", "null"] }
      responses:
        '201': { description: created }
        '400': { description: bad request }
`, evTopic))
}

// ModeObserve proxies directly to B with no bridge running, strips caller
// secrets, injects B's service credentials without leaking them to Kafka,
// provisions http.results.<svc>, and feeds both events.Deriver and audit.Auditor.
func TestModeObserveEndToEndWithoutBridge(t *testing.T) {
	name := kafkatest.Service(t, "obs-orders")
	evTopic := name + ".events"
	ordHandler := orders.New().Handler()
	rec := &recorder{}
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.add(r)
		ordHandler.ServeHTTP(w, r)
	}))
	defer b.Close()

	svc := loadService(t, name, observeOrdersSpec(evTopic), b.URL)
	upstreamSecret := "b-secret-" + ulid.Make().String()
	svc.Credentials = apispec.Credentials{"internalKey": upstreamSecret}

	g := startGateway(t, gwOpts{}, svc)
	g.waitReady(t)

	// Gateway must auto-provision http.results.<svc> when any operation is ModeObserve.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	topics, err := kafkatest.Admin(t).ListTopics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !topics.Has(wire.ResultTopic(name)) {
		t.Fatalf("gateway did not provision %s for ModeObserve service", wire.ResultTopic(name))
	}

	callerCookie := "caller-cookie-" + ulid.Make().String()
	callerAPIKey := "caller-apikey-" + ulid.Make().String()
	callerInternal := "forged-internal-" + ulid.Make().String()
	traceParent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	reqBody := []byte(`{"customerId":"cust-7","items":[{"sku":"SKU-1","quantity":3}]}`)
	resp, respBody := call(t, g, name, http.MethodPost, "/orders", "application/json", reqBody,
		"Cookie", "sid="+callerCookie,
		"X-Api-Key", callerAPIKey,
		"X-Internal-Token", callerInternal,
		"Traceparent", traceParent,
		wire.IdempotencyKeyHeader, "idem-obs-1",
	)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d: %s", resp.StatusCode, respBody)
	}
	requestID := resp.Header.Get(wire.RequestIDHeader)
	var created orders.Order
	if err := json.Unmarshal(respBody, &created); err != nil || created.ID == "" {
		t.Fatalf("response body: %v %s", err, respBody)
	}
	if got := resp.Header.Get("Location"); got != "/orders/"+created.ID {
		t.Fatalf("Location %q, want /orders/%s", got, created.ID)
	}

	// Verify B saw caller identity, traceparent, and injected service credential (not caller's).
	reqs := rec.all()
	if len(reqs) != 1 {
		t.Fatalf("B saw %d requests, want 1", len(reqs))
	}
	gotB := reqs[0]
	if gotB.Header.Get(wire.CallerApplicationHeader) != "checkout" ||
		gotB.Header.Get(wire.CallerInstanceHeader) != "checkout-1" ||
		gotB.Header.Get(wire.RequestIDHeader) != requestID ||
		gotB.Header.Get("Traceparent") != traceParent ||
		gotB.Header.Get("X-Internal-Token") != upstreamSecret {
		t.Fatalf("B headers: %v", gotB.Header)
	}
	for _, forbidden := range []string{"Authorization", "Cookie", "X-Api-Key"} {
		if gotB.Header.Get(forbidden) != "" {
			t.Errorf("B received caller secret header %s", forbidden)
		}
	}

	// Verify http.requests.<svc> is untouched (no command produced in ModeObserve).
	if cmdOffset := kafkatest.EndOffsets(t, wire.CommandTopic(name)); cmdOffset != 0 {
		t.Fatalf("ModeObserve wrote %d records to command topic", cmdOffset)
	}

	// Verify observed-result.v1 arrived in http.results.<svc> with gateway signature and zero secrets.
	resRecs := kafkatest.Consume(t, wire.ResultTopic(name), 15*time.Second, func(rs []*kgo.Record) bool {
		return len(rs) >= 1
	})
	obsRes, err := wire.DecodeObservedResult(resRecs[0], keys().gatewayTrust)
	if err != nil {
		t.Fatalf("DecodeObservedResult: %v", err)
	}
	if obsRes.Command.RequestID != requestID || obsRes.Outcome != wire.OutcomeSucceeded || obsRes.Response.Status != 201 {
		t.Fatalf("observed result: %+v", obsRes)
	}
	for _, secret := range []string{callerCookie, callerAPIKey, callerInternal, upstreamSecret} {
		if bytes.Contains(resRecs[0].Value, []byte(secret)) {
			t.Errorf("secret %q leaked into ObservedResult record", secret)
		}
	}

	// Audit verifies TypeObservedResult against GatewayKeys and emits a completed entry.
	aud := audit.Auditor{GatewayKeys: keys().gatewayTrust, BridgeKeys: keys().bridgeTrust}
	entry := aud.Entry(resRecs[0])
	if entry.Kind != "completed" || entry.Mode != "observe" || entry.Authenticity != audit.Authentic ||
		entry.Outcome != wire.OutcomeSucceeded || entry.Status != 201 || entry.RequestID != requestID {
		t.Fatalf("audit entry: %+v", entry)
	}

	// Deriver consumes the ObservedResult and emits the OrderCreated CloudEvent.
	kafkatest.CreateTopics(t, events.Topics(svc.Spec, 3, time.Hour)...)
	deriver, err := events.New(events.Config{
		Brokers:        kafkatest.Brokers(t),
		Service:        svc.Spec,
		Instance:       "d1",
		BridgeKeys:     keys().bridgeTrust,
		GatewayKeys:    keys().gatewayTrust,
		SessionTimeout: 6 * time.Second,
		DedupWindow:    time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	dctx, dcancel := context.WithCancel(context.Background())
	ddone := make(chan error, 1)
	go func() { ddone <- deriver.Run(dctx) }()
	defer func() {
		dcancel()
		if err := <-ddone; err != nil {
			t.Errorf("deriver: %v", err)
		}
	}()

	evRecs := kafkatest.Consume(t, evTopic, 30*time.Second, func(rs []*kgo.Record) bool {
		return len(rs) >= 1
	})
	if string(evRecs[0].Key) != created.ID {
		t.Fatalf("event key %q, want %q", evRecs[0].Key, created.ID)
	}
}

// ModeObserve never blocks or fails callers when Kafka is completely
// unreachable or frozen mid-flight with Broker.Pause(t).
func TestModeObserveSurvivesKafkaDownAndBrokerPaused(t *testing.T) {
	const mixedSpec = `
openapi: 3.0.3
info: { title: Mixed, version: 1.0.0 }
paths:
  /obs/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    post: { operationId: obsPost, x-conduktor-mode: observe, responses: { '200': { description: ok } } }
  /sync/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    post: { operationId: syncPost, x-conduktor-mode: sync, responses: { '200': { description: ok } } }
  /async/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    post: { operationId: asyncPost, x-conduktor-mode: async, responses: { '202': { description: ok } } }
`
	t.Run("kafka unreachable at startup", func(t *testing.T) {
		kafkatest.Brokers(t) // honours -short
		name := kafkatest.Service(t, "mixed")
		b, _ := echoB(t)
		g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, loadService(t, name, []byte(mixedSpec), b.URL))

		resp, body := call(t, g, name, "POST", "/obs/1?status=201", "application/json", []byte(`{"ok":true}`))
		if resp.StatusCode != 201 || string(body) != `{"ok":true}` {
			t.Fatalf("ModeObserve without Kafka: %d %s", resp.StatusCode, body)
		}
		if g.ObservedDropped() != 1 {
			t.Fatalf("ObservedDropped=%d, want 1", g.ObservedDropped())
		}

		// Sync and async mutations still fail fast with 503 transport_unavailable.
		resp, body = call(t, g, name, "POST", "/sync/1", "", nil)
		problemOf(t, resp, body, 503, gateway.ProblemTransportUnavailable)
		resp, body = call(t, g, name, "POST", "/async/1", "", nil)
		problemOf(t, resp, body, 503, gateway.ProblemTransportUnavailable)
	})

	t.Run("kafka frozen mid-flight with Broker.Pause", func(t *testing.T) {
		broker := kafkatest.Dedicated(t)
		name := kafkatest.Service(t, "paused-obs")
		b, bRec := echoB(t)
		g := startGateway(t, gwOpts{
			brokers:          broker.Brokers,
			timeout:          2 * time.Second,
			observeQueueSize: 2,
		}, loadService(t, name, []byte(mixedSpec), b.URL))
		g.waitReady(t)

		// Before pause: ModeObserve works and publishes to Kafka.
		resp, body := call(t, g, name, "POST", "/obs/before", "text/plain", []byte("before-pause"))
		if resp.StatusCode != 200 || string(body) != "before-pause" {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}

		// Freeze Kafka completely!
		broker.Pause(t)
		paused := true
		t.Cleanup(func() {
			if paused {
				broker.Unpause(t)
			}
		})

		// Send 10 ModeObserve mutations while Kafka is frozen:
		// every single HTTP call must succeed fast and overflow must drop non-blockingly.
		for i := range 10 {
			callStart := time.Now()
			payload := fmt.Sprintf("while-paused-%d", i)
			resp, body := call(t, g, name, "POST", fmt.Sprintf("/obs/%d?status=201", i), "text/plain", []byte(payload))
			elapsed := time.Since(callStart)
			if resp.StatusCode != 201 || string(body) != payload {
				t.Fatalf("call %d while Kafka paused: %d %s", i, resp.StatusCode, body)
			}
			if elapsed > time.Second {
				t.Fatalf("call %d blocked for %s while Kafka paused", i, elapsed)
			}
		}
		if g.ObservedDropped() == 0 {
			t.Fatalf("expected queue overflow drops with ObserveQueueSize=2 while Kafka paused, got 0")
		}
		if len(bRec.all()) != 11 {
			t.Fatalf("B received %d calls, want 11", len(bRec.all()))
		}

		// Unfreeze Kafka: buffered observed results flush, freeing the queue,
		// and subsequent calls produce cleanly again.
		broker.Unpause(t)
		paused = false

		cl, err := kgo.NewClient(kafkaenv.ClientOpts(broker.Brokers,
			kgo.ConsumeTopics(wire.ResultTopic(name)),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		)...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()

		var seenPaused int
		kafkatest.Eventually(t, 30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			for _, r := range cl.PollFetches(ctx).Records() {
				res, err := wire.DecodeObservedResult(r, keys().gatewayTrust)
				if err == nil && bytes.HasPrefix(res.Response.Body.Bytes(), []byte("while-paused-")) {
					seenPaused++
				}
			}
			return seenPaused >= 4
		}, "buffered observed results from pause drained to Kafka")

		droppedBefore := g.ObservedDropped()
		resp, body = call(t, g, name, "POST", "/obs/after", "text/plain", []byte("after-unpause"))
		if resp.StatusCode != 200 || string(body) != "after-unpause" {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
		var seenAfter bool
		kafkatest.Eventually(t, 30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			for _, r := range cl.PollFetches(ctx).Records() {
				res, err := wire.DecodeObservedResult(r, keys().gatewayTrust)
				if err == nil && string(res.Response.Body.Bytes()) == "after-unpause" {
					seenAfter = true
				}
			}
			return seenAfter
		}, "observed result after unpause visible on Kafka")
		if g.ObservedDropped() != droppedBefore {
			t.Fatalf("unexpected drop after recovery: before=%d after=%d", droppedBefore, g.ObservedDropped())
		}
	})

	t.Run("oversized body in ModeObserve streams to B without failing caller", func(t *testing.T) {
		kafkatest.Brokers(t) // honours -short
		name := kafkatest.Service(t, "big-obs")
		b, _ := echoB(t)
		g := startGateway(t, gwOpts{}, loadService(t, name, []byte(mixedSpec), b.URL))
		g.waitReady(t)

		big := bytes.Repeat([]byte("z"), wire.MaxBodyBytes+64)
		resp, body := call(t, g, name, "POST", "/obs/big", "application/octet-stream", big)
		if resp.StatusCode != 200 || !bytes.Equal(body, big) {
			t.Fatalf("status=%d len=%d want=%d", resp.StatusCode, len(body), len(big))
		}
		if g.ObservedDropped() != 1 {
			t.Fatalf("ObservedDropped=%d, want 1", g.ObservedDropped())
		}
	})
}

const asyncEchoSpec = `
openapi: 3.0.3
info: { title: AsyncEcho, version: 1.0.0 }
x-conduktor-mode: async
paths:
  /jobs/{id}:
    parameters:
      - { name: id, in: path, required: true, schema: { type: string } }
    post: { operationId: submitJob, responses: { '202': { description: accepted } } }
`

func TestModeAsyncLifecycleAndIsolation(t *testing.T) {
	name := kafkatest.Service(t, "jobs")
	b, _ := echoB(t)
	g := startGateway(t, gwOpts{}, loadService(t, name, []byte(asyncEchoSpec), b.URL))
	g.waitReady(t)

	arrived := make(chan string, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	writer := kafkatest.Client(t)
	_, roguePriv, _ := ed25519.GenerateKey(nil)
	impostor, err := identity.NewSigner(identity.RoleBridge, keys().bridge.KeyID(), roguePriv.Seed())
	if err != nil {
		t.Fatal(err)
	}

	startPeer(t, name, b.URL, func(cmd wire.Command) (wire.Response, bool) {
		arrived <- cmd.RequestID
		<-release
		if cmd.PathParams["id"] == "fail" {
			return wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown, "upstream reset"), true
		}
		return wire.Response{}, false
	})

	// Submit async mutation -> immediate 202 Accepted once published to Kafka.
	resp, body := call(t, g, name, "POST", "/jobs/42?status=201", "application/json", []byte(`{"task":"reindex"}`),
		wire.IdempotencyKeyHeader, "job-42")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	reqID := resp.Header.Get(wire.RequestIDHeader)
	loc := resp.Header.Get("Location")
	if reqID == "" || loc != "/_hok/requests/"+reqID {
		t.Fatalf("X-Request-Id=%q Location=%q", reqID, loc)
	}
	var accepted gateway.AsyncStatus
	if err := json.Unmarshal(body, &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.RequestID != reqID || accepted.Status != "accepted" ||
		accepted.Service != name || accepted.OperationID != "submitJob" || accepted.ExpiresAt == "" {
		t.Fatalf("202 body: %+v", accepted)
	}

	// Wait until peer has consumed the command (still held on <-release).
	if got := <-arrived; got != reqID {
		t.Fatalf("peer saw %q, want %q", got, reqID)
	}

	// Poll status while still executing -> 200 OK "accepted".
	pollResp, pollBody := call(t, g, name, "GET", loc, "", nil)
	if pollResp.StatusCode != http.StatusOK {
		t.Fatalf("poll status %d: %s", pollResp.StatusCode, pollBody)
	}
	var pending gateway.AsyncStatus
	if err := json.Unmarshal(pollBody, &pending); err != nil || pending.Status != "accepted" || pending.HTTPStatus != 0 {
		t.Fatalf("pending poll: %v %+v", err, pending)
	}

	// Another instance of the SAME caller application ("checkout") can poll it.
	sameAppTok := token(t, func(tk *devidp.Token) { tk.Instance = "checkout-2" })
	sameResp, _ := call(t, g, name, "GET", loc, "", nil, "Authorization", "", "Authorization", "Bearer "+sameAppTok)
	if sameResp.StatusCode != http.StatusOK {
		t.Fatalf("same caller app, other instance: %d", sameResp.StatusCode)
	}

	// A DIFFERENT caller application ("analytics") gets 404 (no cross-tenant leakage).
	otherAppTok := token(t, func(tk *devidp.Token) { tk.Application = "analytics"; tk.Instance = "analytics-1" })
	otherResp, otherBody := call(t, g, name, "GET", loc, "", nil, "Authorization", "", "Authorization", "Bearer "+otherAppTok)
	problemOf(t, otherResp, otherBody, http.StatusNotFound, gateway.ProblemNoOperation)

	// Unauthenticated poll gets 401.
	unauthResp, unauthBody := call(t, g, name, "GET", loc, "", nil, "Authorization", "")
	problemOf(t, unauthResp, unauthBody, http.StatusUnauthorized, gateway.ProblemUnauthorized)

	// Non-GET/HEAD on status endpoint gets 405.
	postResp, postBody := call(t, g, name, "POST", loc, "", nil)
	problemOf(t, postResp, postBody, http.StatusMethodNotAllowed, gateway.ProblemMethodNotAllowed)

	// Unknown requestId gets 404.
	missResp, missBody := call(t, g, name, "GET", "/_hok/requests/"+ulid.Make().String(), "", nil)
	problemOf(t, missResp, missBody, http.StatusNotFound, gateway.ProblemNoOperation)

	// D10: a forged Response on the reply topic must NOT transition the async status!
	forgedRec, err := wire.EncodeResponse(wire.Response{
		V: wire.Version, RequestID: reqID, Status: 200, Headers: wire.Headers{}, Body: wire.NewBody([]byte(`{}`)),
	}, replyTopicOf(t, name), impostor)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.ProduceSync(context.Background(), forgedRec).FirstErr(); err != nil {
		t.Fatal(err)
	}
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g.DroppedReplies() == 1 }, "forged async reply dropped")
	_, pollBody = call(t, g, name, "GET", loc, "", nil)
	_ = json.Unmarshal(pollBody, &pending)
	if pending.Status != "accepted" {
		t.Fatalf("forged reply altered async status: %+v", pending)
	}

	// Release peer: genuine bridge reply arrives -> status becomes "completed".
	releaseOnce.Do(func() { close(release) })
	var done gateway.AsyncStatus
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, b := call(t, g, name, "GET", loc, "", nil)
		if r.StatusCode != http.StatusOK {
			return false
		}
		_ = json.Unmarshal(b, &done)
		return done.Status == "completed"
	}, "async request marked completed")
	if done.HTTPStatus != 201 || done.Outcome != wire.OutcomeSucceeded || done.Fault != "" {
		t.Fatalf("completed status: %+v", done)
	}
	// Genuine async reply was matched, so DroppedReplies stayed at 1 (only the forgery).
	if g.DroppedReplies() != 1 {
		t.Fatalf("DroppedReplies=%d, want 1", g.DroppedReplies())
	}

	// Also test an async command that ends in a bridge fault (OutcomeUnknown).
	resp2, _ := call(t, g, name, "POST", "/jobs/fail", "", nil)
	if resp2.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp2.StatusCode)
	}
	loc2 := resp2.Header.Get("Location")
	<-arrived
	var faulted gateway.AsyncStatus
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, b := call(t, g, name, "GET", loc2, "", nil)
		if r.StatusCode != http.StatusOK {
			return false
		}
		_ = json.Unmarshal(b, &faulted)
		return faulted.Status == "completed"
	}, "faulted async request completed")
	if faulted.HTTPStatus != http.StatusBadGateway || faulted.Outcome != wire.OutcomeUnknown || faulted.Fault != wire.FaultOutcomeUnknown {
		t.Fatalf("faulted async status: %+v", faulted)
	}
}

func replyTopicOf(t testing.TB, service string) string {
	t.Helper()
	recs := kafkatest.Consume(t, wire.CommandTopic(service), 10*time.Second, func(rs []*kgo.Record) bool {
		return len(rs) >= 1
	})
	cmd, err := wire.DecodeCommandUnverified(recs[0])
	if err != nil {
		t.Fatal(err)
	}
	return cmd.ReplyTo
}

func TestModeAsyncCacheEvictionAndTTL(t *testing.T) {
	t.Run("LRU capacity eviction", func(t *testing.T) {
		name := kafkatest.Service(t, "lru")
		b, _ := echoB(t)
		g := startGateway(t, gwOpts{asyncCacheSize: 2}, loadService(t, name, []byte(asyncEchoSpec), b.URL))
		g.waitReady(t)

		r1, _ := call(t, g, name, "POST", "/jobs/1", "", nil)
		r2, _ := call(t, g, name, "POST", "/jobs/2", "", nil)
		loc1, loc2 := r1.Header.Get("Location"), r2.Header.Get("Location")

		// Touch loc1 so loc2 becomes least-recently-used.
		if pr, _ := call(t, g, name, "GET", loc1, "", nil); pr.StatusCode != 200 {
			t.Fatalf("loc1: %d", pr.StatusCode)
		}
		r3, _ := call(t, g, name, "POST", "/jobs/3", "", nil)
		loc3 := r3.Header.Get("Location")

		if pr, _ := call(t, g, name, "GET", loc1, "", nil); pr.StatusCode != 200 {
			t.Fatalf("loc1 should remain cached: %d", pr.StatusCode)
		}
		if pr, _ := call(t, g, name, "GET", loc3, "", nil); pr.StatusCode != 200 {
			t.Fatalf("loc3 should remain cached: %d", pr.StatusCode)
		}
		if g.AsyncCacheEvictions() < 1 {
			t.Fatalf("expected loc2 to be evicted from in-memory LRU (evictions=%d)", g.AsyncCacheEvictions())
		}
		// D21: even after in-memory LRU eviction, live status within TTL is
		// durably recovered from http.async-status instead of returning a false 404.
		if pr, _ := call(t, g, name, "GET", loc2, "", nil); pr.StatusCode != 200 {
			t.Fatalf("loc2 should recover from http.async-status within TTL: %d", pr.StatusCode)
		}
	})

	t.Run("TTL expiration", func(t *testing.T) {
		name := kafkatest.Service(t, "ttl")
		b, _ := echoB(t)
		g := startGateway(t, gwOpts{asyncCacheTTL: 80 * time.Millisecond}, loadService(t, name, []byte(asyncEchoSpec), b.URL))
		g.waitReady(t)

		r1, _ := call(t, g, name, "POST", "/jobs/1", "", nil)
		loc1 := r1.Header.Get("Location")
		time.Sleep(120 * time.Millisecond)
		if pr, _ := call(t, g, name, "GET", loc1, "", nil); pr.StatusCode != 404 {
			t.Fatalf("expired entry returned %d, want 404", pr.StatusCode)
		}
	})
}

func TestPassthroughUndeclaredBrownfield(t *testing.T) {
	kafkatest.Brokers(t) // honours -short
	name := kafkatest.Service(t, "brownfield")
	b, rec := echoB(t)
	svc := loadService(t, name, []byte(secureEchoSpec), b.URL)
	svc.Credentials = apispec.Credentials{"token": "svc-token"}
	svc.PassthroughUndeclared = true

	// Even without Kafka reachable, undeclared passthrough and GET passthrough work!
	g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, svc)

	// 1. Undeclared path (ErrNoOperation): POST /legacy/widgets?keep=1&access_token=secret
	resp, body := call(t, g, name, "POST", "/legacy/widgets?keep=1&access_token=secret-q", "application/json", []byte(`{"x":1}`),
		"Cookie", "sid=secret-cookie",
		"X-Api-Key", "secret-api-key",
		"X-Auth-Token", "caller-auth-token",
		wire.CallerApplicationHeader, "spoofed-app",
	)
	if resp.StatusCode != http.StatusOK || string(body) != `{"x":1}` {
		t.Fatalf("undeclared path: %d %s", resp.StatusCode, body)
	}
	reqID1 := resp.Header.Get(wire.RequestIDHeader)

	// 2. Undeclared method on declared path (ErrMethodNotAllowed): PATCH /echo/42
	resp2, body2 := call(t, g, name, "PATCH", "/echo/42?status=202", "text/plain", []byte("patched"))
	if resp2.StatusCode != http.StatusAccepted || string(body2) != "patched" {
		t.Fatalf("undeclared method: %d %s", resp2.StatusCode, body2)
	}

	if g.UndeclaredPassthroughs() != 2 {
		t.Fatalf("UndeclaredPassthroughs=%d, want 2", g.UndeclaredPassthroughs())
	}

	reqs := rec.all()
	if len(reqs) != 2 {
		t.Fatalf("B received %d requests, want 2", len(reqs))
	}
	first := reqs[0]
	if first.RequestURI != "/legacy/widgets?keep=1" {
		t.Fatalf("B URI %q, want secret query stripped", first.RequestURI)
	}
	for _, h := range []string{"Authorization", "Cookie", "X-Api-Key", "X-Auth-Token"} {
		if first.Header.Get(h) != "" {
			t.Errorf("B received stripped caller secret %s=%q", h, first.Header.Get(h))
		}
	}
	if first.Header.Get(wire.CallerApplicationHeader) != "checkout" ||
		first.Header.Get(wire.CallerInstanceHeader) != "checkout-1" ||
		first.Header.Get(wire.RequestIDHeader) != reqID1 {
		t.Fatalf("B identity headers: %v", first.Header)
	}

	// Verify Location polling path /_hok/requests/<id> is NEVER leaked to B even when PassthroughUndeclared=true.
	pollResp, _ := call(t, g, name, "GET", "/_hok/requests/"+ulid.Make().String(), "", nil)
	if pollResp.StatusCode != http.StatusNotFound || len(rec.all()) != 2 {
		t.Fatalf("/_hok/requests/ must be handled by gateway, status=%d B calls=%d", pollResp.StatusCode, len(rec.all()))
	}
}

func TestModeObserveMaxQueueBytesBudget(t *testing.T) {
	name := kafkatest.Service(t, "obsbytes")
	b, _ := echoB(t)
	// Allow a large item count (4096) so ONLY the 1 byte budget triggers deterministic dropping.
	g := startGateway(t, gwOpts{observeQueueSize: 4096, observeMaxQueueBytes: 1}, loadService(t, name, []byte("x-conduktor-mode: observe\n"+echoSpec), b.URL))
	g.waitReady(t)

	resp, body := call(t, g, name, "POST", "/echo/1", "application/json", []byte(`{"hello":"world"}`))
	if resp.StatusCode != http.StatusOK || string(body) != `{"hello":"world"}` {
		t.Fatalf("observe HTTP response affected by byte budget: %d %s", resp.StatusCode, body)
	}
	if g.ObservedDropped() != 1 || g.ObservedQueuedBytes() != 0 {
		t.Fatalf("ObservedDropped=%d ObservedQueuedBytes=%d, want 1 and 0", g.ObservedDropped(), g.ObservedQueuedBytes())
	}
}
