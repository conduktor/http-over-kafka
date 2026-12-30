package bridge_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBridgeCircuitBreakerAsyncExponentialRetryAndSignedDLQ(t *testing.T) {
	var (
		syncHealthy  atomic.Bool
		syncCalls    atomic.Int32
		asyncRecover atomic.Int32
		asyncAlways5 atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/sync"):
			syncCalls.Add(1)
			if !syncHealthy.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"erp down"}`))
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ok":true}`))

		case r.URL.Path == "/jobs/recover":
			n := asyncRecover.Add(1)
			if n < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"busy"}`))
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"status":"done"}`))

		case r.URL.Path == "/jobs/poison":
			asyncAlways5.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"unrecoverable upstream"}`))
		}
	}))
	t.Cleanup(srv.Close)

	specYAML := []byte(`openapi: 3.0.3
info:
  title: LegacyERP
  version: "1.0"
paths:
  /sync:
    post:
      operationId: syncWrite
      x-conduktor-policy:
        circuitBreaker:
          failureThreshold: 2
          openDuration: 400ms
      responses:
        "201": {description: created}
  /jobs/{kind}:
    parameters:
      - name: kind
        in: path
        required: true
        schema: {type: string}
    put:
      operationId: runAsyncJob
      x-conduktor-mode: async
      x-conduktor-policy:
        upstreamRateLimitRPS: 200
        maxInflight: 4
        asyncRetry:
          maxAttempts: 3
          initialBackoff: 30ms
          maxBackoff: 100ms
          dlq: true
      responses:
        "201": {description: created}
`)

	e := newEnv(t, "erp-resil", specYAML, srv.URL)
	reg := telemetry.NewRegistry()
	cfg := e.config()
	cfg.Metrics = reg
	e.start(cfg)

	awaitResp := func(cmd wire.Command) wire.Response {
		ch := e.waiter(cmd.RequestID)
		e.send(cmd)
		select {
		case r := <-ch:
			return r
		case <-time.After(15 * time.Second):
			t.Fatalf("timed out waiting for response to %s (%s)", cmd.OperationID, cmd.RequestID)
			return wire.Response{}
		}
	}

	// 1. Two consecutive 503s trip the circuit breaker OPEN (failureThreshold: 2).
	r1 := awaitResp(e.command(http.MethodPost, "syncWrite", "/sync", "/sync", nil, `{}`, ""))
	r2 := awaitResp(e.command(http.MethodPost, "syncWrite", "/sync", "/sync", nil, `{}`, ""))
	if r1.Status != http.StatusServiceUnavailable || r2.Status != http.StatusServiceUnavailable {
		t.Fatalf("expected two 503 responses before trip, got %d and %d", r1.Status, r2.Status)
	}
	if got := syncCalls.Load(); got != 2 {
		t.Fatalf("syncCalls = %d, want 2", got)
	}

	// 2. Third ModeSync call while circuit is OPEN fails fast with FaultUpstreamUnavailable
	// WITHOUT calling Service B (syncCalls stays at 2!).
	r3 := awaitResp(e.command(http.MethodPost, "syncWrite", "/sync", "/sync", nil, `{}`, ""))
	if r3.Fault != wire.FaultUpstreamUnavailable || syncCalls.Load() != 2 {
		t.Fatalf("expected fail-fast FaultUpstreamUnavailable with 0 extra upstream calls, got fault=%q status=%d syncCalls=%d",
			r3.Fault, r3.Status, syncCalls.Load())
	}

	// 3. After openDuration (400ms), ERP recovers -> half-open probe succeeds and closes circuit!
	syncHealthy.Store(true)
	time.Sleep(450 * time.Millisecond)
	r4 := awaitResp(e.command(http.MethodPost, "syncWrite", "/sync", "/sync", nil, `{}`, ""))
	if r4.Status != http.StatusCreated || r4.Fault != "" {
		t.Fatalf("expected half-open probe 201 recovery, got status=%d fault=%q", r4.Status, r4.Fault)
	}

	// 4. ModeAsync exponential backoff retry: fails twice with 503, succeeds on attempt 3 with 201!
	rAsyncOK := awaitResp(e.command(http.MethodPut, "runAsyncJob", "/jobs/{kind}", "/jobs/recover",
		map[string]string{"kind": "recover"}, `{"job":1}`, "idem-job-ok"))
	if rAsyncOK.Status != http.StatusCreated || asyncRecover.Load() != 3 {
		t.Fatalf("expected async recovery on attempt 3 with 201, got status=%d attempts=%d", rAsyncOK.Status, asyncRecover.Load())
	}

	// 5. ModeAsync poison command exhausts maxAttempts=3 (502) and commits a bridge-signed
	// DLQ record to http.dlq.<service> inside TX 2!
	poisonCmd := e.command(http.MethodPut, "runAsyncJob", "/jobs/{kind}", "/jobs/poison",
		map[string]string{"kind": "poison"}, `{"job":2}`, "idem-job-poison")
	poisonCmd.Caller.DelegatedBy = "ops-lead@acme.com"
	poisonCmd.Caller.AgentSession = "sess-dlq-77"
	rAsyncFail := awaitResp(poisonCmd)
	if rAsyncFail.Status != http.StatusBadGateway || asyncAlways5.Load() != 3 {
		t.Fatalf("expected 3 exhausted attempts ending in 502, got status=%d attempts=%d", rAsyncFail.Status, asyncAlways5.Load())
	}

	dlqClient := kafkatest.Client(t,
		kgo.ConsumeTopics(wire.DLQTopic(e.service)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	var dlqRec *kgo.Record
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		pctx, pcancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer pcancel()
		fs := dlqClient.PollFetches(pctx)
		fs.EachRecord(func(r *kgo.Record) {
			if !r.Attrs.IsControl() && dlqRec == nil {
				dlqRec = r
			}
		})
		return dlqRec != nil
	}, "signed DLQ record committed to http.dlq.<service>")

	dlqEntry, err := wire.DecodeDLQ(dlqRec, e.bridgeSigner.Self())
	if err != nil {
		t.Fatalf("DecodeDLQ: %v", err)
	}
	if dlqEntry.Attempts != 3 || dlqEntry.Reason != "upstream_http_502" ||
		dlqEntry.Command.RequestID != poisonCmd.RequestID ||
		dlqEntry.Command.Caller.DelegatedBy != "ops-lead@acme.com" {
		t.Fatalf("unexpected DLQ entry: %+v", dlqEntry)
	}

	var prom bytes.Buffer
	reg.WritePrometheus(&prom)
	mOut := prom.String()
	for _, want := range []string{
		`hok_bridge_circuit_trips_total{service="` + e.service + `"} 1`,
		`hok_bridge_async_retries_total{service="` + e.service + `"} 4`,
		`hok_bridge_dlq_total{reason="upstream_http_502",service="` + e.service + `"} 1`,
		`hok_bridge_circuit_state{service="` + e.service + `"} 0`,
	} {
		if !strings.Contains(mOut, want) {
			t.Errorf("missing expected metric %q in:\n%s", want, mOut)
		}
	}
}
