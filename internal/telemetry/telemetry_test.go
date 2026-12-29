package telemetry_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/telemetry"
)

func TestRegistryPrometheusExposition(t *testing.T) {
	reg := telemetry.NewRegistry()

	cmds := reg.Counter("hok_test_commands_total", "Processed commands.\nLine two.")
	cmds.Inc(telemetry.Labels{"service": "payments", "outcome": "Succeeded"})
	cmds.Add(telemetry.Labels{"service": "payments", "outcome": "Succeeded"}, 4)
	cmds.Inc(telemetry.Labels{"service": `orders"v1\`, "outcome": "Failed\nNow"})

	unlabeled := reg.Counter("hok_test_boots_total", "Process starts")
	unlabeled.Inc(nil)

	dedup := reg.Gauge("hok_test_dedup_entries", "Active dedup entries")
	unreg1 := dedup.Func(telemetry.Labels{"service": "payments"}, func() float64 { return 42 })
	unreg2 := dedup.Func(telemetry.Labels{"service": "payments"}, func() float64 { return 8 })
	unregTemp := dedup.Func(telemetry.Labels{"service": "ephemeral"}, func() float64 { return 99 })
	unregTemp() // unregistered series must not be emitted

	staticG := reg.Gauge("hok_test_ready", "Readiness flag")
	staticG.Set(nil, 1)

	hist := reg.Histogram("hok_test_phase_duration_seconds", "Phase latency", nil)
	hist.ObserveDuration(telemetry.Labels{"service": "payments", "phase": "upstream"}, 2*time.Millisecond)
	hist.ObserveDuration(telemetry.Labels{"service": "payments", "phase": "upstream"}, 30*time.Millisecond)
	hist.Observe(telemetry.Labels{"service": "payments", "phase": "upstream"}, 25.0) // > 10s bucket -> +Inf

	srv := httptest.NewServer(reg.Handler())
	defer srv.Close()

	// POST -> 405
	postResp, err := http.Post(srv.URL+"/metrics", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", postResp.StatusCode)
	}

	// HEAD -> 200 empty body
	headReq, _ := http.NewRequest(http.MethodHead, srv.URL+"/metrics", nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatal(err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 {
		t.Fatalf("HEAD status=%d bodyLen=%d", headResp.StatusCode, len(headBody))
	}

	// GET -> 200 Prometheus text 0.0.4
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q", ct)
	}
	out := string(raw)

	wantLines := []string{
		`# HELP hok_test_commands_total Processed commands.\nLine two.`,
		`# TYPE hok_test_commands_total counter`,
		`hok_test_commands_total{outcome="Succeeded",service="payments"} 5`,
		`hok_test_commands_total{outcome="Failed\nNow",service="orders\"v1\\"} 1`,
		`hok_test_boots_total 1`,
		`# TYPE hok_test_dedup_entries gauge`,
		`hok_test_dedup_entries{service="payments"} 50`,
		`hok_test_ready 1`,
		`# TYPE hok_test_phase_duration_seconds histogram`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="0.001"} 0`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="0.0025"} 1`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="0.025"} 1`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="0.05"} 2`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="10"} 2`,
		`hok_test_phase_duration_seconds_bucket{phase="upstream",service="payments",le="+Inf"} 3`,
		`hok_test_phase_duration_seconds_count{phase="upstream",service="payments"} 3`,
	}
	for _, want := range wantLines {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("missing line %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, `service="ephemeral"`) {
		t.Errorf("unregistered gauge series leaked into scrape:\n%s", out)
	}

	unreg1()
	unreg2()
}

func TestHistogramConcurrentLockFreeConsistency(t *testing.T) {
	reg := telemetry.NewRegistry()
	hv := reg.Histogram("hok_concurrent_seconds", "Concurrent latency", nil)
	h := hv.With(telemetry.Labels{"op": "charge"})

	const workers = 16
	const perWorker = 500
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range perWorker {
				h.Observe(float64(i%20) * 0.01)
			}
			_ = id
		}(w)
	}
	wg.Wait()

	var sb strings.Builder
	reg.WritePrometheus(&sb)
	want := `hok_concurrent_seconds_count{op="charge"} 8000`
	if !strings.Contains(sb.String(), want) {
		t.Fatalf("expected %q in:\n%s", want, sb.String())
	}
}

func TestW3CTraceParentParseAndEnsure(t *testing.T) {
	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tp, tid, pid := telemetry.EnsureTraceParent("  " + valid + " ")
	if tp != valid || tid != "4bf92f3577b34da6a3ce929d0e0e4736" || pid != "00f067aa0ba902b7" {
		t.Fatalf("EnsureTraceParent(valid) = (%q, %q, %q)", tp, tid, pid)
	}

	// Future version 01 with trailing vendor suffix is valid per W3C spec.
	future := "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-extra"
	if gotTID, gotPID, sampled, ok := telemetry.ParseTraceParent(future); !ok || sampled || gotTID != tid || gotPID != pid {
		t.Fatalf("ParseTraceParent(future) = (%q, %q, %v, %v)", gotTID, gotPID, sampled, ok)
	}

	invalids := []string{
		"",
		"not-a-traceparent",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",       // version ff forbidden
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",       // all-zero traceId
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",       // all-zero spanId
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",       // uppercase forbidden
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra", // trailing data on v00
	}
	for _, bad := range invalids {
		if _, _, _, ok := telemetry.ParseTraceParent(bad); ok {
			t.Errorf("ParseTraceParent(%q) unexpectedly succeeded", bad)
		}
		genTP, genTID, genSID := telemetry.EnsureTraceParent(bad)
		pTID, pSID, sampled, ok := telemetry.ParseTraceParent(genTP)
		if !ok || !sampled || pTID != genTID || pSID != genSID || len(genTID) != 32 || len(genSID) != 16 {
			t.Errorf("EnsureTraceParent(%q) generated invalid (%q, %q, %q)", bad, genTP, genTID, genSID)
		}
	}
}

func TestTracerDisabledZeroOverhead(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	tr := telemetry.TracerFromEnv("hok-bridge.orders")
	if tr != nil || tr.Enabled() {
		t.Fatalf("expected disabled nil tracer when endpoint unset, got %+v", tr)
	}
	incoming := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	allocs := testing.AllocsPerRun(100, func() {
		sp := tr.Start(incoming, "bridge.execute", telemetry.SpanKindConsumer)
		sp.SetString("hok.service", "orders")
		sp.SetInt("http.response.status_code", 201)
		child := tr.StartChild(sp, incoming, "bridge.upstream", telemetry.SpanKindClient)
		if got := child.TraceParent(incoming); got != incoming {
			t.Fatal(got)
		}
		child.SetError("boom")
		child.End()
		sp.End()
	})
	if allocs != 0 {
		t.Fatalf("disabled tracer allocated %.1f objects/op, want 0", allocs)
	}
}

func TestTracerOTLPHTTPJSONExport(t *testing.T) {
	type rxBatch struct {
		Path string
		Body map[string]any
	}
	var mu sync.Mutex
	var batches []rxBatch

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q", ct)
		}
		b, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if err := json.Unmarshal(b, &decoded); err != nil {
			t.Errorf("invalid OTLP JSON: %v", err)
		}
		mu.Lock()
		batches = append(batches, rxBatch{Path: r.URL.Path, Body: decoded})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
	t.Setenv("OTEL_SERVICE_NAME", "hok-bridge-payments")

	tr := telemetry.TracerFromEnv("fallback-service")
	if !tr.Enabled() {
		t.Fatal("expected enabled tracer")
	}

	incoming := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	execSpan := tr.Start(incoming, "bridge.execute", telemetry.SpanKindConsumer)
	execSpan.SetString("hok.service", "payments")
	execSpan.SetInt("messaging.kafka.partition", 2)
	execSpan.SetBool("hok.replayable", false)
	execSpan.SetFloat("hok.sample_rate", 1.0)

	upSpan := tr.StartChild(execSpan, incoming, "bridge.upstream", telemetry.SpanKindClient)
	upSpan.SetInt("http.response.status_code", 502)
	upSpan.SetError("outcome_unknown")
	upSpan.End()
	execSpan.End()

	if err := tr.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := tr.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if tr.Exported() != 2 || tr.Dropped() != 0 {
		t.Fatalf("exported=%d dropped=%d", tr.Exported(), tr.Dropped())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 1 || batches[0].Path != "/v1/traces" {
		t.Fatalf("batches = %+v", batches)
	}
	raw, _ := json.Marshal(batches[0].Body)
	js := string(raw)
	for _, want := range []string{
		`"service.name"`,
		`"hok-bridge-payments"`,
		`"bridge.execute"`,
		`"bridge.upstream"`,
		`"0af7651916cd43dd8448eb211c80319c"`,
		`"parentSpanId":"b7ad6b7169203331"`,
		`"parentSpanId":"` + execSpan.SpanID() + `"`,
		`"message":"outcome_unknown"`,
	} {
		if !strings.Contains(js, want) {
			t.Errorf("OTLP payload missing %s:\n%s", want, js)
		}
	}
}

func BenchmarkCounterInc3Labels(b *testing.B) {
	reg := telemetry.NewRegistry()
	cv := reg.Counter("hok_bench_requests_total", "Bench counter")
	labels := telemetry.Labels{"service": "orders", "mode": "observe", "status": "201"}
	cv.Inc(labels)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cv.Inc(labels)
	}
}

func BenchmarkHistogramObserve2Labels(b *testing.B) {
	reg := telemetry.NewRegistry()
	hv := reg.Histogram("hok_bench_duration_seconds", "Bench histogram", nil)
	labels := telemetry.Labels{"service": "orders", "mode": "observe"}
	hv.Observe(labels, 0.0015)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		hv.Observe(labels, 0.0015)
	}
}
