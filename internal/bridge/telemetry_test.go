package bridge_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Verifies end-to-end on Kafka that large idempotency-keyed responses (>512B)
// are zstd-compressed on http.bridge-state.<svc>, survive a bridge restart and
// full partition restore, and replay byte-for-byte identically without calling B,
// while also restoring legacy plain-JSON state records seamlessly.
func TestCompressedStateRestoreAndLegacyCompatOnKafka(t *testing.T) {
	var calls atomic.Int32
	largePayload := fmt.Sprintf(`{"id":"ord-big-1","customerId":"cust-1","notes":%q}`, strings.Repeat("compressible-order-detail-", 400))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Location", "/orders/ord-big-1")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(largePayload))
	}))
	defer srv.Close()

	e := newEnv(t, "ord", api.Orders, srv.URL)
	stop1 := e.start(e.config())

	first := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
		`{"customerId":"cust-1","items":[{"sku":"A1","quantity":3}]}`, "idem-large-1")
	e.send(first)
	orig := e.await(first.RequestID, 30*time.Second)
	if orig.Status != http.StatusCreated || string(orig.Body.Bytes()) != largePayload {
		t.Fatalf("unexpected original response: status=%d len=%d", orig.Status, len(orig.Body.Bytes()))
	}

	// Inspect the actual record committed to http.bridge-state.<svc>: must be zstd-compressed!
	var stateRec *kgo.Record
	kafkatest.Consume(t, bridge.StateTopic(e.service), 20*time.Second, func(rs []*kgo.Record) bool {
		for _, r := range rs {
			if string(r.Key) == first.DedupKey() && len(r.Value) > 0 {
				stateRec = r
			}
		}
		return stateRec != nil
	})
	if len(stateRec.Value) < 4 || [4]byte(stateRec.Value[:4]) != [4]byte{0x28, 0xb5, 0x2f, 0xfd} {
		t.Fatalf("expected zstd magic bytes on Kafka state record, got %x", stateRec.Value[:min(8, len(stateRec.Value))])
	}
	if len(stateRec.Value) >= len(largePayload)/3 {
		t.Fatalf("expected >66%% compression on Kafka state topic, got %dB vs %dB body", len(stateRec.Value), len(largePayload))
	}

	// Also inject a signed legacy plain-JSON (>512B) state entry for another key
	// before restarting the bridge, to verify mixed compressed + plain restore.
	legacyCmd := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
		`{"customerId":"cust-legacy","items":[{"sku":"L1","quantity":1}]}`, "idem-legacy-plain")
	legacyBody := fmt.Sprintf(`{"id":"ord-legacy","notes":%q}`, strings.Repeat("legacy-json-entry-", 60))
	legacyResp := wire.Response{
		V: wire.Version, RequestID: legacyCmd.RequestID, Status: http.StatusCreated,
		Headers: wire.Headers{"content-type": {"application/json"}},
		Body:    wire.NewBody([]byte(legacyBody)),
	}
	legacyJSON, err := json.Marshal(map[string]any{
		"requestId":   legacyCmd.RequestID,
		"fingerprint": legacyCmd.Fingerprint(),
		"phase":       "done",
		"outcome":     "Succeeded",
		"response":    legacyResp,
		"purgeAfter":  time.Now().Add(time.Hour).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop1()

	legacyDK := legacyCmd.DedupKey()
	legacyPart := int32(kgo.StickyKeyPartitioner(nil).ForTopic(wire.CommandTopic(e.service)).Partition(&kgo.Record{Key: []byte(legacyDK)}, partitions))
	cl := kafkatest.Client(t, kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0))
	if err := cl.ProduceSync(t.Context(), signedState(e, legacyPart, legacyDK, legacyJSON)).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Restart bridge: forces partition.open() -> restore of both zstd & plain-JSON records.
	e.start(e.config())

	retryCompressed := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
		`{"customerId":"cust-1","items":[{"sku":"A1","quantity":3}]}`, "idem-large-1")
	e.send(retryCompressed)
	gotCompressed := e.await(retryCompressed.RequestID, 30*time.Second)
	if gotCompressed.ReplayOf != first.RequestID || !bytes.Equal(gotCompressed.Body.Bytes(), orig.Body.Bytes()) {
		t.Fatalf("replayed compressed response mismatch: replayOf=%q", gotCompressed.ReplayOf)
	}

	retryLegacy := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
		`{"customerId":"cust-legacy","items":[{"sku":"L1","quantity":1}]}`, "idem-legacy-plain")
	e.send(retryLegacy)
	gotLegacy := e.await(retryLegacy.RequestID, 30*time.Second)
	if gotLegacy.ReplayOf != legacyCmd.RequestID || string(gotLegacy.Body.Bytes()) != legacyBody {
		t.Fatalf("replayed legacy plain-JSON response mismatch: %+v", gotLegacy)
	}

	if n := calls.Load(); n != 1 {
		t.Fatalf("upstream called %d times, want 1", n)
	}
}

func TestBridgeTelemetryMetricsAndOTelSpans(t *testing.T) {
	_, srv := paymentsB(t)
	e := newEnv(t, "pay", api.Payments, srv.URL)

	var spanMu sync.Mutex
	var spanPayloads []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		spanMu.Lock()
		spanPayloads = append(spanPayloads, string(b))
		spanMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	reg := telemetry.NewRegistry()
	tr := telemetry.NewTracer(telemetry.TracerConfig{
		Endpoint:      collector.URL,
		ServiceName:   "hok-bridge-test",
		FlushInterval: 20 * time.Millisecond,
	})
	t.Cleanup(func() { _ = tr.Shutdown(context.Background()) })

	cfg := e.config()
	cfg.Metrics = reg
	cfg.Tracer = tr
	e.start(cfg)

	// 1. Forged command -> dropped counter increments.
	valid := e.charge("acc-tel", "key-tel-1")
	valid.TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	forged, err := wire.EncodeCommand(valid, e.signer)
	if err != nil {
		t.Fatal(err)
	}
	forged.Value = bytes.Replace(forged.Value, []byte("1250"), []byte("9999"), 1)
	e.produce(forged)

	// 2. Authentic keyed command -> executed + spans emitted.
	e.send(valid)
	if r := e.await(valid.RequestID, 30*time.Second); r.Status != http.StatusCreated {
		t.Fatalf("charge failed: %+v", r)
	}

	// 3. Idempotent retry -> replay counter increments.
	retry := e.charge("acc-tel", "key-tel-1")
	e.send(retry)
	if r := e.await(retry.RequestID, 30*time.Second); r.ReplayOf != valid.RequestID {
		t.Fatalf("expected replay, got %+v", r)
	}

	if err := tr.Flush(t.Context()); err != nil {
		t.Fatalf("tracer flush: %v", err)
	}

	// Scrape Prometheus metrics via Registry.Handler().
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsText := rec.Body.String()

	for _, want := range []string{
		fmt.Sprintf(`hok_bridge_commands_total{outcome="Succeeded",service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_replays_total{service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_dropped_total{service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_phase_duration_seconds_count{phase="started",service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_phase_duration_seconds_count{phase="upstream",service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_phase_duration_seconds_count{phase="complete",service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_phase_duration_seconds_count{phase="total",service=%q} 1`, e.service),
		fmt.Sprintf(`hok_bridge_dedup_entries{service=%q}`, e.service),
	} {
		if !strings.Contains(metricsText, want) {
			t.Errorf("metrics missing %q in:\n%s", want, metricsText)
		}
	}

	spanMu.Lock()
	allSpans := strings.Join(spanPayloads, "\n")
	spanMu.Unlock()
	for _, want := range []string{
		`"bridge.execute"`,
		`"bridge.upstream"`,
		`"4bf92f3577b34da6a3ce929d0e0e4736"`,
		`"parentSpanId":"00f067aa0ba902b7"`,
	} {
		if !strings.Contains(allSpans, want) {
			t.Errorf("OTLP spans missing %s in:\n%s", want, allSpans)
		}
	}
}
