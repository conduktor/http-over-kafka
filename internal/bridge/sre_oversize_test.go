package bridge_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func TestBridgeDegradesOversizedTX2OnDefault1MiBTopicWithoutDoubleExecution(t *testing.T) {
	var upstreamCalls atomic.Int32
	bigReply := bytes.Repeat([]byte("R"), 560<<10) // 560 KiB response body

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamCalls.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(bigReply)
	}))
	t.Cleanup(srv.Close)

	e := newEnv(t, "mbguard", api.Payments, srv.URL)
	e.stateDir = t.TempDir()

	// Pre-create http.results.<svc> with Kafka's default 1 MiB max.message.bytes (1048588)
	// before starting the bridge, simulating a pre-provisioned enterprise cluster where an
	// admin forgot to raise max.message.bytes to 8 MiB.
	oneMiB := "1048588"
	kafkatest.CreateTopics(t, kafkaenv.Topic{
		Name:       wire.ResultTopic(e.service),
		Partitions: partitions,
		Configs:    map[string]*string{"max.message.bytes": &oneMiB},
	})

	reg := telemetry.NewRegistry()
	cfg := e.config()
	cfg.Metrics = reg
	e.start(cfg)

	// Send a 520 KiB request body + 560 KiB response body -> combined Result JSON > 1.45 MiB (> 1048588 limit!).
	bigReq := `{"accountId":"acc-1","amountCents":500,"currency":"EUR","pad":"` + strings.Repeat("Q", 520<<10) + `"}`
	cmd1 := e.command(http.MethodPost, "createCharge", "/charges", "/charges", nil, bigReq, "idem-1mb-trap")
	ch1 := e.waiter(cmd1.RequestID)
	e.send(cmd1)

	var resp1 wire.Response
	select {
	case resp1 = <-ch1:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for TX 2 completion on 1 MiB result topic")
	}
	if resp1.Fault != wire.FaultResponseTooLarge || resp1.Status != http.StatusBadGateway || resp1.UpstreamStatus != http.StatusCreated {
		t.Fatalf("unexpected degraded response: fault=%q status=%d upstreamStatus=%d", resp1.Fault, resp1.Status, resp1.UpstreamStatus)
	}
	if got := upstreamCalls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}

	// Retry with the exact same Idempotency-Key -> MUST replay without calling upstream a second time!
	cmd2 := e.command(http.MethodPost, "createCharge", "/charges", "/charges", nil, bigReq, "idem-1mb-trap")
	ch2 := e.waiter(cmd2.RequestID)
	e.send(cmd2)

	var resp2 wire.Response
	select {
	case resp2 = <-ch2:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for idempotent replay")
	}
	if resp2.ReplayOf != cmd1.RequestID || resp2.Fault != wire.FaultResponseTooLarge {
		t.Fatalf("expected replay of %s, got replayOf=%q fault=%q", cmd1.RequestID, resp2.ReplayOf, resp2.Fault)
	}
	if got := upstreamCalls.Load(); got != 1 {
		t.Fatalf("double execution detected on retry! upstream calls = %d, want 1", got)
	}

	// Verify new SRE metrics: hok_bridge_oversized_records_degraded_total, hok_bridge_queue_age_seconds, hok_bridge_disk_bytes.
	var prom bytes.Buffer
	reg.WritePrometheus(&prom)
	metricsOut := prom.String()
	for _, wantMetric := range []string{
		`hok_bridge_oversized_records_degraded_total{service="` + e.service + `"} 1`,
		`hok_bridge_queue_age_seconds_count{service="` + e.service + `"} 2`,
		`hok_bridge_disk_bytes{service="` + e.service + `"}`,
	} {
		if !strings.Contains(metricsOut, wantMetric) {
			t.Errorf("missing expected SRE metric %q in:\n%s", wantMetric, metricsOut)
		}
	}
}
