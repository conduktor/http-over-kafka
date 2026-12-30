package audit_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func TestAuditPrometheusSecurityAndRuntimeMetrics(t *testing.T) {
	svc := kafkatest.Service(t, "sec-orders")
	kafkatest.CreateTopics(t, kafkaenv.ServiceTopics(svc, 1)...)
	gwSigner := signerFor(t, identity.RoleGateway)
	brSigner := signerFor(t, identity.RoleBridge)

	good := command(t, svc)
	goodRec, err := wire.EncodeCommand(good, gwSigner)
	if err != nil {
		t.Fatal(err)
	}
	tampered := command(t, svc)
	tamperedRec, err := wire.EncodeCommand(tampered, gwSigner)
	if err != nil {
		t.Fatal(err)
	}
	tamperedRec.Value = bytes.Replace(tamperedRec.Value, []byte(`"checkout"`), []byte(`"evil"`), 1)

	if err := kafkatest.Client(t).ProduceSync(t.Context(), goodRec, tamperedRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	reg := telemetry.NewRegistry()
	telemetry.RegisterRuntimeMetrics(reg)

	var out syncBuffer
	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- audit.Run(runCtx, audit.Config{
			Brokers:     kafkatest.Brokers(t),
			Group:       "audit-metrics-" + svc,
			Topics:      `^http\.(requests|results)\.` + svc + `$`,
			GatewayKeys: gwSigner.Self(),
			BridgeKeys:  brSigner.Self(),
			Out:         &out,
			Metrics:     reg,
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	kafkatest.Eventually(t, 15*time.Second, func() bool {
		var buf bytes.Buffer
		reg.WritePrometheus(&buf)
		s := buf.String()
		return strings.Contains(s, `hok_audit_records_total{authenticity="authentic",kind="requested",service="`+svc+`"} 1`) &&
			strings.Contains(s, `hok_audit_records_total{authenticity="not-authentic",kind="requested",service="`+svc+`"} 1`) &&
			strings.Contains(s, "hok_go_goroutines ") &&
			strings.Contains(s, "hok_process_resident_memory_bytes ")
	}, "expected authentic + not-authentic audit counters and runtime gauges")
}
