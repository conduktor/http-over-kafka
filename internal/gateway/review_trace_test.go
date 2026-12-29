package gateway_test

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
)

func TestReviewTrace(t *testing.T) {
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer endpoint.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint.URL)
	count := func() int {
		buf := make([]byte, 2<<20)
		n := runtime.Stack(buf, true)
		return strings.Count(string(buf[:n]), "telemetry.(*Tracer).loop(")
	}
	up, _ := echoB(t)
	svc := loadService(t, "echo", []byte(echoSpec), up.URL)
	before := count()
	for range 12 {
		g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, svc)
		g.stop()
	}
	runtime.GC()
	after := count()
	t.Logf("12 New/Run/stop cycles, active OTLP loops before=%d after=%d", before, after)
	if before != after {
		t.Fail()
	}
}
