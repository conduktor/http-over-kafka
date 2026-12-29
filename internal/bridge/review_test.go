package bridge_test

import (
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/demo/payments"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func TestReviewExpiry(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()
	e := newEnv(t, "ttl", api.Payments, u.URL)
	cfg := e.config()
	var delta atomic.Int64
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(delta.Load())) }
	cfg.Hooks.AfterStarted = func(id string) { delta.Store(int64(6 * time.Minute)) }
	e.start(cfg)
	cmd := e.charge("time", "same")
	e.send(cmd)
	r := e.await(cmd.RequestID, 10*time.Second)
	t.Logf("advanced 6m after started, validity=5m+%s, status=%d fault=%s debits=%d", wire.DefaultClockSkew, r.Status, r.Fault, p.Account("time").DebitCount)
	if p.Account("time").DebitCount > 0 {
		t.Error("upstream called past expiry+skew")
	}
}
