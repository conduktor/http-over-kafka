package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReviewJWKS(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-time.After(65 * time.Millisecond)
		w.WriteHeader(503)
	}))
	defer s.Close()
	a := &Authenticator{JWKSURL: s.URL}
	start := time.Now()
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); a.lookupJWKSKey(ctx, "rotating") }()
	}
	wg.Wait()
	t.Logf("expired cache, 10 concurrent, ctx=25ms, 65ms upstream failures, fetches=%d elapsed=%v", calls.Load(), time.Since(start))
	if calls.Load() > 1 {
		t.Error("failed fetch retried per waiter")
	}
}
