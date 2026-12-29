package kafkaenv

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReviewOAuth(t *testing.T) {
	block := make(chan struct{})
	entered := make(chan struct{})
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
			<-block
		}
		fmt.Fprint(w, `{"access_token":"test-local","expires_in":3600}`)
	}))
	defer srv.Close()
	src, err := NewOAuthTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "test", ClientSecret: "local"})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, _ = src.Token(t.Context()) }()
	<-entered
	after := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	waiter := make(chan error, 1)
	go func() { _, err := src.Token(ctx); waiter <- err }()
	select {
	case err := <-waiter:
		t.Log(err)
		close(block)
	case <-time.After(200 * time.Millisecond):
		close(block)
		t.Errorf("15ms waiter completed in %v err=%v", time.Since(after), <-waiter)
	}
	for range 32 {
		wg.Add(1)
		go func() { defer wg.Done(); _, _ = src.Token(t.Context()) }()
	}
	wg.Wait()
	t.Logf("calls=%d for 34 goroutines", calls.Load())
}
