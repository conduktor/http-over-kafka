package gateway_test

import (
	"fmt"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const reviewSpec = `
openapi: 3.0.3
info: {title: Review, version: 1.0.0}
components:
  securitySchemes:
    k: {type: apiKey, in: header, name: X-Token}
    q: {type: apiKey, in: query, name: token}
security: [{k: [], q: []}]
paths:
  /echo/{id}:
    parameters: [{name: id, in: path, required: true, schema: {type: string}}]
    post: {operationId: obs, x-conduktor-mode: observe, responses: {'201': {description: created}}}
    get: {operationId: read, responses: {'200': {description: ok}}}
    put: {operationId: sync, responses: {'201': {description: ok}}}
    patch: {operationId: deferred, x-conduktor-mode: async, responses: {'201': {description: ok}}}
  /headonly:
    head: {operationId: isThere, responses: {'200': {description: ok}}}
`

func TestReviewHTTP(t *testing.T) {
	for _, prefix := range []string{"/api/", "/api%2F"} {
		b, rec := echoB(t)
		name := kafkatest.Service(t, "http")
		svc := loadService(t, name, []byte(reviewSpec), b.URL+prefix)
		svc.Credentials = apispec.Credentials{"k": "provider", "q": "configured"}
		svc.PassthroughUndeclared = true
		g := startGateway(t, gwOpts{}, svc)
		g.waitReady(t)
		br, err := bridge.New(bridge.Config{Brokers: kafkatest.Brokers(t), Instance: "review", Service: name, Upstream: b.URL + prefix, Spec: svc.Spec, Signer: keys().bridge, Keys: keys().gatewayTrust, Credentials: svc.Credentials})
		if err != nil {
			t.Fatal(err)
		}
		quit := make(chan error, 1)
		go func() { quit <- br.Run(t.Context()) }()
		t.Cleanup(func() { <-quit })
		kafkatest.Eventually(t, 10*time.Second, br.Connected, "bridge connected")
		for _, method := range []string{"GET", "POST", "PUT", "DELETE"} {
			resp, _ := call(t, g, name, method, "/echo/a%2Fb?b=1&%74oken=caller&b=%2B&a=two+words", "text/plain", []byte("x"), "X-Token", "client", "X-Other", "ok")
			all := rec.all()
			req := all[len(all)-1]
			t.Logf("%s %s status=%d uri=%s token=%q other=%s", prefix, method, resp.StatusCode, req.RequestURI, req.Header.Get("X-Token"), req.Header.Get("X-Other"))
			if method == "DELETE" {
				continue
			}
			want := strings.TrimSuffix(prefix, "/") + "/echo/a%2Fb?b=1&b=%2B&a=two+words&token=configured"
			if req.RequestURI != want {
				t.Errorf("want %s", want)
			}
		}
	}
}
func TestReviewHead(t *testing.T) {
	b, rec := echoB(t)
	name := "test"
	svc := loadService(t, name, []byte(reviewSpec), b.URL)
	svc.Credentials = apispec.Credentials{"k": "provider", "q": "configured"}
	g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, svc)
	resp, _ := call(t, g, name, "HEAD", "/headonly", "", nil)
	t.Logf("declared HEAD status=%d allow=%s calls=%d", resp.StatusCode, resp.Header.Get("Allow"), len(rec.all()))
	if resp.StatusCode != 200 {
		t.Fail()
	}
}
func TestReviewIncomplete(t *testing.T) {
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "20")
		w.WriteHeader(201)
		io.WriteString(w, "part")
	}))
	defer b.Close()
	name := "truncated"
	g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, loadService(t, name, []byte("x-conduktor-mode: observe\n"+echoSpec), b.URL))
	for _, base := range []string{b.URL, g.srv.URL} {
		r, _ := http.NewRequest("POST", base+"/echo/1", nil)
		r.Header.Set("Authorization", "Bearer "+token(t))
		r.Host = name
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Logf("gateway=%t status=%d length=%d data=%q err=%v drops=%d", base == g.srv.URL, resp.StatusCode, resp.ContentLength, body, err, g.ObservedDropped())
		if base == g.srv.URL && resp.StatusCode == 201 && err == nil {
			t.Error("partial success passed as complete")
		}
	}
}
func TestReviewPause(t *testing.T) {
	b := kafkatest.Dedicated(t)
	up, _ := echoB(t)
	svc := loadService(t, "test", []byte(reviewSpec), up.URL)
	svc.Credentials = apispec.Credentials{"k": "provider", "q": "configured"}
	g := startGateway(t, gwOpts{brokers: b.Brokers, timeout: 250 * time.Millisecond, observeQueueSize: 2}, svc)
	g.waitReady(t)
	for i := 0; i < 12; i++ {
		resp, _ := call(t, g, "test", "PATCH", fmt.Sprintf("/echo/%d", i), "", nil)
		if resp.StatusCode != 202 {
			t.Fatal(resp.StatusCode)
		}
	}
	b.Pause(t)
	paused := true
	defer func() {
		if paused {
			b.Unpause(t)
		}
	}()
	start := time.Now()
	wait := make(chan int, 1)
	go func() { r, _ := call(t, g, "test", "PATCH", "/echo/0", "", nil); wait <- r.StatusCode }()
	var n int
	for i := 0; i < 20; i++ {
		r, _ := call(t, g, "test", "POST", "/echo/1", "", nil)
		if r.StatusCode == 200 {
			n++
		}
	}
	t.Logf("paused: %d successes in %v, queue=2 dropped=%d", n, time.Since(start), g.ObservedDropped())
	select {
	case s := <-wait:
		t.Log("async status", s, time.Since(start))
		return
	case <-time.After(1600 * time.Millisecond):
		t.Errorf("async pending %v, configured 250ms", time.Since(start))
	}
	b.Unpause(t)
	paused = false
	t.Log("after resume async", <-wait, time.Since(start))
}
