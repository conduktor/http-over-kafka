package gateway_test

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReadModelBoundedLRUSecondaryIndexAndLiveSSE(t *testing.T) {
	evTopic := "orders.cqrs." + kafkatest.Service(t, "ev")
	kafkatest.CreateTopics(t, kafkaenv.EventTopic(evTopic, 2))
	prod := kafkatest.Client(t, kgo.ProducerLinger(0))

	produceEvent := func(key, ceType, payload string) {
		t.Helper()
		var val []byte
		if payload != "" {
			val = []byte(payload)
		}
		rec := &kgo.Record{
			Topic: evTopic,
			Key:   []byte(key),
			Value: val,
			Headers: []kgo.RecordHeader{
				{Key: "ce_type", Value: []byte(ceType)},
			},
		}
		if err := prod.ProduceSync(t.Context(), rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	// Upstream serves cold evicted keys via onMiss: passthrough.
	var passthroughHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		passthroughHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"` + strings.TrimPrefix(r.URL.Path, "/orders/") + `","source":"upstream-db"}`))
	}))
	t.Cleanup(upstream.Close)
	upURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	svcName := kafkatest.Service(t, "orders")
	specYAML := `
openapi: 3.0.3
info:
  title: Bounded CQRS Orders
  version: "1.0"
paths:
  /orders:
    get:
      operationId: listOrders
      x-conduktor-read-model:
        topic: ` + evTopic + `
        collection: true
        maxEntities: 3
        indexFields: ["customerId", "status"]
        tombstoneOn: ["OrderCancelled"]
      responses:
        "200":
          description: OK
  /orders/{id}:
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: ` + evTopic + `
        keyFrom: $.request.pathParams.id
        maxEntities: 3
        indexFields: ["customerId", "status"]
        tombstoneOn: ["OrderCancelled"]
        onMiss: passthrough
      parameters:
        - name: id
          in: path
          required: true
          schema:
            type: string
      responses:
        "200":
          description: OK
`
	spec, err := apispec.Load(svcName, []byte(specYAML))
	if err != nil {
		t.Fatalf("Load spec: %v", err)
	}

	// Seed 3 entities (ord-1, ord-2, ord-3) before starting gateway.
	produceEvent("ord-1", "OrderCreated", `{"id":"ord-1","customerId":"cust-a","status":"new"}`)
	produceEvent("ord-2", "OrderCreated", `{"id":"ord-2","customerId":"cust-b","status":"paid"}`)
	produceEvent("ord-3", "OrderCreated", `{"id":"ord-3","customerId":"cust-b","status":"shipped"}`)

	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: upURL})
	kafkatest.Eventually(t, 15*time.Second, func() bool {
		return g.ProjectionReady(evTopic)
	}, "projection ready")

	// Touch ord-1 so ord-2 becomes the LRU victim when ord-4 arrives (maxEntities: 3)!
	resp, body := call(t, g, svcName, http.MethodGet, "/orders/ord-1", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Projection-Status") != "hit" || !strings.Contains(string(body), `"cust-a"`) {
		t.Fatalf("ord-1 expected projection hit, got status=%d proj=%q body=%s", resp.StatusCode, resp.Header.Get("X-Projection-Status"), body)
	}

	// Produce ord-4 -> exceeds maxEntities=3, evicting least-recently-used ord-2!
	produceEvent("ord-4", "OrderCreated", `{"id":"ord-4","customerId":"cust-b","status":"paid"}`)
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, svcName, http.MethodGet, "/orders/ord-4", "", nil)
		return r.StatusCode == http.StatusOK && r.Header.Get("X-Projection-Status") == "hit"
	}, "ord-4 projected")

	// Evicted ord-2 must fall back seamlessly to upstream DB (onMiss: passthrough), zero error!
	resp2, body2 := call(t, g, svcName, http.MethodGet, "/orders/ord-2", "", nil)
	if resp2.StatusCode != http.StatusOK || resp2.Header.Get("X-Projection-Status") != "miss-fallback" || !strings.Contains(string(body2), `"upstream-db"`) {
		t.Fatalf("evicted ord-2 expected miss-fallback to upstream, got status=%d proj=%q body=%s", resp2.StatusCode, resp2.Header.Get("X-Projection-Status"), body2)
	}
	if passthroughHits.Load() != 1 {
		t.Fatalf("passthrough hits = %d, want 1", passthroughHits.Load())
	}

	// Verify secondary hash index query (customerId=cust-b returns ord-3 & ord-4, not evicted ord-2 or cust-a ord-1).
	respCol, bodyCol := call(t, g, svcName, http.MethodGet, "/orders?customerId=cust-b", "", nil)
	if respCol.StatusCode != http.StatusOK || strings.Contains(string(bodyCol), "ord-1") || strings.Contains(string(bodyCol), "ord-2") ||
		!strings.Contains(string(bodyCol), "ord-3") || !strings.Contains(string(bodyCol), "ord-4") {
		t.Fatalf("indexed collection query mismatch: %s", bodyCol)
	}

	// Verify live Server-Sent Events (Accept: text/event-stream) on GET /orders/ord-4!
	sseCtx, cancelSSE := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelSSE()
	req, err := http.NewRequestWithContext(sseCtx, http.MethodGet, g.srv.URL+"/orders/ord-4", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = svcName
	req.Header.Set("Authorization", "Bearer "+token(t))
	req.Header.Set("Accept", "text/event-stream")

	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer sseResp.Body.Close()

	if !strings.HasPrefix(sseResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q", sseResp.Header.Get("Content-Type"))
	}

	linesCh := make(chan string, 64)
	go func() {
		defer close(linesCh)
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			linesCh <- sc.Text()
		}
	}()

	waitForSSE := func(substr string) {
		t.Helper()
		deadline := time.After(8 * time.Second)
		for {
			select {
			case line, ok := <-linesCh:
				if !ok {
					t.Fatalf("SSE stream closed before seeing %q", substr)
				}
				if strings.Contains(line, substr) {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for SSE line containing %q", substr)
			}
		}
	}

	// 1. Immediate initial snapshot frame.
	waitForSSE("event: snapshot")
	waitForSSE(`"id":"ord-4"`)

	// 2. Live update pushed over SSE when ord-4 transitions to "delivered".
	produceEvent("ord-4", "OrderDelivered", `{"id":"ord-4","customerId":"cust-b","status":"delivered"}`)
	waitForSSE("event: update")
	waitForSSE(`"status":"delivered"`)

	// 3. Live delete pushed over SSE when OrderCancelled tombstone arrives.
	produceEvent("ord-4", "OrderCancelled", `{}`)
	waitForSSE("event: delete")
	_, _ = io.Copy(io.Discard, strings.NewReader(""))
}
