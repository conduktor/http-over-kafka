package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/demo/orders"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReadModelOptionalUpstreamValidation(t *testing.T) {
	k := keys()
	newCfg := func(svc gateway.Service) gateway.Config {
		return gateway.Config{
			Instance:   "gw-rm-cfg",
			Services:   []gateway.Service{svc},
			Auth:       &gateway.Authenticator{Keys: k.idpRing, Issuer: testIssuer, Audience: testAudience},
			Signer:     k.gateway,
			BridgeKeys: k.bridgeTrust,
			Brokers:    []string{"127.0.0.1:1"},
			Timeout:    time.Second,
			CommandTTL: time.Minute,
			Partitions: 1,
		}
	}

	// Pure Kafka DMZ service: sync mutation + read-model GETs (fail + 404), even with B securitySchemes.
	pureDMZSpec := mustLoadSpec(t, "orders", `
openapi: 3.0.3
info: { title: Orders DMZ, version: 1.0.0 }
security: [ { bKey: [] } ]
components:
  securitySchemes:
    bKey: { type: apiKey, in: header, name: X-B-Secret }
paths:
  /orders:
    post: { operationId: createOrder, responses: { '201': { description: created } } }
    get:
      operationId: listOrders
      x-conduktor-read-model:
        topic: orders.events
        collection: true
      responses: { '200': { description: ok } }
  /orders/{orderId}:
    parameters: [{ name: orderId, in: path, required: true, schema: { type: string } }]
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: orders.events
        key: $.request.pathParams.orderId
      responses: { '200': { description: ok } }
`)
	if _, err := gateway.New(newCfg(gateway.Service{Spec: pureDMZSpec, Upstream: nil})); err != nil {
		t.Fatalf("pure DMZ service with nil Upstream rejected: %v", err)
	}
	if _, err := gateway.New(newCfg(gateway.Service{Spec: pureDMZSpec, Upstream: &url.URL{}})); err != nil {
		t.Fatalf("pure DMZ service with empty Upstream rejected: %v", err)
	}
	// Enabling PassthroughUndeclared re-introduces a direct HTTP path -> must require Upstream.
	if _, err := gateway.New(newCfg(gateway.Service{Spec: pureDMZSpec, PassthroughUndeclared: true})); err == nil {
		t.Fatal("PassthroughUndeclared without Upstream must be rejected")
	}

	needUpstreamSpecs := map[string]string{
		"unmaterialized GET": `
openapi: 3.0.3
info: { title: T, version: 1.0.0 }
paths:
  /orders:
    get: { operationId: listOrders, responses: { '200': { description: ok } } }`,
		"onUnavailable passthrough": `
openapi: 3.0.3
info: { title: T, version: 1.0.0 }
paths:
  /orders:
    get:
      operationId: listOrders
      x-conduktor-read-model: { topic: orders.events, collection: true, onUnavailable: passthrough }
      responses: { '200': { description: ok } }`,
		"onMiss passthrough": `
openapi: 3.0.3
info: { title: T, version: 1.0.0 }
paths:
  /orders/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get:
      operationId: getOrder
      x-conduktor-read-model: { topic: orders.events, key: $.request.pathParams.id, onMiss: passthrough }
      responses: { '200': { description: ok } }`,
		"observe mode mutation": `
openapi: 3.0.3
info: { title: T, version: 1.0.0 }
paths:
  /orders:
    post: { operationId: createOrder, x-conduktor-mode: observe, responses: { '201': { description: created } } }
    get:
      operationId: listOrders
      x-conduktor-read-model: { topic: orders.events, collection: true }
      responses: { '200': { description: ok } }`,
	}
	for name, raw := range needUpstreamSpecs {
		spec := mustLoadSpec(t, "orders", raw)
		if _, err := gateway.New(newCfg(gateway.Service{Spec: spec, Upstream: nil})); err == nil {
			t.Errorf("%s: nil Upstream unexpectedly accepted", name)
		}
	}
}

func mustLoadSpec(t testing.TB, service, raw string) *apispec.Service {
	t.Helper()
	s, err := apispec.Load(service, []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cqrsOrdersSpec(evTopic string) string {
	// Include a >256B static note literal so derived OrderCreated payloads always
	// exercise zstd compression in the gateway projection map.
	bigBanner := strings.Repeat("cqrs-materialized-view-", 14) // 322 bytes
	return fmt.Sprintf(`
openapi: 3.0.3
info: { title: Orders CQRS, version: 1.0.0 }
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-event:
        on: 201
        topic: %s
        type: OrderCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          customerId: $.request.body.customerId
          items: $.request.body.items
          banner: %q
      responses:
        '201': { description: created }
        '400': { description: bad request }
    get:
      operationId: listOrders
      x-conduktor-read-model:
        topic: %s
        collection: true
        tombstoneOn: [OrderDeleted]
      responses:
        '200': { description: ok }
  /orders/{orderId}:
    parameters:
      - { name: orderId, in: path, required: true, schema: { type: string } }
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.orderId
        tombstoneOn: [OrderDeleted]
      responses:
        '200': { description: ok }
    delete:
      operationId: deleteOrder
      x-conduktor-event:
        on: 204
        topic: %s
        type: OrderDeleted
        key: $.request.pathParams.orderId
        value:
          id: $.request.pathParams.orderId
      responses:
        '204': { description: deleted }
        '404': { description: not found }
`, evTopic, bigBanner, evTopic, evTopic, evTopic)
}

// Full CQRS loop with real Bridge + real transactional Deriver + zero HTTP link
// from Gateway to Orders B, proving Orders B can be shut down completely while
// GET /orders/{id}, HEAD /orders/{id}, and GET /orders serve 200/304 from the
// local read_committed projection, and a cold-started Gateway catches up cleanly
// past trailing Kafka transaction commit markers.
func TestReadModelFullCQRSWithTransactionalDeriver(t *testing.T) {
	name := kafkatest.Service(t, "cqrs-orders")
	evTopic := name + ".events"
	spec := mustLoadSpec(t, name, cqrsOrdersSpec(evTopic))

	ordStore := orders.New().Handler()
	bRec := &recorder{}
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bRec.add(r)
		ordStore.ServeHTTP(w, r)
	}))
	defer b.Close()

	// Gateway has Upstream: nil (zero direct HTTP link to Orders B!).
	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	g.waitReady(t)

	// Start real Bridge (the only component with HTTP access to Orders B).
	k := keys()
	br, err := bridge.New(bridge.Config{
		Service:        name,
		Brokers:        kafkatest.Brokers(t),
		Spec:           spec,
		Keys:           k.gatewayTrust,
		Signer:         k.bridge,
		Upstream:       b.URL,
		Instance:       "b1",
		SessionTimeout: 6 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	brCtx, brCancel := context.WithCancel(context.Background())
	brDone := make(chan error, 1)
	go func() { brDone <- br.Run(brCtx) }()
	stopBridge := func() {
		brCancel()
		if err := <-brDone; err != nil {
			t.Errorf("bridge: %v", err)
		}
	}
	bridgeStopped := false
	defer func() {
		if !bridgeStopped {
			stopBridge()
		}
	}()
	kafkatest.Eventually(t, 20*time.Second, func() bool { return br.AssignedPartitions() == 3 }, "bridge partitions assigned")

	// Start real transactional Deriver (creates <name>.events per D15).
	kafkatest.CreateTopics(t, events.Topics(spec, 3, time.Hour)...)
	deriver, err := events.New(events.Config{
		Brokers:        kafkatest.Brokers(t),
		Service:        spec,
		Instance:       "d1",
		BridgeKeys:     k.bridgeTrust,
		SessionTimeout: 6 * time.Second,
		DedupWindow:    time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	dCtx, dCancel := context.WithCancel(context.Background())
	dDone := make(chan error, 1)
	go func() { dDone <- deriver.Run(dCtx) }()
	deriverStopped := false
	stopDeriver := func() {
		dCancel()
		if err := <-dDone; err != nil {
			t.Errorf("deriver: %v", err)
		}
	}
	defer func() {
		if !deriverStopped {
			stopDeriver()
		}
	}()

	// Wait for gateway projector to discover <name>.events created by deriver.
	kafkatest.Eventually(t, 15*time.Second, func() bool { return g.ProjectionReady(evTopic) }, "projector ready")

	// Create two orders through Gateway -> Kafka -> Bridge -> Orders B -> Deriver -> <name>.events.
	create := func(customer, sku string, qty int) orders.Order {
		t.Helper()
		payload := fmt.Sprintf(`{"customerId":%q,"items":[{"sku":%q,"quantity":%d}]}`, customer, sku, qty)
		resp, body := call(t, g, name, http.MethodPost, "/orders", "application/json", []byte(payload))
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /orders: %d %s", resp.StatusCode, body)
		}
		var o orders.Order
		if err := json.Unmarshal(body, &o); err != nil || o.ID == "" {
			t.Fatalf("unmarshal created order: %v %s", err, body)
		}
		return o
	}
	o1 := create("cust-alpha", "SKU-100", 2)
	o2 := create("cust-beta", "SKU-200", 5)

	// Wait until both derived OrderCreated events are projected in Gateway.
	kafkatest.Eventually(t, 20*time.Second, func() bool {
		r1, _ := call(t, g, name, http.MethodGet, "/orders/"+o1.ID, "", nil)
		r2, _ := call(t, g, name, http.MethodGet, "/orders/"+o2.ID, "", nil)
		return r1.StatusCode == http.StatusOK && r2.StatusCode == http.StatusOK
	}, "both orders materialized in gateway")

	// STOP Orders B HTTP server AND Bridge AND Deriver completely!
	b.Close()
	stopBridge()
	bridgeStopped = true
	stopDeriver()
	deriverStopped = true
	bCallsAtShutdown := len(bRec.all())
	if bCallsAtShutdown != 2 {
		t.Fatalf("Orders B received %d calls during mutations, want 2", bCallsAtShutdown)
	}
	offsetsBeforeReads := kafkatest.EndOffsets(t)

	// Single-entity GET /orders/{id} succeeds 200 OK from materialized projection.
	resp, body := call(t, g, name, http.MethodGet, "/orders/"+o1.ID, "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /orders/%s after B shutdown: %d %s", o1.ID, resp.StatusCode, body)
	}
	if len(body) <= 256 {
		t.Fatalf("expected >256B projected payload exercising zstd, got %d bytes", len(body))
	}
	var got1 map[string]any
	if err := json.Unmarshal(body, &got1); err != nil {
		t.Fatal(err)
	}
	if got1["id"] != o1.ID || got1["customerId"] != "cust-alpha" {
		t.Fatalf("projected order 1 mismatch: %+v", got1)
	}
	etag1 := resp.Header.Get("ETag")
	partHdr := resp.Header.Get("X-Projection-Partition")
	offHdr := resp.Header.Get("X-Projection-Offset")
	tsHdr := resp.Header.Get("X-Projection-Timestamp")
	if resp.Header.Get(wire.RequestIDHeader) == "" ||
		resp.Header.Get("X-Projection-Status") != "hit" ||
		resp.Header.Get("X-Projection-Topic") != evTopic ||
		partHdr == "" || offHdr == "" ||
		etag1 != fmt.Sprintf(`"proj-%s-%s"`, partHdr, offHdr) {
		t.Fatalf("projection headers: %v", resp.Header)
	}
	if _, err := time.Parse(time.RFC3339Nano, tsHdr); err != nil {
		t.Fatalf("invalid X-Projection-Timestamp %q: %v", tsHdr, err)
	}

	// HEAD /orders/{id} returns same Content-Length & ETag with empty body.
	headResp, headBody := call(t, g, name, http.MethodHead, "/orders/"+o1.ID, "", nil)
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 ||
		headResp.Header.Get("ETag") != etag1 ||
		headResp.Header.Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("HEAD /orders/%s: status=%d len=%d hdr=%v", o1.ID, headResp.StatusCode, len(headBody), headResp.Header)
	}

	// Conditional GET with If-None-Match (strong & weak) -> 304 Not Modified.
	for _, inm := range []string{etag1, "W/" + etag1} {
		r304, b304 := call(t, g, name, http.MethodGet, "/orders/"+o1.ID, "", nil, "If-None-Match", inm)
		if r304.StatusCode != http.StatusNotModified || len(b304) != 0 || r304.Header.Get("ETag") != etag1 {
			t.Fatalf("If-None-Match %s: status=%d body=%q hdr=%v", inm, r304.StatusCode, b304, r304.Header)
		}
	}

	// Collection GET /orders returns deterministic key-sorted JSON array + ETag + 304.
	colResp, colBody := call(t, g, name, http.MethodGet, "/orders", "", nil)
	if colResp.StatusCode != http.StatusOK || colResp.Header.Get("X-Projection-Status") != "hit" ||
		colResp.Header.Get("X-Projection-Count") != "2" {
		t.Fatalf("GET /orders: %d hdr=%v body=%s", colResp.StatusCode, colResp.Header, colBody)
	}
	var list []map[string]any
	if err := json.Unmarshal(colBody, &list); err != nil || len(list) != 2 {
		t.Fatalf("unmarshal collection: err=%v len=%d body=%s", err, len(list), colBody)
	}
	wantFirst, wantSecond := o1.ID, o2.ID
	if wantFirst > wantSecond {
		wantFirst, wantSecond = wantSecond, wantFirst
	}
	if list[0]["id"] != wantFirst || list[1]["id"] != wantSecond {
		t.Fatalf("collection not sorted by key: got [%v, %v], want [%s, %s]",
			list[0]["id"], list[1]["id"], wantFirst, wantSecond)
	}
	colETag := colResp.Header.Get("ETag")
	col304, col304Body := call(t, g, name, http.MethodGet, "/orders", "", nil, "If-None-Match", colETag)
	if col304.StatusCode != http.StatusNotModified || len(col304Body) != 0 {
		t.Fatalf("collection 304: %d %q", col304.StatusCode, col304Body)
	}

	// Miss -> 404 Not Found problem+json with X-Projection-Status: miss.
	missResp, missBody := call(t, g, name, http.MethodGet, "/orders/ord_nonexistent", "", nil)
	problemOf(t, missResp, missBody, http.StatusNotFound, gateway.ProblemNotFound)
	if missResp.Header.Get("X-Projection-Status") != "miss" {
		t.Fatalf("miss header: %q", missResp.Header.Get("X-Projection-Status"))
	}

	// D8: materialized GET and HEAD requests write zero records to Kafka.
	if offsetsAfterReads := kafkatest.EndOffsets(t); offsetsAfterReads != offsetsBeforeReads {
		t.Fatalf("materialized GET/HEAD wrote %d records to Kafka", offsetsAfterReads-offsetsBeforeReads)
	}

	// Verify Prometheus metrics include readmodel counters and active entity gauge.
	var promBuf bytes.Buffer
	telemetry.DefaultRegistry().WritePrometheus(&promBuf)
	promText := promBuf.String()
	for _, metricSubstr := range []string{
		fmt.Sprintf(`hok_gateway_readmodel_requests_total{operation="getOrder",result="hit",service=%q}`, name),
		fmt.Sprintf(`hok_gateway_readmodel_requests_total{operation="getOrder",result="304",service=%q}`, name),
		fmt.Sprintf(`hok_gateway_readmodel_requests_total{operation="getOrder",result="miss",service=%q}`, name),
		fmt.Sprintf(`hok_gateway_readmodel_entities{topic=%q} 2`, evTopic),
	} {
		if !strings.Contains(promText, metricSubstr) {
			t.Errorf("prometheus output missing %s:\n%s", metricSubstr, promText)
		}
	}

	// Cold-start a SECOND Gateway instance against the existing transactional
	// <name>.events topic (which ends with Deriver's transaction COMMIT marker
	// at endOffset - 1!). It must catch up immediately without stalling!
	g2 := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	g2.waitReady(t)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g2.ProjectionReady(evTopic) },
		"cold-started gateway caught up past trailing Kafka transaction commit markers")

	rCold, bCold := call(t, g2, name, http.MethodGet, "/orders/"+o2.ID, "", nil)
	if rCold.StatusCode != http.StatusOK || !bytes.Contains(bCold, []byte(`"cust-beta"`)) {
		t.Fatalf("cold-started gateway GET /orders/%s: %d %s", o2.ID, rCold.StatusCode, bCold)
	}

	// Orders B was shut down the whole time and never received a single GET/HEAD!
	if gotCalls := len(bRec.all()); gotCalls != bCallsAtShutdown {
		t.Fatalf("Orders B call count changed from %d to %d", bCallsAtShutdown, gotCalls)
	}
}

// Both Kafka null-value tombstones AND tombstoneOn CloudEvent records immediately
// evict the entity so GET /orders/{id} returns 404 and GET /orders updates count & ETag.
func TestReadModelTombstoneDeletion(t *testing.T) {
	name := kafkatest.Service(t, "tomb-orders")
	evTopic := name + ".events"
	kafkatest.CreateTopics(t, kafkaenv.EventTopic(evTopic, 2))

	spec := mustLoadSpec(t, name, cqrsOrdersSpec(evTopic))
	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	g.waitReady(t)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g.ProjectionReady(evTopic) }, "projector ready")

	prod := kafkatest.Client(t)
	ctx := context.Background()

	produceEvent := func(key, ceType string, val []byte) {
		t.Helper()
		var hdrs []kgo.RecordHeader
		if ceType != "" {
			hdrs = append(hdrs, kgo.RecordHeader{Key: "ce_type", Value: []byte(ceType)})
		}
		rec := &kgo.Record{Topic: evTopic, Key: []byte(key), Value: val, Headers: hdrs}
		if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	produceEvent("ord-1", "OrderCreated", []byte(`{"id":"ord-1","customerId":"c1"}`))
	produceEvent("ord-2", "OrderCreated", []byte(`{"id":"ord-2","customerId":"c2"}`))

	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/orders", "", nil)
		return r.StatusCode == http.StatusOK && r.Header.Get("X-Projection-Count") == "2"
	}, "2 orders projected")

	colBefore, _ := call(t, g, name, http.MethodGet, "/orders", "", nil)
	etagBefore := colBefore.Header.Get("ETag")

	// 1. Delete ord-1 via CloudEvent ce_type in tombstoneOn: [OrderDeleted] (with non-empty JSON body).
	produceEvent("ord-1", "OrderDeleted", []byte(`{"id":"ord-1","deletedBy":"admin"}`))

	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/orders/ord-1", "", nil)
		return r.StatusCode == http.StatusNotFound
	}, "ord-1 deleted by OrderDeleted CloudEvent")

	// Collection count dropped to 1 and old collection ETag must NOT return 304.
	colMid, colMidBody := call(t, g, name, http.MethodGet, "/orders", "", nil, "If-None-Match", etagBefore)
	if colMid.StatusCode != http.StatusOK || colMid.Header.Get("X-Projection-Count") != "1" ||
		colMid.Header.Get("ETag") == etagBefore {
		t.Fatalf("collection after OrderDeleted: status=%d count=%q etag=%q body=%s",
			colMid.StatusCode, colMid.Header.Get("X-Projection-Count"), colMid.Header.Get("ETag"), colMidBody)
	}

	// 2. Delete ord-2 via raw Kafka null-value tombstone (Value: nil, no CloudEvents headers).
	produceEvent("ord-2", "", nil)

	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/orders/ord-2", "", nil)
		return r.StatusCode == http.StatusNotFound
	}, "ord-2 deleted by Kafka null-value tombstone")

	colEnd, colEndBody := call(t, g, name, http.MethodGet, "/orders", "", nil)
	if colEnd.StatusCode != http.StatusOK || colEnd.Header.Get("X-Projection-Count") != "0" || string(colEndBody) != "[]" {
		t.Fatalf("collection after all tombstones: %d count=%q body=%s",
			colEnd.StatusCode, colEnd.Header.Get("X-Projection-Count"), colEndBody)
	}
}

// merge: shallow merges top-level JSON object fields across partial update
// events while preserving untouched fields and 64-bit integer precision; also
// verifies pathParams, query, and header key expressions and 400 validation.
func TestReadModelShallowMergeAndKeyExpressions(t *testing.T) {
	name := kafkatest.Service(t, "merge-orders")
	evTopic := name + ".events"
	kafkatest.CreateTopics(t, kafkaenv.EventTopic(evTopic, 1))

	specYAML := fmt.Sprintf(`
openapi: 3.0.3
info: { title: Shallow Merge Orders, version: 1.0.0 }
paths:
  /orders/by-query:
    get:
      operationId: getByQuery
      x-conduktor-read-model:
        topic: %s
        key: $.request.query.orderId
        merge: shallow
      responses: { '200': { description: ok } }
  /orders/by-header:
    get:
      operationId: getByHeader
      x-conduktor-read-model:
        topic: %s
        key: $.request.headers.X-Order-Key
        merge: shallow
      responses: { '200': { description: ok } }
  /orders/{orderId}:
    parameters:
      - { name: orderId, in: path, required: true, schema: { type: string } }
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.orderId
        merge: shallow
      responses: { '200': { description: ok } }
`, evTopic, evTopic, evTopic)

	spec := mustLoadSpec(t, name, specYAML)
	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	g.waitReady(t)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g.ProjectionReady(evTopic) }, "projector ready")

	prod := kafkatest.Client(t)
	ctx := context.Background()

	// Emit OrderCreated (>256B payload to test shallow merge over zstd-compressed records + 64-bit integer ID).
	desc := strings.Repeat("initial-order-description-", 12)
	createdJSON := fmt.Sprintf(
		`{"id":"ord-77","customerId":"cust-9","status":"pending","ledgerSeq":9007199254740993,"notes":%q,"items":[{"sku":"KB","qty":1}]}`,
		desc,
	)
	if err := prod.ProduceSync(ctx, &kgo.Record{
		Topic:   evTopic,
		Key:     []byte("ord-77"),
		Value:   []byte(createdJSON),
		Headers: []kgo.RecordHeader{{Key: "ce_type", Value: []byte("OrderCreated")}},
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/orders/ord-77", "", nil)
		return r.StatusCode == http.StatusOK
	}, "OrderCreated projected")

	// Emit partial OrderPatched updating only "status" and adding "tracking".
	if err := prod.ProduceSync(ctx, &kgo.Record{
		Topic:   evTopic,
		Key:     []byte("ord-77"),
		Value:   []byte(`{"status":"shipped","tracking":"TRK-42"}`),
		Headers: []kgo.RecordHeader{{Key: "ce_type", Value: []byte("OrderPatched")}},
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	var mergedBody []byte
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, b := call(t, g, name, http.MethodGet, "/orders/ord-77", "", nil)
		mergedBody = b
		return r.StatusCode == http.StatusOK && r.Header.Get("X-Projection-Offset") == "1"
	}, "OrderPatched merged at offset 1")

	if !bytes.Contains(mergedBody, []byte(`"ledgerSeq":9007199254740993`)) {
		t.Fatalf("64-bit integer precision lost during shallow merge: %s", mergedBody)
	}
	var merged map[string]any
	if err := json.Unmarshal(mergedBody, &merged); err != nil {
		t.Fatal(err)
	}
	if merged["id"] != "ord-77" || merged["customerId"] != "cust-9" ||
		merged["status"] != "shipped" || merged["tracking"] != "TRK-42" || merged["notes"] != desc {
		t.Fatalf("shallow merged entity mismatch: %+v", merged)
	}

	// Query and header key expressions resolve to the same entity.
	qResp, qBody := call(t, g, name, http.MethodGet, "/orders/by-query?orderId=ord-77", "", nil)
	if qResp.StatusCode != http.StatusOK || !bytes.Equal(qBody, mergedBody) {
		t.Fatalf("GET by query: %d %s", qResp.StatusCode, qBody)
	}
	hResp, hBody := call(t, g, name, http.MethodGet, "/orders/by-header", "", nil, "X-Order-Key", "ord-77")
	if hResp.StatusCode != http.StatusOK || !bytes.Equal(hBody, mergedBody) {
		t.Fatalf("GET by header: %d %s", hResp.StatusCode, hBody)
	}

	// Invalid key evaluations return 400 Bad Request (ProblemInvalidRequest).
	for _, badTarget := range []string{
		"/orders/by-query",
		"/orders/by-query?orderId=",
		"/orders/by-query?orderId=a&orderId=b",
	} {
		r, b := call(t, g, name, http.MethodGet, badTarget, "", nil)
		problemOf(t, r, b, http.StatusBadRequest, gateway.ProblemInvalidRequest)
	}
	rMissingHdr, bMissingHdr := call(t, g, name, http.MethodGet, "/orders/by-header", "", nil)
	problemOf(t, rMissingHdr, bMissingHdr, http.StatusBadRequest, gateway.ProblemInvalidRequest)
}

// read_committed isolation: uncommitted (open transaction) and aborted
// transactional records on orders.events are NEVER visible to GET /orders/{id}
// or GET /orders.
func TestReadModelReadCommittedIsolation(t *testing.T) {
	name := kafkatest.Service(t, "iso-orders")
	evTopic := name + ".events"
	kafkatest.CreateTopics(t, kafkaenv.EventTopic(evTopic, 1))

	spec := mustLoadSpec(t, name, cqrsOrdersSpec(evTopic))
	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	g.waitReady(t)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g.ProjectionReady(evTopic) }, "projector ready")

	txProd := kafkatest.Client(t, kgo.TransactionalID(kafkatest.Service(t, "tx-iso")))
	ctx := context.Background()

	// 1. Open transaction, produce ord-uncommitted, flush to broker without ending transaction.
	if err := txProd.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{
		Topic: evTopic,
		Key:   []byte("ord-aborted"),
		Value: []byte(`{"id":"ord-aborted","status":"phantom"}`),
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Give consumer plenty of time to poll if it were erroneously read_uncommitted.
	time.Sleep(250 * time.Millisecond)
	rOpen, bOpen := call(t, g, name, http.MethodGet, "/orders/ord-aborted", "", nil)
	problemOf(t, rOpen, bOpen, http.StatusNotFound, gateway.ProblemNotFound)

	// Abort transaction 1.
	if err := txProd.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}

	// A cold-started gateway on a partition containing ONLY an aborted transaction
	// (and its trailing ABORT control marker) catches up without hanging and sees 0 entities.
	gAfterAbort := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: nil})
	gAfterAbort.waitReady(t)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return gAfterAbort.ProjectionReady(evTopic) },
		"cold-started gateway caught up past trailing ABORT control marker")
	rColdAborted, bColdAborted := call(t, gAfterAbort, name, http.MethodGet, "/orders/ord-aborted", "", nil)
	problemOf(t, rColdAborted, bColdAborted, http.StatusNotFound, gateway.ProblemNotFound)
	gAfterAbort.stop()

	// 2. Commit a real record in transaction 2 after the aborted offsets.
	if err := txProd.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := txProd.ProduceSync(ctx, &kgo.Record{
		Topic: evTopic,
		Key:   []byte("ord-committed"),
		Value: []byte(`{"id":"ord-committed","status":"confirmed"}`),
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}

	// Wait until ord-committed is visible, proving the projector read past
	// transaction 1's aborted offsets.
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/orders/ord-committed", "", nil)
		return r.StatusCode == http.StatusOK
	}, "committed record projected")

	// ord-aborted MUST still be 404 and absent from the collection!
	rAborted, bAborted := call(t, g, name, http.MethodGet, "/orders/ord-aborted", "", nil)
	problemOf(t, rAborted, bAborted, http.StatusNotFound, gateway.ProblemNotFound)

	colResp, colBody := call(t, g, name, http.MethodGet, "/orders", "", nil)
	if colResp.StatusCode != http.StatusOK || colResp.Header.Get("X-Projection-Count") != "1" ||
		bytes.Contains(colBody, []byte("ord-aborted")) {
		t.Fatalf("collection leaked aborted record: count=%q body=%s",
			colResp.Header.Get("X-Projection-Count"), colBody)
	}
}

// onUnavailable: fail (503 ProblemProjectionUnavailable) vs onUnavailable:
// passthrough (seamless fallback to live B before topic exists and when
// Broker.Pause(t) exceeds maxLag), plus onMiss: 404 vs onMiss: passthrough.
func TestReadModelUnavailableAndMissFallbacks(t *testing.T) {
	broker := kafkatest.Dedicated(t)
	name := kafkatest.Service(t, "fb-orders")
	evTopic := name + ".events"

	bRec := &recorder{}
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bRec.add(r)
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		id := parts[len(parts)-1]
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%q,"source":"live-b"}`, id)
	}))
	defer b.Close()

	specYAML := fmt.Sprintf(`
openapi: 3.0.3
info: { title: Fallback Orders, version: 1.0.0 }
paths:
  /strict/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get:
      operationId: getStrict
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.id
        maxLag: 400ms
        onUnavailable: fail
        onMiss: 404
      responses: { '200': { description: ok } }
  /resilient/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get:
      operationId: getResilient
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.id
        maxLag: 400ms
        onUnavailable: passthrough
        onMiss: passthrough
      responses: { '200': { description: ok } }
  /strict-all:
    get:
      operationId: listStrict
      x-conduktor-read-model:
        topic: %s
        collection: true
        maxLag: 400ms
        onUnavailable: fail
      responses: { '200': { description: ok } }
`, evTopic, evTopic, evTopic)

	svc := loadService(t, name, []byte(specYAML), b.URL)
	g := startGateway(t, gwOpts{brokers: broker.Brokers, timeout: 2 * time.Second}, svc)
	g.waitReady(t)

	// 1. Before <name>.events exists:
	// - onUnavailable: fail -> 503 ProblemProjectionUnavailable with Retry-After: 1
	// - onUnavailable: passthrough -> seamless HTTP GET fallback to live B with X-Projection-Status: fallback
	r503, b503 := call(t, g, name, http.MethodGet, "/strict/1", "", nil)
	problemOf(t, r503, b503, http.StatusServiceUnavailable, gateway.ProblemProjectionUnavailable)
	if r503.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After=%q, want 1", r503.Header.Get("Retry-After"))
	}
	rCol503, bCol503 := call(t, g, name, http.MethodGet, "/strict-all", "", nil)
	problemOf(t, rCol503, bCol503, http.StatusServiceUnavailable, gateway.ProblemProjectionUnavailable)

	rFallback, bFallback := call(t, g, name, http.MethodGet, "/resilient/1", "", nil)
	if rFallback.StatusCode != http.StatusOK ||
		rFallback.Header.Get("X-Projection-Status") != "fallback" ||
		string(bFallback) != `{"id":"1","source":"live-b"}` {
		t.Fatalf("before topic exists fallback: %d hdr=%v body=%s",
			rFallback.StatusCode, rFallback.Header, bFallback)
	}

	// 2. Create <name>.events and publish entity "1".
	admClient, err := kgo.NewClient(kafkaenv.ClientOpts(broker.Brokers)...)
	if err != nil {
		t.Fatal(err)
	}
	defer admClient.Close()
	cctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := kafkaenv.EnsureTopics(cctx, kadm.NewClient(admClient), kafkaenv.EventTopic(evTopic, 2)); err != nil {
		t.Fatal(err)
	}
	if err := admClient.ProduceSync(cctx, &kgo.Record{
		Topic: evTopic,
		Key:   []byte("1"),
		Value: []byte(`{"id":"1","source":"kafka-projection"}`),
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	kafkatest.Eventually(t, 15*time.Second, func() bool {
		r, body := call(t, g, name, http.MethodGet, "/strict/1", "", nil)
		return r.StatusCode == http.StatusOK && string(body) == `{"id":"1","source":"kafka-projection"}`
	}, "projector discovered dynamically created topic and projected entity 1")

	// Verify hit on /resilient/1 comes from Kafka without calling live B.
	bCallsBeforeHit := len(bRec.all())
	rHit, bHit := call(t, g, name, http.MethodGet, "/resilient/1", "", nil)
	if rHit.StatusCode != http.StatusOK || rHit.Header.Get("X-Projection-Status") != "hit" ||
		string(bHit) != `{"id":"1","source":"kafka-projection"}` || len(bRec.all()) != bCallsBeforeHit {
		t.Fatalf("resilient hit: status=%d hdr=%v body=%s bCalls=%d",
			rHit.StatusCode, rHit.Header, bHit, len(bRec.all()))
	}

	// 3. Key miss: onMiss: 404 vs onMiss: passthrough ("miss-fallback").
	rMiss404, bMiss404 := call(t, g, name, http.MethodGet, "/strict/only-in-b", "", nil)
	problemOf(t, rMiss404, bMiss404, http.StatusNotFound, gateway.ProblemNotFound)
	if rMiss404.Header.Get("X-Projection-Status") != "miss" {
		t.Fatalf("X-Projection-Status=%q, want miss", rMiss404.Header.Get("X-Projection-Status"))
	}

	rMissFB, bMissFB := call(t, g, name, http.MethodGet, "/resilient/only-in-b", "", nil)
	if rMissFB.StatusCode != http.StatusOK ||
		rMissFB.Header.Get("X-Projection-Status") != "miss-fallback" ||
		string(bMissFB) != `{"id":"only-in-b","source":"live-b"}` {
		t.Fatalf("onMiss passthrough: %d hdr=%v body=%s", rMissFB.StatusCode, rMissFB.Header, bMissFB)
	}

	// 4. Freeze Kafka with broker.Pause(t) until maxLag (400ms) is exceeded!
	broker.Pause(t)
	paused := true
	t.Cleanup(func() {
		if paused {
			broker.Unpause(t)
		}
	})

	kafkatest.Eventually(t, 5*time.Second, func() bool {
		r, _ := call(t, g, name, http.MethodGet, "/strict/1", "", nil)
		return r.StatusCode == http.StatusServiceUnavailable
	}, "strict projection turns 503 once paused broker exceeds maxLag")

	rPaused503, bPaused503 := call(t, g, name, http.MethodGet, "/strict/1", "", nil)
	problemOf(t, rPaused503, bPaused503, http.StatusServiceUnavailable, gateway.ProblemProjectionUnavailable)

	// Meanwhile /resilient/1 seamlessly falls back to live B!
	rPausedFB, bPausedFB := call(t, g, name, http.MethodGet, "/resilient/1", "", nil)
	if rPausedFB.StatusCode != http.StatusOK ||
		rPausedFB.Header.Get("X-Projection-Status") != "fallback" ||
		string(bPausedFB) != `{"id":"1","source":"live-b"}` {
		t.Fatalf("paused broker passthrough fallback: %d hdr=%v body=%s",
			rPausedFB.StatusCode, rPausedFB.Header, bPausedFB)
	}

	// 5. Unpause broker -> projection recovers automatically once broker responds again!
	broker.Unpause(t)
	paused = false

	kafkatest.Eventually(t, 15*time.Second, func() bool {
		r, body := call(t, g, name, http.MethodGet, "/strict/1", "", nil)
		return r.StatusCode == http.StatusOK && string(body) == `{"id":"1","source":"kafka-projection"}`
	}, "projection recovers after broker unpause")
}
