package gateway_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReviewAsyncStatusAboveCacheCapacity(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	name := kafkatest.Service(t, "async-cap")
	b, _ := echoB(t)
	svc := loadService(t, name, []byte(asyncEchoSpec), b.URL)

	// Configure tiny AsyncCacheSize=8 so 24 accepted requests force 16 live evictions.
	startSmallCacheGW := func(inst string) *gw {
		w := startGateway(t, gwOpts{instance: inst, brokers: brokers, asyncCacheSize: 8}, svc)
		w.waitReady(t)
		return w
	}

	inst1 := kafkatest.Service(t, "gwcap1")
	inst2 := kafkatest.Service(t, "gwcap2")
	gw1 := startSmallCacheGW(inst1)
	gw2 := startSmallCacheGW(inst2)

	var firstLoc, firstID string
	for i := range 24 {
		resp, body := call(t, gw1, name, "POST", fmt.Sprintf("/jobs/%d", i), "application/json", []byte(`{"n":1}`))
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("submit %d: %d %s", i, resp.StatusCode, body)
		}
		if i == 0 {
			firstLoc = resp.Header.Get("Location")
			firstID = resp.Header.Get(wire.RequestIDHeader)
		}
	}

	// Despite LRU size 8 (oldest ID evicted from RAM), both replicas recover firstID from http.async-status!
	for _, g := range []*gw{gw1, gw2} {
		resp, body := call(t, g, name, "GET", firstLoc, "", nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("pre-restart GET %s: status=%d body=%s", firstLoc, resp.StatusCode, body)
		}
		var st gateway.AsyncStatus
		if err := json.Unmarshal(body, &st); err != nil || st.RequestID != firstID {
			t.Fatalf("pre-restart body=%s err=%v", body, err)
		}
	}

	// Restart both replicas with the same tiny cache size and re-query firstID!
	gw1.stop()
	gw2.stop()
	gw1 = startSmallCacheGW(inst1)
	gw2 = startSmallCacheGW(inst2)

	for _, g := range []*gw{gw1, gw2} {
		resp, body := call(t, g, name, "GET", firstLoc, "", nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("post-restart GET %s: status=%d body=%s", firstLoc, resp.StatusCode, body)
		}
	}
}

func TestReviewReadModelPolicyIsolationCollectionControlsAndTopicRecreation(t *testing.T) {
	broker := kafkatest.Dedicated(t)
	ctx := t.Context()
	admClient, err := kgo.NewClient(kgo.SeedBrokers(broker.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admClient.Close()
	adm := kadm.NewClient(admClient)

	evTopic := "wave2.debit.events"
	createTopic := func() {
		res, err := adm.CreateTopics(ctx, 1, 1, nil, evTopic)
		if err != nil {
			t.Fatal(err)
		}
		if err := res.Error(); err != nil {
			t.Fatal(err)
		}
	}
	createTopic()

	specYAML := fmt.Sprintf(`
openapi: 3.0.3
info: { title: Wave2Proj, version: 1.0.0 }
paths:
  /view/{id}:
    get:
      operationId: getEntity
      parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
      responses: { '200': { description: ok } }
      x-conduktor-read-model:
        topic: %s
        keyFrom: $.request.pathParams.id
        maxLag: 1s
        onUnavailable: 503
  /view:
    get:
      operationId: listEntities
      responses: { '200': { description: ok } }
      x-conduktor-read-model:
        topic: %s
        collection: true
        maxLag: 1s
  /patch/{id}:
    get:
      operationId: getPatchedEntity
      parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
      responses: { '200': { description: ok } }
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.id
        maxLag: 1s
        merge: shallow
        tombstoneOn: [Deleted]
`, evTopic, evTopic, evTopic)

	parsed, err := apispec.Load("proj", []byte(specYAML))
	if err != nil {
		t.Fatal(err)
	}
	svc := gateway.Service{Spec: parsed}
	g := startGateway(t, gwOpts{brokers: broker.Brokers}, svc)
	kafkatest.Eventually(t, 10*time.Second, func() bool { return g.ProjectionReady(evTopic) }, "projection ready")

	publish := func(key string, val []byte, ceType string) {
		cl, err := kgo.NewClient(kgo.SeedBrokers(broker.Brokers...))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		r := &kgo.Record{
			Topic:   evTopic,
			Key:     []byte(key),
			Value:   val,
			Headers: []kgo.RecordHeader{{Key: "ce_type", Value: []byte(ceType)}},
		}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Policy isolation: shallow merge & tombstoneOn on /patch/{id} must NOT leak into /view/{id}!
	publish("a", []byte(`{"id":"a","old":1,"score":10}`), "Created")
	publish("a", []byte(`{"id":"a","new":2,"score":20}`), "Patched")
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		_, body := call(t, g, "proj", "GET", "/patch/a", "", nil)
		return strings.Contains(string(body), `"new":2`)
	}, "patch projected")

	_, replaceBody := call(t, g, "proj", "GET", "/view/a", "", nil)
	_, shallowBody := call(t, g, "proj", "GET", "/patch/a", "", nil)
	if strings.Contains(string(replaceBody), `"old"`) || !strings.Contains(string(shallowBody), `"old"`) {
		t.Fatalf("merge policy leaked across operations: replace=%s shallow=%s", replaceBody, shallowBody)
	}

	publish("a", []byte(`{"id":"a","closed":true,"score":5}`), "Deleted")
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		resp, _ := call(t, g, "proj", "GET", "/patch/a", "", nil)
		return resp.StatusCode == http.StatusNotFound
	}, "tombstoneOn applied to /patch/a")
	if resp, _ := call(t, g, "proj", "GET", "/view/a", "", nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("tombstoneOn leaked to /view/a: status=%d", resp.StatusCode)
	}

	// 2. Collection filtering, sorting & limit controls.
	publish("b", []byte(`{"id":"b","tier":"gold","score":100}`), "Created")
	publish("c", []byte(`{"id":"c","tier":"gold","score":300}`), "Created")
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		resp, _ := call(t, g, "proj", "GET", "/view/c", "", nil)
		return resp.StatusCode == http.StatusOK
	}, "c projected")

	resp, body := call(t, g, "proj", "GET", "/view?tier=gold&sort=-score&limit=1", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Projection-Count") != "1" {
		t.Fatalf("filtered collection: status=%d count=%q body=%s", resp.StatusCode, resp.Header.Get("X-Projection-Count"), body)
	}
	if !strings.Contains(string(body), `"id":"c"`) || strings.Contains(string(body), `"id":"b"`) {
		t.Fatalf("expected top gold item c only, got %s", body)
	}
	if badResp, _ := call(t, g, "proj", "GET", "/view?limit=0", "", nil); badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on limit=0, got %d", badResp.StatusCode)
	}

	// 3. Source topic deletion & recreation under a new TopicID.
	delRes, err := adm.DeleteTopics(ctx, evTopic)
	if err != nil {
		t.Fatal(err)
	}
	if err := delRes.Error(); err != nil {
		t.Fatal(err)
	}
	kafkatest.Eventually(t, 5*time.Second, func() bool {
		r, _ := call(t, g, "proj", "GET", "/view/b", "", nil)
		return r.StatusCode == http.StatusServiceUnavailable
	}, "deleted topic invalidated to 503")

	createTopic()
	publish("d", []byte(`{"id":"d","tier":"silver","score":50}`), "Created")
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		r, _ := call(t, g, "proj", "GET", "/view/d", "", nil)
		return r.StatusCode == http.StatusOK
	}, "recreated topic rebuilt with d")

	if oldResp, _ := call(t, g, "proj", "GET", "/view/b", "", nil); oldResp.StatusCode != http.StatusNotFound {
		t.Fatalf("stale key b from deleted topic still present: status=%d", oldResp.StatusCode)
	}
}
