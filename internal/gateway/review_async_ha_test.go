package gateway_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/devidp"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReviewAsyncStatusAcrossReplicasAndRestart(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	name := kafkatest.Service(t, "async-ha")
	gw1Instance := kafkatest.Service(t, "gw1")
	gw2Instance := kafkatest.Service(t, "gw2")

	// Use distinct signing keys per gateway replica, unioned in TrustedGatewayKeys,
	// so multi-replica / rotated-key deployments verify each other's async status records.
	pub1, priv1, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	gw1Signer, err := identity.NewSigner(identity.RoleGateway, "gw-key-1", priv1.Seed())
	if err != nil {
		t.Fatal(err)
	}
	pub2, priv2, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	gw2Signer, err := identity.NewSigner(identity.RoleGateway, "gw-key-2", priv2.Seed())
	if err != nil {
		t.Fatal(err)
	}
	gatewayTrust, err := identity.NewTrustedKeys(identity.RoleGateway, identity.Keyring{
		"gw-key-1": pub1,
		"gw-key-2": pub2,
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		gateMu     sync.Mutex
		holdFirst  = true
		enteredB   = make(chan struct{}, 1)
		releaseB   = make(chan struct{})
		releaseB1  sync.Once
		callsByKey sync.Map // path -> *atomic.Int32
	)
	defer releaseB1.Do(func() { close(releaseB) })

	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		cntAny, _ := callsByKey.LoadOrStore(r.URL.Path, &atomic.Int32{})
		cntAny.(*atomic.Int32).Add(1)

		gateMu.Lock()
		shouldHold := holdFirst
		holdFirst = false
		gateMu.Unlock()
		if shouldHold {
			enteredB <- struct{}{}
			<-releaseB
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	defer b.Close()

	svc := loadService(t, name, []byte(asyncEchoSpec), b.URL)

	// While a ModeAsync gateway has not finished initial catch-up (!g.Ready()),
	// GET /_hok/requests/{id} must return 503 Retry-After: 1 instead of a false 404.
	unready := startGateway(t, gwOpts{
		brokers:            []string{"127.0.0.1:1"},
		signer:             gw1Signer,
		trustedGatewayKeys: gatewayTrust,
	}, svc)
	unreadyResp, unreadyBody := call(t, unready, name, "GET", "/_hok/requests/"+wire.NewRequestID(), "", nil)
	problemOf(t, unreadyResp, unreadyBody, http.StatusServiceUnavailable, gateway.ProblemTransportUnavailable)
	if unreadyResp.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After=%q, want 1", unreadyResp.Header.Get("Retry-After"))
	}
	unready.stop()

	gw1 := startGateway(t, gwOpts{
		instance:           gw1Instance,
		brokers:            brokers,
		signer:             gw1Signer,
		trustedGatewayKeys: gatewayTrust,
	}, svc)
	gw2 := startGateway(t, gwOpts{
		instance:           gw2Instance,
		brokers:            brokers,
		signer:             gw2Signer,
		trustedGatewayKeys: gatewayTrust,
	}, svc)
	gw1.waitReady(t)
	gw2.waitReady(t)

	runBridge := func(instance string) (stop func()) {
		br, err := bridge.New(bridge.Config{
			Brokers:        brokers,
			Instance:       instance,
			Service:        name,
			Upstream:       b.URL,
			Spec:           svc.Spec,
			Signer:         keys().bridge,
			Keys:           gatewayTrust,
			SessionTimeout: 6 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		bctx, bcancel := context.WithCancel(context.Background())
		bdone := make(chan error, 1)
		go func() { bdone <- br.Run(bctx) }()
		kafkatest.Eventually(t, 15*time.Second, func() bool {
			return br.Connected() && br.AssignedPartitions() == 3
		}, "bridge partitions assigned")
		return func() {
			bcancel()
			if err := <-bdone; err != nil {
				t.Fatalf("bridge %s: %v", instance, err)
			}
		}
	}

	stopBr1 := runBridge("br-1")
	var br1Stopped bool
	t.Cleanup(func() {
		if !br1Stopped {
			stopBr1()
		}
	})

	// --- Part (a): Submit 202 on gw1 -> GET on gw2 returns 200 accepted immediately,
	// and 200 completed once bridge finishes! ---
	reqPayload1 := []byte(`{"job":"alpha"}`)
	sub1, subBody1 := call(t, gw1, name, "POST", "/jobs/1", "application/json", reqPayload1,
		wire.IdempotencyKeyHeader, "idem-ha-1")
	if sub1.StatusCode != http.StatusAccepted {
		t.Fatalf("gw1 submit status=%d body=%s", sub1.StatusCode, subBody1)
	}
	loc1 := sub1.Header.Get("Location")
	reqID1 := sub1.Header.Get(wire.RequestIDHeader)

	// Immediate poll on sibling replica gw2 (zero sleep, zero Eventually) must return 200 accepted!
	poll2Resp, poll2Body := call(t, gw2, name, "GET", loc1, "", nil)
	if poll2Resp.StatusCode != http.StatusOK {
		t.Fatalf("immediate GET on gw2 returned %d: %s", poll2Resp.StatusCode, poll2Body)
	}
	var stAccepted gateway.AsyncStatus
	if err := json.Unmarshal(poll2Body, &stAccepted); err != nil {
		t.Fatal(err)
	}
	if stAccepted.RequestID != reqID1 || stAccepted.Status != "accepted" || stAccepted.Service != name {
		t.Fatalf("gw2 accepted status: %+v", stAccepted)
	}

	// Cross-tenant isolation holds on gw2 as well.
	otherTok := token(t, func(tk *devidp.Token) { tk.Application = "other-app"; tk.Instance = "other-1" })
	otherResp, otherBody := call(t, gw2, name, "GET", loc1, "", nil, "Authorization", "", "Authorization", "Bearer "+otherTok)
	problemOf(t, otherResp, otherBody, http.StatusNotFound, gateway.ProblemNoOperation)

	// Forged record on http.async-status must be rejected and never corrupt gw2's state.
	_, roguePriv, _ := ed25519.GenerateKey(nil)
	rogueSigner, err := identity.NewSigner(identity.RoleGateway, "gw-key-1", roguePriv.Seed())
	if err != nil {
		t.Fatal(err)
	}
	forgedPayload := []byte(`{"v":1,"callerApp":"checkout","status":{"requestId":"` + reqID1 + `","status":"completed","service":"` + name + `","operationId":"submitJob","httpStatus":500,"outcome":"Failed"},"updatedAt":"2026-12-29T00:00:00Z"}`)
	forgedRec := &kgo.Record{
		Topic: "http.async-status",
		Key:   []byte(reqID1),
		Value: forgedPayload,
		Headers: []kgo.RecordHeader{
			{Key: wire.HeaderKeyID, Value: []byte(rogueSigner.KeyID())},
			{Key: wire.HeaderSig, Value: []byte("Zm9yZ2Vk")},
		},
	}
	if err := kafkatest.Client(t).ProduceSync(context.Background(), forgedRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Wait until B received /jobs/1, then release B so the bridge finishes reqID1.
	<-enteredB
	releaseB1.Do(func() { close(releaseB) })

	var stCompleted1 gateway.AsyncStatus
	kafkatest.Eventually(t, 15*time.Second, func() bool {
		r, body := call(t, gw2, name, "GET", loc1, "", nil)
		if r.StatusCode != http.StatusOK {
			return false
		}
		_ = json.Unmarshal(body, &stCompleted1)
		return stCompleted1.Status == "completed"
	}, "gw2 sees completed status for reqID1")
	if stCompleted1.HTTPStatus != http.StatusCreated || stCompleted1.Outcome != wire.OutcomeSucceeded || stCompleted1.Fault != "" {
		t.Fatalf("gw2 completed status: %+v", stCompleted1)
	}

	// --- Part (b): Bridge finishes BOTH a normal execution AND an Idempotency-Key
	// replay (which emits no Result!) while gw1 is STOPPED -> gw1 restarts with the
	// same Instance -> GET on gw1 returns 200 completed (NOT 404)! ---
	stopBr1()
	br1Stopped = true

	// Submit a fresh async command (reqID2) AND an exact Idempotency-Key replay of
	// idem-ha-1 (reqID3) to gw1 while no bridge is running.
	sub2, subBody2 := call(t, gw1, name, "POST", "/jobs/2", "application/json", []byte(`{"job":"beta"}`),
		wire.IdempotencyKeyHeader, "idem-ha-2")
	if sub2.StatusCode != http.StatusAccepted {
		t.Fatalf("gw1 submit2 status=%d body=%s", sub2.StatusCode, subBody2)
	}
	loc2 := sub2.Header.Get("Location")
	reqID2 := sub2.Header.Get(wire.RequestIDHeader)

	sub3, subBody3 := call(t, gw1, name, "POST", "/jobs/1", "application/json", reqPayload1,
		wire.IdempotencyKeyHeader, "idem-ha-1")
	if sub3.StatusCode != http.StatusAccepted {
		t.Fatalf("gw1 replay submit3 status=%d body=%s", sub3.StatusCode, subBody3)
	}
	loc3 := sub3.Header.Get("Location")
	reqID3 := sub3.Header.Get(wire.RequestIDHeader)

	// Both reqID2 and reqID3 are immediately visible as "accepted" on gw2.
	for _, loc := range []string{loc2, loc3} {
		r, body := call(t, gw2, name, "GET", loc, "", nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("gw2 GET %s before stop: %d %s", loc, r.StatusCode, body)
		}
	}

	// Record replyTopic end offset before stopping gw1, then STOP gw1 completely!
	replyTopic1 := wire.ReplyTopic(gw1Instance)
	adm := kafkatest.Admin(t)
	replyOffsetOf := func() int64 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ends, err := adm.ListEndOffsets(ctx, replyTopic1)
		if err != nil {
			t.Fatal(err)
		}
		o, _ := ends.Lookup(replyTopic1, 0)
		return o.Offset
	}
	beforeReplies := replyOffsetOf()
	gw1.stop()

	// Start bridge while gw1 is STOPPED: bridge executes reqID2 and replays reqID3!
	stopBr2 := runBridge("br-2")
	t.Cleanup(stopBr2)

	// Wait until both replies (plus their transaction commit markers) are committed
	// to http.replies.<gw1Instance> while gw1 is down.
	kafkatest.Eventually(t, 15*time.Second, func() bool {
		// Read committed records on replyTopic1 to confirm both reqID2 and reqID3 arrived.
		cl := kafkatest.Client(t,
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
				replyTopic1: {0: kgo.NewOffset().At(beforeReplies)},
			}),
			kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		)
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		seen2, seen3 := false, false
		for ctx.Err() == nil && (!seen2 || !seen3) {
			for _, r := range cl.PollFetches(ctx).Records() {
				switch string(r.Key) {
				case reqID2:
					seen2 = true
				case reqID3:
					seen3 = true
				}
			}
		}
		return seen2 && seen3
	}, "bridge committed replies for both reqID2 and replay reqID3 while gw1 was stopped")

	// Restart gw1 with the EXACT SAME Instance!
	gw1Restarted := startGateway(t, gwOpts{
		instance:           gw1Instance,
		brokers:            brokers,
		signer:             gw1Signer,
		trustedGatewayKeys: gatewayTrust,
	}, svc)
	gw1Restarted.waitReady(t)

	// Both normal reqID2 AND idempotent replay reqID3 must immediately return 200 completed on restarted gw1!
	for _, tc := range []struct {
		label string
		loc   string
		id    string
	}{
		{"executed while gw1 stopped", loc2, reqID2},
		{"idempotent replay while gw1 stopped", loc3, reqID3},
	} {
		r, body := call(t, gw1Restarted, name, "GET", tc.loc, "", nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("restarted gw1 GET %s (%s): status=%d body=%s", tc.loc, tc.label, r.StatusCode, body)
		}
		var st gateway.AsyncStatus
		if err := json.Unmarshal(body, &st); err != nil {
			t.Fatal(err)
		}
		if st.RequestID != tc.id || st.Status != "completed" || st.HTTPStatus != http.StatusCreated || st.Outcome != wire.OutcomeSucceeded {
			t.Fatalf("restarted gw1 %s: got %+v", tc.label, st)
		}
	}

	// Sibling replica gw2 ALSO receives the recovered completions published by gw1 on startup!
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		for _, loc := range []string{loc2, loc3} {
			r, body := call(t, gw2, name, "GET", loc, "", nil)
			if r.StatusCode != http.StatusOK {
				return false
			}
			var st gateway.AsyncStatus
			_ = json.Unmarshal(body, &st)
			if st.Status != "completed" || st.HTTPStatus != http.StatusCreated {
				return false
			}
		}
		return true
	}, "gw2 also converged to completed for reqID2 and replay reqID3")

	// Confirm upstream B executed /jobs/1 only once (idem-ha-1 replay did not call B twice).
	if c1, ok := callsByKey.Load("/jobs/1"); !ok || c1.(*atomic.Int32).Load() != 1 {
		t.Fatalf("upstream calls to /jobs/1 = %v, want 1", c1)
	}
	if c2, ok := callsByKey.Load("/jobs/2"); !ok || c2.(*atomic.Int32).Load() != 1 {
		t.Fatalf("upstream calls to /jobs/2 = %v, want 1", c2)
	}
	_ = kadm.NewClient
}

func TestReviewObserveOnlyReadinessAndTruncatedResult(t *testing.T) {
	t.Run("observe-only gateway is Ready when Kafka is down", func(t *testing.T) {
		up, _ := echoB(t)
		svc := loadService(t, "obs-cold", []byte("x-conduktor-mode: observe\n"+echoSpec), up.URL)
		g := startGateway(t, gwOpts{brokers: []string{"127.0.0.1:1"}}, svc)
		kafkatest.Eventually(t, 5*time.Second, g.Ready, "observe-only gateway ready without Kafka")
		if g.KafkaConnected() {
			t.Fatal("expected KafkaConnected() == false when brokers are 127.0.0.1:1")
		}
		resp, body := call(t, g, "obs-cold", "POST", "/echo/1?status=201", "application/json", []byte(`{"ok":true}`))
		if resp.StatusCode != http.StatusCreated || string(body) != `{"ok":true}` {
			t.Fatalf("POST status=%d body=%s", resp.StatusCode, body)
		}
	})

	t.Run("truncated observe response returns 502 FaultResponseIncomplete and emits ObservedResult", func(t *testing.T) {
		name := kafkatest.Service(t, "obs-trunc")
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "20")
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, "part")
		}))
		defer b.Close()

		g := startGateway(t, gwOpts{}, loadService(t, name, []byte("x-conduktor-mode: observe\n"+echoSpec), b.URL))
		g.waitReady(t)

		resp, body := call(t, g, name, "POST", "/echo/1", "text/plain", []byte("hello"))
		prob := problemOf(t, resp, body, http.StatusBadGateway, wire.ProblemType(wire.FaultResponseIncomplete))
		if prob.Detail == "" {
			t.Fatalf("expected non-empty problem detail: %+v", prob)
		}

		recs := kafkatest.Consume(t, wire.ResultTopic(name), 10*time.Second, func(rs []*kgo.Record) bool {
			return len(rs) >= 1
		})
		res, err := wire.DecodeObservedResult(recs[0], keys().gatewayTrust)
		if err != nil {
			t.Fatalf("DecodeObservedResult: %v", err)
		}
		if res.Response.Fault != wire.FaultResponseIncomplete || res.Response.UpstreamStatus != http.StatusCreated || res.Outcome != wire.OutcomeSucceeded {
			t.Fatalf("observed result for truncated response: %+v", res)
		}
	})

	t.Run("truncated oversized observe response aborts downstream stream", func(t *testing.T) {
		name := kafkatest.Service(t, "obs-big-trunc")
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "2000000")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write(bytes.Repeat([]byte("a"), wire.MaxBodyBytes+128))
		}))
		defer b.Close()

		g := startGateway(t, gwOpts{}, loadService(t, name, []byte("x-conduktor-mode: observe\n"+echoSpec), b.URL))
		g.waitReady(t)

		req, _ := http.NewRequest("POST", g.srv.URL+"/echo/1", nil)
		req.Host = name
		req.Header.Set("Authorization", "Bearer "+token(t))
		resp, err := g.srv.Client().Do(req)
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		if err == nil {
			t.Fatal("expected downstream read error when oversized upstream body truncated")
		}
	})
}
