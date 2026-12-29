package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/demo/payments"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMultiInstanceClusterHotReloadAndFailover(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	svcName := kafkatest.Service(t, "payha")
	evTopic := svcName + ".events"

	paySvc := payments.New()
	paySrv := httptest.NewServer(paySvc.Handler())
	defer paySrv.Close()

	buildSpec := func(mode, extraSecurity string, withReadModel bool) []byte {
		rmBlock := ""
		if withReadModel {
			rmBlock = fmt.Sprintf(`
      x-conduktor-read-model:
        topic: %s
        key: $.request.pathParams.chargeId
        maxLag: 5s
        onUnavailable: passthrough
        onMiss: "404"`, evTopic)
		}
		return []byte(fmt.Sprintf(`
openapi: "3.1.0"
info:
  title: Payments HA
  version: "1.0.0"
%spaths:
  /charges:
    post:
      operationId: createCharge
      x-conduktor-mode: %s
      x-conduktor-event:
        topic: %s
        type: ChargeCreated
        on: 201
        key: $.response.body.id
        value:
          id: $.response.body.id
          accountId: $.response.body.accountId
          amountCents: $.response.body.amountCents
          currency: $.response.body.currency
      responses:
        "201":
          description: Charged
  /charges/{chargeId}:
    get:
      operationId: getCharge
      parameters:
        - name: chargeId
          in: path
          required: true
          schema: { type: string }%s
      responses:
        "200":
          description: Charge
  /accounts/{accountId}:
    get:
      operationId: getAccount
      parameters:
        - name: accountId
          in: path
          required: true
          schema: { type: string }
      responses:
        "200":
          description: Account
`, extraSecurity, mode, evTopic, rmBlock))
	}

	v1Raw := buildSpec("observe", "", false)
	v1Spec, err := apispec.Load(svcName, v1Raw)
	if err != nil {
		t.Fatal(err)
	}

	kafkatest.CreateTopics(t,
		kafkaenv.CommandTopic(svcName, 3),
		kafkaenv.ResultTopic(svcName, 3),
	)
	kafkatest.CreateTopics(t, events.Topics(v1Spec, 3, time.Hour)...)

	k := keys()
	quietLog := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// 1. Start 3 independent Gateway instances (each owning http.responses.<inst>).
	gws := make([]*gw, 3)
	for i := range gws {
		inst := kafkatest.Service(t, fmt.Sprintf("gwha%d", i))
		gws[i] = startGateway(t, gwOpts{
			instance:           inst,
			brokers:            brokers,
			timeout:            4 * time.Second,
			trustedGatewayKeys: k.gatewayTrust,
		}, loadService(t, svcName, v1Raw, paySrv.URL))
		gws[i].waitReady(t)
	}

	// 2. Start 2 Bridge instances sharing consumer group hok-bridge.<svcName> with disk StateDir.
	type runningBridge struct {
		b      *bridge.Bridge
		cancel context.CancelFunc
		done   chan error
	}
	startBridgeInstance := func(idx int, spec *apispec.Service) *runningBridge {
		b, berr := bridge.New(bridge.Config{
			Service:        svcName,
			Instance:       fmt.Sprintf("br-%d", idx),
			Brokers:        brokers,
			Spec:           spec,
			Keys:           k.gatewayTrust,
			Signer:         k.bridge,
			Upstream:       paySrv.URL,
			SessionTimeout: 6 * time.Second,
			StateDir:       t.TempDir(),
			Log:            quietLog,
		})
		if berr != nil {
			t.Fatal(berr)
		}
		bctx, bcancel := context.WithCancel(context.Background())
		bdone := make(chan error, 1)
		go func() { bdone <- b.Run(bctx) }()
		rb := &runningBridge{b: b, cancel: bcancel, done: bdone}
		t.Cleanup(func() {
			bcancel()
			select {
			case <-bdone:
			case <-time.After(10 * time.Second):
			}
		})
		return rb
	}

	br0 := startBridgeInstance(0, v1Spec)
	br1 := startBridgeInstance(1, v1Spec)
	kafkatest.Eventually(t, 20*time.Second, func() bool {
		return br0.b.Connected() && br1.b.Connected() &&
			br0.b.AssignedPartitions()+br1.b.AssignedPartitions() == 3
	}, "2 bridge replicas assigned all 3 partitions")

	// 3. Start Deriver and Auditor, asserting their new Cloud-Native Ready() probes!
	der, err := events.New(events.Config{
		Brokers:        brokers,
		Service:        v1Spec,
		Instance:       "der-0",
		BridgeKeys:     k.bridgeTrust,
		GatewayKeys:    k.gatewayTrust,
		Logger:         quietLog,
		SessionTimeout: 6 * time.Second,
		DedupWindow:    time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	derCtx, derCancel := context.WithCancel(context.Background())
	derDone := make(chan error, 1)
	go func() { derDone <- der.Run(derCtx) }()
	t.Cleanup(func() {
		derCancel()
		<-derDone
	})
	kafkatest.Eventually(t, 15*time.Second, der.Ready, "deriver ready")

	var audReady atomic.Bool
	audCtx, audCancel := context.WithCancel(context.Background())
	audDone := make(chan error, 1)
	go func() {
		audDone <- audit.Run(audCtx, audit.Config{
			Brokers:     brokers,
			Group:       "aud-" + svcName,
			Topics:      `^http\.(requests|results)\.` + svcName + `$`,
			GatewayKeys: k.gatewayTrust,
			BridgeKeys:  k.bridgeTrust,
			Out:         io.Discard,
			Logger:      quietLog,
			Ready:       &audReady,
		})
	}()
	t.Cleanup(func() {
		audCancel()
		<-audDone
	})
	kafkatest.Eventually(t, 15*time.Second, audReady.Load, "auditor ready")

	checkDebitCount := func(acct string) int {
		t.Helper()
		resp, body := call(t, gws[0], svcName, "GET", "/accounts/"+acct, "", nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /accounts/%s: %d %s", acct, resp.StatusCode, body)
		}
		var out struct {
			DebitCount int `json:"debitCount"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		return out.DebitCount
	}

	// Phase 1: Send 9 keyed observe-mode charges across all 3 Gateway instances.
	obsChargeIDs := make([]string, 9)
	for i := range 9 {
		acct := fmt.Sprintf("acct-obs-%d", i)
		payload := []byte(fmt.Sprintf(`{"accountId":%q,"amountCents":500,"currency":"EUR"}`, acct))
		resp, body := call(t, gws[i%3], svcName, "POST", "/charges", "application/json", payload,
			"Idempotency-Key", fmt.Sprintf("idem-obs-%d", i))
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("observe charge %d: %d %s", i, resp.StatusCode, body)
		}
		var ch struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(body, &ch); err != nil || ch.ID == "" {
			t.Fatalf("decode charge %d: %v (%s)", i, err, body)
		}
		obsChargeIDs[i] = ch.ID
	}

	// Wait for Deriver to commit all 9 observed ChargeCreated events.
	evConsumer, err := kgo.NewClient(kafkaenv.ClientOpts(brokers,
		kgo.ConsumeTopics(evTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)...)
	if err != nil {
		t.Fatal(err)
	}
	defer evConsumer.Close()
	committedEvents := 0
	kafkatest.Eventually(t, 15*time.Second, func() bool {
		pctx, pcancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		fs := evConsumer.PollFetches(pctx)
		pcancel()
		fs.EachRecord(func(_ *kgo.Record) { committedEvents++ })
		return committedEvents >= 9
	}, "9 observed ChargeCreated events committed")

	// Phase 2A: Fail-closed hot-reload check — spec requiring unconfigured upstream credential must be rejected!
	unconfiguredSec := `
security:
  - missingKey: []
components:
  securitySchemes:
    missingKey:
      type: apiKey
      in: header
      name: X-Missing-Secret
`
	badSpec, err := apispec.Load(svcName, buildSpec("observe", unconfiguredSec, false))
	if err != nil {
		t.Fatal(err)
	}
	if err := gws[0].UpdateServiceSpec(svcName, badSpec); err == nil {
		t.Fatal("expected fail-closed UpdateServiceSpec rejection when upstream credentials are missing")
	}

	// Phase 2B: Live zero-downtime hot-reload promoting POST /charges from observe -> sync
	// AND enabling a materialized GET /charges/{chargeId} read-model across all 3 Gateways, 2 Bridges, and Deriver!
	v2Raw := buildSpec("sync", "", true)
	v2Spec, err := apispec.Load(svcName, v2Raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := der.UpdateSpec(t.Context(), v2Spec, 3); err != nil {
		t.Fatalf("deriver UpdateSpec: %v", err)
	}
	if err := br0.b.UpdateSpec(t.Context(), v2Spec); err != nil {
		t.Fatalf("br0 UpdateSpec: %v", err)
	}
	if err := br1.b.UpdateSpec(t.Context(), v2Spec); err != nil {
		t.Fatalf("br1 UpdateSpec: %v", err)
	}
	for i, g := range gws {
		if err := g.UpdateServiceSpec(svcName, v2Spec); err != nil {
			t.Fatalf("gw[%d] UpdateServiceSpec: %v", i, err)
		}
	}

	// Wait for dynamically spawned read-model projectors on all 3 Gateways to catch up!
	kafkatest.Eventually(t, 15*time.Second, func() bool {
		return gws[0].ProjectionReady(evTopic) && gws[1].ProjectionReady(evTopic) && gws[2].ProjectionReady(evTopic)
	}, "dynamic read-model projectors ready on all 3 gateways")

	// Retry all 9 prior observe-mode keys through DIFFERENT Gateway instances now in sync mode:
	// live warm cutover on br0/br1 must replay 201 without debiting B a second time!
	for i := range 9 {
		acct := fmt.Sprintf("acct-obs-%d", i)
		payload := []byte(fmt.Sprintf(`{"accountId":%q,"amountCents":500,"currency":"EUR"}`, acct))
		resp, body := call(t, gws[(i+1)%3], svcName, "POST", "/charges", "application/json", payload,
			"Idempotency-Key", fmt.Sprintf("idem-obs-%d", i))
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("post-cutover retry %d: %d %s", i, resp.StatusCode, body)
		}
		if resp.Header.Get("Idempotent-Replayed") != "true" {
			t.Fatalf("post-cutover retry %d missing Idempotent-Replayed=true", i)
		}
		if got := checkDebitCount(acct); got != 1 {
			t.Fatalf("DOUBLE DEBIT on %s after live hot-reload observe->sync cutover: debitCount=%d", acct, got)
		}
	}

	// Phase 3: Send 12 new sync charges across all 3 Gateways, killing br0 mid-flight so br1 takes over all partitions!
	syncChargeIDs := make([]string, 12)
	for i := range 12 {
		if i == 6 {
			br0.cancel()
			<-br0.done
		}
		acct := fmt.Sprintf("acct-sync-%d", i)
		payload := []byte(fmt.Sprintf(`{"accountId":%q,"amountCents":900,"currency":"USD"}`, acct))
		key := fmt.Sprintf("idem-sync-%d", i)

		var lastStatus int
		var lastBody []byte
		for range 8 {
			resp, body := call(t, gws[i%3], svcName, "POST", "/charges", "application/json", payload,
				"Idempotency-Key", key)
			lastStatus, lastBody = resp.StatusCode, body
			if resp.StatusCode == http.StatusCreated {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if lastStatus != http.StatusCreated {
			t.Fatalf("sync charge %d after bridge failover: %d %s", i, lastStatus, lastBody)
		}
		var ch struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(lastBody, &ch); err != nil || ch.ID == "" {
			t.Fatalf("decode sync charge %d: %v (%s)", i, err, lastBody)
		}
		syncChargeIDs[i] = ch.ID
		if got := checkDebitCount(acct); got != 1 {
			t.Fatalf("debitCount(%s) = %d, want 1", acct, got)
		}
	}

	// Verify all 21 charges (9 observed + 12 sync) are served directly from the materialized
	// read-model cache across ALL 3 Gateway instances with X-Projection-Status: hit!
	allIDs := slices.Concat(obsChargeIDs, syncChargeIDs)
	for idx, id := range allIDs {
		targetGW := gws[idx%3]
		kafkatest.Eventually(t, 10*time.Second, func() bool {
			resp, body := call(t, targetGW, svcName, "GET", "/charges/"+id, "", nil)
			return resp.StatusCode == http.StatusOK &&
				resp.Header.Get("X-Projection-Status") == "hit" &&
				bytes.Contains(body, []byte(id))
		}, "materialized GET /charges/%s", id)
	}
}
