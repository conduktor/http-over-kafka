package dlq_test

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/dlq"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { kafkatest.Main(m) }

func makeSigner(t *testing.T, role identity.Role) *identity.Signer {
	t.Helper()
	signing, _, err := identity.Generate("dlq-test-" + string(role))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(identity.SigningKeyEnv(role), signing)
	s, err := identity.SignerFromEnv(role)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDLQListInspectAndIdempotentReplayEventFailuresAndAsyncDLQ(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	svcName := kafkatest.Service(t, "orders-dlq")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	gwSigner := makeSigner(t, identity.RoleGateway)
	brSigner := makeSigner(t, identity.RoleBridge)

	// Broken spec initially references $.response.body.nonexistentField -> deriver emits evaluation_failed!
	brokenYAML := []byte(`openapi: 3.0.3
info: {title: Orders, version: "1.0"}
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-event:
        on: 201
        topic: orders.repaired.v1
        type: OrderCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          total: $.response.body.typoTotalField
      responses:
        "201": {description: created}
`)
	fixedYAML := bytes.ReplaceAll(brokenYAML, []byte("typoTotalField"), []byte("total"))

	brokenSpec, err := apispec.Load(svcName, brokenYAML)
	if err != nil {
		t.Fatalf("Load broken spec: %v", err)
	}
	fixedSpec, err := apispec.Load(svcName, fixedYAML)
	if err != nil {
		t.Fatalf("Load fixed spec: %v", err)
	}

	topics := append(
		[]kafkaenv.Topic{
			kafkaenv.CommandTopic(svcName, 1),
			kafkaenv.ResultTopic(svcName, 1),
			kafkaenv.DLQTopic(svcName, 1),
		},
		events.Topics(brokenSpec, 1, events.DefaultDedupWindow)...,
	)
	kafkatest.CreateTopics(t, topics...)

	// Start real deriver with brokenSpec so it produces a genuine Failure record to http.event-failures.<svc>.
	der, err := events.New(events.Config{
		Brokers:    brokers,
		Service:    brokenSpec,
		Instance:   "d-dlq-1",
		BridgeKeys: brSigner.Self(),
	})
	if err != nil {
		t.Fatalf("events.New: %v", err)
	}
	dCtx, stopDeriver := context.WithCancel(ctx)
	dDone := make(chan error, 1)
	go func() {
		dDone <- der.Run(dCtx)
		close(dDone)
	}()
	defer func() {
		stopDeriver()
		<-dDone
	}()
	kafkatest.Eventually(t, 10*time.Second, der.Ready, "deriver ready")

	now := time.Now().UTC()
	cmd1 := wire.Command{
		V:            wire.Version,
		RequestID:    wire.NewRequestID(),
		Service:      svcName,
		OperationID:  "createOrder",
		Method:       http.MethodPost,
		PathTemplate: "/orders",
		Path:         "/orders",
		Caller:       wire.Caller{Application: "checkout", Instance: "c-1", DelegatedBy: "bob@acme.com"},
		Body:         wire.NewBody([]byte(`{"total":99}`)),
		ReplyTo:      wire.ReplyTopic("gw-1"),
		Deadline:     now.Add(5 * time.Second),
		IssuedAt:     now,
		ExpiresAt:    now.Add(time.Minute),
	}
	res1, err := wire.NewResult(cmd1, wire.Response{
		V:         wire.Version,
		RequestID: cmd1.RequestID,
		Status:    http.StatusCreated,
		Body:      wire.NewBody([]byte(`{"id":"ord-77","total":99}`)),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	resRec1, err := wire.EncodeResult(res1, brSigner)
	if err != nil {
		t.Fatal(err)
	}

	// Also produce a bridge-signed async DLQ entry to http.dlq.<svc>.
	asyncCmd := cmd1
	asyncCmd.RequestID = wire.NewRequestID()
	asyncCmd.IdempotencyKey = "idem-async-99"
	dlqEntry := wire.DLQEntry{
		V:        wire.Version,
		Service:  svcName,
		Reason:   "upstream_http_503",
		Attempts: 4,
		FailedAt: now,
		Command:  asyncCmd,
		LastResponse: wire.Response{
			V:         wire.Version,
			RequestID: asyncCmd.RequestID,
			Status:    http.StatusServiceUnavailable,
			Body:      wire.NewBody([]byte(`{"error":"down"}`)),
		},
	}
	dlqRec, err := wire.EncodeDLQ(dlqEntry, brSigner)
	if err != nil {
		t.Fatal(err)
	}

	prod := kafkatest.Client(t)
	if err := prod.ProduceSync(ctx, resRec1, dlqRec).FirstErr(); err != nil {
		t.Fatalf("ProduceSync: %v", err)
	}

	// Wait for deriver to commit the evaluation_failed record to http.event-failures.<svc>.
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		items, lerr := dlq.List(ctx, dlq.ListOptions{Brokers: brokers, Service: svcName, Kind: dlq.KindAll})
		return lerr == nil && len(items) == 2
	}, "both event-failure and async-dlq visible in dlq.List")

	stopDeriver()
	<-dDone

	// 1. Inspect the event-failure record -> verifies authentic bridge signature + dereferenced Caller lineage!
	inspEv, err := dlq.Inspect(ctx, dlq.InspectOptions{
		Brokers:       brokers,
		Service:       svcName,
		Kind:          dlq.KindEventFailures,
		RequestID:     cmd1.RequestID,
		BridgeKeys:    brSigner.Self(),
		IncludeBodies: true,
	})
	if err != nil {
		t.Fatalf("Inspect event-failure: %v", err)
	}
	if inspEv.Authenticity != audit.Authentic || inspEv.Reason != events.ReasonEvaluationFailed ||
		inspEv.Caller == nil || inspEv.Caller.DelegatedBy != "bob@acme.com" ||
		!strings.Contains(inspEv.ResponseBody, `"ord-77"`) {
		t.Fatalf("unexpected inspected event-failure: %+v", inspEv)
	}

	// 2. Dry-run replay against fixedSpec -> previews 1 emission without writing to Kafka.
	dryRep, err := dlq.ReplayEventFailures(ctx, dlq.ReplayEventOptions{
		Brokers:    brokers,
		Service:    svcName,
		Spec:       fixedSpec,
		BridgeKeys: brSigner.Self(),
		DryRun:     true,
	})
	if err != nil {
		t.Fatalf("ReplayEventFailures(dry-run): %v", err)
	}
	if dryRep.Replayed != 1 || dryRep.Items[0].Status != "would_emit" {
		t.Fatalf("unexpected dry-run report: %+v", dryRep)
	}

	// 3. Live replay against fixedSpec -> transactionally commits repaired event + dedup record!
	liveRep1, err := dlq.ReplayEventFailures(ctx, dlq.ReplayEventOptions{
		Brokers:    brokers,
		Service:    svcName,
		Spec:       fixedSpec,
		BridgeKeys: brSigner.Self(),
		DryRun:     false,
	})
	if err != nil {
		t.Fatalf("ReplayEventFailures(live #1): %v", err)
	}
	if liveRep1.Replayed != 1 || liveRep1.Items[0].Status != "emitted" {
		t.Fatalf("unexpected live replay #1 report: %+v", liveRep1)
	}

	// 4. Second live replay MUST skip the already-derived requestId via http.event-dedup.<svc> (0 duplicates!).
	liveRep2, err := dlq.ReplayEventFailures(ctx, dlq.ReplayEventOptions{
		Brokers:    brokers,
		Service:    svcName,
		Spec:       fixedSpec,
		BridgeKeys: brSigner.Self(),
		DryRun:     false,
	})
	if err != nil {
		t.Fatalf("ReplayEventFailures(live #2): %v", err)
	}
	if liveRep2.Replayed != 0 || liveRep2.SkippedAlreadyDerived != 1 {
		t.Fatalf("expected idempotent skip on second replay, got: %+v", liveRep2)
	}

	// Verify exactly 1 repaired event exists on orders.repaired.v1!
	evCons := kafkatest.Client(t,
		kgo.ConsumeTopics("orders.repaired.v1"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	var repaired []*kgo.Record
	pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
	evCons.PollFetches(pctx).EachRecord(func(r *kgo.Record) {
		if !r.Attrs.IsControl() {
			repaired = append(repaired, r)
		}
	})
	pcancel()
	if len(repaired) != 1 || !strings.Contains(string(repaired[0].Value), `"total":99`) {
		t.Fatalf("expected 1 repaired event on orders.repaired.v1, got %d", len(repaired))
	}

	// 5. Replay async-dlq -> verifies bridge signature and requeues gateway-signed command onto http.requests.<svc>!
	asyncRep, err := dlq.ReplayAsyncDLQ(ctx, dlq.ReplayAsyncOptions{
		Brokers:       brokers,
		Service:       svcName,
		BridgeKeys:    brSigner.Self(),
		GatewaySigner: gwSigner,
		ReplayTag:     "incident-42",
	})
	if err != nil {
		t.Fatalf("ReplayAsyncDLQ: %v", err)
	}
	if asyncRep.Replayed != 1 || asyncRep.Items[0].Status != "requeued" {
		t.Fatalf("unexpected async DLQ replay report: %+v", asyncRep)
	}

	cmdCons := kafkatest.Client(t,
		kgo.ConsumeTopics(wire.CommandTopic(svcName)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	var requeuedRec *kgo.Record
	pctx2, pcancel2 := context.WithTimeout(ctx, 2*time.Second)
	cmdCons.PollFetches(pctx2).EachRecord(func(r *kgo.Record) {
		if !r.Attrs.IsControl() {
			requeuedRec = r
		}
	})
	pcancel2()
	if requeuedRec == nil {
		t.Fatal("expected requeued command on http.requests.<svc>")
	}
	verifiedCmd, err := (wire.CommandVerifier{Keys: gwSigner.Self(), Service: svcName}).Verify(requeuedRec)
	if err != nil {
		t.Fatalf("CommandVerifier.Verify requeued command: %v", err)
	}
	if verifiedCmd.IdempotencyKey != "idem-async-99:incident-42" || verifiedCmd.Caller.DelegatedBy != "bob@acme.com" {
		t.Fatalf("unexpected requeued command: %+v", verifiedCmd)
	}
}
