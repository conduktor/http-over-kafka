package bridge_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/demo/payments"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReviewPinned(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()
	e := newEnv(t, "expiry", api.Payments, u.URL)
	cfg := e.config()
	var delta atomic.Int64
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(delta.Load())) }
	e.start(cfg)
	for i := range 4 {
		delta.Store(int64(i) * int64(25*time.Hour))
		cmd := e.charge("fixed", "same")
		cmd.IssuedAt = cfg.Now()
		cmd.Deadline = cmd.IssuedAt.Add(10 * time.Second)
		cmd.ExpiresAt = cmd.IssuedAt.Add(5 * time.Minute)
		e.send(cmd)
		r := e.await(cmd.RequestID, 15*time.Second)
		t.Logf("age=%dh status=%d replay=%v debits=%d", i*25, r.Status, r.ReplayOf != "", p.Account("fixed").DebitCount)
		if r.Status != 201 || r.ReplayOf != "" || p.Account("fixed").DebitCount != i+1 {
			t.Errorf("age=%dh: got status=%d replayOf=%q debits=%d, want fresh execution debits=%d",
				i*25, r.Status, r.ReplayOf, p.Account("fixed").DebitCount, i+1)
		}
	}
}
func TestReviewGenesisTxn(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()
	e := newEnv(t, "recover", api.Payments, u.URL)
	cmd := e.charge("before", "a")
	prod := kafkatest.Client(t, kgo.TransactionalID("review-"+e.service))
	rec, err := wire.EncodeCommand(cmd, e.signer)
	if err != nil {
		t.Fatal(err)
	}
	if err = prod.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err = prod.ProduceSync(t.Context(), rec).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err = prod.EndTransaction(t.Context(), kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	t.Logf("command offset=%d partition=%d plus commit marker", rec.Offset, rec.Partition)
	cfg := e.config()
	cfg.RestoreTimeout = 1600 * time.Millisecond
	br, err := bridge.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	q := make(chan error, 1)
	go func() { q <- br.Run(ctx) }()
	defer func() { cancel(); <-q }()
	e.awaitMemory()
	cmd2 := e.charge("after", "b")
	e.send(cmd2)
	select {
	case <-time.After(5 * time.Second):
	case <-t.Context().Done():
	}
	t.Logf("ready=%t before responses=%d after responses=%d after debits=%d", br.Ready(), len(e.responsesFor(cmd.RequestID)), len(e.responsesFor(cmd2.RequestID)), p.Account("after").DebitCount)
	if len(e.responsesFor(cmd2.RequestID)) != 1 {
		t.Error("genesis did not finish after three restore windows")
	}
}
func TestReviewCredentialModes(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()
	data := strings.Replace(string(api.Payments), "operationId: createCharge", "operationId: createCharge\n      x-conduktor-mode: observe\n      security: [{obs: []}]", 1)
	data = strings.Replace(data, "components:\n", "components:\n  securitySchemes:\n    obs: {type: apiKey, name: X-Provider, in: header}\n", 1)
	data = strings.Replace(data, "paths:\n", "paths:\n  /sync:\n    post: {operationId: other, responses: {'200': {description: ok}}}\n", 1)
	e := newEnv(t, "mixed", []byte(data), u.URL)
	_, err := bridge.New(e.config())
	if err != nil {
		t.Error("bridge has no calls requiring obs credential but startup failed:", err)
	}
}

func TestReviewObserveToSyncCutoverSeedsGenesis(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()
	e := newEnv(t, "cutover", api.Payments, u.URL)

	// Simulate an authentic ModeObserve execution prior to bridge deployment:
	// B debited once and gateway committed observed-result.v1 to http.results.<svc>.
	obsCmd := e.charge("switch", "fixed")
	obsBody := []byte(`{"id":"chg_obs_1","accountId":"switch","amountCents":100,"currency":"EUR","createdAt":"2026-12-29T00:00:00Z"}`)
	obsResp := wire.Response{
		V:         wire.Version,
		RequestID: obsCmd.RequestID,
		Status:    201,
		Headers:   wire.Headers{"content-type": {"application/json"}},
		Body:      wire.NewBody(obsBody),
	}
	res, err := wire.NewResult(obsCmd, obsResp, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	obsRec, err := wire.EncodeObservedResult(res, e.signer)
	if err != nil {
		t.Fatal(err)
	}
	kafkatest.CreateTopics(t, kafkaenv.ResultTopic(e.service, partitions))
	if err := kafkatest.Client(t).ProduceSync(context.Background(), obsRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Now roll out sync mode: bridge starts for the first time and seeds genesis from observed-result.v1.
	e.start(e.config())

	// 1. Exact retry with the same Idempotency-Key replays the observed 201 without calling B!
	retryCmd := e.charge("switch", "fixed")
	e.send(retryCmd)
	r := e.await(retryCmd.RequestID, 10*time.Second)
	if r.Status != 201 || r.ReplayOf != obsCmd.RequestID || string(r.Body.Bytes()) != string(obsBody) {
		t.Fatalf("cutover exact retry: status=%d replayOf=%q body=%s", r.Status, r.ReplayOf, r.Body.Bytes())
	}
	if debits := p.Account("switch").DebitCount; debits != 0 {
		t.Fatalf("B executed %d extra time(s) after observe->sync cutover, want 0", debits)
	}

	// 2. Conflicting payload with the same Idempotency-Key returns 422 idempotency_key_reused without calling B!
	conflictCmd := e.charge("switch-different", "fixed")
	e.send(conflictCmd)
	cr := e.await(conflictCmd.RequestID, 10*time.Second)
	if cr.Status != 422 || cr.Fault != wire.FaultIdempotencyKeyReused {
		t.Fatalf("cutover conflict retry: status=%d fault=%q, want 422 idempotency_key_reused", cr.Status, cr.Fault)
	}
	if debits := p.Account("switch-different").DebitCount; debits != 0 {
		t.Fatalf("B executed on conflicting cutover retry: debits=%d", debits)
	}
}

func TestReviewWarmObserveToSyncCutoverWithDiskStore(t *testing.T) {
	p := payments.New()
	u := httptest.NewServer(p.Handler())
	defer u.Close()

	// Phase 1: service already has one sync route (/sync) AND an observe route (/charges).
	mixedSpec := strings.Replace(string(api.Payments), "operationId: createCharge", "operationId: createCharge\n      x-conduktor-mode: observe", 1)
	mixedSpec = strings.Replace(mixedSpec, "paths:\n", "paths:\n  /sync:\n    post: {operationId: warmSync, responses: {'200': {description: ok}}}\n", 1)

	e := newEnv(t, "warm-cutover", []byte(mixedSpec), u.URL)
	e.stateDir = t.TempDir()
	kafkatest.CreateTopics(t, kafkaenv.ResultTopic(e.service, partitions))

	cfg1 := e.config()
	cfg1.StateDir = e.stateDir
	br1, err := bridge.New(cfg1)
	if err != nil {
		t.Fatal(err)
	}
	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- br1.Run(ctx1) }()
	kafkatest.Eventually(t, 15*time.Second, br1.Ready, "warm bridge 1 ready")

	// While bridge 1 is warm (genesis already written!), gateway observes a createCharge mutation.
	obsCmd := e.charge("warm-acct", "warm-key")
	obsBody := []byte(`{"id":"chg_warm_1","accountId":"warm-acct","amountCents":100,"currency":"EUR","createdAt":"2026-12-29T00:00:00Z"}`)
	obsResp := wire.Response{
		V:         wire.Version,
		RequestID: obsCmd.RequestID,
		Status:    201,
		Headers:   wire.Headers{"content-type": {"application/json"}},
		Body:      wire.NewBody(obsBody),
	}
	res, err := wire.NewResult(obsCmd, obsResp, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	obsRec, err := wire.EncodeObservedResult(res, e.signer)
	if err != nil {
		t.Fatal(err)
	}
	if err := kafkatest.Client(t).ProduceSync(context.Background(), obsRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Stop bridge 1 cleanly (persisting disk checkpoint with transportedOps=["warmSync"]).
	cancel1()
	if err := <-done1; err != nil {
		t.Fatal(err)
	}

	// Phase 2: switch createCharge from observe -> sync and restart bridge with SAME StateDir!
	syncSpec := strings.Replace(mixedSpec, "      x-conduktor-mode: observe\n", "", 1)
	e.specData = []byte(syncSpec)
	cfg2 := e.config()
	cfg2.StateDir = e.stateDir
	e.start(cfg2)

	// Retry identical createCharge with same Idempotency-Key -> MUST replay without debiting B!
	retryCmd := e.charge("warm-acct", "warm-key")
	e.send(retryCmd)
	r := e.await(retryCmd.RequestID, 10*time.Second)
	if r.Status != 201 || r.ReplayOf != obsCmd.RequestID || string(r.Body.Bytes()) != string(obsBody) {
		t.Fatalf("warm cutover retry: status=%d replayOf=%q body=%s", r.Status, r.ReplayOf, r.Body.Bytes())
	}
	if debits := p.Account("warm-acct").DebitCount; debits != 0 {
		t.Fatalf("warm cutover called B %d extra time(s), want 0", debits)
	}
}
