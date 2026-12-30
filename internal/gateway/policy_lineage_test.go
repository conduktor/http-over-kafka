package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/golang-jwt/jwt/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

func signActJWT(t *testing.T, app, instance, actorSub string) string {
	t.Helper()
	k := keys()
	now := time.Now().UTC()
	claims := jwt.MapClaims{
		"iss":      testIssuer,
		"aud":      testAudience,
		"sub":      app,
		"instance": instance,
		"iat":      now.Unix(),
		"exp":      now.Add(time.Hour).Unix(),
		"act": map[string]any{
			"sub": actorSub,
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	tok.Header["kid"] = k.idpKID
	s, err := tok.SignedString(k.idpKey)
	if err != nil {
		t.Fatalf("SignedString: %v", err)
	}
	return s
}

func TestGovernancePolicyGuardrailsAndAIAgentOnBehalfOfLineage(t *testing.T) {
	svcName := kafkatest.Service(t, "ai-orders")
	bSrv, rec := echoB(t)
	upURL, err := url.Parse(bSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	rawSpec := []byte(`openapi: 3.0.3
info:
  title: AI Governed Orders
  version: "1.0"
x-conduktor-policy:
  requireIdempotencyKey: true
  allowedCallers: ["agent-*", "checkout"]
  callerRateLimitRPS: 2
  callerBurst: 2
paths:
  /orders/{id}:
    parameters:
      - name: id
        in: path
        required: true
        schema: {type: string}
    get:
      operationId: getOrder
      responses:
        "200": {description: ok}
    post:
      operationId: createOrder
      x-conduktor-mode: observe
      responses:
        "200": {description: ok}
`)

	spec, err := apispec.LoadWithOptions(svcName, rawSpec, apispec.LoadOptions{
		DefaultPolicy: apispec.Policy{
			// Overridden at document root to RPS=2, Burst=2
			CallerRateLimitRPS: 100,
		},
	})
	if err != nil {
		t.Fatalf("LoadWithOptions: %v", err)
	}

	g := startGateway(t, gwOpts{}, gateway.Service{Spec: spec, Upstream: upURL})
	g.waitReady(t)

	doReq := func(method, path, bearer, idemKey, agentSession, spoofDelegator string) (*http.Response, []byte) {
		req, rerr := http.NewRequest(method, g.srv.URL+path, strings.NewReader(`{"sku":"widget"}`))
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Host = svcName
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("Content-Type", "application/json")
		if idemKey != "" {
			req.Header.Set(wire.IdempotencyKeyHeader, idemKey)
		}
		if agentSession != "" {
			req.Header.Set(wire.CallerAgentSessionHeader, agentSession)
		}
		if spoofDelegator != "" {
			req.Header.Set(wire.CallerDelegatedByHeader, spoofDelegator)
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp, body
	}

	// 1. Forbidden caller ("rogue-bot" not matching ["agent-*", "checkout"]) -> 403 Forbidden
	rogueJWT := signActJWT(t, "rogue-bot", "pod-1", "mallory@corp.com")
	resp, body := doReq(http.MethodPost, "/orders/o-1", rogueJWT, "idem-1", "sess-1", "")
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(body), gateway.ProblemPolicyDenied) {
		t.Fatalf("expected 403 policy_denied for unauthorized caller, got %d: %s", resp.StatusCode, body)
	}

	// 2. Permitted AI agent ("agent-billing") missing Idempotency-Key on mutation -> 400 Bad Request
	agentJWT := signActJWT(t, "agent-billing", "agent-pod-7", "alice@acme.com")
	resp, body = doReq(http.MethodPost, "/orders/o-1", agentJWT, "", "sess-abc-123", "")
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "Idempotency-Key") {
		t.Fatalf("expected 400 missing Idempotency-Key, got %d: %s", resp.StatusCode, body)
	}

	// 3. Valid AI agent request #1 & #2 succeed (burst=2), propagating X-Caller-Delegated-By & X-Agent-Session-Id
	// while stripping any spoofed X-Caller-Delegated-By header sent on the wire!
	resp1, _ := doReq(http.MethodPost, "/orders/o-1", agentJWT, "idem-agent-1", "sess-abc-123", "spoofed@evil.com")
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on valid AI agent call #1, got %d", resp1.StatusCode)
	}
	resp2, _ := doReq(http.MethodPost, "/orders/o-2", agentJWT, "idem-agent-2", "sess-abc-123", "")
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on valid AI agent call #2, got %d", resp2.StatusCode)
	}

	// 4. Runaway AI agent loop call #3 immediately hits 429 Too Many Requests + Retry-After!
	resp3, body3 := doReq(http.MethodPost, "/orders/o-3", agentJWT, "idem-agent-3", "sess-abc-123", "")
	if resp3.StatusCode != http.StatusTooManyRequests || resp3.Header.Get("Retry-After") == "" || !strings.Contains(string(body3), gateway.ProblemRateLimited) {
		t.Fatalf("expected 429 rate_limited + Retry-After, got status=%d retry-after=%q body=%s",
			resp3.StatusCode, resp3.Header.Get("Retry-After"), body3)
	}

	// Verify Service B received authentic X-Caller-Application, X-Caller-Delegated-By="alice@acme.com" (not spoofed!), and X-Agent-Session-Id
	rec.mu.Lock()
	if len(rec.reqs) != 2 {
		rec.mu.Unlock()
		t.Fatalf("expected 2 upstream calls to Service B, got %d", len(rec.reqs))
	}
	upHdr := rec.reqs[0].Header
	rec.mu.Unlock()
	if upHdr.Get(wire.CallerApplicationHeader) != "agent-billing" ||
		upHdr.Get(wire.CallerDelegatedByHeader) != "alice@acme.com" ||
		upHdr.Get(wire.CallerAgentSessionHeader) != "sess-abc-123" {
		t.Fatalf("unexpected upstream lineage headers: app=%q delegatedBy=%q session=%q",
			upHdr.Get(wire.CallerApplicationHeader),
			upHdr.Get(wire.CallerDelegatedByHeader),
			upHdr.Get(wire.CallerAgentSessionHeader))
	}

	// 5. Verify cryptographic Ed25519 lineage in hok-audit on http.results.<svc>:
	// consume the signed ObservedResult, confirm Auditor marks it "authentic" with
	// DelegatedBy="alice@acme.com" & AgentSession="sess-abc-123", and verify tampering
	// with DelegatedBy immediately flips Authenticity to "not-authentic"!
	cl := kafkatest.Client(t,
		kgo.ConsumeTopics(wire.ResultTopic(svcName)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	var obsRec *kgo.Record
	kafkatest.Eventually(t, 10*time.Second, func() bool {
		pctx, pcancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer pcancel()
		fs := cl.PollFetches(pctx)
		fs.EachRecord(func(r *kgo.Record) {
			if !r.Attrs.IsControl() && obsRec == nil {
				obsRec = r
			}
		})
		return obsRec != nil
	}, "observed result published to Kafka")

	k := keys()
	aud := audit.Auditor{GatewayKeys: k.gatewayTrust, BridgeKeys: k.bridgeTrust}
	entry := aud.Entry(obsRec)
	if entry.Authenticity != audit.Authentic || entry.Caller == nil ||
		entry.Caller.Application != "agent-billing" ||
		entry.Caller.DelegatedBy != "alice@acme.com" ||
		entry.Caller.AgentSession != "sess-abc-123" {
		rawEntry, _ := json.Marshal(entry)
		t.Fatalf("unexpected audit lineage entry: %s", rawEntry)
	}

	tampered := *obsRec
	tampered.Value = bytes.Replace(bytes.Clone(obsRec.Value), []byte(`"alice@acme.com"`), []byte(`"cfo@acme.com"`), 1)
	tamperedEntry := aud.Entry(&tampered)
	if tamperedEntry.Authenticity != audit.NotAuthentic {
		t.Fatalf("expected tampered On-Behalf-Of lineage to fail Ed25519 verification, got %q", tamperedEntry.Authenticity)
	}
}
