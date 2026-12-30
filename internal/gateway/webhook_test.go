package gateway_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
)

func hmacHex(secret string, payload []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	_, _ = m.Write(payload)
	return hex.EncodeToString(m.Sum(nil))
}

func hmacB64(secret string, payload []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	_, _ = m.Write(payload)
	return base64.StdEncoding.EncodeToString(m.Sum(nil))
}

func TestInboundHMACWebhooksStripeGitHubSlackShopifyAndAsyncCompletionCallbacks(t *testing.T) {
	svcName := kafkatest.Service(t, "webhooks")
	var upstreamHits atomic.Int32
	bSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ensure webhook signature headers were stripped before hitting Service B!
		for _, hdr := range []string{"Stripe-Signature", "X-Hub-Signature-256", "X-Slack-Signature", "X-Shopify-Hmac-Sha256", "X-Callback-Url"} {
			if r.Header.Get(hdr) != "" {
				t.Errorf("expected %s to be stripped before Service B, got %q", hdr, r.Header.Get(hdr))
			}
		}
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	t.Cleanup(bSrv.Close)
	upURL, err := url.Parse(bSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	// Callback receiver server
	var (
		cbMu      sync.Mutex
		callbacks []struct {
			Payload gateway.AsyncCallbackPayload
			EdSig   string
			HMACSig string
			KeyID   string
		}
	)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var p gateway.AsyncCallbackPayload
		_ = json.Unmarshal(raw, &p)

		// Verify Ed25519 signature using gateway's TrustedKeys!
		edSig := strings.TrimPrefix(r.Header.Get("X-Hok-Signature"), "ed25519=")
		sigBytes, _ := base64.StdEncoding.DecodeString(edSig)
		k := keys()
		if verr := k.gatewayTrust.Verify(r.Header.Get("X-Hok-Key-Id"), "http-over-kafka/callback/v1", raw, sigBytes); verr != nil {
			t.Errorf("callback Ed25519 verification failed: %v", verr)
		}

		// Verify HMAC-SHA256 signature too!
		wantHMAC := "sha256=" + hmacHex("cb_secret_1", raw)
		if r.Header.Get("X-Hok-Signature-256") != wantHMAC {
			t.Errorf("callback HMAC mismatch: got %q, want %q", r.Header.Get("X-Hok-Signature-256"), wantHMAC)
		}

		cbMu.Lock()
		callbacks = append(callbacks, struct {
			Payload gateway.AsyncCallbackPayload
			EdSig   string
			HMACSig string
			KeyID   string
		}{
			Payload: p,
			EdSig:   edSig,
			HMACSig: r.Header.Get("X-Hok-Signature-256"),
			KeyID:   r.Header.Get("X-Hok-Key-Id"),
		})
		cbMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(cbSrv.Close)
	cbURLParsed, _ := url.Parse(cbSrv.URL)

	rawSpec := []byte(`openapi: 3.0.3
info:
  title: Webhooks
  version: "1.0"
paths:
  /webhooks/stripe:
    post:
      operationId: stripeHook
      x-conduktor-webhook:
        provider: stripe
        secretRef: stripe-ref
        maxSkew: 5m
      responses:
        "201": {description: created}
  /webhooks/github:
    post:
      operationId: githubHook
      x-conduktor-webhook:
        provider: github
        secretRef: github-ref
      responses:
        "201": {description: created}
  /webhooks/slack:
    post:
      operationId: slackHook
      x-conduktor-webhook:
        provider: slack
        secretRef: slack-ref
      responses:
        "201": {description: created}
  /webhooks/shopify:
    post:
      operationId: shopifyHook
      x-conduktor-mode: async
      x-conduktor-webhook:
        provider: shopify
        secretRef: shopify-ref
      x-conduktor-callback:
        secretRef: cb-ref
      responses:
        "201": {description: created}
`)

	spec, err := apispec.Load(svcName, rawSpec)
	if err != nil {
		t.Fatalf("Load spec: %v", err)
	}

	k := keys()
	brokers := kafkatest.Brokers(t)
	gwCfg := gateway.Config{
		Instance:   "gw-wh-1",
		Services:   []gateway.Service{{Spec: spec, Upstream: upURL}},
		Auth:       &gateway.Authenticator{Keys: k.idpRing, Issuer: testIssuer, Audience: testAudience, Leeway: 30 * time.Second},
		Signer:     k.gateway,
		BridgeKeys: k.bridgeTrust,
		Brokers:    brokers,
		Timeout:    10 * time.Second,
		CommandTTL: 5 * time.Minute,
		Partitions: 1,
		WebhookSecrets: map[string][]string{
			"stripe-ref":  {"whsec_stripe_new", "whsec_stripe_rotated_old"},
			"github-ref":  {"gh_secret_123"},
			"slack-ref":   {"slack_secret_456"},
			"shopify-ref": {"shop_secret_789"},
			"cb-ref":      {"cb_secret_1"},
		},
		CallbackAllowlist: []string{cbURLParsed.Host},
	}
	gwInst, err := gateway.New(gwCfg)
	if err != nil {
		t.Fatalf("gateway.New: %v", err)
	}
	t.Cleanup(func() { _ = gwInst.Close() })

	gwCtx := t.Context()
	gwDone := make(chan error, 1)
	go func() { gwDone <- gwInst.Run(gwCtx) }()
	gwSrv := httptest.NewServer(gwInst)
	t.Cleanup(gwSrv.Close)

	kafkatest.Eventually(t, 15*time.Second, func() bool {
		return gwInst.Ready() && gwInst.KafkaConnected()
	}, "gateway ready")

	br, err := bridge.New(bridge.Config{
		Service:  svcName,
		Brokers:  brokers,
		Spec:     spec,
		Keys:     k.gatewayTrust,
		Signer:   k.bridge,
		Upstream: bSrv.URL,
		Instance: "br-wh-1",
	})
	if err != nil {
		t.Fatalf("bridge.New: %v", err)
	}
	brDone := make(chan error, 1)
	go func() { brDone <- br.Run(gwCtx) }()
	kafkatest.Eventually(t, 15*time.Second, br.Ready, "bridge ready")

	sendHook := func(path string, body string, hdrs map[string]string) (*http.Response, []byte) {
		req, rerr := http.NewRequest(http.MethodPost, gwSrv.URL+path, strings.NewReader(body))
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Host = svcName
		req.Header.Set("Content-Type", "application/json")
		for hk, hv := range hdrs {
			req.Header.Set(hk, hv)
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp, out
	}

	// 1. Stripe webhook: bad signature -> 401; expired timestamp -> 401; rotated secret + auto $.id dedup -> 201 + Idempotent-Replayed!
	stripeBody := `{"id":"evt_stripe_001","type":"invoice.paid"}`
	respBad, _ := sendHook("/webhooks/stripe", stripeBody, map[string]string{
		"Stripe-Signature": fmt.Sprintf("t=%d,v1=%s", time.Now().Unix(), strings.Repeat("a", 64)),
	})
	if respBad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on bad Stripe signature, got %d", respBad.StatusCode)
	}

	oldTS := strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10)
	respReplayAttack, _ := sendHook("/webhooks/stripe", stripeBody, map[string]string{
		"Stripe-Signature": "t=" + oldTS + ",v1=" + hmacHex("whsec_stripe_new", []byte(oldTS+"."+stripeBody)),
	})
	if respReplayAttack.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on expired Stripe replay-window timestamp, got %d", respReplayAttack.StatusCode)
	}

	// Valid Stripe webhook signed with ROTATED old secret! (No Authorization Bearer token needed!)
	nowTS := strconv.FormatInt(time.Now().Unix(), 10)
	validStripeSig := "t=" + nowTS + ",v1=" + hmacHex("whsec_stripe_rotated_old", []byte(nowTS+"."+stripeBody))
	respS1, _ := sendHook("/webhooks/stripe", stripeBody, map[string]string{"Stripe-Signature": validStripeSig})
	if respS1.StatusCode != http.StatusCreated || upstreamHits.Load() != 1 {
		t.Fatalf("expected 201 on valid Stripe webhook, got status=%d hits=%d", respS1.StatusCode, upstreamHits.Load())
	}

	// Duplicate Stripe webhook delivery (same $.id="evt_stripe_001") -> deduplicated without hitting Service B again!
	respS2, _ := sendHook("/webhooks/stripe", stripeBody, map[string]string{"Stripe-Signature": validStripeSig})
	if respS2.StatusCode != http.StatusCreated || respS2.Header.Get("Idempotent-Replayed") != "true" || upstreamHits.Load() != 1 {
		t.Fatalf("expected Stripe auto-extracted $.id dedup replay, got status=%d replayed=%q hits=%d",
			respS2.StatusCode, respS2.Header.Get("Idempotent-Replayed"), upstreamHits.Load())
	}

	// 2. GitHub HMAC-SHA256 + X-GitHub-Delivery dedup
	ghBody := `{"action":"opened","number":42}`
	ghSig := "sha256=" + hmacHex("gh_secret_123", []byte(ghBody))
	respGH, _ := sendHook("/webhooks/github", ghBody, map[string]string{
		"X-Hub-Signature-256": ghSig,
		"X-GitHub-Delivery":   "gh-deliv-42",
	})
	if respGH.StatusCode != http.StatusCreated || upstreamHits.Load() != 2 {
		t.Fatalf("expected 201 on GitHub webhook, got %d", respGH.StatusCode)
	}

	// 3. Slack v0:<ts>:<body> HMAC-SHA256
	slackBody := `{"event_id":"Ev01SLACK","type":"event_callback"}`
	slackTS := strconv.FormatInt(time.Now().Unix(), 10)
	slackSig := "v0=" + hmacHex("slack_secret_456", []byte("v0:"+slackTS+":"+slackBody))
	respSlack, _ := sendHook("/webhooks/slack", slackBody, map[string]string{
		"X-Slack-Request-Timestamp": slackTS,
		"X-Slack-Signature":         slackSig,
	})
	if respSlack.StatusCode != http.StatusCreated || upstreamHits.Load() != 3 {
		t.Fatalf("expected 201 on Slack webhook, got %d", respSlack.StatusCode)
	}

	// 4. Shopify Base64 HMAC + ModeAsync + SSRF allowlist check + Ed25519/HMAC completion callback!
	shopBody := `{"order_id":9001}`
	shopSig := hmacB64("shop_secret_789", []byte(shopBody))

	// Disallowed SSRF callback URL -> 403 Forbidden!
	respSSRF, _ := sendHook("/webhooks/shopify", shopBody, map[string]string{
		"X-Shopify-Hmac-Sha256": shopSig,
		"X-Shopify-Webhook-Id":  "shop-1",
		"X-Callback-Url":        "http://169.254.169.254/latest/meta-data",
	})
	if respSSRF.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 SSRF callback block, got %d", respSSRF.StatusCode)
	}

	// Allowed X-Callback-Url -> 202 Accepted + async signed completion callback delivered!
	respShop, asyncBody := sendHook("/webhooks/shopify", shopBody, map[string]string{
		"X-Shopify-Hmac-Sha256": shopSig,
		"X-Shopify-Webhook-Id":  "shop-2",
		"X-Callback-Url":        cbSrv.URL + "/done",
	})
	if respShop.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted on Shopify async webhook, got %d: %s", respShop.StatusCode, asyncBody)
	}
	var accepted gateway.AsyncStatus
	_ = json.Unmarshal(asyncBody, &accepted)

	kafkatest.Eventually(t, 15*time.Second, func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return len(callbacks) == 1
	}, "signed async completion callback delivered")

	cbMu.Lock()
	gotCB := callbacks[0]
	cbMu.Unlock()
	if gotCB.Payload.RequestID != accepted.RequestID || gotCB.Payload.HTTPStatus != http.StatusCreated || gotCB.Payload.Status != "completed" {
		t.Fatalf("unexpected async callback payload: %+v", gotCB.Payload)
	}
}
