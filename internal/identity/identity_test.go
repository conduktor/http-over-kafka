package identity_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func mustBridgePair(t *testing.T, kid string) (*identity.Signer, string) {
	t.Helper()
	signing, trusted, err := identity.Generate(kid)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(identity.SigningKeyEnv(identity.RoleBridge), signing)
	s, err := identity.SignerFromEnv(identity.RoleBridge)
	if err != nil {
		t.Fatal(err)
	}
	return s, trusted
}

func TestPerServiceScopedTrustedKeys(t *testing.T) {
	ordSigner, ordPub := mustBridgePair(t, "ord-bridge-1")
	paySigner, payPub := mustBridgePair(t, "pay-bridge-1")

	cfg := "orders@" + ordPub + ", payments@" + payPub
	trust, err := identity.ParseTrustedKeys(identity.RoleBridge, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if trust.IsZero() || trust.Role() != identity.RoleBridge {
		t.Fatalf("unexpected role/zero: role=%q zero=%v", trust.Role(), trust.IsZero())
	}

	const domain = "test/domain/v1"
	msg := []byte("payload")
	ordSig := ordSigner.Sign(domain, msg)
	paySig := paySigner.Sign(domain, msg)

	// Unscoped Verify trusts ONLY global unscoped keys — neither scoped key passes.
	if err := trust.Verify(ordSigner.KeyID(), domain, msg, ordSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("unscoped Verify accepted orders-scoped key: %v", err)
	}
	if err := trust.Verify(paySigner.KeyID(), domain, msg, paySig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("unscoped Verify accepted payments-scoped key: %v", err)
	}

	// ForService("orders") trusts ord-bridge-1 and rejects pay-bridge-1.
	ordTrust := trust.ForService("orders")
	if err := ordTrust.Verify(ordSigner.KeyID(), domain, msg, ordSig); err != nil {
		t.Fatalf("orders key rejected for orders: %v", err)
	}
	if err := ordTrust.Verify(paySigner.KeyID(), domain, msg, paySig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("payments key accepted for orders: %v", err)
	}

	// ForService("payments") trusts pay-bridge-1 and rejects ord-bridge-1.
	payTrust := trust.ForService("payments")
	if err := payTrust.Verify(paySigner.KeyID(), domain, msg, paySig); err != nil {
		t.Fatalf("payments key rejected for payments: %v", err)
	}
	if err := payTrust.Verify(ordSigner.KeyID(), domain, msg, ordSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("orders key accepted for payments: %v", err)
	}

	// Unknown service trusts neither scoped key.
	if err := trust.ForService("shipping").Verify(ordSigner.KeyID(), domain, msg, ordSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("orders key accepted for shipping: %v", err)
	}

	// Re-scoping an already narrowed TrustedKeys never widens trust to another service.
	if err := ordTrust.ForService("payments").Verify(ordSigner.KeyID(), domain, msg, ordSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("re-scoping orders trust to payments still trusted orders key: %v", err)
	}
	if err := ordTrust.ForService("payments").Verify(paySigner.KeyID(), domain, msg, paySig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("re-scoping orders trust to payments widened trust to payments key: %v", err)
	}

	// AnyService trusts both scoped keys (for records without a service field, e.g. Response).
	anyTrust := trust.AnyService()
	if err := anyTrust.Verify(ordSigner.KeyID(), domain, msg, ordSig); err != nil {
		t.Fatalf("AnyService rejected orders key: %v", err)
	}
	if err := anyTrust.Verify(paySigner.KeyID(), domain, msg, paySig); err != nil {
		t.Fatalf("AnyService rejected payments key: %v", err)
	}
}

func TestMixedGlobalAndScopedKeysAndMultiServiceSubset(t *testing.T) {
	globalSigner, globalPub := mustBridgePair(t, "global-1")
	ordSigner, ordPub := mustBridgePair(t, "ord-1")
	sharedSigner, sharedPub := mustBridgePair(t, "shared-1")

	// global-1 is trusted everywhere; ord-1 only for orders; shared-1 for orders & billing, not payments.
	cfg := strings.Join([]string{
		globalPub,
		"orders@" + ordPub,
		"orders@" + sharedPub,
		"billing@" + sharedPub,
	}, ",")
	trust, err := identity.ParseTrustedKeys(identity.RoleBridge, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const domain = "test/domain/v1"
	msg := []byte("hello")
	gSig := globalSigner.Sign(domain, msg)
	oSig := ordSigner.Sign(domain, msg)
	sSig := sharedSigner.Sign(domain, msg)

	// Unscoped Verify trusts global-1 only.
	if err := trust.Verify("global-1", domain, msg, gSig); err != nil {
		t.Fatalf("global key rejected by unscoped Verify: %v", err)
	}
	if err := trust.Verify("ord-1", domain, msg, oSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("scoped key accepted by unscoped Verify: %v", err)
	}

	for _, svc := range []string{"orders", "billing", "payments"} {
		if err := trust.ForService(svc).Verify("global-1", domain, msg, gSig); err != nil {
			t.Fatalf("global key rejected for %s: %v", svc, err)
		}
	}
	if err := trust.ForService("orders").Verify("shared-1", domain, msg, sSig); err != nil {
		t.Fatalf("shared-1 rejected for orders: %v", err)
	}
	if err := trust.ForService("billing").Verify("shared-1", domain, msg, sSig); err != nil {
		t.Fatalf("shared-1 rejected for billing: %v", err)
	}
	if err := trust.ForService("payments").Verify("shared-1", domain, msg, sSig); !errors.Is(err, identity.ErrBadSignature) {
		t.Fatalf("shared-1 accepted for payments: %v", err)
	}
}

func TestScopedTrustedKeysValidationErrors(t *testing.T) {
	_, pub1 := mustBridgePair(t, "k1")
	_, pub2 := mustBridgePair(t, "k2")
	// Same kid "k1" with pub2's key material: conflicting key material across services.
	_, b64Pub2, _ := strings.Cut(pub2, ":")
	conflictingK1 := "k1:" + b64Pub2

	if _, _, err := identity.Generate("orders@k1"); err == nil {
		t.Fatal("Generate must forbid '@' inside kid")
	}
	bad := map[string]string{
		"empty":                      "",
		"empty service":              "@" + pub1,
		"uppercase service":          "Orders@" + pub1,
		"double @":                   "orders@sub@" + pub1,
		"duplicate scoped in svc":    "orders@" + pub1 + ",orders@" + pub1,
		"duplicate global + scoped":  pub1 + ",orders@" + pub1,
		"duplicate scoped + global":  "orders@" + pub1 + "," + pub1,
		"conflicting kid across svc": "orders@" + pub1 + ",payments@" + conflictingK1,
	}
	for name, s := range bad {
		if _, err := identity.ParseTrustedKeys(identity.RoleBridge, s); err == nil {
			t.Errorf("%s (%q): accepted", name, s)
		}
	}

	// Zero TrustedKeys stays zero across ForService and AnyService.
	var zero identity.TrustedKeys
	if !zero.ForService("orders").IsZero() || !zero.AnyService().IsZero() {
		t.Fatal("zero TrustedKeys became non-zero")
	}
}

func TestWireDecodeResultAndResponseEnforcePerServiceBridgeIsolation(t *testing.T) {
	ordBridge, ordPub := mustBridgePair(t, "ord-bridge-1")
	payBridge, payPub := mustBridgePair(t, "pay-bridge-1")
	t.Setenv(identity.TrustedKeysEnv(identity.RoleBridge), "orders@"+ordPub+",payments@"+payPub)
	bridgeKeys, err := identity.TrustedKeysFromEnv(identity.RoleBridge)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	mkResult := func(service, opID, path string) wire.Result {
		h := http.Header{"Content-Type": {"application/json"}}
		cmd := wire.Command{
			V:            wire.Version,
			RequestID:    wire.NewRequestID(),
			Service:      service,
			OperationID:  opID,
			Method:       http.MethodPost,
			PathTemplate: path,
			Path:         path,
			Caller:       wire.Caller{Application: "checkout", Instance: "checkout-1"},
			Headers:      wire.RequestHeaders(h),
			Body:         wire.NewBody([]byte(`{"amount":100}`)),
			ReplyTo:      wire.ReplyTopic("gw-1"),
			IssuedAt:     now,
			Deadline:     now.Add(10 * time.Second),
			ExpiresAt:    now.Add(5 * time.Minute),
		}
		resp := wire.Response{V: wire.Version, RequestID: cmd.RequestID, Status: 201, Body: wire.NewBody([]byte(`{"ok":true}`))}
		res, err := wire.NewResult(cmd, resp, now)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	// Legitimate orders result signed by orders bridge -> accepted.
	ordRes := mkResult("orders", "createOrder", "/orders")
	ordRec, err := wire.EncodeResult(ordRes, ordBridge)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.DecodeResult(ordRec, bridgeKeys); err != nil {
		t.Fatalf("legitimate orders result rejected: %v", err)
	}

	// Legitimate payments result signed by payments bridge -> accepted.
	payRes := mkResult("payments", "capturePayment", "/payments")
	payRec, err := wire.EncodeResult(payRes, payBridge)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.DecodeResult(payRec, bridgeKeys); err != nil {
		t.Fatalf("legitimate payments result rejected: %v", err)
	}

	// Compromised orders bridge signs a forged payments Result on http.results.payments -> REJECTED!
	forgedPayRec, err := wire.EncodeResult(payRes, ordBridge)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.DecodeResult(forgedPayRec, bridgeKeys); !errors.Is(err, wire.ErrNotAuthentic) {
		t.Fatalf("compromised orders bridge forged a payments Result: got err=%v, want ErrNotAuthentic", err)
	}

	// Responses on reply topic: DecodeResponse (AnyService) accepts known scoped bridges,
	// while DecodeResponseForService enforces exact service isolation.
	resp := wire.Response{V: wire.Version, RequestID: wire.NewRequestID(), Status: 200, Body: wire.NewBody([]byte(`{"ok":true}`))}
	respRec, err := wire.EncodeResponse(resp, wire.ReplyTopic("gw-1"), ordBridge)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.DecodeResponse(respRec, bridgeKeys); err != nil {
		t.Fatalf("DecodeResponse rejected valid scoped bridge response: %v", err)
	}
	if _, err := wire.DecodeResponseForService(respRec, bridgeKeys, "orders"); err != nil {
		t.Fatalf("DecodeResponseForService(orders) rejected orders bridge response: %v", err)
	}
	if _, err := wire.DecodeResponseForService(respRec, bridgeKeys, "payments"); !errors.Is(err, wire.ErrNotAuthentic) {
		t.Fatalf("DecodeResponseForService(payments) accepted orders bridge response: %v", err)
	}
}
