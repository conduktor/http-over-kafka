package gateway_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/gateway"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/golang-jwt/jwt/v5"
)

var fixedNow = time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

func signJWT(t *testing.T, method jwt.SigningMethod, kid string, priv any, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	if kid != "" {
		tok.Header["kid"] = kid
	}
	s, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func baseClaims(now time.Time) jwt.MapClaims {
	return jwt.MapClaims{
		"iss":      testIssuer,
		"aud":      testAudience,
		"sub":      "checkout",
		"instance": "checkout-42",
		"iat":      now.Unix(),
		"exp":      now.Add(time.Hour).Unix(),
	}
}

func bearerReq(token string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "http://orders/orders", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestAuthenticatorMultiAlgorithmAndParsePublicKeyring(t *testing.T) {
	dir := t.TempDir()

	// 1. Ed25519 key whose first byte >= 0xfc so base64 starts with '/' (regression check vs file paths).
	seed := make([]byte, ed25519.SeedSize)
	var edPub ed25519.PublicKey
	var edPriv ed25519.PrivateKey
	for range 512 {
		_, _ = rand.Read(seed)
		edPriv = ed25519.NewKeyFromSeed(seed)
		edPub = edPriv.Public().(ed25519.PublicKey)
		if edPub[0] >= 0xfc {
			break
		}
	}
	edRawB64 := base64.StdEncoding.EncodeToString(edPub)

	// 2. RSA 2048-bit key written as PEM file on disk AND PKCS#1 DER base64.
	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaSPKI, err := x509.MarshalPKIXPublicKey(&rsaPriv.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	rsaPEMBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: rsaSPKI})
	rsaPEMFile := filepath.Join(dir, "idp-rsa.pem")
	if err := os.WriteFile(rsaPEMFile, rsaPEMBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	rsaPKCS1B64 := base64.StdEncoding.EncodeToString(x509.MarshalPKCS1PublicKey(&rsaPriv.PublicKey))

	// 3. ECDSA P-256 (SPKI DER base64) and P-384 (@file.pem).
	ec256Priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ec256SPKI, err := x509.MarshalPKIXPublicKey(&ec256Priv.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	ec384Priv, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ec384SPKI, err := x509.MarshalPKIXPublicKey(&ec384Priv.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	ec384PEMFile := filepath.Join(dir, "idp-ec384.pem")
	if err := os.WriteFile(ec384PEMFile, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ec384SPKI}), 0o600); err != nil {
		t.Fatal(err)
	}

	ringSpec := strings.Join([]string{
		"ed-1:" + edRawB64,
		"rsa-pem:" + rsaPEMFile,
		"rsa-pkcs1:" + rsaPKCS1B64,
		"ec256-1:" + base64.StdEncoding.EncodeToString(ec256SPKI),
		"ec384-1:@" + ec384PEMFile,
	}, ",")

	pemKeys, err := gateway.ParsePublicKeyring(ringSpec)
	if err != nil {
		t.Fatalf("ParsePublicKeyring failed: %v", err)
	}

	// Inline PEM and base64-encoded PEM also parse cleanly.
	if _, err := gateway.ParsePublicKeyring("inline-rsa:" + string(rsaPEMBytes)); err != nil {
		t.Fatalf("inline PEM failed: %v", err)
	}
	if _, err := gateway.ParsePublicKeyring("b64pem-rsa:" + base64.StdEncoding.EncodeToString(rsaPEMBytes)); err != nil {
		t.Fatalf("base64-encoded PEM failed: %v", err)
	}

	auth := &gateway.Authenticator{
		PEMKeys:  pemKeys,
		Issuer:   testIssuer,
		Audience: testAudience,
		Leeway:   30 * time.Second,
		Now:      func() time.Time { return fixedNow },
	}

	algs := []struct {
		name   string
		method jwt.SigningMethod
		kid    string
		priv   any
	}{
		{"EdDSA", jwt.SigningMethodEdDSA, "ed-1", edPriv},
		{"RS256", jwt.SigningMethodRS256, "rsa-pem", rsaPriv},
		{"RS384", jwt.SigningMethodRS384, "rsa-pem", rsaPriv},
		{"RS512", jwt.SigningMethodRS512, "rsa-pkcs1", rsaPriv},
		{"ES256", jwt.SigningMethodES256, "ec256-1", ec256Priv},
		{"ES384", jwt.SigningMethodES384, "ec384-1", ec384Priv},
	}
	for _, tc := range algs {
		t.Run(tc.name, func(t *testing.T) {
			tok := signJWT(t, tc.method, tc.kid, tc.priv, baseClaims(fixedNow))
			caller, err := auth.Authenticate(bearerReq(tok))
			if err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			if caller != (wire.Caller{Application: "checkout", Instance: "checkout-42"}) {
				t.Fatalf("unexpected caller: %+v", caller)
			}
		})
	}

	// Security rejections: HMAC confusion, curve mismatch (ES256 signed/claimed against P-384 kid), weak RSA.
	hmacTok := signJWT(t, jwt.SigningMethodHS256, "rsa-pem", rsaSPKI, baseClaims(fixedNow))
	if _, err := auth.Authenticate(bearerReq(hmacTok)); err == nil {
		t.Fatal("HS256 token accepted")
	}
	mismatchTok := signJWT(t, jwt.SigningMethodES256, "ec384-1", ec256Priv, baseClaims(fixedNow))
	if _, err := auth.Authenticate(bearerReq(mismatchTok)); err == nil {
		t.Fatal("ES256 token verified against P-384 key")
	}

	weakRSA, _ := rsa.GenerateKey(rand.Reader, 1024)
	weakDER, _ := x509.MarshalPKIXPublicKey(&weakRSA.PublicKey)
	if _, err := gateway.ParsePublicKeyring("weak:" + base64.StdEncoding.EncodeToString(weakDER)); err == nil {
		t.Fatal("1024-bit RSA key accepted")
	}
	if _, err := gateway.ParsePublicKeyring("dup:" + edRawB64 + ",dup:" + edRawB64); err == nil {
		t.Fatal("duplicate kid accepted")
	}
	if _, err := gateway.ParsePublicKeyring("missing:" + filepath.Join(dir, "nope.pem")); err == nil {
		t.Fatal("missing PEM file accepted")
	}
}

func TestJWKSCachingKeyRotationAndRateLimit(t *testing.T) {
	rsaPriv1, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaPriv2, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ec256Priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ec384Priv, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	rotated := false
	var fetches atomic.Int32

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		mu.Lock()
		incRotated := rotated
		mu.Unlock()

		keys := []map[string]any{
			rsaJWK("rsa-1", &rsaPriv1.PublicKey),
			ecJWK(t, "ec256-1", "P-256", 32, &ec256Priv.PublicKey),
			ecJWK(t, "ec384-1", "P-384", 48, &ec384Priv.PublicKey),
			{
				"kty": "OKP",
				"use": "sig",
				"crv": "Ed25519",
				"kid": "ed-1",
				"x":   base64.RawURLEncoding.EncodeToString(edPub),
			},
			// Non-signing encryption key & symmetric entry that real IdPs often publish alongside sig keys.
			{"kty": "RSA", "use": "enc", "kid": "enc-ignored", "n": "bad", "e": "bad"},
			{"kty": "oct", "kid": "oct-ignored"},
		}
		if incRotated {
			keys = append(keys, rsaJWK("rsa-2", &rsaPriv2.PublicKey))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	}))
	defer jwksSrv.Close()

	now := fixedNow
	auth := &gateway.Authenticator{
		JWKSURL:    jwksSrv.URL,
		JWKSClient: jwksSrv.Client(),
		Issuer:     testIssuer,
		Audience:   testAudience,
		Leeway:     30 * time.Second,
		Now:        func() time.Time { mu.Lock(); defer mu.Unlock(); return now },
	}

	// First call fetches JWKS; subsequent calls for RSA, ES256, ES384, EdDSA use the cache!
	for _, tc := range []struct {
		method jwt.SigningMethod
		kid    string
		priv   any
	}{
		{jwt.SigningMethodRS256, "rsa-1", rsaPriv1},
		{jwt.SigningMethodES256, "ec256-1", ec256Priv},
		{jwt.SigningMethodES384, "ec384-1", ec384Priv},
		{jwt.SigningMethodEdDSA, "ed-1", edPriv},
	} {
		tok := signJWT(t, tc.method, tc.kid, tc.priv, baseClaims(now))
		if _, err := auth.Authenticate(bearerReq(tok)); err != nil {
			t.Fatalf("JWKS %s (%s) failed: %v", tc.method.Alg(), tc.kid, err)
		}
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("JWKS fetches = %d, want 1 (cached)", got)
	}

	// Rotate key at IdP at +3s (< 10s refresh rate limit): unknown kid does NOT hammer IdP yet.
	mu.Lock()
	rotated = true
	now = now.Add(3 * time.Second)
	t3 := now
	mu.Unlock()
	rotatedTok := signJWT(t, jwt.SigningMethodRS256, "rsa-2", rsaPriv2, baseClaims(t3))
	if _, err := auth.Authenticate(bearerReq(rotatedTok)); err == nil {
		t.Fatal("expected unknown kid rejection while within 10s refresh rate limit")
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("rate-limited unknown kid still fetched JWKS: fetches=%d", got)
	}

	// Advance past 10s refresh interval (+8s -> +11s total): unknown kid refreshes JWKS and succeeds!
	mu.Lock()
	now = now.Add(8 * time.Second)
	t11 := now
	mu.Unlock()
	rotatedTok = signJWT(t, jwt.SigningMethodRS256, "rsa-2", rsaPriv2, baseClaims(t11))
	if _, err := auth.Authenticate(bearerReq(rotatedTok)); err != nil {
		t.Fatalf("rotated JWKS key failed after refresh window: %v", err)
	}
	if got := fetches.Load(); got != 2 {
		t.Fatalf("JWKS fetches = %d, want 2 after key rotation", got)
	}

	// Advance past 5-minute cache TTL: known kid triggers scheduled TTL refresh.
	mu.Lock()
	now = now.Add(5*time.Minute + time.Second)
	tExpired := now
	mu.Unlock()
	freshTok := signJWT(t, jwt.SigningMethodRS256, "rsa-2", rsaPriv2, baseClaims(tExpired))
	if _, err := auth.Authenticate(bearerReq(freshTok)); err != nil {
		t.Fatalf("post-TTL JWKS auth failed: %v", err)
	}
	if got := fetches.Load(); got != 3 {
		t.Fatalf("JWKS fetches = %d, want 3 after 5m TTL", got)
	}
}

func TestConfigurableAppClaimsAndOptionalInstance(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ring := identity.Keyring{"idp-1": pub}

	// Default OptionalInstance=false still rejects missing instance claim.
	strict := &gateway.Authenticator{
		Keys:     ring,
		Issuer:   testIssuer,
		Audience: testAudience,
		Now:      func() time.Time { return fixedNow },
	}
	noInstClaims := jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "sub": "billing-svc",
		"iat": fixedNow.Unix(), "exp": fixedNow.Add(time.Hour).Unix(),
	}
	if _, err := strict.Authenticate(bearerReq(signJWT(t, jwt.SigningMethodEdDSA, "idp-1", priv, noInstClaims))); err == nil {
		t.Fatal("strict Authenticator accepted token without instance claim")
	}

	// Enterprise OIDC M2M token: no "sub", has "client_id" or "azp", and no "instance".
	flexible := &gateway.Authenticator{
		Keys:             ring,
		Issuer:           testIssuer,
		Audience:         testAudience,
		AppClaims:        []string{"sub", "client_id", "azp"},
		OptionalInstance: true,
		Now:              func() time.Time { return fixedNow },
	}

	c1, err := flexible.Authenticate(bearerReq(signJWT(t, jwt.SigningMethodEdDSA, "idp-1", priv, jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "client_id": "m2m-orders-worker", "azp": "ignored-fallback",
		"iat": fixedNow.Unix(), "exp": fixedNow.Add(time.Hour).Unix(),
	})))
	if err != nil || c1 != (wire.Caller{Application: "m2m-orders-worker", Instance: "default"}) {
		t.Fatalf("client_id fallback: caller=%+v err=%v", c1, err)
	}

	c2, err := flexible.Authenticate(bearerReq(signJWT(t, jwt.SigningMethodEdDSA, "idp-1", priv, jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience, "azp": "keycloak-app", "instance": "pod-7",
		"iat": fixedNow.Unix(), "exp": fixedNow.Add(time.Hour).Unix(),
	})))
	if err != nil || c2 != (wire.Caller{Application: "keycloak-app", Instance: "pod-7"}) {
		t.Fatalf("azp + explicit instance: caller=%+v err=%v", c2, err)
	}

	if _, err := flexible.Authenticate(bearerReq(signJWT(t, jwt.SigningMethodEdDSA, "idp-1", priv, jwt.MapClaims{
		"iss": testIssuer, "aud": testAudience,
		"iat": fixedNow.Unix(), "exp": fixedNow.Add(time.Hour).Unix(),
	}))); err == nil {
		t.Fatal("accepted token missing all configured AppClaims")
	}
}

func TestTrustedHeaderAndAnonymousModes(t *testing.T) {
	meshAuth := &gateway.Authenticator{
		Mode:                  gateway.AuthModeTrustedHeader,
		TrustedAppHeader:      "X-Authenticated-Client",
		TrustedInstanceHeader: "X-Authenticated-Instance",
	}

	// Missing header -> 401.
	req := httptest.NewRequest(http.MethodPost, "http://orders/orders", nil)
	if _, err := meshAuth.Authenticate(req); err == nil {
		t.Fatal("missing trusted header accepted")
	}
	// Empty header -> 401.
	req.Header.Set("X-Authenticated-Client", "   ")
	if _, err := meshAuth.Authenticate(req); err == nil {
		t.Fatal("whitespace-only trusted header accepted")
	}
	// Multiple headers -> 401 (anti-smuggling).
	req.Header.Del("X-Authenticated-Client")
	req.Header.Add("X-Authenticated-Client", "app-a")
	req.Header.Add("X-Authenticated-Client", "app-b")
	if _, err := meshAuth.Authenticate(req); err == nil {
		t.Fatal("multiple trusted headers accepted")
	}

	// App header present, instance header omitted -> defaults to "default".
	req = httptest.NewRequest(http.MethodPost, "http://orders/orders", nil)
	req.Header.Set("X-Authenticated-Client", "spiffe-checkout")
	caller, err := meshAuth.Authenticate(req)
	if err != nil || caller != (wire.Caller{Application: "spiffe-checkout", Instance: "default"}) {
		t.Fatalf("got caller=%+v err=%v", caller, err)
	}

	// Both app and instance headers present.
	req.Header.Set("X-Authenticated-Instance", "envoy-pod-9")
	caller, err = meshAuth.Authenticate(req)
	if err != nil || caller != (wire.Caller{Application: "spiffe-checkout", Instance: "envoy-pod-9"}) {
		t.Fatalf("got caller=%+v err=%v", caller, err)
	}

	// Verify Gateway.ServeHTTP renders RFC 9457 401 cleanly on trusted-header failure and passes GET in anonymous mode.
	b, rec := echoB(t)
	k := keys()
	svc := loadService(t, "echo", []byte(echoSpec), b.URL)
	gwMesh, err := gateway.New(gateway.Config{
		Instance: "gw-mesh", Services: []gateway.Service{svc}, Auth: meshAuth,
		Signer: k.gateway, BridgeKeys: k.bridgeTrust, Brokers: []string{"127.0.0.1:1"},
		Timeout: time.Second, CommandTTL: time.Minute, Partitions: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	unauthReq := httptest.NewRequest(http.MethodGet, "http://echo/echo/1", nil)
	gwMesh.ServeHTTP(w, unauthReq)
	problemOf(t, w.Result(), w.Body.Bytes(), http.StatusUnauthorized, gateway.ProblemUnauthorized)

	anonAuth := &gateway.Authenticator{Mode: gateway.AuthModeAnonymous}
	caller, err = anonAuth.Authenticate(httptest.NewRequest(http.MethodPost, "http://echo/echo/1", nil))
	if err != nil || caller != (wire.Caller{Application: "anonymous", Instance: "default"}) {
		t.Fatalf("anonymous caller=%+v err=%v", caller, err)
	}
	gwAnon, err := gateway.New(gateway.Config{
		Instance: "gw-anon", Services: []gateway.Service{svc}, Auth: anonAuth,
		Signer: k.gateway, BridgeKeys: k.bridgeTrust, Brokers: []string{"127.0.0.1:1"},
		Timeout: time.Second, CommandTTL: time.Minute, Partitions: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	gwAnon.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "http://echo/echo/1", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("anonymous GET status=%d body=%s", w.Code, w.Body.String())
	}
	if got := rec.all(); len(got) != 1 || got[0].Header.Get(wire.CallerApplicationHeader) != "anonymous" || got[0].Header.Get(wire.CallerInstanceHeader) != "default" {
		t.Fatalf("upstream headers from anonymous mode: %+v", got)
	}
}

func TestAuthenticatorFromEnv(t *testing.T) {
	t.Run("jwt with jwks and optional claims", func(t *testing.T) {
		t.Setenv("HOK_JWT_ISSUER", "https://idp.corp.internal")
		t.Setenv("HOK_JWT_AUDIENCE", "hok-gateway")
		t.Setenv("HOK_JWT_JWKS_URL", "https://idp.corp.internal/.well-known/jwks.json")
		t.Setenv("HOK_JWT_APP_CLAIM", "sub, client_id, azp")
		t.Setenv("HOK_JWT_OPTIONAL_INSTANCE", "true")

		a, err := gateway.AuthenticatorFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if a.Mode != gateway.AuthModeJWT || a.JWKSURL == "" || !a.OptionalInstance || len(a.AppClaims) != 3 {
			t.Fatalf("unexpected authenticator: %+v", a)
		}
	})

	t.Run("trusted-header needs no JWT vars", func(t *testing.T) {
		t.Setenv("HOK_AUTH_MODE", "trusted-header")
		t.Setenv("HOK_AUTH_HEADER", "X-Authenticated-Client")
		t.Setenv("HOK_AUTH_INSTANCE_HEADER", "X-Authenticated-Pod")

		a, err := gateway.AuthenticatorFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if a.Mode != gateway.AuthModeTrustedHeader || a.TrustedAppHeader != "X-Authenticated-Client" || a.TrustedInstanceHeader != "X-Authenticated-Pod" {
			t.Fatalf("unexpected authenticator: %+v", a)
		}
	})

	t.Run("anonymous needs no vars", func(t *testing.T) {
		t.Setenv("HOK_AUTH_MODE", "anonymous")
		a, err := gateway.AuthenticatorFromEnv()
		if err != nil || a.Mode != gateway.AuthModeAnonymous {
			t.Fatalf("got a=%+v err=%v", a, err)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		t.Setenv("HOK_AUTH_MODE", "jwt")
		if _, err := gateway.AuthenticatorFromEnv(); err == nil {
			t.Fatal("missing HOK_JWT_* accepted")
		}
		t.Setenv("HOK_AUTH_MODE", "trusted-header")
		if _, err := gateway.AuthenticatorFromEnv(); err == nil {
			t.Fatal("trusted-header without HOK_AUTH_HEADER accepted")
		}
		t.Setenv("HOK_AUTH_MODE", "bogus")
		if _, err := gateway.AuthenticatorFromEnv(); err == nil {
			t.Fatal("invalid HOK_AUTH_MODE accepted")
		}
	})
}

func rsaJWK(kid string, pub *rsa.PublicKey) map[string]any {
	return map[string]any{
		"kty": "RSA",
		"use": "sig",
		"kid": kid,
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
	}
}

func ecJWK(t *testing.T, kid, crv string, coordLen int, pub *ecdsa.PublicKey) map[string]any {
	t.Helper()
	raw, err := pub.Bytes() // 0x04 || X (coordLen) || Y (coordLen)
	if err != nil || len(raw) != 1+2*coordLen {
		t.Fatalf("ec public key bytes: len=%d err=%v", len(raw), err)
	}
	var _ crypto.PublicKey = pub
	return map[string]any{
		"kty": "EC",
		"use": "sig",
		"crv": crv,
		"kid": kid,
		"x":   base64.RawURLEncoding.EncodeToString(raw[1 : 1+coordLen]),
		"y":   base64.RawURLEncoding.EncodeToString(raw[1+coordLen:]),
	}
}
