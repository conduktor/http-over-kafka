package gateway

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/golang-jwt/jwt/v5"
)

// AuthMode selects how the gateway authenticates incoming HTTP callers.
type AuthMode string

const (
	// AuthModeJWT validates RFC 6750 Bearer JWTs (default when Mode is empty).
	AuthModeJWT AuthMode = "jwt"
	// AuthModeTrustedHeader reads pre-authenticated caller identity headers
	// injected by an upstream service mesh or API gateway.
	AuthModeTrustedHeader AuthMode = "trusted-header"
	// AuthModeAnonymous assigns Caller{Application: "anonymous", Instance: "default"}
	// for local development and zero-token PoC evaluations.
	AuthModeAnonymous AuthMode = "anonymous"
)

var supportedJWTAlgs = []string{"EdDSA", "RS256", "RS384", "RS512", "ES256", "ES384"}

// Authenticator identifies the calling application and instance from an
// incoming HTTP request.
//
// In AuthModeJWT (the default), bearer tokens signed with EdDSA, RS256/384/512,
// or ES256/384 are verified against static Keys, PEMKeys, or a live OIDC
// JWKSURL; the gateway never holds a private key able to mint caller tokens.
//
// Credentials never go further than this struct (D5): commands carry only the
// derived Caller, signed with the gateway's own key.
type Authenticator struct {
	Mode AuthMode

	Keys       identity.Keyring
	PEMKeys    map[string]crypto.PublicKey
	JWKSURL    string
	JWKSClient *http.Client

	Issuer   string
	Audience string
	// Leeway absorbs clock skew between the IdP and the gateway.
	Leeway time.Duration
	Now    func() time.Time // nil: time.Now

	// AppClaims lists JWT claim names checked in order for Caller.Application.
	// Defaults to ["sub"] when empty.
	AppClaims []string
	// OptionalInstance allows JWTs without an "instance" claim, defaulting
	// Caller.Instance to "default". False by default.
	OptionalInstance bool

	// TrustedAppHeader names the header carrying Caller.Application when Mode
	// is AuthModeTrustedHeader (e.g. "X-Authenticated-Client").
	TrustedAppHeader string
	// TrustedInstanceHeader optionally names the header carrying Caller.Instance
	// when Mode is AuthModeTrustedHeader (defaults to "default" if unset/absent).
	TrustedInstanceHeader string
	// TrustedDelegatorHeader optionally names a pre-authenticated header
	// carrying Caller.DelegatedBy (for example "X-Delegating-Subject" injected
	// by a service mesh or AI agent gateway).
	TrustedDelegatorHeader string

	jwksMu sync.Mutex
	jwks   *jwksCache
}

// InstanceClaim names the calling application instance. The application
// itself defaults to the standard "sub" claim.
const InstanceClaim = "instance"

// authError is a refused authentication, rendered as RFC 6750 401.
type authError struct {
	// code is the RFC 6750 error code; empty when no credentials were sent,
	// in which case the challenge carries no error attribute (§3.1).
	code   string
	detail string
}

func (e *authError) Error() string { return e.detail }

func (a *Authenticator) currentTime() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Authenticator) Authenticate(r *http.Request) (wire.Caller, error) {
	var (
		caller wire.Caller
		err    error
	)
	switch a.Mode {
	case "", AuthModeJWT:
		caller, err = a.authenticateJWT(r)
	case AuthModeTrustedHeader:
		caller, err = a.authenticateTrustedHeader(r)
	case AuthModeAnonymous:
		caller = wire.Caller{Application: "anonymous", Instance: "default"}
	default:
		return wire.Caller{}, &authError{detail: fmt.Sprintf("unsupported auth mode %q", a.Mode)}
	}
	if err != nil {
		return wire.Caller{}, err
	}
	if sess, serr := extractAgentSessionHeader(r); serr != nil {
		return wire.Caller{}, serr
	} else if sess != "" {
		caller.AgentSession = sess
	}
	if a.TrustedDelegatorHeader != "" && caller.DelegatedBy == "" {
		if del, derr := extractSinglePrintableHeader(r, a.TrustedDelegatorHeader, 255); derr != nil {
			return wire.Caller{}, derr
		} else if del != "" {
			caller.DelegatedBy = del
		}
	}
	return caller, nil
}

func extractAgentSessionHeader(r *http.Request) (string, error) {
	return extractSinglePrintableHeader(r, wire.CallerAgentSessionHeader, 128)
}

func extractSinglePrintableHeader(r *http.Request, hdr string, maxLen int) (string, error) {
	vals := r.Header.Values(hdr)
	if len(vals) == 0 {
		return "", nil
	}
	if len(vals) > 1 {
		return "", &authError{code: "invalid_request", detail: fmt.Sprintf("multiple %s headers", hdr)}
	}
	v := strings.TrimSpace(vals[0])
	if v == "" {
		return "", nil
	}
	if err := wire.ValidatePrintableASCII(hdr, v, maxLen); err != nil {
		return "", &authError{code: "invalid_request", detail: fmt.Sprintf("invalid %s header: %v", hdr, err)}
	}
	return v, nil
}

func (a *Authenticator) authenticateTrustedHeader(r *http.Request) (wire.Caller, error) {
	if a.TrustedAppHeader == "" {
		return wire.Caller{}, &authError{detail: "trusted caller header is not configured"}
	}
	vals := r.Header.Values(a.TrustedAppHeader)
	if len(vals) == 0 {
		return wire.Caller{}, &authError{detail: fmt.Sprintf("missing %s header", a.TrustedAppHeader)}
	}
	if len(vals) > 1 {
		return wire.Caller{}, &authError{code: "invalid_request", detail: fmt.Sprintf("multiple %s headers", a.TrustedAppHeader)}
	}
	app := strings.TrimSpace(vals[0])
	if app == "" {
		return wire.Caller{}, &authError{detail: fmt.Sprintf("empty %s header", a.TrustedAppHeader)}
	}
	if strings.ContainsAny(app, "\r\n\x00") {
		return wire.Caller{}, &authError{code: "invalid_request", detail: fmt.Sprintf("invalid %s header", a.TrustedAppHeader)}
	}

	inst := "default"
	if a.TrustedInstanceHeader != "" {
		ivals := r.Header.Values(a.TrustedInstanceHeader)
		if len(ivals) > 1 {
			return wire.Caller{}, &authError{code: "invalid_request", detail: fmt.Sprintf("multiple %s headers", a.TrustedInstanceHeader)}
		}
		if len(ivals) == 1 {
			if v := strings.TrimSpace(ivals[0]); v != "" {
				if strings.ContainsAny(v, "\r\n\x00") {
					return wire.Caller{}, &authError{code: "invalid_request", detail: fmt.Sprintf("invalid %s header", a.TrustedInstanceHeader)}
				}
				inst = v
			}
		}
	}
	return wire.Caller{Application: app, Instance: inst}, nil
}

func (a *Authenticator) authenticateJWT(r *http.Request) (wire.Caller, error) {
	authz := r.Header.Values("Authorization")
	if len(authz) == 0 {
		return wire.Caller{}, &authError{detail: "missing bearer token"}
	}
	if len(authz) > 1 {
		return wire.Caller{}, &authError{code: "invalid_request", detail: "multiple Authorization headers"}
	}
	scheme, token, ok := strings.Cut(authz[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return wire.Caller{}, &authError{code: "invalid_request", detail: "Authorization must be \"Bearer <jwt>\""}
	}
	opts := []jwt.ParserOption{
		jwt.WithValidMethods(supportedJWTAlgs),
		jwt.WithIssuer(a.Issuer),
		jwt.WithAudience(a.Audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(a.Leeway),
	}
	if a.Now != nil {
		opts = append(opts, jwt.WithTimeFunc(a.Now))
	}
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		return a.resolveKey(r.Context(), kid)
	}, opts...)
	if err != nil {
		return wire.Caller{}, &authError{code: "invalid_token", detail: tokenErrorDetail(err)}
	}

	appClaims := a.AppClaims
	if len(appClaims) == 0 {
		appClaims = []string{"sub"}
	}
	var app string
	for _, claim := range appClaims {
		if v, ok := claims[claim].(string); ok && v != "" {
			app = v
			break
		}
	}
	if app == "" {
		if len(appClaims) == 1 && appClaims[0] == "sub" {
			return wire.Caller{}, &authError{code: "invalid_token", detail: "token has no sub (calling application)"}
		}
		return wire.Caller{}, &authError{code: "invalid_token", detail: fmt.Sprintf("token has no calling application claim (%s)", strings.Join(appClaims, ", "))}
	}

	inst, _ := claims[InstanceClaim].(string)
	if inst == "" {
		if !a.OptionalInstance {
			return wire.Caller{}, &authError{code: "invalid_token", detail: "token has no " + InstanceClaim + " claim (calling instance)"}
		}
		inst = "default"
	}
	delegatedBy := extractJWTActSubject(claims)
	if delegatedBy != "" {
		if err := wire.ValidatePrintableASCII("jwt act.sub", delegatedBy, 255); err != nil {
			return wire.Caller{}, &authError{code: "invalid_token", detail: err.Error()}
		}
	}
	return wire.Caller{Application: app, Instance: inst, DelegatedBy: delegatedBy}, nil
}

// extractJWTActSubject reads RFC 8693 OAuth 2.0 Token Exchange `act` claims
// (`{"act":{"sub":"alice@corp.com"}}` or `"act":"alice@corp.com"`).
func extractJWTActSubject(claims jwt.MapClaims) string {
	raw, ok := claims["act"]
	if !ok || raw == nil {
		return ""
	}
	switch x := raw.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		if sub, ok := x["sub"].(string); ok {
			return strings.TrimSpace(sub)
		}
	}
	return ""
}

func (a *Authenticator) resolveKey(ctx context.Context, kid string) (crypto.PublicKey, error) {
	if pub, ok := a.Keys[kid]; ok {
		return pub, nil
	}
	if pub, ok := a.PEMKeys[kid]; ok {
		return pub, nil
	}
	if a.JWKSURL != "" {
		return a.lookupJWKSKey(ctx, kid)
	}
	return nil, fmt.Errorf("unknown key id %q", kid)
}

// AuthenticatorFromEnv builds an Authenticator from HOK_AUTH_* and HOK_JWT_*
// environment variables.
func AuthenticatorFromEnv() (*Authenticator, error) {
	var errs []error
	need := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is not set", k))
		}
		return v
	}

	mode := AuthMode(strings.TrimSpace(os.Getenv("HOK_AUTH_MODE")))
	switch mode {
	case "", AuthModeJWT:
		issuer := need("HOK_JWT_ISSUER")
		audience := need("HOK_JWT_AUDIENCE")
		rawKeys := strings.TrimSpace(os.Getenv("HOK_JWT_KEYS"))
		jwksURL := strings.TrimSpace(os.Getenv("HOK_JWT_JWKS_URL"))
		if rawKeys == "" && jwksURL == "" {
			errs = append(errs, errors.New("HOK_JWT_KEYS or HOK_JWT_JWKS_URL is not set"))
		}
		var pemKeys map[string]crypto.PublicKey
		if rawKeys != "" {
			k, err := ParsePublicKeyring(rawKeys)
			if err != nil {
				errs = append(errs, fmt.Errorf("HOK_JWT_KEYS: %w", err))
			} else {
				pemKeys = k
			}
		}
		if jwksURL != "" {
			u, err := url.Parse(jwksURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				errs = append(errs, fmt.Errorf("HOK_JWT_JWKS_URL %q: want http(s)://host[/path]", jwksURL))
			}
		}
		var appClaims []string
		if v := os.Getenv("HOK_JWT_APP_CLAIM"); v != "" {
			for c := range strings.SplitSeq(v, ",") {
				if c = strings.TrimSpace(c); c != "" {
					appClaims = append(appClaims, c)
				}
			}
			if len(appClaims) == 0 {
				errs = append(errs, errors.New("HOK_JWT_APP_CLAIM: no claim names found"))
			}
		}
		var optInst bool
		if v := strings.TrimSpace(os.Getenv("HOK_JWT_OPTIONAL_INSTANCE")); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("HOK_JWT_OPTIONAL_INSTANCE: %w", err))
			}
			optInst = b
		}
		if err := errors.Join(errs...); err != nil {
			return nil, err
		}
		return &Authenticator{
			Mode:                   AuthModeJWT,
			PEMKeys:                pemKeys,
			JWKSURL:                jwksURL,
			Issuer:                 issuer,
			Audience:               audience,
			Leeway:                 30 * time.Second,
			AppClaims:              appClaims,
			OptionalInstance:       optInst,
			TrustedDelegatorHeader: strings.TrimSpace(os.Getenv("HOK_AUTH_DELEGATOR_HEADER")),
		}, nil

	case AuthModeTrustedHeader:
		hdr := strings.TrimSpace(need("HOK_AUTH_HEADER"))
		instHdr := strings.TrimSpace(os.Getenv("HOK_AUTH_INSTANCE_HEADER"))
		delHdr := strings.TrimSpace(os.Getenv("HOK_AUTH_DELEGATOR_HEADER"))
		if delHdr == "" {
			delHdr = "X-Delegating-Subject"
		}
		if err := errors.Join(errs...); err != nil {
			return nil, err
		}
		return &Authenticator{
			Mode:                   AuthModeTrustedHeader,
			TrustedAppHeader:       hdr,
			TrustedInstanceHeader:  instHdr,
			TrustedDelegatorHeader: delHdr,
		}, nil

	case AuthModeAnonymous:
		return &Authenticator{
			Mode:                   AuthModeAnonymous,
			TrustedDelegatorHeader: strings.TrimSpace(os.Getenv("HOK_AUTH_DELEGATOR_HEADER")),
		}, nil

	default:
		return nil, fmt.Errorf("HOK_AUTH_MODE %q: must be jwt, trusted-header or anonymous", mode)
	}
}

// ParsePublicKeyring parses a comma-separated keyring of "<kid>:<key>" entries,
// where <key> may be:
//   - a base64-encoded 32-byte raw Ed25519 public key (existing format),
//   - a base64-encoded DER public key (PKIX/SPKI, PKCS#1 RSA, or X.509 cert),
//   - an inline PEM block (or base64-encoded PEM block), or
//   - a path to a PEM/DER public key file (optionally prefixed with '@').
//
// Supported key types: Ed25519, RSA (>= 2048 bits), and ECDSA (P-256, P-384).
func ParsePublicKeyring(s string) (map[string]crypto.PublicKey, error) {
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("gateway: empty public keyring")
	}
	out := map[string]crypto.PublicKey{}
	for part := range strings.SplitSeq(s, ",") {
		kid, val, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, errors.New("gateway: expected <kid>:<key>")
		}
		kid = strings.TrimSpace(kid)
		val = strings.TrimSpace(val)
		if kid == "" || len(kid) > 128 || strings.ContainsAny(kid, ":, \t\r\n") {
			return nil, fmt.Errorf("gateway: invalid key id %q", kid)
		}
		if val == "" {
			return nil, fmt.Errorf("gateway: key %q: empty key material", kid)
		}
		if _, dup := out[kid]; dup {
			return nil, fmt.Errorf("gateway: duplicate key id %q", kid)
		}
		pub, err := parsePublicKeyValue(val)
		if err != nil {
			return nil, fmt.Errorf("gateway: key %q: %w", kid, err)
		}
		out[kid] = pub
	}
	return out, nil
}

func parsePublicKeyValue(val string) (crypto.PublicKey, error) {
	if strings.HasPrefix(val, "-----BEGIN ") {
		return parsePEMOrDERPublicKey([]byte(val))
	}
	// Try base64 first: note that valid standard base64 may start with '/',
	// so always check base64 before treating val as a file path.
	if raw, err := decodeStdBase64(val); err == nil {
		if pub, kerr := parseRawOrEncodedPublicKey(raw); kerr == nil {
			return pub, nil
		} else if !looksLikeFilePath(val) {
			return nil, kerr
		}
	}
	path := strings.TrimPrefix(val, "@")
	if looksLikeFilePath(val) {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		return parsePEMOrDERPublicKey(data)
	}
	if data, err := os.ReadFile(path); err == nil {
		return parsePEMOrDERPublicKey(data)
	}
	return nil, errors.New("invalid base64 key material or unreadable PEM file")
}

func decodeStdBase64(s string) ([]byte, error) {
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawStdEncoding.DecodeString(s)
}

func looksLikeFilePath(s string) bool {
	return strings.HasPrefix(s, "@") ||
		strings.HasPrefix(s, "/") ||
		strings.HasPrefix(s, "./") ||
		strings.HasPrefix(s, "../") ||
		strings.HasSuffix(s, ".pem") ||
		strings.HasSuffix(s, ".pub") ||
		strings.HasSuffix(s, ".crt") ||
		strings.HasSuffix(s, ".der")
}

func parseRawOrEncodedPublicKey(raw []byte) (crypto.PublicKey, error) {
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("-----BEGIN ")) {
		return parsePEMOrDERPublicKey(raw)
	}
	if len(raw) == ed25519.PublicKeySize {
		return ed25519.PublicKey(raw), nil
	}
	return parseDERPublicKey(raw)
}

func parsePEMOrDERPublicKey(data []byte) (crypto.PublicKey, error) {
	trimmed := bytes.TrimSpace(data)
	if bytes.HasPrefix(trimmed, []byte("-----BEGIN ")) {
		block, _ := pem.Decode(trimmed)
		if block == nil {
			return nil, errors.New("malformed PEM block")
		}
		return parseDERPublicKey(block.Bytes)
	}
	return parseRawOrEncodedPublicKey(trimmed)
}

func parseDERPublicKey(der []byte) (crypto.PublicKey, error) {
	if pub, err := x509.ParsePKIXPublicKey(der); err == nil {
		return validateSupportedPublicKey(pub)
	}
	if pub, err := x509.ParsePKCS1PublicKey(der); err == nil {
		return validateSupportedPublicKey(pub)
	}
	if cert, err := x509.ParseCertificate(der); err == nil {
		return validateSupportedPublicKey(cert.PublicKey)
	}
	return nil, errors.New("unrecognized public key format (want 32-byte Ed25519, SPKI/PKCS#1 DER, X.509 cert or PEM)")
}

func validateSupportedPublicKey(pub any) (crypto.PublicKey, error) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("Ed25519 public key must be %d bytes", ed25519.PublicKeySize)
		}
		return k, nil
	case *rsa.PublicKey:
		if k.N == nil || k.N.BitLen() < 2048 {
			bits := 0
			if k.N != nil {
				bits = k.N.BitLen()
			}
			return nil, fmt.Errorf("RSA key size %d bits is below 2048", bits)
		}
		return k, nil
	case *ecdsa.PublicKey:
		switch k.Curve {
		case elliptic.P256(), elliptic.P384():
			return k, nil
		default:
			return nil, fmt.Errorf("unsupported ECDSA curve %v (want P-256 or P-384)", k.Curve.Params().Name)
		}
	default:
		return nil, fmt.Errorf("unsupported public key type %T", pub)
	}
}

// tokenErrorDetail names the failed check without echoing token contents. The
// callers are internal services: a precise reason saves an investigation.
func tokenErrorDetail(err error) string {
	for _, c := range []struct {
		err  error
		text string
	}{
		{jwt.ErrTokenMalformed, "token is malformed"},
		{jwt.ErrTokenExpired, "token is expired"},
		{jwt.ErrTokenNotValidYet, "token is not valid yet"},
		{jwt.ErrTokenUsedBeforeIssued, "token issued in the future"},
		{jwt.ErrTokenInvalidAudience, "token audience does not include this gateway"},
		{jwt.ErrTokenInvalidIssuer, "token issuer is not trusted"},
		{jwt.ErrTokenRequiredClaimMissing, "token is missing a required claim (exp, iss or aud)"},
		{jwt.ErrTokenSignatureInvalid, "token signature is invalid or algorithm is not supported"},
		{jwt.ErrTokenUnverifiable, "token signing key is unknown"},
	} {
		if errors.Is(err, c.err) {
			return c.text
		}
	}
	return "token is invalid"
}

func (e *authError) challenge() string {
	if e.code == "" {
		return `Bearer realm="http-over-kafka"`
	}
	return fmt.Sprintf(`Bearer realm="http-over-kafka", error=%q, error_description=%q`, e.code, e.detail)
}
