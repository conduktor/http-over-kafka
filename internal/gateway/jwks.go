package gateway

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"time"
)

const (
	defaultJWKSTTL             = 5 * time.Minute
	defaultJWKSRefreshInterval = 10 * time.Second
	maxJWKSBodyBytes           = 1 << 20 // 1 MiB
)

var defaultJWKSHTTPClient = &http.Client{Timeout: 10 * time.Second}

type jwksCall struct {
	done chan struct{}
	err  error
}

// jwksCache caches public keys fetched from an OIDC JWKS endpoint, refreshing
// when the TTL expires or (rate-limited to once per 10s) when a token arrives
// with an unknown kid during key rotation. Concurrent refreshes share a single
// in-flight HTTP request while each caller awaits its own context.
type jwksCache struct {
	keys               map[string]crypto.PublicKey
	fetchedAt          time.Time
	lastRefreshAttempt time.Time
	lastErr            error
	inflight           *jwksCall
}

type jwksDocument struct {
	Keys []jwkEntry `json:"keys"`
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	// RSA parameters (RFC 7518 §6.3)
	N string `json:"n"`
	E string `json:"e"`
	// EC / OKP parameters (RFC 7518 §6.2, RFC 8037 §2)
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func (a *Authenticator) lookupJWKSKey(ctx context.Context, kid string) (crypto.PublicKey, error) {
	a.jwksMu.Lock()
	if a.jwks == nil {
		a.jwks = &jwksCache{}
	}
	c := a.jwks
	now := a.currentTime()

	fresh := !c.fetchedAt.IsZero() && now.Sub(c.fetchedAt) < defaultJWKSTTL
	if fresh {
		if pub, ok := c.keys[kid]; ok {
			a.jwksMu.Unlock()
			return pub, nil
		}
	}

	call := c.inflight
	if call == nil {
		withinBackoff := !c.lastRefreshAttempt.IsZero() && now.Sub(c.lastRefreshAttempt) < defaultJWKSRefreshInterval
		if withinBackoff {
			pub, ok := c.keys[kid]
			lastErr := c.lastErr
			a.jwksMu.Unlock()
			if ok {
				return pub, nil
			}
			if !fresh && lastErr != nil {
				return nil, fmt.Errorf("jwks fetch: %w", lastErr)
			}
			return nil, fmt.Errorf("unknown key id %q", kid)
		}

		call = &jwksCall{done: make(chan struct{})}
		c.inflight = call
		c.lastRefreshAttempt = now
		client := a.jwksHTTPClient()
		jwksURL := a.JWKSURL
		go func() { //nolint:gosec // G118: shared singleflight JWKS refresh outlives individual caller ctx
			timeout := 10 * time.Second
			if client.Timeout > 0 {
				timeout = client.Timeout
			}
			fetchCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			keys, err := fetchJWKS(fetchCtx, client, jwksURL)

			a.jwksMu.Lock()
			finishNow := a.currentTime()
			c.lastRefreshAttempt = finishNow
			if err == nil {
				c.keys = keys
				c.fetchedAt = finishNow
				c.lastErr = nil
			} else {
				c.lastErr = err
			}
			c.inflight = nil
			call.err = err
			a.jwksMu.Unlock()
			close(call.done)
		}()
	}
	a.jwksMu.Unlock()

	select {
	case <-call.done:
	case <-ctx.Done():
		return nil, fmt.Errorf("jwks fetch: %w", ctx.Err())
	}

	a.jwksMu.Lock()
	pub, ok := c.keys[kid]
	a.jwksMu.Unlock()
	if ok {
		return pub, nil
	}
	if call.err != nil {
		return nil, fmt.Errorf("jwks fetch: %w", call.err)
	}
	return nil, fmt.Errorf("unknown key id %q", kid)
}

func (a *Authenticator) jwksHTTPClient() *http.Client {
	if a.JWKSClient != nil {
		return a.JWKSClient
	}
	return defaultJWKSHTTPClient
}

func fetchJWKS(ctx context.Context, client *http.Client, jwksURL string) (map[string]crypto.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes))
	if err != nil {
		return nil, err
	}
	return ParseJWKS(body)
}

// ParseJWKS parses a standard RFC 7517 JSON Web Key Set containing RSA, EC
// (P-256, P-384), and/or OKP (Ed25519) signing keys. Non-signing keys (e.g.
// use="enc") and unsupported key types are ignored so mixed enterprise JWKS
// documents work out of the box.
func ParseJWKS(data []byte) (map[string]crypto.PublicKey, error) {
	var doc jwksDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("decode jwks: %w", err)
	}
	keys := make(map[string]crypto.PublicKey, len(doc.Keys))
	for _, entry := range doc.Keys {
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		pub, ok, err := parseJWK(entry)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		keys[entry.Kid] = pub
	}
	return keys, nil
}

func parseJWK(k jwkEntry) (crypto.PublicKey, bool, error) {
	switch k.Kty {
	case "RSA":
		nBytes, err := decodeBase64URL(k.N)
		if err != nil || len(nBytes) == 0 {
			return nil, false, fmt.Errorf("jwk %q: invalid RSA modulus", k.Kid)
		}
		eBytes, err := decodeBase64URL(k.E)
		if err != nil || len(eBytes) == 0 {
			return nil, false, fmt.Errorf("jwk %q: invalid RSA exponent", k.Kid)
		}
		n := new(big.Int).SetBytes(nBytes)
		if n.BitLen() < 2048 {
			return nil, false, fmt.Errorf("jwk %q: RSA key size %d bits is below 2048", k.Kid, n.BitLen())
		}
		eInt := new(big.Int).SetBytes(eBytes)
		if !eInt.IsInt64() {
			return nil, false, fmt.Errorf("jwk %q: RSA exponent overflow", k.Kid)
		}
		e := int(eInt.Int64())
		if e < 3 || e%2 == 0 {
			return nil, false, fmt.Errorf("jwk %q: invalid RSA exponent %d", k.Kid, e)
		}
		return &rsa.PublicKey{N: n, E: e}, true, nil

	case "EC":
		var curve elliptic.Curve
		var coordLen int
		switch k.Crv {
		case "P-256":
			curve, coordLen = elliptic.P256(), 32
		case "P-384":
			curve, coordLen = elliptic.P384(), 48
		default:
			return nil, false, nil // ignore unsupported curves
		}
		xBytes, err := decodeBase64URL(k.X)
		if err != nil || len(xBytes) == 0 || len(xBytes) > coordLen {
			return nil, false, fmt.Errorf("jwk %q: invalid EC x coordinate", k.Kid)
		}
		yBytes, err := decodeBase64URL(k.Y)
		if err != nil || len(yBytes) == 0 || len(yBytes) > coordLen {
			return nil, false, fmt.Errorf("jwk %q: invalid EC y coordinate", k.Kid)
		}
		// SEC 1 uncompressed point: 0x04 || X (coordLen bytes) || Y (coordLen bytes).
		uncompressed := make([]byte, 1+2*coordLen)
		uncompressed[0] = 0x04
		copy(uncompressed[1+coordLen-len(xBytes):1+coordLen], xBytes)
		copy(uncompressed[1+2*coordLen-len(yBytes):], yBytes)
		pub, err := ecdsa.ParseUncompressedPublicKey(curve, uncompressed)
		if err != nil {
			return nil, false, fmt.Errorf("jwk %q: %w", k.Kid, err)
		}
		return pub, true, nil

	case "OKP":
		if k.Crv != "Ed25519" {
			return nil, false, nil
		}
		xBytes, err := decodeBase64URL(k.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return nil, false, fmt.Errorf("jwk %q: invalid Ed25519 public key", k.Kid)
		}
		return ed25519.PublicKey(xBytes), true, nil

	default:
		return nil, false, nil
	}
}

func decodeBase64URL(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}
