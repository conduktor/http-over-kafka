package kafkaenv

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Environment variables for enterprise Kafka TLS and SASL connectivity.
const (
	TLSEnv                   = "HOK_KAFKA_TLS"
	TLSCAFileEnv             = "HOK_KAFKA_TLS_CA_FILE"
	TLSCertFileEnv           = "HOK_KAFKA_TLS_CERT_FILE"
	TLSKeyFileEnv            = "HOK_KAFKA_TLS_KEY_FILE"
	TLSInsecureSkipVerifyEnv = "HOK_KAFKA_TLS_INSECURE_SKIP_VERIFY"

	SASLMechanismEnv = "HOK_KAFKA_SASL_MECHANISM"
	SASLUserEnv      = "HOK_KAFKA_SASL_USER"
	SASLPassEnv      = "HOK_KAFKA_SASL_PASS"  //nolint:gosec // G101: environment variable name, not a credential
	SASLTokenEnv     = "HOK_KAFKA_SASL_TOKEN" //nolint:gosec // G101: environment variable name, not a credential

	OAuthTokenURLEnv     = "HOK_KAFKA_OAUTH_TOKEN_URL" //nolint:gosec // G101: environment variable name, not a credential
	OAuthClientIDEnv     = "HOK_KAFKA_OAUTH_CLIENT_ID"
	OAuthClientSecretEnv = "HOK_KAFKA_OAUTH_CLIENT_SECRET" //nolint:gosec // G101: environment variable name, not a credential
	OAuthScopesEnv       = "HOK_KAFKA_OAUTH_SCOPES"
)

// ValidateEnv checks that any configured HOK_KAFKA_* TLS or SASL environment
// variables are valid and that referenced certificate files can be loaded.
func ValidateEnv() error {
	_, err := SecurityOptsFromEnv()
	return err
}

// SecurityOptsFromEnv builds franz-go TLS and SASL client options from
// HOK_KAFKA_* environment variables. When none are set it returns (nil, nil).
func SecurityOptsFromEnv() ([]kgo.Opt, error) {
	tlsCfg, err := TLSConfigFromEnv()
	if err != nil {
		return nil, err
	}
	mech, err := SASLMechanismFromEnv()
	if err != nil {
		return nil, err
	}
	var opts []kgo.Opt
	if tlsCfg != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}
	if mech != nil {
		opts = append(opts, kgo.SASL(mech))
	}
	return opts, nil
}

var tlsCertReloadsTotal = telemetry.RegisterCounter(
	"hok_tls_cert_reloads_total",
	"Kafka mTLS client certificate hot-reload attempts partitioned by result (ok or error).",
)

type dynamicClientCert struct {
	certPath string
	keyPath  string
	minCheck time.Duration

	mu        sync.Mutex
	cert      tls.Certificate
	digest    [32]byte
	checkedAt time.Time
}

func newDynamicClientCert(certPath, keyPath string, minCheck time.Duration) (*dynamicClientCert, error) {
	cPath := filepath.Clean(certPath)
	kPath := filepath.Clean(keyPath)
	certBytes, err := os.ReadFile(cPath) //nolint:gosec // G703: operator-configured HOK_KAFKA_TLS_CERT_FILE
	if err != nil {
		return nil, err
	}
	keyBytes, err := os.ReadFile(kPath) //nolint:gosec // G703: operator-configured HOK_KAFKA_TLS_KEY_FILE
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		return nil, err
	}
	if minCheck < 0 {
		minCheck = 0
	}
	return &dynamicClientCert{
		certPath:  cPath,
		keyPath:   kPath,
		minCheck:  minCheck,
		cert:      pair,
		digest:    certPairDigest(certBytes, keyBytes),
		checkedAt: time.Now(),
	}, nil
}

func certPairDigest(certPEM, keyPEM []byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write(certPEM)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(keyPEM)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (d *dynamicClientCert) get(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now()
	if d.minCheck > 0 && now.Sub(d.checkedAt) < d.minCheck {
		c := d.cert
		return &c, nil
	}
	d.checkedAt = now

	certBytes, cerr := os.ReadFile(d.certPath)
	keyBytes, kerr := os.ReadFile(d.keyPath)
	if cerr != nil || kerr != nil {
		tlsCertReloadsTotal.Inc(telemetry.Labels{"result": "error"})
		slog.Warn("kafka mTLS certificate reload read failed; keeping cached certificate",
			"certErr", cerr, "keyErr", kerr)
		c := d.cert
		return &c, nil
	}
	sum := certPairDigest(certBytes, keyBytes)
	if sum == d.digest {
		c := d.cert
		return &c, nil
	}
	pair, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		tlsCertReloadsTotal.Inc(telemetry.Labels{"result": "error"})
		slog.Warn("kafka mTLS certificate reload parse failed; keeping cached certificate", "err", err)
		c := d.cert
		return &c, nil
	}
	d.cert = pair
	d.digest = sum
	tlsCertReloadsTotal.Inc(telemetry.Labels{"result": "ok"})
	slog.Info("kafka mTLS client certificate hot-reloaded", "certFile", d.certPath)
	c := d.cert
	return &c, nil
}

// TLSConfigFromEnv builds a *tls.Config from HOK_KAFKA_TLS* environment
// variables. It returns (nil, nil) when TLS is not enabled. TLS is enabled
// when HOK_KAFKA_TLS is true/1, or automatically when any HOK_KAFKA_TLS_*
// certificate/CA/skip-verify variable is configured. When client mTLS files
// are configured, rotated certificate/key files (e.g. Kubernetes cert-manager
// Secret mounts) are automatically hot-reloaded on new broker connections.
func TLSConfigFromEnv() (*tls.Config, error) {
	return TLSConfigFromEnvWithReloadInterval(time.Second)
}

// TLSConfigFromEnvWithReloadInterval behaves like TLSConfigFromEnv using
// certReloadMinCheck as the minimum interval between disk stat/read checks on
// client certificate handshakes (0 checks on every handshake).
func TLSConfigFromEnvWithReloadInterval(certReloadMinCheck time.Duration) (*tls.Config, error) {
	tlsRaw := strings.TrimSpace(os.Getenv(TLSEnv))
	caFile := strings.TrimSpace(os.Getenv(TLSCAFileEnv))
	certFile := strings.TrimSpace(os.Getenv(TLSCertFileEnv))
	keyFile := strings.TrimSpace(os.Getenv(TLSKeyFileEnv))
	skipRaw := strings.TrimSpace(os.Getenv(TLSInsecureSkipVerifyEnv))

	var skipVerify bool
	if skipRaw != "" {
		b, err := strconv.ParseBool(skipRaw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", TLSInsecureSkipVerifyEnv, err)
		}
		skipVerify = b
	}

	hasTLSProps := caFile != "" || certFile != "" || keyFile != "" || skipVerify
	var enabled bool
	if tlsRaw == "" {
		enabled = hasTLSProps
	} else {
		b, err := strconv.ParseBool(tlsRaw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", TLSEnv, err)
		}
		if !b && hasTLSProps {
			return nil, fmt.Errorf("%s is false while HOK_KAFKA_TLS_* properties are set", TLSEnv)
		}
		enabled = b
	}
	if !enabled {
		return nil, nil
	}

	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("both %s and %s must be set for client mTLS", TLSCertFileEnv, TLSKeyFileEnv)
	}

	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: skipVerify, //nolint:gosec // G402: explicit opt-in via HOK_KAFKA_TLS_INSECURE_SKIP_VERIFY
	}
	if certFile != "" {
		reloader, err := newDynamicClientCert(certFile, keyFile, certReloadMinCheck)
		if err != nil {
			return nil, fmt.Errorf("load client certificate (%s, %s): %w", TLSCertFileEnv, TLSKeyFileEnv, err)
		}
		cfg.Certificates = []tls.Certificate{reloader.cert}
		cfg.GetClientCertificate = reloader.get
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(filepath.Clean(caFile)) //nolint:gosec // G703: operator-configured HOK_KAFKA_TLS_CA_FILE path
		if err != nil {
			return nil, fmt.Errorf("%s: %w", TLSCAFileEnv, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("%s: no valid PEM certificates found", TLSCAFileEnv)
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// SASLMechanismFromEnv builds a franz-go sasl.Mechanism from HOK_KAFKA_SASL_*
// and HOK_KAFKA_OAUTH_* environment variables. Returns (nil, nil) when
// HOK_KAFKA_SASL_MECHANISM is unset.
func SASLMechanismFromEnv() (sasl.Mechanism, error) {
	mech := strings.ToUpper(strings.TrimSpace(os.Getenv(SASLMechanismEnv)))
	user := os.Getenv(SASLUserEnv)
	pass := os.Getenv(SASLPassEnv)
	token := strings.TrimSpace(os.Getenv(SASLTokenEnv))
	tokenURL := strings.TrimSpace(os.Getenv(OAuthTokenURLEnv))
	clientID := strings.TrimSpace(os.Getenv(OAuthClientIDEnv))
	clientSecret := os.Getenv(OAuthClientSecretEnv)
	scopes := strings.TrimSpace(os.Getenv(OAuthScopesEnv))

	switch mech {
	case "":
		if user != "" || pass != "" || token != "" || tokenURL != "" || clientID != "" || clientSecret != "" {
			return nil, fmt.Errorf("%s must be set when SASL or OAuth credentials are configured", SASLMechanismEnv)
		}
		return nil, nil
	case "PLAIN":
		if user == "" || pass == "" {
			return nil, fmt.Errorf("SASL PLAIN requires %s and %s", SASLUserEnv, SASLPassEnv)
		}
		return plain.Auth{User: user, Pass: pass}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		if user == "" || pass == "" {
			return nil, fmt.Errorf("SASL SCRAM-SHA-256 requires %s and %s", SASLUserEnv, SASLPassEnv)
		}
		return scram.Auth{User: user, Pass: pass}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		if user == "" || pass == "" {
			return nil, fmt.Errorf("SASL SCRAM-SHA-512 requires %s and %s", SASLUserEnv, SASLPassEnv)
		}
		return scram.Auth{User: user, Pass: pass}.AsSha512Mechanism(), nil
	case "OAUTHBEARER":
		if token != "" && tokenURL != "" {
			return nil, fmt.Errorf("SASL OAUTHBEARER: set either %s or %s, not both", SASLTokenEnv, OAuthTokenURLEnv)
		}
		if token != "" {
			return oauth.Auth{Token: token}.AsMechanism(), nil
		}
		if tokenURL == "" || clientID == "" || clientSecret == "" {
			return nil, fmt.Errorf("SASL OAUTHBEARER requires %s, or all of %s, %s and %s",
				SASLTokenEnv, OAuthTokenURLEnv, OAuthClientIDEnv, OAuthClientSecretEnv)
		}
		src, err := NewOAuthTokenSource(OAuthConfig{
			TokenURL:     tokenURL,
			ClientID:     clientID,
			ClientSecret: clientSecret,
			Scopes:       parseScopes(scopes),
		})
		if err != nil {
			return nil, err
		}
		return oauth.Oauth(func(ctx context.Context) (oauth.Auth, error) {
			tok, err := src.Token(ctx)
			if err != nil {
				return oauth.Auth{}, err
			}
			return oauth.Auth{Token: tok}, nil
		}), nil
	default:
		return nil, fmt.Errorf("%s %q: must be PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER", SASLMechanismEnv, mech)
	}
}

func parseScopes(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Fields(strings.ReplaceAll(s, ",", " "))
}

// OAuthConfig configures an OAuth 2.0 client_credentials token fetcher for
// SASL/OAUTHBEARER (OIDC IdPs, Conduktor Gateway, Confluent Cloud, MSK OIDC).
type OAuthConfig struct {
	TokenURL     string
	ClientID     string
	ClientSecret string
	Scopes       []string
	HTTPClient   *http.Client     // nil: 10s-timeout default client
	Now          func() time.Time // nil: time.Now
}

type oauthRefresh struct {
	done  chan struct{}
	token string
	err   error
}

// OAuthTokenSource fetches and caches OAuth 2.0 client_credentials tokens,
// refreshing automatically ahead of expiry. Safe for concurrent use across
// broker connections.
type OAuthTokenSource struct {
	cfg       OAuthConfig
	client    *http.Client
	now       func() time.Time
	mu        sync.Mutex
	token     string
	refreshAt time.Time
	inflight  *oauthRefresh
}

var defaultOAuthHTTPClient = &http.Client{Timeout: 10 * time.Second}

func NewOAuthTokenSource(cfg OAuthConfig) (*OAuthTokenSource, error) {
	u, err := url.Parse(cfg.TokenURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid OAuth token URL %q: want http(s)://host[/path]", cfg.TokenURL)
	}
	if cfg.ClientID == "" || cfg.ClientSecret == "" {
		return nil, errors.New("OAuth client_id and client_secret are required")
	}
	cl := cfg.HTTPClient
	if cl == nil {
		cl = defaultOAuthHTTPClient
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &OAuthTokenSource{cfg: cfg, client: cl, now: now}, nil
}

// Token returns a valid bearer token, reusing the cached token until shortly
// before its expiry and fetching a fresh one otherwise. Concurrent callers
// share a single in-flight HTTP refresh while honoring each caller's ctx.
func (s *OAuthTokenSource) Token(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	s.mu.Lock()
	now := s.now()
	if s.token != "" && now.Before(s.refreshAt) {
		tok := s.token
		s.mu.Unlock()
		return tok, nil
	}
	call := s.inflight
	if call == nil {
		call = &oauthRefresh{done: make(chan struct{})}
		s.inflight = call
		go s.refresh(call) //nolint:gosec // G118: shared singleflight OAuth refresh outlives individual caller ctx
	}
	s.mu.Unlock()

	select {
	case <-call.done:
		return call.token, call.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *OAuthTokenSource) refresh(call *oauthRefresh) {
	timeout := s.client.Timeout
	if timeout <= 0 {
		timeout = defaultOAuthHTTPClient.Timeout
	}
	reqCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	tok, ttl, err := s.fetchToken(reqCtx)
	now := s.now()

	s.mu.Lock()
	if err == nil {
		margin := min(30*time.Second, ttl/5)
		s.token = tok
		s.refreshAt = now.Add(ttl - margin)
	}
	call.token, call.err = tok, err
	s.inflight = nil
	close(call.done)
	s.mu.Unlock()
}

func (s *OAuthTokenSource) fetchToken(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if len(s.cfg.Scopes) > 0 {
		form.Set("scope", strings.Join(s.cfg.Scopes, " "))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, fmt.Errorf("oauth token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(s.cfg.ClientID, s.cfg.ClientSecret)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("oauth token fetch: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", 0, fmt.Errorf("oauth token read: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("oauth token endpoint returned HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", 0, fmt.Errorf("oauth token decode: %w", err)
	}
	if parsed.AccessToken == "" {
		return "", 0, errors.New("oauth token response missing access_token")
	}

	ttl := 60 * time.Second
	if parsed.ExpiresIn > 0 {
		ttl = time.Duration(parsed.ExpiresIn) * time.Second
	}
	return parsed.AccessToken, ttl, nil
}
