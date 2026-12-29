package kafkaenv_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDefaultPlaintextEnv(t *testing.T) {
	t.Setenv(kafkaenv.BrokersEnv, "broker-1:9092, broker-2:9092")
	brokers, err := kafkaenv.BrokersFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(brokers, []string{"broker-1:9092", "broker-2:9092"}) {
		t.Fatalf("brokers: %v", brokers)
	}
	tlsCfg, err := kafkaenv.TLSConfigFromEnv()
	if err != nil || tlsCfg != nil {
		t.Fatalf("want no TLS by default, got %v, %v", tlsCfg, err)
	}
	mech, err := kafkaenv.SASLMechanismFromEnv()
	if err != nil || mech != nil {
		t.Fatalf("want no SASL by default, got %v, %v", mech, err)
	}
	sec, err := kafkaenv.SecurityOptsFromEnv()
	if err != nil || len(sec) != 0 {
		t.Fatalf("want empty security opts, got %v, %v", sec, err)
	}
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(brokers)...)
	if err != nil {
		t.Fatal(err)
	}
	cl.Close()
}

func TestTLSConfigAndMutualTLSHandshake(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey, caPEM := generateCA(t)
	caPath := writeTempFile(t, dir, "ca.pem", caPEM)

	srvCertPEM, srvKeyPEM := generateLeafCert(t, caCert, caKey, "kafka-broker", []net.IP{net.ParseIP("127.0.0.1")}, false)
	clientCertPEM, clientKeyPEM := generateLeafCert(t, caCert, caKey, "hok-gateway-client", nil, true)
	clientCertPath := writeTempFile(t, dir, "client.crt", clientCertPEM)
	clientKeyPath := writeTempFile(t, dir, "client.key", clientKeyPEM)

	// Setting CA + client cert auto-enables TLS even without HOK_KAFKA_TLS=true.
	t.Setenv(kafkaenv.TLSCAFileEnv, caPath)
	t.Setenv(kafkaenv.TLSCertFileEnv, clientCertPath)
	t.Setenv(kafkaenv.TLSKeyFileEnv, clientKeyPath)

	clientTLS, err := kafkaenv.TLSConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if clientTLS == nil || clientTLS.RootCAs == nil || len(clientTLS.Certificates) != 1 || clientTLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("unexpected TLS config: %+v", clientTLS)
	}

	// Verify real mTLS handshake against an ephemeral TLS listener requiring client auth.
	srvCert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientPool := x509.NewCertPool()
	clientPool.AddCert(caCert)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    clientPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	peerCN := make(chan string, 1)
	srvErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			srvErr <- err
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		if err := tc.Handshake(); err != nil {
			srvErr <- err
			return
		}
		peerCN <- tc.ConnectionState().PeerCertificates[0].Subject.CommonName
	}()

	conn, err := tls.Dial("tcp", ln.Addr().String(), clientTLS)
	if err != nil {
		t.Fatalf("mTLS client dial failed: %v", err)
	}
	conn.Close()

	select {
	case err := <-srvErr:
		t.Fatalf("mTLS server handshake failed: %v", err)
	case cn := <-peerCN:
		if cn != "hok-gateway-client" {
			t.Fatalf("peer CN %q, want hok-gateway-client", cn)
		}
	}

	// Verify kgo.NewClient accepts ClientOptsFromEnv with TLS enabled.
	opts, err := kafkaenv.ClientOptsFromEnv([]string{ln.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	cl.Close()
}

func TestTLSConfigValidationErrors(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey, caPEM := generateCA(t)
	caPath := writeTempFile(t, dir, "ca.pem", caPEM)
	certPEM, _ := generateLeafCert(t, caCert, caKey, "client-a", nil, true)
	_, otherKeyPEM := generateLeafCert(t, caCert, caKey, "client-b", nil, true)
	certPath := writeTempFile(t, dir, "cert.pem", certPEM)
	wrongKeyPath := writeTempFile(t, dir, "wrong.key", otherKeyPEM)
	badCAPath := writeTempFile(t, dir, "bad-ca.pem", []byte("not a pem certificate"))

	t.Run("explicit TLS=1 and skip verify", func(t *testing.T) {
		t.Setenv(kafkaenv.TLSEnv, "1")
		t.Setenv(kafkaenv.TLSInsecureSkipVerifyEnv, "true")
		cfg, err := kafkaenv.TLSConfigFromEnv()
		if err != nil || cfg == nil || !cfg.InsecureSkipVerify {
			t.Fatalf("got cfg=%+v, err=%v", cfg, err)
		}
	})

	cases := map[string]map[string]string{
		"invalid HOK_KAFKA_TLS":           {kafkaenv.TLSEnv: "notabool"},
		"invalid INSECURE_SKIP_VERIFY":    {kafkaenv.TLSInsecureSkipVerifyEnv: "nah"},
		"TLS=false with CA file":          {kafkaenv.TLSEnv: "false", kafkaenv.TLSCAFileEnv: caPath},
		"cert without key":                {kafkaenv.TLSCertFileEnv: certPath},
		"key without cert":                {kafkaenv.TLSKeyFileEnv: wrongKeyPath},
		"mismatched cert and key":         {kafkaenv.TLSCertFileEnv: certPath, kafkaenv.TLSKeyFileEnv: wrongKeyPath},
		"nonexistent CA file":             {kafkaenv.TLSCAFileEnv: filepath.Join(dir, "missing.pem")},
		"CA file with no PEM certificate": {kafkaenv.TLSCAFileEnv: badCAPath},
	}
	for name, env := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(kafkaenv.BrokersEnv, "localhost:9092")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := kafkaenv.BrokersFromEnv(); err == nil {
				t.Fatalf("%s: expected error from BrokersFromEnv", name)
			}
		})
	}
}

func TestSASLMechanismsAndValidation(t *testing.T) {
	valid := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "plain",
			env:  map[string]string{kafkaenv.SASLMechanismEnv: "plain", kafkaenv.SASLUserEnv: "alice", kafkaenv.SASLPassEnv: "s3cr3t"},
			want: "PLAIN",
		},
		{
			name: "scram-sha-256",
			env:  map[string]string{kafkaenv.SASLMechanismEnv: "SCRAM-SHA-256", kafkaenv.SASLUserEnv: "alice", kafkaenv.SASLPassEnv: "s3cr3t"},
			want: "SCRAM-SHA-256",
		},
		{
			name: "scram-sha-512",
			env:  map[string]string{kafkaenv.SASLMechanismEnv: "SCRAM-SHA-512", kafkaenv.SASLUserEnv: "alice", kafkaenv.SASLPassEnv: "s3cr3t"},
			want: "SCRAM-SHA-512",
		},
		{
			name: "oauthbearer static token",
			env:  map[string]string{kafkaenv.SASLMechanismEnv: "OAUTHBEARER", kafkaenv.SASLTokenEnv: "eyJhbGciOiJub25lIn0.e30."},
			want: "OAUTHBEARER",
		},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(kafkaenv.BrokersEnv, "localhost:9092")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			mech, err := kafkaenv.SASLMechanismFromEnv()
			if err != nil || mech == nil || mech.Name() != tc.want {
				t.Fatalf("mech=%v err=%v, want %s", mech, err, tc.want)
			}
			brokers, err := kafkaenv.BrokersFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			cl, err := kgo.NewClient(kafkaenv.ClientOpts(brokers)...)
			if err != nil {
				t.Fatal(err)
			}
			cl.Close()
		})
	}

	invalid := map[string]map[string]string{
		"credentials without mechanism":     {kafkaenv.SASLUserEnv: "alice", kafkaenv.SASLPassEnv: "pw"},
		"unknown mechanism":                 {kafkaenv.SASLMechanismEnv: "GSSAPI"},
		"plain missing password":            {kafkaenv.SASLMechanismEnv: "PLAIN", kafkaenv.SASLUserEnv: "alice"},
		"scram-256 missing user":            {kafkaenv.SASLMechanismEnv: "SCRAM-SHA-256", kafkaenv.SASLPassEnv: "pw"},
		"scram-512 missing pass":            {kafkaenv.SASLMechanismEnv: "SCRAM-SHA-512", kafkaenv.SASLUserEnv: "alice"},
		"oauthbearer without token or url":  {kafkaenv.SASLMechanismEnv: "OAUTHBEARER"},
		"oauthbearer both static and oauth": {kafkaenv.SASLMechanismEnv: "OAUTHBEARER", kafkaenv.SASLTokenEnv: "tok", kafkaenv.OAuthTokenURLEnv: "https://idp/token"},
		"oauthbearer missing client secret": {kafkaenv.SASLMechanismEnv: "OAUTHBEARER", kafkaenv.OAuthTokenURLEnv: "https://idp/token", kafkaenv.OAuthClientIDEnv: "cid"},
		"oauthbearer bad token URL":         {kafkaenv.SASLMechanismEnv: "OAUTHBEARER", kafkaenv.OAuthTokenURLEnv: "://bad", kafkaenv.OAuthClientIDEnv: "cid", kafkaenv.OAuthClientSecretEnv: "sec"},
	}
	for name, env := range invalid {
		t.Run(name, func(t *testing.T) {
			t.Setenv(kafkaenv.BrokersEnv, "localhost:9092")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := kafkaenv.BrokersFromEnv(); err == nil {
				t.Fatalf("%s: expected validation error", name)
			}
		})
	}

	t.Run("ClientOpts panics closed on invalid security env", func(t *testing.T) {
		t.Setenv(kafkaenv.SASLMechanismEnv, "INVALID-MECH")
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("ClientOpts must panic rather than silently drop invalid security env")
			}
		}()
		_ = kafkaenv.ClientOpts([]string{"localhost:9092"})
	})
}

func TestOAuthTokenSourceCachingRefreshAndErrors(t *testing.T) {
	var calls atomic.Int32
	var statusCode atomic.Int32
	statusCode.Store(http.StatusOK)

	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != http.MethodPost {
			t.Errorf("method %s, want POST", r.Method)
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "kafka-client" || pass != "super-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("scope") != "kafka.produce kafka.consume" {
			http.Error(w, "bad form: "+r.Form.Encode(), http.StatusBadRequest)
			return
		}
		if code := int(statusCode.Load()); code != http.StatusOK {
			http.Error(w, "idp outage", code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("access-tok-%d", n),
			"token_type":   "Bearer",
			"expires_in":   300, // 5m TTL -> 30s margin -> refreshes at +270s
		})
	}))
	defer idp.Close()

	var mu sync.Mutex
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	src, err := kafkaenv.NewOAuthTokenSource(kafkaenv.OAuthConfig{
		TokenURL:     idp.URL,
		ClientID:     "kafka-client",
		ClientSecret: "super-secret",
		Scopes:       []string{"kafka.produce", "kafka.consume"},
		HTTPClient:   idp.Client(),
		Now:          func() time.Time { mu.Lock(); defer mu.Unlock(); return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Concurrent initial fetches serialize and hit the IdP only once.
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := src.Token(context.Background())
			if err != nil || tok != "access-tok-1" {
				t.Errorf("got tok=%q err=%v", tok, err)
			}
		}()
	}
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("IdP calls = %d, want 1", got)
	}

	// Still cached at +4m (240s < 270s refresh threshold).
	mu.Lock()
	now = now.Add(4 * time.Minute)
	mu.Unlock()
	tok, err := src.Token(context.Background())
	if err != nil || tok != "access-tok-1" || calls.Load() != 1 {
		t.Fatalf("expected cached token, got tok=%q err=%v calls=%d", tok, err, calls.Load())
	}

	// Within 30s expiry margin (+4m35s >= 270s): refreshes automatically.
	mu.Lock()
	now = now.Add(35 * time.Second)
	mu.Unlock()
	tok, err = src.Token(context.Background())
	if err != nil || tok != "access-tok-2" || calls.Load() != 2 {
		t.Fatalf("expected refreshed token access-tok-2, got tok=%q err=%v calls=%d", tok, err, calls.Load())
	}

	// Expired again while IdP returns 503: surfaces clean error.
	mu.Lock()
	now = now.Add(5 * time.Minute)
	mu.Unlock()
	statusCode.Store(http.StatusServiceUnavailable)
	if _, err := src.Token(context.Background()); err == nil {
		t.Fatal("expected error when IdP returns 503")
	}

	// End-to-end env wiring for OAUTHBEARER dynamic OAuth2.
	statusCode.Store(http.StatusOK)
	t.Setenv(kafkaenv.SASLMechanismEnv, "OAUTHBEARER")
	t.Setenv(kafkaenv.OAuthTokenURLEnv, idp.URL)
	t.Setenv(kafkaenv.OAuthClientIDEnv, "kafka-client")
	t.Setenv(kafkaenv.OAuthClientSecretEnv, "super-secret")
	t.Setenv(kafkaenv.OAuthScopesEnv, "kafka.produce, kafka.consume")
	mech, err := kafkaenv.SASLMechanismFromEnv()
	if err != nil || mech == nil || mech.Name() != "OAUTHBEARER" {
		t.Fatalf("mech=%v err=%v", mech, err)
	}
}

func generateCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "hok-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func generateLeafCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, ips []net.IP, clientAuth bool) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	eku := x509.ExtKeyUsageServerAuth
	if clientAuth {
		eku = x509.ExtKeyUsageClientAuth
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func writeTempFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDynamicClientCertHotReload(t *testing.T) {
	caCert, caKey, caPEM := generateCA(t)
	srvCertPEM, srvKeyPEM := generateLeafCert(t, caCert, caKey, "127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")}, false)
	v1CertPEM, v1KeyPEM := generateLeafCert(t, caCert, caKey, "hok-bridge-v1", nil, true)
	v2CertPEM, v2KeyPEM := generateLeafCert(t, caCert, caKey, "hok-bridge-v2", nil, true)

	dir := t.TempDir()
	caPath := writeTempFile(t, dir, "ca.crt", caPEM)
	v1Dir := filepath.Join(dir, "..v1")
	v2Dir := filepath.Join(dir, "..v2")
	for _, d := range []string{v1Dir, v2Dir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeTempFile(t, v1Dir, "tls.crt", v1CertPEM)
	writeTempFile(t, v1Dir, "tls.key", v1KeyPEM)
	writeTempFile(t, v2Dir, "tls.crt", v2CertPEM)
	writeTempFile(t, v2Dir, "tls.key", v2KeyPEM)

	dataLink := filepath.Join(dir, "..data")
	if err := os.Symlink("..v1", dataLink); err != nil {
		t.Fatal(err)
	}
	certLink := filepath.Join(dir, "tls.crt")
	keyLink := filepath.Join(dir, "tls.key")
	if err := os.Symlink(filepath.Join("..data", "tls.crt"), certLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..data", "tls.key"), keyLink); err != nil {
		t.Fatal(err)
	}

	t.Setenv(kafkaenv.TLSCAFileEnv, caPath)
	t.Setenv(kafkaenv.TLSCertFileEnv, certLink)
	t.Setenv(kafkaenv.TLSKeyFileEnv, keyLink)

	clientTLS, err := kafkaenv.TLSConfigFromEnvWithReloadInterval(0)
	if err != nil {
		t.Fatal(err)
	}

	srvCert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientPool := x509.NewCertPool()
	clientPool.AddCert(caCert)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    clientPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	handshakePeerCN := func() string {
		t.Helper()
		peerCh := make(chan string, 1)
		errCh := make(chan error, 1)
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			tc := conn.(*tls.Conn)
			if err := tc.Handshake(); err != nil {
				errCh <- err
				return
			}
			peerCh <- tc.ConnectionState().PeerCertificates[0].Subject.CommonName
		}()
		cfg := clientTLS.Clone()
		cfg.ServerName = "127.0.0.1"
		c, err := tls.Dial("tcp", ln.Addr().String(), cfg)
		if err != nil {
			t.Fatalf("tls.Dial: %v", err)
		}
		_ = c.Close()
		select {
		case cn := <-peerCh:
			return cn
		case err := <-errCh:
			t.Fatalf("server handshake: %v", err)
			return ""
		}
	}

	if got := handshakePeerCN(); got != "hok-bridge-v1" {
		t.Fatalf("initial CN = %q, want hok-bridge-v1", got)
	}

	// Simulate cert-manager atomic Secret symlink rotation ..data -> ..v2.
	tmpLink := filepath.Join(dir, "..data_tmp")
	if err := os.Symlink("..v2", tmpLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpLink, dataLink); err != nil {
		t.Fatal(err)
	}
	if got := handshakePeerCN(); got != "hok-bridge-v2" {
		t.Fatalf("rotated CN = %q, want hok-bridge-v2", got)
	}

	// Corrupt the key file on disk: dynamicClientCert must fail-safe to cached v2!
	if err := os.WriteFile(filepath.Join(v2Dir, "tls.key"), []byte("corrupt-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := handshakePeerCN(); got != "hok-bridge-v2" {
		t.Fatalf("fallback CN after corrupt write = %q, want cached hok-bridge-v2", got)
	}
}
