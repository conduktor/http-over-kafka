package tlsreload_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/tlsreload"
)

func generateCA(t *testing.T, cn string) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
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

func issueCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, serial int64, isClient bool) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	eku := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if isClient {
		eku = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  eku,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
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

func TestEndToEndZeroTrustMTLSAndLiveCertificateHotReload(t *testing.T) {
	dir := t.TempDir()
	srvCA, srvCAKey, srvCAPEM := generateCA(t, "hok-server-ca")
	cliCA, cliCAKey, cliCAPEM := generateCA(t, "hok-client-ca")

	srvCAPath := filepath.Join(dir, "server-ca.pem")
	cliCAPath := filepath.Join(dir, "client-ca.pem")
	srvCertPath := filepath.Join(dir, "server.crt")
	srvKeyPath := filepath.Join(dir, "server.key")
	cliCertPath := filepath.Join(dir, "client.crt")
	cliKeyPath := filepath.Join(dir, "client.key")

	_ = os.WriteFile(srvCAPath, srvCAPEM, 0o600)
	_ = os.WriteFile(cliCAPath, cliCAPEM, 0o600)

	srvCert1, srvKey1 := issueCert(t, srvCA, srvCAKey, "hok-srv-v1", 101, false)
	_ = os.WriteFile(srvCertPath, srvCert1, 0o600)
	_ = os.WriteFile(srvKeyPath, srvKey1, 0o600)

	cliCert1, cliKey1 := issueCert(t, cliCA, cliCAKey, "hok-client-v1", 201, true)
	_ = os.WriteFile(cliCertPath, cliCert1, 0o600)
	_ = os.WriteFile(cliKeyPath, cliKey1, 0o600)

	srvTLS, err := tlsreload.NewServerTLS(tlsreload.ServerOptions{
		CertFile:     srvCertPath,
		KeyFile:      srvKeyPath,
		ClientCAFile: cliCAPath,
	})
	if err != nil {
		t.Fatalf("NewServerTLS: %v", err)
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cn := ""
			if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
				cn = r.TLS.PeerCertificates[0].Subject.CommonName
			}
			_, _ = w.Write([]byte(cn))
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	// 1. Client WITHOUT client mTLS cert MUST be rejected by mTLS server!
	unauthTLS, err := tlsreload.NewClientTLS(tlsreload.ClientOptions{CAFile: srvCAPath})
	if err != nil {
		t.Fatalf("NewClientTLS(unauth): %v", err)
	}
	unauthClient := &http.Client{Transport: &http.Transport{TLSClientConfig: unauthTLS, DisableKeepAlives: true}}
	if resp, derr := unauthClient.Get("https://" + ln.Addr().String()); derr == nil {
		_ = resp.Body.Close()
		t.Fatal("expected unauthenticated client without mTLS cert to fail handshake")
	}

	// 2. Client WITH mTLS cert succeeds and sees server cert v1 + client CN "hok-client-v1"!
	mtlsCfg, err := tlsreload.NewClientTLS(tlsreload.ClientOptions{
		CAFile:   srvCAPath,
		CertFile: cliCertPath,
		KeyFile:  cliKeyPath,
	})
	if err != nil {
		t.Fatalf("NewClientTLS(mtls): %v", err)
	}
	mtlsClient := &http.Client{Transport: &http.Transport{TLSClientConfig: mtlsCfg, DisableKeepAlives: true}}

	callOnce := func() (peerServerCN, echoedClientCN string) {
		resp, derr := mtlsClient.Get("https://" + ln.Addr().String())
		if derr != nil {
			t.Fatalf("mTLS GET failed: %v", derr)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
			peerServerCN = resp.TLS.PeerCertificates[0].Subject.CommonName
		}
		return peerServerCN, string(b)
	}

	srvCN1, cliCN1 := callOnce()
	if srvCN1 != "hok-srv-v1" || cliCN1 != "hok-client-v1" {
		t.Fatalf("initial mTLS mismatch: srv=%q cli=%q", srvCN1, cliCN1)
	}

	// 3. Rotate BOTH server cert AND client cert on disk without restarting server or client!
	time.Sleep(1100 * time.Millisecond)
	srvCert2, srvKey2 := issueCert(t, srvCA, srvCAKey, "hok-srv-v2", 102, false)
	_ = os.WriteFile(srvCertPath, srvCert2, 0o600)
	_ = os.WriteFile(srvKeyPath, srvKey2, 0o600)

	cliCert2, cliKey2 := issueCert(t, cliCA, cliCAKey, "hok-client-v2", 202, true)
	_ = os.WriteFile(cliCertPath, cliCert2, 0o600)
	_ = os.WriteFile(cliKeyPath, cliKey2, 0o600)

	// Bump mtime explicitly to guarantee filesystem granularity change across OSes.
	future := time.Now().Add(5 * time.Second)
	_ = os.Chtimes(srvCertPath, future, future)
	_ = os.Chtimes(srvKeyPath, future, future)
	_ = os.Chtimes(cliCertPath, future, future)
	_ = os.Chtimes(cliKeyPath, future, future)

	srvCN2, cliCN2 := callOnce()
	if srvCN2 != "hok-srv-v2" || cliCN2 != "hok-client-v2" {
		t.Fatalf("expected live hot-reloaded certs v2 without restart, got srv=%q cli=%q", srvCN2, cliCN2)
	}
}
