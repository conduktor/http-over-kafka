// Package tlsreload provides zero-downtime live-reloading server and client
// tls.Config builders for inbound HTTPS/mTLS and outbound upstream HTTPS/mTLS.
package tlsreload

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

const reloadCheckInterval = 1 * time.Second

// ServerOptions configures inbound HTTPS and optional client mTLS verification.
type ServerOptions struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string
}

// Enabled reports whether inbound TLS is configured.
func (o ServerOptions) Enabled() bool {
	return strings.TrimSpace(o.CertFile) != "" || strings.TrimSpace(o.KeyFile) != ""
}

// ServerOptionsFromEnv reads HOK_TLS_CERT_FILE, HOK_TLS_KEY_FILE, and HOK_TLS_CLIENT_CA_FILE.
func ServerOptionsFromEnv() ServerOptions {
	return ServerOptions{
		CertFile:     strings.TrimSpace(os.Getenv("HOK_TLS_CERT_FILE")),
		KeyFile:      strings.TrimSpace(os.Getenv("HOK_TLS_KEY_FILE")),
		ClientCAFile: strings.TrimSpace(os.Getenv("HOK_TLS_CLIENT_CA_FILE")),
	}
}

// ServerTLSFromEnv returns (nil, nil) when HOK_TLS_CERT_FILE and HOK_TLS_KEY_FILE
// are unset, or a live-reloading *tls.Config when configured.
func ServerTLSFromEnv() (*tls.Config, error) {
	opts := ServerOptionsFromEnv()
	if !opts.Enabled() {
		return nil, nil
	}
	return NewServerTLS(opts)
}

// NewServerTLS validates initial certificates on disk and returns a *tls.Config
// that hot-reloads rotated server keypairs and client CA bundles automatically.
func NewServerTLS(opts ServerOptions) (*tls.Config, error) {
	certPath := strings.TrimSpace(opts.CertFile)
	keyPath := strings.TrimSpace(opts.KeyFile)
	caPath := strings.TrimSpace(opts.ClientCAFile)
	if certPath == "" || keyPath == "" {
		return nil, errors.New("tlsreload: both HOK_TLS_CERT_FILE and HOK_TLS_KEY_FILE are required when TLS is enabled")
	}

	kp, err := newKeyPairReloader(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("tlsreload: load server certificate: %w", err)
	}

	base := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return kp.get() },
	}
	if caPath == "" {
		return base, nil
	}

	caReloader, err := newCAPoolReloader(caPath, false)
	if err != nil {
		return nil, fmt.Errorf("tlsreload: load client CA %q: %w", caPath, err)
	}
	pool, err := caReloader.get()
	if err != nil {
		return nil, err
	}
	base.ClientAuth = tls.RequireAndVerifyClientCert
	base.ClientCAs = pool
	base.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		curPool, lerr := caReloader.get()
		if lerr != nil {
			return nil, lerr
		}
		clone := base.Clone()
		clone.GetConfigForClient = nil
		clone.ClientCAs = curPool
		return clone, nil
	}
	return base, nil
}

// ClientOptions configures outbound HTTPS trust and optional mTLS client authentication.
type ClientOptions struct {
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
}

// Enabled reports whether any custom outbound upstream TLS option is set.
func (o ClientOptions) Enabled() bool {
	return strings.TrimSpace(o.CAFile) != "" ||
		strings.TrimSpace(o.CertFile) != "" ||
		strings.TrimSpace(o.KeyFile) != "" ||
		strings.TrimSpace(o.ServerName) != ""
}

// UpstreamClientOptionsFromEnv reads HOK_UPSTREAM_TLS_* environment variables.
func UpstreamClientOptionsFromEnv() ClientOptions {
	return ClientOptions{
		CAFile:     strings.TrimSpace(os.Getenv("HOK_UPSTREAM_TLS_CA_FILE")),
		CertFile:   strings.TrimSpace(os.Getenv("HOK_UPSTREAM_TLS_CERT_FILE")),
		KeyFile:    strings.TrimSpace(os.Getenv("HOK_UPSTREAM_TLS_KEY_FILE")),
		ServerName: strings.TrimSpace(os.Getenv("HOK_UPSTREAM_TLS_SERVER_NAME")),
	}
}

// UpstreamClientTLSFromEnv returns (nil, nil) when no HOK_UPSTREAM_TLS_* variables
// are set, or a live-reloading *tls.Config for outbound upstream HTTP transports.
func UpstreamClientTLSFromEnv() (*tls.Config, error) {
	opts := UpstreamClientOptionsFromEnv()
	if !opts.Enabled() {
		return nil, nil
	}
	return NewClientTLS(opts)
}

// NewClientTLS validates any configured CA and client mTLS files on disk and
// constructs an outbound *tls.Config with live client certificate hot-reload.
func NewClientTLS(opts ClientOptions) (*tls.Config, error) {
	caPath := strings.TrimSpace(opts.CAFile)
	certPath := strings.TrimSpace(opts.CertFile)
	keyPath := strings.TrimSpace(opts.KeyFile)
	if (certPath == "") != (keyPath == "") {
		return nil, errors.New("tlsreload: both HOK_UPSTREAM_TLS_CERT_FILE and HOK_UPSTREAM_TLS_KEY_FILE must be set together for mTLS")
	}

	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: strings.TrimSpace(opts.ServerName),
	}

	if caPath != "" {
		caReloader, err := newCAPoolReloader(caPath, true)
		if err != nil {
			return nil, fmt.Errorf("tlsreload: load upstream CA %q: %w", caPath, err)
		}
		pool, err := caReloader.get()
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}

	if certPath != "" {
		kp, err := newKeyPairReloader(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("tlsreload: load upstream client mTLS cert: %w", err)
		}
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return kp.get()
		}
	}
	return cfg, nil
}

type fileStamp struct {
	modNano int64
	size    int64
}

func statStamp(path string) (fileStamp, error) {
	st, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	return fileStamp{modNano: st.ModTime().UnixNano(), size: st.Size()}, nil
}

type keyPairReloader struct {
	certFile string
	keyFile  string

	mu          sync.Mutex
	cert        *tls.Certificate
	certStamp   fileStamp
	keyStamp    fileStamp
	lastChecked time.Time
}

func newKeyPairReloader(certFile, keyFile string) (*keyPairReloader, error) {
	r := &keyPairReloader{certFile: certFile, keyFile: keyFile}
	if err := r.reloadLocked(time.Now()); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *keyPairReloader) get() (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	if now.Sub(r.lastChecked) < reloadCheckInterval && r.cert != nil {
		return r.cert, nil
	}
	r.lastChecked = now

	cs, err1 := statStamp(r.certFile)
	ks, err2 := statStamp(r.keyFile)
	if err1 != nil || err2 != nil {
		// Keep serving last-known-good certificate during atomic symlink swaps.
		if r.cert != nil {
			return r.cert, nil
		}
		return nil, errors.Join(err1, err2)
	}
	if cs == r.certStamp && ks == r.keyStamp && r.cert != nil {
		return r.cert, nil
	}
	if err := r.reloadLocked(now); err != nil {
		if r.cert != nil {
			return r.cert, nil
		}
		return nil, err
	}
	return r.cert, nil
}

func (r *keyPairReloader) reloadLocked(now time.Time) error {
	cs, err := statStamp(r.certFile)
	if err != nil {
		return err
	}
	ks, err := statStamp(r.keyFile)
	if err != nil {
		return err
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return err
	}
	if len(pair.Certificate) > 0 && pair.Leaf == nil {
		if leaf, lerr := x509.ParseCertificate(pair.Certificate[0]); lerr == nil {
			pair.Leaf = leaf
		}
	}
	r.cert = &pair
	r.certStamp = cs
	r.keyStamp = ks
	r.lastChecked = now
	return nil
}

type caPoolReloader struct {
	caFile        string
	includeSystem bool

	mu          sync.Mutex
	pool        *x509.CertPool
	stamp       fileStamp
	lastChecked time.Time
}

func newCAPoolReloader(caFile string, includeSystem bool) (*caPoolReloader, error) {
	r := &caPoolReloader{caFile: caFile, includeSystem: includeSystem}
	if err := r.reloadLocked(time.Now()); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *caPoolReloader) get() (*x509.CertPool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	if now.Sub(r.lastChecked) < reloadCheckInterval && r.pool != nil {
		return r.pool, nil
	}
	r.lastChecked = now

	st, err := statStamp(r.caFile)
	if err != nil {
		if r.pool != nil {
			return r.pool, nil
		}
		return nil, err
	}
	if st == r.stamp && r.pool != nil {
		return r.pool, nil
	}
	if err := r.reloadLocked(now); err != nil {
		if r.pool != nil {
			return r.pool, nil
		}
		return nil, err
	}
	return r.pool, nil
}

func (r *caPoolReloader) reloadLocked(now time.Time) error {
	st, err := statStamp(r.caFile)
	if err != nil {
		return err
	}
	pemBytes, err := os.ReadFile(r.caFile)
	if err != nil {
		return err
	}
	var pool *x509.CertPool
	if r.includeSystem {
		pool, _ = x509.SystemCertPool()
	}
	if pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pemBytes) {
		return fmt.Errorf("no valid PEM certificates in %q", r.caFile)
	}
	r.pool = pool
	r.stamp = st
	r.lastChecked = now
	return nil
}
