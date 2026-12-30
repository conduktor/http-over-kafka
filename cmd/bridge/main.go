// Command bridge is the provider side of one service: it consumes the
// service's commands from Kafka and calls the real service over plain HTTP.
// Run several for availability; they share the work through a consumer group.
//
// Environment:
//
//	KAFKA_BROKERS             broker list
//	HOK_TRUSTED_GATEWAY_KEYS   gateway public keys: verify commands
//	HOK_BRIDGE_SIGNING_KEY     bridge private key: signs responses, results and its dedup state (D10)
//	HOK_SERVICE                service name, e.g. payments
//	HOK_UPSTREAM               the service's base URL, e.g. http://payments:8082
//	HOK_UPSTREAM_CREDENTIALS   service.scheme=value,...: the service's own credential when its
//	                          contract requires one for mutations (D12); checked at startup
//	HOK_SPEC_DIR               optional: <dir>/<name>.openapi.yaml; else the embedded demo specs
//	HOK_DEFAULT_MODE           optional: sync|observe|async default mode when x-conduktor-mode is unset
//	HOK_BRIDGE_INSTANCE        instance id for logs (default: hostname)
//	HOK_UPSTREAM_TIMEOUT       one call to the service; past it the outcome is unknown (default 15s)
//	HOK_IDEMPOTENCY_RETENTION  how long a keyed outcome stays replayable (default 24h)
//	HOK_SESSION_TIMEOUT        how long a dead bridge's partitions stay frozen (default 10s)
//	HOK_STATE_DIR              optional: local directory for disk-backed dedup store & checkpoints
//	HOK_ADMIN_ADDR             optional: /healthz, /readyz and /metrics listen address (e.g. :9081)
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/tlsreload"
)

var embeddedSpecs = map[string][]byte{"orders": api.Orders, "payments": api.Payments}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	logger, err := telemetry.LoggerFromEnv()
	if err != nil {
		return err
	}
	cfg, specPath, loadOpts, watchInterval, err := config(logger)
	if err != nil {
		return err
	}
	b, err := bridge.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	startSpecWatch := func(wctx context.Context) {
		if specPath == "" {
			return
		}
		hupCh := make(chan os.Signal, 1)
		signal.Notify(hupCh, syscall.SIGHUP)
		go func() {
			defer signal.Stop(hupCh)
			apispec.WatchFiles(wctx, apispec.WatchConfig{
				Files:       map[string]string{cfg.Service: specPath},
				LoadOptions: loadOpts,
				Interval:    watchInterval,
				SignalCh:    hupCh,
				Logger:      logger,
				Apply: func(_ string, newSpec *apispec.Service, _ []byte) error {
					return b.UpdateSpec(wctx, newSpec)
				},
			})
		}()
	}

	adminAddr := os.Getenv("HOK_ADMIN_ADDR")
	if adminAddr == "" {
		startSpecWatch(ctx)
		return b.Run(ctx)
	}

	runCtx, stopRun := context.WithCancel(context.Background())
	defer stopRun()
	startSpecWatch(runCtx)
	runErr := make(chan error, 1)
	go func() { runErr <- b.Run(runCtx) }()

	admin := &http.Server{
		Addr:              adminAddr,
		Handler:           adminHandler(b),
		ReadHeaderTimeout: 5 * time.Second,
	}
	adminErr := make(chan error, 1)
	go func() { adminErr <- admin.ListenAndServe() }()
	logger.Info("bridge admin listening", "admin", adminAddr, "service", cfg.Service, "instance", cfg.Instance)

	select {
	case <-ctx.Done():
	case err := <-adminErr:
		stopRun()
		rerr := <-runErr
		return errors.Join(err, rerr)
	case err := <-runErr:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Shutdown(shutdownCtx)
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	aerr := admin.Shutdown(shutdownCtx)
	stopRun()
	rerr := <-runErr
	return errors.Join(aerr, rerr)
}

func adminHandler(b *bridge.Bridge) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !b.Ready() {
			http.Error(w, "bridge not ready", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "ready, %d partitions assigned, %d dedup entries, %d replays, %d dropped\n",
			b.AssignedPartitions(), b.DedupEntries(), b.Replays(), b.Dropped())
	})
	metrics := b.MetricsHandler()
	mux.Handle("GET /metrics", metrics)
	mux.Handle("HEAD /metrics", metrics)
	return mux
}

func config(logger *slog.Logger) (bridge.Config, string, apispec.LoadOptions, time.Duration, error) {
	var errs []error
	need := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is not set", k))
		}
		return v
	}
	dur := func(k string, def time.Duration) time.Duration {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", k, err))
		}
		return d
	}
	brokers, err := kafkaenv.BrokersFromEnv()
	errs = append(errs, err)
	keys, err := identity.TrustedKeysFromEnv(identity.RoleGateway)
	errs = append(errs, err)
	signer, err := identity.SignerFromEnv(identity.RoleBridge)
	errs = append(errs, err)
	instance := os.Getenv("HOK_BRIDGE_INSTANCE")
	if instance == "" {
		instance, _ = os.Hostname()
	}
	var loadOpts apispec.LoadOptions
	if v := strings.TrimSpace(os.Getenv("HOK_DEFAULT_MODE")); v != "" {
		dm, dmErr := apispec.ParseMode(v)
		if dmErr != nil {
			errs = append(errs, fmt.Errorf("HOK_DEFAULT_MODE: %w", dmErr))
		} else {
			loadOpts.DefaultMode = dm
		}
	}
	if pol, polErr := apispec.PolicyFromEnv(); polErr != nil {
		errs = append(errs, polErr)
	} else {
		loadOpts.DefaultPolicy = pol
	}
	watchInterval, err := apispec.WatchIntervalFromEnv()
	errs = append(errs, err)
	name := need("HOK_SERVICE")
	var (
		spec     *apispec.Service
		specPath string
	)
	if name != "" {
		if dir := os.Getenv("HOK_SPEC_DIR"); dir != "" {
			specPath = filepath.Join(dir, name+".openapi.yaml")
			spec, err = apispec.LoadFileWithOptions(name, specPath, loadOpts)
		} else if data, ok := embeddedSpecs[name]; ok {
			spec, err = apispec.LoadWithOptions(name, data, loadOpts)
		} else {
			err = fmt.Errorf("no embedded spec for %q; set HOK_SPEC_DIR", name)
		}
		errs = append(errs, err)
	}
	var creds apispec.Credentials
	if name != "" {
		creds, err = apispec.ParseCredentials(name, os.Getenv("HOK_UPSTREAM_CREDENTIALS"))
		errs = append(errs, err)
	}
	upstreamTLS, upTLSErr := tlsreload.UpstreamClientTLSFromEnv()
	errs = append(errs, upTLSErr)
	return bridge.Config{
		Service:              name,
		Brokers:              brokers,
		Spec:                 spec,
		Keys:                 keys,
		Signer:               signer,
		Credentials:          creds,
		Upstream:             need("HOK_UPSTREAM"),
		UpstreamTLS:          upstreamTLS,
		Instance:             instance,
		UpstreamTimeout:      dur("HOK_UPSTREAM_TIMEOUT", 15*time.Second),
		IdempotencyRetention: dur("HOK_IDEMPOTENCY_RETENTION", 24*time.Hour),
		SessionTimeout:       dur("HOK_SESSION_TIMEOUT", 10*time.Second),
		StateDir:             os.Getenv("HOK_STATE_DIR"),
		Log:                  logger,
	}, specPath, loadOpts, watchInterval, errors.Join(errs...)
}
