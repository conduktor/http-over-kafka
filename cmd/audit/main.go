// Command audit prints the mutation stream of every service as JSON lines on
// stdout: who (caller, and whether its signature holds), what (operation,
// method, path) and the outcome. It needs no change to A, B, gateway or bridge.
//
//	KAFKA_BROKERS    required
//	HOK_AUDIT_GROUP   consumer group (default hok-audit); a new group replays
//	                 the stream from the beginning
//	HOK_TRUSTED_GATEWAY_KEYS  public keys checking commands
//	HOK_TRUSTED_BRIDGE_KEYS   public keys checking results
//	                         either may be absent: that role's entries are then
//	                         marked "unverified", never "authentic"
//	HOK_ADMIN_ADDR           optional: serves /healthz and /metrics (e.g. :9083)
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("audit stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	// Logs go to stderr: stdout is the audit stream.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	brokers, err := kafkaenv.BrokersFromEnv()
	if err != nil {
		return err
	}
	var cfg audit.Config
	for role, dst := range map[identity.Role]*identity.TrustedKeys{
		identity.RoleGateway: &cfg.GatewayKeys,
		identity.RoleBridge:  &cfg.BridgeKeys,
	} {
		if os.Getenv(identity.TrustedKeysEnv(role)) == "" {
			slog.Warn("no trusted keys: entries will be marked unverified", "role", role, "env", identity.TrustedKeysEnv(role))
			continue
		}
		if *dst, err = identity.TrustedKeysFromEnv(role); err != nil {
			return err
		}
	}
	group := os.Getenv("HOK_AUDIT_GROUP")
	if group == "" {
		group = "hok-audit"
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if adminAddr := strings.TrimSpace(os.Getenv("HOK_ADMIN_ADDR")); adminAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		mux.Handle("GET /metrics", telemetry.DefaultHandler())
		mux.Handle("HEAD /metrics", telemetry.DefaultHandler())
		srv := &http.Server{Addr: adminAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("audit admin server failed", "err", err)
			}
		}()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
	}
	cfg.Brokers, cfg.Group, cfg.Out = brokers, group, os.Stdout
	return audit.Run(ctx, cfg)
}
