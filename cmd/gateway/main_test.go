package main

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/identity"
)

func TestGatewayEnvConfigModesAndPassthrough(t *testing.T) {
	gwSign, _, err := identity.Generate("gw-1")
	if err != nil {
		t.Fatal(err)
	}
	_, brTrust, err := identity.Generate("br-1")
	if err != nil {
		t.Fatal(err)
	}
	_, idpPub, err := identity.Generate("idp-1")
	if err != nil {
		t.Fatal(err)
	}

	setBaseEnv := func(t *testing.T) {
		t.Setenv("KAFKA_BROKERS", "localhost:9092")
		t.Setenv("HOK_GATEWAY_INSTANCE", "gw-1")
		t.Setenv("HOK_GATEWAY_SIGNING_KEY", gwSign)
		t.Setenv("HOK_TRUSTED_BRIDGE_KEYS", brTrust)
		t.Setenv("HOK_JWT_KEYS", idpPub)
		t.Setenv("HOK_JWT_ISSUER", "idp")
		t.Setenv("HOK_JWT_AUDIENCE", "hok")
		t.Setenv("HOK_SERVICES", "orders=http://orders:8081")
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("default mode and passthrough undeclared", func(t *testing.T) {
		setBaseEnv(t)
		t.Setenv("HOK_DEFAULT_MODE", "observe")
		t.Setenv("HOK_PASSTHROUGH_UNDECLARED", "true")

		cfg, specFiles, _, watchInterval, err := config(logger)
		if err != nil {
			t.Fatal(err)
		}
		if len(specFiles) != 0 || watchInterval != apispec.DefaultSpecWatchInterval {
			t.Fatalf("specFiles=%v watchInterval=%s", specFiles, watchInterval)
		}
		if len(cfg.Services) != 1 || !cfg.Services[0].PassthroughUndeclared {
			t.Fatalf("PassthroughUndeclared not set: %+v", cfg.Services)
		}
		op, ok := cfg.Services[0].Spec.Operation("createOrder")
		if !ok || op.Mode != apispec.ModeObserve {
			t.Fatalf("createOrder mode=%q, want observe", op.Mode)
		}
	})

	t.Run("explicit YAML x-conduktor-mode wins over HOK_DEFAULT_MODE", func(t *testing.T) {
		setBaseEnv(t)
		dir := t.TempDir()
		yaml := []byte(`
openapi: "3.1.0"
info: { title: Orders, version: "1.0" }
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-mode: async
      responses: { "202": { description: accepted } }
    delete:
      operationId: purgeOrders
      responses: { "204": { description: purged } }
`)
		specPath := filepath.Join(dir, "orders.openapi.yaml")
		if err := os.WriteFile(specPath, yaml, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("HOK_SPEC_DIR", dir)
		t.Setenv("HOK_DEFAULT_MODE", "observe")
		t.Setenv("HOK_SPEC_WATCH_INTERVAL", "500ms")

		cfg, specFiles, _, watchInterval, err := config(logger)
		if err != nil {
			t.Fatal(err)
		}
		if specFiles["orders"] != specPath || watchInterval.String() != "500ms" {
			t.Fatalf("specFiles=%v watchInterval=%s", specFiles, watchInterval)
		}
		create, _ := cfg.Services[0].Spec.Operation("createOrder")
		purge, _ := cfg.Services[0].Spec.Operation("purgeOrders")
		if create.Mode != apispec.ModeAsync || purge.Mode != apispec.ModeObserve {
			t.Fatalf("create=%q purge=%q", create.Mode, purge.Mode)
		}
	})

	t.Run("invalid env values rejected", func(t *testing.T) {
		setBaseEnv(t)
		t.Setenv("HOK_DEFAULT_MODE", "invalid")
		if _, _, _, _, err := config(logger); err == nil {
			t.Fatal("invalid HOK_DEFAULT_MODE accepted")
		}

		setBaseEnv(t)
		t.Setenv("HOK_PASSTHROUGH_UNDECLARED", "maybe")
		if _, _, _, _, err := config(logger); err == nil {
			t.Fatal("invalid HOK_PASSTHROUGH_UNDECLARED accepted")
		}

		setBaseEnv(t)
		t.Setenv("HOK_SPEC_WATCH_INTERVAL", "not-a-duration")
		if _, _, _, _, err := config(logger); err == nil {
			t.Fatal("invalid HOK_SPEC_WATCH_INTERVAL accepted")
		}
	})
}
