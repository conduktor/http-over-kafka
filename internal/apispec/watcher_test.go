package apispec_test

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
)

func TestWatchFilesKubernetesConfigMapSymlinkAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	v1Dir := filepath.Join(dir, "..2026_12_29_v1")
	v2Dir := filepath.Join(dir, "..2026_12_29_v2")
	badDir := filepath.Join(dir, "..2026_12_29_bad")
	for _, d := range []string{v1Dir, v2Dir, badDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	specV1 := []byte(`
openapi: "3.1.0"
info: { title: Orders, version: "1.0" }
paths:
  /orders:
    post:
      operationId: createOrder
      responses: { "201": { description: created } }
`)
	specV2 := []byte(`
openapi: "3.1.0"
info: { title: Orders, version: "2.0" }
paths:
  /orders:
    post:
      operationId: createOrder
      responses: { "201": { description: created } }
  /orders/{id}:
    delete:
      operationId: cancelOrder
      parameters:
        - { name: id, in: path, required: true, schema: { type: string } }
      responses: { "204": { description: deleted } }
`)
	if err := os.WriteFile(filepath.Join(v1Dir, "orders.openapi.yaml"), specV1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(v2Dir, "orders.openapi.yaml"), specV2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, "orders.openapi.yaml"), []byte("not: [valid: openapi"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Simulate Kubernetes ConfigMap projection:
	//   orders.openapi.yaml -> ..data/orders.openapi.yaml
	//   ..data -> ..2026_12_29_v1
	dataLink := filepath.Join(dir, "..data")
	if err := os.Symlink("..2026_12_29_v1", dataLink); err != nil {
		t.Fatal(err)
	}
	specLink := filepath.Join(dir, "orders.openapi.yaml")
	if err := os.Symlink(filepath.Join("..data", "orders.openapi.yaml"), specLink); err != nil {
		t.Fatal(err)
	}

	swapConfigMapTarget := func(target string) {
		tmpLink := filepath.Join(dir, "..data_tmp")
		_ = os.Remove(tmpLink)
		if err := os.Symlink(target, tmpLink); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmpLink, dataLink); err != nil {
			t.Fatal(err)
		}
	}

	var (
		mu      sync.Mutex
		applied []*apispec.Service
	)
	sigCh := make(chan os.Signal, 2)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		apispec.WatchFiles(ctx, apispec.WatchConfig{
			Files:    map[string]string{"orders": specLink},
			Interval: 25 * time.Millisecond,
			SignalCh: sigCh,
			Apply: func(_ string, spec *apispec.Service, _ []byte) error {
				mu.Lock()
				applied = append(applied, spec)
				mu.Unlock()
				return nil
			},
		})
	}()

	// Let initial digest initialize, then atomically swap ..data -> v2 and send SIGHUP.
	time.Sleep(30 * time.Millisecond)
	swapConfigMapTarget("..2026_12_29_v2")
	sigCh <- syscall.SIGHUP

	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		n := len(applied)
		mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for ConfigMap symlink hot-reload (applied=%d)", n)
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	gotOps := len(applied[0].Operations())
	mu.Unlock()
	if gotOps != 2 {
		t.Fatalf("reloaded spec operations = %d, want 2", gotOps)
	}

	// Swap to broken YAML: must fail closed without invoking Apply again.
	swapConfigMapTarget("..2026_12_29_bad")
	sigCh <- syscall.SIGHUP
	time.Sleep(80 * time.Millisecond)

	mu.Lock()
	afterBad := len(applied)
	mu.Unlock()
	if afterBad != 1 {
		t.Fatalf("invalid spec triggered Apply (%d calls, want 1)", afterBad)
	}

	cancel()
	signal.Stop(sigCh)
	<-done
}
