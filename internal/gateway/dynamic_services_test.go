package gateway_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/gateway"
)

func TestSyncDynamicServicesAddUpdateFailSafeAndRemove(t *testing.T) {
	k := keys()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/items":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":["sku-1"]}`))
		case "/items/v2":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":["sku-1","sku-2"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)
	upURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	ordersSpec, err := apispec.Load("orders", api.Orders)
	if err != nil {
		t.Fatal(err)
	}

	g, err := gateway.New(gateway.Config{
		Instance:   "gw-dyn-test",
		Auth:       &gateway.Authenticator{Mode: gateway.AuthModeAnonymous},
		Signer:     k.gateway,
		BridgeKeys: k.bridgeTrust,
		Brokers:    []string{"127.0.0.1:1"},
		Timeout:    2 * time.Second,
		CommandTTL: 10 * time.Second,
		Partitions: 1,
		Services: []gateway.Service{
			{Spec: ordersSpec, Upstream: upURL},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })

	call := func(host, method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), method, "http://"+host+path, nil)
		req.Host = host
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		return rec
	}

	// 1. Unknown dynamic service returns 404 before onboarding.
	if rec := call("inventory", http.MethodGet, "/items"); rec.Code != http.StatusNotFound {
		t.Fatalf("before onboarding: code = %d, want 404", rec.Code)
	}

	// 2. Dynamically onboard "inventory" service and verify live routing without restart.
	invSpecV1, err := apispec.Load("inventory", []byte(`
openapi: 3.0.3
info:
  title: Inventory
  version: "1.0"
paths:
  /items:
    get:
      operationId: listItems
      responses:
        "200":
          description: OK
`))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.SyncDynamicServices([]gateway.Service{{Spec: invSpecV1, Upstream: upURL}}); err != nil {
		t.Fatalf("SyncDynamicServices add failed: %v", err)
	}
	rec := call("inventory", http.MethodGet, "/items")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "sku-1") {
		t.Fatalf("after onboarding: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Attempting to register a dynamic service colliding with static "orders" fails for "orders"
	// while updating "inventory" to v2 cleanly.
	invSpecV2, err := apispec.Load("inventory", []byte(`
openapi: 3.0.3
info:
  title: Inventory
  version: "2.0"
paths:
  /items:
    get:
      operationId: listItems
      responses:
        "200":
          description: OK
  /items/v2:
    get:
      operationId: listItemsV2
      responses:
        "200":
          description: OK
`))
	if err != nil {
		t.Fatal(err)
	}
	err = g.SyncDynamicServices([]gateway.Service{
		{Spec: ordersSpec, Upstream: upURL},
		{Spec: invSpecV2, Upstream: upURL},
	})
	if err == nil || !strings.Contains(err.Error(), "conflicts with static service") {
		t.Fatalf("expected static service collision error, got %v", err)
	}
	if rec := call("inventory", http.MethodGet, "/items/v2"); rec.Code != http.StatusOK {
		t.Fatalf("inventory v2 route failed: code=%d", rec.Code)
	}

	// 4. Invalid dynamic update (missing upstream required for GET passthrough) preserves active v2 route.
	err = g.SyncDynamicServices([]gateway.Service{
		{Spec: invSpecV2, Upstream: nil},
	})
	if err == nil {
		t.Fatal("expected error for missing upstream on passthrough dynamic service")
	}
	if rec := call("inventory", http.MethodGet, "/items/v2"); rec.Code != http.StatusOK {
		t.Fatalf("fail-safe preservation broken: code=%d, want 200", rec.Code)
	}

	// 5. Removing dynamic service drops routing immediately while keeping static "orders".
	if err := g.SyncDynamicServices(nil); err != nil {
		t.Fatalf("SyncDynamicServices empty failed: %v", err)
	}
	if rec := call("inventory", http.MethodGet, "/items"); rec.Code != http.StatusNotFound {
		t.Fatalf("after removal: code=%d, want 404", rec.Code)
	}
}
