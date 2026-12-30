package gatewayapi_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/gatewayapi"
)

func TestGenerateGatewayAPIHTTPRoutesAndSafeDirectPassthroughSplit(t *testing.T) {
	spec := []byte(`
openapi: 3.0.3
info:
  title: Orders Service
  version: "1.0"
paths:
  /orders:
    get:
      operationId: listOrders
      responses:
        "200":
          description: OK
    post:
      operationId: createOrder
      responses:
        "202":
          description: Accepted
  /orders/{orderId}:
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: orders.events
        keyFrom: $.request.pathParams.orderId
      parameters:
        - name: orderId
          in: path
          required: true
          schema:
            type: string
      responses:
        "200":
          description: OK
    delete:
      operationId: cancelOrder
      parameters:
        - name: orderId
          in: path
          required: true
          schema:
            type: string
      responses:
        "204":
          description: Deleted
  /orders/{orderId}/items:
    get:
      operationId: listOrderItems
      parameters:
        - name: orderId
          in: path
          required: true
          schema:
            type: string
      responses:
        "200":
          description: OK
`)

	// 1. In auto mode with DirectPassthroughReads=true and DefaultMode=async:
	// - Exact GET/HEAD /orders routes directly to orders-svc:8081.
	// - Parameterized GET /orders/{orderId}/items MUST stay on hok-gateway (never emit an ambiguous direct PathPrefix /orders!).
	// - Async DefaultMode must automatically expose GET/HEAD /_hok/requests/.
	bundle, err := gatewayapi.Generate(gatewayapi.Options{
		Namespace:              "commerce",
		ParentName:             "openshift-default",
		ParentNamespace:        "openshift-ingress",
		GatewayService:         "hok-http-over-kafka-gateway",
		GatewayNamespace:       "hok",
		GatewayPort:            8080,
		DefaultMode:            apispec.ModeAsync,
		PathMatchMode:          gatewayapi.PathMatchAuto,
		DirectPassthroughReads: true,
	}, gatewayapi.ServiceInput{
		Service:         "orders",
		Raw:             spec,
		Hostnames:       []string{"orders.apps.ocp.example.com"},
		UpstreamService: "orders-svc",
		UpstreamPort:    8081,
	})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if len(bundle.Routes) != 1 {
		t.Fatalf("got %d routes, want 1", len(bundle.Routes))
	}
	r := bundle.Routes[0]

	var sawCreatePost, sawAsyncGet, sawAsyncHead, sawDirectExactGet, sawDirectExactHead bool
	for _, rule := range r.Spec.Rules {
		backend := rule.BackendRefs[0]
		switch backend.Name {
		case "hok-http-over-kafka-gateway":
			if backend.Namespace != "hok" {
				t.Errorf("expected cross-namespace backendRef namespace=hok, got %q", backend.Namespace)
			}
			for _, m := range rule.Matches {
				if m.Method == "POST" && m.Path.Type == "Exact" && m.Path.Value == "/orders" {
					sawCreatePost = true
				}
				if m.Method == "GET" && m.Path.Type == "PathPrefix" && m.Path.Value == "/_hok/requests/" {
					sawAsyncGet = true
				}
				if m.Method == "HEAD" && m.Path.Type == "PathPrefix" && m.Path.Value == "/_hok/requests/" {
					sawAsyncHead = true
				}
			}
		case "orders-svc":
			for _, m := range rule.Matches {
				if m.Path.Type == "PathPrefix" {
					t.Errorf("direct upstream rule must never emit ambiguous PathPrefix in auto mode: %+v", m)
				}
				if m.Method == "GET" && m.Path.Type == "Exact" && m.Path.Value == "/orders" {
					sawDirectExactGet = true
				}
				if m.Method == "HEAD" && m.Path.Type == "Exact" && m.Path.Value == "/orders" {
					sawDirectExactHead = true
				}
			}
		default:
			t.Fatalf("unexpected backend %+v", backend)
		}
	}
	if !sawCreatePost || !sawAsyncGet || !sawAsyncHead || !sawDirectExactGet || !sawDirectExactHead {
		t.Errorf("missing expected matches: post=%v asyncGet=%v asyncHead=%v directGet=%v directHead=%v",
			sawCreatePost, sawAsyncGet, sawAsyncHead, sawDirectExactGet, sawDirectExactHead)
	}

	// 2. In regex mode, anchored ^/orders/[^/]+/items$ can safely route directly without colliding with ^/orders/[^/]+$.
	regexBundle, err := gatewayapi.Generate(gatewayapi.Options{
		PathMatchMode:          gatewayapi.PathMatchRegex,
		DirectPassthroughReads: true,
	}, gatewayapi.ServiceInput{Service: "orders", Raw: spec, UpstreamService: "orders-svc", UpstreamPort: 8081})
	if err != nil {
		t.Fatalf("Generate regex mode failed: %v", err)
	}
	var sawDirectItemsRegex bool
	for _, rule := range regexBundle.Routes[0].Spec.Rules {
		if rule.BackendRefs[0].Name == "orders-svc" {
			for _, m := range rule.Matches {
				if m.Path.Type == "RegularExpression" && m.Path.Value == `^/orders/[^/]+/items$` && m.Method == "GET" {
					sawDirectItemsRegex = true
				}
			}
		}
	}
	if !sawDirectItemsRegex {
		t.Errorf("expected ^/orders/[^/]+/items$ routed directly in regex mode: %+v", regexBundle.Routes[0].Spec.Rules)
	}
}

func TestLargeSpecShardsWithinGatewayAPICRDLimits(t *testing.T) {
	var sb strings.Builder
	sb.WriteString("openapi: 3.0.3\ninfo:\n  title: Big\n  version: \"1\"\npaths:\n")
	for i := range 90 {
		fmt.Fprintf(&sb, "  /items/r%03d:\n    get:\n      operationId: getItem%03d\n      responses:\n        \"200\":\n          description: ok\n", i, i)
	}
	// 90 GET routes * 2 (GET + implicit HEAD) = 180 matches > 128 per HTTPRoute limit.
	b, err := gatewayapi.Generate(gatewayapi.Options{}, gatewayapi.ServiceInput{
		Service: "big",
		Raw:     []byte(sb.String()),
	})
	if err != nil {
		t.Fatalf("Generate large spec failed: %v", err)
	}
	if len(b.Routes) != 2 {
		t.Fatalf("expected 2 sharded HTTPRoutes, got %d", len(b.Routes))
	}
	for _, rt := range b.Routes {
		if len(rt.Spec.Rules) > 16 {
			t.Errorf("HTTPRoute %s has %d rules (> 16 CRD limit)", rt.Metadata.Name, len(rt.Spec.Rules))
		}
		totalMatches := 0
		for _, rl := range rt.Spec.Rules {
			totalMatches += len(rl.Matches)
		}
		if totalMatches > 128 {
			t.Errorf("HTTPRoute %s has %d total matches (> 128 CRD limit)", rt.Metadata.Name, totalMatches)
		}
	}
}
