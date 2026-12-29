package suggest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/suggest"
)

func TestSuggestPaymentsSpec(t *testing.T) {
	res, err := suggest.Suggest(context.Background(), suggest.Options{
		Filename: "api/payments.openapi.yaml",
		Spec:     api.Payments,
	})
	if err != nil {
		t.Fatalf("Suggest(payments): %v", err)
	}
	if res.Service != "payments" {
		t.Fatalf("Service = %q, want payments", res.Service)
	}
	if len(res.Suggestions) != 1 {
		t.Fatalf("len(Suggestions) = %d, want 1: %+v", len(res.Suggestions), res.Suggestions)
	}

	got := res.Suggestions[0]
	if got.Method != http.MethodPost || got.Path != "/charges" || got.OperationID != "createCharge" {
		t.Fatalf("unexpected operation metadata: %+v", got)
	}
	if got.On != 201 || got.Topic != "payments.events" || got.Type != "ChargeCreated" {
		t.Fatalf("unexpected event mapping: on=%d topic=%q type=%q", got.On, got.Topic, got.Type)
	}
	if got.Key != "$.response.body.id" {
		t.Fatalf("Key = %q, want $.response.body.id", got.Key)
	}
	for _, wantField := range []string{"id", "accountId", "amountCents", "currency", "createdAt"} {
		if _, ok := got.Value[wantField]; !ok {
			t.Errorf("Value missing expected field %q: %+v", wantField, got.Value)
		}
	}

	// Verify output passes strict apispec.Load validation and preserves comments.
	svc, err := apispec.Load("payments", res.YAML)
	if err != nil {
		t.Fatalf("apispec.Load on suggested YAML failed: %v\n%s", err, res.YAML)
	}
	op, ok := svc.Operation("createCharge")
	if !ok || op.Event == nil {
		t.Fatalf("createCharge event missing after apispec.Load")
	}
	if op.Event.Type != "ChargeCreated" || op.Event.Topic != "payments.events" || op.Event.On != 201 {
		t.Fatalf("parsed EventMapping = %+v", op.Event)
	}

	diff := res.Diff(api.Payments, "api/payments.openapi.yaml")
	if !strings.Contains(diff, "+      x-conduktor-event:") || !strings.Contains(diff, "+        type: ChargeCreated") {
		t.Fatalf("unexpected unified diff:\n%s", diff)
	}
	table := res.SummaryTable()
	if !strings.Contains(table, "ChargeCreated") || !strings.Contains(table, "payments.events") {
		t.Fatalf("unexpected summary table:\n%s", table)
	}
}

func TestSuggestOrdersSkipsExistingAndCoversRemainingMutations(t *testing.T) {
	res, err := suggest.Suggest(context.Background(), suggest.Options{
		Filename: "api/orders.openapi.yaml",
		Spec:     api.Orders,
	})
	if err != nil {
		t.Fatalf("Suggest(orders): %v", err)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].OperationID != "createOrder" {
		t.Fatalf("expected createOrder skipped, got: %+v", res.Skipped)
	}
	if len(res.Suggestions) != 2 {
		t.Fatalf("expected 2 new suggestions (replaceOrder, deleteOrder), got %d: %+v", len(res.Suggestions), res.Suggestions)
	}

	byOp := map[string]suggest.Suggestion{}
	for _, s := range res.Suggestions {
		byOp[s.OperationID] = s
	}
	rep, ok := byOp["replaceOrder"]
	if !ok || rep.On != 200 || rep.Type != "OrderReplaced" || rep.Key != "$.response.body.id" {
		t.Fatalf("unexpected replaceOrder suggestion: %+v", rep)
	}
	del, ok := byOp["deleteOrder"]
	if !ok || del.On != 204 || del.Type != "OrderDeleted" || del.Key != "$.request.pathParams.orderId" {
		t.Fatalf("unexpected deleteOrder suggestion: %+v", del)
	}

	if _, err := apispec.Load("orders", res.YAML); err != nil {
		t.Fatalf("apispec.Load(orders) failed: %v", err)
	}
}

func TestSuggestLegacySpecMissingOperationIDsAndSensitiveFiltering(t *testing.T) {
	legacy := `openapi: 3.0.3
info:
  title: Legacy Checkout API
  version: 1.0.0
paths:
  /api/v1/payments:
    post:
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [customerId, amountCents, cardNumber, cvv, apiKey, password, ssn, shippingCost]
              properties:
                customerId: { type: string }
                amountCents: { type: integer }
                shippingCost: { type: integer }
                companyName: { type: string }
                cardNumber: { type: string }
                cvv: { type: string }
                cardPin: { type: string }
                apiKey: { type: string }
                password: { type: string }
                ssn: { type: string }
                webhookSecret: { type: string }
                refreshToken: { type: string }
                rawKey: { type: string, format: password }
      responses:
        '201':
          description: Created
          content:
            application/json:
              schema:
                type: object
                required: [paymentId, status, clientSecret, authorization]
                properties:
                  paymentId: { type: string }
                  status: { type: string }
                  clientSecret: { type: string }
                  authorization: { type: string }
  /api/v1/payments/{paymentId}/capture:
    post:
      parameters:
        - { name: paymentId, in: path, required: true, schema: { type: string } }
      responses:
        '200':
          description: Captured
          content:
            application/json:
              schema:
                type: object
                properties:
                  status: { type: string }
                  capturedAt: { type: string, format: date-time }
`
	res, err := suggest.Suggest(context.Background(), suggest.Options{
		Spec: []byte(legacy),
	})
	if err != nil {
		t.Fatalf("Suggest(legacy): %v", err)
	}
	if res.Service != "legacy-checkout-api" {
		t.Fatalf("Service = %q, want legacy-checkout-api", res.Service)
	}
	if len(res.Suggestions) != 2 {
		t.Fatalf("len(Suggestions) = %d, want 2", len(res.Suggestions))
	}

	createSug := res.Suggestions[0]
	if !createSug.GeneratedOperationID || createSug.OperationID != "createPayment" {
		t.Fatalf("createSug operationId = %q (gen=%v), want createPayment", createSug.OperationID, createSug.GeneratedOperationID)
	}
	if createSug.Type != "PaymentCreated" || createSug.Key != "$.response.body.paymentId" {
		t.Fatalf("createSug = %+v", createSug)
	}

	// Sensitive fields must NEVER be included; benign fields like shippingCost MUST be included.
	for _, forbidden := range []string{
		"cardNumber", "cvv", "cardPin", "apiKey", "password", "ssn",
		"webhookSecret", "refreshToken", "rawKey", "clientSecret", "authorization",
	} {
		if _, leaked := createSug.Value[forbidden]; leaked {
			t.Errorf("sensitive field %q leaked into suggested event value: %+v", forbidden, createSug.Value)
		}
	}
	for _, expected := range []string{"paymentId", "status", "customerId", "amountCents", "shippingCost"} {
		if _, ok := createSug.Value[expected]; !ok {
			t.Errorf("expected business field %q missing from value: %+v", expected, createSug.Value)
		}
	}

	captureSug := res.Suggestions[1]
	if !captureSug.GeneratedOperationID || captureSug.OperationID != "capturePayment" {
		t.Fatalf("captureSug operationId = %q, want capturePayment", captureSug.OperationID)
	}
	if captureSug.Type != "PaymentCaptured" || captureSug.Key != "$.request.pathParams.paymentId" {
		t.Fatalf("captureSug = %+v", captureSug)
	}

	if _, err := apispec.Load(res.Service, res.YAML); err != nil {
		t.Fatalf("apispec.Load failed on legacy suggested YAML: %v\n%s", err, res.YAML)
	}
}

func TestSuggestManyEndpointsScale(t *testing.T) {
	var b strings.Builder
	b.WriteString("openapi: 3.0.3\ninfo:\n  title: Monolith\n  version: 1.0.0\npaths:\n")
	for i := 1; i <= 60; i++ {
		fmt.Fprintf(&b, `  /resources-%d/{id}:
    put:
      parameters:
        - { name: id, in: path, required: true, schema: { type: string } }
      responses:
        '200':
          description: OK
          content:
            application/json:
              schema:
                type: object
                required: [id, state]
                properties:
                  id: { type: string }
                  state: { type: string }
`, i)
	}
	res, err := suggest.Suggest(context.Background(), suggest.Options{
		Service: "monolith",
		Spec:    []byte(b.String()),
	})
	if err != nil {
		t.Fatalf("Suggest(60 endpoints): %v", err)
	}
	if len(res.Suggestions) != 60 {
		t.Fatalf("got %d suggestions, want 60", len(res.Suggestions))
	}
}

func TestSuggestJSONOpenAPIInput(t *testing.T) {
	jsonSpec := `{
		"openapi": "3.0.3",
		"info": {"title": "Invoices", "version": "1.0.0"},
		"paths": {
			"/invoices": {
				"post": {
					"responses": {
						"201": {
							"description": "Created",
							"content": {
								"application/json": {
									"schema": {
										"type": "object",
										"required": ["id", "totalCents"],
										"properties": {
											"id": {"type": "string"},
											"totalCents": {"type": "integer"}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}`
	res, err := suggest.Suggest(context.Background(), suggest.Options{
		Filename: "invoices.openapi.json",
		Spec:     []byte(jsonSpec),
	})
	if err != nil {
		t.Fatalf("Suggest(JSON): %v", err)
	}
	if len(res.Suggestions) != 1 || res.Suggestions[0].Type != "InvoiceCreated" {
		t.Fatalf("unexpected suggestions: %+v", res.Suggestions)
	}
	if _, err := apispec.Load("invoices", res.YAML); err != nil {
		t.Fatalf("apispec.Load(invoices): %v", err)
	}
}

func TestSuggestAIRefinementAndSafetyRailFallback(t *testing.T) {
	t.Run("valid AI refinement with sensitive scrubbing", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/chat/completions" {
				t.Errorf("unexpected path %s", r.URL.Path)
			}
			if got := r.Header.Get("Authorization"); got != "Bearer test-key" {
				t.Errorf("Authorization = %q, want Bearer test-key", got)
			}
			content := "```json\n" + `{
				"suggestions": [{
					"operationId": "createCharge",
					"on": 201,
					"topic": "payments.domain.events",
					"type": "AccountDebited",
					"key": "$.response.body.accountId",
					"value": {
						"chargeId": "$.response.body.id",
						"accountId": "$.response.body.accountId",
						"amountCents": "$.request.body.amountCents",
						"currency": "$.request.body.currency",
						"secretToken": "$.request.body.secretToken"
					}
				}]
			}` + "\n```"
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"role": "assistant", "content": content}},
				},
			})
		}))
		defer srv.Close()

		res, err := suggest.Suggest(context.Background(), suggest.Options{
			Service:    "payments",
			Spec:       api.Payments,
			AI:         true,
			AIBaseURL:  srv.URL,
			AIAPIKey:   "test-key",
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("Suggest(AI valid): %v", err)
		}
		if len(res.Warnings) != 0 {
			t.Fatalf("unexpected warnings: %v", res.Warnings)
		}
		got := res.Suggestions[0]
		if got.Source != "ai" || got.Type != "AccountDebited" || got.Topic != "payments.domain.events" {
			t.Fatalf("expected AI suggestion, got: %+v", got)
		}
		if _, leaked := got.Value["secretToken"]; leaked {
			t.Fatalf("AI sensitive field was not scrubbed: %+v", got.Value)
		}
		if _, err := apispec.Load("payments", res.YAML); err != nil {
			t.Fatalf("apispec.Load failed: %v", err)
		}
	})

	t.Run("malformed AI JSON falls back to deterministic", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"role": "assistant", "content": "not valid json {{"}},
				},
			})
		}))
		defer srv.Close()

		res, err := suggest.Suggest(context.Background(), suggest.Options{
			Service:    "payments",
			Spec:       api.Payments,
			AI:         true,
			AIBaseURL:  srv.URL,
			AIAPIKey:   "test-key",
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("expected fallback instead of error, got: %v", err)
		}
		if len(res.Warnings) == 0 {
			t.Fatalf("expected fallback warning")
		}
		if res.Suggestions[0].Source != "heuristic" || res.Suggestions[0].Type != "ChargeCreated" {
			t.Fatalf("expected heuristic fallback, got: %+v", res.Suggestions[0])
		}
		if _, err := apispec.Load("payments", res.YAML); err != nil {
			t.Fatalf("apispec.Load failed after fallback: %v", err)
		}
	})

	t.Run("contract-invalid AI suggestion triggers apispec.Load safety rail fallback", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Invalid on multiple fronts: reserved "http." topic prefix and undeclared 202 status.
			content := `{
				"suggestions": [{
					"operationId": "createCharge",
					"on": 202,
					"topic": "http.reserved.topic",
					"type": "AccountDebited",
					"key": "$.response.body.id",
					"value": {"id": "$.response.body.id"}
				}]
			}`
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"role": "assistant", "content": content}},
				},
			})
		}))
		defer srv.Close()

		res, err := suggest.Suggest(context.Background(), suggest.Options{
			Service:    "payments",
			Spec:       api.Payments,
			AI:         true,
			AIBaseURL:  srv.URL,
			AIAPIKey:   "test-key",
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("expected safety rail fallback instead of error, got: %v", err)
		}
		if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "safety rail") {
			t.Fatalf("expected safety rail warning, got: %v", res.Warnings)
		}
		if res.Suggestions[0].Source != "heuristic" || res.Suggestions[0].Type != "ChargeCreated" {
			t.Fatalf("expected deterministic ChargeCreated fallback, got: %+v", res.Suggestions[0])
		}
		if _, err := apispec.Load("payments", res.YAML); err != nil {
			t.Fatalf("apispec.Load failed after safety rail fallback: %v", err)
		}
	})
}
