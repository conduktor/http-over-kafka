package schemareg_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/schemareg"
	"github.com/conduktor/http-over-kafka/internal/suggest"
)

type recordedSubjectCall struct {
	Subject     string
	ContentType string
	AuthHeader  string
	SchemaType  string
	Schema      map[string]any
}

func TestRegisterServiceSchemasBasicAuthAndSingleTopicStrategy(t *testing.T) {
	var (
		mu    sync.Mutex
		calls []recordedSubjectCall
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "sr-key" || pass != "sr-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error_code":401,"message":"Unauthorized"}`))
			return
		}
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/subjects/") || !strings.HasSuffix(r.URL.Path, "/versions") {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		subj := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/subjects/"), "/versions")

		var body struct {
			SchemaType string `json:"schemaType"`
			Schema     string `json:"schema"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var parsedSchema map[string]any
		if err := json.Unmarshal([]byte(body.Schema), &parsedSchema); err != nil {
			t.Errorf("embedded schema is not valid JSON: %v", err)
		}

		mu.Lock()
		calls = append(calls, recordedSubjectCall{
			Subject:     subj,
			ContentType: r.Header.Get("Content-Type"),
			AuthHeader:  r.Header.Get("Authorization"),
			SchemaType:  body.SchemaType,
			Schema:      parsedSchema,
		})
		id := 100 + len(calls)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	}))
	defer srv.Close()

	client, err := schemareg.NewClient(schemareg.Config{
		URL:      srv.URL,
		Username: "sr-key",
		Password: "sr-secret",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	svc, err := apispec.Load("orders", api.Orders)
	if err != nil {
		t.Fatalf("apispec.Load: %v", err)
	}
	regs, err := schemareg.RegisterServiceSchemas(context.Background(), client, svc, api.Orders)
	if err != nil {
		t.Fatalf("RegisterServiceSchemas: %v", err)
	}
	if len(regs) != 1 {
		t.Fatalf("len(regs) = %d, want 1", len(regs))
	}
	if regs[0].Subject != "orders.events-value" || regs[0].SchemaID != 101 || regs[0].EventType != "OrderCreated" {
		t.Fatalf("unexpected registration: %+v", regs[0])
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("len(calls) = %d, want 1", len(calls))
	}
	c := calls[0]
	if c.SchemaType != "JSON" {
		t.Errorf("SchemaType = %q, want JSON", c.SchemaType)
	}
	if c.ContentType != "application/vnd.schemaregistry.v1+json" {
		t.Errorf("ContentType = %q", c.ContentType)
	}
	if c.Schema["title"] != "OrderCreated" || c.Schema["type"] != "object" {
		t.Errorf("registered schema = %+v", c.Schema)
	}
}

func TestRegisterServiceSchemasTLSBearerAndSubjectStrategies(t *testing.T) {
	var subjects []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer conduktor-proxy-token" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error_code":40301,"message":"Invalid bearer token"}`))
			return
		}
		subj := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/subjects/"), "/versions")
		subjects = append(subjects, subj)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": len(subjects)})
	}))
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	})

	// Suggest remaining events on api.Orders so orders.events carries 3 event types:
	// OrderCreated, OrderReplaced, OrderDeleted.
	sug, err := suggest.Suggest(context.Background(), suggest.Options{
		Service: "orders",
		Spec:    api.Orders,
	})
	if err != nil {
		t.Fatalf("Suggest(orders): %v", err)
	}
	svc, err := apispec.Load("orders", sug.YAML)
	if err != nil {
		t.Fatalf("apispec.Load: %v", err)
	}

	// StrategyAuto with 3 events sharing orders.events -> TopicRecordNameStrategy (<topic>-<eventType>-value).
	autoClient, err := schemareg.NewClient(schemareg.Config{
		URL:         srv.URL,
		BearerToken: "conduktor-proxy-token",
		CACertPEM:   caPEM,
	})
	if err != nil {
		t.Fatalf("NewClient(TLS): %v", err)
	}
	regs, err := schemareg.RegisterServiceSchemas(context.Background(), autoClient, svc, sug.YAML)
	if err != nil {
		t.Fatalf("RegisterServiceSchemas(TLS): %v", err)
	}
	if len(regs) != 3 {
		t.Fatalf("len(regs) = %d, want 3", len(regs))
	}
	wantAuto := []string{
		"orders.events-OrderCreated-value",
		"orders.events-OrderDeleted-value",
		"orders.events-OrderReplaced-value",
	}
	for i, w := range wantAuto {
		if regs[i].Subject != w {
			t.Errorf("regs[%d].Subject = %q, want %q", i, regs[i].Subject, w)
		}
	}

	// RecordNameStrategy -> <eventType>
	subjects = nil
	recClient, err := schemareg.NewClient(schemareg.Config{
		URL:             srv.URL,
		BearerToken:     "conduktor-proxy-token",
		CACertPEM:       caPEM,
		SubjectStrategy: schemareg.StrategyRecordName,
	})
	if err != nil {
		t.Fatalf("NewClient(record): %v", err)
	}
	if _, err := schemareg.RegisterServiceSchemas(context.Background(), recClient, svc, sug.YAML); err != nil {
		t.Fatalf("RegisterServiceSchemas(record): %v", err)
	}
	if strings.Join(subjects, ",") != "OrderCreated,OrderDeleted,OrderReplaced" {
		t.Fatalf("RecordNameStrategy subjects = %v", subjects)
	}
}

func TestRegistryErrorAndOptionalEnvClient(t *testing.T) {
	t.Setenv(schemareg.EnvURL, "")
	cl, err := schemareg.ClientFromEnv()
	if err != nil || cl != nil {
		t.Fatalf("ClientFromEnv() with empty URL = (%v, %v), want (nil, nil)", cl, err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error_code":42201,"message":"Invalid JSON Schema"}`))
	}))
	defer srv.Close()

	client, err := schemareg.NewClient(schemareg.Config{URL: srv.URL})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.RegisterJSONSchema(context.Background(), "orders.events-value", []byte(`{"type":"object"}`))
	var regErr *schemareg.RegistryError
	if !errors.As(err, &regErr) || regErr.ErrorCode != 42201 || regErr.StatusCode != 422 {
		t.Fatalf("expected structured RegistryError 42201, got: %v", err)
	}
}
