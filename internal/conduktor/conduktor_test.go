package conduktor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/conduktor"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"gopkg.in/yaml.v3"
)

type rawDoc struct {
	APIVersion string         `yaml:"apiVersion"`
	Kind       string         `yaml:"kind"`
	Metadata   map[string]any `yaml:"metadata"`
	Spec       map[string]any `yaml:"spec"`
}

func decodeAllYAML(t *testing.T, data []byte) []rawDoc {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var docs []rawDoc
	for {
		var d rawDoc
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode YAML document %d: %v\n%s", len(docs), err, string(data))
		}
		if d.APIVersion == "" || d.Kind == "" {
			t.Fatalf("document %d missing apiVersion/kind: %+v", len(docs), d)
		}
		docs = append(docs, d)
	}
	return docs
}

func TestGenerateOrdersDefaultProtect(t *testing.T) {
	bundle, err := conduktor.Generate(conduktor.Options{Protect: true}, conduktor.ServiceInput{
		Filename: "api/orders.openapi.yaml",
		Raw:      api.Orders,
	})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	yamlBytes, err := bundle.MarshalYAML()
	if err != nil {
		t.Fatalf("MarshalYAML: %v", err)
	}

	// Deterministic byte-for-byte output across invocations.
	for range 5 {
		again, err := conduktor.Generate(conduktor.Options{Protect: true}, conduktor.ServiceInput{
			Filename: "api/orders.openapi.yaml",
			Raw:      api.Orders,
		})
		if err != nil {
			t.Fatal(err)
		}
		againBytes, err := again.MarshalYAML()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(yamlBytes, againBytes) {
			t.Fatalf("non-deterministic YAML output")
		}
	}

	docs := decodeAllYAML(t, yamlBytes)
	// Expected:
	// 1 Application + 1 ApplicationInstance + 6 Topics (5 internal + orders.events) + 2 Interceptors = 10 docs.
	if len(docs) != 10 {
		t.Fatalf("got %d YAML documents, want 10:\n%s", len(docs), string(yamlBytes))
	}

	// 1. Application
	app := docs[0]
	if app.APIVersion != "self-serve/v1" || app.Kind != "Application" || app.Metadata["name"] != "orders" {
		t.Fatalf("unexpected Application: %+v", app)
	}
	if app.Spec["owner"] != "platform" || app.Spec["title"] != "Orders" {
		t.Fatalf("unexpected Application spec: %+v", app.Spec)
	}
	desc, _ := app.Spec["description"].(string)
	for _, want := range []string{"POST /orders (createOrder)", "GET /orders (listOrders)", "OrderCreated -> orders.events"} {
		if !strings.Contains(desc, want) {
			t.Errorf("Application description missing %q:\n%s", want, desc)
		}
	}

	// 2. ApplicationInstance
	inst := docs[1]
	if inst.APIVersion != "self-serve/v1" || inst.Kind != "ApplicationInstance" {
		t.Fatalf("unexpected ApplicationInstance: %+v", inst)
	}
	if inst.Metadata["application"] != "orders" || inst.Metadata["name"] != "orders-prod" {
		t.Fatalf("unexpected ApplicationInstance metadata: %+v", inst.Metadata)
	}
	if inst.Spec["cluster"] != "local" || inst.Spec["serviceAccount"] != "sa-orders-prod" {
		t.Fatalf("unexpected ApplicationInstance spec: %+v", inst.Spec)
	}

	// 3. Topics
	topics := map[string]rawDoc{}
	var interceptors []rawDoc
	for _, d := range docs[2:] {
		switch d.Kind {
		case "Topic":
			if d.APIVersion != "kafka/v2" {
				t.Errorf("Topic apiVersion = %q, want kafka/v2", d.APIVersion)
			}
			name, _ := d.Metadata["name"].(string)
			topics[name] = d
		case "Interceptor":
			if d.APIVersion != "gateway/v2" {
				t.Errorf("Interceptor apiVersion = %q, want gateway/v2", d.APIVersion)
			}
			if _, hasLabels := d.Metadata["labels"]; hasLabels {
				t.Errorf("Gateway Interceptor must not set metadata.labels: %+v", d.Metadata)
			}
			interceptors = append(interceptors, d)
		default:
			t.Fatalf("unexpected kind %q", d.Kind)
		}
	}

	wantTopics := []string{
		"http.requests.orders",
		"http.results.orders",
		"http.bridge-state.orders",
		"http.event-failures.orders",
		"http.event-dedup.orders",
		"orders.events",
	}
	for _, wt := range wantTopics {
		td, ok := topics[wt]
		if !ok {
			t.Fatalf("missing Topic manifest %q", wt)
		}
		if td.Metadata["cluster"] != "local" {
			t.Errorf("topic %s cluster = %v, want local", wt, td.Metadata["cluster"])
		}
		labels, _ := td.Metadata["labels"].(map[string]any)
		if labels["conduktor.io/application"] != "orders" || labels["conduktor.io/application-instance"] != "orders-prod" {
			t.Errorf("topic %s missing conduktor.io ownership labels: %+v", wt, labels)
		}
		cfgs, _ := td.Spec["configs"].(map[string]any)
		if cfgs["max.message.bytes"] != "8388608" {
			t.Errorf("topic %s max.message.bytes = %v, want 8388608", wt, cfgs["max.message.bytes"])
		}
	}
	stateCfgs := topics["http.bridge-state.orders"].Spec["configs"].(map[string]any)
	if stateCfgs["cleanup.policy"] != "compact" {
		t.Errorf("http.bridge-state.orders cleanup.policy = %v, want compact", stateCfgs["cleanup.policy"])
	}
	if topics["http.event-dedup.orders"].Spec["partitions"] != 1 {
		t.Errorf("http.event-dedup.orders partitions = %v, want 1", topics["http.event-dedup.orders"].Spec["partitions"])
	}
	if topics["orders.events"].Spec["partitions"] != 6 {
		t.Errorf("orders.events partitions = %v, want 6", topics["orders.events"].Spec["partitions"])
	}

	// 4. Interceptors: JSON Schema DataQualityPlugin + FieldLevelDataMaskingPlugin
	if len(interceptors) != 2 {
		t.Fatalf("got %d interceptors, want 2", len(interceptors))
	}

	dq := interceptors[0]
	if dq.Spec["pluginClass"] != conduktor.PluginDataQuality {
		t.Fatalf("interceptor[0] pluginClass = %v, want %s", dq.Spec["pluginClass"], conduktor.PluginDataQuality)
	}
	dqCfg := dq.Spec["config"].(map[string]any)
	if dqCfg["block"] != true {
		t.Errorf("DataQualityPlugin block = %v, want true", dqCfg["block"])
	}
	rules := dqCfg["rules"].(map[string]any)
	rule := rules["ordercreated-schema"].(map[string]any)
	if rule["type"] != "JSON_SCHEMA" {
		t.Errorf("rule type = %v, want JSON_SCHEMA", rule["type"])
	}
	schemaStr, _ := rule["schema"].(string)
	var parsedSchema map[string]any
	if err := json.Unmarshal([]byte(schemaStr), &parsedSchema); err != nil {
		t.Fatalf("embedded JSON Schema is not valid JSON: %v\n%s", err, schemaStr)
	}
	if parsedSchema["title"] != "OrderCreated" {
		t.Errorf("embedded JSON Schema title = %v, want OrderCreated", parsedSchema["title"])
	}
	props := parsedSchema["properties"].(map[string]any)
	for _, field := range []string{"id", "customerId", "items"} {
		if _, ok := props[field]; !ok {
			t.Errorf("derived OrderCreated schema missing field %q", field)
		}
	}

	mask := interceptors[1]
	if mask.Spec["pluginClass"] != conduktor.PluginFieldLevelDataMasking {
		t.Fatalf("interceptor[1] pluginClass = %v, want %s", mask.Spec["pluginClass"], conduktor.PluginFieldLevelDataMasking)
	}
	scope := mask.Metadata["scope"].(map[string]any)
	if scope["username"] != "ai-agent" {
		t.Errorf("masking interceptor scope.username = %v, want ai-agent", scope["username"])
	}
	maskCfg := mask.Spec["config"].(map[string]any)
	if maskCfg["topic"] != `^orders\.events$` {
		t.Errorf("masking topic = %v, want ^orders\\.events$", maskCfg["topic"])
	}
	policies := maskCfg["policies"].([]any)
	pol0 := policies[0].(map[string]any)
	rawFields := pol0["fields"].([]any)
	if len(rawFields) != 1 || rawFields[0] != "customerId" {
		t.Errorf("auto-detected masked fields = %v, want [customerId]", rawFields)
	}
}

func TestGenerateMultiServiceCustomFlagsAndProtectFalse(t *testing.T) {
	// Enrich payments.openapi.yaml with hok suggest so both services declare events.
	suggestedPayments, err := suggest.Suggest(context.Background(), suggest.Options{
		Service:  "payments",
		Filename: "payments.openapi.yaml",
		Spec:     api.Payments,
	})
	if err != nil {
		t.Fatalf("suggest payments: %v", err)
	}

	// Verify multi-service generation with custom flags and explicit mask fields.
	bundle, err := conduktor.Generate(
		conduktor.Options{
			Cluster:           "eu-west-prod",
			Owner:             "core-commerce",
			Environment:       "staging",
			Partitions:        12,
			ReplicationFactor: 3,
			Protect:           true,
			MaskFields:        []string{"currency"},
		},
		conduktor.ServiceInput{Filename: "orders.openapi.yaml", Raw: api.Orders},
		conduktor.ServiceInput{Filename: "payments.openapi.yaml", Raw: suggestedPayments.YAML},
	)
	if err != nil {
		t.Fatalf("Generate multi-service: %v", err)
	}
	rawYAML, err := bundle.MarshalYAML()
	if err != nil {
		t.Fatalf("MarshalYAML: %v", err)
	}
	docs := decodeAllYAML(t, rawYAML)

	var apps, instances, topics, interceptors []rawDoc
	for _, d := range docs {
		switch d.Kind {
		case "Application":
			apps = append(apps, d)
		case "ApplicationInstance":
			instances = append(instances, d)
		case "Topic":
			topics = append(topics, d)
		case "Interceptor":
			interceptors = append(interceptors, d)
		}
	}
	if len(apps) != 2 || len(instances) != 2 {
		t.Fatalf("apps=%d instances=%d, want 2 and 2", len(apps), len(instances))
	}
	if len(topics) != 12 {
		t.Fatalf("topics=%d, want 12 (6 orders + 6 payments)", len(topics))
	}
	if len(interceptors) != 4 {
		t.Fatalf("interceptors=%d, want 4 (2 per service event topic)", len(interceptors))
	}

	for _, td := range topics {
		if td.Metadata["cluster"] != "eu-west-prod" {
			t.Errorf("topic cluster = %v, want eu-west-prod", td.Metadata["cluster"])
		}
		if td.Spec["replicationFactor"] != 3 {
			t.Errorf("topic rf = %v, want 3", td.Spec["replicationFactor"])
		}
		cfgs := td.Spec["configs"].(map[string]any)
		if cfgs["min.insync.replicas"] != "2" {
			t.Errorf("topic %v missing min.insync.replicas=2 for rf=3: %+v", td.Metadata["name"], cfgs)
		}
		name := td.Metadata["name"].(string)
		if !strings.HasPrefix(name, "http.event-dedup.") && td.Spec["partitions"] != 12 {
			t.Errorf("topic %s partitions = %v, want 12", name, td.Spec["partitions"])
		}
	}

	// Payments masking interceptor should include both auto-detected accountId and explicit currency.
	foundPaymentsMask := false
	for _, ic := range interceptors {
		if ic.Metadata["name"] == "hok-payments-events-masking-ai-agent" {
			foundPaymentsMask = true
			pol := ic.Spec["config"].(map[string]any)["policies"].([]any)[0].(map[string]any)
			var gotFields []string
			for _, f := range pol["fields"].([]any) {
				gotFields = append(gotFields, f.(string))
			}
			if !slices.Equal(gotFields, []string{"accountId", "currency"}) {
				t.Errorf("payments masked fields = %v, want [accountId currency]", gotFields)
			}
		}
	}
	if !foundPaymentsMask {
		t.Fatalf("missing payments masking interceptor")
	}

	// Now verify Protect=false emits zero Gateway Interceptor documents.
	noProtect, err := conduktor.Generate(
		conduktor.Options{Protect: false},
		conduktor.ServiceInput{Filename: "orders.openapi.yaml", Raw: api.Orders},
		conduktor.ServiceInput{Filename: "payments.openapi.yaml", Raw: api.Payments},
	)
	if err != nil {
		t.Fatalf("Generate Protect=false: %v", err)
	}
	npBytes, err := noProtect.MarshalYAML()
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range decodeAllYAML(t, npBytes) {
		if d.Kind == "Interceptor" {
			t.Fatalf("unexpected Interceptor emitted when Protect=false: %+v", d)
		}
	}
}
