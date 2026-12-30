package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/golang-jwt/jwt/v5"
	"gopkg.in/yaml.v3"
)

func TestCLIHelpAndUnknownCommand(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"--help"}, &out, &errBuf); code != exitOK {
		t.Fatalf("help exit = %d, want 0", code)
	}
	rootHelp := out.String()
	for _, sub := range []string{"validate", "suggest", "asyncapi", "schemas", "keygen", "devtoken", "conduktor", "dlq"} {
		if !strings.Contains(rootHelp, sub) {
			t.Errorf("root help missing subcommand %q", sub)
		}
		out.Reset()
		errBuf.Reset()
		if code := run(context.Background(), []string{sub, "--help"}, &out, &errBuf); code != exitOK {
			t.Errorf("hok %s --help exit = %d, want 0", sub, code)
		}
	}

	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"nonexistent"}, &out, &errBuf); code != exitUsage {
		t.Fatalf("unknown command exit = %d, want %d", code, exitUsage)
	}
}

func TestCLIValidate(t *testing.T) {
	dir := t.TempDir()
	ordersPath := filepath.Join(dir, "orders.openapi.yaml")
	if err := os.WriteFile(ordersPath, api.Orders, 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	code := run(context.Background(), []string{"validate", ordersPath}, &out, &errBuf)
	if code != exitOK {
		t.Fatalf("hok validate exit = %d, stderr = %s", code, errBuf.String())
	}
	got := out.String()
	for _, want := range []string{
		"Contract OK: service=orders",
		"createOrder",
		"replaceOrder",
		"deleteOrder",
		"listOrders",
		"getOrder",
		"OrderCreated",
		"orders.events",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("validate output missing %q:\n%s", want, got)
		}
	}

	// Invalid contract returns non-zero exit code.
	badPath := filepath.Join(dir, "bad.openapi.yaml")
	_ = os.WriteFile(badPath, []byte("openapi: 3.0.3\ninfo: {title: Bad, version: '1'}\npaths:\n  /x:\n    post:\n      responses:\n        '200': {description: ok}\n"), 0o644)
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"validate", badPath}, &out, &errBuf); code != exitErr {
		t.Fatalf("expected validate failure on missing operationId, got code=%d", code)
	}
}

func TestCLISuggestWriteAndThenAsyncAPIAndSchemas(t *testing.T) {
	dir := t.TempDir()
	paymentsPath := filepath.Join(dir, "payments.openapi.yaml")
	if err := os.WriteFile(paymentsPath, api.Payments, 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. hok suggest --diff
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"suggest", paymentsPath, "--diff"}, &out, &errBuf); code != exitOK {
		t.Fatalf("suggest --diff exit = %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "+      x-conduktor-event:") {
		t.Fatalf("expected diff output, got:\n%s", out.String())
	}

	// 2. hok suggest -write in-place on payments.openapi.yaml
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"suggest", "-write", paymentsPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("suggest -write exit = %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "ChargeCreated") {
		t.Fatalf("expected summary table after -write, got:\n%s", out.String())
	}

	// 3. hok validate on the written payments.openapi.yaml succeeds and shows ChargeCreated!
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"validate", paymentsPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("validate after suggest -write failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "ChargeCreated") {
		t.Fatalf("validate output missing ChargeCreated:\n%s", out.String())
	}

	// 4. hok asyncapi -format yaml & json
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"asyncapi", "-format", "yaml", paymentsPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("asyncapi yaml failed (%d): %s", code, errBuf.String())
	}
	var asyncDoc map[string]any
	if err := yaml.Unmarshal(out.Bytes(), &asyncDoc); err != nil {
		t.Fatalf("unmarshal asyncapi yaml: %v", err)
	}
	if asyncDoc["asyncapi"] != "3.0.0" {
		t.Fatalf("asyncapi version = %v", asyncDoc["asyncapi"])
	}

	// 5. hok schemas (print JSON) & hok schemas -register <url>
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"schemas", paymentsPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("schemas print failed (%d): %s", code, errBuf.String())
	}
	var printed []map[string]any
	if err := json.Unmarshal(out.Bytes(), &printed); err != nil || len(printed) != 1 {
		t.Fatalf("decode printed schemas: err=%v len=%d\n%s", err, len(printed), out.String())
	}
	if printed[0]["subject"] != "payments.events-value" || printed[0]["eventType"] != "ChargeCreated" {
		t.Fatalf("unexpected printed schema metadata: %+v", printed[0])
	}

	sr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 42})
	}))
	defer sr.Close()

	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"schemas", "-register", sr.URL, paymentsPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("schemas -register failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "payments.events-value") || !strings.Contains(out.String(), "42") {
		t.Fatalf("unexpected schemas -register output:\n%s", out.String())
	}
}

func TestCLIKeygenAndDevtoken(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"keygen", "-role", "gateway", "-kid", "gw-2"}, &out, &errBuf); code != exitOK {
		t.Fatalf("keygen failed (%d): %s", code, errBuf.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "HOK_GATEWAY_SIGNING_KEY=gw-2:") || !strings.HasPrefix(lines[1], "HOK_TRUSTED_GATEWAY_KEYS=gw-2:") {
		t.Fatalf("unexpected keygen output:\n%s", out.String())
	}
	trustedVal := strings.TrimPrefix(lines[1], "HOK_TRUSTED_GATEWAY_KEYS=")
	if _, err := identity.ParseTrustedKeys(identity.RoleGateway, trustedVal); err != nil {
		t.Fatalf("ParseTrustedKeys: %v", err)
	}

	// Mint a devtoken using a temporary dev-idp.env file and verify the EdDSA signature.
	idpPriv, idpPub, err := identity.Generate("test-idp-1")
	if err != nil {
		t.Fatal(err)
	}
	keyring, err := identity.ParseKeyring(idpPub)
	if err != nil {
		t.Fatal(err)
	}
	envPath := filepath.Join(t.TempDir(), "dev-idp.env")
	envContent := "HOK_JWT_ISSUER=unit-idp\nHOK_JWT_AUDIENCE=hok-test\nHOK_DEV_IDP_KEY=" + idpPriv + "\n"
	if err := os.WriteFile(envPath, []byte(envContent), 0o600); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"devtoken", "-app", "billing", "-instance", "billing-7", "-env", envPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("devtoken failed (%d): %s", code, errBuf.String())
	}
	rawTok := strings.TrimSpace(out.String())
	parsed, err := jwt.Parse(rawTok, func(tok *jwt.Token) (any, error) {
		return keyring["test-idp-1"], nil
	}, jwt.WithIssuer("unit-idp"), jwt.WithAudience("hok-test"))
	if err != nil || !parsed.Valid {
		t.Fatalf("jwt.Parse failed: %v", err)
	}
	claims := parsed.Claims.(jwt.MapClaims)
	if claims["sub"] != "billing" || claims["instance"] != "billing-7" {
		t.Fatalf("unexpected JWT claims: %+v", claims)
	}
}

func TestCLIConduktor(t *testing.T) {
	dir := t.TempDir()
	ordersPath := filepath.Join(dir, "orders.openapi.yaml")
	paymentsPath := filepath.Join(dir, "payments.openapi.yaml")
	if err := os.WriteFile(ordersPath, api.Orders, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paymentsPath, api.Payments, 0o644); err != nil {
		t.Fatal(err)
	}

	// Missing positional args exits with exitUsage.
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"conduktor"}, &out, &errBuf); code != exitUsage {
		t.Fatalf("hok conduktor with no args exit = %d, want %d", code, exitUsage)
	}

	// Default multi-service run with custom flags and -out file.
	outFile := filepath.Join(dir, "conduktor-gitops.yaml")
	out.Reset()
	errBuf.Reset()
	code := run(context.Background(), []string{
		"conduktor",
		"-cluster", "c1",
		"-owner", "commerce",
		"-env", "dev",
		"-partitions", "8",
		"-replication-factor", "2",
		"-mask-fields", "items",
		"-out", outFile,
		ordersPath,
		paymentsPath,
	}, &out, &errBuf)
	if code != exitOK {
		t.Fatalf("hok conduktor exit = %d: %s", code, errBuf.String())
	}
	raw, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var kinds []string
	for {
		var doc map[string]any
		if err := dec.Decode(&doc); err != nil {
			if err.Error() == "EOF" {
				break
			}
			t.Fatalf("decode emitted YAML: %v", err)
		}
		k, _ := doc["kind"].(string)
		kinds = append(kinds, k)
	}
	for _, want := range []string{"Application", "ApplicationInstance", "Topic", "Interceptor"} {
		if !strings.Contains(strings.Join(kinds, ","), want) {
			t.Errorf("emitted kinds %v missing %q", kinds, want)
		}
	}
	text := string(raw)
	for _, snippet := range []string{
		"cluster: c1",
		"owner: commerce",
		"name: orders-dev",
		"name: payments-dev",
		"http.bridge-state.orders",
		"cleanup.policy: compact",
		`max.message.bytes: "8388608"`,
		"io.conduktor.gateway.interceptor.FieldLevelDataMaskingPlugin",
		"- customerId",
		"- items",
	} {
		if !strings.Contains(text, snippet) {
			t.Errorf("emitted YAML missing %q:\n%s", snippet, text)
		}
	}

	// Verify -protect=false omits Gateway Interceptor documents.
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"conduktor", "-protect=false", ordersPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("hok conduktor -protect=false exit = %d: %s", code, errBuf.String())
	}
	if strings.Contains(out.String(), "kind: Interceptor") {
		t.Fatalf("expected no Interceptor documents with -protect=false:\n%s", out.String())
	}

	// Verify explicit invalid -partitions 0 or -replication-factor 0 exits with exitUsage.
	for _, badFlags := range [][]string{
		{"conduktor", "-partitions", "0", ordersPath},
		{"conduktor", "-replication-factor", "0", ordersPath},
		{"conduktor", "-partitions", "-1", ordersPath},
	} {
		out.Reset()
		errBuf.Reset()
		if code := run(context.Background(), badFlags, &out, &errBuf); code != exitUsage {
			t.Fatalf("hok %v exit = %d, want %d", badFlags, code, exitUsage)
		}
	}

	// Verify -mask-vcluster scopes masking interceptor to vCluster.
	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"conduktor", "-mask-vcluster", "ai-agents", ordersPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("hok conduktor -mask-vcluster exit = %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "vCluster: ai-agents") {
		t.Fatalf("expected vCluster: ai-agents in output:\n%s", out.String())
	}
}

func TestCLISchemasAvroAndProtobufFormats(t *testing.T) {
	dir := t.TempDir()
	ordersPath := filepath.Join(dir, "orders.openapi.yaml")
	if err := os.WriteFile(ordersPath, api.Orders, 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"schemas", "-format", "avro", ordersPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("hok schemas -format avro exit = %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), `"schemaType": "AVRO"`) || !strings.Contains(out.String(), `"namespace": "io.conduktor.hok.orders"`) {
		t.Fatalf("unexpected avro schemas output:\n%s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"schemas", "-format", "protobuf", ordersPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("hok schemas -format protobuf exit = %d: %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), `"schemaType": "PROTOBUF"`) || !strings.Contains(out.String(), `syntax = \"proto3\";`) {
		t.Fatalf("unexpected protobuf schemas output:\n%s", out.String())
	}

	// Register Avro schema via CLI against mock Schema Registry
	var gotType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			SchemaType string `json:"schemaType"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotType = body.SchemaType
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_, _ = w.Write([]byte(`{"id":303}`))
	}))
	defer srv.Close()

	out.Reset()
	errBuf.Reset()
	if code := run(context.Background(), []string{"schemas", "-format", "avro", "-register", srv.URL, ordersPath}, &out, &errBuf); code != exitOK {
		t.Fatalf("hok schemas -format avro -register exit = %d: %s", code, errBuf.String())
	}
	if gotType != "AVRO" || !strings.Contains(out.String(), "303") {
		t.Fatalf("expected AVRO registration ID 303, gotType=%q out=%s", gotType, out.String())
	}
}
