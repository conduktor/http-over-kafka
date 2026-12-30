package strimzi_test

import (
	"bytes"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/strimzi"
	"gopkg.in/yaml.v3"
)

var dns1123SubdomainRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*$`)

func TestGenerateStrimziTopicsAndLeastPrivilegeUsers(t *testing.T) {
	readModelSpec := []byte(`
openapi: 3.0.3
info:
  title: Catalog API
  version: "1.0"
paths:
  /items:
    post:
      operationId: createItem
      x-conduktor-mode: async
      x-conduktor-event:
        on: 201
        topic: catalog.events
        type: ItemCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
      responses:
        "201":
          description: Created
  /items/{id}:
    get:
      operationId: getItem
      x-conduktor-read-model:
        topic: catalog.compacted
        keyFrom: $.request.pathParams.id
      parameters:
        - name: id
          in: path
          required: true
          schema:
            type: string
      responses:
        "200":
          description: OK
`)

	opts := strimzi.Options{
		Cluster:                   "ocp-kafka",
		Namespace:                 "kafka",
		Partitions:                6,
		ReplicationFactor:         3,
		DedupWindow:               14 * 24 * time.Hour,
		IncludeUsers:              true,
		IncludeAudit:              true,
		AuthType:                  strimzi.AuthTLS,
		StrictObserveACL:          true,
		PreprovisionedRepliesOnly: true,
		GatewayPrefix:             "hok-prod-gateway",
		GatewayReplicas:           2,
	}
	inputs := []strimzi.ServiceInput{
		{Service: "orders", Raw: api.Orders},
		{Service: "payments", Raw: api.Payments},
		{Service: "catalog", Raw: readModelSpec},
	}

	b1, err := strimzi.Generate(opts, inputs...)
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	b2, err := strimzi.Generate(opts, inputs...)
	if err != nil {
		t.Fatalf("second Generate failed: %v", err)
	}

	y1, err := b1.EncodeYAML()
	if err != nil {
		t.Fatalf("EncodeYAML: %v", err)
	}
	y2, err := b2.EncodeYAML()
	if err != nil {
		t.Fatalf("second EncodeYAML: %v", err)
	}
	if !bytes.Equal(y1, y2) {
		t.Fatal("Strimzi manifest generation is not byte-for-byte deterministic")
	}

	byTopicName := map[string]strimzi.KafkaTopicManifest{}
	for _, tm := range b1.Topics {
		if tm.APIVersion != strimzi.APIVersionStrimziV1 {
			t.Errorf("default apiVersion = %q, want %q", tm.APIVersion, strimzi.APIVersionStrimziV1)
		}
		if len(tm.Metadata.Name) > 63 || !dns1123SubdomainRe.MatchString(tm.Metadata.Name) {
			t.Errorf("KafkaTopic metadata.name %q is not a <=63-char DNS-1123 subdomain", tm.Metadata.Name)
		}
		if tm.Metadata.Labels[strimzi.LabelStrimziCluster] != "ocp-kafka" {
			t.Errorf("KafkaTopic %s missing strimzi.io/cluster=ocp-kafka", tm.Metadata.Name)
		}
		byTopicName[tm.Spec.TopicName] = tm
	}

	for _, wantTopic := range []string{
		"http.async-status",
		"http.responses.hok-prod-gateway-0",
		"http.responses.hok-prod-gateway-1",
		"http.requests.orders",
		"http.results.orders",
		"http.bridge-state.orders",
		"http.bridge-layout.orders",
		"http.event-failures.orders",
		"http.event-dedup.orders",
		"orders.events",
		"http.requests.payments",
		"http.bridge-state.payments",
		"http.bridge-layout.payments",
		"catalog.events",
	} {
		if _, ok := byTopicName[wantTopic]; !ok {
			t.Errorf("missing expected Strimzi KafkaTopic for %q", wantTopic)
		}
	}

	// Verify D14 invariant: bridge-state must be pure compact with no retention.ms/bytes, min.insync.replicas=2, unclean=false.
	st := byTopicName["http.bridge-state.orders"]
	if st.Spec.Config["cleanup.policy"] != "compact" || st.Spec.Config["min.insync.replicas"] != "2" || st.Spec.Config["unclean.leader.election.enable"] != "false" {
		t.Errorf("bridge-state config violates D14 durability requirements: %+v", st.Spec.Config)
	}
	if _, bad := st.Spec.Config["retention.ms"]; bad {
		t.Errorf("bridge-state must not set retention.ms: %+v", st.Spec.Config)
	}

	// Verify custom 14-day DedupWindow sets 15-day retention.ms (1296000000).
	if got := byTopicName["http.event-dedup.orders"].Spec.Config["retention.ms"]; got != "1296000000" {
		t.Errorf("event-dedup retention.ms = %q, want 1296000000 (14d + 24h)", got)
	}

	byUser := map[string]strimzi.KafkaUserManifest{}
	for _, u := range b1.Users {
		byUser[u.Metadata.Name] = u
		for _, acl := range u.Spec.Authorization.ACLs {
			if acl.Resource.Type == "cluster" {
				t.Errorf("default modern Kafka ACLs should omit cluster IdempotentWrite on %s", u.Metadata.Name)
			}
		}
	}

	// Gateway must have Read on x-conduktor-read-model topic catalog.compacted, literal reply topics without Create,
	// and under StrictObserveACL=true must NOT have Write on http.results.payments.
	gw := byUser["hok-gateway"]
	var sawReadModelACL, sawPaymentsResultWrite, sawReplyCreate, sawLiteralReply0 bool
	for _, acl := range gw.Spec.Authorization.ACLs {
		if acl.Resource.Type == "topic" && acl.Resource.Name == "catalog.compacted" {
			sawReadModelACL = true
		}
		if acl.Resource.Type == "topic" && acl.Resource.Name == "http.results.payments" {
			sawPaymentsResultWrite = true
		}
		if acl.Resource.Type == "topic" && acl.Resource.Name == "http.responses.hok-prod-gateway-0" && acl.Resource.PatternType == "literal" {
			sawLiteralReply0 = true
		}
		for _, op := range acl.Operations {
			if op == "Create" {
				sawReplyCreate = true
			}
		}
	}
	if !sawReadModelACL || !sawLiteralReply0 || sawReplyCreate || sawPaymentsResultWrite {
		t.Errorf("gateway ACL mismatch: readModel=%v literalReply0=%v replyCreate=%v paymentsResultWrite=%v",
			sawReadModelACL, sawLiteralReply0, sawReplyCreate, sawPaymentsResultWrite)
	}

	// Bridge must have DescribeConfigs on http.bridge-state.orders and transactionalId prefix hok-bridge.orders.
	brOrders := byUser["hok-bridge-orders"]
	var sawStateDescribeConfigs, sawBridgeTxPrefix bool
	for _, acl := range brOrders.Spec.Authorization.ACLs {
		if acl.Resource.Type == "topic" && acl.Resource.Name == "http.bridge-state.orders" {
			for _, op := range acl.Operations {
				if op == "DescribeConfigs" {
					sawStateDescribeConfigs = true
				}
			}
		}
		if acl.Resource.Type == "transactionalId" && acl.Resource.Name == "hok-bridge.orders." && acl.Resource.PatternType == "prefix" {
			sawBridgeTxPrefix = true
		}
		if strings.Contains(acl.Resource.Name, "payments") {
			t.Errorf("hok-bridge-orders leaked ACL referencing payments: %+v", acl)
		}
	}
	if !sawStateDescribeConfigs || !sawBridgeTxPrefix {
		t.Errorf("hok-bridge-orders missing DescribeConfigs (%v) or transactionalId prefix (%v)", sawStateDescribeConfigs, sawBridgeTxPrefix)
	}

	// Audit user must be strictly read-only.
	for _, acl := range byUser["hok-audit"].Spec.Authorization.ACLs {
		for _, op := range acl.Operations {
			if op != "Read" && op != "Describe" {
				t.Errorf("hok-audit must be read-only, found operation %q on %+v", op, acl.Resource)
			}
		}
	}

	dec := yaml.NewDecoder(bytes.NewReader(y1))
	var docCount int
	for {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			break
		}
		docCount++
	}
	if docCount != len(b1.Topics)+len(b1.Users) {
		t.Errorf("decoded %d YAML docs, want %d", docCount, len(b1.Topics)+len(b1.Users))
	}
}

func TestRF2DurabilityLegacyAPIVersionDefaultModeAndCollisions(t *testing.T) {
	longPrefix := strings.Repeat("a", 60)
	specA := []byte(`
openapi: 3.0.3
info: { title: A, version: "1" }
paths:
  /a:
    post:
      operationId: createA
      x-conduktor-event:
        on: 201
        topic: ` + longPrefix + `_topic_one
        type: ACreated
        key: $.response.body.id
        value: { id: $.response.body.id }
      responses: { "201": { description: ok } }
`)
	specB := []byte(`
openapi: 3.0.3
info: { title: B, version: "1" }
paths:
  /b:
    post:
      operationId: createB
      x-conduktor-event:
        on: 201
        topic: ` + longPrefix + `_topic_two
        type: BCreated
        key: $.response.body.id
        value: { id: $.response.body.id }
      responses: { "201": { description: ok } }
`)

	b, err := strimzi.Generate(strimzi.Options{
		APIVersion:           "v1beta2",
		ReplicationFactor:    2,
		DefaultMode:          apispec.ModeObserve,
		StrictObserveACL:     true,
		ProvisionAllDerivers: true,
		IncludeUsers:         true,
	},
		strimzi.ServiceInput{Service: "order-a", Raw: specA},
		strimzi.ServiceInput{Service: "order--a", Raw: specB},
		strimzi.ServiceInput{Service: "payments", Raw: api.Payments},
	)
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}

	seenTopics := map[string]bool{}
	for _, tm := range b.Topics {
		if tm.APIVersion != strimzi.APIVersionStrimziV1Beta2 {
			t.Errorf("apiVersion = %q, want v1beta2", tm.APIVersion)
		}
		if seenTopics[tm.Metadata.Name] {
			t.Fatalf("duplicate KafkaTopic metadata.name %q", tm.Metadata.Name)
		}
		seenTopics[tm.Metadata.Name] = true
		if tm.Spec.TopicName == "http.bridge-state.payments" && tm.Spec.Config["min.insync.replicas"] != "2" {
			t.Errorf("RF=2 bridge-state must set min.insync.replicas=2: %+v", tm.Spec.Config)
		}
	}

	seenUsers := map[string]bool{}
	for _, u := range b.Users {
		if seenUsers[u.Metadata.Name] {
			t.Fatalf("duplicate KafkaUser metadata.name %q", u.Metadata.Name)
		}
		seenUsers[u.Metadata.Name] = true
	}
	for _, wantUser := range []string{"hok-bridge-order-a", "hok-bridge-order--a", "hok-deriver-payments"} {
		if !seenUsers[wantUser] {
			t.Errorf("expected KafkaUser %q (have %v)", wantUser, seenUsers)
		}
	}

	// DefaultMode=observe must grant hok-gateway Write on http.results.payments even under StrictObserveACL=true.
	var sawPaymentsObserveWrite bool
	for _, u := range b.Users {
		if u.Metadata.Name == "hok-gateway" {
			for _, acl := range u.Spec.Authorization.ACLs {
				if acl.Resource.Name == "http.results.payments" {
					sawPaymentsObserveWrite = true
				}
			}
		}
	}
	if !sawPaymentsObserveWrite {
		t.Error("DefaultMode=observe should grant hok-gateway Write ACL on http.results.payments")
	}

	// Invalid cluster label or namespace must fail validation.
	if _, err := strimzi.Generate(strimzi.Options{Cluster: "bad/cluster"}, strimzi.ServiceInput{Service: "orders", Raw: api.Orders}); err == nil {
		t.Error("expected invalid cluster label to fail")
	}
	if _, err := strimzi.Generate(strimzi.Options{Namespace: "Bad_NS"}, strimzi.ServiceInput{Service: "orders", Raw: api.Orders}); err == nil {
		t.Error("expected invalid namespace to fail")
	}
}
