package conduktor_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/conduktor"
)

func TestReviewWave2PolymorphicMaskingUnionAndCollisions(t *testing.T) {
	t.Run("polymorphic nested oneOf fields are detected for PII masking", func(t *testing.T) {
		polySpec := []byte(`
openapi: 3.0.3
info: { title: Profiles, version: 1.0.0 }
paths:
  /profiles:
    post:
      operationId: createProfile
      responses:
        '201':
          description: Created
          content:
            application/json:
              schema:
                type: object
                required: [id, profile]
                properties:
                  id: { type: string }
                  profile:
                    oneOf:
                      - type: object
                        required: [email]
                        properties:
                          email: { type: string }
                      - type: object
                        required: [phone]
                        properties:
                          phone: { type: string }
      x-conduktor-event:
        on: 201
        topic: profiles.events
        type: ProfileCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          profile: $.response.body.profile
`)
		bundle, err := conduktor.Generate(conduktor.Options{
			Protect:      true,
			MaskVCluster: "ai-agents",
		}, conduktor.ServiceInput{Service: "profiles", Raw: polySpec})
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		rawYAML, err := bundle.MarshalYAML()
		if err != nil {
			t.Fatal(err)
		}
		docs := decodeAllYAML(t, rawYAML)
		var foundMask bool
		for _, d := range docs {
			if d.Kind != "Interceptor" || d.Spec["pluginClass"] != conduktor.PluginFieldLevelDataMasking {
				continue
			}
			foundMask = true
			scope := d.Metadata["scope"].(map[string]any)
			if scope["vCluster"] != "ai-agents" {
				t.Errorf("scope = %+v, want vCluster=ai-agents", scope)
			}
			cfg := d.Spec["config"].(map[string]any)
			pol := cfg["policies"].([]any)[0].(map[string]any)
			var fields []string
			for _, f := range pol["fields"].([]any) {
				fields = append(fields, f.(string))
			}
			if !slices.Contains(fields, "profile.email") || !slices.Contains(fields, "profile.phone") {
				t.Fatalf("masked fields = %v, want profile.email and profile.phone", fields)
			}
		}
		if !foundMask {
			t.Fatal("expected FieldLevelDataMaskingPlugin interceptor to be emitted for polymorphic profile")
		}
	})

	t.Run("multi-operation same-topic schema uses anyOf/dedup instead of mutually-exclusive oneOf", func(t *testing.T) {
		multiOpSpec := []byte(`
openapi: 3.0.3
info: { title: Wave, version: 1.0.0 }
paths:
  /sync:
    post:
      operationId: chargeSync
      responses:
        '201':
          description: ok
          content:
            application/json:
              schema:
                type: object
                required: [id, accountId, amountCents]
                properties:
                  id: { type: string }
                  accountId: { type: string }
                  amountCents: { type: integer }
      x-conduktor-event:
        on: 201
        topic: debit.events
        type: ChargedSync
        key: $.response.body.accountId
        value:
          id: $.response.body.id
          accountId: $.response.body.accountId
          amountCents: $.response.body.amountCents
  /async:
    post:
      operationId: chargeAsync
      x-conduktor-mode: async
      responses:
        '201':
          description: ok
          content:
            application/json:
              schema:
                type: object
                required: [id, accountId, amountCents, note]
                properties:
                  id: { type: string }
                  accountId: { type: string }
                  amountCents: { type: integer }
                  note: { type: string }
      x-conduktor-event:
        on: 201
        topic: debit.events
        type: ChargedAsync
        key: $.response.body.accountId
        value:
          id: $.response.body.id
          accountId: $.response.body.accountId
          amountCents: $.response.body.amountCents
`)
		bundle, err := conduktor.Generate(conduktor.Options{Protect: true},
			conduktor.ServiceInput{Service: "wave", Raw: multiOpSpec})
		if err != nil {
			t.Fatal(err)
		}
		rawYAML, _ := bundle.MarshalYAML()
		docs := decodeAllYAML(t, rawYAML)
		for _, d := range docs {
			if d.Kind != "Interceptor" || d.Spec["pluginClass"] != conduktor.PluginDataQuality {
				continue
			}
			rules := d.Spec["config"].(map[string]any)["rules"].(map[string]any)
			for _, rv := range rules {
				schemaStr := rv.(map[string]any)["schema"].(string)
				var parsed map[string]any
				if err := json.Unmarshal([]byte(schemaStr), &parsed); err != nil {
					t.Fatal(err)
				}
				if _, hasOneOf := parsed["oneOf"]; hasOneOf {
					t.Fatalf("combined topic schema must not use mutually-exclusive oneOf:\n%s", schemaStr)
				}
			}
		}
	})

	t.Run("shared event topic across services is rejected", func(t *testing.T) {
		_, err := conduktor.Generate(conduktor.Options{Protect: true},
			conduktor.ServiceInput{Service: "alpha", Raw: api.Orders},
			conduktor.ServiceInput{Service: "beta", Raw: api.Orders},
		)
		if err == nil || !strings.Contains(err.Error(), "orders.events") {
			t.Fatalf("expected shared topic ownership error, got %v", err)
		}
	})

	t.Run("distinct topics with colliding slugs produce unique interceptor names", func(t *testing.T) {
		hyphenOrders := []byte(strings.ReplaceAll(string(api.Orders), "orders.events", "orders-events"))
		bundle, err := conduktor.Generate(conduktor.Options{Protect: true},
			conduktor.ServiceInput{Service: "alpha", Raw: api.Orders},
			conduktor.ServiceInput{Service: "beta", Raw: hyphenOrders},
		)
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		rawYAML, _ := bundle.MarshalYAML()
		docs := decodeAllYAML(t, rawYAML)
		seenNames := map[string]bool{}
		for _, d := range docs {
			if d.Kind != "Interceptor" {
				continue
			}
			name := d.Metadata["name"].(string)
			if seenNames[name] {
				t.Fatalf("duplicate Interceptor metadata.name %q", name)
			}
			seenNames[name] = true
		}
		if len(seenNames) != 4 {
			t.Fatalf("got %d distinct interceptor names, want 4: %v", len(seenNames), seenNames)
		}
	})
}
