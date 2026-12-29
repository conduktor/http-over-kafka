package asyncapi_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"gopkg.in/yaml.v3"
)

func TestDeriveEventSchemasOrders(t *testing.T) {
	svc, err := apispec.Load("orders", api.Orders)
	if err != nil {
		t.Fatalf("apispec.Load(orders): %v", err)
	}
	events, err := asyncapi.DeriveEventSchemas(svc, api.Orders)
	if err != nil {
		t.Fatalf("DeriveEventSchemas: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("len(events) = %d, want 1", len(events))
	}

	ev := events[0]
	if ev.EventType != "OrderCreated" || ev.Topic != "orders.events" || ev.OperationID != "createOrder" {
		t.Fatalf("unexpected DerivedEvent metadata: %+v", ev)
	}
	if ev.CloudEventSource != "/services/orders/operations/createOrder" {
		t.Fatalf("CloudEventSource = %q", ev.CloudEventSource)
	}
	if ev.KeySchema == nil || ev.KeySchema.Type != "string" {
		t.Fatalf("KeySchema = %+v, want {type: string}", ev.KeySchema)
	}

	ps := ev.PayloadSchema
	if ps.Schema != asyncapi.SchemaDraft202012 {
		t.Fatalf("$schema = %q, want %q", ps.Schema, asyncapi.SchemaDraft202012)
	}
	if ps.Type != "object" {
		t.Fatalf("PayloadSchema.Type = %v, want object", ps.Type)
	}
	if len(ps.Required) != 3 || strings.Join(ps.Required, ",") != "customerId,id,items" {
		t.Fatalf("Required = %v, want [customerId id items]", ps.Required)
	}

	// id: $.response.body.id -> Order allOf second branch {type: string}
	if idProp := ps.Properties["id"]; idProp == nil || idProp.Type != "string" {
		t.Fatalf("properties.id = %+v, want string", idProp)
	}
	// customerId: $.request.body.customerId -> {type: string, minLength: 1}
	custProp := ps.Properties["customerId"]
	if custProp == nil || custProp.Type != "string" || custProp.MinLength == nil || *custProp.MinLength != 1 {
		t.Fatalf("properties.customerId = %+v, want string minLength=1", custProp)
	}
	// items: $.request.body.items -> {type: array, minItems: 1, items: Item}
	itemsProp := ps.Properties["items"]
	if itemsProp == nil || itemsProp.Type != "array" || itemsProp.MinItems == nil || *itemsProp.MinItems != 1 {
		t.Fatalf("properties.items = %+v, want array minItems=1", itemsProp)
	}
	itemObj := itemsProp.Items
	if itemObj == nil || itemObj.Type != "object" {
		t.Fatalf("items.items = %+v, want resolved Item object", itemObj)
	}
	if sku := itemObj.Properties["sku"]; sku == nil || sku.Type != "string" || sku.MinLength == nil || *sku.MinLength != 1 {
		t.Fatalf("Item.sku = %+v, want string minLength=1", sku)
	}
	if qty := itemObj.Properties["quantity"]; qty == nil || qty.Type != "integer" || qty.Minimum == nil || *qty.Minimum != 1 {
		t.Fatalf("Item.quantity = %+v, want integer minimum=1", qty)
	}
}

func TestGenerateAsyncAPI30OrdersAndMultiService(t *testing.T) {
	doc, err := asyncapi.Generate(asyncapi.ServiceInput{
		Filename: "api/orders.openapi.yaml",
		Raw:      api.Orders,
	})
	if err != nil {
		t.Fatalf("Generate(orders): %v", err)
	}
	if doc.AsyncAPI != "3.0.0" {
		t.Fatalf("AsyncAPI = %q, want 3.0.0", doc.AsyncAPI)
	}

	ch, ok := doc.Channels["orders.events"]
	if !ok || ch.Address != "orders.events" {
		t.Fatalf("channel orders.events = %+v", ch)
	}
	if ref := ch.Messages["OrderCreated"]; ref == nil || ref.Ref != "#/components/messages/OrderCreated" {
		t.Fatalf("channel message ref = %+v", ref)
	}

	op, ok := doc.Operations["sendOrderCreated"]
	if !ok || op.Action != "send" || op.Channel.Ref != "#/channels/orders.events" {
		t.Fatalf("sendOrderCreated operation = %+v", op)
	}

	msg, ok := doc.Components.Messages["OrderCreated"]
	if !ok || msg.Payload.Ref != "#/components/schemas/OrderCreated" {
		t.Fatalf("OrderCreated message = %+v", msg)
	}
	for _, ceHeader := range []string{"ce_id", "ce_type", "ce_source", "ce_time", "ce_specversion"} {
		if msg.Headers == nil || msg.Headers.Properties[ceHeader] == nil {
			t.Errorf("OrderCreated headers missing CloudEvents header %q", ceHeader)
		}
	}
	if msg.Headers.Properties["ce_type"].Const != "OrderCreated" {
		t.Errorf("ce_type const = %v, want OrderCreated", msg.Headers.Properties["ce_type"].Const)
	}
	if msg.Headers.Properties["ce_source"].Const != "/services/orders/operations/createOrder" {
		t.Errorf("ce_source const = %v", msg.Headers.Properties["ce_source"].Const)
	}

	// Verify both YAML and JSON serialization round-trip cleanly.
	rawYAML, err := doc.MarshalYAML()
	if err != nil {
		t.Fatalf("MarshalYAML: %v", err)
	}
	var parsedYAML map[string]any
	if err := yaml.Unmarshal(rawYAML, &parsedYAML); err != nil {
		t.Fatalf("yaml.Unmarshal: %v", err)
	}
	if parsedYAML["asyncapi"] != "3.0.0" {
		t.Fatalf("YAML asyncapi = %v", parsedYAML["asyncapi"])
	}

	rawJSON, err := doc.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	var parsedJSON map[string]any
	if err := json.Unmarshal(rawJSON, &parsedJSON); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if parsedJSON["asyncapi"] != "3.0.0" {
		t.Fatalf("JSON asyncapi = %v", parsedJSON["asyncapi"])
	}

	// Combine orders + suggested payments into one multi-service AsyncAPI 3.0 contract.
	paySug, err := suggest.Suggest(context.Background(), suggest.Options{
		Service: "payments",
		Spec:    api.Payments,
	})
	if err != nil {
		t.Fatalf("Suggest(payments): %v", err)
	}
	multiDoc, err := asyncapi.Generate(
		asyncapi.ServiceInput{Service: "orders", Raw: api.Orders},
		asyncapi.ServiceInput{Service: "payments", Raw: paySug.YAML},
	)
	if err != nil {
		t.Fatalf("Generate(multi): %v", err)
	}
	if _, ok := multiDoc.Channels["orders.events"]; !ok {
		t.Errorf("multiDoc missing orders.events channel")
	}
	if _, ok := multiDoc.Channels["payments.events"]; !ok {
		t.Errorf("multiDoc missing payments.events channel")
	}
	if _, ok := multiDoc.Operations["sendChargeCreated"]; !ok {
		t.Errorf("multiDoc missing sendChargeCreated operation")
	}
}

func TestDeriveEventSchemasAdvancedExpressions(t *testing.T) {
	specYAML := `openapi: 3.0.3
info:
  title: Inventory
  version: 1.0.0
paths:
  /warehouses/{warehouseId}/shipments:
    parameters:
      - name: warehouseId
        in: path
        required: true
        schema: { type: string, pattern: '^WH-[0-9]+$' }
    post:
      operationId: createShipment
      parameters:
        - name: priority
          in: query
          schema: { type: string, enum: [standard, express] }
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [lines]
              properties:
                note: { type: string, nullable: true }
                lines:
                  type: array
                  items:
                    type: object
                    required: [sku]
                    properties:
                      sku: { type: string, minLength: 3 }
      responses:
        '201':
          description: Created
          headers:
            Location: { schema: { type: string, format: uri } }
          content:
            application/json:
              schema:
                type: object
                required: [id, weightKg]
                properties:
                  id: { type: string, format: uuid }
                  weightKg: { type: number, minimum: 0, exclusiveMinimum: true }
      x-conduktor-event:
        on: 201
        topic: inventory.events
        type: ShipmentCreated
        key: $.request.pathParams.warehouseId
        value:
          id: $.response.body.id
          warehouseId: $.request.pathParams.warehouseId
          priority: $.request.query.priority
          firstSku: $.request.body.lines[0].sku
          note: $.request.body.note
          weightKg: $.response.body.weightKg
          location: $.response.headers.location
          meta:
            version: 1
            kind: shipment
`
	svc, err := apispec.Load("inventory", []byte(specYAML))
	if err != nil {
		t.Fatalf("apispec.Load: %v", err)
	}
	derived, err := asyncapi.DeriveEventSchemas(svc, []byte(specYAML))
	if err != nil {
		t.Fatalf("DeriveEventSchemas: %v", err)
	}
	ps := derived[0].PayloadSchema
	if got := ps.Properties["warehouseId"].Pattern; got != "^WH-[0-9]+$" {
		t.Errorf("warehouseId pattern = %q", got)
	}
	if got := ps.Properties["firstSku"]; got == nil || got.Type != "string" || got.MinLength == nil || *got.MinLength != 3 {
		t.Errorf("firstSku = %+v", got)
	}
	if got := ps.Properties["weightKg"]; got == nil || got.ExclusiveMinimum == nil || *got.ExclusiveMinimum != 0 || got.Minimum != nil {
		t.Errorf("weightKg = %+v, want exclusiveMinimum=0 without minimum", got)
	}
	if got := ps.Properties["note"]; got == nil {
		t.Fatalf("note missing")
	} else if types, ok := got.Type.([]string); !ok || len(types) != 2 || types[0] != "string" || types[1] != "null" {
		t.Errorf("nullable note type = %#v, want [string null]", got.Type)
	}
	if got := ps.Properties["location"]; got == nil || got.Format != "uri" {
		t.Errorf("location = %+v, want format=uri", got)
	}
	meta := ps.Properties["meta"]
	if meta == nil || meta.Type != "object" || meta.Properties["version"].Const != int64(1) || meta.Properties["kind"].Const != "shipment" {
		t.Errorf("nested literal meta = %+v", meta)
	}
}
