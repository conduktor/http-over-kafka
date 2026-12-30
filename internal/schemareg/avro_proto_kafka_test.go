package schemareg_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/schemareg"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { kafkatest.Main(m) }

func signerForRole(t *testing.T, role identity.Role) *identity.Signer {
	t.Helper()
	signing, _, err := identity.Generate("sr-test-" + string(role))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(identity.SigningKeyEnv(role), signing)
	s, err := identity.SignerFromEnv(role)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAvroAndProtobufBinaryRoundTrip(t *testing.T) {
	schema := &asyncapi.JSONSchema{
		Type:        "object",
		Description: "OrderCreated domain event",
		Required:    []string{"id", "amountCents", "discountRatio", "paid", "tags", "shipping"},
		Properties: map[string]*asyncapi.JSONSchema{
			"id":            {Type: "string"},
			"amountCents":   {Type: "integer"},
			"discountRatio": {Type: "number"},
			"paid":          {Type: "boolean"},
			"notes":         {Type: []string{"string", "null"}},
			"tags":          {Type: "array", Items: &asyncapi.JSONSchema{Type: "string"}},
			"scores":        {Type: "array", Items: &asyncapi.JSONSchema{Type: "integer"}},
			"shipping": {
				Type:     "object",
				Required: []string{"country", "priority"},
				Properties: map[string]*asyncapi.JSONSchema{
					"country":  {Type: "string"},
					"priority": {Type: "integer"},
				},
			},
		},
	}

	payloadNonNull := []byte(`{
		"id":"ord-100",
		"amountCents":12599,
		"discountRatio":0.15,
		"paid":true,
		"notes":"leave at front desk",
		"tags":["vip","express"],
		"scores":[10,-5,42],
		"shipping":{"country":"FR","priority":1}
	}`)
	payloadNullOptional := []byte(`{
		"id":"ord-101",
		"amountCents":-500,
		"discountRatio":0.0,
		"paid":false,
		"notes":null,
		"tags":[],
		"scores":[],
		"shipping":{"country":"US","priority":2}
	}`)

	// 1. Avro schema + binary round-trip
	avroRec, avscBytes, err := asyncapi.DeriveAvroSchema("orders-api", "OrderCreated", schema)
	if err != nil {
		t.Fatalf("DeriveAvroSchema: %v", err)
	}
	if !json.Valid(avscBytes) || !strings.Contains(string(avscBytes), `"namespace":"io.conduktor.hok.orders_api"`) {
		t.Fatalf("invalid avsc JSON: %s", avscBytes)
	}
	if !strings.Contains(string(avscBytes), `"default":null`) {
		t.Fatalf("expected nullable union default:null in avsc: %s", avscBytes)
	}

	for _, tc := range []struct {
		name     string
		raw      []byte
		wantNote any
		wantAmt  int64
	}{
		{"non-null", payloadNonNull, "leave at front desk", 12599},
		{"null-optional", payloadNullOptional, nil, -500},
	} {
		bin, err := asyncapi.EncodeAvroBinary(avroRec, tc.raw)
		if err != nil {
			t.Fatalf("EncodeAvroBinary(%s): %v", tc.name, err)
		}
		got, err := asyncapi.DecodeAvroBinary(avroRec, bin)
		if err != nil {
			t.Fatalf("DecodeAvroBinary(%s): %v", tc.name, err)
		}
		if got["amountCents"] != tc.wantAmt || got["notes"] != tc.wantNote {
			t.Fatalf("Avro round-trip(%s) mismatch: got=%+v", tc.name, got)
		}
		ship, _ := got["shipping"].(map[string]any)
		if ship == nil || ship["country"] == "" {
			t.Fatalf("Avro nested record mismatch: %+v", got["shipping"])
		}
	}

	// 2. Protobuf proto3 schema + binary round-trip
	protoMsg, protoText, err := asyncapi.DeriveProtoSchema("orders-api", "OrderCreated", schema)
	if err != nil {
		t.Fatalf("DeriveProtoSchema: %v", err)
	}
	for _, want := range []string{
		`syntax = "proto3";`,
		`package io.conduktor.hok.orders_api;`,
		`message OrderCreated {`,
		`optional string notes =`,
		`repeated string tags =`,
		`repeated int64 scores =`,
	} {
		if !strings.Contains(protoText, want) {
			t.Fatalf("proto3 text missing %q:\n%s", want, protoText)
		}
	}

	for _, tc := range []struct {
		name     string
		raw      []byte
		wantNote any
		wantAmt  int64
	}{
		{"non-null", payloadNonNull, "leave at front desk", 12599},
		{"null-optional", payloadNullOptional, nil, -500},
	} {
		bin, err := asyncapi.EncodeProtoBinary(protoMsg, tc.raw)
		if err != nil {
			t.Fatalf("EncodeProtoBinary(%s): %v", tc.name, err)
		}
		got, err := asyncapi.DecodeProtoBinary(protoMsg, bin)
		if err != nil {
			t.Fatalf("DecodeProtoBinary(%s): %v", tc.name, err)
		}
		if got["amountCents"] != tc.wantAmt || got["notes"] != tc.wantNote {
			t.Fatalf("Protobuf round-trip(%s) mismatch: got=%+v", tc.name, got)
		}
	}
}

func TestDeriverKafkaAvroToProtobufHotReloadWithConfluentWireFormat(t *testing.T) {
	brokers := kafkatest.Brokers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	var (
		mu       sync.Mutex
		regCalls []struct {
			Subject    string
			SchemaType string
			Schema     string
			ID         int
		}
	)
	srSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SchemaType string `json:"schemaType"`
			Schema     string `json:"schema"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		subj := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/subjects/"), "/versions")
		mu.Lock()
		id := 42
		if req.SchemaType == "PROTOBUF" {
			id = 77
		}
		regCalls = append(regCalls, struct {
			Subject    string
			SchemaType string
			Schema     string
			ID         int
		}{Subject: subj, SchemaType: req.SchemaType, Schema: req.Schema, ID: id})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	}))
	defer srSrv.Close()

	specTemplate := func(format string) []byte {
		return []byte(`openapi: 3.0.3
info:
  title: Billing
  version: "1.0"
paths:
  /invoices:
    post:
      operationId: createInvoice
      x-conduktor-event:
        on: 201
        topic: billing.invoices.v1
        type: InvoiceCreated
        format: ` + format + `
        key: $.response.body.id
        value:
          id: $.response.body.id
          totalCents: $.response.body.totalCents
          paid: $.response.body.paid
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              properties:
                totalCents: {type: integer}
      responses:
        "201":
          description: Created
          content:
            application/json:
              schema:
                type: object
                required: [id, totalCents, paid]
                properties:
                  id: {type: string}
                  totalCents: {type: integer}
                  paid: {type: boolean}
`)
	}

	const svcName = "billing-sr"
	avroRaw := specTemplate("avro")
	svcAvro, err := apispec.Load(svcName, avroRaw)
	if err != nil {
		t.Fatalf("Load avro spec: %v", err)
	}

	srClient, err := schemareg.NewClient(schemareg.Config{
		URL:        srSrv.URL,
		WireFormat: schemareg.WireFormatConfluent,
	})
	if err != nil {
		t.Fatalf("schemareg.NewClient: %v", err)
	}

	regsAvro, err := schemareg.RegisterServiceSchemas(ctx, srClient, svcAvro, avroRaw)
	if err != nil {
		t.Fatalf("RegisterServiceSchemas(avro): %v", err)
	}
	if len(regsAvro) != 1 || regsAvro[0].SchemaID != 42 || regsAvro[0].SchemaType != "AVRO" {
		t.Fatalf("unexpected avro registration: %+v", regsAvro)
	}
	encAvro, err := schemareg.BuildPayloadEncoder(svcAvro, avroRaw, regsAvro, srClient.BaseURL(), srClient.WireFormat())
	if err != nil {
		t.Fatalf("BuildPayloadEncoder(avro): %v", err)
	}

	// Provision result + event topics on Kafka 4.4.0.
	adminCl, err := kgo.NewClient(kafkaenv.ClientOpts(brokers,
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)...)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer adminCl.Close()
	topics := append([]kafkaenv.Topic{kafkaenv.ResultTopic(svcName, 1)}, events.Topics(svcAvro, 1, events.DefaultDedupWindow)...)
	if err := kafkaenv.EnsureTopics(ctx, kadm.NewClient(adminCl), topics...); err != nil {
		t.Fatalf("EnsureTopics: %v", err)
	}

	gwSigner := signerForRole(t, identity.RoleGateway)
	brSigner := signerForRole(t, identity.RoleBridge)

	d, err := events.New(events.Config{
		Brokers:     brokers,
		Service:     svcAvro,
		Instance:    "d-sr-1",
		BridgeKeys:  brSigner.Self(),
		GatewayKeys: gwSigner.Self(),
		Encoder:     encAvro,
	})
	if err != nil {
		t.Fatalf("events.New: %v", err)
	}
	runCtx, stopDeriver := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- d.Run(runCtx) }()
	defer func() {
		stopDeriver()
		<-done
	}()

	kafkatest.Eventually(t, 10*time.Second, d.Ready, "deriver ready")

	produceResult := func(reqID, invID string, total int64) {
		now := time.Now().UTC()
		cmd := wire.Command{
			V:            wire.Version,
			RequestID:    reqID,
			Service:      svcName,
			OperationID:  "createInvoice",
			Method:       http.MethodPost,
			PathTemplate: "/invoices",
			Path:         "/invoices",
			Caller:       wire.Caller{Application: "checkout", Instance: "checkout-1"},
			Body:         wire.NewBody([]byte(`{"totalCents":2500}`)),
			ReplyTo:      wire.ReplyTopic("gw-1"),
			Deadline:     now.Add(5 * time.Second),
			IssuedAt:     now,
			ExpiresAt:    now.Add(time.Minute),
		}
		resBody, _ := json.Marshal(map[string]any{"id": invID, "totalCents": total, "paid": true})
		res, nerr := wire.NewResult(cmd, wire.Response{
			V:         wire.Version,
			RequestID: reqID,
			Status:    http.StatusCreated,
			Body:      wire.NewBody(resBody),
		}, now)
		if nerr != nil {
			t.Fatalf("NewResult: %v", nerr)
		}
		rec, rerr := wire.EncodeResult(res, brSigner)
		if rerr != nil {
			t.Fatalf("EncodeResult: %v", rerr)
		}
		if err := adminCl.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("ProduceSync result: %v", err)
		}
	}

	evConsumer, err := kgo.NewClient(kafkaenv.ClientOpts(brokers,
		kgo.ConsumeTopics("billing.invoices.v1"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)...)
	if err != nil {
		t.Fatalf("event consumer: %v", err)
	}
	defer evConsumer.Close()

	nextEvent := func() *kgo.Record {
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			pctx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
			fs := evConsumer.PollFetches(pctx)
			pcancel()
			var got *kgo.Record
			fs.EachRecord(func(r *kgo.Record) {
				if !r.Attrs.IsControl() && got == nil {
					got = r
				}
			})
			if got != nil {
				return got
			}
		}
		t.Fatal("timed out waiting for derived Kafka event")
		return nil
	}

	// Phase 1: Produce Result #1 -> verify Avro + Confluent Wire Format [0x00, 0,0,0,42, ...]
	produceResult(wire.NewRequestID(), "inv-avro-1", 4999)
	rec1 := nextEvent()

	hdr1 := map[string]string{}
	for _, h := range rec1.Headers {
		hdr1[h.Key] = string(h.Value)
	}
	if hdr1["content-type"] != schemareg.ContentTypeAvro || hdr1["hok-schema-id"] != "42" || hdr1["hok-schema-format"] != "avro" {
		t.Fatalf("unexpected Avro headers: %+v", hdr1)
	}
	if hdr1["ce_dataschema"] != srSrv.URL+"/schemas/ids/42" {
		t.Fatalf("unexpected ce_dataschema: %q", hdr1["ce_dataschema"])
	}

	sid1, rawAvroPayload, err := schemareg.ParseConfluentWire(schemareg.SchemaTypeAvro, rec1.Value)
	if err != nil || sid1 != 42 {
		t.Fatalf("ParseConfluentWire(AVRO): id=%d err=%v", sid1, err)
	}
	derivedAvro, err := asyncapi.DeriveEventSchemas(svcAvro, avroRaw)
	if err != nil {
		t.Fatal(err)
	}
	avroSchema, _, err := derivedAvro[0].AvroSchema()
	if err != nil {
		t.Fatal(err)
	}
	decodedAvro, err := asyncapi.DecodeAvroBinary(avroSchema, rawAvroPayload)
	if err != nil {
		t.Fatalf("DecodeAvroBinary from Kafka event: %v", err)
	}
	if decodedAvro["id"] != "inv-avro-1" || decodedAvro["totalCents"] != int64(4999) || decodedAvro["paid"] != true {
		t.Fatalf("decoded Avro payload mismatch: %+v", decodedAvro)
	}

	// Phase 2: Live hot-reload Deriver to format: protobuf -> Schema Registry ID 77!
	protoRaw := specTemplate("protobuf")
	svcProto, err := apispec.Load(svcName, protoRaw)
	if err != nil {
		t.Fatalf("Load proto spec: %v", err)
	}
	regsProto, err := schemareg.RegisterServiceSchemas(ctx, srClient, svcProto, protoRaw)
	if err != nil {
		t.Fatalf("RegisterServiceSchemas(protobuf): %v", err)
	}
	if len(regsProto) != 1 || regsProto[0].SchemaID != 77 || regsProto[0].SchemaType != "PROTOBUF" {
		t.Fatalf("unexpected proto registration: %+v", regsProto)
	}
	encProto, err := schemareg.BuildPayloadEncoder(svcProto, protoRaw, regsProto, srClient.BaseURL(), srClient.WireFormat())
	if err != nil {
		t.Fatalf("BuildPayloadEncoder(protobuf): %v", err)
	}
	if err := d.UpdateSpecWithEncoder(ctx, svcProto, 1, encProto); err != nil {
		t.Fatalf("UpdateSpecWithEncoder: %v", err)
	}

	produceResult(wire.NewRequestID(), "inv-proto-2", 8900)
	rec2 := nextEvent()

	hdr2 := map[string]string{}
	for _, h := range rec2.Headers {
		hdr2[h.Key] = string(h.Value)
	}
	if hdr2["content-type"] != schemareg.ContentTypeProtobuf || hdr2["hok-schema-id"] != "77" || hdr2["hok-schema-format"] != "protobuf" {
		t.Fatalf("unexpected Protobuf headers: %+v", hdr2)
	}
	sid2, rawProtoPayload, err := schemareg.ParseConfluentWire(schemareg.SchemaTypeProtobuf, rec2.Value)
	if err != nil || sid2 != 77 {
		t.Fatalf("ParseConfluentWire(PROTOBUF): id=%d err=%v", sid2, err)
	}
	derivedProto, err := asyncapi.DeriveEventSchemas(svcProto, protoRaw)
	if err != nil {
		t.Fatal(err)
	}
	protoMsgSchema, _, err := derivedProto[0].ProtoSchema()
	if err != nil {
		t.Fatal(err)
	}
	decodedProto, err := asyncapi.DecodeProtoBinary(protoMsgSchema, rawProtoPayload)
	if err != nil {
		t.Fatalf("DecodeProtoBinary from Kafka event: %v", err)
	}
	if decodedProto["id"] != "inv-proto-2" || decodedProto["totalCents"] != int64(8900) || decodedProto["paid"] != true {
		t.Fatalf("decoded Protobuf payload mismatch: %+v", decodedProto)
	}
}
