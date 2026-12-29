package asyncapi_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

const rawTemplate = `
openapi: 3.1.0
info: { title: Widgets, version: 1.0.0 }
paths:
  /widgets:
    post:
      operationId: createWidget
      responses:
        '201':
          description: success
          content:
            application/json:
              schema: %s
`
const mapping = `      x-conduktor-event:
        topic: widgets.events
        type: WidgetCreated
        on: 201
        key: $.response.body.id
        value: {id: $.response.body.id, content: $.response.body.content}
`

func result(t *testing.T, body string) wire.Result {
	t.Helper()
	now := time.Now()
	id := wire.NewRequestID()
	c := wire.Command{V: wire.Version, RequestID: id, Method: "POST", Service: "widgets", OperationID: "createWidget", Path: "/widgets", PathTemplate: "/widgets", Caller: wire.Caller{Application: "demo", Instance: "one"}, ReplyTo: wire.ReplyTopic("demo"), IssuedAt: now, Deadline: now.Add(time.Second), ExpiresAt: now.Add(time.Minute)}
	r, err := wire.NewResult(c, wire.Response{V: wire.Version, RequestID: id, Status: 201, Body: wire.NewBody([]byte(body))}, now)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestReviewWhole(t *testing.T) {
	defer func() {
		if x := recover(); x != nil {
			t.Errorf("valid whole-body value expression panicked: %v", x)
		}
	}()
	_, err := apispec.Load("widgets", []byte(fmt.Sprintf(rawTemplate, "{type: object}")+strings.Replace(mapping, "$.response.body.content", "$.response.body", 1)))
	if err != nil {
		t.Error(err)
	}
}
func TestReviewPolymorphic(t *testing.T) {
	for _, schema := range []string{
		"{oneOf: [{type: object, properties: {id: {type: string}, content: {type: string}}}, {type: object, properties: {id: {type: integer}, content: {type: number}}}]}",
		"{type: object, properties: {id: {type: integer}, content: {type: [string, integer, 'null']}}}",
		"{type: object, properties: {id: {type: integer}, content: {allOf: [{type: integer}, {type: number}]}}}",
	} {
		raw := []byte(fmt.Sprintf(rawTemplate, schema) + mapping)
		svc, err := apispec.Load("widgets", raw)
		if err != nil {
			t.Fatal(err)
		}
		all, err := asyncapi.DeriveEventSchemas(svc, raw)
		if err != nil {
			t.Fatal(err)
		}
		js, _ := all[0].CompactSchemaJSON()
		body := `{"id":1,"content":42}`
		if strings.Contains(schema, "'null'") {
			body = `{"id":1,"content":null}`
		}
		ev, err := events.Derive(svc, result(t, body))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("input schema %s => event=%s schema=%s", schema, ev.Value, js)
		if strings.Contains(string(js), `"content":{"type":"string"}`) || strings.Contains(string(js), `"content":{"type":"object"}`) || strings.Contains(schema, "'null'") && !strings.Contains(string(js), `"null"`) {
			t.Error("declared type excludes emitted data")
		}
	}
}
func TestReviewSuggestion(t *testing.T) {
	raw := []byte(fmt.Sprintf(rawTemplate, "{type: object, properties: {id: {type: string}, note: {type: string}}}"))
	res, err := suggest.Suggest(t.Context(), suggest.Options{Service: "widgets", Spec: raw})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := apispec.Load("widgets", res.YAML)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.Derive(svc, result(t, `{"id":"x"}`))
	t.Logf("suggested=%v warnings=%v emitted=%t err=%v", res.Suggestions[0].Fields, res.Warnings, ev != nil, err)
	if err != nil {
		t.Fail()
	}
}
func TestReviewScoped(t *testing.T) {
	r := result(t, `{"id":"x"}`)
	for _, role := range []identity.Role{identity.RoleGateway, identity.RoleBridge} {
		key, pub, err := identity.Generate("local")
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv(identity.SigningKeyEnv(role), key)
		signer, err := identity.SignerFromEnv(role)
		if err != nil {
			t.Fatal(err)
		}
		keys, err := identity.ParseTrustedKeys(role, "widgets@"+pub)
		if err != nil {
			t.Fatal(err)
		}
		if role == identity.RoleBridge {
			rec, err := wire.EncodeResult(r, signer)
			if err != nil {
				t.Fatal(err)
			}
			_, err = wire.DecodeResult(rec, keys)
			a := audit.Auditor{BridgeKeys: keys}
			t.Logf("scoped bridge result decode=%v audit=%s", err, a.Entry(rec).Authenticity)
			if err != nil || a.Entry(rec).Authenticity != audit.Authentic {
				t.Fail()
			}
			continue
		}
		rec, err := wire.EncodeObservedResult(r, signer)
		if err != nil {
			t.Fatal(err)
		}
		_, err = wire.DecodeObservedResult(rec, keys)
		a := audit.Auditor{GatewayKeys: keys}
		t.Logf("scoped gateway observed-result decode=%v audit=%s", err, a.Entry(rec).Authenticity)
		if err != nil {
			t.Fail()
		}
		rec, err = wire.EncodeCommand(r.Command, signer)
		if err != nil {
			t.Fatal(err)
		}
		_, err = (wire.CommandVerifier{Keys: keys, Service: r.Command.Service}).Verify(rec)
		t.Logf("scoped gateway command verify=%v audit=%s", err, a.Entry(rec).Authenticity)
		if err != nil {
			t.Fail()
		}
	}
}
