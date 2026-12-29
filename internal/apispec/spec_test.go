package apispec_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func mustLoad(t *testing.T, name string, data []byte) *apispec.Service {
	t.Helper()
	s, err := apispec.Load(name, data)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDemoSpecsLoad(t *testing.T) {
	orders := mustLoad(t, "orders", api.Orders)
	mustLoad(t, "payments", api.Payments)

	op, ok := orders.Operation("createOrder")
	if !ok || op.Event == nil {
		t.Fatal("createOrder must declare an event")
	}
	ev := op.Event
	if ev.On != 201 || ev.Topic != "orders.events" || ev.Type != "OrderCreated" {
		t.Fatalf("event header: %+v", ev)
	}
	if ev.Key.Source != apispec.ResponseBody || len(ev.Key.Steps) != 1 || ev.Key.Steps[0].Field != "id" {
		t.Fatalf("key: %+v", ev.Key)
	}
	if got := ev.Value.FieldNames(); !slices.Equal(got, []string{"customerId", "id", "items"}) {
		t.Fatalf("value fields: %v", got)
	}
	if e := ev.Value.Fields["customerId"].Expr; e == nil || e.Source != apispec.RequestBody {
		t.Fatalf("customerId: %+v", e)
	}
}

func TestResolve(t *testing.T) {
	orders := mustLoad(t, "orders", api.Orders)
	cases := []struct {
		method, path string
		op           string
		params       map[string]string
		err          error
	}{
		{"POST", "/orders", "createOrder", map[string]string{}, nil},
		{"GET", "/orders", "listOrders", map[string]string{}, nil},
		{"PUT", "/orders/ord_1", "replaceOrder", map[string]string{"orderId": "ord_1"}, nil},
		{"DELETE", "/orders/ord_1", "deleteOrder", map[string]string{"orderId": "ord_1"}, nil},
		// An encoded slash stays inside one segment and is unescaped in params.
		{"GET", "/orders/a%2Fb", "getOrder", map[string]string{"orderId": "a/b"}, nil},
		{"GET", "/orders/a/b", "", nil, apispec.ErrNoOperation},
		{"POST", "/orders/", "", nil, apispec.ErrNoOperation},
		{"POST", "//orders", "", nil, apispec.ErrNoOperation},
		{"GET", "/orders/..", "", nil, apispec.ErrNoOperation},
		{"GET", "/orders/%2e%2e", "", nil, apispec.ErrNoOperation},
		{"GET", "/orders/%zz", "", nil, apispec.ErrNoOperation},
		{"GET", "/ORDERS", "", nil, apispec.ErrNoOperation},
		{"PATCH", "/orders/ord_1", "", nil, apispec.ErrMethodNotAllowed},
		{"post", "/orders", "", nil, apispec.ErrMethodNotAllowed},
	}
	for _, c := range cases {
		m, err := orders.Resolve(c.method, c.path)
		if c.err != nil {
			if !errors.Is(err, c.err) {
				t.Errorf("%s %s: want %v, got %v", c.method, c.path, c.err, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s %s: %v", c.method, c.path, err)
			continue
		}
		if m.Operation.ID != c.op || !mapsEq(m.PathParams, c.params) {
			t.Errorf("%s %s: got %s %v", c.method, c.path, m.Operation.ID, m.PathParams)
		}
	}

	_, err := orders.Resolve("PATCH", "/orders/x")
	var mna *apispec.MethodNotAllowedError
	if !errors.As(err, &mna) || !slices.Equal(mna.Allow, []string{"DELETE", "GET", "PUT"}) {
		t.Fatalf("405 must carry Allow: %v", err)
	}
}

func mapsEq(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

const header = "openapi: 3.0.3\ninfo: {title: t, version: '1'}\npaths:\n"

func TestLiteralSegmentsWin(t *testing.T) {
	s := mustLoad(t, "svc", []byte(header+`
  /a/{x}/c:
    get: {operationId: axc, parameters: [{name: x, in: path, required: true, schema: {type: string}}], responses: {'200': {description: ok}}}
  /a/b/{y}:
    get: {operationId: aby, parameters: [{name: y, in: path, required: true, schema: {type: string}}], responses: {'200': {description: ok}}}
  /a/search/c:
    get: {operationId: search, responses: {'200': {description: ok}}}
`))
	for path, want := range map[string]string{"/a/b/c": "aby", "/a/z/c": "axc", "/a/search/c": "search"} {
		m, err := s.Resolve("GET", path)
		if err != nil || m.Operation.ID != want {
			t.Errorf("%s: got %v %v, want %s", path, m.Operation, err, want)
		}
	}
}

func TestLoadRejects(t *testing.T) {
	ok := `{'201': {description: ok}}`
	cases := map[string]string{
		"ambiguous templates": `
  /o/{a}:
    post: {operationId: a, responses: ` + ok + `, parameters: [{name: a, in: path, required: true, schema: {type: string}}]}
  /o/{b}:
    put: {operationId: b, responses: ` + ok + `, parameters: [{name: b, in: path, required: true, schema: {type: string}}]}`,
		"mutation without operationId": `
  /o:
    post: {responses: ` + ok + `}`,
		"partial segment param": `
  /f/{name}.json:
    post: {operationId: f, responses: ` + ok + `, parameters: [{name: name, in: path, required: true, schema: {type: string}}]}`,
		"typo in extension": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-retrysafe: true}`,
		"retry-safe not bool": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-retry-safe: "yes"}`,
		"event on undeclared status": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 200, topic: o.events, type: OCreated, key: $.response.body.id, value: {id: $.response.body.id}}}`,
		"event on failure status": `
  /o:
    post: {operationId: o, responses: {'400': {description: bad}}, x-conduktor-event: {on: 400, topic: o.events, type: ORejected, key: $.response.body.id, value: {id: $.response.body.id}}}`,
		"event on GET": `
  /o:
    get: {operationId: o, responses: {'200': {description: ok}}, x-conduktor-event: {on: 200, topic: o.events, type: OSeen, key: $.response.body.id, value: {id: $.response.body.id}}}`,
		"event to reserved topic": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: http.results.o, type: OCreated, key: $.response.body.id, value: {id: $.response.body.id}}}`,
		"bad expression": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.response.bdy.id, value: {id: $.response.body.id}}}`,
		"unknown path param in expr": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.request.pathParams.id, value: {id: $.response.body.id}}}`,
		"caller secret in expr": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.response.body.id, value: {t: $.request.headers.Authorization}}}`,
		"set-cookie in expr": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.response.body.id, value: {c: $.response.headers.set-cookie}}}`,
		"hop-by-hop response header in expr": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.response.body.id, value: {l: $.response.headers.content-length}}}`,
		"unknown event field": `
  /o:
    post: {operationId: o, responses: ` + ok + `, x-conduktor-event: {on: 201, topic: o.events, type: OCreated, key: $.response.body.id, value: {id: $.response.body.id}, when: always}}`,
		"extension at path level": `
  /o:
    x-conduktor-retry-safe: true
    post: {operationId: o, responses: ` + ok + `}`,
	}
	for name, paths := range cases {
		if _, err := apispec.Load("svc", []byte(header+paths)); err == nil {
			t.Errorf("%s: accepted", name)
		} else {
			t.Logf("%s: %v", name, err) // -v shows each case fails for its own reason
		}
	}
}

func TestReplayable(t *testing.T) {
	s := mustLoad(t, "svc", []byte(header+`
  /a:
    post: {operationId: plain, responses: {'201': {description: ok}}}
    put: {operationId: put, responses: {'200': {description: ok}}}
    patch: {operationId: patch, responses: {'200': {description: ok}}}
    delete: {operationId: del, responses: {'204': {description: ok}}}
  /b:
    post: {operationId: safe, x-conduktor-retry-safe: true, responses: {'201': {description: ok}}}
`))
	for id, want := range map[string]bool{"plain": false, "put": true, "patch": false, "del": true, "safe": true} {
		op, _ := s.Operation(id)
		if op.Replayable() != want {
			t.Errorf("%s: replayable=%v", id, op.Replayable())
		}
	}
}

func TestParseExpr(t *testing.T) {
	good := map[string]apispec.Expr{}
	for _, s := range []string{
		"$.request.body", "$.request.body.items[0].sku", "$.response.body.id",
		"$.request.pathParams.orderId", "$.request.headers.X-Tenant", "$.request.query.page",
	} {
		e, err := apispec.ParseExpr(s)
		if err != nil {
			t.Errorf("%s: %v", s, err)
		}
		good[s] = e
	}
	if e := good["$.request.body.items[0].sku"]; len(e.Steps) != 3 || !e.Steps[1].IsIndex || e.Steps[2].Field != "sku" {
		t.Errorf("steps: %+v", e.Steps)
	}
	if good["$.request.headers.X-Tenant"].Steps[0].Field != "x-tenant" {
		t.Error("header names are lowercased")
	}
	for _, s := range []string{
		"request.body.id", "$.request.bodyx", "$.request.body.", "$.request.body..a", "$.request.body[01]",
		"$.request.pathParams", "$.request.pathParams.a.b", "$.response.status", "$.request.body[-1]",
	} {
		if _, err := apispec.ParseExpr(s); err == nil {
			t.Errorf("%s accepted", s)
		}
	}
}

func TestCheckDetectsDrift(t *testing.T) {
	orders := mustLoad(t, "orders", api.Orders)
	cmd := wire.Command{Method: "PUT", Path: "/orders/o1", PathTemplate: "/orders/{orderId}", OperationID: "replaceOrder", PathParams: map[string]string{"orderId": "o1"}}
	if op, err := orders.Check(cmd); err != nil || op.ID != "replaceOrder" {
		t.Fatalf("%v", err)
	}
	drift := cmd
	drift.OperationID = "updateOrder"
	if _, err := orders.Check(drift); err == nil || !strings.Contains(err.Error(), "updateOrder") {
		t.Fatalf("drift not detected: %v", err)
	}
	drift = cmd
	drift.PathParams = map[string]string{"orderId": "o2"}
	if _, err := orders.Check(drift); err == nil {
		t.Fatal("path param drift not detected")
	}
}

func TestSecuritySchemesDeclareSecrets(t *testing.T) {
	s := mustLoad(t, "secure", []byte(`
openapi: 3.0.3
info: { title: S, version: 1.0.0 }
security: [ { token: [] } ]
components:
  securitySchemes:
    token:   { type: apiKey, in: header, name: X-Auth-Token }
    qtoken:  { type: apiKey, in: query,  name: access_token }
    session: { type: apiKey, in: cookie, name: sid }
    bearer:  { type: http, scheme: bearer }
paths:
  /a:
    get:  { operationId: getA, responses: { '200': { description: ok } } }
    post: { operationId: postA, security: [ { qtoken: [], session: [] }, {} ], responses: { '200': { description: ok } } }
    put:  { operationId: putA, security: [], responses: { '200': { description: ok } } }
`))
	sec := s.Secrets()
	if !slices.Equal(sec.Headers, []string{"authorization", "x-auth-token"}) || !slices.Equal(sec.Query, []string{"access_token"}) || !slices.Equal(sec.Cookies, []string{"sid"}) {
		t.Fatalf("secrets %+v", sec)
	}
	if sc, ok := s.SecurityScheme("token"); !ok || sc.In != "header" || sc.Param != "X-Auth-Token" {
		t.Fatalf("scheme %+v", sc)
	}
	get, _ := s.Operation("getA")
	post, _ := s.Operation("postA")
	put, _ := s.Operation("putA")
	if len(get.Security) != 1 || !slices.Equal(get.Security[0], []string{"token"}) {
		t.Fatalf("getA inherits document security: %v", get.Security)
	}
	if len(post.Security) != 2 || !slices.Equal(post.Security[0], []string{"qtoken", "session"}) || len(post.Security[1]) != 0 {
		t.Fatalf("postA: %v", post.Security)
	}
	if put.Security != nil {
		t.Fatalf("putA opts out: %v", put.Security)
	}
	if demo := mustLoad(t, "orders", api.Orders).Secrets(); len(demo.Headers)+len(demo.Query)+len(demo.Cookies) != 0 {
		t.Fatalf("orders declares no scheme: %+v", demo)
	}

	_, err := apispec.Load("bad", []byte(`
openapi: 3.0.3
info: { title: S, version: 1.0.0 }
paths:
  /a:
    get: { operationId: getA, security: [ { nope: [] } ], responses: { '200': { description: ok } } }
`))
	if err == nil {
		t.Fatal("requirement on an undeclared scheme must fail at load")
	}
}

func TestDeliveryModes(t *testing.T) {
	// Default: mutations are ModeSync, reads have empty Mode.
	orders := mustLoad(t, "orders", api.Orders)
	for _, op := range orders.Operations() {
		want := apispec.Mode("")
		if op.Transported() {
			want = apispec.ModeSync
		}
		if op.Mode != want {
			t.Errorf("%s %s (%s): mode=%q, want %q", op.Method, op.PathTemplate, op.ID, op.Mode, want)
		}
	}

	// Document-root default + operation-level overrides + non-mutation unaffected.
	doc := []byte(`
openapi: 3.0.3
info: { title: Modes, version: 1.0.0 }
x-conduktor-mode: observe
paths:
  /items:
    get:  { operationId: listItems,  responses: { '200': { description: ok } } }
    head: { operationId: headItems,  responses: { '200': { description: ok } } }
    post: { operationId: createItem, responses: { '201': { description: ok } } }
    put:  { operationId: putItem,    x-conduktor-mode: async, responses: { '200': { description: ok } } }
    delete: { operationId: delItem,  x-conduktor-mode: sync,  responses: { '204': { description: ok } } }
`)
	s := mustLoad(t, "items", doc)
	wantModes := map[string]apispec.Mode{
		"listItems":  "",
		"headItems":  "",
		"createItem": apispec.ModeObserve,
		"putItem":    apispec.ModeAsync,
		"delItem":    apispec.ModeSync,
	}
	for id, want := range wantModes {
		op, ok := s.Operation(id)
		if !ok || op.Mode != want {
			t.Errorf("%s: got ok=%v mode=%q, want %q", id, ok, op.Mode, want)
		}
	}

	// LoadOptions.DefaultMode (e.g. HOK_DEFAULT_MODE=observe) sets default for
	// unannotated specs, but explicit YAML x-conduktor-mode (root or operation) wins.
	unannotated, err := apispec.LoadWithOptions("orders", api.Orders, apispec.LoadOptions{DefaultMode: apispec.ModeObserve})
	if err != nil {
		t.Fatal(err)
	}
	if op, _ := unannotated.Operation("createOrder"); op.Mode != apispec.ModeObserve {
		t.Fatalf("createOrder with DefaultMode=observe: got %q", op.Mode)
	}
	if op, _ := unannotated.Operation("listOrders"); op.Mode != "" {
		t.Fatalf("GET listOrders must keep empty mode, got %q", op.Mode)
	}

	// Explicit root x-conduktor-mode: observe wins over DefaultMode: ModeAsync.
	withRoot, err := apispec.LoadWithOptions("items", doc, apispec.LoadOptions{DefaultMode: apispec.ModeAsync})
	if err != nil {
		t.Fatal(err)
	}
	if op, _ := withRoot.Operation("createItem"); op.Mode != apispec.ModeObserve {
		t.Fatalf("root x-conduktor-mode must win over DefaultMode, got %q", op.Mode)
	}
	if op, _ := withRoot.Operation("delItem"); op.Mode != apispec.ModeSync {
		t.Fatalf("operation x-conduktor-mode must win over root & DefaultMode, got %q", op.Mode)
	}

	// Rejections at startup.
	badSpecs := map[string]string{
		"mode on GET": `
openapi: 3.0.3
info: { title: T, version: '1' }
paths:
  /o:
    get: { operationId: g, x-conduktor-mode: observe, responses: { '200': { description: ok } } }`,
		"mode on HEAD": `
openapi: 3.0.3
info: { title: T, version: '1' }
paths:
  /o:
    head: { operationId: h, x-conduktor-mode: async, responses: { '200': { description: ok } } }`,
		"mode on path item": `
openapi: 3.0.3
info: { title: T, version: '1' }
paths:
  /o:
    x-conduktor-mode: observe
    post: { operationId: p, responses: { '201': { description: ok } } }`,
		"unknown mode on operation": `
openapi: 3.0.3
info: { title: T, version: '1' }
paths:
  /o:
    post: { operationId: p, x-conduktor-mode: fire-and-forget, responses: { '201': { description: ok } } }`,
		"non-string mode on operation": `
openapi: 3.0.3
info: { title: T, version: '1' }
paths:
  /o:
    post: { operationId: p, x-conduktor-mode: true, responses: { '201': { description: ok } } }`,
		"unknown mode at root": `
openapi: 3.0.3
info: { title: T, version: '1' }
x-conduktor-mode: shadow
paths:
  /o:
    post: { operationId: p, responses: { '201': { description: ok } } }`,
		"unknown extension at root": `
openapi: 3.0.3
info: { title: T, version: '1' }
x-conduktor-default-mode: observe
paths:
  /o:
    post: { operationId: p, responses: { '201': { description: ok } } }`,
	}
	for name, raw := range badSpecs {
		if _, err := apispec.Load("svc", []byte(raw)); err == nil {
			t.Errorf("%s: unexpectedly accepted", name)
		}
	}
	if _, err := apispec.LoadWithOptions("orders", api.Orders, apispec.LoadOptions{DefaultMode: "bogus"}); err == nil {
		t.Error("invalid LoadOptions.DefaultMode accepted")
	}
}

func TestOpenAPI31Compatibility(t *testing.T) {
	spec31YAML := []byte(`
openapi: "3.1.0"
jsonSchemaDialect: https://json-schema.org/draft/2020-12/schema
x-conduktor-mode: observe
info:
  title: Orders 3.1
  summary: OpenAPI 3.1 brownfield service
  version: 2.0.0
  license:
    name: Apache 2.0
    identifier: Apache-2.0
paths:
  /orders:
    post:
      operationId: createOrder
      x-conduktor-event:
        on: 201
        topic: orders.events
        type: OrderCreated
        key: $.response.body.id
        value:
          id: $.response.body.id
          currency: $.request.body.currency
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/CreateOrderRequest'
              description: Sibling description allowed in 3.1
      responses:
        201:
          description: created
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Order'
    get:
      operationId: listOrders
      parameters:
        - name: limit
          in: query
          schema:
            type: ["integer", "null"]
            exclusiveMinimum: 0
            exclusiveMaximum: 100
      responses:
        200:
          description: ok
  /orders/{id}/cancel:
    post:
      operationId: cancelOrder
      x-conduktor-mode: async
      parameters:
        - name: id
          in: path
          required: true
          schema:
            type: string
            examples: ["ord_123"]
      responses:
        202:
          description: accepted
components:
  schemas:
    CreateOrderRequest:
      type: object
      required: [currency, amount]
      properties:
        currency:
          type: string
          const: "USD"
        note:
          type: ["string", "null"]
        discount:
          anyOf:
            - type: number
              exclusiveMinimum: 0
              exclusiveMaximum: 50.5
            - type: "null"
        # Properties literally named after JSON Schema keywords must not be rewritten as keywords:
        const:
          type: ["string", "null"]
        type:
          const: "standard"
        tags:
          type: array
    Order:
      type: object
      required: [id]
      properties:
        id:
          type: string
        metadata:
          type: ["object", "string", "null"]
`)
	s := mustLoad(t, "orders", spec31YAML)

	create, ok := s.Operation("createOrder")
	if !ok || create.Mode != apispec.ModeObserve || create.Event == nil || create.Event.Type != "OrderCreated" {
		t.Fatalf("createOrder: %+v", create)
	}
	cancel, ok := s.Operation("cancelOrder")
	if !ok || cancel.Mode != apispec.ModeAsync {
		t.Fatalf("cancelOrder: %+v", cancel)
	}
	list, ok := s.Operation("listOrders")
	if !ok || list.Mode != "" {
		t.Fatalf("listOrders: %+v", list)
	}

	// JSON OpenAPI 3.1.1 document also loads and validates cleanly.
	spec31JSON := []byte(`{
		"openapi": "3.1.1",
		"info": {"title": "JSON31", "summary": "3.1.1 JSON", "version": "1.0.0"},
		"x-conduktor-mode": "async",
		"paths": {
			"/jobs": {
				"post": {
					"operationId": "submitJob",
					"requestBody": {
						"content": {
							"application/json": {
								"schema": {
									"type": "object",
									"properties": {
										"priority": {"type": ["null", "integer"], "exclusiveMinimum": 0, "exclusiveMaximum": 10},
										"kind": {"const": "batch"}
									}
								}
							}
						}
					},
					"responses": {"202": {"description": "queued"}}
				}
			}
		}
	}`)
	js := mustLoad(t, "jobs", spec31JSON)
	if op, ok := js.Operation("submitJob"); !ok || op.Mode != apispec.ModeAsync {
		t.Fatalf("submitJob: %+v", op)
	}
}

func TestReadModelValidation(t *testing.T) {
	validYAML := []byte(`
openapi: "3.1.0"
info:
  title: Orders ReadModel
  version: 1.0.0
components:
  securitySchemes:
    apiToken:
      type: apiKey
      in: header
      name: X-Auth-Token
    queryToken:
      type: apiKey
      in: query
      name: access_token
paths:
  /orders:
    get:
      operationId: listOrders
      x-conduktor-read-model:
        topic: orders.events
        collection: true
        tombstoneOn: [OrderDeleted, OrderCancelled]
        maxLag: 15s
        onUnavailable: fail
        onMiss: 404
      responses:
        '200':
          description: ok
    post:
      operationId: createOrder
      responses:
        '201':
          description: created
  /orders/{orderId}:
    parameters:
      - name: orderId
        in: path
        required: true
        schema:
          type: string
    get:
      operationId: getOrder
      x-conduktor-read-model:
        topic: orders.events
        key: $.request.pathParams.orderId
      responses:
        '200':
          description: ok
  /orders/by-query:
    get:
      operationId: getOrderByQuery
      x-conduktor-read-model:
        topic: orders.events
        key: $.request.query.externalId
        merge: shallow
        maxLag: 500ms
        onUnavailable: passthrough
        onMiss: passthrough
      responses:
        '200':
          description: ok
  /orders/by-header:
    get:
      operationId: getOrderByHeader
      x-conduktor-read-model:
        topic: orders.events
        key: $.request.headers.X-Tenant-Order
        onMiss: "404"
      responses:
        '200':
          description: ok
`)
	s := mustLoad(t, "orders", validYAML)

	listOp, ok := s.Operation("listOrders")
	if !ok || listOp.ReadModel == nil {
		t.Fatalf("listOrders missing ReadModel: %+v", listOp)
	}
	if rm := listOp.ReadModel; rm.Topic != "orders.events" || !rm.Collection || rm.Key.String() != "" ||
		!slices.Equal(rm.TombstoneOn, []string{"OrderDeleted", "OrderCancelled"}) ||
		rm.Merge != apispec.MergeReplace || rm.MaxLag.String() != "15s" ||
		rm.OnUnavailable != apispec.OnUnavailableFail || rm.OnMiss != apispec.OnMissNotFound {
		t.Fatalf("listOrders ReadModel: %+v", rm)
	}

	getOp, ok := s.Operation("getOrder")
	if !ok || getOp.ReadModel == nil {
		t.Fatalf("getOrder missing ReadModel: %+v", getOp)
	}
	if rm := getOp.ReadModel; rm.Collection || rm.Key.Source != apispec.RequestPath ||
		rm.Key.Steps[0].Field != "orderId" || rm.Merge != apispec.MergeReplace ||
		rm.MaxLag != 0 || rm.OnUnavailable != apispec.OnUnavailableFail || rm.OnMiss != apispec.OnMissNotFound {
		t.Fatalf("getOrder ReadModel defaults: %+v", rm)
	}

	qOp, _ := s.Operation("getOrderByQuery")
	if rm := qOp.ReadModel; rm == nil || rm.Key.Source != apispec.RequestQuery ||
		rm.Key.Steps[0].Field != "externalId" || rm.Merge != apispec.MergeShallow ||
		rm.OnUnavailable != apispec.OnUnavailablePassthrough || rm.OnMiss != apispec.OnMissPassthrough {
		t.Fatalf("getOrderByQuery ReadModel: %+v", rm)
	}

	hOp, _ := s.Operation("getOrderByHeader")
	if rm := hOp.ReadModel; rm == nil || rm.Key.Source != apispec.RequestHeaders ||
		rm.Key.Steps[0].Field != "x-tenant-order" || rm.OnMiss != apispec.OnMissNotFound {
		t.Fatalf("getOrderByHeader ReadModel: %+v", rm)
	}

	secHeader := `
openapi: 3.0.3
info: { title: T, version: '1' }
components:
  securitySchemes:
    apiToken: { type: apiKey, in: header, name: X-Auth-Token }
    qToken:   { type: apiKey, in: query,  name: access_token }
paths:
`
	badCases := map[string]string{
		"read-model on POST": `
  /o:
    post: { operationId: p, x-conduktor-read-model: { topic: o.events, collection: true }, responses: { '200': { description: ok } } }`,
		"read-model on PUT": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    put: { operationId: p, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.id }, responses: { '200': { description: ok } } }`,
		"read-model on PATCH": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    patch: { operationId: p, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.id }, responses: { '200': { description: ok } } }`,
		"read-model on DELETE": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    delete: { operationId: p, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.id }, responses: { '200': { description: ok } } }`,
		"read-model on HEAD": `
  /o:
    head: { operationId: h, x-conduktor-read-model: { topic: o.events, collection: true }, responses: { '200': { description: ok } } }`,
		"read-model on path item": `
  /o:
    x-conduktor-read-model: { topic: o.events, collection: true }
    get: { operationId: g, responses: { '200': { description: ok } } }`,
		"non-object read-model": `
  /o:
    get: { operationId: g, x-conduktor-read-model: "o.events", responses: { '200': { description: ok } } }`,
		"unknown field": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, ttl: 10s }, responses: { '200': { description: ok } } }`,
		"missing topic": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { collection: true }, responses: { '200': { description: ok } } }`,
		"invalid topic": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: "../bad", collection: true }, responses: { '200': { description: ok } } }`,
		"reserved http. topic": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: http.results.orders, collection: true }, responses: { '200': { description: ok } } }`,
		"neither key nor collection": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: false }, responses: { '200': { description: ok } } }`,
		"both key and collection": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.id, collection: true }, responses: { '200': { description: ok } } }`,
		"collection not bool": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: "yes" }, responses: { '200': { description: ok } } }`,
		"key from request.body": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.body.id }, responses: { '200': { description: ok } } }`,
		"key from response.body": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.response.body.id }, responses: { '200': { description: ok } } }`,
		"key from response.headers": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.response.headers.etag }, responses: { '200': { description: ok } } }`,
		"key missing path param": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.orderId }, responses: { '200': { description: ok } } }`,
		"key builtin secret Authorization": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.headers.Authorization }, responses: { '200': { description: ok } } }`,
		"key builtin secret Cookie": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.headers.Cookie }, responses: { '200': { description: ok } } }`,
		"key builtin secret X-Api-Key": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.headers.X-Api-Key }, responses: { '200': { description: ok } } }`,
		"key contract secret header": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.headers.X-Auth-Token }, responses: { '200': { description: ok } } }`,
		"key contract secret query": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.query.access_token }, responses: { '200': { description: ok } } }`,
		"invalid tombstoneOn event type": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, tombstoneOn: ["123-bad"] }, responses: { '200': { description: ok } } }`,
		"tombstoneOn not array": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, tombstoneOn: OrderDeleted }, responses: { '200': { description: ok } } }`,
		"invalid merge": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, merge: deep }, responses: { '200': { description: ok } } }`,
		"zero maxLag": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, maxLag: 0s }, responses: { '200': { description: ok } } }`,
		"negative maxLag": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, maxLag: -5s }, responses: { '200': { description: ok } } }`,
		"bad maxLag": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, maxLag: forever }, responses: { '200': { description: ok } } }`,
		"invalid onUnavailable": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, onUnavailable: stale }, responses: { '200': { description: ok } } }`,
		"invalid onMiss": `
  /o/{id}:
    parameters: [{ name: id, in: path, required: true, schema: { type: string } }]
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, key: $.request.pathParams.id, onMiss: 204 }, responses: { '200': { description: ok } } }`,
		"onMiss passthrough with collection": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true, onMiss: passthrough }, responses: { '200': { description: ok } } }`,
		"missing 200 response": `
  /o:
    get: { operationId: g, x-conduktor-read-model: { topic: o.events, collection: true }, responses: { '204': { description: empty } } }`,
	}
	for name, paths := range badCases {
		if _, err := apispec.Load("svc", []byte(secHeader+paths)); err == nil {
			t.Errorf("%s: unexpectedly accepted", name)
		}
	}
}
