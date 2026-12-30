// Package asyncapi derives typed JSON Schemas and AsyncAPI 3.0.0 contracts
// from OpenAPI 3.0 services annotated with x-conduktor-event mappings.
package asyncapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/getkin/kin-openapi/openapi3"
)

const (
	SchemaDraft202012 = "https://json-schema.org/draft/2020-12/schema"
	SchemaDraft07     = "http://json-schema.org/draft-07/schema#"
)

// JSONSchema represents a JSON Schema (Draft 2020-12 / Draft-07 compatible)
// serializable to both JSON and YAML.
type JSONSchema struct {
	Schema               string                 `json:"$schema,omitempty" yaml:"$schema,omitempty"`
	ID                   string                 `json:"$id,omitempty" yaml:"$id,omitempty"`
	Ref                  string                 `json:"$ref,omitempty" yaml:"$ref,omitempty"`
	Title                string                 `json:"title,omitempty" yaml:"title,omitempty"`
	Description          string                 `json:"description,omitempty" yaml:"description,omitempty"`
	Type                 any                    `json:"type,omitempty" yaml:"type,omitempty"`
	Format               string                 `json:"format,omitempty" yaml:"format,omitempty"`
	Pattern              string                 `json:"pattern,omitempty" yaml:"pattern,omitempty"`
	Const                any                    `json:"const,omitempty" yaml:"const,omitempty"`
	Enum                 []any                  `json:"enum,omitempty" yaml:"enum,omitempty"`
	Minimum              *float64               `json:"minimum,omitempty" yaml:"minimum,omitempty"`
	Maximum              *float64               `json:"maximum,omitempty" yaml:"maximum,omitempty"`
	ExclusiveMinimum     *float64               `json:"exclusiveMinimum,omitempty" yaml:"exclusiveMinimum,omitempty"`
	ExclusiveMaximum     *float64               `json:"exclusiveMaximum,omitempty" yaml:"exclusiveMaximum,omitempty"`
	MultipleOf           *float64               `json:"multipleOf,omitempty" yaml:"multipleOf,omitempty"`
	MinLength            *uint64                `json:"minLength,omitempty" yaml:"minLength,omitempty"`
	MaxLength            *uint64                `json:"maxLength,omitempty" yaml:"maxLength,omitempty"`
	MinItems             *uint64                `json:"minItems,omitempty" yaml:"minItems,omitempty"`
	MaxItems             *uint64                `json:"maxItems,omitempty" yaml:"maxItems,omitempty"`
	UniqueItems          bool                   `json:"uniqueItems,omitempty" yaml:"uniqueItems,omitempty"`
	Required             []string               `json:"required,omitempty" yaml:"required,omitempty"`
	Properties           map[string]*JSONSchema `json:"properties,omitempty" yaml:"properties,omitempty"`
	Items                *JSONSchema            `json:"items,omitempty" yaml:"items,omitempty"`
	AdditionalProperties any                    `json:"additionalProperties,omitempty" yaml:"additionalProperties,omitempty"`
	AllOf                []*JSONSchema          `json:"allOf,omitempty" yaml:"allOf,omitempty"`
	OneOf                []*JSONSchema          `json:"oneOf,omitempty" yaml:"oneOf,omitempty"`
	AnyOf                []*JSONSchema          `json:"anyOf,omitempty" yaml:"anyOf,omitempty"`
}

// DerivedEvent holds the derived key and value JSON Schemas and metadata for
// one x-conduktor-event declaration.
type DerivedEvent struct {
	Service          string              `json:"service" yaml:"service"`
	OperationID      string              `json:"operationId" yaml:"operationId"`
	Method           string              `json:"method" yaml:"method"`
	PathTemplate     string              `json:"path" yaml:"path"`
	On               int                 `json:"on" yaml:"on"`
	Topic            string              `json:"topic" yaml:"topic"`
	EventType        string              `json:"eventType" yaml:"eventType"`
	Format           apispec.EventFormat `json:"format,omitempty" yaml:"format,omitempty"`
	CloudEventSource string              `json:"source" yaml:"source"`
	KeyExpr          string              `json:"keyExpr" yaml:"keyExpr"`
	KeySchema        *JSONSchema         `json:"keySchema" yaml:"keySchema"`
	PayloadSchema    *JSONSchema         `json:"schema" yaml:"schema"`
}

// CompactSchemaJSON encodes the standalone event payload JSON Schema in
// compact form suitable for Confluent Schema Registry registration.
func (e DerivedEvent) CompactSchemaJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(e.PayloadSchema); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// AvroSchema derives the Apache Avro record schema (.avsc) for this event.
func (e DerivedEvent) AvroSchema() (*AvroRecordSchema, []byte, error) {
	return DeriveAvroSchema(e.Service, e.EventType, e.PayloadSchema)
}

// ProtoSchema derives the Protocol Buffers (proto3) schema for this event.
func (e DerivedEvent) ProtoSchema() (*ProtoMessageSchema, string, error) {
	return DeriveProtoSchema(e.Service, e.EventType, e.PayloadSchema)
}

// DeriveEventSchemas walks every x-conduktor-event mapping in svc against the
// OpenAPI schemas in rawOpenAPI and produces strongly typed JSON Schemas for
// each derived event's key and value payload.
func DeriveEventSchemas(svc *apispec.Service, rawOpenAPI []byte) ([]DerivedEvent, error) {
	if svc == nil {
		return nil, errors.New("asyncapi: nil service spec")
	}
	doc, err := loadOpenAPI(rawOpenAPI)
	if err != nil {
		return nil, fmt.Errorf("asyncapi: %s: %w", svc.Name(), err)
	}
	return deriveFromDoc(svc, doc)
}

func loadOpenAPI(raw []byte) (*openapi3.T, error) {
	norm, err := apispec.NormalizeOpenAPI(raw)
	if err != nil {
		return nil, err
	}
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = false
	doc, err := loader.LoadFromData(norm)
	if err != nil {
		return nil, err
	}
	if err := doc.Validate(context.Background()); err != nil {
		return nil, err
	}
	return doc, nil
}

func deriveFromDoc(svc *apispec.Service, doc *openapi3.T) ([]DerivedEvent, error) {
	var out []DerivedEvent
	for _, op := range svc.Operations() {
		if op.Event == nil {
			continue
		}
		pathItem, oapiOp, err := findOpenAPIOperation(doc, op.PathTemplate, op.Method)
		if err != nil {
			return nil, fmt.Errorf("asyncapi: %s %s %s: %w", svc.Name(), op.Method, op.PathTemplate, err)
		}

		ctx := &opSchemaContext{
			pathItem: pathItem,
			op:       oapiOp,
			onStatus: op.Event.On,
		}
		keySchema := ctx.deriveExprSchema(op.Event.Key)
		// internal/events/eval.go renderKey only emits non-empty string or number bytes.
		if keySchema.Type == nil && len(keySchema.OneOf) == 0 && len(keySchema.AnyOf) == 0 {
			keySchema = &JSONSchema{Type: "string"}
		}

		payloadSchema := ctx.deriveTemplateSchema(op.Event.Value)
		payloadSchema.Schema = SchemaDraft202012
		payloadSchema.ID = fmt.Sprintf("urn:conduktor:hok:events:%s:%s", svc.Name(), op.Event.Type)
		payloadSchema.Title = op.Event.Type
		payloadSchema.Description = fmt.Sprintf("Domain event derived from %s.%s (%s %s on %d)",
			svc.Name(), op.ID, op.Method, op.PathTemplate, op.Event.On)

		evFmt := op.Event.Format
		if evFmt == "" {
			evFmt = apispec.EventFormatJSON
		}
		out = append(out, DerivedEvent{
			Service:          svc.Name(),
			OperationID:      op.ID,
			Method:           op.Method,
			PathTemplate:     op.PathTemplate,
			On:               op.Event.On,
			Topic:            op.Event.Topic,
			EventType:        op.Event.Type,
			Format:           evFmt,
			CloudEventSource: events.Source(svc.Name(), op.ID),
			KeyExpr:          op.Event.Key.String(),
			KeySchema:        keySchema,
			PayloadSchema:    payloadSchema,
		})
	}
	return out, nil
}

func findOpenAPIOperation(doc *openapi3.T, pathTmpl, method string) (*openapi3.PathItem, *openapi3.Operation, error) {
	if doc.Paths == nil {
		return nil, nil, errors.New("document has no paths")
	}
	item := doc.Paths.Find(pathTmpl)
	if item == nil {
		item = doc.Paths.Value(pathTmpl)
	}
	if item == nil {
		return nil, nil, fmt.Errorf("path %q not found", pathTmpl)
	}
	op := item.GetOperation(strings.ToUpper(method))
	if op == nil {
		return nil, nil, fmt.Errorf("method %s not found on %q", method, pathTmpl)
	}
	return item, op, nil
}

type opSchemaContext struct {
	pathItem *openapi3.PathItem
	op       *openapi3.Operation
	onStatus int
}

func (c *opSchemaContext) deriveTemplateSchema(t apispec.Template) *JSONSchema {
	switch {
	case t.Expr != nil:
		return c.deriveExprSchema(*t.Expr)
	case t.Literal != nil:
		return deriveLiteralSchema(t.Literal)
	default:
		names := t.FieldNames()
		props := make(map[string]*JSONSchema, len(names))
		for _, name := range names {
			props[name] = c.deriveTemplateSchema(t.Fields[name])
		}
		return &JSONSchema{
			Type:                 "object",
			AdditionalProperties: false,
			Required:             names,
			Properties:           props,
		}
	}
}

func deriveLiteralSchema(raw json.RawMessage) *JSONSchema {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return &JSONSchema{}
	}
	switch x := v.(type) {
	case nil:
		return &JSONSchema{Type: "null"}
	case bool:
		return &JSONSchema{Type: "boolean", Const: x}
	case string:
		return &JSONSchema{Type: "string", Const: x}
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if n, err := x.Int64(); err == nil {
				return &JSONSchema{Type: "integer", Const: n}
			}
		}
		if f, err := x.Float64(); err == nil {
			return &JSONSchema{Type: "number", Const: f}
		}
		return &JSONSchema{Type: "number"}
	default:
		return &JSONSchema{}
	}
}

func (c *opSchemaContext) deriveExprSchema(e apispec.Expr) *JSONSchema {
	switch e.Source {
	case apispec.RequestPath:
		// internal/events/eval.go serializes pathParams as strings.
		return c.deriveStringParamSchema("path", e.Steps[0].Field)
	case apispec.RequestQuery:
		// internal/events/eval.go serializes query values as strings.
		return c.deriveStringParamSchema("query", e.Steps[0].Field)
	case apispec.RequestHeaders:
		return c.deriveStringParamSchema("header", e.Steps[0].Field)
	case apispec.ResponseHeaders:
		return c.deriveResponseHeaderSchema(e.Steps[0].Field)
	case apispec.RequestBody:
		root := c.requestBodySchema()
		return walkAndConvert(root, e.Steps)
	case apispec.ResponseBody:
		root := c.responseBodySchema()
		return walkAndConvert(root, e.Steps)
	default:
		return &JSONSchema{}
	}
}

func (c *opSchemaContext) deriveStringParamSchema(in, name string) *JSONSchema {
	p := c.findParameter(in, name)
	out := &JSONSchema{Type: "string"}
	if p == nil {
		return out
	}
	if p.Description != "" {
		out.Description = p.Description
	}
	if p.Schema != nil && p.Schema.Value != nil {
		applyStringConstraints(out, p.Schema.Value)
	}
	return out
}

func (c *opSchemaContext) findParameter(in, name string) *openapi3.Parameter {
	match := func(p *openapi3.Parameter) bool {
		if p == nil || p.In != in {
			return false
		}
		if in == "header" {
			return strings.EqualFold(p.Name, name)
		}
		return p.Name == name
	}
	if c.op != nil {
		for _, ref := range c.op.Parameters {
			if ref != nil && match(ref.Value) {
				return ref.Value
			}
		}
	}
	if c.pathItem != nil {
		for _, ref := range c.pathItem.Parameters {
			if ref != nil && match(ref.Value) {
				return ref.Value
			}
		}
	}
	return nil
}

func (c *opSchemaContext) deriveResponseHeaderSchema(name string) *JSONSchema {
	out := &JSONSchema{Type: "string"}
	resp := c.responseForStatus()
	if resp == nil {
		return out
	}
	for hName, ref := range resp.Headers {
		if strings.EqualFold(hName, name) && ref != nil && ref.Value != nil {
			if ref.Value.Description != "" {
				out.Description = ref.Value.Description
			}
			if ref.Value.Schema != nil && ref.Value.Schema.Value != nil {
				applyStringConstraints(out, ref.Value.Schema.Value)
			}
			break
		}
	}
	return out
}

func applyStringConstraints(dst *JSONSchema, src *openapi3.Schema) {
	if src == nil {
		return
	}
	if dst.Description == "" && src.Description != "" {
		dst.Description = src.Description
	}
	// Copy string constraints only when the OpenAPI param schema is string-typed
	// (if OpenAPI declared an integer path param, eval.go still emits a JSON string).
	if src.Type == nil || src.Type.Includes("string") {
		if src.Format != "" {
			dst.Format = src.Format
		}
		if src.Pattern != "" {
			dst.Pattern = src.Pattern
		}
		if src.MinLength > 0 {
			v := src.MinLength
			dst.MinLength = &v
		}
		if src.MaxLength != nil {
			v := *src.MaxLength
			dst.MaxLength = &v
		}
		if len(src.Enum) > 0 {
			allStr := true
			for _, e := range src.Enum {
				if _, ok := e.(string); !ok {
					allStr = false
					break
				}
			}
			if allStr {
				dst.Enum = slices.Clone(src.Enum)
			}
		}
	}
}

func (c *opSchemaContext) requestBodySchema() *openapi3.SchemaRef {
	if c.op == nil || c.op.RequestBody == nil || c.op.RequestBody.Value == nil {
		return nil
	}
	return pickJSONContentSchema(c.op.RequestBody.Value.Content)
}

func (c *opSchemaContext) responseForStatus() *openapi3.Response {
	if c.op == nil || c.op.Responses == nil {
		return nil
	}
	if c.onStatus == http.StatusNoContent || c.onStatus == http.StatusResetContent {
		return nil
	}
	ref := c.op.Responses.Value(strconv.Itoa(c.onStatus))
	if ref == nil {
		return nil
	}
	return ref.Value
}

func (c *opSchemaContext) responseBodySchema() *openapi3.SchemaRef {
	resp := c.responseForStatus()
	if resp == nil {
		return nil
	}
	return pickJSONContentSchema(resp.Content)
}

func pickJSONContentSchema(content openapi3.Content) *openapi3.SchemaRef {
	if len(content) == 0 {
		return nil
	}
	if mt := content.Get("application/json"); mt != nil && mt.Schema != nil {
		return mt.Schema
	}
	var keys []string
	for k := range content {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if strings.Contains(strings.ToLower(k), "json") && content[k] != nil && content[k].Schema != nil {
			return content[k].Schema
		}
	}
	return nil
}

func walkAndConvert(root *openapi3.SchemaRef, steps []apispec.Step) *JSONSchema {
	if res := walkAtStep(root, steps, map[*openapi3.Schema]bool{}); res != nil {
		return res
	}
	return &JSONSchema{}
}

func walkAtStep(ref *openapi3.SchemaRef, steps []apispec.Step, visited map[*openapi3.Schema]bool) *JSONSchema {
	if ref == nil || ref.Value == nil {
		return nil
	}
	if len(steps) == 0 {
		return convertOpenAPISchema(ref, map[*openapi3.Schema]bool{})
	}
	s := ref.Value
	if visited[s] {
		return nil
	}
	visited[s] = true
	defer delete(visited, s)

	step, rest := steps[0], steps[1:]
	var allOfParts []*JSONSchema
	var unionParts []*JSONSchema

	if step.IsIndex {
		if s.Items != nil {
			if got := walkAtStep(s.Items, rest, map[*openapi3.Schema]bool{}); got != nil {
				allOfParts = append(allOfParts, got)
			}
		}
		for _, sub := range s.AllOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				allOfParts = append(allOfParts, got)
			}
		}
		for _, sub := range s.OneOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				unionParts = append(unionParts, got)
			}
		}
		for _, sub := range s.AnyOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				unionParts = append(unionParts, got)
			}
		}
	} else {
		if p, ok := s.Properties[step.Field]; ok && p != nil {
			if got := walkAtStep(p, rest, map[*openapi3.Schema]bool{}); got != nil {
				allOfParts = append(allOfParts, got)
			}
		}
		for _, sub := range s.AllOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				allOfParts = append(allOfParts, got)
			}
		}
		for _, sub := range s.OneOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				unionParts = append(unionParts, got)
			}
		}
		for _, sub := range s.AnyOf {
			if got := walkAtStep(sub, steps, visited); got != nil {
				unionParts = append(unionParts, got)
			}
		}
		if len(allOfParts) == 0 && len(unionParts) == 0 && s.AdditionalProperties.Schema != nil {
			return walkAtStep(s.AdditionalProperties.Schema, rest, map[*openapi3.Schema]bool{})
		}
	}

	unionSchema := unionJSONSchemas(unionParts)
	if len(allOfParts) > 0 {
		if unionSchema != nil {
			allOfParts = append(allOfParts, unionSchema)
		}
		return intersectJSONSchemas(allOfParts)
	}
	return unionSchema
}

func unionJSONSchemas(parts []*JSONSchema) *JSONSchema {
	if len(parts) == 0 {
		return nil
	}
	var flat []*JSONSchema
	for _, p := range parts {
		if p == nil {
			continue
		}
		if isPureAnyOf(p) {
			flat = append(flat, p.AnyOf...)
		} else {
			flat = append(flat, p)
		}
	}
	unique := dedupJSONSchemas(flat)
	switch len(unique) {
	case 0:
		return nil
	case 1:
		return unique[0]
	default:
		return &JSONSchema{AnyOf: unique}
	}
}

func isPureAnyOf(js *JSONSchema) bool {
	return js != nil && len(js.AnyOf) > 0 && js.Type == nil && len(js.OneOf) == 0 && len(js.AllOf) == 0 &&
		len(js.Properties) == 0 && js.Items == nil && js.Ref == "" && len(js.Enum) == 0 && js.Const == nil
}

func dedupJSONSchemas(in []*JSONSchema) []*JSONSchema {
	seen := make(map[string]bool, len(in))
	out := make([]*JSONSchema, 0, len(in))
	for _, js := range in {
		if js == nil {
			continue
		}
		key, err := json.Marshal(js)
		if err != nil {
			out = append(out, js)
			continue
		}
		s := string(key)
		if !seen[s] {
			seen[s] = true
			out = append(out, js)
		}
	}
	return out
}

func convertOpenAPISchema(ref *openapi3.SchemaRef, stack map[*openapi3.Schema]bool) *JSONSchema {
	if ref == nil || ref.Value == nil {
		return &JSONSchema{}
	}
	s := ref.Value
	if stack[s] {
		// Break recursive schema cycles cleanly.
		return &JSONSchema{Type: "object"}
	}
	stack[s] = true
	defer delete(stack, s)

	// Flatten allOf into a single concrete schema when present.
	if len(s.AllOf) > 0 {
		return convertAllOfSchema(s, stack)
	}

	out := &JSONSchema{
		Description: s.Description,
		Format:      s.Format,
		Pattern:     s.Pattern,
		Const:       s.Const,
	}
	if len(s.Enum) > 0 {
		out.Enum = slices.Clone(s.Enum)
	}

	// Resolve JSON Schema type(s), translating OpenAPI 3.0 nullable: true.
	var types []string
	if s.Type != nil {
		types = slices.Clone(s.Type.Slice())
	} else {
		switch {
		case len(s.Properties) > 0 || s.AdditionalProperties.Schema != nil:
			types = []string{"object"}
		case s.Items != nil:
			types = []string{"array"}
		}
	}
	if s.Nullable && len(types) > 0 && !slices.Contains(types, "null") {
		types = append(types, "null")
	}
	switch len(types) {
	case 1:
		out.Type = types[0]
	case 0:
	default:
		out.Type = types
	}

	// Numeric bounds (translating OpenAPI 3.0 boolean exclusiveMinimum/Maximum
	// to JSON Schema Draft-07 / 2020-12 numeric exclusiveMinimum/Maximum).
	switch {
	case s.ExclusiveMin.Value != nil:
		v := *s.ExclusiveMin.Value
		out.ExclusiveMinimum = &v
		if s.Min != nil {
			m := *s.Min
			out.Minimum = &m
		}
	case s.ExclusiveMin.IsTrue() && s.Min != nil:
		v := *s.Min
		out.ExclusiveMinimum = &v
	case s.Min != nil:
		v := *s.Min
		out.Minimum = &v
	}

	switch {
	case s.ExclusiveMax.Value != nil:
		v := *s.ExclusiveMax.Value
		out.ExclusiveMaximum = &v
		if s.Max != nil {
			m := *s.Max
			out.Maximum = &m
		}
	case s.ExclusiveMax.IsTrue() && s.Max != nil:
		v := *s.Max
		out.ExclusiveMaximum = &v
	case s.Max != nil:
		v := *s.Max
		out.Maximum = &v
	}

	if s.MultipleOf != nil {
		v := *s.MultipleOf
		out.MultipleOf = &v
	}

	// String constraints.
	if s.MinLength > 0 {
		v := s.MinLength
		out.MinLength = &v
	}
	if s.MaxLength != nil {
		v := *s.MaxLength
		out.MaxLength = &v
	}

	// Array constraints.
	if s.MinItems > 0 {
		v := s.MinItems
		out.MinItems = &v
	}
	if s.MaxItems != nil {
		v := *s.MaxItems
		out.MaxItems = &v
	}
	if s.UniqueItems {
		out.UniqueItems = true
	}
	if s.Items != nil {
		out.Items = convertOpenAPISchema(s.Items, stack)
	}

	// Object constraints.
	if len(s.Required) > 0 {
		req := slices.Clone(s.Required)
		sort.Strings(req)
		out.Required = slices.Compact(req)
	}
	if len(s.Properties) > 0 {
		out.Properties = make(map[string]*JSONSchema, len(s.Properties))
		for k, propRef := range s.Properties {
			out.Properties[k] = convertOpenAPISchema(propRef, stack)
		}
	}
	if s.AdditionalProperties.Has != nil {
		out.AdditionalProperties = *s.AdditionalProperties.Has
	} else if s.AdditionalProperties.Schema != nil {
		out.AdditionalProperties = convertOpenAPISchema(s.AdditionalProperties.Schema, stack)
	}

	// Polymorphic combinators.
	for _, sub := range s.OneOf {
		out.OneOf = append(out.OneOf, convertOpenAPISchema(sub, stack))
	}
	for _, sub := range s.AnyOf {
		out.AnyOf = append(out.AnyOf, convertOpenAPISchema(sub, stack))
	}

	// Collapse pure type-only anyOf unions (produced by OpenAPI 3.1 multi-type
	// arrays such as type: [string, integer, "null"]) into JSON Schema type arrays,
	// and preserve s.Nullable across combinators or null-only schemas.
	if out.Type == nil && len(out.OneOf) == 0 && len(out.AnyOf) > 0 {
		if unionTypes, ok := pureTypeList(out.AnyOf); ok {
			if s.Nullable && !slices.Contains(unionTypes, "null") {
				unionTypes = append(unionTypes, "null")
			}
			out.AnyOf = nil
			if len(unionTypes) == 1 {
				out.Type = unionTypes[0]
			} else {
				out.Type = unionTypes
			}
		}
	}
	if s.Nullable && out.Type == nil {
		switch {
		case len(out.AnyOf) > 0:
			if !schemasIncludeNull(out.AnyOf) {
				out.AnyOf = append(out.AnyOf, &JSONSchema{Type: "null"})
			}
		case len(out.OneOf) > 0:
			if !schemasIncludeNull(out.OneOf) {
				out.OneOf = append(out.OneOf, &JSONSchema{Type: "null"})
			}
		default:
			out.Type = "null"
		}
	}

	return out
}

func pureTypeList(branches []*JSONSchema) ([]string, bool) {
	var types []string
	for _, b := range branches {
		t, ok := isPureTypeSchema(b)
		if !ok {
			return nil, false
		}
		if !slices.Contains(types, t) {
			types = append(types, t)
		}
	}
	return types, len(types) > 0
}

func isPureTypeSchema(js *JSONSchema) (string, bool) {
	if js == nil {
		return "", false
	}
	t, ok := js.Type.(string)
	if !ok || t == "" {
		return "", false
	}
	if js.Items != nil {
		if t != "array" || !isEmptyJSONSchema(js.Items) {
			return "", false
		}
	}
	cp := *js
	cp.Type = nil
	cp.Items = nil
	return t, isEmptyJSONSchema(&cp)
}

func isEmptyJSONSchema(js *JSONSchema) bool {
	if js == nil {
		return true
	}
	return js.Schema == "" && js.ID == "" && js.Ref == "" && js.Title == "" &&
		js.Description == "" && js.Type == nil && js.Format == "" && js.Pattern == "" &&
		js.Const == nil && len(js.Enum) == 0 &&
		js.Minimum == nil && js.Maximum == nil && js.ExclusiveMinimum == nil && js.ExclusiveMaximum == nil &&
		js.MultipleOf == nil && js.MinLength == nil && js.MaxLength == nil &&
		js.MinItems == nil && js.MaxItems == nil && !js.UniqueItems &&
		len(js.Required) == 0 && len(js.Properties) == 0 && js.Items == nil &&
		js.AdditionalProperties == nil && len(js.AllOf) == 0 && len(js.OneOf) == 0 && len(js.AnyOf) == 0
}

func schemasIncludeNull(branches []*JSONSchema) bool {
	for _, b := range branches {
		if schemaIncludesNull(b) {
			return true
		}
	}
	return false
}

func schemaIncludesNull(js *JSONSchema) bool {
	if js == nil {
		return false
	}
	switch t := js.Type.(type) {
	case string:
		if t == "null" {
			return true
		}
	case []string:
		if slices.Contains(t, "null") {
			return true
		}
	}
	return schemasIncludeNull(js.AnyOf) || schemasIncludeNull(js.OneOf)
}

func addNullToSchema(js *JSONSchema) *JSONSchema {
	if js == nil || schemaIncludesNull(js) {
		return js
	}
	cp := *js
	switch t := cp.Type.(type) {
	case string:
		cp.Type = []string{t, "null"}
		return &cp
	case []string:
		cp.Type = append(slices.Clone(t), "null")
		return &cp
	}
	if len(cp.AnyOf) > 0 {
		cp.AnyOf = append(slices.Clone(cp.AnyOf), &JSONSchema{Type: "null"})
		return &cp
	}
	if len(cp.OneOf) > 0 {
		cp.OneOf = append(slices.Clone(cp.OneOf), &JSONSchema{Type: "null"})
		return &cp
	}
	return &JSONSchema{AnyOf: []*JSONSchema{js, {Type: "null"}}}
}

func convertAllOfSchema(s *openapi3.Schema, stack map[*openapi3.Schema]bool) *JSONSchema {
	merged := &JSONSchema{
		Description: s.Description,
	}
	props := map[string]*JSONSchema{}
	reqSet := map[string]bool{}
	var nonObjectBranches []*JSONSchema
	hasExplicitObject := len(s.Properties) > 0 || s.AdditionalProperties.Schema != nil || s.AdditionalProperties.Has != nil
	if s.Type != nil && s.Type.Includes("object") {
		hasExplicitObject = true
	}

	absorb := func(branch *JSONSchema) {
		if branch == nil {
			return
		}
		if merged.Description == "" && branch.Description != "" {
			merged.Description = branch.Description
		}
		for _, r := range branch.Required {
			reqSet[r] = true
		}
		if len(branch.Properties) > 0 {
			hasExplicitObject = true
			for k, v := range branch.Properties {
				if existing, exists := props[k]; exists {
					props[k] = intersectJSONSchemas([]*JSONSchema{existing, v})
				} else {
					props[k] = v
				}
			}
			return
		}
		if branch.Type == "object" {
			hasExplicitObject = true
			return
		}
		nonObjectBranches = append(nonObjectBranches, branch)
	}

	for _, r := range s.Required {
		reqSet[r] = true
	}
	for k, pRef := range s.Properties {
		props[k] = convertOpenAPISchema(pRef, stack)
	}
	for _, sub := range s.AllOf {
		absorb(convertOpenAPISchema(sub, stack))
	}

	if !hasExplicitObject && len(nonObjectBranches) > 0 {
		res := intersectJSONSchemas(nonObjectBranches)
		if res.Description == "" && merged.Description != "" {
			cp := *res
			cp.Description = merged.Description
			res = &cp
		}
		if s.Nullable {
			res = addNullToSchema(res)
		}
		return res
	}

	if s.Nullable {
		merged.Type = []string{"object", "null"}
	} else {
		merged.Type = "object"
	}
	if len(props) > 0 {
		merged.Properties = props
	}
	if len(reqSet) > 0 {
		req := make([]string, 0, len(reqSet))
		for r := range reqSet {
			req = append(req, r)
		}
		sort.Strings(req)
		merged.Required = req
	}
	if s.AdditionalProperties.Has != nil {
		merged.AdditionalProperties = *s.AdditionalProperties.Has
	} else if s.AdditionalProperties.Schema != nil {
		merged.AdditionalProperties = convertOpenAPISchema(s.AdditionalProperties.Schema, stack)
	}
	return merged
}

func intersectJSONSchemas(branches []*JSONSchema) *JSONSchema {
	unique := dedupJSONSchemas(branches)
	if len(unique) == 0 {
		return &JSONSchema{}
	}
	if len(unique) == 1 {
		return unique[0]
	}

	var intersectedTypes []string
	haveTypes := false
	hasComplexCombinator := false

	for _, b := range unique {
		if len(b.OneOf) > 0 || len(b.AnyOf) > 0 || len(b.AllOf) > 0 || b.Ref != "" {
			hasComplexCombinator = true
			break
		}
		bt := schemaTypesSlice(b.Type)
		if len(bt) == 0 {
			continue
		}
		if !haveTypes {
			intersectedTypes = bt
			haveTypes = true
			continue
		}
		intersectedTypes = intersectTypeSlices(intersectedTypes, bt)
		if len(intersectedTypes) == 0 {
			return &JSONSchema{AllOf: unique}
		}
	}
	if hasComplexCombinator {
		return &JSONSchema{AllOf: unique}
	}

	// If any branch is an object with properties, merge object properties.
	hasObj := slices.Contains(intersectedTypes, "object")
	for _, b := range unique {
		if len(b.Properties) > 0 {
			hasObj = true
		}
	}
	if hasObj {
		props := map[string]*JSONSchema{}
		reqSet := map[string]bool{}
		var desc string
		for _, b := range unique {
			if desc == "" && b.Description != "" {
				desc = b.Description
			}
			for _, r := range b.Required {
				reqSet[r] = true
			}
			for k, v := range b.Properties {
				if prev, ok := props[k]; ok {
					props[k] = intersectJSONSchemas([]*JSONSchema{prev, v})
				} else {
					props[k] = v
				}
			}
		}
		out := &JSONSchema{Description: desc, Properties: props}
		setJSONSchemaTypes(out, intersectedTypes, "object")
		if len(reqSet) > 0 {
			req := make([]string, 0, len(reqSet))
			for r := range reqSet {
				req = append(req, r)
			}
			sort.Strings(req)
			out.Required = req
		}
		return out
	}

	// Scalar / array intersection: merge tighter scalar bounds.
	out := &JSONSchema{}
	for _, b := range unique {
		if out.Description == "" && b.Description != "" {
			out.Description = b.Description
		}
		if out.Format == "" && b.Format != "" {
			out.Format = b.Format
		}
		if b.Pattern != "" {
			if out.Pattern != "" && out.Pattern != b.Pattern {
				return &JSONSchema{AllOf: unique}
			}
			out.Pattern = b.Pattern
		}
		if b.MultipleOf != nil {
			if out.MultipleOf != nil && *out.MultipleOf != *b.MultipleOf {
				return &JSONSchema{AllOf: unique}
			}
			v := *b.MultipleOf
			out.MultipleOf = &v
		}
		if b.Const != nil {
			if out.Const != nil && out.Const != b.Const {
				return &JSONSchema{AllOf: unique}
			}
			out.Const = b.Const
		}
		if len(b.Enum) > 0 {
			if len(out.Enum) == 0 {
				out.Enum = slices.Clone(b.Enum)
			} else {
				var inter []any
				for _, x := range out.Enum {
					if slices.Contains(b.Enum, x) {
						inter = append(inter, x)
					}
				}
				out.Enum = inter
			}
		}
		if b.Minimum != nil {
			v := *b.Minimum
			if out.Minimum == nil || v > *out.Minimum {
				out.Minimum = &v
			}
		}
		if b.Maximum != nil {
			v := *b.Maximum
			if out.Maximum == nil || v < *out.Maximum {
				out.Maximum = &v
			}
		}
		if b.ExclusiveMinimum != nil {
			v := *b.ExclusiveMinimum
			if out.ExclusiveMinimum == nil || v > *out.ExclusiveMinimum {
				out.ExclusiveMinimum = &v
			}
		}
		if b.ExclusiveMaximum != nil {
			v := *b.ExclusiveMaximum
			if out.ExclusiveMaximum == nil || v < *out.ExclusiveMaximum {
				out.ExclusiveMaximum = &v
			}
		}
		if b.MinLength != nil {
			v := *b.MinLength
			if out.MinLength == nil || v > *out.MinLength {
				out.MinLength = &v
			}
		}
		if b.MaxLength != nil {
			v := *b.MaxLength
			if out.MaxLength == nil || v < *out.MaxLength {
				out.MaxLength = &v
			}
		}
		if b.MinItems != nil {
			v := *b.MinItems
			if out.MinItems == nil || v > *out.MinItems {
				out.MinItems = &v
			}
		}
		if b.MaxItems != nil {
			v := *b.MaxItems
			if out.MaxItems == nil || v < *out.MaxItems {
				out.MaxItems = &v
			}
		}
		if b.UniqueItems {
			out.UniqueItems = true
		}
		if b.Items != nil {
			if out.Items == nil {
				out.Items = b.Items
			} else {
				out.Items = intersectJSONSchemas([]*JSONSchema{out.Items, b.Items})
			}
		}
	}
	setJSONSchemaTypes(out, intersectedTypes, "")
	return out
}

func schemaTypesSlice(t any) []string {
	switch x := t.(type) {
	case string:
		if x != "" {
			return []string{x}
		}
	case []string:
		return slices.Clone(x)
	}
	return nil
}

func typeMatchesAllowed(candidate string, allowed []string) bool {
	return slices.Contains(allowed, candidate) || (candidate == "integer" && slices.Contains(allowed, "number"))
}

func intersectTypeSlices(a, b []string) []string {
	var candidates []string
	for _, x := range a {
		if !slices.Contains(candidates, x) {
			candidates = append(candidates, x)
		}
	}
	for _, x := range b {
		if !slices.Contains(candidates, x) {
			candidates = append(candidates, x)
		}
	}
	var matched []string
	for _, c := range candidates {
		if typeMatchesAllowed(c, a) && typeMatchesAllowed(c, b) {
			matched = append(matched, c)
		}
	}
	if slices.Contains(matched, "number") {
		matched = slices.DeleteFunc(matched, func(x string) bool { return x == "integer" })
	}
	return matched
}

func setJSONSchemaTypes(dst *JSONSchema, types []string, fallback string) {
	switch len(types) {
	case 0:
		if fallback != "" {
			dst.Type = fallback
		}
	case 1:
		dst.Type = types[0]
	default:
		dst.Type = types
	}
}

// cloneWithoutRootMeta returns a copy of js without $schema or $id for embedding
// inside AsyncAPI components.schemas or bindings.
func cloneWithoutRootMeta(js *JSONSchema) *JSONSchema {
	if js == nil {
		return nil
	}
	cp := *js
	cp.Schema = ""
	cp.ID = ""
	return &cp
}
