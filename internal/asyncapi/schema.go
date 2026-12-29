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
	OneOf                []*JSONSchema          `json:"oneOf,omitempty" yaml:"oneOf,omitempty"`
	AnyOf                []*JSONSchema          `json:"anyOf,omitempty" yaml:"anyOf,omitempty"`
}

// DerivedEvent holds the derived key and value JSON Schemas and metadata for
// one x-conduktor-event declaration.
type DerivedEvent struct {
	Service          string      `json:"service" yaml:"service"`
	OperationID      string      `json:"operationId" yaml:"operationId"`
	Method           string      `json:"method" yaml:"method"`
	PathTemplate     string      `json:"path" yaml:"path"`
	On               int         `json:"on" yaml:"on"`
	Topic            string      `json:"topic" yaml:"topic"`
	EventType        string      `json:"eventType" yaml:"eventType"`
	CloudEventSource string      `json:"source" yaml:"source"`
	KeyExpr          string      `json:"keyExpr" yaml:"keyExpr"`
	KeySchema        *JSONSchema `json:"keySchema" yaml:"keySchema"`
	PayloadSchema    *JSONSchema `json:"schema" yaml:"schema"`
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

		out = append(out, DerivedEvent{
			Service:          svc.Name(),
			OperationID:      op.ID,
			Method:           op.Method,
			PathTemplate:     op.PathTemplate,
			On:               op.Event.On,
			Topic:            op.Event.Topic,
			EventType:        op.Event.Type,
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
	cur := root
	for _, step := range steps {
		if cur == nil || cur.Value == nil {
			return &JSONSchema{}
		}
		if step.IsIndex {
			cur = lookupArrayItems(cur)
		} else {
			cur = lookupObjectProperty(cur, step.Field)
		}
	}
	if cur == nil || cur.Value == nil {
		return &JSONSchema{}
	}
	return convertOpenAPISchema(cur, map[*openapi3.Schema]bool{})
}

func lookupArrayItems(ref *openapi3.SchemaRef) *openapi3.SchemaRef {
	visited := map[*openapi3.Schema]bool{}
	var find func(sr *openapi3.SchemaRef) *openapi3.SchemaRef
	find = func(sr *openapi3.SchemaRef) *openapi3.SchemaRef {
		if sr == nil || sr.Value == nil || visited[sr.Value] {
			return nil
		}
		visited[sr.Value] = true
		if sr.Value.Items != nil {
			return sr.Value.Items
		}
		for _, sub := range sr.Value.AllOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		for _, sub := range sr.Value.OneOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		for _, sub := range sr.Value.AnyOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		return nil
	}
	return find(ref)
}

func lookupObjectProperty(ref *openapi3.SchemaRef, field string) *openapi3.SchemaRef {
	visited := map[*openapi3.Schema]bool{}
	var find func(sr *openapi3.SchemaRef) *openapi3.SchemaRef
	find = func(sr *openapi3.SchemaRef) *openapi3.SchemaRef {
		if sr == nil || sr.Value == nil || visited[sr.Value] {
			return nil
		}
		visited[sr.Value] = true
		s := sr.Value
		if p, ok := s.Properties[field]; ok && p != nil {
			return p
		}
		for _, sub := range s.AllOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		for _, sub := range s.OneOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		for _, sub := range s.AnyOf {
			if got := find(sub); got != nil {
				return got
			}
		}
		if s.AdditionalProperties.Schema != nil {
			return s.AdditionalProperties.Schema
		}
		return nil
	}
	return find(ref)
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

	return out
}

func convertAllOfSchema(s *openapi3.Schema, stack map[*openapi3.Schema]bool) *JSONSchema {
	merged := &JSONSchema{
		Description: s.Description,
	}
	props := map[string]*JSONSchema{}
	reqSet := map[string]bool{}
	var nonObjectBranches []*JSONSchema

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
			for k, v := range branch.Properties {
				props[k] = v
			}
			return
		}
		if branch.Type != nil && branch.Type != "object" {
			nonObjectBranches = append(nonObjectBranches, branch)
		}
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

	if len(props) == 0 && len(nonObjectBranches) == 1 {
		return nonObjectBranches[0]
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
