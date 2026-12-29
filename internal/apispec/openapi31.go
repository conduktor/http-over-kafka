package apispec

import (
	"bytes"
	"encoding/json"
	"maps"
	"strings"

	"github.com/oasdiff/yaml"
)

// schema31OnlyFields are JSON Schema 2020-12 keywords that kin-openapi rejects
// when validating an OpenAPI 3.0.3 document.
var schema31OnlyFields = []string{
	"$schema", "$id", "$anchor", "$dynamicRef", "$dynamicAnchor", "$vocabulary", "$comment", "$defs",
	"contentEncoding", "contentMediaType", "contentSchema",
	"prefixItems", "contains", "minContains", "maxContains",
	"patternProperties", "dependentSchemas", "dependentRequired", "propertyNames",
	"unevaluatedItems", "unevaluatedProperties",
	"if", "then", "else",
}

var httpMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

// NormalizeOpenAPI pre-normalizes an OpenAPI 3.1.x YAML or JSON document into
// an OpenAPI 3.0.3 JSON document compatible with kin-openapi. Non-3.1 inputs
// are returned untouched.
func NormalizeOpenAPI(data []byte) ([]byte, error) { return normalizeOpenAPI31(data) }

func parseOpenAPIRoot(data, trimmed []byte) (map[string]any, bool) {
	var root map[string]any
	if trimmed[0] == '{' && json.Unmarshal(trimmed, &root) == nil {
		return root, root != nil
	}
	if _, err := yaml.Unmarshal(data, &root, yaml.DecodeOpts{DisableTimestamps: true}); err == nil {
		return root, root != nil
	}
	return nil, false
}

// normalizeOpenAPI31 pre-normalizes an OpenAPI 3.1.x YAML or JSON document
// into an OpenAPI 3.0.3 JSON document before kin-openapi loads and validates
// it. Non-3.1 documents (and syntactically invalid inputs, so the loader emits
// its standard parse error) are returned untouched.
func normalizeOpenAPI31(data []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return data, nil
	}
	root, ok := parseOpenAPIRoot(data, trimmed)
	if !ok {
		return data, nil
	}
	ver, ok := root["openapi"].(string)
	if !ok || (!strings.HasPrefix(ver, "3.1.") && ver != "3.1") {
		return data, nil
	}

	root["openapi"] = "3.0.3"
	delete(root, "jsonSchemaDialect")
	delete(root, "webhooks")
	if _, hasPaths := root["paths"]; !hasPaths {
		root["paths"] = map[string]any{}
	}
	if info, ok := root["info"].(map[string]any); ok {
		delete(info, "summary")
		if lic, ok := info["license"].(map[string]any); ok {
			delete(lic, "identifier")
		}
	}
	// Hoist top-level $defs (common in JSON Schema / Pydantic 3.1 generators)
	// into components.schemas so #/$defs/Name references resolve cleanly.
	if defs, ok := root["$defs"].(map[string]any); ok {
		comp, _ := root["components"].(map[string]any)
		if comp == nil {
			comp = map[string]any{}
			root["components"] = comp
		}
		schemas, _ := comp["schemas"].(map[string]any)
		if schemas == nil {
			schemas = map[string]any{}
			comp["schemas"] = schemas
		}
		for k, v := range defs {
			if _, exists := schemas[k]; !exists {
				schemas[k] = v
			}
		}
		delete(root, "$defs")
	}

	if paths, ok := root["paths"].(map[string]any); ok {
		for k, item := range paths {
			if strings.HasPrefix(k, "x-") {
				continue
			}
			normalizePathItem(item)
		}
	}
	if comp, ok := root["components"].(map[string]any); ok {
		delete(comp, "pathItems")
		if schemas, ok := comp["schemas"].(map[string]any); ok {
			for k, s := range schemas {
				schemas[k] = normalizeSchema(s)
			}
		}
		if params, ok := comp["parameters"].(map[string]any); ok {
			for _, p := range params {
				normalizeParameterOrHeader(p)
			}
		}
		if hdrs, ok := comp["headers"].(map[string]any); ok {
			for _, h := range hdrs {
				normalizeParameterOrHeader(h)
			}
		}
		if rbs, ok := comp["requestBodies"].(map[string]any); ok {
			for _, rb := range rbs {
				normalizeRequestBody(rb)
			}
		}
		if resps, ok := comp["responses"].(map[string]any); ok {
			for _, r := range resps {
				normalizeResponse(r)
			}
		}
		if cbs, ok := comp["callbacks"].(map[string]any); ok {
			for _, cb := range cbs {
				normalizeCallback(cb)
			}
		}
		for _, section := range []string{"examples", "links", "securitySchemes"} {
			if m, ok := comp[section].(map[string]any); ok {
				for _, entry := range m {
					if em, ok := entry.(map[string]any); ok {
						stripRefSiblings(em)
					}
				}
			}
		}
	}

	return json.Marshal(root)
}

func rewriteRefTarget(ref string) string {
	return strings.Replace(ref, "#/$defs/", "#/components/schemas/", 1)
}

// stripRefSiblings cleans OpenAPI 3.1 $ref objects that carry sibling
// summary/description fields, which OpenAPI 3.0.3 forbids.
func stripRefSiblings(m map[string]any) bool {
	ref, ok := m["$ref"].(string)
	if !ok || ref == "" {
		return false
	}
	clear(m)
	m["$ref"] = rewriteRefTarget(ref)
	return true
}

func normalizePathItem(v any) {
	m, ok := v.(map[string]any)
	if !ok || stripRefSiblings(m) {
		return
	}
	normalizeParameters(m["parameters"])
	for _, method := range httpMethods {
		if op, ok := m[method]; ok {
			normalizeOperation(op)
		}
	}
}

func normalizeOperation(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	normalizeParameters(m["parameters"])
	normalizeRequestBody(m["requestBody"])
	normalizeResponses(m["responses"])
	if cbs, ok := m["callbacks"].(map[string]any); ok {
		for _, cb := range cbs {
			normalizeCallback(cb)
		}
	}
}

func normalizeCallback(v any) {
	m, ok := v.(map[string]any)
	if !ok || stripRefSiblings(m) {
		return
	}
	for k, pi := range m {
		if strings.HasPrefix(k, "x-") {
			continue
		}
		normalizePathItem(pi)
	}
}

func normalizeParameters(v any) {
	list, ok := v.([]any)
	if !ok {
		return
	}
	for _, p := range list {
		normalizeParameterOrHeader(p)
	}
}

func normalizeParameterOrHeader(v any) {
	m, ok := v.(map[string]any)
	if !ok || stripRefSiblings(m) {
		return
	}
	if s, ok := m["schema"]; ok {
		m["schema"] = normalizeSchema(s)
	}
	normalizeContent(m["content"])
}

func normalizeRequestBody(v any) {
	m, ok := v.(map[string]any)
	if !ok || stripRefSiblings(m) {
		return
	}
	normalizeContent(m["content"])
}

func normalizeResponses(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	for k, r := range m {
		if strings.HasPrefix(k, "x-") {
			continue
		}
		normalizeResponse(r)
	}
}

func normalizeResponse(v any) {
	m, ok := v.(map[string]any)
	if !ok || stripRefSiblings(m) {
		return
	}
	normalizeContent(m["content"])
	if hdrs, ok := m["headers"].(map[string]any); ok {
		for _, h := range hdrs {
			normalizeParameterOrHeader(h)
		}
	}
	if links, ok := m["links"].(map[string]any); ok {
		for _, l := range links {
			if lm, ok := l.(map[string]any); ok {
				stripRefSiblings(lm)
			}
		}
	}
}

func normalizeContent(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	for _, mt := range m {
		mtMap, ok := mt.(map[string]any)
		if !ok {
			continue
		}
		if s, ok := mtMap["schema"]; ok {
			mtMap["schema"] = normalizeSchema(s)
		}
	}
}

func normalizeSchema(v any) any {
	if b, ok := v.(bool); ok {
		if b {
			return map[string]any{}
		}
		return map[string]any{"not": map[string]any{}}
	}
	s, ok := v.(map[string]any)
	if !ok {
		return v
	}
	if ref, hasRef := s["$ref"].(string); hasRef && ref != "" {
		target := rewriteRefTarget(ref)
		if nb, _ := s["nullable"].(bool); nb {
			return map[string]any{
				"allOf":    []any{map[string]any{"$ref": target}},
				"nullable": true,
			}
		}
		return map[string]any{"$ref": target}
	}

	if c, hasConst := s["const"]; hasConst {
		delete(s, "const")
		if c == nil {
			s["nullable"] = true
		}
		s["enum"] = []any{c}
	}

	if em, has := s["exclusiveMinimum"]; has {
		if _, isBool := em.(bool); !isBool && isNumber(em) {
			s["minimum"] = em
			s["exclusiveMinimum"] = true
		}
	}
	if em, has := s["exclusiveMaximum"]; has {
		if _, isBool := em.(bool); !isBool && isNumber(em) {
			s["maximum"] = em
			s["exclusiveMaximum"] = true
		}
	}

	switch t := s["type"].(type) {
	case string:
		if t == "null" {
			delete(s, "type")
			s["nullable"] = true
		}
	case []any:
		var nonNull []string
		hasNull := false
		for _, elem := range t {
			str, ok := elem.(string)
			if !ok {
				continue
			}
			if str == "null" {
				hasNull = true
			} else {
				nonNull = append(nonNull, str)
			}
		}
		if hasNull {
			s["nullable"] = true
		}
		switch len(nonNull) {
		case 0:
			delete(s, "type")
		case 1:
			s["type"] = nonNull[0]
		default:
			delete(s, "type")
			branches := make([]any, 0, len(nonNull))
			for i, typ := range nonNull {
				b := map[string]any{"type": typ}
				if typ == "array" {
					b["items"] = map[string]any{}
				}
				if hasNull && i == 0 {
					b["nullable"] = true
				}
				branches = append(branches, b)
			}
			s["anyOf"] = branches
		}
	}

	if exs, isSlice := s["examples"].([]any); isSlice {
		if _, hasEx := s["example"]; !hasEx && len(exs) > 0 {
			s["example"] = exs[0]
		}
		delete(s, "examples")
	}

	// OpenAPI 3.1 generators (e.g. FastAPI/Pydantic) often emit nullable fields
	// as anyOf/oneOf: [<schema>, {"type": "null"}].
	for _, kw := range []string{"anyOf", "oneOf"} {
		arr, ok := s[kw].([]any)
		if !ok {
			continue
		}
		kept := make([]any, 0, len(arr))
		removedNull := false
		for _, branch := range arr {
			if isNullOnlySchema(branch) {
				removedNull = true
				continue
			}
			kept = append(kept, branch)
		}
		if !removedNull {
			continue
		}
		s["nullable"] = true
		switch len(kept) {
		case 0:
			delete(s, kw)
		case 1:
			norm := normalizeSchema(kept[0])
			if nm, ok := norm.(map[string]any); ok {
				if _, hasRef := nm["$ref"]; hasRef {
					delete(s, kw)
					s["allOf"] = []any{nm}
				} else if canInlineBranch(s, nm, kw) {
					delete(s, kw)
					maps.Copy(s, nm)
				} else {
					s[kw] = []any{nm}
				}
			} else {
				s[kw] = []any{norm}
			}
		default:
			s[kw] = kept
		}
	}

	if props, ok := s["properties"].(map[string]any); ok {
		for k, ps := range props {
			props[k] = normalizeSchema(ps)
		}
	}
	if items, hasItems := s["items"]; hasItems {
		if _, isTuple := items.([]any); isTuple {
			s["items"] = map[string]any{}
		} else {
			s["items"] = normalizeSchema(items)
		}
	}
	if s["type"] == "array" {
		if _, hasItems := s["items"]; !hasItems {
			s["items"] = map[string]any{}
		}
	}
	if ap, hasAP := s["additionalProperties"]; hasAP {
		if _, isBool := ap.(bool); !isBool {
			s["additionalProperties"] = normalizeSchema(ap)
		}
	}
	for _, kw := range []string{"allOf", "anyOf", "oneOf"} {
		if arr, ok := s[kw].([]any); ok {
			for i := range arr {
				arr[i] = normalizeSchema(arr[i])
			}
		}
	}
	if notS, hasNot := s["not"]; hasNot {
		s["not"] = normalizeSchema(notS)
	}

	for _, k := range schema31OnlyFields {
		delete(s, k)
	}
	return s
}

func isNumber(v any) bool {
	switch v.(type) {
	case float64, float32, int, int64, int32, uint, uint64, uint32, json.Number:
		return true
	default:
		return false
	}
}

func isNullOnlySchema(v any) bool {
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return false
	}
	if t, ok := m["type"].(string); ok && t == "null" {
		return true
	}
	if arr, ok := m["type"].([]any); ok && len(arr) == 1 {
		if t, ok := arr[0].(string); ok && t == "null" {
			return true
		}
	}
	return false
}

func canInlineBranch(parent, branch map[string]any, kw string) bool {
	for k := range branch {
		if k == "nullable" {
			continue
		}
		if _, collision := parent[k]; collision && k != kw {
			return false
		}
	}
	return true
}
