package suggest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/getkin/kin-openapi/openapi3"
	"gopkg.in/yaml.v3"
)

// MaxAutoValueFields bounds the number of top-level properties automatically
// pulled into an event value template on wide legacy schemas.
const MaxAutoValueFields = 16

// Options configures OpenAPI x-conduktor-event suggestion.
type Options struct {
	// Service is the service identifier (e.g. "payments"). When empty, it is
	// inferred from Filename or the OpenAPI info.title.
	Service string
	// Filename is the source OpenAPI path, used for service inference and diffs.
	Filename string
	// Spec is the raw OpenAPI 3.0 YAML or JSON bytes.
	Spec []byte
	// AI enables optional build-time LLM refinement with deterministic fallback.
	AI bool
	// AIBaseURL overrides HOK_AI_BASE_URL (default https://api.openai.com/v1).
	AIBaseURL string
	// AIModel overrides HOK_AI_MODEL (default gpt-4o-mini).
	AIModel string
	// AIAPIKey overrides HOK_AI_API_KEY / OPENAI_API_KEY / ANTHROPIC_API_KEY.
	AIAPIKey string
	// HTTPClient is an optional HTTP client used for AI requests.
	HTTPClient *http.Client
}

// ValueField is an ordered entry in a suggested event value mapping.
type ValueField struct {
	Name string
	Expr string
}

// Suggestion describes one proposed x-conduktor-event block (and optional
// generated operationId) on an HTTP mutation.
type Suggestion struct {
	Method               string
	Path                 string
	OperationID          string
	GeneratedOperationID bool
	On                   int
	Topic                string
	Type                 string
	Key                  string
	Fields               []ValueField
	Value                map[string]any
	Source               string // "heuristic" or "ai"
}

// Skipped records a mutation that was left unchanged and why.
type Skipped struct {
	Method      string
	Path        string
	OperationID string
	Reason      string
}

// Result holds the validated OpenAPI YAML with suggested x-conduktor-event
// blocks and structured metadata for summaries or diffs.
type Result struct {
	Service     string
	YAML        []byte
	Suggestions []Suggestion
	Skipped     []Skipped
	Warnings    []string
}

type opCandidate struct {
	method               string
	path                 string
	operationID          string
	generatedOperationID bool
	summary              string
	description          string
	on                   int
	declared2xx          []int
	pathParams           []string
	responseProps        []propInfo
	requestProps         []propInfo
	hasLocationHeader    bool
	heuristic            Suggestion
}

type propInfo struct {
	Name     string
	Type     string
	Format   string
	Required bool
	IsScalar bool
}

var pathParamPattern = regexp.MustCompile(`^\{([A-Za-z_][A-Za-z0-9_.-]*)\}$`)
var validIdentField = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)

var mutationMethodOrder = []string{
	http.MethodPost,
	http.MethodPut,
	http.MethodPatch,
	http.MethodDelete,
}

// Suggest analyzes an OpenAPI 3.0 contract and proposes valid x-conduktor-event
// mappings for mutations that do not yet declare one.
//
// Hard safety rail (SPEC.md §5): the output YAML is ALWAYS validated through
// apispec.Load(service, outYAML) before returning. When AI refinement is
// enabled and produces an invalid or unparseable suggestion, Suggest
// automatically falls back to the deterministic contract analyzer.
func Suggest(ctx context.Context, opts Options) (*Result, error) {
	if len(opts.Spec) == 0 {
		return nil, errors.New("suggest: empty OpenAPI specification")
	}
	service := opts.Service
	if service == "" {
		service = InferServiceName(opts.Filename, opts.Spec)
	}
	if err := wire.ValidateName("service", service); err != nil {
		return nil, err
	}

	norm, err := apispec.NormalizeOpenAPI(opts.Spec)
	if err != nil {
		return nil, fmt.Errorf("suggest: normalize openapi: %w", err)
	}
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = false
	doc, err := loader.LoadFromData(norm)
	if err != nil {
		return nil, fmt.Errorf("suggest: load openapi: %w", err)
	}
	if err := doc.Validate(ctx); err != nil {
		return nil, fmt.Errorf("suggest: validate openapi: %w", err)
	}

	usedOpIDs := map[string]bool{}
	usedEventTypes := map[string]bool{}
	if doc.Paths != nil {
		for _, p := range doc.Paths.InMatchingOrder() {
			item := doc.Paths.Value(p)
			for _, op := range item.Operations() {
				if op.OperationID != "" {
					usedOpIDs[op.OperationID] = true
				}
				if rawEv, ok := op.Extensions[apispec.ExtEvent]; ok {
					if m, ok := rawEv.(map[string]any); ok {
						if t, ok := m["type"].(string); ok && t != "" {
							usedEventTypes[t] = true
						}
					}
				}
			}
		}
	}

	topic := defaultTopicForService(service)
	var (
		generatedOpIDs = map[string]string{} // "METHOD /path" -> generated operationId
		candidates     []opCandidate
		skipped        []Skipped
		detWarnings    []string
	)

	if doc.Paths != nil {
		for _, pathTmpl := range doc.Paths.InMatchingOrder() {
			item := doc.Paths.Value(pathTmpl)
			ops := item.Operations()
			for _, method := range mutationMethodOrder {
				op, ok := ops[method]
				if !ok || op == nil || !wire.IsMutation(method) {
					continue
				}
				opID := op.OperationID
				genID := false
				if opID == "" {
					opID = InferOperationID(method, pathTmpl, usedOpIDs)
					genID = true
					generatedOpIDs[method+" "+pathTmpl] = opID
				}
				if _, hasEvent := op.Extensions[apispec.ExtEvent]; hasEvent {
					skipped = append(skipped, Skipped{
						Method: method, Path: pathTmpl, OperationID: opID,
						Reason: "already declares x-conduktor-event",
					})
					continue
				}

				declared2xx := declaredSuccessStatuses(op)
				if len(declared2xx) == 0 {
					skipped = append(skipped, Skipped{
						Method: method, Path: pathTmpl, OperationID: opID,
						Reason: "no 2xx response declared",
					})
					continue
				}
				on := pickPreferredStatus(method, declared2xx)
				pathParams := extractPathParams(pathTmpl)
				respProps, hasLocation := extractResponseProps(op, on)
				reqProps := extractRequestProps(op)

				keyExpr, keyField := pickKeyExpr(pathTmpl, pathParams, respProps, reqProps, hasLocation)
				if keyExpr == "" {
					skipped = append(skipped, Skipped{
						Method: method, Path: pathTmpl, OperationID: opID,
						Reason: "no deterministic entity key in response, request, or path",
					})
					continue
				}

				fields, skippedOptional := buildValueFields(keyField, keyExpr, pathParams, respProps, reqProps)
				if isOptionalKeyExpr(keyExpr, keyField, respProps, reqProps) {
					detWarnings = append(detWarnings, fmt.Sprintf("%s %s (%s): key %s is not marked required in OpenAPI; event derivation fails when omitted",
						method, pathTmpl, opID, keyExpr))
				}
				if len(skippedOptional) > 0 {
					detWarnings = append(detWarnings, fmt.Sprintf("%s %s (%s): skipped optional properties [%s]; add to required or map manually if always present",
						method, pathTmpl, opID, strings.Join(skippedOptional, ", ")))
				}
				valMap := make(map[string]any, len(fields))
				for _, f := range fields {
					valMap[f.Name] = f.Expr
				}

				evType := InferEventType(method, pathTmpl, opID, usedEventTypes)
				s := Suggestion{
					Method:               method,
					Path:                 pathTmpl,
					OperationID:          opID,
					GeneratedOperationID: genID,
					On:                   on,
					Topic:                topic,
					Type:                 evType,
					Key:                  keyExpr,
					Fields:               fields,
					Value:                valMap,
					Source:               "heuristic",
				}
				candidates = append(candidates, opCandidate{
					method:               method,
					path:                 pathTmpl,
					operationID:          opID,
					generatedOperationID: genID,
					summary:              op.Summary,
					description:          op.Description,
					on:                   on,
					declared2xx:          declared2xx,
					pathParams:           pathParams,
					responseProps:        respProps,
					requestProps:         reqProps,
					hasLocationHeader:    hasLocation,
					heuristic:            s,
				})
			}
		}
	}

	detSuggestions := make([]Suggestion, len(candidates))
	for i, c := range candidates {
		detSuggestions[i] = c.heuristic
	}

	detYAML, err := applyToYAML(opts.Spec, generatedOpIDs, detSuggestions)
	if err != nil {
		return nil, fmt.Errorf("suggest: serialize YAML: %w", err)
	}
	if _, err := apispec.Load(service, detYAML); err != nil {
		return nil, fmt.Errorf("suggest: contract validation failed: %w", err)
	}

	res := &Result{
		Service:     service,
		YAML:        detYAML,
		Suggestions: detSuggestions,
		Skipped:     skipped,
	}

	if !opts.AI || len(candidates) == 0 {
		res.Warnings = detWarnings
		return res, nil
	}

	// Optional AI refinement with strict apispec.Load safety rail and fallback.
	aiSuggestions, err := refineWithAI(ctx, opts, service, candidates)
	if err != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("AI refinement unavailable, falling back to deterministic analyzer: %v", err))
		res.Warnings = append(res.Warnings, detWarnings...)
		return res, nil
	}
	aiYAML, err := applyToYAML(opts.Spec, generatedOpIDs, aiSuggestions)
	if err != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("AI output YAML serialization failed, falling back to deterministic analyzer: %v", err))
		res.Warnings = append(res.Warnings, detWarnings...)
		return res, nil
	}
	if _, err := apispec.Load(service, aiYAML); err != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("AI suggestion failed apispec.Load safety rail (%v), falling back to deterministic analyzer", err))
		res.Warnings = append(res.Warnings, detWarnings...)
		return res, nil
	}
	res.YAML = aiYAML
	res.Suggestions = aiSuggestions
	return res, nil
}

func defaultTopicForService(service string) string {
	if service == "http" {
		// "http.*" is reserved by apispec for commands, responses, and results.
		return "http-service.events"
	}
	return service + ".events"
}

func declaredSuccessStatuses(op *openapi3.Operation) []int {
	if op == nil || op.Responses == nil {
		return nil
	}
	var codes []int
	for codeStr, ref := range op.Responses.Map() {
		if ref == nil {
			continue
		}
		code, err := strconv.Atoi(codeStr)
		if err == nil && code >= 200 && code <= 299 {
			codes = append(codes, code)
		}
	}
	sort.Ints(codes)
	return codes
}

func pickPreferredStatus(method string, declared []int) int {
	var prefs []int
	switch strings.ToUpper(method) {
	case http.MethodPost:
		prefs = []int{201, 200, 202, 204}
	case http.MethodDelete:
		prefs = []int{200, 204, 202, 201}
	default:
		prefs = []int{200, 201, 202, 204}
	}
	for _, p := range prefs {
		if slices.Contains(declared, p) {
			return p
		}
	}
	return declared[0]
}

func extractPathParams(pathTmpl string) []string {
	var params []string
	for seg := range strings.SplitSeq(strings.TrimPrefix(pathTmpl, "/"), "/") {
		if m := pathParamPattern.FindStringSubmatch(seg); m != nil {
			params = append(params, m[1])
		}
	}
	return params
}

func extractResponseProps(op *openapi3.Operation, status int) (props []propInfo, hasLocation bool) {
	if op == nil || op.Responses == nil {
		return nil, false
	}
	ref := op.Responses.Value(strconv.Itoa(status))
	if ref == nil || ref.Value == nil {
		return nil, false
	}
	for hName := range ref.Value.Headers {
		if strings.EqualFold(hName, "Location") {
			hasLocation = true
		}
	}
	// HTTP 204 and 205 carry no response body.
	if status == http.StatusNoContent || status == http.StatusResetContent {
		return nil, hasLocation
	}
	return extractContentProps(ref.Value.Content), hasLocation
}

func extractRequestProps(op *openapi3.Operation) []propInfo {
	if op == nil || op.RequestBody == nil || op.RequestBody.Value == nil {
		return nil
	}
	return extractContentProps(op.RequestBody.Value.Content)
}

func extractContentProps(content openapi3.Content) []propInfo {
	if len(content) == 0 {
		return nil
	}
	mt := jsonMediaType(content)
	if mt == nil || mt.Schema == nil {
		return nil
	}
	return flattenObjectProperties(mt.Schema)
}

func jsonMediaType(content openapi3.Content) *openapi3.MediaType {
	if mt := content.Get("application/json"); mt != nil {
		return mt
	}
	var keys []string
	for k := range content {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		low := strings.ToLower(k)
		if strings.Contains(low, "json") {
			return content[k]
		}
	}
	return nil
}

func flattenObjectProperties(ref *openapi3.SchemaRef) []propInfo {
	props := map[string]*openapi3.Schema{}
	reqSet := map[string]bool{}
	visited := map[*openapi3.Schema]bool{}

	var collect func(sr *openapi3.SchemaRef)
	collect = func(sr *openapi3.SchemaRef) {
		if sr == nil || sr.Value == nil {
			return
		}
		s := sr.Value
		if visited[s] {
			return
		}
		visited[s] = true
		for _, r := range s.Required {
			reqSet[r] = true
		}
		for name, pRef := range s.Properties {
			if pRef != nil && pRef.Value != nil {
				props[name] = pRef.Value
			}
		}
		for _, sub := range s.AllOf {
			collect(sub)
		}
	}
	collect(ref)

	var names []string
	for name := range props {
		// Expr steps only traverse valid identifier field names.
		if !validIdentField.MatchString(name) {
			continue
		}
		if IsSensitiveField(name, props[name]) {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]propInfo, 0, len(names))
	for _, name := range names {
		ps := props[name]
		typ := primarySchemaType(ps)
		isScalar := typ == "string" || typ == "integer" || typ == "number"
		out = append(out, propInfo{
			Name:     name,
			Type:     typ,
			Format:   ps.Format,
			Required: reqSet[name],
			IsScalar: isScalar,
		})
	}
	return out
}

func primarySchemaType(s *openapi3.Schema) string {
	if s == nil {
		return ""
	}
	if s.Type != nil {
		for _, t := range s.Type.Slice() {
			if t != "null" {
				return t
			}
		}
	}
	if len(s.Properties) > 0 || len(s.AllOf) > 0 {
		return "object"
	}
	if s.Items != nil {
		return "array"
	}
	for _, sub := range s.OneOf {
		if sub != nil && sub.Value != nil {
			if t := primarySchemaType(sub.Value); t != "" {
				return t
			}
		}
	}
	for _, sub := range s.AnyOf {
		if sub != nil && sub.Value != nil {
			if t := primarySchemaType(sub.Value); t != "" {
				return t
			}
		}
	}
	return "string"
}

func pickKeyExpr(pathTmpl string, pathParams []string, respProps, reqProps []propInfo, hasLocation bool) (expr, fieldName string) {
	resNoun := primaryResourceNoun(pathTmpl)
	resCamelID := resNoun + "id"
	resSnakeID := resNoun + "_id"

	findProp := func(props []propInfo, requireMandatory bool, match func(p propInfo) bool) (propInfo, bool) {
		hasAnyRequired := false
		for _, p := range props {
			if p.Required {
				hasAnyRequired = true
				break
			}
		}
		for _, p := range props {
			if !p.IsScalar {
				continue
			}
			if requireMandatory && hasAnyRequired && !p.Required {
				continue
			}
			if match(p) {
				return p, true
			}
		}
		return propInfo{}, false
	}

	isExactID := func(p propInfo) bool { return strings.EqualFold(p.Name, "id") }
	isResourceID := func(p propInfo) bool {
		low := strings.ToLower(p.Name)
		return resNoun != "" && (low == resCamelID || low == resSnakeID)
	}
	isAnyIdentifier := func(p propInfo) bool {
		low := strings.ToLower(p.Name)
		return strings.HasSuffix(low, "id") || low == "uuid" || low == "key" || low == "code"
	}
	isAnyScalar := func(propInfo) bool { return true }

	// 1. $.response.body.id
	if p, ok := findProp(respProps, true, isExactID); ok {
		return "$.response.body." + p.Name, p.Name
	}
	// 2. $.response.body.<resource>Id
	if p, ok := findProp(respProps, true, isResourceID); ok {
		return "$.response.body." + p.Name, p.Name
	}
	// 3. Last URL path parameter (always present in matched URL)
	if len(pathParams) > 0 {
		last := pathParams[len(pathParams)-1]
		if !IsSensitiveField(last, nil) {
			return "$.request.pathParams." + last, last
		}
	}
	// 4. Other *Id / uuid / key in response.body
	if p, ok := findProp(respProps, true, isAnyIdentifier); ok {
		return "$.response.body." + p.Name, p.Name
	}
	// 5. $.request.body.id or $.request.body.<resource>Id
	if p, ok := findProp(reqProps, true, isExactID); ok {
		return "$.request.body." + p.Name, p.Name
	}
	if p, ok := findProp(reqProps, true, isResourceID); ok {
		return "$.request.body." + p.Name, p.Name
	}
	// 6. Other *Id / uuid / key in request.body
	if p, ok := findProp(reqProps, true, isAnyIdentifier); ok {
		return "$.request.body." + p.Name, p.Name
	}
	// 7. Non-mandatory id fields if schema marked other fields required
	if p, ok := findProp(respProps, false, isExactID); ok {
		return "$.response.body." + p.Name, p.Name
	}
	if p, ok := findProp(respProps, false, isResourceID); ok {
		return "$.response.body." + p.Name, p.Name
	}
	// 8. Any required scalar in response.body or request.body
	if p, ok := findProp(respProps, true, isAnyScalar); ok {
		return "$.response.body." + p.Name, p.Name
	}
	if p, ok := findProp(reqProps, true, isAnyScalar); ok {
		return "$.request.body." + p.Name, p.Name
	}
	// 9. Location response header
	if hasLocation {
		return "$.response.headers.location", "location"
	}
	return "", ""
}

func isOptionalKeyExpr(keyExpr, keyField string, respProps, reqProps []propInfo) bool {
	var props []propInfo
	switch {
	case strings.HasPrefix(keyExpr, "$.response.body."):
		props = respProps
	case strings.HasPrefix(keyExpr, "$.request.body."):
		props = reqProps
	default:
		return false
	}
	for _, p := range props {
		if p.Name == keyField {
			return !p.Required
		}
	}
	return false
}

func buildValueFields(keyField, keyExpr string, pathParams []string, respProps, reqProps []propInfo) ([]ValueField, []string) {
	var fields []ValueField
	seen := map[string]bool{}
	add := func(name, expr string) {
		if name == "" || seen[name] || len(fields) >= MaxAutoValueFields {
			return
		}
		if IsSensitiveField(name, nil) {
			return
		}
		seen[name] = true
		fields = append(fields, ValueField{Name: name, Expr: expr})
	}

	// 1. Key identifier always comes first.
	add(keyField, keyExpr)

	// 2. Path parameters (guaranteed present on every request).
	for _, param := range pathParams {
		add(param, "$.request.pathParams."+param)
	}

	// 3. Response and request body properties: auto-map only explicitly
	// required properties so valid payloads omitting optional fields do not
	// fail strict runtime event derivation.
	var skipped []string
	skippedSeen := map[string]bool{}
	addRequiredProps := func(props []propInfo, prefix string) {
		for _, p := range props {
			if seen[p.Name] || IsSensitiveField(p.Name, nil) {
				continue
			}
			if p.Required {
				add(p.Name, prefix+p.Name)
			} else if !skippedSeen[p.Name] {
				skippedSeen[p.Name] = true
				skipped = append(skipped, p.Name)
			}
		}
	}
	addRequiredProps(respProps, "$.response.body.")
	addRequiredProps(reqProps, "$.request.body.")

	return fields, skipped
}

// applyToYAML inserts generated operationIds and x-conduktor-event blocks into
// the OpenAPI document. On block-formatted YAML files it edits only the
// affected operations line-by-line so comments, folded descriptions, and inline
// flow refs stay byte-for-byte untouched; on JSON or flow-formatted documents
// it falls back to full YAML AST encoding.
func applyToYAML(raw []byte, generatedOpIDs map[string]string, suggestions []Suggestion) ([]byte, error) {
	if out, ok := applyToYAMLBlockSurgical(raw, generatedOpIDs, suggestions); ok {
		return out, nil
	}
	return applyToYAMLAST(raw, generatedOpIDs, suggestions)
}

type lineInsertion struct {
	beforeLine int // 1-indexed; len(lines)+1 means EOF
	lines      []string
}

func applyToYAMLBlockSurgical(raw []byte, generatedOpIDs map[string]string, suggestions []Suggestion) ([]byte, bool) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, false
	}
	root := doc.Content[0]
	if root.Style&yaml.FlowStyle != 0 {
		return nil, false
	}

	byKey := make(map[string]Suggestion, len(suggestions))
	for _, s := range suggestions {
		byKey[strings.ToUpper(s.Method)+" "+s.Path] = s
	}

	normalized := strings.ReplaceAll(string(raw), "\r\n", "\n")
	trailingNewline := strings.HasSuffix(normalized, "\n")
	trimmed := strings.TrimSuffix(normalized, "\n")
	var srcLines []string
	if trimmed != "" {
		srcLines = strings.Split(trimmed, "\n")
	}

	pathsIdx := -1
	for r := 0; r+1 < len(root.Content); r += 2 {
		if root.Content[r].Value == "paths" {
			pathsIdx = r
			break
		}
	}
	if pathsIdx < 0 {
		return raw, true
	}
	pathsNode := root.Content[pathsIdx+1]
	if pathsNode.Kind != yaml.MappingNode || pathsNode.Style&yaml.FlowStyle != 0 {
		return nil, false
	}

	pathsEndLine := len(srcLines) + 1
	if pathsIdx+2 < len(root.Content) {
		pathsEndLine = root.Content[pathsIdx+2].Line
	}

	var insertions []lineInsertion
	for i := 0; i+1 < len(pathsNode.Content); i += 2 {
		pathKeyNode := pathsNode.Content[i]
		pathTmpl := pathKeyNode.Value
		pathItem := pathsNode.Content[i+1]
		if pathItem.Kind != yaml.MappingNode || pathItem.Style&yaml.FlowStyle != 0 {
			return nil, false
		}
		pathEndLine := pathsEndLine
		if i+2 < len(pathsNode.Content) {
			pathEndLine = pathsNode.Content[i+2].Line
		}

		for j := 0; j+1 < len(pathItem.Content); j += 2 {
			methodKeyNode := pathItem.Content[j]
			methodUpper := strings.ToUpper(methodKeyNode.Value)
			opNode := pathItem.Content[j+1]
			if opNode.Kind != yaml.MappingNode || !wire.IsMutation(methodUpper) {
				continue
			}
			if opNode.Style&yaml.FlowStyle != 0 || len(opNode.Content) == 0 {
				return nil, false
			}
			opKey := methodUpper + " " + pathTmpl
			genID, needOpID := generatedOpIDs[opKey]
			if needOpID && mappingValue(opNode, "operationId") != nil {
				needOpID = false
			}
			sug, needEvent := byKey[opKey]
			if needEvent && mappingValue(opNode, apispec.ExtEvent) != nil {
				needEvent = false
			}
			if !needOpID && !needEvent {
				continue
			}

			fieldCol := opNode.Content[0].Column
			if fieldCol < 1 {
				return nil, false
			}
			indent := strings.Repeat(" ", fieldCol-1)

			if needOpID {
				opIDSnippet, err := encodeSinglePairYAML("operationId", scalarStringNode(genID), indent)
				if err != nil {
					return nil, false
				}
				insertions = append(insertions, lineInsertion{
					beforeLine: opNode.Content[0].Line,
					lines:      opIDSnippet,
				})
			}

			if needEvent {
				opEndLine := pathEndLine
				if j+2 < len(pathItem.Content) {
					opEndLine = pathItem.Content[j+2].Line
				}
				insertBefore := trimTrailingBlanksAndOuterComments(srcLines, opNode.Content[0].Line, opEndLine, methodKeyNode.Column)
				evSnippet, err := encodeSinglePairYAML(apispec.ExtEvent, buildEventNode(sug), indent)
				if err != nil {
					return nil, false
				}
				insertions = append(insertions, lineInsertion{
					beforeLine: insertBefore,
					lines:      evSnippet,
				})
			}
		}
	}

	if len(insertions) == 0 {
		return raw, true
	}

	byLine := map[int][]string{}
	for _, ins := range insertions {
		byLine[ins.beforeLine] = append(byLine[ins.beforeLine], ins.lines...)
	}

	var outLines []string
	for idx, line := range srcLines {
		lineNo := idx + 1
		if extra, ok := byLine[lineNo]; ok {
			outLines = append(outLines, extra...)
		}
		outLines = append(outLines, line)
	}
	if extra, ok := byLine[len(srcLines)+1]; ok {
		outLines = append(outLines, extra...)
	}

	res := strings.Join(outLines, "\n")
	if trailingNewline || len(outLines) > 0 {
		res += "\n"
	}
	// Verify surgical YAML parses cleanly back as a YAML document.
	var check yaml.Node
	if err := yaml.Unmarshal([]byte(res), &check); err != nil {
		return nil, false
	}
	return []byte(res), true
}

func trimTrailingBlanksAndOuterComments(lines []string, minLine, beforeLine, methodCol int) int {
	cur := beforeLine
	for cur-1 > minLine && cur-1 <= len(lines) {
		prev := lines[cur-2]
		trimmed := strings.TrimSpace(prev)
		if trimmed == "" {
			cur--
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			leadingSpaces := len(prev) - len(strings.TrimLeft(prev, " "))
			if leadingSpaces+1 <= methodCol {
				cur--
				continue
			}
		}
		break
	}
	return cur
}

func encodeSinglePairYAML(key string, val *yaml.Node, indent string) ([]string, error) {
	wrapper := &yaml.Node{
		Kind:    yaml.MappingNode,
		Content: []*yaml.Node{scalarStringNode(key), val},
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(wrapper); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	raw := strings.TrimSuffix(buf.String(), "\n")
	rawLines := strings.Split(raw, "\n")
	for i, l := range rawLines {
		if l != "" {
			rawLines[i] = indent + l
		}
	}
	return rawLines, nil
}

func applyToYAMLAST(raw []byte, generatedOpIDs map[string]string, suggestions []Suggestion) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("root OpenAPI document must be a YAML mapping")
	}
	root := doc.Content[0]
	// Ensure block style at root even if input was JSON.
	clearFlowStyle(root, 2)

	byKey := make(map[string]Suggestion, len(suggestions))
	for _, s := range suggestions {
		byKey[strings.ToUpper(s.Method)+" "+s.Path] = s
	}

	pathsNode := mappingValue(root, "paths")
	if pathsNode != nil && pathsNode.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(pathsNode.Content); i += 2 {
			pathTmpl := pathsNode.Content[i].Value
			pathItem := pathsNode.Content[i+1]
			if pathItem.Kind != yaml.MappingNode {
				continue
			}
			clearFlowStyle(pathItem, 1)
			for j := 0; j+1 < len(pathItem.Content); j += 2 {
				methodUpper := strings.ToUpper(pathItem.Content[j].Value)
				opNode := pathItem.Content[j+1]
				if opNode.Kind != yaml.MappingNode || !wire.IsMutation(methodUpper) {
					continue
				}
				opNode.Style &^= yaml.FlowStyle
				opKey := methodUpper + " " + pathTmpl
				if genID, ok := generatedOpIDs[opKey]; ok && mappingValue(opNode, "operationId") == nil {
					prependMapping(opNode, "operationId", scalarStringNode(genID))
				}
				if s, ok := byKey[opKey]; ok && mappingValue(opNode, apispec.ExtEvent) == nil {
					appendMapping(opNode, apispec.ExtEvent, buildEventNode(s))
				}
			}
		}
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func clearFlowStyle(n *yaml.Node, depth int) {
	if n == nil || depth < 0 {
		return
	}
	n.Style &^= yaml.FlowStyle
	if depth == 0 {
		return
	}
	for _, c := range n.Content {
		clearFlowStyle(c, depth-1)
	}
}

func mappingValue(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func prependMapping(m *yaml.Node, key string, val *yaml.Node) {
	m.Content = append([]*yaml.Node{scalarStringNode(key), val}, m.Content...)
}

func appendMapping(m *yaml.Node, key string, val *yaml.Node) {
	m.Content = append(m.Content, scalarStringNode(key), val)
}

func scalarStringNode(s string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: s}
}

func scalarIntNode(n int) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(n)}
}

func buildEventNode(s Suggestion) *yaml.Node {
	valMapNode := &yaml.Node{Kind: yaml.MappingNode}
	if len(s.Fields) > 0 {
		for _, f := range s.Fields {
			appendMapping(valMapNode, f.Name, buildValueEntryNode(f.Expr))
		}
	} else {
		keys := make([]string, 0, len(s.Value))
		for k := range s.Value {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			appendMapping(valMapNode, k, buildAnyValueNode(s.Value[k]))
		}
	}

	evNode := &yaml.Node{Kind: yaml.MappingNode}
	appendMapping(evNode, "on", scalarIntNode(s.On))
	appendMapping(evNode, "topic", scalarStringNode(s.Topic))
	appendMapping(evNode, "type", scalarStringNode(s.Type))
	appendMapping(evNode, "key", scalarStringNode(s.Key))
	appendMapping(evNode, "value", valMapNode)
	return evNode
}

func buildValueEntryNode(expr string) *yaml.Node {
	return scalarStringNode(expr)
}

func buildAnyValueNode(v any) *yaml.Node {
	switch x := v.(type) {
	case string:
		return scalarStringNode(x)
	case int:
		return scalarIntNode(x)
	case float64:
		if x == float64(int(x)) {
			return scalarIntNode(int(x))
		}
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: strconv.FormatFloat(x, 'f', -1, 64)}
	case bool:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(x)}
	case map[string]any:
		m := &yaml.Node{Kind: yaml.MappingNode}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if IsSensitiveField(k, nil) {
				continue
			}
			appendMapping(m, k, buildAnyValueNode(x[k]))
		}
		return m
	default:
		return scalarStringNode(fmt.Sprint(v))
	}
}
