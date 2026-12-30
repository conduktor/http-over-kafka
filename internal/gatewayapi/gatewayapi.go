// Package gatewayapi generates Kubernetes Gateway API HTTPRoute manifests
// (gateway.networking.k8s.io/v1) from http-over-kafka OpenAPI contracts so
// Envoy Gateway, Istio, OpenShift Service Mesh 3, Cilium, or Kong can route
// declared mutations and x-conduktor-read-model projections to hok-gateway
// while optionally sending unambiguous direct passthrough reads straight to
// upstream pods.
package gatewayapi

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"gopkg.in/yaml.v3"
)

const (
	APIVersionGateway = "gateway.networking.k8s.io/v1"
	KindHTTPRoute     = "HTTPRoute"

	PathMatchAuto  = "auto"
	PathMatchRegex = "regex"

	DefaultParentName     = "eg"
	DefaultGatewayService = "hok-http-over-kafka-gateway"
	DefaultGatewayPort    = 8080

	maxMatchesPerRule = 8
	maxRulesPerRoute  = 16
)

var (
	pathParamPattern = regexp.MustCompile(`\{[^{}/]+\}`)
	dns1123LabelRe   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
)

// ServiceInput describes one OpenAPI service contract and optional upstream K8s Service target.
type ServiceInput struct {
	Service         string
	Filename        string
	Raw             []byte
	Hostnames       []string
	UpstreamService string
	UpstreamPort    int
}

// Options configures Kubernetes Gateway API HTTPRoute generation.
type Options struct {
	Namespace              string
	ParentName             string
	ParentNamespace        string
	ParentSectionName      string
	GatewayService         string
	GatewayNamespace       string
	GatewayPort            int
	DefaultMode            apispec.Mode
	PathMatchMode          string
	DirectPassthroughReads bool
}

func (o Options) withDefaults() (Options, error) {
	o.Namespace = strings.TrimSpace(o.Namespace)
	if o.Namespace != "" && !dns1123LabelRe.MatchString(o.Namespace) {
		return o, fmt.Errorf("gatewayapi: namespace %q is not a valid DNS-1123 label", o.Namespace)
	}
	o.ParentName = strings.TrimSpace(o.ParentName)
	if o.ParentName == "" {
		o.ParentName = DefaultParentName
	}
	if !dns1123LabelRe.MatchString(o.ParentName) {
		return o, fmt.Errorf("gatewayapi: parent %q is not a valid DNS-1123 label", o.ParentName)
	}
	o.ParentNamespace = strings.TrimSpace(o.ParentNamespace)
	if o.ParentNamespace != "" && !dns1123LabelRe.MatchString(o.ParentNamespace) {
		return o, fmt.Errorf("gatewayapi: parent-namespace %q is not a valid DNS-1123 label", o.ParentNamespace)
	}
	o.ParentSectionName = strings.TrimSpace(o.ParentSectionName)
	o.GatewayService = strings.TrimSpace(o.GatewayService)
	if o.GatewayService == "" {
		o.GatewayService = DefaultGatewayService
	}
	if !dns1123LabelRe.MatchString(o.GatewayService) {
		return o, fmt.Errorf("gatewayapi: gateway-service %q is not a valid DNS-1123 label", o.GatewayService)
	}
	o.GatewayNamespace = strings.TrimSpace(o.GatewayNamespace)
	if o.GatewayNamespace != "" && !dns1123LabelRe.MatchString(o.GatewayNamespace) {
		return o, fmt.Errorf("gatewayapi: gateway-namespace %q is not a valid DNS-1123 label", o.GatewayNamespace)
	}
	if o.GatewayPort == 0 {
		o.GatewayPort = DefaultGatewayPort
	}
	if o.GatewayPort < 1 || o.GatewayPort > 65535 {
		return o, fmt.Errorf("gatewayapi: gateway port must be in 1..65535 (got %d)", o.GatewayPort)
	}
	if o.DefaultMode != "" && !o.DefaultMode.Valid() {
		return o, fmt.Errorf("gatewayapi: invalid default mode %q", o.DefaultMode)
	}
	o.PathMatchMode = strings.TrimSpace(o.PathMatchMode)
	if o.PathMatchMode == "" {
		o.PathMatchMode = PathMatchAuto
	}
	if o.PathMatchMode != PathMatchAuto && o.PathMatchMode != PathMatchRegex {
		return o, fmt.Errorf("gatewayapi: path-match must be %q or %q (got %q)", PathMatchAuto, PathMatchRegex, o.PathMatchMode)
	}
	return o, nil
}

// HTTPRouteManifest represents a Gateway API v1 HTTPRoute.
type HTTPRouteManifest struct {
	APIVersion string        `json:"apiVersion" yaml:"apiVersion"`
	Kind       string        `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta    `json:"metadata" yaml:"metadata"`
	Spec       HTTPRouteSpec `json:"spec" yaml:"spec"`
}

// ObjectMeta is Kubernetes metadata for an HTTPRoute.
type ObjectMeta struct {
	Name      string            `json:"name" yaml:"name"`
	Namespace string            `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Labels    map[string]string `json:"labels" yaml:"labels"`
}

// HTTPRouteSpec defines parent Gateways, hostnames, and operation routing rules.
type HTTPRouteSpec struct {
	ParentRefs []ParentReference `json:"parentRefs" yaml:"parentRefs"`
	Hostnames  []string          `json:"hostnames,omitempty" yaml:"hostnames,omitempty"`
	Rules      []HTTPRouteRule   `json:"rules" yaml:"rules"`
}

// ParentReference attaches an HTTPRoute to a Gateway listener.
type ParentReference struct {
	Name        string `json:"name" yaml:"name"`
	Namespace   string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	SectionName string `json:"sectionName,omitempty" yaml:"sectionName,omitempty"`
}

// HTTPRouteRule routes matching HTTP requests to a Kubernetes Service backend.
type HTTPRouteRule struct {
	Matches     []HTTPRouteMatch `json:"matches" yaml:"matches"`
	BackendRefs []HTTPBackendRef `json:"backendRefs" yaml:"backendRefs"`
}

// HTTPRouteMatch matches an HTTP method and path.
type HTTPRouteMatch struct {
	Path   HTTPPathMatch `json:"path" yaml:"path"`
	Method string        `json:"method,omitempty" yaml:"method,omitempty"`
}

// HTTPPathMatch matches Exact, PathPrefix, or RegularExpression.
type HTTPPathMatch struct {
	Type  string `json:"type" yaml:"type"`
	Value string `json:"value" yaml:"value"`
}

// HTTPBackendRef points to a Kubernetes Service port (and optional cross-namespace target with ReferenceGrant).
type HTTPBackendRef struct {
	Name      string `json:"name" yaml:"name"`
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Port      int    `json:"port" yaml:"port"`
}

// Bundle contains deterministic HTTPRoute manifests.
type Bundle struct {
	Routes []HTTPRouteManifest
}

// EncodeYAML renders all HTTPRoute manifests as multi-document YAML.
func (b *Bundle) EncodeYAML() ([]byte, error) {
	var buf bytes.Buffer
	for i, r := range b.Routes {
		if i > 0 {
			buf.WriteString("---\n")
		}
		var one bytes.Buffer
		enc := yaml.NewEncoder(&one)
		enc.SetIndent(2)
		if err := enc.Encode(r); err != nil {
			return nil, err
		}
		if err := enc.Close(); err != nil {
			return nil, err
		}
		buf.Write(one.Bytes())
	}
	return buf.Bytes(), nil
}

// Generate builds Gateway API v1 HTTPRoute manifests from one or more OpenAPI contracts.
func Generate(opts Options, inputs ...ServiceInput) (*Bundle, error) {
	if len(inputs) == 0 {
		return nil, errors.New("gatewayapi: at least one OpenAPI spec is required")
	}
	cfg, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}

	loadOpts := apispec.LoadOptions{DefaultMode: cfg.DefaultMode}
	seen := map[string]bool{}
	var routes []HTTPRouteManifest

	for _, in := range inputs {
		svcName := strings.TrimSpace(in.Service)
		if svcName == "" {
			svcName = suggest.InferServiceName(in.Filename, in.Raw)
		}
		if seen[svcName] {
			return nil, fmt.Errorf("gatewayapi: duplicate service %q", svcName)
		}
		seen[svcName] = true

		svc, err := apispec.LoadWithOptions(svcName, in.Raw, loadOpts)
		if err != nil {
			return nil, fmt.Errorf("gatewayapi: %s: %w", svcName, err)
		}

		hostnames := cleanHostnames(in.Hostnames)
		if len(hostnames) == 0 {
			hostnames = []string{svcName, svcName + ".internal"}
		}

		hokNs := cfg.GatewayNamespace
		if hokNs != "" && hokNs == cfg.Namespace {
			hokNs = ""
		}
		hokBackend := HTTPBackendRef{Name: cfg.GatewayService, Namespace: hokNs, Port: cfg.GatewayPort}

		upstreamSvc := strings.TrimSpace(in.UpstreamService)
		if upstreamSvc == "" {
			upstreamSvc = svcName
		}
		if !dns1123LabelRe.MatchString(upstreamSvc) {
			return nil, fmt.Errorf("gatewayapi: %s: upstream-service %q is not a valid DNS-1123 label", svcName, upstreamSvc)
		}
		upstreamPort := in.UpstreamPort
		if upstreamPort == 0 {
			upstreamPort = 8080
		}
		if upstreamPort < 1 || upstreamPort > 65535 {
			return nil, fmt.Errorf("gatewayapi: %s: upstream port must be in 1..65535 (got %d)", svcName, upstreamPort)
		}
		directBackend := HTTPBackendRef{Name: upstreamSvc, Port: upstreamPort}

		var hokMatches []HTTPRouteMatch
		var candidateDirect []HTTPRouteMatch
		var hasAsync bool
		declaredMethodsByPath := map[string]map[string]bool{}
		for _, op := range svc.Operations() {
			if declaredMethodsByPath[op.PathTemplate] == nil {
				declaredMethodsByPath[op.PathTemplate] = map[string]bool{}
			}
			declaredMethodsByPath[op.PathTemplate][op.Method] = true
		}

		addWithImplicitHead := func(dst []HTTPRouteMatch, pm HTTPPathMatch, op *apispec.Operation) []HTTPRouteMatch {
			dst = appendUniqueMatch(dst, HTTPRouteMatch{Path: pm, Method: op.Method})
			if op.Method == http.MethodGet && !declaredMethodsByPath[op.PathTemplate][http.MethodHead] {
				dst = appendUniqueMatch(dst, HTTPRouteMatch{Path: pm, Method: http.MethodHead})
			}
			return dst
		}

		for _, op := range svc.Operations() {
			pm := buildPathMatch(op.PathTemplate, cfg.PathMatchMode)
			switch {
			case op.Transported():
				if op.Mode == apispec.ModeAsync {
					hasAsync = true
				}
				hokMatches = appendUniqueMatch(hokMatches, HTTPRouteMatch{Path: pm, Method: op.Method})
			case op.ReadModel != nil:
				hokMatches = addWithImplicitHead(hokMatches, pm, op)
			default:
				// Never emit a coarse PathPrefix directly to the upstream Service:
				// PathPrefix ties with parameterized read-model prefixes (e.g. GET /orders/{id}
				// vs GET /orders/{id}/items) and exposes undeclared subpaths without gateway
				// route enforcement. Only Exact paths (or anchored RegularExpression in regex
				// mode) are eligible for direct upstream bypass; parameterized auto-mode reads
				// stay safely mediated by hok-gateway.
				if cfg.DirectPassthroughReads && pm.Type != "PathPrefix" {
					candidateDirect = addWithImplicitHead(candidateDirect, pm, op)
				} else {
					hokMatches = addWithImplicitHead(hokMatches, pm, op)
				}
			}
		}

		if hasAsync {
			asyncPrefix := HTTPPathMatch{Type: "PathPrefix", Value: "/_hok/requests/"}
			hokMatches = appendUniqueMatch(hokMatches, HTTPRouteMatch{Path: asyncPrefix, Method: http.MethodGet})
			hokMatches = appendUniqueMatch(hokMatches, HTTPRouteMatch{Path: asyncPrefix, Method: http.MethodHead})
		}

		// Filter out any candidate direct match that collides identically with a gateway match.
		var directMatches []HTTPRouteMatch
		for _, dm := range candidateDirect {
			if slices.Contains(hokMatches, dm) {
				continue
			}
			directMatches = appendUniqueMatch(directMatches, dm)
		}

		sortMatches(hokMatches)
		sortMatches(directMatches)

		var allRules []HTTPRouteRule
		for _, chunk := range chunkMatches(hokMatches, maxMatchesPerRule) {
			allRules = append(allRules, HTTPRouteRule{
				Matches:     chunk,
				BackendRefs: []HTTPBackendRef{hokBackend},
			})
		}
		for _, chunk := range chunkMatches(directMatches, maxMatchesPerRule) {
			allRules = append(allRules, HTTPRouteRule{
				Matches:     chunk,
				BackendRefs: []HTTPBackendRef{directBackend},
			})
		}

		// Gateway API v1 CRD enforces <= 16 rules and <= 128 total matches per HTTPRoute.
		// With max 8 matches per rule, 16 rules == 128 matches; shard larger specs cleanly.
		for shardIdx, ruleBatch := range chunkRules(allRules, maxRulesPerRoute) {
			name := "hok-" + svcName
			if shardIdx > 0 {
				name = "hok-" + svcName + "-" + strconv.Itoa(shardIdx+1)
			}
			routes = append(routes, HTTPRouteManifest{
				APIVersion: APIVersionGateway,
				Kind:       KindHTTPRoute,
				Metadata: ObjectMeta{
					Name:      name,
					Namespace: cfg.Namespace,
					Labels: map[string]string{
						"app.kubernetes.io/part-of":   "http-over-kafka",
						"app.kubernetes.io/component": "httproute",
						"hok.conduktor.io/service":    svcName,
					},
				},
				Spec: HTTPRouteSpec{
					ParentRefs: []ParentReference{{
						Name:        cfg.ParentName,
						Namespace:   cfg.ParentNamespace,
						SectionName: cfg.ParentSectionName,
					}},
					Hostnames: hostnames,
					Rules:     ruleBatch,
				},
			})
		}
	}

	slices.SortFunc(routes, func(a, b HTTPRouteManifest) int {
		return strings.Compare(a.Metadata.Name, b.Metadata.Name)
	})
	return &Bundle{Routes: routes}, nil
}

func buildPathMatch(tmpl, mode string) HTTPPathMatch {
	loc := pathParamPattern.FindStringIndex(tmpl)
	if loc == nil {
		return HTTPPathMatch{Type: "Exact", Value: tmpl}
	}
	if mode == PathMatchRegex {
		parts := pathParamPattern.Split(tmpl, -1)
		var b strings.Builder
		b.WriteByte('^')
		for i, lit := range parts {
			b.WriteString(regexp.QuoteMeta(lit))
			if i < len(parts)-1 {
				b.WriteString(`[^/]+`)
			}
		}
		b.WriteByte('$')
		return HTTPPathMatch{Type: "RegularExpression", Value: b.String()}
	}
	prefix := tmpl[:loc[0]]
	if prefix == "" {
		prefix = "/"
	}
	if len(prefix) > 1 {
		prefix = strings.TrimRight(prefix, "/")
	}
	return HTTPPathMatch{Type: "PathPrefix", Value: prefix}
}

func appendUniqueMatch(list []HTTPRouteMatch, m HTTPRouteMatch) []HTTPRouteMatch {
	if slices.Contains(list, m) {
		return list
	}
	return append(list, m)
}

func matchPrecedence(t string) int {
	switch t {
	case "Exact":
		return 0
	case "RegularExpression":
		return 1
	default:
		return 2
	}
}

func sortMatches(ms []HTTPRouteMatch) {
	slices.SortFunc(ms, func(a, b HTTPRouteMatch) int {
		if pa, pb := matchPrecedence(a.Path.Type), matchPrecedence(b.Path.Type); pa != pb {
			return pa - pb
		}
		if len(a.Path.Value) != len(b.Path.Value) {
			return len(b.Path.Value) - len(a.Path.Value)
		}
		if c := strings.Compare(a.Path.Value, b.Path.Value); c != 0 {
			return c
		}
		return strings.Compare(a.Method, b.Method)
	})
}

func chunkMatches(ms []HTTPRouteMatch, maxPerRule int) [][]HTTPRouteMatch {
	if len(ms) == 0 {
		return nil
	}
	var out [][]HTTPRouteMatch
	for i := 0; i < len(ms); i += maxPerRule {
		out = append(out, ms[i:min(i+maxPerRule, len(ms))])
	}
	return out
}

func chunkRules(rs []HTTPRouteRule, maxPerRoute int) [][]HTTPRouteRule {
	if len(rs) == 0 {
		return nil
	}
	var out [][]HTTPRouteRule
	for i := 0; i < len(rs); i += maxPerRoute {
		out = append(out, rs[i:min(i+maxPerRoute, len(rs))])
	}
	return out
}

func cleanHostnames(hs []string) []string {
	var out []string
	for _, h := range hs {
		t := strings.TrimSpace(h)
		if t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}
