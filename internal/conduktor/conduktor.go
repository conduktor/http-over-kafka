// Package conduktor generates declarative Conduktor Self-Service (Console/CLI)
// and Conduktor Gateway resource manifests from http-over-kafka OpenAPI service
// contracts, keeping the runtime data-plane binaries 100% vendor-neutral.
package conduktor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/getkin/kin-openapi/openapi3"
	"gopkg.in/yaml.v3"
)

const (
	APIVersionSelfServe = "self-serve/v1"
	APIVersionKafka     = "kafka/v2"
	APIVersionGateway   = "gateway/v2"

	KindApplication         = "Application"
	KindApplicationInstance = "ApplicationInstance"
	KindTopic               = "Topic"
	KindInterceptor         = "Interceptor"

	PluginDataQuality            = "io.conduktor.gateway.interceptor.dataquality.DataQualityPlugin"
	PluginFieldLevelDataMasking  = "io.conduktor.gateway.interceptor.FieldLevelDataMaskingPlugin"
	DefaultCluster               = "local"
	DefaultOwner                 = "platform"
	DefaultEnvironment           = "prod"
	DefaultPartitions            = 6
	DefaultReplicationFactor     = 1
	DefaultMaskPrincipalUsername = "ai-agent"
)

// ServiceInput pairs an optional service identifier with its raw OpenAPI YAML/JSON.
type ServiceInput struct {
	Service  string
	Filename string
	Raw      []byte
}

// Options configures Conduktor GitOps & Gateway manifest generation.
type Options struct {
	Cluster           string
	Owner             string
	Environment       string
	Partitions        int
	ReplicationFactor int
	Protect           bool
	MaskFields        []string
	MaskUsername      string
	MaskVCluster      string
}

func (o Options) withDefaults() (Options, error) {
	if strings.TrimSpace(o.Cluster) == "" {
		o.Cluster = DefaultCluster
	}
	if strings.TrimSpace(o.Owner) == "" {
		o.Owner = DefaultOwner
	}
	if strings.TrimSpace(o.Environment) == "" {
		o.Environment = DefaultEnvironment
	}
	if o.Partitions == 0 {
		o.Partitions = DefaultPartitions
	}
	if o.ReplicationFactor == 0 {
		o.ReplicationFactor = DefaultReplicationFactor
	}
	if strings.TrimSpace(o.MaskVCluster) != "" {
		o.MaskVCluster = strings.TrimSpace(o.MaskVCluster)
		o.MaskUsername = strings.TrimSpace(o.MaskUsername)
	} else if strings.TrimSpace(o.MaskUsername) == "" {
		o.MaskUsername = DefaultMaskPrincipalUsername
	}
	if o.Partitions < 1 {
		return o, fmt.Errorf("conduktor: partitions must be >= 1 (got %d)", o.Partitions)
	}
	if o.ReplicationFactor < 1 {
		return o, fmt.Errorf("conduktor: replication factor must be >= 1 (got %d)", o.ReplicationFactor)
	}
	return o, nil
}

// ApplicationManifest is a Conduktor Self-Service Application (self-serve/v1).
type ApplicationManifest struct {
	APIVersion string              `json:"apiVersion" yaml:"apiVersion"`
	Kind       string              `json:"kind" yaml:"kind"`
	Metadata   ApplicationMetadata `json:"metadata" yaml:"metadata"`
	Spec       ApplicationSpec     `json:"spec" yaml:"spec"`
}

type ApplicationMetadata struct {
	Name string `json:"name" yaml:"name"`
}

type ApplicationSpec struct {
	Title       string `json:"title" yaml:"title"`
	Description string `json:"description,omitempty" yaml:"description,omitempty"`
	Owner       string `json:"owner" yaml:"owner"`
}

// ApplicationInstanceManifest is a Conduktor Self-Service ApplicationInstance (self-serve/v1).
type ApplicationInstanceManifest struct {
	APIVersion string                      `json:"apiVersion" yaml:"apiVersion"`
	Kind       string                      `json:"kind" yaml:"kind"`
	Metadata   ApplicationInstanceMetadata `json:"metadata" yaml:"metadata"`
	Spec       ApplicationInstanceSpec     `json:"spec" yaml:"spec"`
}

type ApplicationInstanceMetadata struct {
	Application string `json:"application" yaml:"application"`
	Name        string `json:"name" yaml:"name"`
}

type ApplicationInstanceSpec struct {
	Cluster                  string          `json:"cluster" yaml:"cluster"`
	ServiceAccount           string          `json:"serviceAccount" yaml:"serviceAccount"`
	DefaultCatalogVisibility string          `json:"defaultCatalogVisibility,omitempty" yaml:"defaultCatalogVisibility,omitempty"`
	Resources                []OwnedResource `json:"resources" yaml:"resources"`
}

type OwnedResource struct {
	Type        string `json:"type" yaml:"type"`
	PatternType string `json:"patternType" yaml:"patternType"`
	Name        string `json:"name" yaml:"name"`
}

// TopicManifest is a Conduktor Console Topic resource (kafka/v2).
type TopicManifest struct {
	APIVersion string        `json:"apiVersion" yaml:"apiVersion"`
	Kind       string        `json:"kind" yaml:"kind"`
	Metadata   TopicMetadata `json:"metadata" yaml:"metadata"`
	Spec       TopicSpec     `json:"spec" yaml:"spec"`
}

type TopicMetadata struct {
	Cluster               string            `json:"cluster" yaml:"cluster"`
	Name                  string            `json:"name" yaml:"name"`
	Labels                map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	CatalogVisibility     string            `json:"catalogVisibility,omitempty" yaml:"catalogVisibility,omitempty"`
	Description           string            `json:"description,omitempty" yaml:"description,omitempty"`
	DescriptionIsEditable *bool             `json:"descriptionIsEditable,omitempty" yaml:"descriptionIsEditable,omitempty"`
}

type TopicSpec struct {
	Partitions        int               `json:"partitions" yaml:"partitions"`
	ReplicationFactor int               `json:"replicationFactor" yaml:"replicationFactor"`
	Configs           map[string]string `json:"configs,omitempty" yaml:"configs,omitempty"`
}

// InterceptorManifest is a Conduktor Gateway Interceptor resource (gateway/v2).
// Note: Gateway Interceptors forbid metadata.labels (rejected by Gateway API).
type InterceptorManifest struct {
	APIVersion string              `json:"apiVersion" yaml:"apiVersion"`
	Kind       string              `json:"kind" yaml:"kind"`
	Metadata   InterceptorMetadata `json:"metadata" yaml:"metadata"`
	Spec       InterceptorSpec     `json:"spec" yaml:"spec"`
}

type InterceptorMetadata struct {
	Name  string            `json:"name" yaml:"name"`
	Scope *InterceptorScope `json:"scope,omitempty" yaml:"scope,omitempty"`
}

type InterceptorScope struct {
	VCluster string `json:"vCluster,omitempty" yaml:"vCluster,omitempty"`
	Group    string `json:"group,omitempty" yaml:"group,omitempty"`
	Username string `json:"username,omitempty" yaml:"username,omitempty"`
}

type InterceptorSpec struct {
	Comment     string `json:"comment,omitempty" yaml:"comment,omitempty"`
	PluginClass string `json:"pluginClass" yaml:"pluginClass"`
	Priority    int    `json:"priority" yaml:"priority"`
	Config      any    `json:"config" yaml:"config"`
}

// DataQualityConfig configures io.conduktor.gateway.interceptor.dataquality.DataQualityPlugin.
type DataQualityConfig struct {
	PolicyName                          string                     `json:"policyName" yaml:"policyName"`
	ConsoleDeploymentID                 string                     `json:"consoleDeploymentId" yaml:"consoleDeploymentId"`
	TopicsRegex                         []string                   `json:"topicsRegex" yaml:"topicsRegex"`
	MaxNumberOfViolationReportPerSecond int                        `json:"maxNumberOfViolationReportPerSecond" yaml:"maxNumberOfViolationReportPerSecond"`
	Report                              bool                       `json:"report" yaml:"report"`
	Block                               bool                       `json:"block" yaml:"block"`
	Mark                                bool                       `json:"mark" yaml:"mark"`
	DLQ                                 bool                       `json:"dlq" yaml:"dlq"`
	Rules                               map[string]DataQualityRule `json:"rules" yaml:"rules"`
}

// DataQualityRule configures a JSON_SCHEMA rule inside DataQualityPlugin.
type DataQualityRule struct {
	Type    string `json:"type" yaml:"type"`
	Message string `json:"message,omitempty" yaml:"message,omitempty"`
	Schema  string `json:"schema" yaml:"schema"`
}

// FieldMaskingConfig configures io.conduktor.gateway.interceptor.FieldLevelDataMaskingPlugin.
type FieldMaskingConfig struct {
	Topic    string               `json:"topic" yaml:"topic"`
	Policies []FieldMaskingPolicy `json:"policies" yaml:"policies"`
}

type FieldMaskingPolicy struct {
	Name   string           `json:"name" yaml:"name"`
	Fields []string         `json:"fields" yaml:"fields"`
	Rule   FieldMaskingRule `json:"rule" yaml:"rule"`
}

type FieldMaskingRule struct {
	Type        string `json:"type" yaml:"type"`
	MaskingChar string `json:"maskingChar,omitempty" yaml:"maskingChar,omitempty"`
}

// Bundle holds all generated Conduktor resources in deterministic apply order.
type Bundle struct {
	Resources []any
}

// MarshalYAML renders all resources in the bundle as multi-document YAML separated
// by "---", ready for `conduktor apply -f`.
func (b *Bundle) MarshalYAML() ([]byte, error) {
	var out bytes.Buffer
	for _, res := range b.Resources {
		out.WriteString("---\n")
		var docBuf bytes.Buffer
		enc := yaml.NewEncoder(&docBuf)
		enc.SetIndent(2)
		if err := enc.Encode(res); err != nil {
			return nil, err
		}
		if err := enc.Close(); err != nil {
			return nil, err
		}
		out.Write(docBuf.Bytes())
	}
	return out.Bytes(), nil
}

// Generate validates one or more OpenAPI service contracts and builds a deterministic
// Conduktor GitOps bundle (Self-Service Applications, ApplicationInstances, Topics,
// and optional Gateway Interceptors for JSON Schema data quality and dynamic PII masking).
func Generate(opts Options, inputs ...ServiceInput) (*Bundle, error) {
	if len(inputs) == 0 {
		return nil, errors.New("conduktor: at least one OpenAPI specification is required")
	}
	cfg, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}

	type loadedService struct {
		name    string
		svc     *apispec.Service
		info    openAPIInfo
		derived []asyncapi.DerivedEvent
	}

	seenServices := map[string]bool{}
	topicOwners := map[string]string{}
	slugCounts := map[string]int{}
	distinctTopicsForSlug := map[string]map[string]bool{}
	loaded := make([]loadedService, 0, len(inputs))

	claimTopic := func(topic, svcName string) error {
		if prev, exists := topicOwners[topic]; exists && prev != svcName {
			return fmt.Errorf("conduktor: topic %q is claimed by both service %q and service %q", topic, prev, svcName)
		}
		topicOwners[topic] = svcName
		return nil
	}

	for _, in := range inputs {
		if len(in.Raw) == 0 {
			return nil, errors.New("conduktor: empty OpenAPI specification")
		}
		svcName := strings.TrimSpace(in.Service)
		if svcName == "" {
			svcName = suggest.InferServiceName(in.Filename, in.Raw)
		}
		if seenServices[svcName] {
			return nil, fmt.Errorf("conduktor: duplicate service %q", svcName)
		}
		seenServices[svcName] = true

		svc, err := apispec.Load(svcName, in.Raw)
		if err != nil {
			return nil, err
		}
		oapiInfo, err := parseOpenAPIInfo(in.Raw)
		if err != nil {
			return nil, fmt.Errorf("conduktor: %s: %w", svcName, err)
		}
		derived, err := asyncapi.DeriveEventSchemas(svc, in.Raw)
		if err != nil {
			return nil, err
		}

		for _, internalTopic := range []string{
			wire.CommandTopic(svcName),
			wire.ResultTopic(svcName),
			bridge.StateTopic(svcName),
			bridge.LayoutTopic(svcName),
			events.FailureTopic(svcName),
			events.DedupTopic(svcName),
		} {
			if err := claimTopic(internalTopic, svcName); err != nil {
				return nil, err
			}
		}
		for _, ev := range derived {
			if err := claimTopic(ev.Topic, svcName); err != nil {
				return nil, err
			}
			base := slugify(ev.Topic)
			if distinctTopicsForSlug[base] == nil {
				distinctTopicsForSlug[base] = map[string]bool{}
			}
			if !distinctTopicsForSlug[base][ev.Topic] {
				distinctTopicsForSlug[base][ev.Topic] = true
				slugCounts[base]++
			}
		}

		loaded = append(loaded, loadedService{
			name:    svcName,
			svc:     svc,
			info:    oapiInfo,
			derived: derived,
		})
	}

	topicSlugs := map[string]string{}
	for base, topics := range distinctTopicsForSlug {
		for topic := range topics {
			if slugCounts[base] > 1 {
				sum := sha256.Sum256([]byte(topic))
				topicSlugs[topic] = base + "-" + hex.EncodeToString(sum[:3])
			} else {
				topicSlugs[topic] = base
			}
		}
	}

	var resources []any
	seenResources := map[string]bool{}
	for _, ls := range loaded {
		svcResources, err := buildServiceResources(cfg, ls.svc, ls.info, ls.derived, topicSlugs)
		if err != nil {
			return nil, err
		}
		for _, res := range svcResources {
			rk := resourceIdentityKey(res)
			if seenResources[rk] {
				return nil, fmt.Errorf("conduktor: duplicate generated resource %s", rk)
			}
			seenResources[rk] = true
			resources = append(resources, res)
		}
	}

	return &Bundle{Resources: resources}, nil
}

func resourceIdentityKey(res any) string {
	switch r := res.(type) {
	case ApplicationManifest:
		return r.Kind + ":" + r.Metadata.Name
	case ApplicationInstanceManifest:
		return r.Kind + ":" + r.Metadata.Application + "/" + r.Metadata.Name
	case TopicManifest:
		return r.Kind + ":" + r.Metadata.Cluster + "/" + r.Metadata.Name
	case InterceptorManifest:
		scope := ""
		if r.Metadata.Scope != nil {
			scope = r.Metadata.Scope.VCluster + "/" + r.Metadata.Scope.Group + "/" + r.Metadata.Scope.Username
		}
		return r.Kind + ":" + scope + ":" + r.Metadata.Name
	default:
		return fmt.Sprintf("%T:%v", res, res)
	}
}

type openAPIInfo struct {
	Title       string
	Version     string
	Description string
}

func parseOpenAPIInfo(raw []byte) (openAPIInfo, error) {
	norm, err := apispec.NormalizeOpenAPI(raw)
	if err != nil {
		return openAPIInfo{}, err
	}
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = false
	doc, err := loader.LoadFromData(norm)
	if err != nil {
		return openAPIInfo{}, err
	}
	if err := doc.Validate(context.Background()); err != nil {
		return openAPIInfo{}, err
	}
	if doc.Info == nil {
		return openAPIInfo{}, nil
	}
	return openAPIInfo{
		Title:       strings.TrimSpace(doc.Info.Title),
		Version:     strings.TrimSpace(doc.Info.Version),
		Description: strings.TrimSpace(doc.Info.Description),
	}, nil
}

func buildServiceResources(cfg Options, svc *apispec.Service, info openAPIInfo, derived []asyncapi.DerivedEvent, topicSlugs map[string]string) ([]any, error) {
	name := svc.Name()
	appName := name
	appInstance := fmt.Sprintf("%s-%s", name, cfg.Environment)
	saName := fmt.Sprintf("sa-%s-%s", name, cfg.Environment)

	title := info.Title
	if title == "" {
		title = humanTitle(name)
	}

	// Collect event topics in deterministic order, preserving all events per topic.
	var eventTopics []string
	eventsByTopic := map[string][]asyncapi.DerivedEvent{}
	for _, ev := range derived {
		if _, ok := eventsByTopic[ev.Topic]; !ok {
			eventTopics = append(eventTopics, ev.Topic)
		}
		eventsByTopic[ev.Topic] = append(eventsByTopic[ev.Topic], ev)
	}
	sort.Strings(eventTopics)

	var out []any

	// 1. Self-Service Application & ApplicationInstance
	app := ApplicationManifest{
		APIVersion: APIVersionSelfServe,
		Kind:       KindApplication,
		Metadata:   ApplicationMetadata{Name: appName},
		Spec: ApplicationSpec{
			Title:       title,
			Description: buildApplicationDescription(svc, info, derived),
			Owner:       cfg.Owner,
		},
	}

	owned := []OwnedResource{
		{Type: "TOPIC", PatternType: "LITERAL", Name: wire.CommandTopic(name)},
		{Type: "TOPIC", PatternType: "LITERAL", Name: wire.ResultTopic(name)},
		{Type: "TOPIC", PatternType: "LITERAL", Name: bridge.StateTopic(name)},
		{Type: "TOPIC", PatternType: "LITERAL", Name: bridge.LayoutTopic(name)},
		{Type: "TOPIC", PatternType: "LITERAL", Name: events.FailureTopic(name)},
		{Type: "TOPIC", PatternType: "LITERAL", Name: events.DedupTopic(name)},
	}
	for _, t := range eventTopics {
		owned = append(owned, OwnedResource{Type: "TOPIC", PatternType: "LITERAL", Name: t})
	}
	owned = append(owned,
		OwnedResource{Type: "CONSUMER_GROUP", PatternType: "PREFIXED", Name: "hok-bridge." + name},
		OwnedResource{Type: "CONSUMER_GROUP", PatternType: "PREFIXED", Name: events.GroupID(name)},
	)
	for _, t := range eventTopics {
		owned = append(owned, OwnedResource{Type: "SUBJECT", PatternType: "PREFIXED", Name: t})
	}

	inst := ApplicationInstanceManifest{
		APIVersion: APIVersionSelfServe,
		Kind:       KindApplicationInstance,
		Metadata: ApplicationInstanceMetadata{
			Application: appName,
			Name:        appInstance,
		},
		Spec: ApplicationInstanceSpec{
			Cluster:                  cfg.Cluster,
			ServiceAccount:           saName,
			DefaultCatalogVisibility: "PUBLIC",
			Resources:                owned,
		},
	}
	out = append(out, app, inst)

	// 2. Kafka Topic manifests
	maxBytes := strconv.Itoa(kafkaenv.MaxMessageBytes)
	dedupRetentionMs := strconv.FormatInt((events.DefaultDedupWindow + 24*3600*1e9).Milliseconds(), 10)
	locked := false

	mkLabels := func(role string) map[string]string {
		return map[string]string{
			"conduktor.io/application":          appName,
			"conduktor.io/application-instance": appInstance,
			"environment":                       cfg.Environment,
			"hok.conduktor.io/role":             role,
			"service":                           name,
		}
	}
	mkConfigs := func(cleanupPolicy string, extra map[string]string) map[string]string {
		c := map[string]string{
			"cleanup.policy":    cleanupPolicy,
			"max.message.bytes": maxBytes,
		}
		if cfg.ReplicationFactor >= 2 {
			c["min.insync.replicas"] = "2"
		}
		for k, v := range extra {
			c[k] = v
		}
		return c
	}

	internalTopics := []TopicManifest{
		{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  wire.CommandTopic(name),
				Labels:                mkLabels("commands"),
				CatalogVisibility:     "PRIVATE",
				Description:           fmt.Sprintf("Signed HTTP mutation commands routed to service %q.", name),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        cfg.Partitions,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("delete", nil),
			},
		},
		{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  wire.ResultTopic(name),
				Labels:                mkLabels("results"),
				CatalogVisibility:     "PRIVATE",
				Description:           fmt.Sprintf("Signed durable HTTP mutation outcome stream for service %q.", name),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        cfg.Partitions,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("delete", nil),
			},
		},
		{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  bridge.StateTopic(name),
				Labels:                mkLabels("bridge-state"),
				CatalogVisibility:     "PRIVATE",
				Description:           fmt.Sprintf("Compacted transactional bridge deduplication changelog for service %q.", name),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        cfg.Partitions,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("compact", nil),
			},
		},
		{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  events.FailureTopic(name),
				Labels:                mkLabels("event-failures"),
				CatalogVisibility:     "PRIVATE",
				Description:           fmt.Sprintf("Dead-letter log for x-conduktor-event derivation failures on service %q.", name),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        cfg.Partitions,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("delete", nil),
			},
		},
		{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  events.DedupTopic(name),
				Labels:                mkLabels("event-dedup"),
				CatalogVisibility:     "PRIVATE",
				Description:           fmt.Sprintf("Compacted event-deriver requestId deduplication changelog for service %q.", name),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        1,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("compact,delete", map[string]string{"retention.ms": dedupRetentionMs}),
			},
		},
	}
	for _, tm := range internalTopics {
		out = append(out, tm)
	}

	for _, topic := range eventTopics {
		evs := eventsByTopic[topic]
		out = append(out, TopicManifest{
			APIVersion: APIVersionKafka,
			Kind:       KindTopic,
			Metadata: TopicMetadata{
				Cluster:               cfg.Cluster,
				Name:                  topic,
				Labels:                mkLabels("domain-events"),
				CatalogVisibility:     "PUBLIC",
				Description:           buildEventTopicDescription(name, topic, evs),
				DescriptionIsEditable: &locked,
			},
			Spec: TopicSpec{
				Partitions:        cfg.Partitions,
				ReplicationFactor: cfg.ReplicationFactor,
				Configs:           mkConfigs("delete", nil),
			},
		})
	}

	// 3. Optional Conduktor Gateway Interceptors (-protect)
	if cfg.Protect {
		for _, topic := range eventTopics {
			slug := topicSlugs[topic]
			if slug == "" {
				slug = slugify(topic)
			}
			evs := eventsByTopic[topic]
			dqInterceptor, err := buildDataQualityInterceptor(topic, slug, evs)
			if err != nil {
				return nil, err
			}
			out = append(out, dqInterceptor)

			schemas := make([]*asyncapi.JSONSchema, 0, len(evs))
			for _, ev := range evs {
				schemas = append(schemas, ev.PayloadSchema)
			}
			fields := DetectSensitiveFields(schemas, cfg.MaskFields)
			if len(fields) > 0 {
				out = append(out, buildMaskingInterceptor(topic, slug, fields, cfg.MaskUsername, cfg.MaskVCluster))
			}
		}
	}

	return out, nil
}

func buildApplicationDescription(svc *apispec.Service, info openAPIInfo, derived []asyncapi.DerivedEvent) string {
	var b strings.Builder
	title := info.Title
	if title == "" {
		title = humanTitle(svc.Name())
	}
	if info.Version != "" {
		fmt.Fprintf(&b, "HTTP-over-Kafka service %q (%s v%s).\n", svc.Name(), title, info.Version)
	} else {
		fmt.Fprintf(&b, "HTTP-over-Kafka service %q (%s).\n", svc.Name(), title)
	}
	if info.Description != "" {
		fmt.Fprintf(&b, "%s\n", strings.Join(strings.Fields(info.Description), " "))
	}

	var mutations, reads, materializedReads []string
	for _, op := range svc.Operations() {
		label := fmt.Sprintf("%s %s", op.Method, op.PathTemplate)
		if op.ID != "" {
			label += fmt.Sprintf(" (%s)", op.ID)
		}
		switch {
		case op.Transported():
			mutations = append(mutations, label)
		case op.ReadModel != nil:
			materializedReads = append(materializedReads, fmt.Sprintf("%s <- %s", label, op.ReadModel.Topic))
		default:
			reads = append(reads, label)
		}
	}
	fmt.Fprintf(&b, "Routed HTTP mutations (%d): %s.\n", len(mutations), listOrNone(mutations))
	fmt.Fprintf(&b, "Passthrough HTTP reads (%d): %s.\n", len(reads), listOrNone(reads))
	if len(materializedReads) > 0 {
		fmt.Fprintf(&b, "Materialized Kafka read-model GETs (%d): %s.\n", len(materializedReads), strings.Join(materializedReads, ", "))
	}

	if len(derived) == 0 {
		b.WriteString("Derived CloudEvents (0): none declared.")
	} else {
		evParts := make([]string, 0, len(derived))
		for _, ev := range derived {
			evParts = append(evParts, fmt.Sprintf("%s -> %s (from %s %s on HTTP %d)",
				ev.EventType, ev.Topic, ev.Method, ev.PathTemplate, ev.On))
		}
		fmt.Fprintf(&b, "Derived CloudEvents (%d): %s.", len(evParts), strings.Join(evParts, "; "))
	}
	return b.String()
}

func buildEventTopicDescription(service, topic string, evs []asyncapi.DerivedEvent) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CloudEvents 1.0 domain event stream derived from authenticated HTTP results of service %q.\n", service)
	for _, ev := range evs {
		fields := make([]string, 0, len(ev.PayloadSchema.Properties))
		for k := range ev.PayloadSchema.Properties {
			fields = append(fields, k)
		}
		sort.Strings(fields)
		fmt.Fprintf(&b, "- %s: %s %s (%s on HTTP %d), key=%s, fields=[%s]\n",
			ev.EventType, ev.Method, ev.PathTemplate, ev.OperationID, ev.On, ev.KeyExpr, strings.Join(fields, ", "))
	}
	return strings.TrimRight(b.String(), "\n")
}

func buildDataQualityInterceptor(topic, slug string, evs []asyncapi.DerivedEvent) (InterceptorManifest, error) {
	if slug == "" {
		slug = slugify(topic)
	}
	targetSchema := combinedTopicSchema(topic, evs)
	schemaBytes, err := marshalIndentedJSON(targetSchema)
	if err != nil {
		return InterceptorManifest{}, fmt.Errorf("conduktor: encode schema for %s: %w", topic, err)
	}

	typeNames := make([]string, 0, len(evs))
	for _, ev := range evs {
		typeNames = append(typeNames, ev.EventType)
	}
	ruleKey := slug + "-schema"
	if len(evs) == 1 {
		ruleKey = slugify(evs[0].EventType) + "-schema"
	}

	anchoredTopic := "^" + regexp.QuoteMeta(topic) + "$"
	return InterceptorManifest{
		APIVersion: APIVersionGateway,
		Kind:       KindInterceptor,
		Metadata: InterceptorMetadata{
			Name: "hok-" + slug + "-json-schema-guard",
		},
		Spec: InterceptorSpec{
			Comment:     fmt.Sprintf("Validate %s payloads against OpenAPI-derived JSON Schema (%s)", topic, strings.Join(typeNames, ", ")),
			PluginClass: PluginDataQuality,
			Priority:    100,
			Config: DataQualityConfig{
				PolicyName:                          "hok-" + slug + "-json-schema",
				ConsoleDeploymentID:                 "hok-gitops-" + slug,
				TopicsRegex:                         []string{anchoredTopic},
				MaxNumberOfViolationReportPerSecond: 100,
				Report:                              false,
				Block:                               true,
				Mark:                                false,
				DLQ:                                 false,
				Rules: map[string]DataQualityRule{
					ruleKey: {
						Type:    "JSON_SCHEMA",
						Message: fmt.Sprintf("Record on %s must conform to OpenAPI-derived JSON Schema (%s)", topic, strings.Join(typeNames, ", ")),
						Schema:  string(schemaBytes),
					},
				},
			},
		},
	}, nil
}

func combinedTopicSchema(topic string, evs []asyncapi.DerivedEvent) *asyncapi.JSONSchema {
	if len(evs) == 1 {
		return evs[0].PayloadSchema
	}
	branches := make([]*asyncapi.JSONSchema, 0, len(evs))
	seenJSON := map[string]bool{}
	for _, ev := range evs {
		cp := *ev.PayloadSchema
		cp.Schema = ""
		cp.ID = ""
		if raw, err := json.Marshal(cp); err == nil {
			key := string(raw)
			if seenJSON[key] {
				continue
			}
			seenJSON[key] = true
		}
		branches = append(branches, &cp)
	}
	if len(branches) == 1 {
		only := *branches[0]
		only.Schema = asyncapi.SchemaDraft202012
		only.ID = "urn:conduktor:hok:topic:" + topic
		if only.Title == "" {
			only.Title = topic + " derived events"
		}
		return &only
	}
	return &asyncapi.JSONSchema{
		Schema:      asyncapi.SchemaDraft202012,
		ID:          "urn:conduktor:hok:topic:" + topic,
		Title:       topic + " derived events",
		Description: fmt.Sprintf("Union of OpenAPI-derived domain event schemas published to %s.", topic),
		AnyOf:       branches,
	}
}

func buildMaskingInterceptor(topic, slug string, fields []string, username, vcluster string) InterceptorManifest {
	if slug == "" {
		slug = slugify(topic)
	}
	targetLabel := username
	targetSlug := slugify(username)
	scope := &InterceptorScope{
		VCluster: vcluster,
		Username: username,
	}
	if vcluster != "" && username == "" {
		targetLabel = "vcluster " + vcluster
		targetSlug = slugify(vcluster)
	} else if vcluster != "" && username != "" {
		targetLabel = fmt.Sprintf("%s@%s", username, vcluster)
		targetSlug = slugify(vcluster) + "-" + slugify(username)
	}
	anchoredTopic := "^" + regexp.QuoteMeta(topic) + "$"
	return InterceptorManifest{
		APIVersion: APIVersionGateway,
		Kind:       KindInterceptor,
		Metadata: InterceptorMetadata{
			Name:  fmt.Sprintf("hok-%s-masking-%s", slug, targetSlug),
			Scope: scope,
		},
		Spec: InterceptorSpec{
			Comment:     fmt.Sprintf("Dynamically mask sensitive fields (%s) on %s during Fetch for %s", strings.Join(fields, ", "), topic, targetLabel),
			PluginClass: PluginFieldLevelDataMasking,
			Priority:    100,
			Config: FieldMaskingConfig{
				Topic: anchoredTopic,
				Policies: []FieldMaskingPolicy{
					{
						Name:   "mask-" + slug + "-pii",
						Fields: fields,
						Rule: FieldMaskingRule{
							Type:        "MASK_ALL",
							MaskingChar: "*",
						},
					},
				},
			},
		},
	}
}

// DetectSensitiveFields inspects derived event JSON Schemas for PII-like fields
// (such as customerId, accountId, email, phone, address, ssn) and merges them
// with any explicit field paths provided in extraFields.
func DetectSensitiveFields(schemas []*asyncapi.JSONSchema, extraFields []string) []string {
	found := map[string]bool{}
	for _, f := range extraFields {
		if trimmed := strings.TrimSpace(f); trimmed != "" {
			found[trimmed] = true
		}
	}
	for _, s := range schemas {
		collectSchemaSensitiveFields(s, "", found)
	}
	out := make([]string, 0, len(found))
	for k := range found {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func schemaHasCompositeChildren(s *asyncapi.JSONSchema) bool {
	return s != nil && (len(s.Properties) > 0 || len(s.OneOf) > 0 || len(s.AnyOf) > 0 || len(s.AllOf) > 0)
}

func collectSchemaSensitiveFields(s *asyncapi.JSONSchema, prefix string, out map[string]bool) {
	if s == nil {
		return
	}
	if len(s.Properties) > 0 {
		keys := make([]string, 0, len(s.Properties))
		for k := range s.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			prop := s.Properties[k]
			path := k
			if prefix != "" {
				path = prefix + "." + k
			}
			if schemaHasCompositeChildren(prop) {
				// Recurse into nested object / union fields; if none inside match
				// and the parent field name itself is PII (e.g. "address"), mask
				// its leaf properties so FieldLevelDataMaskingPlugin obfuscates every scalar.
				before := len(out)
				collectSchemaSensitiveFields(prop, path, out)
				if isSensitiveFieldName(k, prop) && len(out) == before {
					collectAllLeafFields(prop, path, out)
				}
				continue
			}
			if prop != nil && prop.Items != nil {
				itemPrefix := path + "[*]"
				if schemaHasCompositeChildren(prop.Items) {
					collectSchemaSensitiveFields(prop.Items, itemPrefix, out)
				} else if isSensitiveFieldName(k, prop.Items) {
					out[path] = true
				}
				continue
			}
			if isSensitiveFieldName(k, prop) {
				out[path] = true
			}
		}
	}
	for _, branch := range s.OneOf {
		collectSchemaSensitiveFields(branch, prefix, out)
	}
	for _, branch := range s.AnyOf {
		collectSchemaSensitiveFields(branch, prefix, out)
	}
	for _, branch := range s.AllOf {
		collectSchemaSensitiveFields(branch, prefix, out)
	}
}

func collectAllLeafFields(s *asyncapi.JSONSchema, prefix string, out map[string]bool) {
	if s == nil {
		if prefix != "" {
			out[prefix] = true
		}
		return
	}
	hasBranches := len(s.OneOf) > 0 || len(s.AnyOf) > 0 || len(s.AllOf) > 0
	if len(s.Properties) == 0 && !hasBranches {
		if prefix != "" {
			out[prefix] = true
		}
		return
	}
	for k, prop := range s.Properties {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		if schemaHasCompositeChildren(prop) {
			collectAllLeafFields(prop, path, out)
		} else {
			out[path] = true
		}
	}
	for _, branch := range s.OneOf {
		collectAllLeafFields(branch, prefix, out)
	}
	for _, branch := range s.AnyOf {
		collectAllLeafFields(branch, prefix, out)
	}
	for _, branch := range s.AllOf {
		collectAllLeafFields(branch, prefix, out)
	}
}

var exactSensitiveNormalized = map[string]bool{
	"customerid":           true,
	"accountid":            true,
	"userid":               true,
	"memberid":             true,
	"patientid":            true,
	"subscriberid":         true,
	"taxid":                true,
	"nationalid":           true,
	"email":                true,
	"emailaddress":         true,
	"useremail":            true,
	"customeremail":        true,
	"phone":                true,
	"phonenumber":          true,
	"mobile":               true,
	"mobilenumber":         true,
	"telephone":            true,
	"address":              true,
	"street":               true,
	"streetaddress":        true,
	"billingaddress":       true,
	"shippingaddress":      true,
	"postalcode":           true,
	"zipcode":              true,
	"postcode":             true,
	"ssn":                  true,
	"socialsecurity":       true,
	"socialsecuritynumber": true,
	"password":             true,
	"secret":               true,
	"apikey":               true,
	"accesstoken":          true,
	"refreshtoken":         true,
	"creditcard":           true,
	"cardnumber":           true,
	"iban":                 true,
	"accountnumber":        true,
	"routingnumber":        true,
	"cvv":                  true,
	"cvc":                  true,
	"firstname":            true,
	"lastname":             true,
	"fullname":             true,
	"dob":                  true,
	"dateofbirth":          true,
	"birthdate":            true,
	"ipaddress":            true,
	"clientip":             true,
}

var sensitiveTokens = map[string]bool{
	"email":    true,
	"phone":    true,
	"mobile":   true,
	"ssn":      true,
	"password": true,
	"iban":     true,
	"cvv":      true,
	"cvc":      true,
}

func isSensitiveFieldName(name string, prop *asyncapi.JSONSchema) bool {
	if prop != nil {
		switch strings.ToLower(prop.Format) {
		case "email", "idn-email", "password":
			return true
		}
	}
	norm := normalizeIdentifier(name)
	if exactSensitiveNormalized[norm] {
		return true
	}
	tokens := splitIdentifierTokens(name)
	for _, tok := range tokens {
		if sensitiveTokens[tok] {
			return true
		}
	}
	if slices.Contains(tokens, "address") {
		return true
	}
	return false
}

func normalizeIdentifier(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

func splitIdentifierTokens(s string) []string {
	var tokens []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			tokens = append(tokens, strings.ToLower(string(cur)))
			cur = cur[:0]
		}
	}
	runes := []rune(s)
	for i, r := range runes {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		if i > 0 && unicode.IsUpper(r) {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return tokens
}

func marshalIndentedJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func slugify(s string) string {
	var b strings.Builder
	lastDash := true
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func humanTitle(service string) string {
	var parts []string
	for p := range strings.SplitSeq(service, "-") {
		if p == "" {
			continue
		}
		parts = append(parts, strings.ToUpper(p[:1])+p[1:])
	}
	if len(parts) == 0 {
		return service
	}
	return strings.Join(parts, " ")
}

func listOrNone(xs []string) string {
	if len(xs) == 0 {
		return "none"
	}
	return strings.Join(xs, ", ")
}
