// Package strimzi generates declarative Strimzi / Red Hat AMQ Streams
// (kafka.strimzi.io/v1 by default, or legacy kafka.strimzi.io/v1beta2)
// KafkaTopic and least-privilege KafkaUser manifests from http-over-kafka
// OpenAPI service contracts, keeping runtime data-plane binaries 100%
// vendor-neutral (SPEC D22).
package strimzi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"gopkg.in/yaml.v3"
)

const (
	APIVersionStrimziV1      = "kafka.strimzi.io/v1"
	APIVersionStrimziV1Beta2 = "kafka.strimzi.io/v1beta2"
	APIVersionStrimzi        = APIVersionStrimziV1

	KindKafkaTopic = "KafkaTopic"
	KindKafkaUser  = "KafkaUser"

	LabelStrimziCluster = "strimzi.io/cluster"

	AuthTLS         = "tls"
	AuthSCRAMSHA512 = "scram-sha-512"

	DefaultCluster           = "my-cluster"
	DefaultPartitions        = 6
	DefaultReplicationFactor = 3
	DefaultAuditGroup        = "hok-audit"
	AsyncStatusTopic         = "http.async-status"
)

var (
	dns1123LabelRe     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	dns1123SubdomainRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)*$`)
	k8sLabelValueRe    = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9._-]{0,61}[a-zA-Z0-9])?$`)
	kafkaGroupRe       = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)
)

// ServiceInput pairs an optional service identifier with its raw OpenAPI YAML/JSON
// and optional per-service overrides (used when reconciling multiple BridgedService CRs).
type ServiceInput struct {
	Service           string
	Filename          string
	Raw               []byte
	DefaultMode       apispec.Mode
	Partitions        int
	ReplicationFactor int
	IncludeUsers      *bool
	HasDeriver        *bool
}

// Options configures Strimzi / Red Hat AMQ Streams manifest generation.
type Options struct {
	APIVersion                string
	Cluster                   string
	Namespace                 string
	Partitions                int
	ReplicationFactor         int
	DefaultMode               apispec.Mode
	DedupWindow               time.Duration
	IncludeUsers              bool
	IncludeAudit              bool
	AuditGroup                string
	AuthType                  string
	StrictObserveACL          bool
	PreprovisionedRepliesOnly bool
	ProvisionAllDerivers      bool
	LegacyIdempotentWriteACL  bool
	UserPrefix                string
	GatewayPrefix             string
	GatewayReplicas           int
}

func normalizeAPIVersion(v string) (string, error) {
	switch strings.TrimSpace(v) {
	case "", "v1", APIVersionStrimziV1:
		return APIVersionStrimziV1, nil
	case "v1beta2", APIVersionStrimziV1Beta2:
		return APIVersionStrimziV1Beta2, nil
	default:
		return "", fmt.Errorf("strimzi: api-version must be %q or %q (got %q)", APIVersionStrimziV1, APIVersionStrimziV1Beta2, v)
	}
}

func (o Options) withDefaults() (Options, error) {
	apiVer, err := normalizeAPIVersion(o.APIVersion)
	if err != nil {
		return o, err
	}
	o.APIVersion = apiVer

	o.Cluster = strings.TrimSpace(o.Cluster)
	if o.Cluster == "" {
		o.Cluster = DefaultCluster
	}
	if !k8sLabelValueRe.MatchString(o.Cluster) {
		return o, fmt.Errorf("strimzi: cluster %q is not a valid Kubernetes label value", o.Cluster)
	}

	o.Namespace = strings.TrimSpace(o.Namespace)
	if o.Namespace != "" && !dns1123LabelRe.MatchString(o.Namespace) {
		return o, fmt.Errorf("strimzi: namespace %q is not a valid DNS-1123 label", o.Namespace)
	}

	if o.Partitions == 0 {
		o.Partitions = DefaultPartitions
	}
	if o.ReplicationFactor == 0 {
		o.ReplicationFactor = DefaultReplicationFactor
	}
	if o.DefaultMode != "" && !o.DefaultMode.Valid() {
		return o, fmt.Errorf("strimzi: invalid default mode %q", o.DefaultMode)
	}
	if o.DedupWindow < 0 {
		return o, fmt.Errorf("strimzi: dedup window must be >= 0 (got %s)", o.DedupWindow)
	}
	if o.DedupWindow == 0 {
		o.DedupWindow = events.DefaultDedupWindow
	}

	o.AuthType = strings.TrimSpace(o.AuthType)
	if o.AuthType == "" {
		o.AuthType = AuthTLS
	}
	if o.AuthType != AuthTLS && o.AuthType != AuthSCRAMSHA512 {
		return o, fmt.Errorf("strimzi: auth type must be %q or %q (got %q)", AuthTLS, AuthSCRAMSHA512, o.AuthType)
	}

	o.AuditGroup = strings.TrimSpace(o.AuditGroup)
	if o.AuditGroup == "" {
		o.AuditGroup = DefaultAuditGroup
	}
	if !kafkaGroupRe.MatchString(o.AuditGroup) {
		return o, fmt.Errorf("strimzi: invalid audit consumer group %q", o.AuditGroup)
	}

	o.UserPrefix = strings.TrimSpace(o.UserPrefix)
	if o.UserPrefix == "" {
		o.UserPrefix = "hok"
	}
	if !dns1123LabelRe.MatchString(o.UserPrefix) {
		return o, fmt.Errorf("strimzi: user-prefix %q is not a valid DNS-1123 label", o.UserPrefix)
	}

	o.GatewayPrefix = strings.TrimSpace(o.GatewayPrefix)
	if o.Partitions < 1 {
		return o, fmt.Errorf("strimzi: partitions must be >= 1 (got %d)", o.Partitions)
	}
	if o.ReplicationFactor < 1 {
		return o, fmt.Errorf("strimzi: replication factor must be >= 1 (got %d)", o.ReplicationFactor)
	}
	if o.GatewayReplicas < 0 {
		return o, fmt.Errorf("strimzi: gateway replicas must be >= 0 (got %d)", o.GatewayReplicas)
	}
	if o.PreprovisionedRepliesOnly && o.GatewayReplicas == 0 {
		return o, errors.New("strimzi: strict-reply-acl requires gateway-replicas >= 1")
	}
	if o.GatewayReplicas > 0 {
		if o.GatewayPrefix == "" {
			o.GatewayPrefix = "hok-gateway"
		}
		lastInstance := fmt.Sprintf("%s-%d", o.GatewayPrefix, o.GatewayReplicas-1)
		if err := wire.ValidateName("gateway instance", lastInstance); err != nil {
			return o, fmt.Errorf("strimzi: gateway-prefix %q with %d replicas produces invalid gateway instance: %w", o.GatewayPrefix, o.GatewayReplicas, err)
		}
	} else if o.GatewayPrefix != "" {
		if err := wire.ValidateName("gateway-prefix", o.GatewayPrefix); err != nil {
			return o, fmt.Errorf("strimzi: %w", err)
		}
	}
	return o, nil
}

// ObjectMeta is Kubernetes resource metadata for Strimzi CRDs.
type ObjectMeta struct {
	Name      string            `json:"name" yaml:"name"`
	Namespace string            `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Labels    map[string]string `json:"labels" yaml:"labels"`
}

// KafkaTopicManifest represents a Strimzi KafkaTopic (v1 or v1beta2).
type KafkaTopicManifest struct {
	APIVersion string         `json:"apiVersion" yaml:"apiVersion"`
	Kind       string         `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta     `json:"metadata" yaml:"metadata"`
	Spec       KafkaTopicSpec `json:"spec" yaml:"spec"`
}

// KafkaTopicSpec defines topic partitions, replicas, explicit Kafka topicName, and broker config.
type KafkaTopicSpec struct {
	TopicName  string            `json:"topicName" yaml:"topicName"`
	Partitions int               `json:"partitions" yaml:"partitions"`
	Replicas   int               `json:"replicas" yaml:"replicas"`
	Config     map[string]string `json:"config,omitempty" yaml:"config,omitempty"`
}

// KafkaUserManifest represents a Strimzi KafkaUser (v1 or v1beta2).
type KafkaUserManifest struct {
	APIVersion string        `json:"apiVersion" yaml:"apiVersion"`
	Kind       string        `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta    `json:"metadata" yaml:"metadata"`
	Spec       KafkaUserSpec `json:"spec" yaml:"spec"`
}

// KafkaUserSpec defines authentication and simple ACL authorization rules.
type KafkaUserSpec struct {
	Authentication KafkaUserAuth   `json:"authentication" yaml:"authentication"`
	Authorization  *KafkaUserAuthz `json:"authorization,omitempty" yaml:"authorization,omitempty"`
}

// KafkaUserAuth selects Strimzi user authentication ("tls" or "scram-sha-512").
type KafkaUserAuth struct {
	Type string `json:"type" yaml:"type"`
}

// KafkaUserAuthz configures Kafka's StandardAuthorizer ("simple") ACL rules.
type KafkaUserAuthz struct {
	Type string    `json:"type" yaml:"type"`
	ACLs []ACLRule `json:"acls" yaml:"acls"`
}

// ACLRule is one Strimzi AclRule entry.
type ACLRule struct {
	Resource   ACLResource `json:"resource" yaml:"resource"`
	Operations []string    `json:"operations" yaml:"operations"`
	Type       string      `json:"type,omitempty" yaml:"type,omitempty"`
}

// ACLResource identifies a Kafka topic, group, transactionalId, or cluster.
// Note: Strimzi's AclRuleClusterResource forbids `name` and `patternType`, so
// both are omitted when Type == "cluster".
type ACLResource struct {
	Type        string `json:"type" yaml:"type"`
	Name        string `json:"name,omitempty" yaml:"name,omitempty"`
	PatternType string `json:"patternType,omitempty" yaml:"patternType,omitempty"`
}

// Bundle holds all generated Strimzi manifests in deterministic order.
type Bundle struct {
	Topics []KafkaTopicManifest
	Users  []KafkaUserManifest
}

// EncodeYAML renders the bundle as multi-document YAML suitable for kubectl / oc / ArgoCD.
func (b *Bundle) EncodeYAML() ([]byte, error) {
	var buf bytes.Buffer
	docs := make([]any, 0, len(b.Topics)+len(b.Users))
	for _, t := range b.Topics {
		docs = append(docs, t)
	}
	for _, u := range b.Users {
		docs = append(docs, u)
	}
	for i, doc := range docs {
		if i > 0 {
			buf.WriteString("---\n")
		}
		var one bytes.Buffer
		enc := yaml.NewEncoder(&one)
		enc.SetIndent(2)
		if err := enc.Encode(doc); err != nil {
			return nil, err
		}
		if err := enc.Close(); err != nil {
			return nil, err
		}
		buf.Write(one.Bytes())
	}
	return buf.Bytes(), nil
}

type loadedService struct {
	name              string
	svc               *apispec.Service
	derived           []asyncapi.DerivedEvent
	eventTopics       []string
	readModelTopics   []string
	hasObserve        bool
	hasDeriver        bool
	partitions        int
	replicationFactor int
	includeUsers      bool
}

// Generate validates all input OpenAPI specs and produces Strimzi KafkaTopic
// and least-privilege KafkaUser CRDs.
func Generate(opts Options, inputs ...ServiceInput) (*Bundle, error) {
	if len(inputs) == 0 {
		return nil, errors.New("strimzi: at least one OpenAPI spec is required")
	}
	cfg, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}

	seenServices := map[string]bool{}
	topicOwners := map[string]string{}
	claimTopic := func(topic, svcName string) error {
		if prev, exists := topicOwners[topic]; exists && prev != svcName {
			return fmt.Errorf("strimzi: topic %q is produced by both service %q and service %q", topic, prev, svcName)
		}
		topicOwners[topic] = svcName
		return nil
	}

	loadOpts := apispec.LoadOptions{DefaultMode: cfg.DefaultMode}
	loaded := make([]loadedService, 0, len(inputs))
	for _, in := range inputs {
		svcName := strings.TrimSpace(in.Service)
		if svcName == "" {
			svcName = suggest.InferServiceName(in.Filename, in.Raw)
		}
		if seenServices[svcName] {
			return nil, fmt.Errorf("strimzi: duplicate service %q", svcName)
		}
		seenServices[svcName] = true

		inLoadOpts := loadOpts
		if in.DefaultMode != "" {
			inLoadOpts.DefaultMode = in.DefaultMode
		}
		svc, err := apispec.LoadWithOptions(svcName, in.Raw, inLoadOpts)
		if err != nil {
			return nil, fmt.Errorf("strimzi: %s: %w", svcName, err)
		}
		derived, err := asyncapi.DeriveEventSchemas(svc, in.Raw)
		if err != nil {
			return nil, fmt.Errorf("strimzi: %s: %w", svcName, err)
		}

		svcParts := cfg.Partitions
		if in.Partitions > 0 {
			svcParts = in.Partitions
		}
		svcRF := cfg.ReplicationFactor
		if in.ReplicationFactor > 0 {
			svcRF = in.ReplicationFactor
		}
		svcUsers := cfg.IncludeUsers
		if in.IncludeUsers != nil {
			svcUsers = *in.IncludeUsers
		}

		for _, t := range []string{
			wire.CommandTopic(svcName),
			wire.ResultTopic(svcName),
			bridge.StateTopic(svcName),
			bridge.LayoutTopic(svcName),
		} {
			if err := claimTopic(t, svcName); err != nil {
				return nil, err
			}
		}

		var evTopics []string
		for _, ev := range derived {
			if err := claimTopic(ev.Topic, svcName); err != nil {
				return nil, err
			}
			if !slices.Contains(evTopics, ev.Topic) {
				evTopics = append(evTopics, ev.Topic)
			}
		}
		sort.Strings(evTopics)
		hasDeriver := len(evTopics) > 0 || cfg.ProvisionAllDerivers
		if in.HasDeriver != nil {
			hasDeriver = *in.HasDeriver
		}
		if hasDeriver {
			for _, t := range []string{events.FailureTopic(svcName), events.DedupTopic(svcName)} {
				if err := claimTopic(t, svcName); err != nil {
					return nil, err
				}
			}
		}

		var rmTopics []string
		var hasObserve bool
		for _, op := range svc.Operations() {
			if op.Transported() && op.Mode == apispec.ModeObserve {
				hasObserve = true
			}
			if op.ReadModel != nil && !slices.Contains(rmTopics, op.ReadModel.Topic) {
				rmTopics = append(rmTopics, op.ReadModel.Topic)
			}
		}
		sort.Strings(rmTopics)

		loaded = append(loaded, loadedService{
			name:              svcName,
			svc:               svc,
			derived:           derived,
			eventTopics:       evTopics,
			readModelTopics:   rmTopics,
			hasObserve:        hasObserve,
			hasDeriver:        hasDeriver,
			partitions:        svcParts,
			replicationFactor: svcRF,
			includeUsers:      svcUsers,
		})
	}
	slices.SortFunc(loaded, func(a, b loadedService) int {
		return strings.Compare(a.name, b.name)
	})

	maxBytes := strconv.Itoa(kafkaenv.MaxMessageBytes)
	dedupRetentionMs := strconv.FormatInt((cfg.DedupWindow + 24*time.Hour).Milliseconds(), 10)

	mkTopicConfigForRF := func(rf int, cleanupPolicy string, durableState bool, extra map[string]string) map[string]string {
		c := map[string]string{
			"cleanup.policy":    cleanupPolicy,
			"max.message.bytes": maxBytes,
		}
		// D14: bridge.durabilityProblem enforces min.insync.replicas >= 2 and
		// unclean.leader.election.enable=false on any multi-broker cluster (RF >= 2).
		if rf >= 2 {
			c["min.insync.replicas"] = "2"
			c["unclean.leader.election.enable"] = "false"
		} else if durableState {
			c["unclean.leader.election.enable"] = "false"
		}
		for k, v := range extra {
			c[k] = v
		}
		return c
	}
	mkTopicConfig := func(cleanupPolicy string, durableState bool, extra map[string]string) map[string]string {
		return mkTopicConfigForRF(cfg.ReplicationFactor, cleanupPolicy, durableState, extra)
	}

	mkMeta := func(name, role, svcName string) ObjectMeta {
		labels := map[string]string{
			LabelStrimziCluster:         cfg.Cluster,
			"app.kubernetes.io/part-of": "http-over-kafka",
			"hok.conduktor.io/role":     role,
		}
		if svcName != "" {
			labels["hok.conduktor.io/service"] = svcName
		}
		return ObjectMeta{
			Name:      name,
			Namespace: cfg.Namespace,
			Labels:    labels,
		}
	}

	var topics []KafkaTopicManifest
	seenTopicMeta := map[string]string{}
	appendTopic := func(tm KafkaTopicManifest) error {
		if prev, dup := seenTopicMeta[tm.Metadata.Name]; dup {
			return fmt.Errorf("strimzi: KafkaTopic metadata.name collision %q between %q and %q", tm.Metadata.Name, prev, tm.Spec.TopicName)
		}
		seenTopicMeta[tm.Metadata.Name] = tm.Spec.TopicName
		topics = append(topics, tm)
		return nil
	}

	// Shared replicated async status changelog (D21).
	if err := appendTopic(KafkaTopicManifest{
		APIVersion: cfg.APIVersion,
		Kind:       KindKafkaTopic,
		Metadata:   mkMeta(stableK8sTopicName(AsyncStatusTopic), "async-status", ""),
		Spec: KafkaTopicSpec{
			TopicName:  AsyncStatusTopic,
			Partitions: 1,
			Replicas:   cfg.ReplicationFactor,
			Config:     mkTopicConfig("compact,delete", false, map[string]string{"retention.ms": "86400000"}),
		},
	}); err != nil {
		return nil, err
	}

	// Optional pre-provisioned StatefulSet gateway reply topics (D11).
	var preprovisionedReplies []string
	for i := range cfg.GatewayReplicas {
		rt := wire.ReplyTopic(fmt.Sprintf("%s-%d", cfg.GatewayPrefix, i))
		preprovisionedReplies = append(preprovisionedReplies, rt)
		if err := appendTopic(KafkaTopicManifest{
			APIVersion: cfg.APIVersion,
			Kind:       KindKafkaTopic,
			Metadata:   mkMeta(stableK8sTopicName(rt), "responses", ""),
			Spec: KafkaTopicSpec{
				TopicName:  rt,
				Partitions: 1,
				Replicas:   cfg.ReplicationFactor,
				Config:     mkTopicConfig("delete", false, map[string]string{"retention.ms": "3600000"}),
			},
		}); err != nil {
			return nil, err
		}
	}

	for _, ls := range loaded {
		cmdT := wire.CommandTopic(ls.name)
		resT := wire.ResultTopic(ls.name)
		stT := bridge.StateTopic(ls.name)
		layT := bridge.LayoutTopic(ls.name)

		for _, tm := range []KafkaTopicManifest{
			{
				APIVersion: cfg.APIVersion,
				Kind:       KindKafkaTopic,
				Metadata:   mkMeta(stableK8sTopicName(cmdT), "commands", ls.name),
				Spec: KafkaTopicSpec{
					TopicName:  cmdT,
					Partitions: ls.partitions,
					Replicas:   ls.replicationFactor,
					Config:     mkTopicConfigForRF(ls.replicationFactor, "delete", false, nil),
				},
			},
			{
				APIVersion: cfg.APIVersion,
				Kind:       KindKafkaTopic,
				Metadata:   mkMeta(stableK8sTopicName(resT), "results", ls.name),
				Spec: KafkaTopicSpec{
					TopicName:  resT,
					Partitions: ls.partitions,
					Replicas:   ls.replicationFactor,
					Config:     mkTopicConfigForRF(ls.replicationFactor, "delete", false, nil),
				},
			},
			{
				APIVersion: cfg.APIVersion,
				Kind:       KindKafkaTopic,
				Metadata:   mkMeta(stableK8sTopicName(stT), "bridge-state", ls.name),
				Spec: KafkaTopicSpec{
					TopicName:  stT,
					Partitions: ls.partitions,
					Replicas:   ls.replicationFactor,
					// D14: bridge.checkStateConfig enforces pure compact policy without retention.ms/bytes.
					Config: mkTopicConfigForRF(ls.replicationFactor, "compact", true, nil),
				},
			},
			{
				APIVersion: cfg.APIVersion,
				Kind:       KindKafkaTopic,
				Metadata:   mkMeta(stableK8sTopicName(layT), "bridge-layout", ls.name),
				Spec: KafkaTopicSpec{
					TopicName:  layT,
					Partitions: 1,
					Replicas:   ls.replicationFactor,
					Config:     mkTopicConfigForRF(ls.replicationFactor, "compact", true, nil),
				},
			},
		} {
			if err := appendTopic(tm); err != nil {
				return nil, err
			}
		}

		if ls.hasDeriver {
			failT := events.FailureTopic(ls.name)
			dedupT := events.DedupTopic(ls.name)
			for _, tm := range []KafkaTopicManifest{
				{
					APIVersion: cfg.APIVersion,
					Kind:       KindKafkaTopic,
					Metadata:   mkMeta(stableK8sTopicName(failT), "event-failures", ls.name),
					Spec: KafkaTopicSpec{
						TopicName:  failT,
						Partitions: ls.partitions,
						Replicas:   ls.replicationFactor,
						Config:     mkTopicConfigForRF(ls.replicationFactor, "delete", false, nil),
					},
				},
				{
					APIVersion: cfg.APIVersion,
					Kind:       KindKafkaTopic,
					Metadata:   mkMeta(stableK8sTopicName(dedupT), "event-dedup", ls.name),
					Spec: KafkaTopicSpec{
						TopicName:  dedupT,
						Partitions: 1,
						Replicas:   ls.replicationFactor,
						Config:     mkTopicConfigForRF(ls.replicationFactor, "compact,delete", false, map[string]string{"retention.ms": dedupRetentionMs}),
					},
				},
			} {
				if err := appendTopic(tm); err != nil {
					return nil, err
				}
			}
			for _, et := range ls.eventTopics {
				if err := appendTopic(KafkaTopicManifest{
					APIVersion: cfg.APIVersion,
					Kind:       KindKafkaTopic,
					Metadata:   mkMeta(stableK8sTopicName(et), "domain-events", ls.name),
					Spec: KafkaTopicSpec{
						TopicName:  et,
						Partitions: ls.partitions,
						Replicas:   ls.replicationFactor,
						Config:     mkTopicConfigForRF(ls.replicationFactor, "delete", false, nil),
					},
				}); err != nil {
					return nil, err
				}
			}
		}
	}

	var users []KafkaUserManifest
	if cfg.IncludeUsers || slices.ContainsFunc(loaded, func(s loadedService) bool { return s.includeUsers }) {
		var uErr error
		users, uErr = buildKafkaUsers(cfg, loaded, preprovisionedReplies, mkMeta)
		if uErr != nil {
			return nil, uErr
		}
	}

	return &Bundle{Topics: topics, Users: users}, nil
}

func buildKafkaUsers(
	cfg Options,
	loaded []loadedService,
	preprovisionedReplies []string,
	mkMeta func(name, role, svc string) ObjectMeta,
) ([]KafkaUserManifest, error) {
	var users []KafkaUserManifest
	seenUsers := map[string]string{}
	appendUser := func(owner string, u KafkaUserManifest) error {
		if prev, dup := seenUsers[u.Metadata.Name]; dup {
			return fmt.Errorf("strimzi: KafkaUser metadata.name collision %q between %s and %s", u.Metadata.Name, prev, owner)
		}
		seenUsers[u.Metadata.Name] = owner
		users = append(users, u)
		return nil
	}

	auth := KafkaUserAuth{Type: cfg.AuthType}
	prefix := cfg.UserPrefix

	maybeLegacyClusterACL := func() []ACLRule {
		if !cfg.LegacyIdempotentWriteACL {
			return nil
		}
		return []ACLRule{{
			Resource:   ACLResource{Type: "cluster"},
			Operations: []string{"IdempotentWrite"},
			Type:       "allow",
		}}
	}

	// 1. Gateway KafkaUser (least-privilege edge producer + reply/projection/async-status reader).
	gwACLs := maybeLegacyClusterACL()
	if cfg.PreprovisionedRepliesOnly {
		for _, rt := range preprovisionedReplies {
			gwACLs = append(gwACLs, ACLRule{
				Resource:   ACLResource{Type: "topic", Name: rt, PatternType: "literal"},
				Operations: []string{"Read", "Describe"},
				Type:       "allow",
			})
		}
	} else {
		gwACLs = append(gwACLs, ACLRule{
			Resource:   ACLResource{Type: "topic", Name: "http.responses.", PatternType: "prefix"},
			Operations: []string{"Read", "Create", "Describe"},
			Type:       "allow",
		})
	}
	gwACLs = append(gwACLs, ACLRule{
		Resource:   ACLResource{Type: "topic", Name: AsyncStatusTopic, PatternType: "literal"},
		Operations: []string{"Read", "Write", "Describe"},
		Type:       "allow",
	})

	seenReadModels := map[string]bool{}
	for _, ls := range loaded {
		gwACLs = append(gwACLs, ACLRule{
			Resource:   ACLResource{Type: "topic", Name: wire.CommandTopic(ls.name), PatternType: "literal"},
			Operations: []string{"Write", "Describe"},
			Type:       "allow",
		})
		if !cfg.StrictObserveACL || ls.hasObserve {
			gwACLs = append(gwACLs, ACLRule{
				Resource:   ACLResource{Type: "topic", Name: wire.ResultTopic(ls.name), PatternType: "literal"},
				Operations: []string{"Write", "Describe"},
				Type:       "allow",
			})
		}
		for _, rmt := range ls.readModelTopics {
			if !seenReadModels[rmt] {
				seenReadModels[rmt] = true
				gwACLs = append(gwACLs, ACLRule{
					Resource:   ACLResource{Type: "topic", Name: rmt, PatternType: "literal"},
					Operations: []string{"Read", "Describe"},
					Type:       "allow",
				})
			}
		}
	}
	if err := appendUser("gateway", KafkaUserManifest{
		APIVersion: cfg.APIVersion,
		Kind:       KindKafkaUser,
		Metadata:   mkMeta(stableK8sUserName(prefix, "gateway", ""), "gateway", ""),
		Spec: KafkaUserSpec{
			Authentication: auth,
			Authorization:  &KafkaUserAuthz{Type: "simple", ACLs: gwACLs},
		},
	}); err != nil {
		return nil, err
	}

	// 2. Per-service Bridge & Deriver KafkaUsers (strict per-service blast-radius isolation).
	for _, ls := range loaded {
		if !ls.includeUsers {
			continue
		}
		brACLs := maybeLegacyClusterACL()
		brACLs = append(brACLs, ACLRule{
			Resource:   ACLResource{Type: "topic", Name: wire.CommandTopic(ls.name), PatternType: "literal"},
			Operations: []string{"Read", "Describe"},
			Type:       "allow",
		})
		if cfg.PreprovisionedRepliesOnly {
			for _, rt := range preprovisionedReplies {
				brACLs = append(brACLs, ACLRule{
					Resource:   ACLResource{Type: "topic", Name: rt, PatternType: "literal"},
					Operations: []string{"Write", "Describe"},
					Type:       "allow",
				})
			}
		} else {
			brACLs = append(brACLs, ACLRule{
				Resource:   ACLResource{Type: "topic", Name: "http.responses.", PatternType: "prefix"},
				Operations: []string{"Write", "Describe"},
				Type:       "allow",
			})
		}
		brACLs = append(brACLs,
			ACLRule{
				// Read is required for D21 warm/cold observe -> sync observation seeding.
				Resource:   ACLResource{Type: "topic", Name: wire.ResultTopic(ls.name), PatternType: "literal"},
				Operations: []string{"Read", "Write", "Describe"},
				Type:       "allow",
			},
			ACLRule{
				// DescribeConfigs is required by bridge.checkStateConfig (D14).
				Resource:   ACLResource{Type: "topic", Name: bridge.StateTopic(ls.name), PatternType: "literal"},
				Operations: []string{"Read", "Write", "Describe", "DescribeConfigs"},
				Type:       "allow",
			},
			ACLRule{
				Resource:   ACLResource{Type: "topic", Name: bridge.LayoutTopic(ls.name), PatternType: "literal"},
				Operations: []string{"Read", "Write", "Describe"},
				Type:       "allow",
			},
			ACLRule{
				Resource:   ACLResource{Type: "group", Name: "hok-bridge." + ls.name, PatternType: "literal"},
				Operations: []string{"Read", "Describe"},
				Type:       "allow",
			},
			ACLRule{
				Resource:   ACLResource{Type: "transactionalId", Name: "hok-bridge." + ls.name + ".", PatternType: "prefix"},
				Operations: []string{"Write", "Describe"},
				Type:       "allow",
			},
		)
		if err := appendUser("bridge:"+ls.name, KafkaUserManifest{
			APIVersion: cfg.APIVersion,
			Kind:       KindKafkaUser,
			Metadata:   mkMeta(stableK8sUserName(prefix, "bridge", ls.name), "bridge", ls.name),
			Spec: KafkaUserSpec{
				Authentication: auth,
				Authorization:  &KafkaUserAuthz{Type: "simple", ACLs: brACLs},
			},
		}); err != nil {
			return nil, err
		}

		if ls.hasDeriver {
			drvACLs := maybeLegacyClusterACL()
			drvACLs = append(drvACLs,
				ACLRule{
					Resource:   ACLResource{Type: "topic", Name: wire.ResultTopic(ls.name), PatternType: "literal"},
					Operations: []string{"Read", "Describe"},
					Type:       "allow",
				},
				ACLRule{
					Resource:   ACLResource{Type: "topic", Name: events.FailureTopic(ls.name), PatternType: "literal"},
					Operations: []string{"Write", "Describe"},
					Type:       "allow",
				},
				ACLRule{
					Resource:   ACLResource{Type: "topic", Name: events.DedupTopic(ls.name), PatternType: "literal"},
					Operations: []string{"Read", "Write", "Describe"},
					Type:       "allow",
				},
				ACLRule{
					Resource:   ACLResource{Type: "group", Name: events.GroupID(ls.name), PatternType: "literal"},
					Operations: []string{"Read", "Describe"},
					Type:       "allow",
				},
				ACLRule{
					Resource:   ACLResource{Type: "transactionalId", Name: "hok-deriver." + ls.name + ".", PatternType: "prefix"},
					Operations: []string{"Write", "Describe"},
					Type:       "allow",
				},
			)
			for _, et := range ls.eventTopics {
				drvACLs = append(drvACLs, ACLRule{
					Resource:   ACLResource{Type: "topic", Name: et, PatternType: "literal"},
					Operations: []string{"Write", "Describe"},
					Type:       "allow",
				})
			}
			if err := appendUser("deriver:"+ls.name, KafkaUserManifest{
				APIVersion: cfg.APIVersion,
				Kind:       KindKafkaUser,
				Metadata:   mkMeta(stableK8sUserName(prefix, "deriver", ls.name), "deriver", ls.name),
				Spec: KafkaUserSpec{
					Authentication: auth,
					Authorization:  &KafkaUserAuthz{Type: "simple", ACLs: drvACLs},
				},
			}); err != nil {
				return nil, err
			}
		}
	}

	// 3. Optional Read-Only Audit KafkaUser (zero produce permissions!).
	if cfg.IncludeAudit {
		audACLs := make([]ACLRule, 0, len(loaded)*2+1)
		for _, ls := range loaded {
			audACLs = append(audACLs,
				ACLRule{
					Resource:   ACLResource{Type: "topic", Name: wire.CommandTopic(ls.name), PatternType: "literal"},
					Operations: []string{"Read", "Describe"},
					Type:       "allow",
				},
				ACLRule{
					Resource:   ACLResource{Type: "topic", Name: wire.ResultTopic(ls.name), PatternType: "literal"},
					Operations: []string{"Read", "Describe"},
					Type:       "allow",
				},
			)
		}
		audACLs = append(audACLs, ACLRule{
			Resource:   ACLResource{Type: "group", Name: cfg.AuditGroup, PatternType: "literal"},
			Operations: []string{"Read", "Describe"},
			Type:       "allow",
		})
		if err := appendUser("audit", KafkaUserManifest{
			APIVersion: cfg.APIVersion,
			Kind:       KindKafkaUser,
			Metadata:   mkMeta(stableK8sUserName(prefix, "audit", ""), "audit", ""),
			Spec: KafkaUserSpec{
				Authentication: auth,
				Authorization:  &KafkaUserAuthz{Type: "simple", ACLs: audACLs},
			},
		}); err != nil {
			return nil, err
		}
	}

	return users, nil
}

// stableK8sTopicName preserves valid <=63-char DNS-1123 subdomain topic names
// (such as "orders.events", "orders-events", or "http.requests.orders") verbatim
// so adding a new topic never shifts an existing topic's Kubernetes name, and
// deterministically appends an 8-hex SHA-256 suffix whenever normalization or
// 63-char truncation loses information.
func stableK8sTopicName(topic string) string {
	if len(topic) <= 63 && dns1123SubdomainRe.MatchString(topic) {
		return topic
	}
	sum := sha256.Sum256([]byte(topic))
	return trimK8sName(sanitizeDNS1123(topic), hex.EncodeToString(sum[:4]))
}

// stableK8sUserName builds a deterministic <=63-char DNS-1123 label for a
// KafkaUser without collapsing valid consecutive hyphens in service names
// (e.g. "order-a" vs "order--a"). If length > 63 requires truncation, an
// 8-hex SHA-256 suffix is appended.
func stableK8sUserName(prefix, role, svc string) string {
	full := prefix + "-" + role
	if svc != "" {
		full += "-" + svc
	}
	if len(full) <= 63 && dns1123LabelRe.MatchString(full) {
		return full
	}
	sum := sha256.Sum256([]byte(full))
	return trimK8sName(sanitizeDNS1123(full), hex.EncodeToString(sum[:4]))
}

func sanitizeDNS1123(s string) string {
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			prevDash = false
			continue
		}
		if (unicode.IsPunct(r) || unicode.IsSpace(r) || r == '-' || r == '.' || r == '_') && !prevDash && b.Len() > 0 {
			b.WriteByte('-')
			prevDash = true
		}
	}
	res := strings.Trim(b.String(), "-")
	if res == "" {
		return "res"
	}
	return res
}

func trimK8sName(base, suffix string) string {
	const maxLen = 63
	if suffix == "" {
		if len(base) <= maxLen {
			return base
		}
		return strings.TrimRight(base[:maxLen], "-")
	}
	limit := maxLen - len(suffix) - 1
	if len(base) > limit {
		base = strings.TrimRight(base[:limit], "-")
	}
	if base == "" {
		base = "res"
	}
	return base + "-" + suffix
}
