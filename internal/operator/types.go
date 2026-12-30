// Package operator implements a lightweight, pure-Go (CGO_ENABLED=0, zero
// client-go bloat) Kubernetes / OpenShift controller for BridgedService
// (hok.conduktor.io/v1alpha1) custom resources using Server-Side Apply.
package operator

import "time"

const (
	Group        = "hok.conduktor.io"
	Version      = "v1alpha1"
	APIVersion   = Group + "/" + Version
	Kind         = "BridgedService"
	Resource     = "bridgedservices"
	FieldManager = "hok-operator"
	LabelCRUID   = "hok.conduktor.io/cr-uid"

	PhaseReady           = "Ready"
	PhaseInvalidContract = "InvalidContract"
	PhaseError           = "Error"
)

// BridgedServiceList is the Kubernetes list envelope for BridgedService CRs.
type BridgedServiceList struct {
	APIVersion string           `json:"apiVersion"`
	Kind       string           `json:"kind"`
	Items      []BridgedService `json:"items"`
}

// BridgedService declares an HTTP microservice mediated through http-over-kafka.
type BridgedService struct {
	APIVersion string               `json:"apiVersion" yaml:"apiVersion"`
	Kind       string               `json:"kind" yaml:"kind"`
	Metadata   KubeMeta             `json:"metadata" yaml:"metadata"`
	Spec       BridgedServiceSpec   `json:"spec" yaml:"spec"`
	Status     BridgedServiceStatus `json:"status,omitempty" yaml:"status,omitempty"`
}

// KubeMeta holds standard Kubernetes ObjectMeta fields used by the operator.
type KubeMeta struct {
	Name              string            `json:"name" yaml:"name"`
	Namespace         string            `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty" yaml:"uid,omitempty"`
	Generation        int64             `json:"generation,omitempty" yaml:"generation,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty" yaml:"resourceVersion,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty" yaml:"creationTimestamp,omitempty"`
	Labels            map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty" yaml:"annotations,omitempty"`
	OwnerReferences   []OwnerReference  `json:"ownerReferences,omitempty" yaml:"ownerReferences,omitempty"`
}

// OwnerReference binds child resources to their owning BridgedService for GC.
type OwnerReference struct {
	APIVersion         string `json:"apiVersion" yaml:"apiVersion"`
	Kind               string `json:"kind" yaml:"kind"`
	Name               string `json:"name" yaml:"name"`
	UID                string `json:"uid" yaml:"uid"`
	Controller         bool   `json:"controller" yaml:"controller"`
	BlockOwnerDeletion bool   `json:"blockOwnerDeletion" yaml:"blockOwnerDeletion"`
}

// BridgedServiceSpec configures per-service Bridge, Deriver, Strimzi, and Gateway API resources.
type BridgedServiceSpec struct {
	// Service overrides metadata.name as the HOK wire service identifier when set.
	Service string `json:"service,omitempty" yaml:"service,omitempty"`
	// Upstream base URL (e.g. "http://orders:8081"); required when bridge is enabled.
	Upstream string `json:"upstream,omitempty" yaml:"upstream,omitempty"`
	// DefaultMode overrides unmarked OpenAPI mutations ("sync", "observe", or "async").
	DefaultMode string `json:"defaultMode,omitempty" yaml:"defaultMode,omitempty"`
	// OpenAPISpec inline YAML/JSON contract (alternative to OpenAPIConfigMap).
	OpenAPISpec string `json:"openapiSpec,omitempty" yaml:"openapiSpec,omitempty"`
	// OpenAPIConfigMap references an existing ConfigMap key holding the OpenAPI contract.
	OpenAPIConfigMap *ConfigMapKeySelector `json:"openapiConfigMap,omitempty" yaml:"openapiConfigMap,omitempty"`
	// Bridge workload settings.
	Bridge *BridgeWorkloadSpec `json:"bridge,omitempty" yaml:"bridge,omitempty"`
	// Deriver workload settings.
	Deriver *DeriverWorkloadSpec `json:"deriver,omitempty" yaml:"deriver,omitempty"`
	// Strimzi optional KafkaTopic & KafkaUser CRD generation.
	Strimzi *StrimziIntegrationSpec `json:"strimzi,omitempty" yaml:"strimzi,omitempty"`
	// HTTPRoute optional Kubernetes Gateway API HTTPRoute generation.
	HTTPRoute *HTTPRouteIntegrationSpec `json:"httpRoute,omitempty" yaml:"httpRoute,omitempty"`
}

// ConfigMapKeySelector locates an OpenAPI document inside a ConfigMap.
type ConfigMapKeySelector struct {
	Name string `json:"name" yaml:"name"`
	Key  string `json:"key,omitempty" yaml:"key,omitempty"`
}

// BridgeWorkloadSpec configures the per-service Bridge Deployment.
type BridgeWorkloadSpec struct {
	Enabled               *bool  `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	Replicas              *int   `json:"replicas,omitempty" yaml:"replicas,omitempty"`
	KafkaClientSecretName string `json:"kafkaClientSecretName,omitempty" yaml:"kafkaClientSecretName,omitempty"`
	UpstreamTimeout       string `json:"upstreamTimeout,omitempty" yaml:"upstreamTimeout,omitempty"`
	IdempotencyRetention  string `json:"idempotencyRetention,omitempty" yaml:"idempotencyRetention,omitempty"`
	SessionTimeout        string `json:"sessionTimeout,omitempty" yaml:"sessionTimeout,omitempty"`
	StateDir              string `json:"stateDir,omitempty" yaml:"stateDir,omitempty"`
	StateSizeLimit        string `json:"stateSizeLimit,omitempty" yaml:"stateSizeLimit,omitempty"`
}

// DeriverWorkloadSpec configures the per-service Deriver Deployment.
type DeriverWorkloadSpec struct {
	Enabled               *bool  `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	KafkaClientSecretName string `json:"kafkaClientSecretName,omitempty" yaml:"kafkaClientSecretName,omitempty"`
	InstanceID            string `json:"instanceId,omitempty" yaml:"instanceId,omitempty"`
	SessionTimeout        string `json:"sessionTimeout,omitempty" yaml:"sessionTimeout,omitempty"`
	DedupWindow           string `json:"dedupWindow,omitempty" yaml:"dedupWindow,omitempty"`
}

// StrimziIntegrationSpec toggles automatic Strimzi KafkaTopic & KafkaUser reconciliation.
type StrimziIntegrationSpec struct {
	Enabled           bool   `json:"enabled" yaml:"enabled"`
	APIVersion        string `json:"apiVersion,omitempty" yaml:"apiVersion,omitempty"`
	Cluster           string `json:"cluster,omitempty" yaml:"cluster,omitempty"`
	Partitions        int    `json:"partitions,omitempty" yaml:"partitions,omitempty"`
	ReplicationFactor int    `json:"replicationFactor,omitempty" yaml:"replicationFactor,omitempty"`
	Users             *bool  `json:"users,omitempty" yaml:"users,omitempty"`
	AuthType          string `json:"authType,omitempty" yaml:"authType,omitempty"`
}

// HTTPRouteIntegrationSpec toggles automatic Gateway API HTTPRoute reconciliation.
type HTTPRouteIntegrationSpec struct {
	Enabled         bool     `json:"enabled" yaml:"enabled"`
	ParentName      string   `json:"parentName,omitempty" yaml:"parentName,omitempty"`
	ParentNamespace string   `json:"parentNamespace,omitempty" yaml:"parentNamespace,omitempty"`
	Hostnames       []string `json:"hostnames,omitempty" yaml:"hostnames,omitempty"`
	PathMatch       string   `json:"pathMatch,omitempty" yaml:"pathMatch,omitempty"`
	DirectReads     bool     `json:"directReads,omitempty" yaml:"directReads,omitempty"`
	UpstreamService string   `json:"upstreamService,omitempty" yaml:"upstreamService,omitempty"`
	UpstreamPort    int      `json:"upstreamPort,omitempty" yaml:"upstreamPort,omitempty"`
}

// BridgedServiceStatus reports reconciliation state on BridgedService/status.
type BridgedServiceStatus struct {
	ObservedGeneration int64       `json:"observedGeneration,omitempty" yaml:"observedGeneration,omitempty"`
	Phase              string      `json:"phase,omitempty" yaml:"phase,omitempty"`
	Service            string      `json:"service,omitempty" yaml:"service,omitempty"`
	CommandTopic       string      `json:"commandTopic,omitempty" yaml:"commandTopic,omitempty"`
	ResultTopic        string      `json:"resultTopic,omitempty" yaml:"resultTopic,omitempty"`
	EventTopics        []string    `json:"eventTopics,omitempty" yaml:"eventTopics,omitempty"`
	Message            string      `json:"message,omitempty" yaml:"message,omitempty"`
	Conditions         []Condition `json:"conditions,omitempty" yaml:"conditions,omitempty"`
}

// Condition follows standard Kubernetes metav1.Condition layout.
type Condition struct {
	Type               string    `json:"type" yaml:"type"`
	Status             string    `json:"status" yaml:"status"`
	ObservedGeneration int64     `json:"observedGeneration,omitempty" yaml:"observedGeneration,omitempty"`
	Reason             string    `json:"reason" yaml:"reason"`
	Message            string    `json:"message" yaml:"message"`
	LastTransitionTime time.Time `json:"lastTransitionTime" yaml:"lastTransitionTime"`
}
