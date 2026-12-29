package charts_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const chartDir = "http-over-kafka"

func TestHelmChartStructure(t *testing.T) {
	requiredFiles := []string{
		"Chart.yaml",
		"values.yaml",
		"README.md",
		"templates/_helpers.tpl",
		"templates/gateway-deployment.yaml",
		"templates/gateway-service.yaml",
		"templates/bridges.yaml",
		"templates/audit-deployment.yaml",
		"templates/specs-configmap.yaml",
		"templates/servicemonitor.yaml",
		"templates/pdb.yaml",
		"templates/hpa.yaml",
		"templates/keda.yaml",
		"templates/networkpolicy.yaml",
	}
	for _, rel := range requiredFiles {
		p := filepath.Join(chartDir, rel)
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("missing required chart file %s: %v", p, err)
		}
		if info.Size() == 0 {
			t.Fatalf("chart file %s is empty", p)
		}
	}

	var chartMeta struct {
		APIVersion string `yaml:"apiVersion"`
		Name       string `yaml:"name"`
		Version    string `yaml:"version"`
		AppVersion string `yaml:"appVersion"`
		Icon       string `yaml:"icon"`
	}
	rawChart, err := os.ReadFile(filepath.Join(chartDir, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(rawChart, &chartMeta); err != nil {
		t.Fatalf("Chart.yaml invalid YAML: %v", err)
	}
	if chartMeta.APIVersion != "v2" || chartMeta.Name != "http-over-kafka" || chartMeta.Version == "" || chartMeta.Icon == "" {
		t.Fatalf("unexpected Chart.yaml metadata: %+v", chartMeta)
	}

	rawValues, err := os.ReadFile(filepath.Join(chartDir, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := yaml.Unmarshal(rawValues, &values); err != nil {
		t.Fatalf("values.yaml invalid YAML: %v", err)
	}
	for _, key := range []string{"image", "logging", "specWatchInterval", "kafka", "identity", "gateway", "services", "audit", "serviceMonitor", "networkPolicy"} {
		if _, ok := values[key]; !ok {
			t.Errorf("values.yaml missing top-level section %q", key)
		}
	}
}

type k8sDoc struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Replicas    *int   `yaml:"replicas"`
		ServiceName string `yaml:"serviceName"`
		MaxReplicas int    `yaml:"maxReplicaCount"`
		Template    struct {
			Spec struct {
				Containers []struct {
					Name           string         `yaml:"name"`
					LivenessProbe  map[string]any `yaml:"livenessProbe"`
					ReadinessProbe map[string]any `yaml:"readinessProbe"`
					Env            []struct {
						Name      string         `yaml:"name"`
						Value     string         `yaml:"value"`
						ValueFrom map[string]any `yaml:"valueFrom"`
					} `yaml:"env"`
				} `yaml:"containers"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

func decodeDocs(t *testing.T, rendered []byte) map[string]k8sDoc {
	t.Helper()
	docs := map[string]k8sDoc{}
	dec := yaml.NewDecoder(bytes.NewReader(rendered))
	for {
		var d k8sDoc
		err := dec.Decode(&d)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered manifest YAML: %v\n%s", err, rendered)
		}
		if d.Kind == "" {
			continue
		}
		docs[d.Kind+"/"+d.Metadata.Name] = d
	}
	return docs
}

func TestHelmLintAndCloudNativeMultiInstanceRendering(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not installed; skipping helm lint and template execution")
	}

	if out, err := exec.Command(helmBin, "lint", "--strict", chartDir).CombinedOutput(); err != nil {
		t.Fatalf("helm lint --strict failed: %v\n%s", err, out)
	}

	// 1. Render default multi-instance StatefulSet HA posture + optional observability/networking.
	rendered, err := exec.Command(
		helmBin, "template", "hok-prod", chartDir,
		"--set", "audit.enabled=true",
		"--set", "serviceMonitor.enabled=true",
		"--set", "networkPolicy.enabled=true",
		"--set", "identity.trustedKeys.existingSecret=hok-trusted-keys",
		"--set", "schemaRegistry.url=http://schema-registry:8081",
		"--set", `specsConfigMap.files.orders\.openapi\.yaml=openapi: 3.0.3`,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, rendered)
	}

	docs := decodeDocs(t, rendered)

	wantResources := []string{
		"ConfigMap/hok-prod-http-over-kafka-specs",
		"Service/hok-prod-http-over-kafka-gateway",
		"Service/hok-prod-http-over-kafka-gateway-headless",
		"StatefulSet/hok-prod-http-over-kafka-gateway",
		"Deployment/hok-prod-http-over-kafka-bridge-orders",
		"Deployment/hok-prod-http-over-kafka-deriver-orders",
		"Deployment/hok-prod-http-over-kafka-bridge-payments",
		"Deployment/hok-prod-http-over-kafka-audit",
		"PodDisruptionBudget/hok-prod-http-over-kafka-gateway",
		"PodDisruptionBudget/hok-prod-http-over-kafka-bridge-orders",
		"PodDisruptionBudget/hok-prod-http-over-kafka-bridge-payments",
		"ServiceMonitor/hok-prod-http-over-kafka-gateway",
		"PodMonitor/hok-prod-http-over-kafka-dataplane",
		"NetworkPolicy/hok-prod-http-over-kafka-gateway",
		"NetworkPolicy/hok-prod-http-over-kafka-dataplane",
	}
	for _, want := range wantResources {
		if _, ok := docs[want]; !ok {
			t.Errorf("rendered manifests missing %s (have: %v)", want, keysOf(docs))
		}
	}
	if _, exists := docs["Deployment/hok-prod-http-over-kafka-deriver-payments"]; exists {
		t.Errorf("deriver-payments should not be rendered when deriver.enabled=false")
	}

	hasEnv := func(d k8sDoc, envName string) bool {
		for _, c := range d.Spec.Template.Spec.Containers {
			for _, e := range c.Env {
				if e.Name == envName {
					return true
				}
			}
		}
		return false
	}
	envVal := func(d k8sDoc, envName string) string {
		for _, c := range d.Spec.Template.Spec.Containers {
			for _, e := range c.Env {
				if e.Name == envName {
					return e.Value
				}
			}
		}
		return ""
	}

	// Verify multi-instance defaults: gateway StatefulSet (replicas=2, stable pod name) & bridges (replicas=2).
	gw := docs["StatefulSet/hok-prod-http-over-kafka-gateway"]
	if gw.Spec.Replicas == nil || *gw.Spec.Replicas != 2 {
		t.Errorf("gateway default replicas = %v, want 2", gw.Spec.Replicas)
	}
	if gw.Spec.ServiceName != "hok-prod-http-over-kafka-gateway-headless" {
		t.Errorf("gateway StatefulSet serviceName = %q", gw.Spec.ServiceName)
	}
	br := docs["Deployment/hok-prod-http-over-kafka-bridge-orders"]
	if br.Spec.Replicas == nil || *br.Spec.Replicas != 2 {
		t.Errorf("bridge-orders default replicas = %v, want 2", br.Spec.Replicas)
	}

	// Every runtime workload must have livenessProbe, readinessProbe, HOK_ADMIN_ADDR, and HOK_LOG_FORMAT=json.
	for _, workload := range []string{
		"StatefulSet/hok-prod-http-over-kafka-gateway",
		"Deployment/hok-prod-http-over-kafka-bridge-orders",
		"Deployment/hok-prod-http-over-kafka-deriver-orders",
		"Deployment/hok-prod-http-over-kafka-bridge-payments",
		"Deployment/hok-prod-http-over-kafka-audit",
	} {
		d := docs[workload]
		if len(d.Spec.Template.Spec.Containers) != 1 {
			t.Fatalf("%s containers = %d", workload, len(d.Spec.Template.Spec.Containers))
		}
		c := d.Spec.Template.Spec.Containers[0]
		if len(c.LivenessProbe) == 0 || len(c.ReadinessProbe) == 0 {
			t.Errorf("%s missing livenessProbe or readinessProbe", workload)
		}
		if envVal(d, "HOK_ADMIN_ADDR") != ":9080" || envVal(d, "HOK_LOG_FORMAT") != "json" {
			t.Errorf("%s missing HOK_ADMIN_ADDR=:9080 or HOK_LOG_FORMAT=json", workload)
		}
	}

	// Verify SPEC.md D10 cryptographic role isolation + peer public key trust.
	if !hasEnv(gw, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(gw, "HOK_BRIDGE_SIGNING_KEY") || !hasEnv(gw, "HOK_TRUSTED_GATEWAY_KEYS") {
		t.Errorf("gateway violates D10 signing key isolation or missing peer HOK_TRUSTED_GATEWAY_KEYS")
	}
	if !hasEnv(br, "HOK_BRIDGE_SIGNING_KEY") || hasEnv(br, "HOK_GATEWAY_SIGNING_KEY") {
		t.Errorf("bridge-orders violates D10 signing key isolation")
	}
	drv := docs["Deployment/hok-prod-http-over-kafka-deriver-orders"]
	if hasEnv(drv, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(drv, "HOK_BRIDGE_SIGNING_KEY") ||
		!hasEnv(drv, "HOK_TRUSTED_BRIDGE_KEYS") || !hasEnv(drv, "HOK_TRUSTED_GATEWAY_KEYS") {
		t.Errorf("deriver-orders violates D10 signing key isolation or missing HOK_TRUSTED_GATEWAY_KEYS")
	}
	if !hasEnv(drv, "HOK_SCHEMA_REGISTRY_URL") {
		t.Errorf("deriver-orders missing HOK_SCHEMA_REGISTRY_URL")
	}
	aud := docs["Deployment/hok-prod-http-over-kafka-audit"]
	if hasEnv(aud, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(aud, "HOK_BRIDGE_SIGNING_KEY") {
		t.Errorf("audit violates D10 signing key isolation")
	}

	// 2. Render with HPA + KEDA + disk-backed stateDir enabled.
	overrideVals := filepath.Join(t.TempDir(), "autoscale-values.yaml")
	if err := os.WriteFile(overrideVals, []byte(`
kafka:
  partitions: 8
gateway:
  autoscaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 12
    targetCPUUtilizationPercentage: 70
bridgeDefaults:
  stateDir: /var/lib/hok/state
  stateSizeLimit: 2Gi
  keda:
    enabled: true
    minReplicaCount: 2
    lagThreshold: 40
services:
  - name: orders
    upstream: "http://orders:8081"
    deriver:
      enabled: false
  - name: payments
    upstream: "http://payments:8082"
    bridge:
      stateClaimName: hok-payments-pvc
    deriver:
      enabled: false
`), 0o600); err != nil {
		t.Fatal(err)
	}
	renderedScale, err := exec.Command(
		helmBin, "template", "hok-scale", chartDir, "-f", overrideVals,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template with HPA/KEDA/stateDir failed: %v\n%s", err, renderedScale)
	}
	scaleDocs := decodeDocs(t, renderedScale)
	for _, want := range []string{
		"HorizontalPodAutoscaler/hok-scale-http-over-kafka-gateway",
		"ScaledObject/hok-scale-http-over-kafka-bridge-orders",
		"ScaledObject/hok-scale-http-over-kafka-bridge-payments",
	} {
		if _, ok := scaleDocs[want]; !ok {
			t.Errorf("autoscaling manifests missing %s (have: %v)", want, keysOf(scaleDocs))
		}
	}
	// When HPA / KEDA are active, static spec.replicas must be omitted to prevent Helm drift against autoscalers.
	if scaleDocs["StatefulSet/hok-scale-http-over-kafka-gateway"].Spec.Replicas != nil {
		t.Errorf("gateway StatefulSet should omit static spec.replicas when HPA is enabled")
	}
	if scaleDocs["Deployment/hok-scale-http-over-kafka-bridge-orders"].Spec.Replicas != nil {
		t.Errorf("bridge Deployment should omit static spec.replicas when KEDA is enabled")
	}
	// KEDA maxReplicaCount defaults to kafka.partitions (8).
	if got := scaleDocs["ScaledObject/hok-scale-http-over-kafka-bridge-orders"].Spec.MaxReplicas; got != 8 {
		t.Errorf("KEDA ScaledObject maxReplicaCount = %d, want 8 (kafka.partitions)", got)
	}
	if !bytes.Contains(renderedScale, []byte("name: HOK_STATE_DIR")) ||
		!bytes.Contains(renderedScale, []byte("mountPath: \"/var/lib/hok/state\"")) ||
		!bytes.Contains(renderedScale, []byte("sizeLimit: \"2Gi\"")) ||
		!bytes.Contains(renderedScale, []byte("claimName: \"hok-payments-pvc\"")) {
		t.Errorf("expected HOK_STATE_DIR and bridge-state volume mount in:\n%s", renderedScale)
	}
}

func keysOf[V any](m map[string]V) string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return strings.Join(ks, ", ")
}
