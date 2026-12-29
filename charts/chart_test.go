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

	// Validate Chart.yaml and values.yaml as strict YAML mappings.
	var chartMeta struct {
		APIVersion string `yaml:"apiVersion"`
		Name       string `yaml:"name"`
		Version    string `yaml:"version"`
		AppVersion string `yaml:"appVersion"`
	}
	rawChart, err := os.ReadFile(filepath.Join(chartDir, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(rawChart, &chartMeta); err != nil {
		t.Fatalf("Chart.yaml invalid YAML: %v", err)
	}
	if chartMeta.APIVersion != "v2" || chartMeta.Name != "http-over-kafka" || chartMeta.Version == "" {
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
	for _, key := range []string{"image", "kafka", "identity", "gateway", "services", "audit", "serviceMonitor"} {
		if _, ok := values[key]; !ok {
			t.Errorf("values.yaml missing top-level section %q", key)
		}
	}
}

func TestHelmLintAndTemplateRendering(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not installed; skipping helm lint and template execution")
	}

	if out, err := exec.Command(helmBin, "lint", chartDir).CombinedOutput(); err != nil {
		t.Fatalf("helm lint failed: %v\n%s", err, out)
	}

	// Render with all optional features enabled (audit, serviceMonitor, schemaRegistry, inline spec).
	rendered, err := exec.Command(
		helmBin, "template", "hok-prod", chartDir,
		"--set", "audit.enabled=true",
		"--set", "serviceMonitor.enabled=true",
		"--set", "schemaRegistry.url=http://schema-registry:8081",
		"--set", `specsConfigMap.files.orders\.openapi\.yaml=openapi: 3.0.3`,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, rendered)
	}

	type k8sDoc struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string `yaml:"kind"`
		Metadata   struct {
			Name string `yaml:"name"`
		} `yaml:"metadata"`
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Name string `yaml:"name"`
						Env  []struct {
							Name string `yaml:"name"`
						} `yaml:"env"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}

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

	wantResources := []string{
		"ConfigMap/hok-prod-http-over-kafka-specs",
		"Service/hok-prod-http-over-kafka-gateway",
		"Deployment/hok-prod-http-over-kafka-gateway",
		"Deployment/hok-prod-http-over-kafka-bridge-orders",
		"Deployment/hok-prod-http-over-kafka-deriver-orders",
		"Deployment/hok-prod-http-over-kafka-bridge-payments",
		"Deployment/hok-prod-http-over-kafka-audit",
		"ServiceMonitor/hok-prod-http-over-kafka-gateway",
	}
	for _, want := range wantResources {
		if _, ok := docs[want]; !ok {
			t.Errorf("rendered manifests missing %s (have: %v)", want, keysOf(docs))
		}
	}
	// payments has deriver.enabled=false by default.
	if _, exists := docs["Deployment/hok-prod-http-over-kafka-deriver-payments"]; exists {
		t.Errorf("deriver-payments should not be rendered when deriver.enabled=false")
	}

	// Verify SPEC.md D10 cryptographic role isolation across rendered Deployments.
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

	gw := docs["Deployment/hok-prod-http-over-kafka-gateway"]
	if !hasEnv(gw, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(gw, "HOK_BRIDGE_SIGNING_KEY") {
		t.Errorf("gateway violates D10 signing key isolation")
	}

	br := docs["Deployment/hok-prod-http-over-kafka-bridge-orders"]
	if !hasEnv(br, "HOK_BRIDGE_SIGNING_KEY") || hasEnv(br, "HOK_GATEWAY_SIGNING_KEY") {
		t.Errorf("bridge-orders violates D10 signing key isolation")
	}

	drv := docs["Deployment/hok-prod-http-over-kafka-deriver-orders"]
	if hasEnv(drv, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(drv, "HOK_BRIDGE_SIGNING_KEY") || !hasEnv(drv, "HOK_TRUSTED_BRIDGE_KEYS") {
		t.Errorf("deriver-orders violates D10 signing key isolation")
	}
	if !hasEnv(drv, "HOK_SCHEMA_REGISTRY_URL") {
		t.Errorf("deriver-orders missing HOK_SCHEMA_REGISTRY_URL when schemaRegistry.url is set")
	}

	aud := docs["Deployment/hok-prod-http-over-kafka-audit"]
	if hasEnv(aud, "HOK_GATEWAY_SIGNING_KEY") || hasEnv(aud, "HOK_BRIDGE_SIGNING_KEY") {
		t.Errorf("audit violates D10 signing key isolation")
	}
	if hasEnv(br, "HOK_STATE_DIR") {
		t.Errorf("bridge-orders should not set HOK_STATE_DIR when stateDir is empty")
	}

	// Render with bridge disk-backed stateDir enabled (emptyDir + PVC override).
	overrideVals := filepath.Join(t.TempDir(), "disk-values.yaml")
	if err := os.WriteFile(overrideVals, []byte(`
bridgeDefaults:
  stateDir: /var/lib/hok/state
  stateSizeLimit: 2Gi
services:
  - name: orders
    upstream: "http://orders:8081"
    bridge:
      replicas: 1
    deriver:
      enabled: false
  - name: payments
    upstream: "http://payments:8082"
    bridge:
      replicas: 1
      stateClaimName: hok-payments-pvc
    deriver:
      enabled: false
`), 0o600); err != nil {
		t.Fatal(err)
	}
	renderedDisk, err := exec.Command(
		helmBin, "template", "hok-disk", chartDir, "-f", overrideVals,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template with stateDir failed: %v\n%s", err, renderedDisk)
	}
	if !bytes.Contains(renderedDisk, []byte("name: HOK_STATE_DIR")) ||
		!bytes.Contains(renderedDisk, []byte("mountPath: \"/var/lib/hok/state\"")) ||
		!bytes.Contains(renderedDisk, []byte("sizeLimit: \"2Gi\"")) ||
		!bytes.Contains(renderedDisk, []byte("claimName: \"hok-payments-pvc\"")) {
		t.Errorf("expected HOK_STATE_DIR and bridge-state volume mount in:\n%s", renderedDisk)
	}
}

func keysOf[V any](m map[string]V) string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return strings.Join(ks, ", ")
}
