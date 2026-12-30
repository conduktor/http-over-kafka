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
		"values.schema.json",
		"README.md",
		"crds/bridgedservices.hok.conduktor.io.yaml",
		"templates/_helpers.tpl",
		"templates/serviceaccount.yaml",
		"templates/operator.yaml",
		"templates/gateway-deployment.yaml",
		"templates/gateway-service.yaml",
		"templates/httproute.yaml",
		"templates/ingress.yaml",
		"templates/route.yaml",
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
	for _, key := range []string{"image", "openshift", "serviceAccount", "logging", "specWatchInterval", "kafka", "identity", "gateway", "services", "audit", "serviceMonitor", "networkPolicy"} {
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
				ServiceAccountName           string         `yaml:"serviceAccountName"`
				AutomountServiceAccountToken *bool          `yaml:"automountServiceAccountToken"`
				SecurityContext              map[string]any `yaml:"securityContext"`
				Containers                   []struct {
					Name            string         `yaml:"name"`
					Image           string         `yaml:"image"`
					SecurityContext map[string]any `yaml:"securityContext"`
					LivenessProbe   map[string]any `yaml:"livenessProbe"`
					ReadinessProbe  map[string]any `yaml:"readinessProbe"`
					Env             []struct {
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
		"ServiceAccount/hok-prod-http-over-kafka-gateway",
		"ServiceAccount/hok-prod-http-over-kafka-bridge",
		"ServiceAccount/hok-prod-http-over-kafka-deriver",
		"ServiceAccount/hok-prod-http-over-kafka-audit",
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
	if got := gw.Spec.Template.Spec.Containers[0].Image; got != "ghcr.io/conduktor/http-over-kafka/gateway:0.5.0" {
		t.Errorf("gateway default image = %q, want ghcr.io/conduktor/http-over-kafka/gateway:0.5.0", got)
	}
	if gw.Spec.Template.Spec.ServiceAccountName != "hok-prod-http-over-kafka-gateway" ||
		gw.Spec.Template.Spec.AutomountServiceAccountToken == nil ||
		*gw.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Errorf("gateway ServiceAccount isolation/automount mismatch: %+v", gw.Spec.Template.Spec)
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
      allowSharedStateClaim: true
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

func TestHelmOpenShiftRestrictedV2AndRoutingAndSchemaValidation(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not installed; skipping OpenShift and schema validation tests")
	}

	// 1. OpenShift restricted-v2 profile + OpenShift Route + Gateway API HTTPRoute + Ingress + Sidecar bridge disable + per-role mTLS Secrets.
	longSA := strings.Repeat("s", 63)
	ocpVals := filepath.Join(t.TempDir(), "openshift-values.yaml")
	if err := os.WriteFile(ocpVals, []byte(`
openshift:
  enabled: true
serviceAccount:
  create: true
  perComponent: true
  name: `+longSA+`
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  runAsUser: 1234
  runAsGroup: 1234
  capabilities:
    drop: [ALL]
kafka:
  partitions: 1
  tls:
    enabled: true
    caSecretName: amq-cluster-ca
audit:
  enabled: true
  kafkaClientSecretName: hok-audit
operator:
  enabled: true
  manageStrimzi: true
  manageGatewayAPI: true
gateway:
  defaultMode: observe
  kafkaClientSecretName: hok-gateway
  pdb:
    enabled: true
    maxUnavailable: 0
  auth:
    mode: trusted-header
    trustedHeader: X-Forwarded-User
  httpRoute:
    enabled: true
    parentRefs:
      - name: openshift-default
        namespace: openshift-ingress
    hostnames:
      - orders.apps.ocp.example.com
  ingress:
    enabled: true
    className: nginx
  openshiftRoute:
    enabled: true
    host: orders.apps.ocp.example.com
    tls:
      enabled: true
      termination: edge
      insecureEdgeTerminationPolicy: Redirect
bridgeDefaults:
  keda:
    enabled: true
    cooldownPeriod: 0
serviceMonitor:
  enabled: true
  namespace: openshift-user-workload-monitoring
prometheusRule:
  enabled: true
  namespace: openshift-user-workload-monitoring
grafanaDashboard:
  enabled: true
  namespace: openshift-user-workload-monitoring
networkPolicy:
  enabled: true
services:
  - name: orders
    upstream: "http://orders:8081"
    bridge:
      enabled: true
      kafkaClientSecretName: hok-bridge-orders
    deriver:
      enabled: true
      kafkaClientSecretName: hok-deriver-orders
  - name: payments
    upstream: ""
    # Serverless / sidecar bridge runs outside central release; disable central bridge Deployment/PDB/KEDA.
    bridge:
      enabled: false
    deriver:
      enabled: true
`), 0o600); err != nil {
		t.Fatal(err)
	}

	renderedOCP, err := exec.Command(helmBin, "template", "hok-ocp", chartDir, "--namespace", "hok-ns", "-f", ocpVals).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template for OpenShift failed: %v\n%s", err, renderedOCP)
	}
	docs := decodeDocs(t, renderedOCP)

	for _, want := range []string{
		"Route/hok-ocp-http-over-kafka-gateway",
		"HTTPRoute/hok-ocp-http-over-kafka-gateway",
		"Ingress/hok-ocp-http-over-kafka-gateway",
		"Deployment/hok-ocp-http-over-kafka-bridge-orders",
		"ScaledObject/hok-ocp-http-over-kafka-bridge-orders",
		"Deployment/hok-ocp-http-over-kafka-deriver-orders",
		"Deployment/hok-ocp-http-over-kafka-deriver-payments",
		"Deployment/hok-ocp-http-over-kafka-operator",
		"Role/hok-ocp-http-over-kafka-operator",
		"RoleBinding/hok-ocp-http-over-kafka-operator",
		"PrometheusRule/hok-ocp-http-over-kafka-alerts",
		"ConfigMap/hok-ocp-http-over-kafka-grafana-dashboard",
	} {
		if _, ok := docs[want]; !ok {
			t.Errorf("OpenShift/routing render missing %s (have: %v)", want, keysOf(docs))
		}
	}
	if _, exists := docs["Deployment/hok-ocp-http-over-kafka-bridge-payments"]; exists {
		t.Errorf("central bridge-payments Deployment should be omitted when bridge.enabled=false (sidecar mode)")
	}
	if _, exists := docs["PodDisruptionBudget/hok-ocp-http-over-kafka-bridge-payments"]; exists {
		t.Errorf("central bridge-payments PDB should be omitted when bridge.enabled=false")
	}
	if _, exists := docs["ScaledObject/hok-ocp-http-over-kafka-bridge-payments"]; exists {
		t.Errorf("central bridge-payments KEDA ScaledObject should be omitted when bridge.enabled=false")
	}

	// Verify 63-char serviceAccount.name produced 4 distinct non-colliding ServiceAccounts.
	saCount := 0
	for k := range docs {
		if strings.HasPrefix(k, "ServiceAccount/") {
			saCount++
		}
	}
	if saCount != 5 {
		t.Errorf("expected 5 distinct ServiceAccounts for 63-char base name (gateway, bridge, deriver, audit, operator), got %d (%s)", saCount, keysOf(docs))
	}

	// Verify H1 (empty upstream renders "payments="), H2 (per-role Kafka TLS mounts), H10 (HOK_DEFAULT_MODE propagated),
	// zero-value preservation (maxUnavailable: 0, cooldownPeriod: 0), 1-partition KEDA min clamping, and ServiceMonitor namespaceSelector.
	if !bytes.Contains(renderedOCP, []byte(`value: "orders=http://orders:8081,payments="`)) {
		t.Errorf("expected HOK_SERVICES with trailing 'payments=' in:\n%s", renderedOCP)
	}
	for _, secretName := range []string{"amq-cluster-ca", "hok-gateway", "hok-bridge-orders", "hok-deriver-orders", "hok-audit"} {
		if !bytes.Contains(renderedOCP, []byte(`secretName: "`+secretName+`"`)) {
			t.Errorf("missing expected Kafka TLS Secret mount %q", secretName)
		}
	}
	if bytes.Count(renderedOCP, []byte("name: HOK_DEFAULT_MODE")) != 4 {
		t.Errorf("expected HOK_DEFAULT_MODE propagated to gateway + bridge-orders + 2 derivers, got %d occurrences",
			bytes.Count(renderedOCP, []byte("name: HOK_DEFAULT_MODE")))
	}
	if bytes.Count(renderedOCP, []byte("name: HOK_KAFKA_TLS_CERT_FILE")) != 4 {
		t.Errorf("expected HOK_KAFKA_TLS_CERT_FILE on gateway + bridge-orders + deriver-orders + audit, got %d",
			bytes.Count(renderedOCP, []byte("name: HOK_KAFKA_TLS_CERT_FILE")))
	}
	if !bytes.Contains(renderedOCP, []byte("maxUnavailable: 0")) || !bytes.Contains(renderedOCP, []byte("cooldownPeriod: 0")) {
		t.Errorf("explicit 0 values lost in PDB or KEDA")
	}
	if !bytes.Contains(renderedOCP, []byte("defaultBackend:")) {
		t.Errorf("expected empty-hosts Ingress to emit defaultBackend")
	}
	if !bytes.Contains(renderedOCP, []byte("hok.conduktor.io/service-role: traffic")) || !bytes.Contains(renderedOCP, []byte(`- "hok-ns"`)) {
		t.Errorf("expected ServiceMonitor service-role: traffic and namespaceSelector hok-ns")
	}
	if !bytes.Contains(renderedOCP, []byte("name: HOK_DYNAMIC_SPEC_DIR")) || !bytes.Contains(renderedOCP, []byte("name: HOK_DYNAMIC_SPECS_CONFIGMAP")) {
		t.Errorf("expected gateway HOK_DYNAMIC_SPEC_DIR and operator HOK_DYNAMIC_SPECS_CONFIGMAP when operator.enabled=true")
	}

	// Verify OpenShift restricted-v2 compliance across every workload PodSpec AND Container securityContext:
	// no runAsUser, no runAsGroup, no fsGroup, while runAsNonRoot=true remains enforced.
	for _, workload := range []string{
		"StatefulSet/hok-ocp-http-over-kafka-gateway",
		"Deployment/hok-ocp-http-over-kafka-bridge-orders",
		"Deployment/hok-ocp-http-over-kafka-deriver-orders",
		"Deployment/hok-ocp-http-over-kafka-deriver-payments",
		"Deployment/hok-ocp-http-over-kafka-audit",
		"Deployment/hok-ocp-http-over-kafka-operator",
	} {
		psc := docs[workload].Spec.Template.Spec.SecurityContext
		for _, forbidden := range []string{"runAsUser", "runAsGroup", "fsGroup"} {
			if _, present := psc[forbidden]; present {
				t.Errorf("%s podSecurityContext sets %s under openshift.enabled=true: %+v", workload, forbidden, psc)
			}
		}
		if runNonRoot, _ := psc["runAsNonRoot"].(bool); !runNonRoot {
			t.Errorf("%s podSecurityContext must keep runAsNonRoot=true under openshift.enabled=true: %+v", workload, psc)
		}
		csc := docs[workload].Spec.Template.Spec.Containers[0].SecurityContext
		for _, forbidden := range []string{"runAsUser", "runAsGroup"} {
			if _, present := csc[forbidden]; present {
				t.Errorf("%s container securityContext leaked %s under openshift.enabled=true: %+v", workload, forbidden, csc)
			}
		}
	}

	// Verify bridge-first bootstrap (gateway.replicas=0) renders cleanly and omits gateway PDB.
	renderedZeroGW, err := exec.Command(helmBin, "template", "hok-boot", chartDir, "--set", "gateway.replicas=0").CombinedOutput()
	if err != nil {
		t.Fatalf("gateway.replicas=0 failed: %v\n%s", err, renderedZeroGW)
	}
	bootDocs := decodeDocs(t, renderedZeroGW)
	if _, hasGWPDB := bootDocs["PodDisruptionBudget/hok-boot-http-over-kafka-gateway"]; hasGWPDB {
		t.Errorf("gateway PDB should be omitted when gateway.replicas=0")
	}

	// Verify Zero-Trust mTLS (gateway.tls + upstreamTLS + OpenShift reencrypt Route) and multi-namespace ClusterRole operator.
	renderedMTLS, err := exec.Command(
		helmBin, "template", "hok-zt", chartDir, "--namespace", "hok-system",
		"--set", "gateway.tls.enabled=true",
		"--set", "gateway.tls.secretName=gw-server-tls",
		"--set", "gateway.tls.clientCASecretName=gw-client-ca",
		"--set", "gateway.openshiftRoute.enabled=true",
		"--set", "gateway.openshiftRoute.tls.termination=reencrypt",
		"--set", "upstreamTLS.caSecretName=up-ca",
		"--set", "upstreamTLS.clientSecretName=up-mtls-client",
		"--set", "operator.enabled=true",
		"--set", "operator.clusterScoped=true",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("Zero-Trust mTLS + ClusterRole operator render failed: %v\n%s", err, renderedMTLS)
	}
	mtlsDocs := decodeDocs(t, renderedMTLS)
	for _, want := range []string{
		"ClusterRole/hok-zt-http-over-kafka-operator-hok-system",
		"ClusterRoleBinding/hok-zt-http-over-kafka-operator-hok-system",
		"Route/hok-zt-http-over-kafka-gateway",
	} {
		if _, ok := mtlsDocs[want]; !ok {
			t.Errorf("Zero-Trust render missing %s (have: %v)", want, keysOf(mtlsDocs))
		}
	}
	for _, snippet := range []string{
		"name: HOK_TLS_CERT_FILE",
		"name: HOK_TLS_CLIENT_CA_FILE",
		"name: HOK_UPSTREAM_TLS_CA_FILE",
		"name: HOK_UPSTREAM_TLS_CERT_FILE",
		"name: HOK_WATCH_NAMESPACES",
		"termination: reencrypt",
	} {
		if !bytes.Contains(renderedMTLS, []byte(snippet)) {
			t.Errorf("Zero-Trust render missing %q", snippet)
		}
	}

	// 2. Schema and template fail-fast checks must reject invalid values.
	for _, badOverride := range []string{
		"gateway.kind=DaemonSet",
		"kafka.partitions=0",
		"gateway.auth.mode=kerberos",
		"gateway.auth.mode=trusted-header",
		"gateway.openshiftRoute.enabled=true,gateway.openshiftRoute.tls.termination=passthrough",
		"gateway.autoscaling.enabled=true,gateway.autoscaling.minReplicas=9,gateway.autoscaling.maxReplicas=2",
		"services[0].name=9invalid",
		"services[0].name=orders,services[0].upstream=,services[0].bridge.enabled=true",
		"services[0].name=orders,services[0].upstream=http://orders:8081,services[0].bridge.stateDir=/state,services[0].bridge.stateClaimName=pvc1",
		"kafka.extraEnv[0]=broken",
	} {
		if out, err := exec.Command(helmBin, "template", "hok-bad", chartDir, "--set", badOverride).CombinedOutput(); err == nil {
			t.Errorf("expected chart to reject %s, but helm template succeeded:\n%s", badOverride, out)
		}
	}
}

func keysOf[V any](m map[string]V) string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	return strings.Join(ks, ", ")
}
