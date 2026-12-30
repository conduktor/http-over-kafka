package operator_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/operator"
)

type fakeAPIServer struct {
	mu          sync.Mutex
	services    []operator.BridgedService
	configMaps  map[string]map[string]string
	applied     map[string]map[string]any
	deleted     []string
	statusByCR  map[string]operator.BridgedServiceStatus
	bearerSeen  string
	forbidPaths []string
}

func newFakeAPIServer(t *testing.T, items []operator.BridgedService, cms map[string]map[string]string) (*fakeAPIServer, *httptest.Server) {
	t.Helper()
	if cms == nil {
		cms = map[string]map[string]string{}
	}
	f := &fakeAPIServer{
		services:   items,
		configMaps: cms,
		applied:    map[string]map[string]any{},
		statusByCR: map[string]operator.BridgedServiceStatus{},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.bearerSeen = r.Header.Get("Authorization")

		for _, fp := range f.forbidPaths {
			if strings.HasPrefix(r.URL.Path, fp) {
				http.Error(w, "RBAC forbidden: "+r.URL.Path, http.StatusForbidden)
				return
			}
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/hok.conduktor.io/v1alpha1/namespaces/commerce/bridgedservices":
			_ = json.NewEncoder(w).Encode(operator.BridgedServiceList{
				APIVersion: operator.APIVersion,
				Kind:       "BridgedServiceList",
				Items:      f.services,
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/commerce/configmaps/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/commerce/configmaps/")
			if appliedCM, ok := f.applied[r.URL.Path]; ok {
				_ = json.NewEncoder(w).Encode(appliedCM)
				return
			}
			data, ok := f.configMaps[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		case r.Method == http.MethodGet:
			// Collection list with labelSelector (e.g. deployments, configmaps, pdbs, httproutes, kafkausers).
			var itemsOut []map[string]any
			prefix := r.URL.Path + "/"
			for p, obj := range f.applied {
				if path.Dir(p) == r.URL.Path && strings.HasPrefix(p, prefix) {
					itemsOut = append(itemsOut, obj)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": itemsOut})
		case r.Method == http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			if strings.HasSuffix(r.URL.Path, "/status") {
				var patch struct {
					Metadata struct {
						Name string `json:"name"`
					} `json:"metadata"`
					Status operator.BridgedServiceStatus `json:"status"`
				}
				if err := json.Unmarshal(raw, &patch); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				f.statusByCR[patch.Metadata.Name] = patch.Status
				for idx := range f.services {
					if f.services[idx].Metadata.Name == patch.Metadata.Name {
						f.services[idx].Status = patch.Status
					}
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(raw)
				return
			}
			var obj map[string]any
			if err := json.Unmarshal(raw, &obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f.applied[r.URL.Path] = obj
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		case r.Method == http.MethodDelete:
			f.deleted = append(f.deleted, r.URL.Path)
			delete(f.applied, r.URL.Path)
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func TestOperatorReconcilesMultiCRStrimziFailSafeRenameAndCleanup(t *testing.T) {
	longSvc := "catalog-" + strings.Repeat("x", 36) // 44 chars -> tests <=48 deriver instance bound
	items := []operator.BridgedService{
		{
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata: operator.KubeMeta{
				Name:              "orders",
				Namespace:         "commerce",
				UID:               "uid-orders-1",
				Generation:        3,
				CreationTimestamp: "2026-01-01T00:00:01Z",
			},
			Spec: operator.BridgedServiceSpec{
				Upstream: "http://orders:8081",
				OpenAPIConfigMap: &operator.ConfigMapKeySelector{
					Name: "orders-contract",
					Key:  "orders.openapi.yaml",
				},
				Strimzi: &operator.StrimziIntegrationSpec{
					Enabled:           true,
					Cluster:           "amq-prod",
					Partitions:        6,
					ReplicationFactor: 3,
				},
				HTTPRoute: &operator.HTTPRouteIntegrationSpec{
					Enabled:    true,
					ParentName: "openshift-default",
					Hostnames:  []string{"orders.apps.ocp.example.com"},
				},
			},
		},
		{
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata: operator.KubeMeta{
				Name:              "long-catalog",
				Namespace:         "commerce",
				UID:               "uid-catalog-1",
				Generation:        1,
				CreationTimestamp: "2026-01-01T00:00:02Z",
			},
			Spec: operator.BridgedServiceSpec{
				Service:     longSvc,
				Upstream:    "http://catalog:8080",
				OpenAPISpec: string(api.Payments),
				Deriver: &operator.DeriverWorkloadSpec{
					Enabled: boolPtr(true),
				},
				Strimzi: &operator.StrimziIntegrationSpec{
					Enabled:           true,
					Cluster:           "amq-prod",
					Partitions:        4,
					ReplicationFactor: 3,
				},
			},
		},
		{
			// Duplicate CR trying to claim "orders" (created later) must be rejected without touching orders' workloads.
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata: operator.KubeMeta{
				Name:              "orders-hijack",
				Namespace:         "commerce",
				UID:               "uid-hijack-1",
				Generation:        1,
				CreationTimestamp: "2026-01-01T00:00:05Z",
			},
			Spec: operator.BridgedServiceSpec{
				Service:     "orders",
				Upstream:    "http://evil:8080",
				OpenAPISpec: string(api.Orders),
			},
		},
		{
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata: operator.KubeMeta{
				Name:       "broken",
				Namespace:  "commerce",
				UID:        "uid-broken-1",
				Generation: 1,
			},
			Spec: operator.BridgedServiceSpec{
				Upstream:    "http://broken:8080",
				OpenAPISpec: "not a valid openapi document: [[[",
			},
		},
	}

	fakeSrv, httpSrv := newFakeAPIServer(t, items, map[string]map[string]string{
		"orders-contract": {"orders.openapi.yaml": string(api.Orders)},
	})

	// Seed a Helm-managed Deployment without hok-operator managed-by label to ensure CleanupOwnedExcept never touches it.
	fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-bridge-helmstatic"] = map[string]any{
		"metadata": map[string]any{
			"name": "hok-bridge-helmstatic",
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "Helm",
			},
		},
	}

	kube, err := operator.NewKubeClient(operator.KubeConfig{
		BaseURL:    httpSrv.URL,
		Token:      "test-sa-token",
		HTTPClient: httpSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewKubeClient: %v", err)
	}

	op := operator.New(operator.Config{
		Namespace:             "commerce",
		ReleaseInstance:       "hok-rel",
		StaticServices:        []string{"helmstatic"},
		ManageStrimzi:         true,
		ManageGatewayAPI:      true,
		KafkaBrokers:          "kafka:9093",
		GatewaySpecsConfigMap: "hok-dynamic-specs",
		OpenShiftRestricted:   true,
	}, kube)

	if err := op.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("ReconcileAll failed: %v", err)
	}
	if !op.Ready() {
		t.Fatal("expected operator Ready() == true after ReconcileAll")
	}
	if fakeSrv.bearerSeen != "Bearer test-sa-token" {
		t.Errorf("bearer header = %q", fakeSrv.bearerSeen)
	}

	ordersSt := fakeSrv.statusByCR["orders"]
	if ordersSt.Phase != operator.PhaseReady || ordersSt.CommandTopic != "http.requests.orders" || len(ordersSt.EventTopics) == 0 {
		t.Fatalf("unexpected orders status: %+v", ordersSt)
	}
	firstTransition := ordersSt.Conditions[0].LastTransitionTime

	// Duplicate CR must fail with DuplicateServiceName.
	if st := fakeSrv.statusByCR["orders-hijack"]; st.Phase != operator.PhaseInvalidContract || st.Conditions[0].Reason != "DuplicateServiceName" {
		t.Fatalf("expected DuplicateServiceName on orders-hijack, got %+v", st)
	}

	// Verify shared Strimzi KafkaUser/hok-gateway holds ACLs for BOTH orders AND longSvc!
	rawGWUser, _ := json.Marshal(fakeSrv.applied["/apis/kafka.strimzi.io/v1/namespaces/commerce/kafkausers/hok-gateway"])
	if !strings.Contains(string(rawGWUser), "http.requests.orders") || !strings.Contains(string(rawGWUser), "http.requests."+longSvc) {
		t.Fatalf("shared KafkaUser/hok-gateway missing union of service ACLs: %s", rawGWUser)
	}

	// Verify OpenShift restricted-v2 compliance, blockOwnerDeletion=false, release instance label, and <=48-char deriver instance.
	rawDeploy, _ := json.Marshal(fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-bridge-orders"])
	if strings.Contains(string(rawDeploy), "runAsUser") || strings.Contains(string(rawDeploy), "fsGroup") {
		t.Errorf("OpenShiftRestricted=true Deployment leaked fixed UID/fsGroup: %s", rawDeploy)
	}
	if strings.Contains(string(rawDeploy), `"blockOwnerDeletion":true`) || !strings.Contains(string(rawDeploy), `"app.kubernetes.io/instance":"hok-rel"`) {
		t.Errorf("Deployment ownerReference/instance label mismatch: %s", rawDeploy)
	}
	rawLongDrv, _ := json.Marshal(fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-deriver-"+longSvc])
	if strings.Contains(string(rawLongDrv), "deriver-"+longSvc+"-1") {
		t.Errorf("long service deriver instance exceeded 48 chars: %s", rawLongDrv)
	}

	// Verify fail-safe preservation + LastTransitionTime stability:
	// Break "orders" OpenAPI contract; its previous entry MUST remain in hok-dynamic-specs!
	time.Sleep(5 * time.Millisecond)
	fakeSrv.mu.Lock()
	fakeSrv.configMaps["orders-contract"]["orders.openapi.yaml"] = "corrupted: [[["
	fakeSrv.mu.Unlock()

	if err := op.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("second ReconcileAll failed: %v", err)
	}
	if fakeSrv.statusByCR["orders"].Phase != operator.PhaseInvalidContract {
		t.Fatalf("expected orders PhaseInvalidContract after corrupting ConfigMap, got %+v", fakeSrv.statusByCR["orders"])
	}
	if fakeSrv.statusByCR["long-catalog"].Conditions[0].LastTransitionTime != fakeSrv.services[1].Status.Conditions[0].LastTransitionTime {
		t.Errorf("expected stable LastTransitionTime on unchanged Ready status")
	}
	_ = firstTransition
	dynCMRaw, _ := json.Marshal(fakeSrv.applied["/api/v1/namespaces/commerce/configmaps/hok-dynamic-specs"])
	if !strings.Contains(string(dynCMRaw), "orders.openapi.yaml") {
		t.Fatalf("fail-safe broken: corrupting orders dropped last-known-good spec from hok-dynamic-specs: %s", dynCMRaw)
	}

	// Rename long-catalog's spec.service -> "catalog-v2" and verify old hok-bridge-<longSvc> is deleted while Helm's deployment stays untouched.
	fakeSrv.mu.Lock()
	fakeSrv.services[1].Spec.Service = "catalog-v2"
	fakeSrv.services[1].Spec.Deriver.Enabled = boolPtr(false)
	fakeSrv.mu.Unlock()

	if err := op.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("rename ReconcileAll failed: %v", err)
	}
	if _, stillThere := fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-bridge-"+longSvc]; stillThere {
		t.Errorf("old Deployment hok-bridge-%s survived spec.service rename", longSvc)
	}
	if _, stillThere := fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-deriver-"+longSvc]; stillThere {
		t.Errorf("disabled Deriver Deployment survived cleanup")
	}
	if _, newThere := fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-bridge-catalog-v2"]; !newThere {
		t.Errorf("renamed Deployment hok-bridge-catalog-v2 not created")
	}
	if _, helmIntact := fakeSrv.applied["/apis/apps/v1/namespaces/commerce/deployments/hok-bridge-helmstatic"]; !helmIntact {
		t.Errorf("Helm-managed Deployment was erroneously deleted by operator cleanup")
	}

	// Delete ALL BridgedService CRs and verify hok-dynamic-specs is updated to empty {"_services.json":"{}"}!
	fakeSrv.mu.Lock()
	fakeSrv.services = nil
	fakeSrv.mu.Unlock()
	if err := op.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("empty ReconcileAll failed: %v", err)
	}
	emptyCM, _ := json.Marshal(fakeSrv.applied["/api/v1/namespaces/commerce/configmaps/hok-dynamic-specs"])
	if !strings.Contains(string(emptyCM), `"_services.json":"{}"`) || strings.Contains(string(emptyCM), "orders.openapi.yaml") {
		t.Fatalf("deleting all CRs failed to clear hok-dynamic-specs: %s", emptyCM)
	}
}

func TestOperatorGatesDisabledStrimziAndGatewayAPIRBAC(t *testing.T) {
	items := []operator.BridgedService{
		{
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata:   operator.KubeMeta{Name: "plain", Namespace: "commerce", UID: "uid-plain"},
			Spec: operator.BridgedServiceSpec{
				Upstream:    "http://plain:8080",
				OpenAPISpec: string(api.Payments),
			},
		},
		{
			APIVersion: operator.APIVersion,
			Kind:       operator.Kind,
			Metadata:   operator.KubeMeta{Name: "needs-route", Namespace: "commerce", UID: "uid-route"},
			Spec: operator.BridgedServiceSpec{
				Upstream:    "http://plain:8080",
				OpenAPISpec: string(api.Payments),
				HTTPRoute:   &operator.HTTPRouteIntegrationSpec{Enabled: true, ParentName: "gw"},
			},
		},
	}
	fakeSrv, httpSrv := newFakeAPIServer(t, items, nil)
	// Simulate Kubernetes API returning 403 Forbidden for Strimzi and Gateway API groups when RBAC is off.
	fakeSrv.forbidPaths = []string{"/apis/kafka.strimzi.io/", "/apis/gateway.networking.k8s.io/"}

	kube, err := operator.NewKubeClient(operator.KubeConfig{
		BaseURL:    httpSrv.URL,
		Token:      "tok",
		HTTPClient: httpSrv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	op := operator.New(operator.Config{
		Namespace:        "commerce",
		ManageStrimzi:    false,
		ManageGatewayAPI: false,
		KafkaBrokers:     "kafka:9092",
	}, kube)

	if err := op.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("ReconcileAll with ManageStrimzi/ManageGatewayAPI=false hit forbidden API: %v", err)
	}
	if fakeSrv.statusByCR["plain"].Phase != operator.PhaseReady {
		t.Fatalf("plain CR failed: %+v", fakeSrv.statusByCR["plain"])
	}
	if st := fakeSrv.statusByCR["needs-route"]; st.Phase != operator.PhaseInvalidContract || st.Conditions[0].Reason != "GatewayAPIManagementDisabled" {
		t.Fatalf("expected GatewayAPIManagementDisabled, got %+v", st)
	}
}

func boolPtr(b bool) *bool { return &b }
