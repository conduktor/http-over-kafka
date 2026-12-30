package operator

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	//nolint:gosec // G101: standard Kubernetes projected ServiceAccount file mount path, not a credential.
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	inClusterNSPath    = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// KubeConfig configures the pure-Go Kubernetes REST & Server-Side Apply client.
type KubeConfig struct {
	BaseURL    string
	Token      string
	TokenFile  string
	CAFile     string
	HTTPClient *http.Client
}

// KubeClient talks directly to the Kubernetes API Server using Server-Side Apply.
type KubeClient struct {
	baseURL   string
	token     string
	tokenFile string
	http      *http.Client
}

// InClusterNamespace returns the pod's mounted ServiceAccount namespace, or "default".
func InClusterNamespace() string {
	if raw, err := os.ReadFile(inClusterNSPath); err == nil {
		if ns := strings.TrimSpace(string(raw)); ns != "" {
			return ns
		}
	}
	return "default"
}

// NewKubeClient constructs a Kubernetes REST client from explicit config or in-cluster ServiceAccount files.
func NewKubeClient(cfg KubeConfig) (*KubeClient, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
		port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
		if host == "" || port == "" {
			return nil, errors.New("operator: KUBERNETES_SERVICE_HOST/PORT not set and BaseURL is empty")
		}
		baseURL = "https://" + net.JoinHostPort(host, port)
	}
	if _, err := url.Parse(baseURL); err != nil {
		return nil, fmt.Errorf("operator: invalid kubernetes api url %q: %w", baseURL, err)
	}

	tokenFile := strings.TrimSpace(cfg.TokenFile)
	if cfg.Token == "" && tokenFile == "" {
		if _, err := os.Stat(inClusterTokenPath); err == nil {
			tokenFile = inClusterTokenPath
		}
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		caFile := strings.TrimSpace(cfg.CAFile)
		if caFile == "" {
			if _, err := os.Stat(inClusterCAPath); err == nil {
				caFile = inClusterCAPath
			}
		}
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caFile != "" {
			pemBytes, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("operator: read kubernetes CA %s: %w", caFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("operator: no valid PEM certificates in %s", caFile)
			}
			tlsCfg.RootCAs = pool
		}
		httpClient = &http.Client{
			Timeout: 20 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig:     tlsCfg,
				MaxIdleConns:        16,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 10 * time.Second,
			},
		}
	}

	return &KubeClient{
		baseURL:   baseURL,
		token:     strings.TrimSpace(cfg.Token),
		tokenFile: tokenFile,
		http:      httpClient,
	}, nil
}

func (c *KubeClient) bearerToken() (string, error) {
	if c.token != "" {
		return c.token, nil
	}
	if c.tokenFile == "" {
		return "", nil
	}
	// Re-read projected ServiceAccount token dynamically so rotated tokens work without pod restart.
	raw, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("read serviceaccount token: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

func (c *KubeClient) do(ctx context.Context, method, apiPath, contentType string, body []byte) (int, []byte, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+apiPath, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	tok, err := c.bearerToken()
	if err != nil {
		return 0, nil, err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// ListBridgedServices lists all BridgedService custom resources in namespace.
func (c *KubeClient) ListBridgedServices(ctx context.Context, namespace string) ([]BridgedService, error) {
	p := "/apis/" + Group + "/" + Version + "/namespaces/" + url.PathEscape(namespace) + "/" + Resource
	code, data, err := c.do(ctx, http.MethodGet, p, "", nil)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, fmt.Errorf("list bridgedservices (%d): %s", code, truncateMsg(data))
	}
	var list BridgedServiceList
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("decode bridgedservice list: %w", err)
	}
	return list.Items, nil
}

// ListAllBridgedServices lists BridgedService custom resources across all namespaces
// in the cluster (requires ClusterRole get/list on bridgedservices).
func (c *KubeClient) ListAllBridgedServices(ctx context.Context) ([]BridgedService, error) {
	p := "/apis/" + Group + "/" + Version + "/" + Resource
	code, data, err := c.do(ctx, http.MethodGet, p, "", nil)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, fmt.Errorf("list cluster bridgedservices (%d): %s", code, truncateMsg(data))
	}
	var list BridgedServiceList
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("decode cluster bridgedservice list: %w", err)
	}
	return list.Items, nil
}

// ListBridgedServicesAcross lists BridgedServices across watchNamespaces
// ("*" for cluster-wide, explicit namespace list, or [defaultNS] when empty).
func (c *KubeClient) ListBridgedServicesAcross(ctx context.Context, defaultNS string, watchNamespaces []string) ([]BridgedService, error) {
	var cleaned []string
	seen := map[string]bool{}
	for _, raw := range watchNamespaces {
		ns := strings.TrimSpace(raw)
		if ns == "" {
			continue
		}
		if ns == "*" {
			return c.ListAllBridgedServices(ctx)
		}
		if !seen[ns] {
			seen[ns] = true
			cleaned = append(cleaned, ns)
		}
	}
	if len(cleaned) == 0 {
		return c.ListBridgedServices(ctx, defaultNS)
	}
	if len(cleaned) == 1 {
		return c.ListBridgedServices(ctx, cleaned[0])
	}
	var out []BridgedService
	for _, ns := range cleaned {
		items, err := c.ListBridgedServices(ctx, ns)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
	}
	return out, nil
}

// GetConfigMapData fetches the `.data` map of a Kubernetes ConfigMap.
func (c *KubeClient) GetConfigMapData(ctx context.Context, namespace, name string) (map[string]string, error) {
	data, found, err := c.GetConfigMapDataIfExists(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("get configmap %s/%s (404): not found", namespace, name)
	}
	return data, nil
}

// GetConfigMapDataIfExists fetches the `.data` map of a ConfigMap, returning found=false on 404.
func (c *KubeClient) GetConfigMapDataIfExists(ctx context.Context, namespace, name string) (map[string]string, bool, error) {
	p := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/configmaps/" + url.PathEscape(name)
	code, data, err := c.do(ctx, http.MethodGet, p, "", nil)
	if err != nil {
		return nil, false, err
	}
	if code == http.StatusNotFound {
		return nil, false, nil
	}
	if code < 200 || code >= 300 {
		return nil, false, fmt.Errorf("get configmap %s/%s (%d): %s", namespace, name, code, truncateMsg(data))
	}
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(data, &cm); err != nil {
		return nil, false, fmt.Errorf("decode configmap %s/%s: %w", namespace, name, err)
	}
	return cm.Data, true, nil
}

// CleanupOwnedExcept lists resources under collectionAPIPath carrying
// app.kubernetes.io/managed-by=hok-operator and hok.conduktor.io/cr-uid=<crUID>,
// deleting any owned resource whose metadata.name is not in keepNames.
// Because selection is strictly scoped to operator + CR UID labels, Helm-managed
// or sibling-CR workloads are never touched.
func (c *KubeClient) CleanupOwnedExcept(ctx context.Context, collectionAPIPath, crUID string, keepNames map[string]bool) error {
	if strings.TrimSpace(crUID) == "" {
		return nil
	}
	sel := "app.kubernetes.io/managed-by=" + FieldManager + "," + LabelCRUID + "=" + crUID
	code, data, err := c.do(ctx, http.MethodGet, collectionAPIPath+"?labelSelector="+url.QueryEscape(sel), "", nil)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		return nil
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("list owned %s (%d): %s", collectionAPIPath, code, truncateMsg(data))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal(data, &list); err != nil {
		return fmt.Errorf("decode list %s: %w", collectionAPIPath, err)
	}
	for _, item := range list.Items {
		name := strings.TrimSpace(item.Metadata.Name)
		if name == "" || keepNames[name] {
			continue
		}
		// Defense in depth: verify labels locally even if a test server ignored query parameters.
		if item.Metadata.Labels["app.kubernetes.io/managed-by"] != FieldManager ||
			item.Metadata.Labels[LabelCRUID] != crUID {
			continue
		}
		if err := c.DeleteIfExists(ctx, collectionAPIPath+"/"+url.PathEscape(name)); err != nil {
			return err
		}
	}
	return nil
}

// CleanupOrphanedCrossNamespaceResources garbage-collects operator-managed
// child resources in the platform namespace that were projected from a remote
// namespace BridgedService CR (marked hok.conduktor.io/cross-namespace=true)
// whose CR UID is no longer present in activeCRUIDs.
func (c *KubeClient) CleanupOrphanedCrossNamespaceResources(ctx context.Context, collectionAPIPath string, activeCRUIDs map[string]bool) error {
	sel := "app.kubernetes.io/managed-by=" + FieldManager + ",hok.conduktor.io/cross-namespace=true"
	code, data, err := c.do(ctx, http.MethodGet, collectionAPIPath+"?labelSelector="+url.QueryEscape(sel), "", nil)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		return nil
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("list cross-namespace resources %s (%d): %s", collectionAPIPath, code, truncateMsg(data))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal(data, &list); err != nil {
		return fmt.Errorf("decode cross-namespace list %s: %w", collectionAPIPath, err)
	}
	for _, item := range list.Items {
		name := strings.TrimSpace(item.Metadata.Name)
		uid := strings.TrimSpace(item.Metadata.Labels[LabelCRUID])
		if name == "" || uid == "" || activeCRUIDs[uid] {
			continue
		}
		if item.Metadata.Labels["app.kubernetes.io/managed-by"] != FieldManager ||
			item.Metadata.Labels["hok.conduktor.io/cross-namespace"] != "true" {
			continue
		}
		if err := c.DeleteIfExists(ctx, collectionAPIPath+"/"+url.PathEscape(name)); err != nil {
			return err
		}
	}
	return nil
}

// Apply performs an idempotent Kubernetes Server-Side Apply PATCH with force=true.
func (c *KubeClient) Apply(ctx context.Context, apiPath string, manifest any) error {
	payload, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("marshal apply manifest: %w", err)
	}
	q := "?fieldManager=" + url.QueryEscape(FieldManager) + "&force=true"
	code, data, err := c.do(ctx, http.MethodPatch, apiPath+q, "application/apply-patch+yaml", payload)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("server-side apply %s (%d): %s", apiPath, code, truncateMsg(data))
	}
	return nil
}

// DeleteIfExists deletes an obsolete child resource, ignoring 404 NotFound.
func (c *KubeClient) DeleteIfExists(ctx context.Context, apiPath string) error {
	code, data, err := c.do(ctx, http.MethodDelete, apiPath, "", nil)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound || (code >= 200 && code < 300) {
		return nil
	}
	return fmt.Errorf("delete %s (%d): %s", apiPath, code, truncateMsg(data))
}

// ApplyStatus updates BridgedService/status via Server-Side Apply.
func (c *KubeClient) ApplyStatus(ctx context.Context, namespace, name string, st BridgedServiceStatus) error {
	patch := map[string]any{
		"apiVersion": APIVersion,
		"kind":       Kind,
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
		},
		"status": st,
	}
	p := "/apis/" + Group + "/" + Version + "/namespaces/" + url.PathEscape(namespace) + "/" + Resource + "/" + url.PathEscape(name) + "/status"
	return c.Apply(ctx, p, patch)
}

func truncateMsg(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 280 {
		return s[:280] + "..."
	}
	return s
}
