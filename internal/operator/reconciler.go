package operator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/gatewayapi"
	"github.com/conduktor/http-over-kafka/internal/strimzi"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

var (
	reconcilesTotal = telemetry.RegisterCounter(
		"hok_operator_reconciles_total",
		"Total BridgedService reconciliation passes by result.",
	)
	managedServicesGauge = telemetry.RegisterGauge(
		"hok_operator_bridged_services",
		"Number of BridgedService custom resources observed in the watched namespace.",
	)
)

// Config configures the BridgedService Kubernetes/OpenShift operator.
type Config struct {
	Namespace                    string
	WatchNamespaces              []string
	ReleaseInstance              string
	StaticServices               []string
	ManageStrimzi                bool
	ManageGatewayAPI             bool
	KafkaBrokers                 string
	KafkaPartitions              int
	BridgeImage                  string
	DeriverImage                 string
	BridgeSigningSecret          string
	BridgeSigningSecretKey       string
	TrustedKeysSecret            string
	TrustedGatewayPublicKeys     string
	TrustedBridgePublicKeys      string
	UpstreamCredentialsSecret    string
	UpstreamCredentialsSecretKey string
	GatewayService               string
	GatewayPort                  int
	GatewaySpecsConfigMap        string
	BridgeServiceAccount         string
	DeriverServiceAccount        string
	KafkaTLSEnabled              bool
	KafkaCASecretName            string
	KafkaCACertKey               string
	KafkaClientSecretName        string
	KafkaClientCertKey           string
	KafkaClientKeyKey            string
	KafkaExtraEnv                []map[string]any
	KafkaExtraEnvFrom            []map[string]any
	OpenShiftRestricted          bool
	LogFormat                    string
	LogLevel                     string
	SpecWatchInterval            string
	ReconcileInterval            time.Duration
	EnsureCommandTopic           func(ctx context.Context, service string, partitions int) error
	Logger                       *slog.Logger
}

func (c Config) withDefaults() Config {
	if strings.TrimSpace(c.Namespace) == "" {
		c.Namespace = InClusterNamespace()
	}
	if c.KafkaPartitions <= 0 {
		c.KafkaPartitions = 6
	}
	if strings.TrimSpace(c.BridgeImage) == "" {
		c.BridgeImage = "ghcr.io/conduktor/http-over-kafka/bridge:0.4.0"
	}
	if strings.TrimSpace(c.DeriverImage) == "" {
		c.DeriverImage = "ghcr.io/conduktor/http-over-kafka/deriver:0.4.0"
	}
	if strings.TrimSpace(c.BridgeSigningSecret) == "" {
		c.BridgeSigningSecret = "hok-bridge-signing"
	}
	if strings.TrimSpace(c.BridgeSigningSecretKey) == "" {
		c.BridgeSigningSecretKey = "HOK_BRIDGE_SIGNING_KEY"
	}
	if strings.TrimSpace(c.TrustedKeysSecret) == "" &&
		strings.TrimSpace(c.TrustedGatewayPublicKeys) == "" &&
		strings.TrimSpace(c.TrustedBridgePublicKeys) == "" {
		c.TrustedKeysSecret = "hok-trusted-keys"
	}
	if strings.TrimSpace(c.UpstreamCredentialsSecretKey) == "" {
		c.UpstreamCredentialsSecretKey = "HOK_UPSTREAM_CREDENTIALS"
	}
	if strings.TrimSpace(c.GatewayService) == "" {
		c.GatewayService = "hok-http-over-kafka-gateway"
	}
	if c.GatewayPort <= 0 {
		c.GatewayPort = 8080
	}
	if strings.TrimSpace(c.KafkaCACertKey) == "" {
		c.KafkaCACertKey = "ca.crt"
	}
	if strings.TrimSpace(c.KafkaClientCertKey) == "" {
		c.KafkaClientCertKey = "user.crt"
	}
	if strings.TrimSpace(c.KafkaClientKeyKey) == "" {
		c.KafkaClientKeyKey = "user.key"
	}
	if strings.TrimSpace(c.LogFormat) == "" {
		c.LogFormat = "json"
	}
	if strings.TrimSpace(c.LogLevel) == "" {
		c.LogLevel = "info"
	}
	if strings.TrimSpace(c.SpecWatchInterval) == "" {
		c.SpecWatchInterval = "2s"
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

type dynamicServiceMeta struct {
	Upstream    string `json:"upstream"`
	DefaultMode string `json:"defaultMode,omitempty"`
}

type dynamicGoodEntry struct {
	Service     string
	Upstream    string
	DefaultMode string
	RawSpec     []byte
}

type pendingReadyCR struct {
	bs               *BridgedService
	ns               string
	crUID            string
	ownerRefs        []OwnerReference
	svcName          string
	resolvedUpstream string
	defaultMode      apispec.Mode
	rawSpec          []byte
	eventTopics      []string
	hasDeriver       bool
}

type strimziClusterGroup struct {
	cluster    string
	ns         string
	apiVersion string
	authType   string
	crs        []*pendingReadyCR
}

// Operator reconciles BridgedService custom resources into Bridge/Deriver Deployments,
// PDBs, Strimzi CRDs, Gateway API HTTPRoutes, and shared Gateway OpenAPI ConfigMaps.
type Operator struct {
	cfg           Config
	kube          *KubeClient
	ready         atomic.Bool
	mu            sync.Mutex
	seeded        bool
	lastKnownGood map[string]dynamicGoodEntry // keyed by crUID
}

// New creates a new BridgedService Operator.
func New(cfg Config, kube *KubeClient) *Operator {
	return &Operator{
		cfg:           cfg.withDefaults(),
		kube:          kube,
		lastKnownGood: map[string]dynamicGoodEntry{},
	}
}

// Ready reports whether the operator has completed at least one cluster reconciliation pass.
func (o *Operator) Ready() bool { return o.ready.Load() }

// MetricsHandler exposes Prometheus metrics for the operator.
func (o *Operator) MetricsHandler() http.Handler { return telemetry.DefaultHandler() }

// Run executes periodic reconciliation until ctx is cancelled.
func (o *Operator) Run(ctx context.Context) error {
	t := time.NewTicker(o.cfg.ReconcileInterval)
	defer t.Stop()

	if err := o.ReconcileAll(ctx); err != nil {
		o.cfg.Logger.Warn("initial operator reconcile failed; will retry", "err", err)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := o.ReconcileAll(ctx); err != nil && ctx.Err() == nil {
				o.cfg.Logger.Error("operator reconcile pass failed", "err", err)
			}
		}
	}
}

// ReconcileAll reconciles every BridgedService across the configured namespace(s) once.
func (o *Operator) ReconcileAll(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	items, err := o.kube.ListBridgedServicesAcross(ctx, o.cfg.Namespace, o.cfg.WatchNamespaces)
	if err != nil {
		reconcilesTotal.Inc(telemetry.Labels{"result": "list_error"})
		return err
	}
	managedServicesGauge.Set(nil, float64(len(items)))

	// Deterministic oldest-first ordering so a newer duplicate CR never steals
	// ownership of an existing CR's service name.
	sort.Slice(items, func(i, j int) bool {
		ti, tj := strings.TrimSpace(items[i].Metadata.CreationTimestamp), strings.TrimSpace(items[j].Metadata.CreationTimestamp)
		if ti != "" && tj != "" && ti != tj {
			pi, ei := time.Parse(time.RFC3339Nano, ti)
			pj, ej := time.Parse(time.RFC3339Nano, tj)
			if ei == nil && ej == nil && !pi.Equal(pj) {
				return pi.Before(pj)
			}
			return ti < tj
		}
		if items[i].Metadata.Namespace != items[j].Metadata.Namespace {
			return items[i].Metadata.Namespace < items[j].Metadata.Namespace
		}
		return items[i].Metadata.Name < items[j].Metadata.Name
	})

	if !o.seeded {
		o.seedLastKnownGoodFromCluster(ctx, items)
		o.seeded = true
	}

	activeUIDs := make(map[string]bool, len(items))
	for i := range items {
		activeUIDs[crUIDOf(&items[i])] = true
	}
	for uid := range o.lastKnownGood {
		if !activeUIDs[uid] {
			delete(o.lastKnownGood, uid)
		}
	}

	reservedStatic := make(map[string]bool, len(o.cfg.StaticServices))
	for _, s := range o.cfg.StaticServices {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			reservedStatic[trimmed] = true
		}
	}

	claimedService := make(map[string]string, len(items))
	var pendingReady []*pendingReadyCR
	strimziClusters := map[string]*strimziClusterGroup{}
	var hadErr bool

	for i := range items {
		bs := &items[i]
		ns := bs.Metadata.Namespace
		if ns == "" {
			ns = o.cfg.Namespace
		}
		svcName := resolvedServiceName(bs)
		if err := wire.ValidateName("service", svcName); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidServiceName", err.Error())
			reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
			continue
		}
		if reservedStatic[svcName] {
			msg := fmt.Sprintf("service %q is already statically configured on the gateway", svcName)
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "ReservedServiceName", msg)
			reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
			continue
		}
		if owner, taken := claimedService[svcName]; taken {
			msg := fmt.Sprintf("service %q is already claimed by BridgedService %q", svcName, owner)
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "DuplicateServiceName", msg)
			reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
			continue
		}
		claimedService[svcName] = bs.Metadata.Name

		pr, err := o.reconcileOneWorkloads(ctx, ns, svcName, bs)
		if err != nil {
			hadErr = true
			reconcilesTotal.Inc(telemetry.Labels{"result": "error"})
			o.cfg.Logger.Error("reconcile BridgedService failed",
				"name", bs.Metadata.Name,
				"namespace", ns,
				"err", err,
			)
			continue
		}
		if pr == nil {
			// Invalid contract/config already recorded on CR status; preserve any lastKnownGood entry.
			reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
			continue
		}

		// Group Strimzi-enabled CRs per Strimzi cluster so shared KafkaUser/hok-gateway holds the union of ACLs.
		if bs.Spec.Strimzi != nil && bs.Spec.Strimzi.Enabled {
			cluster := strings.TrimSpace(bs.Spec.Strimzi.Cluster)
			if cluster == "" {
				cluster = strimzi.DefaultCluster
			}
			apiVer := normalizeStrimziVer(bs.Spec.Strimzi.APIVersion)
			authType := strings.TrimSpace(bs.Spec.Strimzi.AuthType)
			if authType == "" {
				authType = strimzi.AuthTLS
			}
			grp, exists := strimziClusters[cluster]
			if !exists {
				grp = &strimziClusterGroup{
					cluster:    cluster,
					ns:         ns,
					apiVersion: apiVer,
					authType:   authType,
				}
				strimziClusters[cluster] = grp
			} else if grp.apiVersion != apiVer || grp.authType != authType {
				msg := fmt.Sprintf("Strimzi cluster %q already configured with apiVersion=%s authType=%s by an earlier BridgedService",
					cluster, grp.apiVersion, grp.authType)
				_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "ConflictingStrimziClusterConfig", msg)
				reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
				continue
			}
			grp.crs = append(grp.crs, pr)
		}

		pendingReady = append(pendingReady, pr)
	}

	// Reconcile aggregated Strimzi bundles per cluster (when enabled).
	strimziFailedCRs := map[string]bool{}
	if len(strimziClusters) > 0 {
		clusterNames := make([]string, 0, len(strimziClusters))
		for c := range strimziClusters {
			clusterNames = append(clusterNames, c)
		}
		sort.Strings(clusterNames)
		for _, cName := range clusterNames {
			grp := strimziClusters[cName]
			if err := o.reconcileStrimziCluster(ctx, grp); err != nil {
				hadErr = true
				for _, pr := range grp.crs {
					strimziFailedCRs[pr.crUID] = true
					reconcilesTotal.Inc(telemetry.Labels{"result": "error"})
					_ = o.reportFailureStatus(ctx, pr.ns, pr.bs, pr.svcName, PhaseError, "StrimziApplyFailed", err.Error())
				}
			}
		}
	}

	var readyCRs []*pendingReadyCR
	for _, pr := range pendingReady {
		if strimziFailedCRs[pr.crUID] {
			continue
		}
		o.lastKnownGood[pr.crUID] = dynamicGoodEntry{
			Service:     pr.svcName,
			Upstream:    pr.resolvedUpstream,
			DefaultMode: string(pr.defaultMode),
			RawSpec:     pr.rawSpec,
		}
		readyCRs = append(readyCRs, pr)
	}

	// Garbage-collect any cross-namespace child workloads in o.cfg.Namespace
	// whose remote BridgedService CR was deleted.
	if len(o.cfg.WatchNamespaces) > 0 {
		opNS := url.PathEscape(o.cfg.Namespace)
		for _, colPath := range []string{
			"/apis/policy/v1/namespaces/" + opNS + "/poddisruptionbudgets",
			"/apis/apps/v1/namespaces/" + opNS + "/deployments",
			"/api/v1/namespaces/" + opNS + "/configmaps",
		} {
			if gcErr := o.kube.CleanupOrphanedCrossNamespaceResources(ctx, colPath, activeUIDs); gcErr != nil {
				hadErr = true
				o.cfg.Logger.Error("cross-namespace orphan cleanup failed", "path", colPath, "err", gcErr)
			}
		}
	}

	// Always project dynamic services + OpenAPI contracts into the dedicated dynamic Gateway ConfigMap
	// (even when empty: {"_services.json": "{}"}) BEFORE marking CRs PhaseReady.
	var cmSyncErr error
	if cmName := strings.TrimSpace(o.cfg.GatewaySpecsConfigMap); cmName != "" {
		cmSyncErr = o.applyDynamicGatewayConfigMap(ctx, cmName)
		if cmSyncErr != nil {
			hadErr = true
			o.cfg.Logger.Error("update dynamic gateway specs ConfigMap failed", "configMap", cmName, "err", cmSyncErr)
		}
	}

	for _, pr := range readyCRs {
		if cmSyncErr != nil {
			reconcilesTotal.Inc(telemetry.Labels{"result": "error"})
			_ = o.reportFailureStatus(ctx, pr.ns, pr.bs, pr.svcName, PhaseError, "GatewaySpecsSyncFailed", cmSyncErr.Error())
			continue
		}
		st := BridgedServiceStatus{
			ObservedGeneration: pr.bs.Metadata.Generation,
			Phase:              PhaseReady,
			Service:            pr.svcName,
			CommandTopic:       wire.CommandTopic(pr.svcName),
			ResultTopic:        wire.ResultTopic(pr.svcName),
			EventTopics:        pr.eventTopics,
			Message:            "BridgedService reconciled",
			Conditions: []Condition{
				buildReadyCondition(pr.bs.Status.Conditions, pr.bs.Metadata.Generation, "True", "Reconciled", "All child resources applied cleanly"),
			},
		}
		if err := o.kube.ApplyStatus(ctx, pr.ns, pr.bs.Metadata.Name, st); err != nil {
			hadErr = true
			reconcilesTotal.Inc(telemetry.Labels{"result": "error"})
			o.cfg.Logger.Error("apply BridgedService status failed", "name", pr.bs.Metadata.Name, "err", err)
			continue
		}
		reconcilesTotal.Inc(telemetry.Labels{"result": "ok"})
	}

	o.ready.Store(true)
	if hadErr {
		return errors.New("one or more BridgedServices failed reconciliation")
	}
	return nil
}

func (o *Operator) seedLastKnownGoodFromCluster(ctx context.Context, items []BridgedService) {
	cmName := strings.TrimSpace(o.cfg.GatewaySpecsConfigMap)
	if cmName == "" || len(items) == 0 {
		return
	}
	data, found, err := o.kube.GetConfigMapDataIfExists(ctx, o.cfg.Namespace, cmName)
	if err != nil || !found || len(data) == 0 {
		return
	}
	var index map[string]dynamicServiceMeta
	if rawIdx, ok := data["_services.json"]; ok && strings.TrimSpace(rawIdx) != "" {
		_ = json.Unmarshal([]byte(rawIdx), &index)
	}
	seenSvc := map[string]bool{}
	for i := range items {
		svcName := resolvedServiceName(&items[i])
		if seenSvc[svcName] {
			continue
		}
		seenSvc[svcName] = true
		rawSpec, hasSpec := data[svcName+".openapi.yaml"]
		if !hasSpec || strings.TrimSpace(rawSpec) == "" {
			continue
		}
		meta := index[svcName]
		if meta.Upstream == "" {
			meta.Upstream = strings.TrimSpace(items[i].Spec.Upstream)
		}
		o.lastKnownGood[crUIDOf(&items[i])] = dynamicGoodEntry{
			Service:     svcName,
			Upstream:    meta.Upstream,
			DefaultMode: meta.DefaultMode,
			RawSpec:     []byte(rawSpec),
		}
	}
}

func (o *Operator) applyDynamicGatewayConfigMap(ctx context.Context, cmName string) error {
	index := make(map[string]dynamicServiceMeta, len(o.lastKnownGood))
	data := make(map[string]string, len(o.lastKnownGood)+1)
	for _, entry := range o.lastKnownGood {
		index[entry.Service] = dynamicServiceMeta{
			Upstream:    entry.Upstream,
			DefaultMode: entry.DefaultMode,
		}
		data[entry.Service+".openapi.yaml"] = string(entry.RawSpec)
	}
	rawIndex, err := json.Marshal(index)
	if err != nil {
		return fmt.Errorf("marshal _services.json: %w", err)
	}
	data["_services.json"] = string(rawIndex)

	labels := map[string]string{
		"app.kubernetes.io/part-of":    "http-over-kafka",
		"app.kubernetes.io/managed-by": FieldManager,
	}
	if inst := strings.TrimSpace(o.cfg.ReleaseInstance); inst != "" {
		labels["app.kubernetes.io/instance"] = inst
	}
	cm := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      cmName,
			"namespace": o.cfg.Namespace,
			"labels":    labels,
		},
		"data": data,
	}
	cmPath := "/api/v1/namespaces/" + url.PathEscape(o.cfg.Namespace) + "/configmaps/" + url.PathEscape(cmName)
	return o.kube.Apply(ctx, cmPath, cm)
}

func (o *Operator) reconcileOneWorkloads(ctx context.Context, ns, svcName string, bs *BridgedService) (*pendingReadyCR, error) {
	if bs.Spec.Strimzi != nil && bs.Spec.Strimzi.Enabled && !o.cfg.ManageStrimzi {
		msg := "spec.strimzi.enabled requires operator.manageStrimzi=true (RBAC not enabled)"
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "StrimziManagementDisabled", msg)
	}
	if bs.Spec.HTTPRoute != nil && bs.Spec.HTTPRoute.Enabled && !o.cfg.ManageGatewayAPI {
		msg := "spec.httpRoute.enabled requires operator.manageGatewayAPI=true (RBAC not enabled)"
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "GatewayAPIManagementDisabled", msg)
	}

	var defaultMode apispec.Mode
	if dm := strings.TrimSpace(bs.Spec.DefaultMode); dm != "" {
		parsed, err := apispec.ParseMode(dm)
		if err != nil {
			return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidDefaultMode", err.Error())
		}
		defaultMode = parsed
	}

	rawSpec, err := o.resolveOpenAPI(ctx, ns, svcName, bs)
	if err != nil {
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "OpenAPISourceError", err.Error())
	}
	svc, err := apispec.LoadWithOptions(svcName, rawSpec, apispec.LoadOptions{DefaultMode: defaultMode})
	if err != nil {
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidOpenAPIContract", err.Error())
	}
	derived, err := asyncapi.DeriveEventSchemas(svc, rawSpec)
	if err != nil {
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidEventSchema", err.Error())
	}

	bridgeEnabled := true
	if bs.Spec.Bridge != nil && bs.Spec.Bridge.Enabled != nil {
		bridgeEnabled = *bs.Spec.Bridge.Enabled
	}
	if bridgeEnabled && strings.TrimSpace(bs.Spec.Upstream) == "" {
		msg := "spec.upstream is required when spec.bridge.enabled is true"
		return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "MissingUpstream", msg)
	}
	if up := strings.TrimSpace(bs.Spec.Upstream); up != "" {
		parsedUp, uerr := url.Parse(up)
		if uerr != nil || parsedUp.Scheme == "" || parsedUp.Host == "" {
			return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidUpstream", "spec.upstream must be an absolute http(s) URL")
		}
	}

	var eventTopics []string
	for _, ev := range derived {
		if !slices.Contains(eventTopics, ev.Topic) {
			eventTopics = append(eventTopics, ev.Topic)
		}
	}
	sort.Strings(eventTopics)

	deriverEnabled := len(eventTopics) > 0
	if bs.Spec.Deriver != nil && bs.Spec.Deriver.Enabled != nil {
		deriverEnabled = *bs.Spec.Deriver.Enabled
	}
	deriverInstID := defaultDeriverInstance(svcName)
	if bs.Spec.Deriver != nil && strings.TrimSpace(bs.Spec.Deriver.InstanceID) != "" {
		deriverInstID = strings.TrimSpace(bs.Spec.Deriver.InstanceID)
	}
	if deriverEnabled {
		if err := wire.ValidateName("deriver instance", deriverInstID); err != nil {
			return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "InvalidDeriverInstance", err.Error())
		}
	}

	// Pre-validate HTTPRoute generation before mutating cluster workloads.
	var generatedRoutes []gatewayapi.HTTPRouteManifest
	if bs.Spec.HTTPRoute != nil && bs.Spec.HTTPRoute.Enabled {
		gb, err := gatewayapi.Generate(gatewayapi.Options{
			Namespace:              ns,
			ParentName:             bs.Spec.HTTPRoute.ParentName,
			ParentNamespace:        bs.Spec.HTTPRoute.ParentNamespace,
			GatewayService:         o.cfg.GatewayService,
			GatewayPort:            o.cfg.GatewayPort,
			DefaultMode:            defaultMode,
			PathMatchMode:          bs.Spec.HTTPRoute.PathMatch,
			DirectPassthroughReads: bs.Spec.HTTPRoute.DirectReads,
		}, gatewayapi.ServiceInput{
			Service:         svcName,
			Raw:             rawSpec,
			Hostnames:       bs.Spec.HTTPRoute.Hostnames,
			UpstreamService: bs.Spec.HTTPRoute.UpstreamService,
			UpstreamPort:    bs.Spec.HTTPRoute.UpstreamPort,
		})
		if err != nil {
			return nil, o.reportFailureStatus(ctx, ns, bs, svcName, PhaseInvalidContract, "HTTPRouteGenerateFailed", err.Error())
		}
		generatedRoutes = gb.Routes
	}

	resolvedUpstream := qualifyCrossNamespaceUpstream(strings.TrimSpace(bs.Spec.Upstream), ns, o.cfg.Namespace)
	workloadNS := o.cfg.Namespace
	crossNS := ns != workloadNS

	crUID := crUIDOf(bs)
	var sameNSOwnerRefs []OwnerReference
	if bs.Metadata.UID != "" {
		sameNSOwnerRefs = append(sameNSOwnerRefs, OwnerReference{
			APIVersion:         APIVersion,
			Kind:               Kind,
			Name:               bs.Metadata.Name,
			UID:                bs.Metadata.UID,
			Controller:         true,
			BlockOwnerDeletion: false,
		})
	}
	var workloadOwnerRefs []OwnerReference
	if !crossNS {
		workloadOwnerRefs = sameNSOwnerRefs
	}
	addCrossNSLabels := func(m map[string]string) map[string]string {
		if crossNS {
			m["hok.conduktor.io/cross-namespace"] = "true"
			m["hok.conduktor.io/source-namespace"] = ns
		}
		return m
	}

	// 1. Reconcile per-service OpenAPI ConfigMap in the platform namespace & clean up any renamed ConfigMap owned by this CR UID.
	specCMName := "hok-spec-" + svcName
	cmBasePath := "/api/v1/namespaces/" + url.PathEscape(workloadNS) + "/configmaps"
	specCMLabels := addCrossNSLabels(o.resourceLabels("spec", svcName, crUID))
	specCM := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   childMetaWithLabels(workloadNS, specCMName, specCMLabels, workloadOwnerRefs),
		"data": map[string]string{
			svcName + ".openapi.yaml": string(rawSpec),
		},
	}
	if err := o.kube.Apply(ctx, cmBasePath+"/"+url.PathEscape(specCMName), specCM); err != nil {
		_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "ConfigMapApplyFailed", err.Error())
		return nil, err
	}
	if err := o.kube.CleanupOwnedExcept(ctx, cmBasePath, crUID, map[string]bool{specCMName: true}); err != nil {
		_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "ConfigMapCleanupFailed", err.Error())
		return nil, err
	}

	// 2. Ensure command topic exists when running without external Strimzi topic pre-provisioning
	// (uses ListTopics first so pre-provisioned Strimzi clusters require zero CreateTopics ACLs).
	if o.cfg.EnsureCommandTopic != nil && (bs.Spec.Strimzi == nil || !bs.Spec.Strimzi.Enabled) {
		if err := o.cfg.EnsureCommandTopic(ctx, svcName, o.cfg.KafkaPartitions); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "CommandTopicEnsureFailed", err.Error())
			return nil, err
		}
	}

	// 3. Reconcile Bridge & Deriver Deployments + PDB in workloadNS, then clean up obsolete owned Deployments/PDBs.
	deployBasePath := "/apis/apps/v1/namespaces/" + url.PathEscape(workloadNS) + "/deployments"
	pdbBasePath := "/apis/policy/v1/namespaces/" + url.PathEscape(workloadNS) + "/poddisruptionbudgets"
	keepDeploys := map[string]bool{}
	keepPDBs := map[string]bool{}

	if bridgeEnabled {
		bridgeDeployName := "hok-bridge-" + svcName
		replicas := 2
		if bs.Spec.Bridge != nil && bs.Spec.Bridge.Replicas != nil {
			replicas = max(1, *bs.Spec.Bridge.Replicas)
		}
		deploy := o.buildBridgeDeployment(workloadNS, svcName, resolvedUpstream, specCMName, replicas, defaultMode, crUID, crossNS, ns, bs, workloadOwnerRefs)
		if err := o.kube.Apply(ctx, deployBasePath+"/"+url.PathEscape(bridgeDeployName), deploy); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "BridgeApplyFailed", err.Error())
			return nil, err
		}
		keepDeploys[bridgeDeployName] = true
		if replicas > 1 {
			pdb := o.buildBridgePDB(workloadNS, bridgeDeployName, svcName, crUID, crossNS, ns, workloadOwnerRefs)
			if err := o.kube.Apply(ctx, pdbBasePath+"/"+url.PathEscape(bridgeDeployName), pdb); err != nil {
				_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "PDBApplyFailed", err.Error())
				return nil, err
			}
			keepPDBs[bridgeDeployName] = true
		}
	}

	if deriverEnabled {
		deriverDeployName := "hok-deriver-" + svcName
		deploy := o.buildDeriverDeployment(workloadNS, svcName, specCMName, deriverInstID, defaultMode, crUID, crossNS, ns, bs, workloadOwnerRefs)
		if err := o.kube.Apply(ctx, deployBasePath+"/"+url.PathEscape(deriverDeployName), deploy); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "DeriverApplyFailed", err.Error())
			return nil, err
		}
		keepDeploys[deriverDeployName] = true
	}

	if err := o.kube.CleanupOwnedExcept(ctx, pdbBasePath, crUID, keepPDBs); err != nil {
		_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "PDBCleanupFailed", err.Error())
		return nil, err
	}
	if err := o.kube.CleanupOwnedExcept(ctx, deployBasePath, crUID, keepDeploys); err != nil {
		_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "DeploymentCleanupFailed", err.Error())
		return nil, err
	}

	// 4. Reconcile Gateway API HTTPRoutes in the CR's own namespace ONLY when ManageGatewayAPI is enabled.
	if o.cfg.ManageGatewayAPI {
		routeBasePath := "/apis/gateway.networking.k8s.io/v1/namespaces/" + url.PathEscape(ns) + "/httproutes"
		keepRoutes := map[string]bool{}
		for i := range generatedRoutes {
			rt := generatedRoutes[i]
			labels := cloneLabels(rt.Metadata.Labels)
			labels["app.kubernetes.io/managed-by"] = FieldManager
			labels[LabelCRUID] = crUID
			if inst := strings.TrimSpace(o.cfg.ReleaseInstance); inst != "" {
				labels["app.kubernetes.io/instance"] = inst
			}
			manifest := map[string]any{
				"apiVersion": rt.APIVersion,
				"kind":       rt.Kind,
				"metadata":   childMetaWithLabels(ns, rt.Metadata.Name, labels, sameNSOwnerRefs),
				"spec":       rt.Spec,
			}
			if err := o.kube.Apply(ctx, routeBasePath+"/"+url.PathEscape(rt.Metadata.Name), manifest); err != nil {
				_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "HTTPRouteApplyFailed", err.Error())
				return nil, err
			}
			keepRoutes[rt.Metadata.Name] = true
		}
		if err := o.kube.CleanupOwnedExcept(ctx, routeBasePath, crUID, keepRoutes); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "HTTPRouteCleanupFailed", err.Error())
			return nil, err
		}
	}

	// If Strimzi is disabled on this CR (while ManageStrimzi=true), clean up any previously owned per-CR KafkaUsers.
	if o.cfg.ManageStrimzi && (bs.Spec.Strimzi == nil || !bs.Spec.Strimzi.Enabled) {
		userBasePath := "/apis/kafka.strimzi.io/v1/namespaces/" + url.PathEscape(ns) + "/kafkausers"
		if err := o.kube.CleanupOwnedExcept(ctx, userBasePath, crUID, nil); err != nil {
			_ = o.reportFailureStatus(ctx, ns, bs, svcName, PhaseError, "StrimziUserCleanupFailed", err.Error())
			return nil, err
		}
	}

	return &pendingReadyCR{
		bs:               bs,
		ns:               ns,
		crUID:            crUID,
		ownerRefs:        sameNSOwnerRefs,
		svcName:          svcName,
		resolvedUpstream: resolvedUpstream,
		defaultMode:      defaultMode,
		rawSpec:          rawSpec,
		eventTopics:      eventTopics,
		hasDeriver:       deriverEnabled,
	}, nil
}

func (o *Operator) reconcileStrimziCluster(ctx context.Context, grp *strimziClusterGroup) error {
	inputs := make([]strimzi.ServiceInput, 0, len(grp.crs))
	crBySvc := make(map[string]*pendingReadyCR, len(grp.crs))
	maxRF := 0
	for _, pr := range grp.crs {
		sCfg := pr.bs.Spec.Strimzi
		incUsers := true
		if sCfg.Users != nil {
			incUsers = *sCfg.Users
		}
		parts := sCfg.Partitions
		if parts <= 0 {
			parts = o.cfg.KafkaPartitions
		}
		rf := sCfg.ReplicationFactor
		if rf > maxRF {
			maxRF = rf
		}
		hasDrv := pr.hasDeriver
		inputs = append(inputs, strimzi.ServiceInput{
			Service:           pr.svcName,
			Raw:               pr.rawSpec,
			DefaultMode:       pr.defaultMode,
			Partitions:        parts,
			ReplicationFactor: rf,
			IncludeUsers:      &incUsers,
			HasDeriver:        &hasDrv,
		})
		crBySvc[pr.svcName] = pr
	}

	sb, err := strimzi.Generate(strimzi.Options{
		APIVersion:        grp.apiVersion,
		Cluster:           grp.cluster,
		Namespace:         grp.ns,
		Partitions:        o.cfg.KafkaPartitions,
		ReplicationFactor: maxRF,
		IncludeUsers:      false,
		IncludeAudit:      false,
		AuthType:          grp.authType,
	}, inputs...)
	if err != nil {
		return err
	}

	apiVerSeg := strings.TrimPrefix(grp.apiVersion, "kafka.strimzi.io/")
	if apiVerSeg == "" {
		apiVerSeg = "v1"
	}

	for i := range sb.Topics {
		tm := sb.Topics[i]
		labels := cloneLabels(tm.Metadata.Labels)
		labels["app.kubernetes.io/managed-by"] = FieldManager
		if inst := strings.TrimSpace(o.cfg.ReleaseInstance); inst != "" {
			labels["app.kubernetes.io/instance"] = inst
		}
		var refs []OwnerReference
		if ownerCR := crBySvc[labels["hok.conduktor.io/service"]]; ownerCR != nil && tm.Spec.TopicName != strimzi.AsyncStatusTopic {
			refs = ownerCR.ownerRefs
			labels[LabelCRUID] = ownerCR.crUID
		}
		p := "/apis/kafka.strimzi.io/" + apiVerSeg + "/namespaces/" + url.PathEscape(grp.ns) + "/kafkatopics/" + url.PathEscape(tm.Metadata.Name)
		if err := o.kube.Apply(ctx, p, withStrimziOwnerRefs(tm.APIVersion, tm.Kind, grp.ns, tm.Metadata.Name, labels, refs, tm.Spec)); err != nil {
			return err
		}
	}

	keepUsersByCR := make(map[string]map[string]bool, len(grp.crs))
	for _, pr := range grp.crs {
		keepUsersByCR[pr.crUID] = map[string]bool{}
	}
	userBasePath := "/apis/kafka.strimzi.io/" + apiVerSeg + "/namespaces/" + url.PathEscape(grp.ns) + "/kafkausers"
	for i := range sb.Users {
		um := sb.Users[i]
		labels := cloneLabels(um.Metadata.Labels)
		labels["app.kubernetes.io/managed-by"] = FieldManager
		if inst := strings.TrimSpace(o.cfg.ReleaseInstance); inst != "" {
			labels["app.kubernetes.io/instance"] = inst
		}
		var refs []OwnerReference
		if ownerCR := crBySvc[labels["hok.conduktor.io/service"]]; ownerCR != nil {
			refs = ownerCR.ownerRefs
			labels[LabelCRUID] = ownerCR.crUID
			keepUsersByCR[ownerCR.crUID][um.Metadata.Name] = true
		}
		if err := o.kube.Apply(ctx, userBasePath+"/"+url.PathEscape(um.Metadata.Name), withStrimziOwnerRefs(um.APIVersion, um.Kind, grp.ns, um.Metadata.Name, labels, refs, um.Spec)); err != nil {
			return err
		}
	}

	for _, pr := range grp.crs {
		if err := o.kube.CleanupOwnedExcept(ctx, userBasePath, pr.crUID, keepUsersByCR[pr.crUID]); err != nil {
			return err
		}
	}
	return nil
}

func (o *Operator) resolveOpenAPI(ctx context.Context, ns, svcName string, bs *BridgedService) ([]byte, error) {
	if s := strings.TrimSpace(bs.Spec.OpenAPISpec); s != "" {
		return []byte(s), nil
	}
	if bs.Spec.OpenAPIConfigMap == nil || strings.TrimSpace(bs.Spec.OpenAPIConfigMap.Name) == "" {
		return nil, errors.New("either spec.openapiSpec or spec.openapiConfigMap.name is required")
	}
	cmData, err := o.kube.GetConfigMapData(ctx, ns, strings.TrimSpace(bs.Spec.OpenAPIConfigMap.Name))
	if err != nil {
		return nil, err
	}
	key := strings.TrimSpace(bs.Spec.OpenAPIConfigMap.Key)
	if key == "" {
		key = svcName + ".openapi.yaml"
	}
	val, ok := cmData[key]
	if !ok || strings.TrimSpace(val) == "" {
		return nil, fmt.Errorf("ConfigMap %s/%s missing non-empty key %q", ns, bs.Spec.OpenAPIConfigMap.Name, key)
	}
	return []byte(val), nil
}

func (o *Operator) reportFailureStatus(ctx context.Context, ns string, bs *BridgedService, svcName, phase, reason, msg string) error {
	st := BridgedServiceStatus{
		ObservedGeneration: bs.Metadata.Generation,
		Phase:              phase,
		Service:            svcName,
		Message:            msg,
		Conditions: []Condition{
			buildReadyCondition(bs.Status.Conditions, bs.Metadata.Generation, "False", reason, msg),
		},
	}
	return o.kube.ApplyStatus(ctx, ns, bs.Metadata.Name, st)
}

func buildReadyCondition(prev []Condition, gen int64, status, reason, msg string) Condition {
	ts := time.Now().UTC()
	for _, c := range prev {
		if c.Type == "Ready" && c.Status == status && !c.LastTransitionTime.IsZero() {
			ts = c.LastTransitionTime
			break
		}
	}
	return Condition{
		Type:               "Ready",
		Status:             status,
		ObservedGeneration: gen,
		Reason:             reason,
		Message:            msg,
		LastTransitionTime: ts,
	}
}

func (o *Operator) podSecurityContext() map[string]any {
	psc := map[string]any{
		"runAsNonRoot": true,
		"seccompProfile": map[string]any{
			"type": "RuntimeDefault",
		},
	}
	if !o.cfg.OpenShiftRestricted {
		psc["runAsUser"] = 65532
		psc["runAsGroup"] = 65532
		psc["fsGroup"] = 65532
	}
	return psc
}

func containerSecurityContext() map[string]any {
	return map[string]any{
		"allowPrivilegeEscalation": false,
		"readOnlyRootFilesystem":   true,
		"capabilities": map[string]any{
			"drop": []string{"ALL"},
		},
	}
}

func (o *Operator) buildBridgeDeployment(ns, svcName, upstreamURL, specCMName string, replicas int, defaultMode apispec.Mode, crUID string, crossNS bool, srcNS string, bs *BridgedService, ownerRefs []OwnerReference) map[string]any {
	br := bs.Spec.Bridge
	upTimeout := "15s"
	retention := "24h"
	sessTimeout := "10s"
	stateDir := ""
	stateSize := ""
	clientSecret := ""
	if br != nil {
		if br.UpstreamTimeout != "" {
			upTimeout = br.UpstreamTimeout
		}
		if br.IdempotencyRetention != "" {
			retention = br.IdempotencyRetention
		}
		if br.SessionTimeout != "" {
			sessTimeout = br.SessionTimeout
		}
		stateDir = strings.TrimSpace(br.StateDir)
		stateSize = strings.TrimSpace(br.StateSizeLimit)
		clientSecret = strings.TrimSpace(br.KafkaClientSecretName)
	}

	env := []map[string]any{
		{"name": "HOK_ADMIN_ADDR", "value": ":9080"},
		{"name": "HOK_LOG_FORMAT", "value": o.cfg.LogFormat},
		{"name": "HOK_LOG_LEVEL", "value": o.cfg.LogLevel},
		{"name": "HOK_SPEC_WATCH_INTERVAL", "value": o.cfg.SpecWatchInterval},
		{"name": "KAFKA_BROKERS", "value": o.cfg.KafkaBrokers},
		{"name": "HOK_SERVICE", "value": svcName},
		{"name": "HOK_UPSTREAM", "value": upstreamURL},
		{"name": "HOK_BRIDGE_INSTANCE", "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.name"}}},
		{"name": "HOK_UPSTREAM_TIMEOUT", "value": upTimeout},
		{"name": "HOK_IDEMPOTENCY_RETENTION", "value": retention},
		{"name": "HOK_SESSION_TIMEOUT", "value": sessTimeout},
		{"name": "HOK_SPEC_DIR", "value": "/etc/hok/specs"},
		{"name": "HOK_BRIDGE_SIGNING_KEY", "valueFrom": map[string]any{
			"secretKeyRef": map[string]any{"name": o.cfg.BridgeSigningSecret, "key": o.cfg.BridgeSigningSecretKey},
		}},
	}
	if sec := strings.TrimSpace(o.cfg.TrustedKeysSecret); sec != "" {
		env = append(env, map[string]any{
			"name": "HOK_TRUSTED_GATEWAY_KEYS",
			"valueFrom": map[string]any{
				"secretKeyRef": map[string]any{"name": sec, "key": "HOK_TRUSTED_GATEWAY_KEYS"},
			},
		})
	} else if pub := strings.TrimSpace(o.cfg.TrustedGatewayPublicKeys); pub != "" {
		env = append(env, map[string]any{"name": "HOK_TRUSTED_GATEWAY_KEYS", "value": pub})
	}
	if upCredSec := strings.TrimSpace(o.cfg.UpstreamCredentialsSecret); upCredSec != "" {
		env = append(env, map[string]any{
			"name": "HOK_UPSTREAM_CREDENTIALS",
			"valueFrom": map[string]any{
				"secretKeyRef": map[string]any{"name": upCredSec, "key": o.cfg.UpstreamCredentialsSecretKey},
			},
		})
	}
	if defaultMode != "" {
		env = append(env, map[string]any{"name": "HOK_DEFAULT_MODE", "value": string(defaultMode)})
	}
	if stateDir != "" {
		env = append(env, map[string]any{"name": "HOK_STATE_DIR", "value": stateDir})
	}

	mounts := []map[string]any{
		{"name": "openapi-specs", "mountPath": "/etc/hok/specs", "readOnly": true},
	}
	volumes := []map[string]any{
		{"name": "openapi-specs", "configMap": map[string]any{"name": specCMName}},
	}
	if stateDir != "" {
		mounts = append(mounts, map[string]any{"name": "bridge-state", "mountPath": stateDir})
		emptyDir := map[string]any{}
		if stateSize != "" {
			emptyDir["sizeLimit"] = stateSize
		}
		volumes = append(volumes, map[string]any{"name": "bridge-state", "emptyDir": emptyDir})
	}
	env, mounts, volumes = o.appendKafkaTLSAndExtra(env, mounts, volumes, clientSecret)

	container := map[string]any{
		"name":            "bridge",
		"image":           o.cfg.BridgeImage,
		"securityContext": containerSecurityContext(),
		"ports":           []map[string]any{{"name": "admin", "containerPort": 9080, "protocol": "TCP"}},
		"env":             env,
		"livenessProbe":   adminProbe("/healthz", 5, 10),
		"readinessProbe":  adminProbe("/readyz", 3, 5),
		"volumeMounts":    mounts,
	}
	if len(o.cfg.KafkaExtraEnvFrom) > 0 {
		container["envFrom"] = o.cfg.KafkaExtraEnvFrom
	}

	podLabels := o.podSelectorLabels("bridge", svcName)
	metaLabels := o.resourceLabels("bridge", svcName, crUID)
	if crossNS {
		metaLabels["hok.conduktor.io/cross-namespace"] = "true"
		metaLabels["hok.conduktor.io/source-namespace"] = srcNS
	}
	podSpec := map[string]any{
		"automountServiceAccountToken": false,
		"securityContext":              o.podSecurityContext(),
		"containers":                   []map[string]any{container},
		"volumes":                      volumes,
	}
	if o.cfg.BridgeServiceAccount != "" {
		podSpec["serviceAccountName"] = o.cfg.BridgeServiceAccount
	}

	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   childMetaWithLabels(ns, "hok-bridge-"+svcName, metaLabels, ownerRefs),
		"spec": map[string]any{
			"replicas": replicas,
			"selector": map[string]any{"matchLabels": podLabels},
			"template": map[string]any{
				"metadata": map[string]any{"labels": podLabels},
				"spec":     podSpec,
			},
		},
	}
}

func (o *Operator) buildDeriverDeployment(ns, svcName, specCMName, instID string, defaultMode apispec.Mode, crUID string, crossNS bool, srcNS string, bs *BridgedService, ownerRefs []OwnerReference) map[string]any {
	drv := bs.Spec.Deriver
	sessTimeout := "10s"
	dedupWin := "168h"
	clientSecret := ""
	if drv != nil {
		if drv.SessionTimeout != "" {
			sessTimeout = drv.SessionTimeout
		}
		if drv.DedupWindow != "" {
			dedupWin = drv.DedupWindow
		}
		clientSecret = strings.TrimSpace(drv.KafkaClientSecretName)
	}

	env := []map[string]any{
		{"name": "HOK_ADMIN_ADDR", "value": ":9080"},
		{"name": "HOK_LOG_FORMAT", "value": o.cfg.LogFormat},
		{"name": "HOK_LOG_LEVEL", "value": o.cfg.LogLevel},
		{"name": "HOK_SPEC_WATCH_INTERVAL", "value": o.cfg.SpecWatchInterval},
		{"name": "KAFKA_BROKERS", "value": o.cfg.KafkaBrokers},
		{"name": "HOK_SERVICE", "value": svcName},
		{"name": "HOK_PARTITIONS", "value": strconv.Itoa(o.cfg.KafkaPartitions)},
		{"name": "HOK_DERIVER_INSTANCE", "value": instID},
		{"name": "HOK_SESSION_TIMEOUT", "value": sessTimeout},
		{"name": "HOK_DEDUP_WINDOW", "value": dedupWin},
		{"name": "HOK_SPEC_DIR", "value": "/etc/hok/specs"},
	}
	if sec := strings.TrimSpace(o.cfg.TrustedKeysSecret); sec != "" {
		env = append(env,
			map[string]any{
				"name": "HOK_TRUSTED_BRIDGE_KEYS",
				"valueFrom": map[string]any{
					"secretKeyRef": map[string]any{"name": sec, "key": "HOK_TRUSTED_BRIDGE_KEYS"},
				},
			},
			map[string]any{
				"name": "HOK_TRUSTED_GATEWAY_KEYS",
				"valueFrom": map[string]any{
					"secretKeyRef": map[string]any{"name": sec, "key": "HOK_TRUSTED_GATEWAY_KEYS", "optional": true},
				},
			},
		)
	} else {
		if brPub := strings.TrimSpace(o.cfg.TrustedBridgePublicKeys); brPub != "" {
			env = append(env, map[string]any{"name": "HOK_TRUSTED_BRIDGE_KEYS", "value": brPub})
		}
		if gwPub := strings.TrimSpace(o.cfg.TrustedGatewayPublicKeys); gwPub != "" {
			env = append(env, map[string]any{"name": "HOK_TRUSTED_GATEWAY_KEYS", "value": gwPub})
		}
	}
	if defaultMode != "" {
		env = append(env, map[string]any{"name": "HOK_DEFAULT_MODE", "value": string(defaultMode)})
	}

	mounts := []map[string]any{
		{"name": "openapi-specs", "mountPath": "/etc/hok/specs", "readOnly": true},
	}
	volumes := []map[string]any{
		{"name": "openapi-specs", "configMap": map[string]any{"name": specCMName}},
	}
	env, mounts, volumes = o.appendKafkaTLSAndExtra(env, mounts, volumes, clientSecret)

	container := map[string]any{
		"name":            "deriver",
		"image":           o.cfg.DeriverImage,
		"securityContext": containerSecurityContext(),
		"ports":           []map[string]any{{"name": "admin", "containerPort": 9080, "protocol": "TCP"}},
		"env":             env,
		"livenessProbe":   adminProbe("/healthz", 5, 10),
		"readinessProbe":  adminProbe("/readyz", 3, 5),
		"volumeMounts":    mounts,
	}
	if len(o.cfg.KafkaExtraEnvFrom) > 0 {
		container["envFrom"] = o.cfg.KafkaExtraEnvFrom
	}

	podLabels := o.podSelectorLabels("deriver", svcName)
	metaLabels := o.resourceLabels("deriver", svcName, crUID)
	if crossNS {
		metaLabels["hok.conduktor.io/cross-namespace"] = "true"
		metaLabels["hok.conduktor.io/source-namespace"] = srcNS
	}
	podSpec := map[string]any{
		"automountServiceAccountToken": false,
		"securityContext":              o.podSecurityContext(),
		"containers":                   []map[string]any{container},
		"volumes":                      volumes,
	}
	if o.cfg.DeriverServiceAccount != "" {
		podSpec["serviceAccountName"] = o.cfg.DeriverServiceAccount
	}

	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   childMetaWithLabels(ns, "hok-deriver-"+svcName, metaLabels, ownerRefs),
		"spec": map[string]any{
			"replicas": 1,
			"strategy": map[string]any{"type": "Recreate"},
			"selector": map[string]any{"matchLabels": podLabels},
			"template": map[string]any{
				"metadata": map[string]any{"labels": podLabels},
				"spec":     podSpec,
			},
		},
	}
}

func (o *Operator) appendKafkaTLSAndExtra(env, mounts, volumes []map[string]any, clientSecret string) ([]map[string]any, []map[string]any, []map[string]any) {
	caSecret := strings.TrimSpace(o.cfg.KafkaCASecretName)
	if clientSecret == "" {
		clientSecret = strings.TrimSpace(o.cfg.KafkaClientSecretName)
	}
	if o.cfg.KafkaTLSEnabled || caSecret != "" || clientSecret != "" {
		env = append(env, map[string]any{"name": "HOK_KAFKA_TLS", "value": "true"})
		if caSecret != "" {
			env = append(env, map[string]any{"name": "HOK_KAFKA_TLS_CA_FILE", "value": "/etc/hok/kafka-ca/" + o.cfg.KafkaCACertKey})
			mounts = append(mounts, map[string]any{"name": "kafka-ca", "mountPath": "/etc/hok/kafka-ca", "readOnly": true})
			volumes = append(volumes, map[string]any{"name": "kafka-ca", "secret": map[string]any{"secretName": caSecret}})
		}
		if clientSecret != "" {
			env = append(env,
				map[string]any{"name": "HOK_KAFKA_TLS_CERT_FILE", "value": "/etc/hok/kafka-client/" + o.cfg.KafkaClientCertKey},
				map[string]any{"name": "HOK_KAFKA_TLS_KEY_FILE", "value": "/etc/hok/kafka-client/" + o.cfg.KafkaClientKeyKey},
			)
			mounts = append(mounts, map[string]any{"name": "kafka-client", "mountPath": "/etc/hok/kafka-client", "readOnly": true})
			volumes = append(volumes, map[string]any{"name": "kafka-client", "secret": map[string]any{"secretName": clientSecret}})
		}
	}
	if len(o.cfg.KafkaExtraEnv) > 0 {
		env = append(env, o.cfg.KafkaExtraEnv...)
	}
	return env, mounts, volumes
}

func (o *Operator) buildBridgePDB(ns, name, svcName, crUID string, crossNS bool, srcNS string, ownerRefs []OwnerReference) map[string]any {
	podLabels := o.podSelectorLabels("bridge", svcName)
	metaLabels := o.resourceLabels("bridge", svcName, crUID)
	if crossNS {
		metaLabels["hok.conduktor.io/cross-namespace"] = "true"
		metaLabels["hok.conduktor.io/source-namespace"] = srcNS
	}
	return map[string]any{
		"apiVersion": "policy/v1",
		"kind":       "PodDisruptionBudget",
		"metadata":   childMetaWithLabels(ns, name, metaLabels, ownerRefs),
		"spec": map[string]any{
			"maxUnavailable": 1,
			"selector":       map[string]any{"matchLabels": podLabels},
		},
	}
}

func (o *Operator) podSelectorLabels(component, svcName string) map[string]string {
	m := map[string]string{
		"app.kubernetes.io/part-of":    "http-over-kafka",
		"app.kubernetes.io/managed-by": FieldManager,
		"app.kubernetes.io/component":  component,
		"hok.conduktor.io/service":     svcName,
	}
	if inst := strings.TrimSpace(o.cfg.ReleaseInstance); inst != "" {
		m["app.kubernetes.io/instance"] = inst
	}
	return m
}

func (o *Operator) resourceLabels(component, svcName, crUID string) map[string]string {
	m := o.podSelectorLabels(component, svcName)
	if crUID != "" {
		m[LabelCRUID] = crUID
	}
	return m
}

func childMetaWithLabels(ns, name string, labels map[string]string, ownerRefs []OwnerReference) map[string]any {
	m := map[string]any{
		"name":      name,
		"namespace": ns,
		"labels":    labels,
	}
	if len(ownerRefs) > 0 {
		m["ownerReferences"] = ownerRefs
	}
	return m
}

func withStrimziOwnerRefs(apiVer, kind, ns, name string, labels map[string]string, ownerRefs []OwnerReference, spec any) map[string]any {
	return map[string]any{
		"apiVersion": apiVer,
		"kind":       kind,
		"metadata":   childMetaWithLabels(ns, name, labels, ownerRefs),
		"spec":       spec,
	}
}

func adminProbe(path string, initialDelay, period int) map[string]any {
	return map[string]any{
		"httpGet":             map[string]any{"path": path, "port": "admin"},
		"initialDelaySeconds": initialDelay,
		"periodSeconds":       period,
	}
}

func resolvedServiceName(bs *BridgedService) string {
	if s := strings.TrimSpace(bs.Spec.Service); s != "" {
		return s
	}
	return strings.TrimSpace(bs.Metadata.Name)
}

func crUIDOf(bs *BridgedService) string {
	if u := strings.TrimSpace(bs.Metadata.UID); u != "" {
		return u
	}
	return "cr-" + strings.TrimSpace(bs.Metadata.Name)
}

func normalizeStrimziVer(v string) string {
	switch strings.TrimSpace(v) {
	case "v1beta2", strimzi.APIVersionStrimziV1Beta2:
		return strimzi.APIVersionStrimziV1Beta2
	default:
		return strimzi.APIVersionStrimziV1
	}
}

// defaultDeriverInstance produces a deterministic wire-valid deriver instance
// identifier bounded to <= 48 characters (matching events.New / wire.ValidateName).
func defaultDeriverInstance(svcName string) string {
	cand := "deriver-" + svcName + "-1"
	if len(cand) <= 48 {
		return cand
	}
	sum := sha256.Sum256([]byte(svcName))
	prefix := strings.TrimRight(svcName[:30], "-")
	return "drv-" + prefix + "-" + hex.EncodeToString(sum[:])[:6] + "-1"
}

// qualifyCrossNamespaceUpstream rewrites an unqualified Kubernetes Service URL
// (e.g. "http://billing:8085") declared in crNS into "http://billing.<crNS>.svc:8085"
// when the data-plane pods run in a different namespace (opNS).
func qualifyCrossNamespaceUpstream(rawURL, crNS, opNS string) string {
	if rawURL == "" || crNS == "" || crNS == opNS {
		return rawURL
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL
	}
	host := u.Hostname()
	if host == "" || host == "localhost" || strings.Contains(host, ".") || net.ParseIP(host) != nil {
		return rawURL
	}
	qualified := host + "." + crNS + ".svc"
	if port := u.Port(); port != "" {
		u.Host = net.JoinHostPort(qualified, port)
	} else {
		u.Host = qualified
	}
	return u.String()
}

func cloneLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+3)
	for k, v := range in {
		out[k] = v
	}
	return out
}
