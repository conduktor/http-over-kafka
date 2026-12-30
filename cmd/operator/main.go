// Command operator reconciles BridgedService (hok.conduktor.io/v1alpha1)
// custom resources into per-service Bridge and Deriver Deployments, PDBs,
// Strimzi KafkaTopics/KafkaUsers, Gateway API HTTPRoutes, and shared Gateway
// OpenAPI ConfigMaps via Kubernetes Server-Side Apply.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/operator"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(); err != nil {
		slog.Error("operator stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	logger, err := telemetry.LoggerFromEnv()
	if err != nil {
		return err
	}
	brokers, err := kafkaenv.BrokersFromEnv()
	if err != nil {
		return err
	}

	partitions := 6
	if v := strings.TrimSpace(os.Getenv("HOK_PARTITIONS")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return fmt.Errorf("HOK_PARTITIONS %q: want a positive integer", v)
		}
		partitions = n
	}

	gatewayPort := 8080
	if v := strings.TrimSpace(os.Getenv("HOK_GATEWAY_PORT")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 65535 {
			return fmt.Errorf("HOK_GATEWAY_PORT %q: want port 1..65535", v)
		}
		gatewayPort = n
	}

	interval := 5 * time.Second
	if v := strings.TrimSpace(os.Getenv("HOK_OPERATOR_INTERVAL")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return fmt.Errorf("HOK_OPERATOR_INTERVAL %q: want a positive duration", v)
		}
		interval = d
	}

	parseBoolEnv := func(key string) (bool, error) {
		v := strings.TrimSpace(os.Getenv(key))
		if v == "" {
			return false, nil
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			return false, fmt.Errorf("%s %q: %w", key, v, err)
		}
		return b, nil
	}

	openshiftRestricted, err := parseBoolEnv("HOK_OPENSHIFT_RESTRICTED")
	if err != nil {
		return err
	}
	manageStrimzi, err := parseBoolEnv("HOK_MANAGE_STRIMZI")
	if err != nil {
		return err
	}
	manageGatewayAPI, err := parseBoolEnv("HOK_MANAGE_GATEWAY_API")
	if err != nil {
		return err
	}
	kafkaChildTLS, err := parseBoolEnv("HOK_KAFKA_CHILD_TLS")
	if err != nil {
		return err
	}

	var kafkaExtraEnv []map[string]any
	if raw := strings.TrimSpace(os.Getenv("HOK_KAFKA_EXTRA_ENV_JSON")); raw != "" && raw != "[]" && raw != "null" {
		if err := json.Unmarshal([]byte(raw), &kafkaExtraEnv); err != nil {
			return fmt.Errorf("HOK_KAFKA_EXTRA_ENV_JSON: %w", err)
		}
	}
	var kafkaExtraEnvFrom []map[string]any
	if raw := strings.TrimSpace(os.Getenv("HOK_KAFKA_EXTRA_ENV_FROM_JSON")); raw != "" && raw != "[]" && raw != "null" {
		if err := json.Unmarshal([]byte(raw), &kafkaExtraEnvFrom); err != nil {
			return fmt.Errorf("HOK_KAFKA_EXTRA_ENV_FROM_JSON: %w", err)
		}
	}

	var staticServices []string
	for entry := range strings.SplitSeq(os.Getenv("HOK_STATIC_SERVICES"), ",") {
		if s := strings.TrimSpace(entry); s != "" {
			staticServices = append(staticServices, s)
		}
	}
	var watchNamespaces []string
	for entry := range strings.SplitSeq(os.Getenv("HOK_WATCH_NAMESPACES"), ",") {
		if s := strings.TrimSpace(entry); s != "" {
			watchNamespaces = append(watchNamespaces, s)
		}
	}

	specsCM := strings.TrimSpace(os.Getenv("HOK_DYNAMIC_SPECS_CONFIGMAP"))
	if specsCM == "" {
		specsCM = strings.TrimSpace(os.Getenv("HOK_GATEWAY_SPECS_CONFIGMAP"))
	}

	kube, err := operator.NewKubeClient(operator.KubeConfig{
		BaseURL:   os.Getenv("HOK_KUBE_API_URL"),
		Token:     os.Getenv("HOK_KUBE_TOKEN"),
		TokenFile: os.Getenv("HOK_KUBE_TOKEN_FILE"),
		CAFile:    os.Getenv("HOK_KUBE_CA_FILE"),
	})
	if err != nil {
		return err
	}

	// Reuse one shared Kafka admin client across reconcile passes and services.
	var (
		kafkaMu sync.Mutex
		kafkaCl *kgo.Client
	)
	defer func() {
		kafkaMu.Lock()
		if kafkaCl != nil {
			kafkaCl.Close()
		}
		kafkaMu.Unlock()
	}()

	ensureCmdTopic := func(tctx context.Context, svc string, parts int) error {
		kafkaMu.Lock()
		cl := kafkaCl
		if cl == nil {
			opts, err := kafkaenv.ClientOptsFromEnv(brokers)
			if err != nil {
				kafkaMu.Unlock()
				return err
			}
			cl, err = kgo.NewClient(opts...)
			if err != nil {
				kafkaMu.Unlock()
				return err
			}
			kafkaCl = cl
		}
		kafkaMu.Unlock()

		cctx, cancel := context.WithTimeout(tctx, 10*time.Second)
		defer cancel()
		//nolint:gosec // G115: validated positive partition count bounded to int32 range.
		return kafkaenv.EnsureTopics(cctx, kadm.NewClient(cl), kafkaenv.CommandTopic(svc, int32(parts)))
	}

	op := operator.New(operator.Config{
		Namespace:                    os.Getenv("HOK_NAMESPACE"),
		WatchNamespaces:              watchNamespaces,
		ReleaseInstance:              os.Getenv("HOK_RELEASE_INSTANCE"),
		StaticServices:               staticServices,
		ManageStrimzi:                manageStrimzi,
		ManageGatewayAPI:             manageGatewayAPI,
		KafkaBrokers:                 strings.Join(brokers, ","),
		KafkaPartitions:              partitions,
		BridgeImage:                  os.Getenv("HOK_BRIDGE_IMAGE"),
		DeriverImage:                 os.Getenv("HOK_DERIVER_IMAGE"),
		BridgeSigningSecret:          os.Getenv("HOK_BRIDGE_SIGNING_SECRET"),
		BridgeSigningSecretKey:       os.Getenv("HOK_BRIDGE_SIGNING_SECRET_KEY"),
		TrustedKeysSecret:            os.Getenv("HOK_TRUSTED_KEYS_SECRET"),
		TrustedGatewayPublicKeys:     os.Getenv("HOK_TRUSTED_GATEWAY_PUBLIC_KEYS"),
		TrustedBridgePublicKeys:      os.Getenv("HOK_TRUSTED_BRIDGE_PUBLIC_KEYS"),
		UpstreamCredentialsSecret:    os.Getenv("HOK_UPSTREAM_CREDENTIALS_SECRET"),
		UpstreamCredentialsSecretKey: os.Getenv("HOK_UPSTREAM_CREDENTIALS_SECRET_KEY"),
		GatewayService:               os.Getenv("HOK_GATEWAY_SERVICE"),
		GatewayPort:                  gatewayPort,
		GatewaySpecsConfigMap:        specsCM,
		BridgeServiceAccount:         os.Getenv("HOK_BRIDGE_SERVICE_ACCOUNT"),
		DeriverServiceAccount:        os.Getenv("HOK_DERIVER_SERVICE_ACCOUNT"),
		KafkaTLSEnabled:              kafkaChildTLS,
		KafkaCASecretName:            os.Getenv("HOK_KAFKA_CA_SECRET"),
		KafkaCACertKey:               os.Getenv("HOK_KAFKA_CA_KEY"),
		KafkaClientSecretName:        os.Getenv("HOK_KAFKA_CLIENT_SECRET"),
		KafkaClientCertKey:           os.Getenv("HOK_KAFKA_CLIENT_CERT_KEY"),
		KafkaClientKeyKey:            os.Getenv("HOK_KAFKA_CLIENT_KEY_KEY"),
		KafkaExtraEnv:                kafkaExtraEnv,
		KafkaExtraEnvFrom:            kafkaExtraEnvFrom,
		OpenShiftRestricted:          openshiftRestricted,
		LogFormat:                    os.Getenv("HOK_LOG_FORMAT"),
		LogLevel:                     os.Getenv("HOK_LOG_LEVEL"),
		SpecWatchInterval:            os.Getenv("HOK_SPEC_WATCH_INTERVAL"),
		ReconcileInterval:            interval,
		EnsureCommandTopic:           ensureCmdTopic,
		Logger:                       logger,
	}, kube)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	adminAddr := strings.TrimSpace(os.Getenv("HOK_ADMIN_ADDR"))
	if adminAddr == "" {
		adminAddr = ":9080"
	}

	runCtx, stopRun := context.WithCancel(context.Background())
	defer stopRun()
	runErr := make(chan error, 1)
	go func() { runErr <- op.Run(runCtx) }()

	admin := &http.Server{
		Addr:              adminAddr,
		Handler:           adminHandler(op),
		ReadHeaderTimeout: 5 * time.Second,
	}
	adminErr := make(chan error, 1)
	go func() { adminErr <- admin.ListenAndServe() }()
	logger.Info("operator listening", "admin", adminAddr)

	select {
	case <-ctx.Done():
	case err := <-adminErr:
		stopRun()
		return errors.Join(err, <-runErr)
	case err := <-runErr:
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Shutdown(sctx)
		return err
	}

	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	aerr := admin.Shutdown(sctx)
	stopRun()
	return errors.Join(aerr, <-runErr)
}

func adminHandler(op *operator.Operator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !op.Ready() {
			http.Error(w, "operator not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	metrics := op.MetricsHandler()
	mux.Handle("GET /metrics", metrics)
	mux.Handle("HEAD /metrics", metrics)
	return mux
}
