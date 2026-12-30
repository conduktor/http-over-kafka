package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/strimzi"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func cmdStrimzi(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok strimzi", flag.ContinueOnError)
	fs.SetOutput(stderr)
	apiVersionFlag := fs.String("api-version", strimzi.APIVersionStrimziV1, "Strimzi CRD apiVersion: kafka.strimzi.io/v1 (Strimzi 1.0+) or kafka.strimzi.io/v1beta2 (legacy AMQ Streams 2.x)")
	serviceFlag := fs.String("service", "", "service name (when passing a single OpenAPI spec)")
	clusterFlag := fs.String("cluster", strimzi.DefaultCluster, "Strimzi / Red Hat AMQ Streams Kafka cluster name (strimzi.io/cluster label)")
	namespaceFlag := fs.String("namespace", "", "optional Kubernetes/OpenShift namespace on generated CRDs")
	partitionsFlag := fs.Int("partitions", strimzi.DefaultPartitions, "partition count for service command, result, state, and event topics")
	rfFlag := fs.Int("replication-factor", strimzi.DefaultReplicationFactor, "replication factor for generated KafkaTopic resources")
	defaultModeFlag := fs.String("default-mode", "", "optional default delivery mode (sync, observe, or async) matching HOK_DEFAULT_MODE")
	dedupWindowFlag := fs.Duration("dedup-window", events.DefaultDedupWindow, "deriver deduplication window matching HOK_DEDUP_WINDOW")
	usersFlag := fs.Bool("users", true, "emit least-privilege KafkaUser CRDs with simple authorization ACLs")
	authFlag := fs.String("auth", strimzi.AuthTLS, "KafkaUser authentication type: tls or scram-sha-512")
	auditFlag := fs.Bool("audit", true, "also emit a read-only KafkaUser for the mutation auditor")
	auditGroupFlag := fs.String("audit-group", strimzi.DefaultAuditGroup, "consumer group ID for the auditor KafkaUser")
	strictObserveFlag := fs.Bool("strict-observe-acl", false, "grant gateway Write ACL on http.results.<svc> only when the spec declares observe mode")
	strictReplyFlag := fs.Bool("strict-reply-acl", false, "grant literal reply-topic ACLs without Create on http.responses.* (requires -gateway-replicas >= 1)")
	allDeriversFlag := fs.Bool("provision-all-derivers", false, "provision deriver topics and KafkaUser even for services without x-conduktor-event mappings")
	legacyIdempFlag := fs.Bool("legacy-idempotent-write", false, "include legacy cluster IdempotentWrite ACLs for pre-3.0 Kafka brokers")
	userPrefixFlag := fs.String("user-prefix", "hok", "name prefix for generated KafkaUser resources")
	gwPrefixFlag := fs.String("gateway-prefix", "", "StatefulSet pod prefix to pre-create http.responses.<prefix>-<ordinal> topics")
	gwReplicasFlag := fs.Int("gateway-replicas", 0, "number of StatefulSet gateway reply topics to pre-create (0 skips)")
	outFlag := fs.String("out", "", "optional file path to write multi-document YAML output")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok strimzi [flags] <[service=]openapi.yaml>...")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() < 1 {
		fs.Usage()
		return exitUsage
	}
	if *serviceFlag != "" && fs.NArg() > 1 {
		fmt.Fprintln(stderr, "hok strimzi: -service applies to a single spec; use <service>=<path.yaml> for multiple specs")
		return exitUsage
	}

	var defaultMode apispec.Mode
	if strings.TrimSpace(*defaultModeFlag) != "" {
		var err error
		defaultMode, err = apispec.ParseMode(strings.TrimSpace(*defaultModeFlag))
		if err != nil {
			fmt.Fprintf(stderr, "hok strimzi: -default-mode: %v\n", err)
			return exitUsage
		}
	}

	inputs := make([]strimzi.ServiceInput, 0, fs.NArg())
	for _, arg := range fs.Args() {
		svcName, path := "", arg
		if left, right, hasEq := strings.Cut(arg, "="); hasEq && wire.ValidateName("service", left) == nil {
			svcName, path = left, right
		}
		if *serviceFlag != "" {
			svcName = *serviceFlag
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintf(stderr, "hok strimzi: %v\n", err)
			return exitErr
		}
		inputs = append(inputs, strimzi.ServiceInput{
			Service:  svcName,
			Filename: path,
			Raw:      raw,
		})
	}

	bundle, err := strimzi.Generate(strimzi.Options{
		APIVersion:                *apiVersionFlag,
		Cluster:                   *clusterFlag,
		Namespace:                 *namespaceFlag,
		Partitions:                *partitionsFlag,
		ReplicationFactor:         *rfFlag,
		DefaultMode:               defaultMode,
		DedupWindow:               *dedupWindowFlag,
		IncludeUsers:              *usersFlag,
		IncludeAudit:              *auditFlag,
		AuditGroup:                *auditGroupFlag,
		AuthType:                  *authFlag,
		StrictObserveACL:          *strictObserveFlag,
		PreprovisionedRepliesOnly: *strictReplyFlag,
		ProvisionAllDerivers:      *allDeriversFlag,
		LegacyIdempotentWriteACL:  *legacyIdempFlag,
		UserPrefix:                *userPrefixFlag,
		GatewayPrefix:             *gwPrefixFlag,
		GatewayReplicas:           *gwReplicasFlag,
	}, inputs...)
	if err != nil {
		fmt.Fprintf(stderr, "hok strimzi: %v\n", err)
		return exitErr
	}
	rendered, err := bundle.EncodeYAML()
	if err != nil {
		fmt.Fprintf(stderr, "hok strimzi: %v\n", err)
		return exitErr
	}
	if *outFlag != "" {
		if err := os.WriteFile(*outFlag, rendered, 0o600); err != nil {
			fmt.Fprintf(stderr, "hok strimzi: %v\n", err)
			return exitErr
		}
		fmt.Fprintf(stderr, "Wrote %d Strimzi KafkaTopics and %d KafkaUsers to %s\n", len(bundle.Topics), len(bundle.Users), *outFlag)
		return exitOK
	}
	_, _ = stdout.Write(rendered)
	return exitOK
}
