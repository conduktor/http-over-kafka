package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/dlq"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/schemareg"
)

func cmdDLQ(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		out := stdout
		if len(args) == 0 {
			out = stderr
		}
		fmt.Fprint(out, `Usage: hok dlq <subcommand> [flags]

Subcommands:
  list      List entries in http.event-failures.<service> and/or http.dlq.<service>
  inspect   Inspect one failure/DLQ entry, dereference its Result, and verify Ed25519 authenticity
  replay    Idempotently replay event-failures against a fixed OpenAPI spec, or requeue async-dlq commands

Run "hok dlq <subcommand> --help" for subcommand flags.
`)
		if len(args) == 0 {
			return exitUsage
		}
		return exitOK
	}

	switch args[0] {
	case "list":
		return cmdDLQList(ctx, args[1:], stdout, stderr)
	case "inspect":
		return cmdDLQInspect(ctx, args[1:], stdout, stderr)
	case "replay":
		return cmdDLQReplay(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "hok dlq: unknown subcommand %q (want list, inspect, or replay)\n", args[0])
		return exitUsage
	}
}

func resolveDLQBrokers(brokersFlag string) ([]string, error) {
	if strings.TrimSpace(brokersFlag) != "" {
		var out []string
		for b := range strings.SplitSeq(brokersFlag, ",") {
			if s := strings.TrimSpace(b); s != "" {
				out = append(out, s)
			}
		}
		if len(out) > 0 {
			return out, nil
		}
	}
	return kafkaenv.BrokersFromEnv()
}

func cmdDLQList(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok dlq list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokersFlag := fs.String("brokers", "", "comma-separated Kafka brokers (defaults to KAFKA_BROKERS)")
	serviceFlag := fs.String("service", "", "service name (required)")
	kindFlag := fs.String("kind", "all", "stream kind: all, event-failures, or async-dlq")
	reasonFlag := fs.String("reason", "", "optional filter by failure/DLQ reason")
	reqIDFlag := fs.String("request-id", "", "optional filter by requestId")
	limitFlag := fs.Int("limit", 100, "maximum entries to print")
	jsonFlag := fs.Bool("json", false, "emit JSON array instead of table")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok dlq list -service <name> [-brokers <host:port>] [-kind all|event-failures|async-dlq] [-reason <code>] [-limit 100] [-json]")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if *serviceFlag == "" {
		fs.Usage()
		return exitUsage
	}
	kind, err := dlq.ParseKind(*kindFlag, true)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq list: %v\n", err)
		return exitUsage
	}
	brokers, err := resolveDLQBrokers(*brokersFlag)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq list: %v\n", err)
		return exitErr
	}

	items, err := dlq.List(ctx, dlq.ListOptions{
		Brokers:   brokers,
		Service:   *serviceFlag,
		Kind:      kind,
		Reason:    *reasonFlag,
		RequestID: *reqIDFlag,
		Limit:     *limitFlag,
	})
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq list: %v\n", err)
		return exitErr
	}

	if *jsonFlag {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		_ = enc.Encode(items)
		return exitOK
	}
	if len(items) == 0 {
		fmt.Fprintf(stdout, "No DLQ or event-failure records found for service %s.\n", *serviceFlag)
		return exitOK
	}
	tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "KIND\tPOSITION\tREQUEST ID\tOPERATION\tREASON\tINFO")
	for _, it := range items {
		info := strings.Join(it.Details, "; ")
		if it.Kind == dlq.KindAsyncDLQ {
			info = fmt.Sprintf("attempts=%d", it.Attempts)
		}
		fmt.Fprintf(tw, "%s\t%s[%d]@%d\t%s\t%s\t%s\t%s\n",
			it.Kind, it.Topic, it.Partition, it.Offset, it.RequestID, it.OperationID, it.Reason, info)
	}
	_ = tw.Flush()
	return exitOK
}

func cmdDLQInspect(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok dlq inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokersFlag := fs.String("brokers", "", "comma-separated Kafka brokers (defaults to KAFKA_BROKERS)")
	serviceFlag := fs.String("service", "", "service name (required)")
	kindFlag := fs.String("kind", "all", "stream kind: all, event-failures, or async-dlq")
	reqIDFlag := fs.String("request-id", "", "requestId (ULID) to inspect (required)")
	bodiesFlag := fs.Bool("include-bodies", false, "include raw request and response bodies in output")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok dlq inspect -service <name> -request-id <ulid> [-brokers <host:port>] [-kind event-failures|async-dlq] [-include-bodies]")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if *serviceFlag == "" || *reqIDFlag == "" {
		fs.Usage()
		return exitUsage
	}
	kind, err := dlq.ParseKind(*kindFlag, true)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq inspect: %v\n", err)
		return exitUsage
	}
	brokers, err := resolveDLQBrokers(*brokersFlag)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq inspect: %v\n", err)
		return exitErr
	}

	var bridgeKeys, gatewayKeys identity.TrustedKeys
	if os.Getenv(identity.TrustedKeysEnv(identity.RoleBridge)) != "" {
		bridgeKeys, err = identity.TrustedKeysFromEnv(identity.RoleBridge)
		if err != nil {
			fmt.Fprintf(stderr, "hok dlq inspect: %v\n", err)
			return exitErr
		}
	}
	if os.Getenv(identity.TrustedKeysEnv(identity.RoleGateway)) != "" {
		gatewayKeys, err = identity.TrustedKeysFromEnv(identity.RoleGateway)
		if err != nil {
			fmt.Fprintf(stderr, "hok dlq inspect: %v\n", err)
			return exitErr
		}
	}

	res, err := dlq.Inspect(ctx, dlq.InspectOptions{
		Brokers:       brokers,
		Service:       *serviceFlag,
		Kind:          kind,
		RequestID:     *reqIDFlag,
		BridgeKeys:    bridgeKeys,
		GatewayKeys:   gatewayKeys,
		IncludeBodies: *bodiesFlag,
	})
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq inspect: %v\n", err)
		return exitErr
	}

	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)
	return exitOK
}

func cmdDLQReplay(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok dlq replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokersFlag := fs.String("brokers", "", "comma-separated Kafka brokers (defaults to KAFKA_BROKERS)")
	serviceFlag := fs.String("service", "", "service name (required)")
	kindFlag := fs.String("kind", "event-failures", "stream kind to replay: event-failures or async-dlq")
	specFlag := fs.String("spec", "", "path to fixed OpenAPI YAML contract (required for event-failures)")
	reasonFlag := fs.String("reason", "", "optional filter by failure/DLQ reason")
	reqIDFlag := fs.String("request-id", "", "optional single requestId to replay")
	replayTagFlag := fs.String("replay-tag", "dlq-replay", "idempotency key suffix tag when requeuing async-dlq commands")
	ttlFlag := fs.Duration("ttl", 5*time.Minute, "command TTL when requeuing async-dlq commands")
	dryRunFlag := fs.Bool("dry-run", false, "preview replay actions without producing records to Kafka")
	jsonFlag := fs.Bool("json", false, "emit JSON report")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok dlq replay -service <name> [-kind event-failures|async-dlq] [-spec <openapi.yaml>] [-reason <code>] [-request-id <ulid>] [-dry-run]")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if *serviceFlag == "" {
		fs.Usage()
		return exitUsage
	}
	kind, err := dlq.ParseKind(*kindFlag, false)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
		return exitUsage
	}
	brokers, err := resolveDLQBrokers(*brokersFlag)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
		return exitErr
	}
	bridgeKeys, err := identity.TrustedKeysFromEnv(identity.RoleBridge)
	if err != nil {
		fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
		return exitErr
	}

	var report *dlq.ReplayReport
	if kind == dlq.KindEventFailures {
		if *specFlag == "" {
			fmt.Fprintln(stderr, "hok dlq replay: -spec <openapi.yaml> is required for -kind event-failures")
			return exitUsage
		}
		rawSpec, rerr := os.ReadFile(*specFlag)
		if rerr != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", rerr)
			return exitErr
		}
		svc, lerr := apispec.Load(*serviceFlag, rawSpec)
		if lerr != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", lerr)
			return exitErr
		}
		var gatewayKeys identity.TrustedKeys
		if os.Getenv(identity.TrustedKeysEnv(identity.RoleGateway)) != "" {
			gatewayKeys, err = identity.TrustedKeysFromEnv(identity.RoleGateway)
			if err != nil {
				fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
				return exitErr
			}
		}
		sr, srErr := schemareg.ClientFromEnv()
		if srErr != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", srErr)
			return exitErr
		}
		wf, wfErr := schemareg.WireFormatFromEnv()
		if wfErr != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", wfErr)
			return exitErr
		}
		var (
			regs      []schemareg.Registration
			srBaseURL string
		)
		if sr != nil && !*dryRunFlag {
			srBaseURL = sr.BaseURL()
			wf = sr.WireFormat()
			regs, err = schemareg.RegisterServiceSchemas(ctx, sr, svc, rawSpec)
			if err != nil {
				fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
				return exitErr
			}
		}
		enc, eerr := schemareg.BuildPayloadEncoder(svc, rawSpec, regs, srBaseURL, wf)
		if eerr != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", eerr)
			return exitErr
		}

		report, err = dlq.ReplayEventFailures(ctx, dlq.ReplayEventOptions{
			Brokers:     brokers,
			Service:     *serviceFlag,
			Spec:        svc,
			Encoder:     enc,
			BridgeKeys:  bridgeKeys,
			GatewayKeys: gatewayKeys,
			Reason:      *reasonFlag,
			RequestID:   *reqIDFlag,
			DryRun:      *dryRunFlag,
		})
		if err != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
			return exitErr
		}
	} else {
		var gwSigner *identity.Signer
		if !*dryRunFlag {
			gwSigner, err = identity.SignerFromEnv(identity.RoleGateway)
			if err != nil {
				fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
				return exitErr
			}
		}
		report, err = dlq.ReplayAsyncDLQ(ctx, dlq.ReplayAsyncOptions{
			Brokers:       brokers,
			Service:       *serviceFlag,
			BridgeKeys:    bridgeKeys,
			GatewaySigner: gwSigner,
			Reason:        *reasonFlag,
			RequestID:     *reqIDFlag,
			ReplayTag:     *replayTagFlag,
			CommandTTL:    *ttlFlag,
			DryRun:        *dryRunFlag,
		})
		if err != nil {
			fmt.Fprintf(stderr, "hok dlq replay: %v\n", err)
			return exitErr
		}
	}

	if *jsonFlag {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
		return exitOK
	}

	modeStr := "LIVE"
	if report.DryRun {
		modeStr = "DRY-RUN"
	}
	fmt.Fprintf(stdout, "DLQ Replay [%s] service=%s kind=%s inspected=%d replayed=%d skipped_dedup=%d skipped_unauthentic=%d failed=%d\n",
		modeStr, report.Service, report.Kind, report.Inspected, report.Replayed,
		report.SkippedAlreadyDerived, report.SkippedNotAuthentic, report.Failed)
	for _, it := range report.Items {
		fmt.Fprintf(stdout, "  - %s (%s): %s", it.RequestID, it.OperationID, it.Status)
		if it.Topic != "" {
			fmt.Fprintf(stdout, " -> %s", it.Topic)
		}
		if it.Detail != "" {
			fmt.Fprintf(stdout, " [%s]", it.Detail)
		}
		fmt.Fprintln(stdout)
	}
	return exitOK
}
