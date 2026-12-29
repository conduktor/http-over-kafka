package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/conduktor"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func cmdConduktor(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok conduktor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (when passing a single OpenAPI spec)")
	clusterFlag := fs.String("cluster", conduktor.DefaultCluster, "Conduktor Console Kafka cluster ID")
	ownerFlag := fs.String("owner", conduktor.DefaultOwner, "Conduktor Console owning group technical ID")
	envFlag := fs.String("env", conduktor.DefaultEnvironment, "deployment environment suffix for ApplicationInstance")
	partitionsFlag := fs.Int("partitions", conduktor.DefaultPartitions, "partition count for service command, result, state, and event topics")
	rfFlag := fs.Int("replication-factor", conduktor.DefaultReplicationFactor, "replication factor for generated Kafka topics")
	protectFlag := fs.Bool("protect", true, "also emit gateway/v2 Interceptor manifests for JSON Schema data quality and dynamic PII masking")
	maskFieldsFlag := fs.String("mask-fields", "", "comma-separated extra event fields to mask (merged with auto-detected PII fields)")
	maskUserFlag := fs.String("mask-username", "", "Gateway consumer principal username to target with PII masking (default \"ai-agent\" unless -mask-vcluster is set)")
	maskVClusterFlag := fs.String("mask-vcluster", "", "optional Conduktor Gateway virtual cluster scope for PII masking interceptor")
	outFlag := fs.String("out", "", "optional file path to write multi-document YAML output")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok conduktor [flags] <openapi.yaml>...")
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
	if *partitionsFlag < 1 {
		fmt.Fprintf(stderr, "hok conduktor: -partitions must be >= 1 (got %d)\n", *partitionsFlag)
		return exitUsage
	}
	if *rfFlag < 1 {
		fmt.Fprintf(stderr, "hok conduktor: -replication-factor must be >= 1 (got %d)\n", *rfFlag)
		return exitUsage
	}
	if *serviceFlag != "" && fs.NArg() > 1 {
		fmt.Fprintln(stderr, "hok conduktor: -service applies to a single spec; use <service>=<path.yaml> for multiple specs")
		return exitUsage
	}

	var extraMaskFields []string
	if strings.TrimSpace(*maskFieldsFlag) != "" {
		for f := range strings.SplitSeq(*maskFieldsFlag, ",") {
			if trimmed := strings.TrimSpace(f); trimmed != "" {
				extraMaskFields = append(extraMaskFields, trimmed)
			}
		}
	}

	inputs := make([]conduktor.ServiceInput, 0, fs.NArg())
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
			fmt.Fprintf(stderr, "hok conduktor: %v\n", err)
			return exitErr
		}
		inputs = append(inputs, conduktor.ServiceInput{
			Service:  svcName,
			Filename: path,
			Raw:      raw,
		})
	}

	bundle, err := conduktor.Generate(conduktor.Options{
		Cluster:           *clusterFlag,
		Owner:             *ownerFlag,
		Environment:       *envFlag,
		Partitions:        *partitionsFlag,
		ReplicationFactor: *rfFlag,
		Protect:           *protectFlag,
		MaskFields:        extraMaskFields,
		MaskUsername:      *maskUserFlag,
		MaskVCluster:      *maskVClusterFlag,
	}, inputs...)
	if err != nil {
		fmt.Fprintf(stderr, "hok conduktor: %v\n", err)
		return exitErr
	}

	outBytes, err := bundle.MarshalYAML()
	if err != nil {
		fmt.Fprintf(stderr, "hok conduktor: encode: %v\n", err)
		return exitErr
	}

	if *outFlag != "" {
		if err := os.WriteFile(*outFlag, outBytes, 0o600); err != nil {
			fmt.Fprintf(stderr, "hok conduktor: write %s: %v\n", *outFlag, err)
			return exitErr
		}
		return exitOK
	}
	_, _ = stdout.Write(outBytes)
	return exitOK
}
