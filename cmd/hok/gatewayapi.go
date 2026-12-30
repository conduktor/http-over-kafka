package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/gatewayapi"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func cmdGatewayAPI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok gateway-api", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (when passing a single OpenAPI spec)")
	namespaceFlag := fs.String("namespace", "", "optional Kubernetes/OpenShift namespace on generated HTTPRoutes")
	parentFlag := fs.String("parent", gatewayapi.DefaultParentName, "parent Gateway resource name")
	parentNSFlag := fs.String("parent-namespace", "", "optional parent Gateway namespace")
	sectionFlag := fs.String("section-name", "", "optional parent Gateway listener sectionName")
	gwSvcFlag := fs.String("gateway-service", gatewayapi.DefaultGatewayService, "Kubernetes Service name of hok-gateway")
	gwNSFlag := fs.String("gateway-namespace", "", "optional Kubernetes namespace of hok-gateway when cross-namespace (requires ReferenceGrant)")
	gwPortFlag := fs.Int("gateway-port", gatewayapi.DefaultGatewayPort, "Kubernetes Service port of hok-gateway")
	defaultModeFlag := fs.String("default-mode", "", "optional default delivery mode (sync, observe, or async) matching HOK_DEFAULT_MODE")
	hostnamesFlag := fs.String("hostnames", "", "comma-separated hostnames (applies when passing a single OpenAPI spec)")
	pathMatchFlag := fs.String("path-match", gatewayapi.PathMatchAuto, "parameterized path matching mode: auto (PathPrefix) or regex (anchored RegularExpression)")
	directReadsFlag := fs.Bool("direct-reads", false, "route unambiguous non-projected GET/HEAD paths directly to the upstream Kubernetes Service")
	upstreamSvcFlag := fs.String("upstream-service", "", "upstream Kubernetes Service[:port] for -direct-reads (single spec)")
	outFlag := fs.String("out", "", "optional file path to write multi-document YAML output")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok gateway-api [flags] <[service=]openapi.yaml>...")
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
	if (*serviceFlag != "" || *hostnamesFlag != "" || *upstreamSvcFlag != "") && fs.NArg() > 1 {
		fmt.Fprintln(stderr, "hok gateway-api: -service, -hostnames, and -upstream-service apply to a single spec")
		return exitUsage
	}

	var defaultMode apispec.Mode
	if strings.TrimSpace(*defaultModeFlag) != "" {
		var err error
		defaultMode, err = apispec.ParseMode(strings.TrimSpace(*defaultModeFlag))
		if err != nil {
			fmt.Fprintf(stderr, "hok gateway-api: -default-mode: %v\n", err)
			return exitUsage
		}
	}

	var hostnames []string
	if strings.TrimSpace(*hostnamesFlag) != "" {
		for h := range strings.SplitSeq(*hostnamesFlag, ",") {
			if t := strings.TrimSpace(h); t != "" {
				hostnames = append(hostnames, t)
			}
		}
	}

	upSvc, upPort, err := parseServicePort(*upstreamSvcFlag)
	if err != nil {
		fmt.Fprintf(stderr, "hok gateway-api: %v\n", err)
		return exitUsage
	}

	inputs := make([]gatewayapi.ServiceInput, 0, fs.NArg())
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
			fmt.Fprintf(stderr, "hok gateway-api: %v\n", err)
			return exitErr
		}
		inputs = append(inputs, gatewayapi.ServiceInput{
			Service:         svcName,
			Filename:        path,
			Raw:             raw,
			Hostnames:       hostnames,
			UpstreamService: upSvc,
			UpstreamPort:    upPort,
		})
	}

	bundle, err := gatewayapi.Generate(gatewayapi.Options{
		Namespace:              *namespaceFlag,
		ParentName:             *parentFlag,
		ParentNamespace:        *parentNSFlag,
		ParentSectionName:      *sectionFlag,
		GatewayService:         *gwSvcFlag,
		GatewayNamespace:       *gwNSFlag,
		GatewayPort:            *gwPortFlag,
		DefaultMode:            defaultMode,
		PathMatchMode:          *pathMatchFlag,
		DirectPassthroughReads: *directReadsFlag,
	}, inputs...)
	if err != nil {
		fmt.Fprintf(stderr, "hok gateway-api: %v\n", err)
		return exitErr
	}
	rendered, err := bundle.EncodeYAML()
	if err != nil {
		fmt.Fprintf(stderr, "hok gateway-api: %v\n", err)
		return exitErr
	}
	if *outFlag != "" {
		if err := os.WriteFile(*outFlag, rendered, 0o600); err != nil {
			fmt.Fprintf(stderr, "hok gateway-api: %v\n", err)
			return exitErr
		}
		fmt.Fprintf(stderr, "Wrote %d Gateway API HTTPRoute manifest(s) to %s\n", len(bundle.Routes), *outFlag)
		return exitOK
	}
	_, _ = stdout.Write(rendered)
	return exitOK
}

func parseServicePort(raw string) (string, int, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", 0, nil
	}
	host, portStr, hasColon := strings.Cut(s, ":")
	if !hasColon {
		return host, 0, nil
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p < 1 || p > 65535 {
		return "", 0, fmt.Errorf("invalid upstream service:port %q", raw)
	}
	return host, p, nil
}
