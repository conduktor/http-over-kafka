// Command hok is the unified CLI for http-over-kafka: contract validation,
// smart x-conduktor-event suggestion, AsyncAPI 3.0.0 & JSON Schema generation,
// Schema Registry publishing, Ed25519 key generation, and local dev JWT minting.
package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/fips140"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/devidp"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/schemareg"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

const (
	exitOK    = 0
	exitErr   = 1
	exitUsage = 2
)

// version is stamped at release build time via -ldflags="-X main.version=v0.5.0".
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return exitUsage
	}
	switch args[0] {
	case "-h", "--help", "help":
		printUsage(stdout)
		return exitOK
	case "-v", "--version", "version":
		fipsState := "off"
		if fips140.Enabled() {
			fipsState = "on"
		}
		fmt.Fprintf(stdout, "hok %s (%s, %s/%s, fips140=%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH, fipsState)
		return exitOK
	case "validate":
		return cmdValidate(args[1:], stdout, stderr)
	case "suggest":
		return cmdSuggest(ctx, args[1:], stdout, stderr)
	case "asyncapi":
		return cmdAsyncAPI(args[1:], stdout, stderr)
	case "schemas":
		return cmdSchemas(ctx, args[1:], stdout, stderr)
	case "keygen":
		return cmdKeygen(args[1:], stdout, stderr)
	case "devtoken":
		return cmdDevtoken(args[1:], stdout, stderr)
	case "conduktor":
		return cmdConduktor(args[1:], stdout, stderr)
	case "strimzi":
		return cmdStrimzi(args[1:], stdout, stderr)
	case "httproute", "gateway-api":
		return cmdGatewayAPI(args[1:], stdout, stderr)
	case "dlq":
		return cmdDLQ(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "hok: unknown command %q\n\n", args[0])
		printUsage(stderr)
		return exitUsage
	}
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `Usage: hok <command> [flags] [args]

Commands:
  validate   Validate an OpenAPI contract and inspect mutations, reads, secrets, and events
  suggest    Suggest schema-aware x-conduktor-event mappings for an OpenAPI contract
  asyncapi   Generate an AsyncAPI 3.0.0 contract from one or more OpenAPI specs
  schemas    Print or register derived event JSON Schemas with a Schema Registry
  keygen     Generate an Ed25519 signing/verification key pair for gateway or bridge
  devtoken     Mint a local development caller JWT
  conduktor    Generate Conduktor Self-Service GitOps and Gateway Interceptor manifests
  strimzi      Generate Strimzi / Red Hat AMQ Streams KafkaTopic and least-privilege KafkaUser CRDs
  httproute    Generate Kubernetes Gateway API HTTPRoute manifests from OpenAPI contracts (alias: gateway-api)
  dlq          List, inspect, and idempotently replay event-failures and async dead-letter queues
  version      Print hok CLI version, Go toolchain, and FIPS 140-3 status

Run "hok <command> --help" for command-specific flags.
`)
}

func cmdValidate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (inferred from filename when omitted)")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok validate [-service <name>] <openapi.yaml>")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return exitUsage
	}
	path := fs.Arg(0)
	raw, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(stderr, "hok validate: %v\n", err)
		return exitErr
	}
	service := *serviceFlag
	if service == "" {
		service = suggest.InferServiceName(path, raw)
	}
	svc, err := apispec.Load(service, raw)
	if err != nil {
		fmt.Fprintf(stderr, "hok validate: INVALID: %v\n", err)
		return exitErr
	}

	var mutations, passthroughReads, materializedReads, withEvents []*apispec.Operation
	for _, op := range svc.Operations() {
		switch {
		case op.Transported():
			mutations = append(mutations, op)
			if op.Event != nil {
				withEvents = append(withEvents, op)
			}
		case op.ReadModel != nil:
			materializedReads = append(materializedReads, op)
		default:
			passthroughReads = append(passthroughReads, op)
		}
	}

	fmt.Fprintf(stdout, "Contract OK: service=%s (%s)\n\n", svc.Name(), path)

	fmt.Fprintf(stdout, "Routed Mutations -> Kafka (%s, %s) [%d]:\n",
		wire.CommandTopic(svc.Name()), wire.ResultTopic(svc.Name()), len(mutations))
	if len(mutations) == 0 {
		fmt.Fprintln(stdout, "  (none)")
	} else {
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "  METHOD\tPATH\tOPERATION\tREPLAY\tSECURITY")
		for _, op := range mutations {
			replay := "at-most-once"
			if op.RetrySafe {
				replay = "retry-safe (extension)"
			} else if op.Replayable() {
				replay = "idempotent (HTTP)"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\n",
				op.Method, op.PathTemplate, op.ID, replay, formatSecurity(op.Security))
		}
		_ = tw.Flush()
	}

	fmt.Fprintf(stdout, "\nPassthrough Reads -> Direct HTTP [%d]:\n", len(passthroughReads))
	if len(passthroughReads) == 0 {
		fmt.Fprintln(stdout, "  (none)")
	} else {
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "  METHOD\tPATH\tOPERATION\tSECURITY")
		for _, op := range passthroughReads {
			id := op.ID
			if id == "" {
				id = "-"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n",
				op.Method, op.PathTemplate, id, formatSecurity(op.Security))
		}
		_ = tw.Flush()
	}

	if len(materializedReads) > 0 {
		fmt.Fprintf(stdout, "\nMaterialized Reads -> Kafka Projection [%d]:\n", len(materializedReads))
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "  METHOD\tPATH\tOPERATION\tTOPIC\tSELECTOR\tMERGE\tFALLBACK")
		for _, op := range materializedReads {
			id := op.ID
			if id == "" {
				id = "-"
			}
			rm := op.ReadModel
			selector := rm.Key.String()
			if rm.Collection {
				selector = "collection"
			}
			fallback := fmt.Sprintf("unavail=%s,miss=%s", rm.OnUnavailable, rm.OnMiss)
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				op.Method, op.PathTemplate, id, rm.Topic, selector, rm.Merge, fallback)
		}
		_ = tw.Flush()
	}

	sec := svc.Secrets()
	fmt.Fprintln(stdout, "\nStripped Secrets (never enter Kafka):")
	fmt.Fprintln(stdout, "  Builtin caller headers: authorization, cookie, proxy-authorization, x-api-key")
	fmt.Fprintf(stdout, "  Contract headers:       %s\n", listOrNone(sec.Headers))
	fmt.Fprintf(stdout, "  Contract query params:  %s\n", listOrNone(sec.Query))
	fmt.Fprintf(stdout, "  Contract cookies:       %s\n", listOrNone(sec.Cookies))

	fmt.Fprintf(stdout, "\nDerived Domain Events [%d]:\n", len(withEvents))
	if len(withEvents) == 0 {
		fmt.Fprintln(stdout, "  (none declared)")
	} else {
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "  OPERATION\tON\tTOPIC\tEVENT TYPE\tFORMAT\tKEY\tFIELDS")
		for _, op := range withEvents {
			ev := op.Event
			evFmt := ev.Format
			if evFmt == "" {
				evFmt = apispec.EventFormatJSON
			}
			fmt.Fprintf(tw, "  %s\t%d\t%s\t%s\t%s\t%s\t%s\n",
				op.ID, ev.On, ev.Topic, ev.Type, evFmt, ev.Key.String(), strings.Join(ev.Value.FieldNames(), ","))
		}
		_ = tw.Flush()
	}
	return exitOK
}

func cmdSuggest(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok suggest", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (inferred from filename when omitted)")
	writeFlag := fs.Bool("write", false, "write suggested OpenAPI YAML back to <openapi.yaml> in place")
	diffFlag := fs.Bool("diff", false, "print a unified diff instead of full YAML")
	summaryFlag := fs.Bool("summary", false, "print a summary table of suggested event mappings")
	aiFlag := fs.Bool("ai", false, "enable optional LLM refinement (falls back to deterministic analyzer if invalid)")
	modelFlag := fs.String("model", "", "override HOK_AI_MODEL (default gpt-4o-mini)")
	baseURLFlag := fs.String("base-url", "", "override HOK_AI_BASE_URL (default https://api.openai.com/v1)")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok suggest [-service <name>] [-write] [-diff] [-summary] [-ai] <openapi.yaml>")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return exitUsage
	}
	path := fs.Arg(0)
	raw, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(stderr, "hok suggest: %v\n", err)
		return exitErr
	}

	res, err := suggest.Suggest(ctx, suggest.Options{
		Service:   *serviceFlag,
		Filename:  path,
		Spec:      raw,
		AI:        *aiFlag,
		AIModel:   *modelFlag,
		AIBaseURL: *baseURLFlag,
	})
	if err != nil {
		fmt.Fprintf(stderr, "hok suggest: %v\n", err)
		return exitErr
	}
	for _, w := range res.Warnings {
		fmt.Fprintf(stderr, "hok suggest: warning: %s\n", w)
	}

	switch {
	case *writeFlag:
		perm := os.FileMode(0o644)
		if st, err := os.Stat(path); err == nil {
			perm = st.Mode().Perm()
		}
		if err := os.WriteFile(path, res.YAML, perm); err != nil {
			fmt.Fprintf(stderr, "hok suggest: write %s: %v\n", path, err)
			return exitErr
		}
		fmt.Fprint(stdout, res.SummaryTable())
	case *diffFlag:
		fmt.Fprint(stdout, res.Diff(raw, path))
	case *summaryFlag:
		fmt.Fprint(stdout, res.SummaryTable())
	default:
		_, _ = stdout.Write(res.YAML)
	}
	return exitOK
}

func cmdAsyncAPI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok asyncapi", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (when passing a single OpenAPI spec)")
	formatFlag := fs.String("format", "yaml", "output format: yaml or json")
	outFlag := fs.String("out", "", "optional file path to write output")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok asyncapi [-service <name>] [-format yaml|json] <openapi.yaml>...")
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
		fmt.Fprintln(stderr, "hok asyncapi: -service applies to a single spec; use <service>=<path.yaml> for multiple specs")
		return exitUsage
	}
	format := strings.ToLower(strings.TrimSpace(*formatFlag))
	if format != "yaml" && format != "yml" && format != "json" {
		fmt.Fprintf(stderr, "hok asyncapi: unsupported -format %q (want yaml or json)\n", *formatFlag)
		return exitUsage
	}

	inputs := make([]asyncapi.ServiceInput, 0, fs.NArg())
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
			fmt.Fprintf(stderr, "hok asyncapi: %v\n", err)
			return exitErr
		}
		inputs = append(inputs, asyncapi.ServiceInput{
			Service:  svcName,
			Filename: path,
			Raw:      raw,
		})
	}

	doc, err := asyncapi.Generate(inputs...)
	if err != nil {
		fmt.Fprintf(stderr, "hok asyncapi: %v\n", err)
		return exitErr
	}

	var outBytes []byte
	if format == "json" {
		outBytes, err = doc.MarshalJSON()
	} else {
		outBytes, err = doc.MarshalYAML()
	}
	if err != nil {
		fmt.Fprintf(stderr, "hok asyncapi: encode: %v\n", err)
		return exitErr
	}

	if *outFlag != "" {
		if err := os.WriteFile(*outFlag, outBytes, 0o600); err != nil {
			fmt.Fprintf(stderr, "hok asyncapi: write %s: %v\n", *outFlag, err)
			return exitErr
		}
		return exitOK
	}
	_, _ = stdout.Write(outBytes)
	return exitOK
}

type printedEventSchema struct {
	Subject     string                     `json:"subject"`
	SchemaType  string                     `json:"schemaType,omitempty"`
	Format      apispec.EventFormat        `json:"format,omitempty"`
	Service     string                     `json:"service"`
	OperationID string                     `json:"operationId"`
	Topic       string                     `json:"topic"`
	EventType   string                     `json:"eventType"`
	Source      string                     `json:"source"`
	KeySchema   *asyncapi.JSONSchema       `json:"keySchema,omitempty"`
	Schema      *asyncapi.JSONSchema       `json:"schema,omitempty"`
	AvroSchema  *asyncapi.AvroRecordSchema `json:"avroSchema,omitempty"`
	ProtoSchema string                     `json:"protoSchema,omitempty"`
}

func cmdSchemas(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok schemas", flag.ContinueOnError)
	fs.SetOutput(stderr)
	serviceFlag := fs.String("service", "", "service name (inferred from filename when omitted)")
	formatFlag := fs.String("format", "", "schema format override: json, avro, or protobuf (defaults to x-conduktor-event.format or json)")
	registerFlag := fs.String("register", "", "Schema Registry URL to register derived schemas")
	strategyFlag := fs.String("strategy", "", "subject naming strategy: auto, topic, topic-record, or record")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok schemas [-service <name>] [-format json|avro|protobuf] [-register <registry-url>] [-strategy auto|topic|topic-record|record] <openapi.yaml>")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return exitUsage
	}

	var formatOverride apispec.EventFormat
	if *formatFlag != "" {
		var ferr error
		formatOverride, ferr = apispec.ParseEventFormat(*formatFlag)
		if ferr != nil {
			fmt.Fprintf(stderr, "hok schemas: %v\n", ferr)
			return exitUsage
		}
	}

	path := fs.Arg(0)
	raw, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(stderr, "hok schemas: %v\n", err)
		return exitErr
	}
	service := *serviceFlag
	if service == "" {
		service = suggest.InferServiceName(path, raw)
	}
	svc, err := apispec.Load(service, raw)
	if err != nil {
		fmt.Fprintf(stderr, "hok schemas: %v\n", err)
		return exitErr
	}

	cfg, err := schemareg.ConfigFromEnv()
	if err != nil {
		fmt.Fprintf(stderr, "hok schemas: %v\n", err)
		return exitErr
	}
	if *strategyFlag != "" {
		strategy, err := schemareg.ParseSubjectStrategy(*strategyFlag)
		if err != nil {
			fmt.Fprintf(stderr, "hok schemas: %v\n", err)
			return exitUsage
		}
		cfg.SubjectStrategy = strategy
	}

	if *registerFlag != "" {
		cfg.URL = *registerFlag
		client, err := schemareg.NewClient(cfg)
		if err != nil {
			fmt.Fprintf(stderr, "hok schemas: %v\n", err)
			return exitErr
		}
		regs, err := schemareg.RegisterServiceSchemasWithFormat(ctx, client, svc, raw, formatOverride)
		if err != nil {
			fmt.Fprintf(stderr, "hok schemas: %v\n", err)
			return exitErr
		}
		if len(regs) == 0 {
			fmt.Fprintf(stdout, "No x-conduktor-event mappings declared for service %s.\n", svc.Name())
			return exitOK
		}
		tw := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SUBJECT\tSCHEMA TYPE\tSCHEMA ID\tTOPIC\tEVENT TYPE\tOPERATION")
		for _, r := range regs {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\n", r.Subject, r.SchemaType, r.SchemaID, r.Topic, r.EventType, r.OperationID)
		}
		_ = tw.Flush()
		return exitOK
	}

	derived, err := asyncapi.DeriveEventSchemas(svc, raw)
	if err != nil {
		fmt.Fprintf(stderr, "hok schemas: %v\n", err)
		return exitErr
	}
	topicTypes := map[string]map[string]bool{}
	for _, ev := range derived {
		if topicTypes[ev.Topic] == nil {
			topicTypes[ev.Topic] = map[string]bool{}
		}
		topicTypes[ev.Topic][ev.EventType] = true
	}

	out := make([]printedEventSchema, 0, len(derived))
	for _, ev := range derived {
		subj := schemareg.SubjectForEvent(cfg.SubjectStrategy, ev.Topic, ev.EventType, len(topicTypes[ev.Topic]))
		fmtChoice := ev.Format
		if formatOverride != "" {
			fmtChoice = formatOverride
		}
		if fmtChoice == "" {
			fmtChoice = apispec.EventFormatJSON
		}
		item := printedEventSchema{
			Subject:     subj,
			SchemaType:  schemareg.SchemaTypeForFormat(fmtChoice),
			Format:      fmtChoice,
			Service:     ev.Service,
			OperationID: ev.OperationID,
			Topic:       ev.Topic,
			EventType:   ev.EventType,
			Source:      ev.CloudEventSource,
		}
		switch fmtChoice {
		case apispec.EventFormatAvro:
			rec, _, aerr := ev.AvroSchema()
			if aerr != nil {
				fmt.Fprintf(stderr, "hok schemas: %v\n", aerr)
				return exitErr
			}
			item.AvroSchema = rec
		case apispec.EventFormatProtobuf:
			_, protoText, perr := ev.ProtoSchema()
			if perr != nil {
				fmt.Fprintf(stderr, "hok schemas: %v\n", perr)
				return exitErr
			}
			item.ProtoSchema = protoText
		default:
			item.KeySchema = ev.KeySchema
			item.Schema = ev.PayloadSchema
		}
		out = append(out, item)
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintf(stderr, "hok schemas: %v\n", err)
		return exitErr
	}
	return exitOK
}

func cmdKeygen(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok keygen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	roleFlag := fs.String("role", "", "gateway (signs commands) or bridge (signs responses and results)")
	kidFlag := fs.String("kid", "", "key id, used for rotation (default: <role>-1)")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok keygen -role gateway|bridge [-kid <kid>]")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() != 0 || *roleFlag == "" {
		fs.Usage()
		return exitUsage
	}

	r := identity.Role(*roleFlag)
	kid := *kidFlag
	if kid == "" {
		kid = *roleFlag + "-1"
	}
	signing, trusted, err := identity.Generate(kid)
	if err != nil {
		fmt.Fprintf(stderr, "hok keygen: %v\n", err)
		return exitErr
	}
	if _, err := identity.ParseTrustedKeys(r, trusted); err != nil {
		fmt.Fprintf(stderr, "hok keygen: %v\n", err)
		return exitErr
	}
	fmt.Fprintf(stdout, "%s=%s\n%s=%s\n", identity.SigningKeyEnv(r), signing, identity.TrustedKeysEnv(r), trusted)
	return exitOK
}

func cmdDevtoken(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hok devtoken", flag.ContinueOnError)
	fs.SetOutput(stderr)
	appFlag := fs.String("app", "checkout", "calling application (sub)")
	instanceFlag := fs.String("instance", "", "calling instance (default <app>-1)")
	ttlFlag := fs.Duration("ttl", time.Hour, "token lifetime")
	envFlag := fs.String("env", "deploy/dev-idp.env", "env file with HOK_DEV_IDP_KEY, HOK_JWT_ISSUER, HOK_JWT_AUDIENCE")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: hok devtoken [-app checkout] [-instance checkout-1] [-ttl 1h] [-env deploy/dev-idp.env]")
		fs.PrintDefaults()
	}
	code, ok := parseFlags(fs, args, stdout)
	if !ok {
		return code
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return exitUsage
	}

	instance := *instanceFlag
	if instance == "" {
		instance = *appFlag + "-1"
	}
	envLookup, err := readEnvWithFallback(*envFlag)
	if err != nil {
		fmt.Fprintf(stderr, "hok devtoken: %v\n", err)
		return exitErr
	}
	kid, b64, okCut := strings.Cut(envLookup("HOK_DEV_IDP_KEY"), ":")
	seed, decErr := base64.StdEncoding.DecodeString(b64)
	if !okCut || decErr != nil || len(seed) != ed25519.SeedSize {
		fmt.Fprintln(stderr, "hok devtoken: HOK_DEV_IDP_KEY must be <kid>:<base64 32-byte seed>")
		return exitErr
	}
	tok, err := devidp.Token{
		KeyID:       kid,
		Key:         ed25519.NewKeyFromSeed(seed),
		Issuer:      envLookup("HOK_JWT_ISSUER"),
		Audience:    envLookup("HOK_JWT_AUDIENCE"),
		Application: *appFlag,
		Instance:    instance,
		IssuedAt:    time.Now(),
		TTL:         *ttlFlag,
	}.Sign()
	if err != nil {
		fmt.Fprintf(stderr, "hok devtoken: %v\n", err)
		return exitErr
	}
	fmt.Fprintln(stdout, tok)
	return exitOK
}

// parseFlags allows flags before or after positional arguments and writes
// --help output to stdout with exit code 0.
func parseFlags(fs *flag.FlagSet, args []string, stdout io.Writer) (int, bool) {
	for _, a := range args {
		if a == "--" {
			break
		}
		if a == "-h" || a == "--help" {
			orig := fs.Output()
			fs.SetOutput(stdout)
			fs.Usage()
			fs.SetOutput(orig)
			return exitOK, false
		}
	}
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK, false
		}
		return exitUsage, false
	}
	return exitOK, true
}

type boolFlag interface {
	IsBoolFlag() bool
}

func reorderFlags(fs *flag.FlagSet, args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			name := strings.TrimLeft(a, "-")
			if strings.Contains(name, "=") {
				flags = append(flags, a)
				continue
			}
			f := fs.Lookup(name)
			if f == nil {
				flags = append(flags, a)
				continue
			}
			if bf, ok := f.Value.(boolFlag); ok && bf.IsBoolFlag() {
				flags = append(flags, a)
				continue
			}
			flags = append(flags, a)
			if i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

func formatSecurity(sec [][]string) string {
	if len(sec) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(sec))
	for _, alt := range sec {
		if len(alt) == 0 {
			parts = append(parts, "anonymous")
		} else {
			parts = append(parts, strings.Join(alt, "+"))
		}
	}
	return strings.Join(parts, " | ")
}

func listOrNone(xs []string) string {
	if len(xs) == 0 {
		return "(none)"
	}
	return strings.Join(xs, ", ")
}

func readEnvWithFallback(path string) (func(string) string, error) {
	vals := map[string]string{}
	f, err := os.Open(path)
	if err != nil {
		// Allow pure environment execution when HOK_DEV_IDP_KEY is already set.
		if _, ok := os.LookupEnv("HOK_DEV_IDP_KEY"); ok && errors.Is(err, os.ErrNotExist) {
			return os.Getenv, nil
		}
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if k, v, ok := strings.Cut(line, "="); ok && !strings.HasPrefix(line, "#") {
			vals[k] = v
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return func(k string) string {
		if v, ok := os.LookupEnv(k); ok {
			return v
		}
		return vals[k]
	}, nil
}
