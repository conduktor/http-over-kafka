// Package dlq provides Day-2 operational inspection and idempotent replay for
// http.event-failures.<service> and http.dlq.<service>.
package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/audit"
	"github.com/conduktor/http-over-kafka/internal/events"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Kind selects which dead-letter / failure topic to operate on.
type Kind string

const (
	KindEventFailures Kind = "event-failures"
	KindAsyncDLQ      Kind = "async-dlq"
	KindAll           Kind = "all"
)

// ParseKind validates a DLQ stream kind ("event-failures", "async-dlq", or "all").
func ParseKind(s string, allowAll bool) (Kind, error) {
	switch Kind(strings.ToLower(strings.TrimSpace(s))) {
	case "", KindEventFailures:
		return KindEventFailures, nil
	case KindAsyncDLQ, "dlq", "async":
		return KindAsyncDLQ, nil
	case KindAll:
		if !allowAll {
			return "", errors.New("dlq: kind \"all\" is only valid for list")
		}
		return KindAll, nil
	default:
		return "", fmt.Errorf("dlq: unknown kind %q (want event-failures or async-dlq)", s)
	}
}

// ListedRecord summarizes one entry in http.event-failures.<service> or http.dlq.<service>.
type ListedRecord struct {
	Kind        Kind      `json:"kind"`
	Topic       string    `json:"topic"`
	Partition   int32     `json:"partition"`
	Offset      int64     `json:"offset"`
	Timestamp   time.Time `json:"timestamp"`
	Service     string    `json:"service"`
	RequestID   string    `json:"requestId,omitempty"`
	OperationID string    `json:"operationId,omitempty"`
	Reason      string    `json:"reason"`
	Attempts    int       `json:"attempts,omitempty"`
	Details     []string  `json:"details,omitempty"`
}

// ListOptions configures List.
type ListOptions struct {
	Brokers   []string
	Service   string
	Kind      Kind
	Reason    string
	RequestID string
	Limit     int
}

// List reads committed records up to current end offsets from the requested DLQ
// stream(s) of a service. Missing topics return empty results without error.
func List(ctx context.Context, opts ListOptions) ([]ListedRecord, error) {
	if err := wire.ValidateName("service", opts.Service); err != nil {
		return nil, err
	}
	if len(opts.Brokers) == 0 {
		return nil, errors.New("dlq: brokers are required")
	}
	kind := opts.Kind
	if kind == "" {
		kind = KindAll
	}

	var out []ListedRecord
	if kind == KindAll || kind == KindEventFailures {
		recs, err := readTopicToEnd(ctx, opts.Brokers, events.FailureTopic(opts.Service))
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			var f events.Failure
			if json.Unmarshal(r.Value, &f) != nil {
				continue
			}
			if opts.Reason != "" && f.Reason != opts.Reason {
				continue
			}
			if opts.RequestID != "" && f.RequestID != opts.RequestID {
				continue
			}
			out = append(out, ListedRecord{
				Kind:        KindEventFailures,
				Topic:       r.Topic,
				Partition:   r.Partition,
				Offset:      r.Offset,
				Timestamp:   r.Timestamp.UTC(),
				Service:     opts.Service,
				RequestID:   f.RequestID,
				OperationID: f.OperationID,
				Reason:      f.Reason,
				Details:     f.Details,
			})
		}
	}
	if kind == KindAll || kind == KindAsyncDLQ {
		recs, err := readTopicToEnd(ctx, opts.Brokers, wire.DLQTopic(opts.Service))
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			d, err := wire.DecodeDLQUnverified(r)
			if err != nil {
				continue
			}
			if opts.Reason != "" && d.Reason != opts.Reason {
				continue
			}
			if opts.RequestID != "" && d.Command.RequestID != opts.RequestID {
				continue
			}
			out = append(out, ListedRecord{
				Kind:        KindAsyncDLQ,
				Topic:       r.Topic,
				Partition:   r.Partition,
				Offset:      r.Offset,
				Timestamp:   d.FailedAt.UTC(),
				Service:     opts.Service,
				RequestID:   d.Command.RequestID,
				OperationID: d.Command.OperationID,
				Reason:      d.Reason,
				Attempts:    d.Attempts,
			})
		}
	}

	slices.SortFunc(out, func(a, b ListedRecord) int {
		if c := a.Timestamp.Compare(b.Timestamp); c != 0 {
			return c
		}
		if a.Partition != b.Partition {
			return int(a.Partition - b.Partition)
		}
		if a.Offset < b.Offset {
			return -1
		}
		if a.Offset > b.Offset {
			return 1
		}
		return 0
	})
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

// InspectedRecord provides full dereferenced details and cryptographic
// authenticity verification for a single failure or DLQ entry.
type InspectedRecord struct {
	Kind           Kind             `json:"kind"`
	Topic          string           `json:"topic"`
	Partition      int32            `json:"partition"`
	Offset         int64            `json:"offset"`
	Service        string           `json:"service"`
	RequestID      string           `json:"requestId,omitempty"`
	OperationID    string           `json:"operationId,omitempty"`
	Reason         string           `json:"reason"`
	Details        []string         `json:"details,omitempty"`
	Attempts       int              `json:"attempts,omitempty"`
	FailedAt       time.Time        `json:"failedAt,omitzero"`
	Authenticity   string           `json:"authenticity"`
	AuthError      string           `json:"authError,omitempty"`
	Caller         *wire.Caller     `json:"caller,omitempty"`
	Method         string           `json:"method,omitempty"`
	Path           string           `json:"path,omitempty"`
	IdempotencyKey string           `json:"idempotencyKey,omitempty"`
	Status         int              `json:"status,omitempty"`
	Fault          wire.Fault       `json:"fault,omitempty"`
	ResultPosition *events.Position `json:"resultPosition,omitempty"`
	RequestBody    string           `json:"requestBody,omitempty"`
	ResponseBody   string           `json:"responseBody,omitempty"`
}

// InspectOptions configures Inspect.
type InspectOptions struct {
	Brokers       []string
	Service       string
	Kind          Kind
	RequestID     string
	BridgeKeys    identity.TrustedKeys
	GatewayKeys   identity.TrustedKeys
	IncludeBodies bool
}

// Inspect locates one record by RequestID in http.event-failures.<service> or
// http.dlq.<service>, dereferences any linked Result, and checks its Ed25519 signature.
func Inspect(ctx context.Context, opts InspectOptions) (*InspectedRecord, error) {
	if err := wire.ValidateName("service", opts.Service); err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.RequestID) == "" {
		return nil, errors.New("dlq inspect: -request-id is required")
	}
	kind := opts.Kind
	if kind == "" || kind == KindAll {
		// Search event-failures first, then async-dlq.
		if got, err := inspectEventFailure(ctx, opts); err == nil && got != nil {
			return got, nil
		}
		if got, err := inspectAsyncDLQ(ctx, opts); err == nil && got != nil {
			return got, nil
		}
		return nil, fmt.Errorf("dlq inspect: requestId %q not found in %s or %s",
			opts.RequestID, events.FailureTopic(opts.Service), wire.DLQTopic(opts.Service))
	}
	if kind == KindEventFailures {
		got, err := inspectEventFailure(ctx, opts)
		if err != nil {
			return nil, err
		}
		if got == nil {
			return nil, fmt.Errorf("dlq inspect: requestId %q not found in %s", opts.RequestID, events.FailureTopic(opts.Service))
		}
		return got, nil
	}
	got, err := inspectAsyncDLQ(ctx, opts)
	if err != nil {
		return nil, err
	}
	if got == nil {
		return nil, fmt.Errorf("dlq inspect: requestId %q not found in %s", opts.RequestID, wire.DLQTopic(opts.Service))
	}
	return got, nil
}

func inspectEventFailure(ctx context.Context, opts InspectOptions) (*InspectedRecord, error) {
	recs, err := readTopicToEnd(ctx, opts.Brokers, events.FailureTopic(opts.Service))
	if err != nil {
		return nil, err
	}
	var matched *kgo.Record
	var failEntry events.Failure
	for _, r := range recs {
		var f events.Failure
		if json.Unmarshal(r.Value, &f) == nil && f.RequestID == opts.RequestID {
			matched = r
			failEntry = f
		}
	}
	if matched == nil {
		return nil, nil
	}

	out := &InspectedRecord{
		Kind:           KindEventFailures,
		Topic:          matched.Topic,
		Partition:      matched.Partition,
		Offset:         matched.Offset,
		Service:        opts.Service,
		RequestID:      failEntry.RequestID,
		OperationID:    failEntry.OperationID,
		Reason:         failEntry.Reason,
		Details:        failEntry.Details,
		Authenticity:   audit.Unverified,
		ResultPosition: &failEntry.Result,
	}

	resRec, fetchErr := fetchRecordAtPosition(ctx, opts.Brokers, failEntry.Result)
	if fetchErr != nil {
		out.AuthError = "referenced result record fetch failed: " + fetchErr.Error()
		return out, nil //nolint:nilerr // return partial failure metadata with explicit AuthError when result retention expired
	}
	if resRec == nil {
		out.AuthError = "referenced result record unavailable"
		return out, nil
	}
	res, authState, authErr := decodeAndVerifyResult(resRec, opts.Service, opts.BridgeKeys, opts.GatewayKeys)
	out.Authenticity = authState
	out.AuthError = authErr
	if res != nil {
		c := res.Command.Caller
		out.Caller = &c
		out.Method = res.Command.Method
		out.Path = res.Command.Path
		out.IdempotencyKey = res.Command.IdempotencyKey
		out.FailedAt = res.CompletedAt
		out.Status = res.Response.Status
		if res.Response.UpstreamStatus != 0 {
			out.Status = res.Response.UpstreamStatus
		}
		out.Fault = res.Response.Fault
		if opts.IncludeBodies {
			out.RequestBody = string(res.Command.Body.Bytes())
			out.ResponseBody = string(res.Response.Body.Bytes())
		}
	}
	return out, nil
}

func inspectAsyncDLQ(ctx context.Context, opts InspectOptions) (*InspectedRecord, error) {
	recs, err := readTopicToEnd(ctx, opts.Brokers, wire.DLQTopic(opts.Service))
	if err != nil {
		return nil, err
	}
	var matched *kgo.Record
	var entry wire.DLQEntry
	for _, r := range recs {
		d, derr := wire.DecodeDLQUnverified(r)
		if derr == nil && d.Command.RequestID == opts.RequestID {
			matched = r
			entry = d
		}
	}
	if matched == nil {
		return nil, nil
	}

	authState := audit.Unverified
	var authErr string
	if !opts.BridgeKeys.IsZero() {
		if _, verr := wire.DecodeDLQ(matched, opts.BridgeKeys); verr != nil {
			authState = audit.NotAuthentic
			authErr = verr.Error()
		} else {
			authState = audit.Authentic
		}
	}

	c := entry.Command.Caller
	out := &InspectedRecord{
		Kind:           KindAsyncDLQ,
		Topic:          matched.Topic,
		Partition:      matched.Partition,
		Offset:         matched.Offset,
		Service:        opts.Service,
		RequestID:      entry.Command.RequestID,
		OperationID:    entry.Command.OperationID,
		Reason:         entry.Reason,
		Attempts:       entry.Attempts,
		FailedAt:       entry.FailedAt,
		Authenticity:   authState,
		AuthError:      authErr,
		Caller:         &c,
		Method:         entry.Command.Method,
		Path:           entry.Command.Path,
		IdempotencyKey: entry.Command.IdempotencyKey,
		Status:         entry.LastResponse.Status,
		Fault:          entry.LastResponse.Fault,
	}
	if opts.IncludeBodies {
		out.RequestBody = string(entry.Command.Body.Bytes())
		out.ResponseBody = string(entry.LastResponse.Body.Bytes())
	}
	return out, nil
}

// ReplayItem describes the replay outcome for one record.
type ReplayItem struct {
	RequestID    string `json:"requestId"`
	NewRequestID string `json:"newRequestId,omitempty"`
	OperationID  string `json:"operationId,omitempty"`
	Topic        string `json:"topic,omitempty"`
	EventType    string `json:"eventType,omitempty"`
	Status       string `json:"status"`
	Detail       string `json:"detail,omitempty"`
}

// ReplayReport summarizes an operator replay run.
type ReplayReport struct {
	Kind                  Kind         `json:"kind"`
	Service               string       `json:"service"`
	DryRun                bool         `json:"dryRun"`
	Inspected             int          `json:"inspected"`
	Replayed              int          `json:"replayed"`
	SkippedAlreadyDerived int          `json:"skippedAlreadyDerived,omitempty"`
	SkippedNotAuthentic   int          `json:"skippedNotAuthentic,omitempty"`
	Failed                int          `json:"failed,omitempty"`
	Items                 []ReplayItem `json:"items"`
}

// ReplayEventOptions configures idempotent replay of http.event-failures.<service>.
type ReplayEventOptions struct {
	Brokers     []string
	Service     string
	Spec        *apispec.Service
	Encoder     events.PayloadEncoder
	BridgeKeys  identity.TrustedKeys
	GatewayKeys identity.TrustedKeys
	Reason      string
	RequestID   string
	Partitions  int32
	DedupWindow time.Duration
	DryRun      bool
}

// ReplayEventFailures re-evaluates failed event derivations against an updated
// OpenAPI spec, verifying Ed25519 Result authenticity, skipping any requestId
// already present in http.event-dedup.<service>, and committing repaired domain
// events + dedup entries in one atomic Kafka transaction.
func ReplayEventFailures(ctx context.Context, opts ReplayEventOptions) (*ReplayReport, error) {
	if opts.Spec == nil || opts.Spec.Name() != opts.Service {
		return nil, errors.New("dlq replay: valid OpenAPI spec matching -service is required")
	}
	if opts.BridgeKeys.Role() != identity.RoleBridge {
		return nil, errors.New("dlq replay: HOK_TRUSTED_BRIDGE_KEYS is required to verify result authenticity")
	}
	window := opts.DedupWindow
	if window <= 0 {
		window = events.DefaultDedupWindow
	}
	partitions := opts.Partitions
	if partitions <= 0 {
		partitions = 6
	}

	seen, err := events.LoadDedupRequestIDs(ctx, opts.Brokers, opts.Service, time.Now().Add(-window))
	if err != nil {
		return nil, fmt.Errorf("load event dedup topic: %w", err)
	}
	failRecs, err := readTopicToEnd(ctx, opts.Brokers, events.FailureTopic(opts.Service))
	if err != nil {
		return nil, err
	}

	report := &ReplayReport{
		Kind:    KindEventFailures,
		Service: opts.Service,
		DryRun:  opts.DryRun,
		Items:   []ReplayItem{},
	}

	var toProduce []*kgo.Record
	replayedIDs := map[string]bool{}

	for _, r := range failRecs {
		var f events.Failure
		if json.Unmarshal(r.Value, &f) != nil {
			continue
		}
		if opts.Reason != "" && f.Reason != opts.Reason {
			continue
		}
		if opts.RequestID != "" && f.RequestID != opts.RequestID {
			continue
		}
		report.Inspected++

		if f.RequestID != "" && (replayedIDs[f.RequestID] || hasDedup(seen, f.RequestID)) {
			report.SkippedAlreadyDerived++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   f.RequestID,
				OperationID: f.OperationID,
				Status:      "skipped_already_derived",
			})
			continue
		}

		resRec, ferr := fetchRecordAtPosition(ctx, opts.Brokers, f.Result)
		if ferr != nil || resRec == nil {
			report.Failed++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   f.RequestID,
				OperationID: f.OperationID,
				Status:      "failed",
				Detail:      "referenced result record missing",
			})
			continue
		}

		res, authState, authErr := decodeAndVerifyResult(resRec, opts.Service, opts.BridgeKeys, opts.GatewayKeys)
		if authState != audit.Authentic || res == nil {
			report.SkippedNotAuthentic++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   f.RequestID,
				OperationID: f.OperationID,
				Status:      "skipped_not_authentic",
				Detail:      authErr,
			})
			continue
		}

		ev, derr := events.Derive(opts.Spec, *res)
		if derr != nil {
			report.Failed++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   res.Command.RequestID,
				OperationID: res.Command.OperationID,
				Status:      "failed",
				Detail:      derr.Error(),
			})
			continue
		}
		if ev == nil {
			report.Items = append(report.Items, ReplayItem{
				RequestID:   res.Command.RequestID,
				OperationID: res.Command.OperationID,
				Status:      "skipped_no_mapping",
			})
			continue
		}
		if opts.Encoder != nil {
			if eerr := opts.Encoder(res.Command.OperationID, ev); eerr != nil {
				report.Failed++
				report.Items = append(report.Items, ReplayItem{
					RequestID:   res.Command.RequestID,
					OperationID: res.Command.OperationID,
					Status:      "failed",
					Detail:      eerr.Error(),
				})
				continue
			}
		}

		replayedIDs[res.Command.RequestID] = true
		report.Replayed++
		if opts.DryRun {
			report.Items = append(report.Items, ReplayItem{
				RequestID:   res.Command.RequestID,
				OperationID: res.Command.OperationID,
				Topic:       ev.Topic,
				EventType:   ev.Type,
				Status:      "would_emit",
			})
			continue
		}

		toProduce = append(toProduce,
			events.EventRecord(*ev),
			events.NewDedupRecord(opts.Service, res.Command.RequestID, res.CompletedAt, ev.Topic, f.Result),
		)
		report.Items = append(report.Items, ReplayItem{
			RequestID:   res.Command.RequestID,
			OperationID: res.Command.OperationID,
			Topic:       ev.Topic,
			EventType:   ev.Type,
			Status:      "emitted",
		})
	}

	if !opts.DryRun && len(toProduce) > 0 {
		adminCl, err := kgo.NewClient(kafkaenv.ClientOpts(opts.Brokers)...)
		if err != nil {
			return nil, err
		}
		defer adminCl.Close()
		if err := kafkaenv.EnsureTopics(ctx, kadm.NewClient(adminCl), events.Topics(opts.Spec, partitions, window)...); err != nil {
			return nil, err
		}

		txID := "hok-dlq-replay." + opts.Service + "." + wire.NewRequestID()
		txProd, err := kgo.NewClient(kafkaenv.ClientOpts(opts.Brokers,
			kgo.TransactionalID(txID),
			kgo.TransactionTimeout(30*time.Second),
		)...)
		if err != nil {
			return nil, err
		}
		defer txProd.Close()

		if err := txProd.BeginTransaction(); err != nil {
			return nil, err
		}
		if err := txProd.ProduceSync(ctx, toProduce...).FirstErr(); err != nil {
			_ = txProd.AbortBufferedRecords(ctx)
			_ = txProd.EndTransaction(ctx, kgo.TryAbort)
			return nil, fmt.Errorf("produce replayed events: %w", err)
		}
		if err := txProd.EndTransaction(ctx, kgo.TryCommit); err != nil {
			return nil, fmt.Errorf("commit replayed events: %w", err)
		}
	}

	return report, nil
}

// ReplayAsyncOptions configures requeuing of http.dlq.<service> commands.
type ReplayAsyncOptions struct {
	Brokers       []string
	Service       string
	BridgeKeys    identity.TrustedKeys
	GatewaySigner *identity.Signer
	Reason        string
	RequestID     string
	ReplayTag     string
	CommandTTL    time.Duration
	Timeout       time.Duration
	DryRun        bool
}

// ReplayAsyncDLQ verifies bridge-signed DLQ entries on http.dlq.<service> and
// re-signs fresh commands onto http.requests.<service> using GatewaySigner.
func ReplayAsyncDLQ(ctx context.Context, opts ReplayAsyncOptions) (*ReplayReport, error) {
	if err := wire.ValidateName("service", opts.Service); err != nil {
		return nil, err
	}
	if opts.BridgeKeys.Role() != identity.RoleBridge {
		return nil, errors.New("dlq replay: HOK_TRUSTED_BRIDGE_KEYS is required to verify DLQ authenticity")
	}
	if !opts.DryRun && (opts.GatewaySigner == nil || opts.GatewaySigner.Role() != identity.RoleGateway) {
		return nil, errors.New("dlq replay: HOK_GATEWAY_SIGNING_KEY is required to sign requeued commands")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	ttl := opts.CommandTTL
	if ttl <= timeout {
		ttl = 5 * time.Minute
	}
	tag := strings.TrimSpace(opts.ReplayTag)
	if tag == "" {
		tag = "dlq-replay"
	}

	recs, err := readTopicToEnd(ctx, opts.Brokers, wire.DLQTopic(opts.Service))
	if err != nil {
		return nil, err
	}
	report := &ReplayReport{
		Kind:    KindAsyncDLQ,
		Service: opts.Service,
		DryRun:  opts.DryRun,
		Items:   []ReplayItem{},
	}

	var toProduce []*kgo.Record
	seenOrig := map[string]bool{}

	for _, r := range recs {
		unv, uerr := wire.DecodeDLQUnverified(r)
		if uerr != nil {
			continue
		}
		if opts.Reason != "" && unv.Reason != opts.Reason {
			continue
		}
		if opts.RequestID != "" && unv.Command.RequestID != opts.RequestID {
			continue
		}
		report.Inspected++
		if seenOrig[unv.Command.RequestID] {
			continue
		}

		entry, verr := wire.DecodeDLQ(r, opts.BridgeKeys)
		if verr != nil {
			report.SkippedNotAuthentic++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   unv.Command.RequestID,
				OperationID: unv.Command.OperationID,
				Status:      "skipped_not_authentic",
				Detail:      verr.Error(),
			})
			continue
		}
		seenOrig[entry.Command.RequestID] = true

		now := time.Now().UTC()
		cmd := entry.Command
		origReqID := cmd.RequestID
		cmd.RequestID = wire.NewRequestID()
		cmd.IssuedAt = now
		cmd.Deadline = now.Add(timeout)
		cmd.ExpiresAt = now.Add(ttl)
		if cmd.IdempotencyKey != "" {
			rekeyed := cmd.IdempotencyKey + ":" + tag
			if len(rekeyed) > 255 {
				rekeyed = rekeyed[len(rekeyed)-255:]
			}
			cmd.IdempotencyKey = rekeyed
		}

		report.Replayed++
		if opts.DryRun {
			report.Items = append(report.Items, ReplayItem{
				RequestID:    origReqID,
				NewRequestID: cmd.RequestID,
				OperationID:  cmd.OperationID,
				Topic:        wire.CommandTopic(opts.Service),
				Status:       "would_requeue",
			})
			continue
		}

		cmdRec, cerr := wire.EncodeCommand(cmd, opts.GatewaySigner)
		if cerr != nil {
			report.Replayed--
			report.Failed++
			report.Items = append(report.Items, ReplayItem{
				RequestID:   origReqID,
				OperationID: cmd.OperationID,
				Status:      "failed",
				Detail:      cerr.Error(),
			})
			continue
		}
		toProduce = append(toProduce, cmdRec)
		report.Items = append(report.Items, ReplayItem{
			RequestID:    origReqID,
			NewRequestID: cmd.RequestID,
			OperationID:  cmd.OperationID,
			Topic:        wire.CommandTopic(opts.Service),
			Status:       "requeued",
		})
	}

	if !opts.DryRun && len(toProduce) > 0 {
		prod, err := kgo.NewClient(kafkaenv.ClientOpts(opts.Brokers,
			kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		)...)
		if err != nil {
			return nil, err
		}
		defer prod.Close()
		if err := prod.ProduceSync(ctx, toProduce...).FirstErr(); err != nil {
			return nil, fmt.Errorf("produce requeued commands: %w", err)
		}
	}

	return report, nil
}

func hasDedup(seen map[string]events.DedupEntry, reqID string) bool {
	_, ok := seen[reqID]
	return ok
}

func decodeAndVerifyResult(
	rec *kgo.Record,
	service string,
	bridgeKeys identity.TrustedKeys,
	gatewayKeys identity.TrustedKeys,
) (*wire.Result, string, string) {
	var typ string
	for _, h := range rec.Headers {
		if h.Key == wire.HeaderType {
			typ = string(h.Value)
			break
		}
	}
	if typ == wire.TypeObservedResult {
		unv, uerr := wire.DecodeObservedResultUnverified(rec)
		if gatewayKeys.IsZero() {
			if uerr != nil {
				return nil, audit.NotAuthentic, uerr.Error()
			}
			return &unv, audit.Unverified, ""
		}
		res, verr := wire.DecodeObservedResult(rec, gatewayKeys.ForService(service))
		if verr != nil {
			if uerr == nil {
				return &unv, audit.NotAuthentic, verr.Error()
			}
			return nil, audit.NotAuthentic, verr.Error()
		}
		return &res, audit.Authentic, ""
	}

	unv, uerr := wire.DecodeResultUnverified(rec)
	if bridgeKeys.IsZero() {
		if uerr != nil {
			return nil, audit.NotAuthentic, uerr.Error()
		}
		return &unv, audit.Unverified, ""
	}
	res, verr := wire.DecodeResult(rec, bridgeKeys.ForService(service))
	if verr != nil {
		if uerr == nil {
			return &unv, audit.NotAuthentic, verr.Error()
		}
		return nil, audit.NotAuthentic, verr.Error()
	}
	return &res, audit.Authentic, ""
}

func fetchRecordAtPosition(ctx context.Context, brokers []string, pos events.Position) (*kgo.Record, error) {
	if pos.Topic == "" || pos.Partition < 0 || pos.Offset < 0 {
		return nil, errors.New("invalid result position")
	}
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			pos.Topic: {pos.Partition: kgo.NewOffset().At(pos.Offset)},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, pos.Topic)
	if err != nil {
		return nil, err
	}
	eo, ok := ends.Lookup(pos.Topic, pos.Partition)
	if !ok || eo.Err != nil || pos.Offset >= eo.Offset {
		return nil, nil
	}

	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		fs := cl.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if fs.NumRecords() == 0 {
			return nil, nil
		}
		var found *kgo.Record
		var passed bool
		fs.EachRecord(func(r *kgo.Record) {
			if r.Offset == pos.Offset && !r.Attrs.IsControl() {
				found = r
			}
			if r.Offset >= pos.Offset {
				passed = true
			}
		})
		if found != nil || passed {
			return found, nil
		}
	}
}

func readTopicToEnd(ctx context.Context, brokers []string, topic string) ([]*kgo.Record, error) {
	adminCl, err := kgo.NewClient(kafkaenv.ClientOpts(brokers)...)
	if err != nil {
		return nil, err
	}
	defer adminCl.Close()

	adm := kadm.NewClient(adminCl)
	td, err := adm.ListTopics(ctx, topic)
	if err != nil {
		return nil, err
	}
	d, ok := td[topic]
	if !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
		return nil, nil
	}
	if d.Err != nil {
		return nil, d.Err
	}

	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}

	consumeMap := map[int32]kgo.Offset{}
	remaining := map[int32]int64{}
	for _, p := range d.Partitions {
		eo, hasEnd := ends.Lookup(topic, p.Partition)
		if !hasEnd || eo.Err != nil || eo.Offset <= 0 {
			continue
		}
		startOff := int64(0)
		if so, hasStart := starts.Lookup(topic, p.Partition); hasStart && so.Err == nil {
			startOff = so.Offset
		}
		if startOff >= eo.Offset {
			continue
		}
		consumeMap[p.Partition] = kgo.NewOffset().At(startOff)
		remaining[p.Partition] = eo.Offset
	}
	if len(remaining) == 0 {
		return nil, nil
	}

	cons, err := kgo.NewClient(kafkaenv.ClientOpts(brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: consumeMap}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return nil, err
	}
	defer cons.Close()

	var out []*kgo.Record
	for len(remaining) > 0 {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		fs := cons.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var ferr error
		fs.EachError(func(_ string, _ int32, err error) { ferr = errors.Join(ferr, err) })
		if ferr != nil {
			return nil, ferr
		}
		if fs.NumRecords() == 0 {
			break
		}
		fs.EachPartition(func(fp kgo.FetchTopicPartition) {
			endOff, active := remaining[fp.Partition]
			if !active {
				return
			}
			for _, r := range fp.Records {
				if r.Offset < endOff && !r.Attrs.IsControl() {
					out = append(out, r)
				}
				if r.Offset+1 >= endOff {
					delete(remaining, fp.Partition)
				}
			}
			if fp.HighWatermark <= endOff && fp.LastStableOffset >= endOff {
				delete(remaining, fp.Partition)
			}
		})
	}
	return out, nil
}
