package apispec

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/getkin/kin-openapi/openapi3"
)

const (
	MergeReplace = "replace"
	MergeShallow = "shallow"

	OnUnavailableFail        = "fail"
	OnUnavailablePassthrough = "passthrough"

	OnMissNotFound    = "404"
	OnMissPassthrough = "passthrough"
)

// ReadModel is a parsed x-conduktor-read-model declaration on a GET operation.
// It instructs the gateway to serve the GET (and HEAD) from a local
// read_committed projection of Topic rather than proxying unconditionally to B.
type ReadModel struct {
	Topic         string
	Key           Expr
	Collection    bool
	TombstoneOn   []string
	Merge         string
	MaxLag        time.Duration
	OnUnavailable string
	OnMiss        string
	MaxEntities   int
	MaxBytes      int64
	IndexFields   []string
	SSE           bool
}

var readModelFields = []string{
	"topic",
	"key",
	"keyFrom",
	"collection",
	"tombstoneOn",
	"merge",
	"maxLag",
	"onUnavailable",
	"onMiss",
	"maxEntities",
	"maxBytes",
	"indexFields",
	"sse",
}

// ProjectionKey uniquely identifies the materialized view semantics of rm.
// Operations sharing the same topic, merge mode, and tombstone event types
// share one projector; operations with distinct merge or tombstone policies
// maintain separate views so one operation never alters another's state.
func (rm *ReadModel) ProjectionKey() string {
	tomb := slices.Clone(rm.TombstoneOn)
	slices.Sort(tomb)
	return rm.Topic + "\x00" + rm.Merge + "\x00" + strings.Join(tomb, ",")
}

func parseReadModel(v any, segs []segment, o *openapi3.Operation, secrets Secrets) (*ReadModel, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("must be an object")
	}
	for k := range m {
		if !slices.Contains(readModelFields, k) {
			return nil, fmt.Errorf("unknown field %q", k)
		}
	}
	if o.Responses == nil || o.Responses.Value("200") == nil {
		return nil, errors.New("operation must declare a 200 response")
	}

	rm := &ReadModel{
		Merge:         MergeReplace,
		OnUnavailable: OnUnavailableFail,
		OnMiss:        OnMissNotFound,
		SSE:           true,
	}

	if rm.Topic, ok = m["topic"].(string); !ok || !topicRe.MatchString(rm.Topic) || rm.Topic == "." || rm.Topic == ".." {
		return nil, errors.New("topic must be a valid Kafka topic name")
	}
	if strings.HasPrefix(rm.Topic, "http.") {
		return nil, fmt.Errorf("topic %q: the http. prefix is reserved for commands, responses and results", rm.Topic)
	}

	if rawCol, exists := m["collection"]; exists {
		col, isBool := rawCol.(bool)
		if !isBool {
			return nil, errors.New("collection must be a boolean")
		}
		rm.Collection = col
	}

	rawKey, hasKey := m["key"]
	rawKeyFrom, hasKeyFrom := m["keyFrom"]
	if hasKey && hasKeyFrom {
		return nil, errors.New("specify either key or keyFrom, not both")
	}
	if !hasKey && hasKeyFrom {
		rawKey, hasKey = rawKeyFrom, true
	}
	if rm.Collection {
		if hasKey {
			return nil, errors.New("key and collection: true are mutually exclusive")
		}
	} else {
		if !hasKey {
			return nil, errors.New("either key or collection: true is required")
		}
		keyStr, isStr := rawKey.(string)
		if !isStr || strings.TrimSpace(keyStr) == "" {
			return nil, errors.New("key must be a non-empty expression string")
		}
		key, err := ParseExpr(keyStr)
		if err != nil {
			return nil, fmt.Errorf("key: %w", err)
		}
		switch key.Source {
		case RequestPath, RequestQuery, RequestHeaders:
		default:
			return nil, fmt.Errorf("key %s: source %q cannot be evaluated on GET requests (want %s, %s, or %s)",
				key, key.Source, RequestPath, RequestQuery, RequestHeaders)
		}
		params := map[string]bool{}
		for _, s := range segs {
			if s.param != "" {
				params[s.param] = true
			}
		}
		name := key.Steps[0].Field
		switch key.Source {
		case RequestPath:
			if !params[name] {
				return nil, fmt.Errorf("key %s: no path parameter %q", key, name)
			}
		case RequestHeaders:
			if len(wire.RequestHeaders(http.Header{name: {"x"}})) == 0 || slices.Contains(secrets.Headers, name) {
				return nil, fmt.Errorf("key %s: header %q is a secret or hop-by-hop header", key, name)
			}
		case RequestQuery:
			if slices.Contains(secrets.Query, name) {
				return nil, fmt.Errorf("key %s: query parameter %q is a caller secret", key, name)
			}
		case RequestBody, ResponseBody, ResponseHeaders:
			return nil, fmt.Errorf("key %s: unsupported source %q", key, key.Source)
		}
		rm.Key = key
	}

	if rawTomb, exists := m["tombstoneOn"]; exists {
		var items []string
		switch ts := rawTomb.(type) {
		case []any:
			for _, elem := range ts {
				s, isStr := elem.(string)
				if !isStr || !eventTypeRe.MatchString(s) {
					return nil, fmt.Errorf("tombstoneOn: %v must be an event type identifier such as OrderDeleted", elem)
				}
				if !slices.Contains(items, s) {
					items = append(items, s)
				}
			}
		case []string:
			for _, s := range ts {
				if !eventTypeRe.MatchString(s) {
					return nil, fmt.Errorf("tombstoneOn: %q must be an event type identifier such as OrderDeleted", s)
				}
				if !slices.Contains(items, s) {
					items = append(items, s)
				}
			}
		default:
			return nil, errors.New("tombstoneOn must be an array of event type identifiers")
		}
		rm.TombstoneOn = items
	}

	if rawMerge, exists := m["merge"]; exists {
		s, isStr := rawMerge.(string)
		if !isStr || (s != MergeReplace && s != MergeShallow) {
			return nil, fmt.Errorf("merge: must be %q or %q", MergeReplace, MergeShallow)
		}
		rm.Merge = s
	}

	if rawLag, exists := m["maxLag"]; exists {
		s, isStr := rawLag.(string)
		if !isStr {
			return nil, errors.New("maxLag must be a duration string")
		}
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("maxLag %q: must be a valid positive duration", s)
		}
		rm.MaxLag = d
	}

	if rawUnavail, exists := m["onUnavailable"]; exists {
		switch x := rawUnavail.(type) {
		case string:
			switch x {
			case OnUnavailableFail, "503":
				rm.OnUnavailable = OnUnavailableFail
			case OnUnavailablePassthrough:
				rm.OnUnavailable = OnUnavailablePassthrough
			default:
				return nil, fmt.Errorf("onUnavailable: must be %q (or \"503\") or %q", OnUnavailableFail, OnUnavailablePassthrough)
			}
		case int:
			if x != 503 {
				return nil, fmt.Errorf("onUnavailable: must be %q (or 503) or %q", OnUnavailableFail, OnUnavailablePassthrough)
			}
			rm.OnUnavailable = OnUnavailableFail
		case float64:
			if x != 503 {
				return nil, fmt.Errorf("onUnavailable: must be %q (or 503) or %q", OnUnavailableFail, OnUnavailablePassthrough)
			}
			rm.OnUnavailable = OnUnavailableFail
		default:
			return nil, fmt.Errorf("onUnavailable: must be %q or %q", OnUnavailableFail, OnUnavailablePassthrough)
		}
	}

	if rawMiss, exists := m["onMiss"]; exists {
		switch x := rawMiss.(type) {
		case string:
			if x != OnMissNotFound && x != OnMissPassthrough {
				return nil, fmt.Errorf("onMiss: must be %q or %q", OnMissNotFound, OnMissPassthrough)
			}
			rm.OnMiss = x
		case float64:
			if x != 404 {
				return nil, fmt.Errorf("onMiss: must be %q or %q", OnMissNotFound, OnMissPassthrough)
			}
			rm.OnMiss = OnMissNotFound
		case int:
			if x != 404 {
				return nil, fmt.Errorf("onMiss: must be %q or %q", OnMissNotFound, OnMissPassthrough)
			}
			rm.OnMiss = OnMissNotFound
		default:
			return nil, fmt.Errorf("onMiss: must be %q or %q", OnMissNotFound, OnMissPassthrough)
		}
	}
	if rm.Collection && rm.OnMiss == OnMissPassthrough {
		return nil, fmt.Errorf("onMiss %q cannot be used with collection: true", OnMissPassthrough)
	}

	if rawMaxEnt, exists := m["maxEntities"]; exists {
		n, err := parsePositiveIntField("maxEntities", rawMaxEnt)
		if err != nil {
			return nil, err
		}
		rm.MaxEntities = n
	}

	if rawMaxBytes, exists := m["maxBytes"]; exists {
		b, err := ParseByteSizeField("maxBytes", rawMaxBytes)
		if err != nil {
			return nil, err
		}
		rm.MaxBytes = b
	}

	if rawIdx, exists := m["indexFields"]; exists {
		var fields []string
		switch xs := rawIdx.(type) {
		case []any:
			for _, elem := range xs {
				s, isStr := elem.(string)
				s = strings.TrimSpace(s)
				if !isStr || s == "" || s == "$key" {
					return nil, fmt.Errorf("indexFields: %v must be a non-empty JSON field name", elem)
				}
				if !slices.Contains(fields, s) {
					fields = append(fields, s)
				}
			}
		case []string:
			for _, s := range xs {
				s = strings.TrimSpace(s)
				if s == "" || s == "$key" {
					return nil, fmt.Errorf("indexFields: %q must be a non-empty JSON field name", s)
				}
				if !slices.Contains(fields, s) {
					fields = append(fields, s)
				}
			}
		default:
			return nil, errors.New("indexFields must be an array of JSON field names")
		}
		rm.IndexFields = fields
	}

	if rawSSE, exists := m["sse"]; exists {
		b, isBool := rawSSE.(bool)
		if !isBool {
			return nil, errors.New("sse must be a boolean")
		}
		rm.SSE = b
	}

	return rm, nil
}

func parsePositiveIntField(name string, raw any) (int, error) {
	switch x := raw.(type) {
	case int:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be a positive integer", name)
		}
		return x, nil
	case int64:
		if x <= 0 || x > math.MaxInt {
			return 0, fmt.Errorf("%s must be a positive integer", name)
		}
		return int(x), nil
	case float64:
		if x <= 0 || x != math.Trunc(x) || x > math.MaxInt {
			return 0, fmt.Errorf("%s must be a positive integer", name)
		}
		return int(x), nil
	default:
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
}

// ParseByteSizeField parses a positive byte size expressed as an integer or
// a human-readable string with optional KiB/MiB/GiB/KB/MB/GB/B suffix.
func ParseByteSizeField(name string, raw any) (int64, error) {
	switch x := raw.(type) {
	case int:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be positive", name)
		}
		return int64(x), nil
	case int64:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be positive", name)
		}
		return x, nil
	case float64:
		if x <= 0 || x != math.Trunc(x) || x > math.MaxInt64 {
			return 0, fmt.Errorf("%s must be a positive integer or byte size string", name)
		}
		return int64(x), nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, fmt.Errorf("%s must not be empty", name)
		}
		type suffixMul struct {
			suf string
			mul int64
		}
		for _, sm := range []suffixMul{
			{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10},
			{"GB", 1_000_000_000}, {"MB", 1_000_000}, {"KB", 1_000},
			{"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1},
		} {
			if len(s) > len(sm.suf) && strings.EqualFold(s[len(s)-len(sm.suf):], sm.suf) {
				numStr := strings.TrimSpace(s[:len(s)-len(sm.suf)])
				n, err := strconv.ParseInt(numStr, 10, 64)
				if err != nil || n <= 0 || n > math.MaxInt64/sm.mul {
					return 0, fmt.Errorf("%s %q: invalid byte size", name, x)
				}
				return n * sm.mul, nil
			}
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("%s %q: invalid byte size", name, x)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("%s must be a positive integer or byte size string", name)
	}
}
