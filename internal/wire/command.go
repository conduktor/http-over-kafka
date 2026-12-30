package wire

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// IdempotencyKeyHeader is read by the gateway (IETF httpapi idempotency draft).
const IdempotencyKeyHeader = "Idempotency-Key"

// RequestIDHeader is set by the gateway on every response, including 504s.
const RequestIDHeader = "X-Request-Id"

// Caller identity as B receives it, whichever path the request took: the
// bridge sets them for mutations, the gateway for GET passthrough. Values a
// caller sent under these names are replaced, never forwarded.
const (
	CallerApplicationHeader  = "X-Caller-Application"
	CallerInstanceHeader     = "X-Caller-Instance"
	CallerDelegatedByHeader  = "X-Caller-Delegated-By"
	CallerAgentSessionHeader = "X-Agent-Session-Id"
)

// Caller is the authenticated identity the gateway vouches for. It is only
// trustworthy once the command signature has been verified.
type Caller struct {
	Application  string `json:"application"`
	Instance     string `json:"instance"`
	DelegatedBy  string `json:"delegatedBy,omitempty"`
	AgentSession string `json:"agentSession,omitempty"`
}

// Command is one HTTP mutation in transit. It is a request, not a fact: it
// becomes a Result once processed, and a domain event only through a mapping.
type Command struct {
	V         int    `json:"v"`
	RequestID string `json:"requestId"`
	Service   string `json:"service"`
	// OperationID and PathTemplate come from the gateway's resolution. The
	// bridge re-resolves Method+Path against its own spec and rejects drift.
	OperationID  string `json:"operationId"`
	Method       string `json:"method"`
	PathTemplate string `json:"pathTemplate"`
	// Path is the escaped path exactly as received (URL.EscapedPath), so
	// "/orders/a%2Fb" stays one segment. RawQuery likewise, without '?'.
	Path           string            `json:"path"`
	RawQuery       string            `json:"rawQuery,omitempty"`
	PathParams     map[string]string `json:"pathParams,omitempty"`
	Caller         Caller            `json:"caller"`
	Headers        Headers           `json:"headers"`
	Body           Body              `json:"body"`
	IdempotencyKey string            `json:"idempotencyKey,omitempty"`
	TraceParent    string            `json:"traceparent,omitempty"`
	// ReplyTo is the reply topic of the gateway instance holding the connection.
	ReplyTo string `json:"replyTo"`
	// Deadline is when the gateway stops waiting and answers 504. Passing it
	// does not cancel the command (D4).
	Deadline time.Time `json:"deadline"`
	// IssuedAt/ExpiresAt bound how long the signed command may be acted upon.
	// Past ExpiresAt the bridge must not call B. Dedup state must outlive
	// ExpiresAt (+ clock skew), otherwise a replayed record executes twice.
	IssuedAt  time.Time `json:"issuedAt"`
	ExpiresAt time.Time `json:"expiresAt"`
}

var mutationMethods = map[string]bool{
	http.MethodPost: true, http.MethodPut: true, http.MethodPatch: true, http.MethodDelete: true,
}

// IsMutation reports whether method travels through Kafka. Everything else
// (GET, HEAD, OPTIONS) is passthrough and never touches Kafka (D8).
func IsMutation(method string) bool { return mutationMethods[method] }

func (c Command) Validate() error {
	var errs []error
	add := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	if c.V != Version {
		add(fmt.Errorf("unsupported version %d", c.V))
	}
	add(validRequestID(c.RequestID))
	add(ValidateName("service", c.Service))
	if c.OperationID == "" {
		add(errors.New("operationId is empty"))
	}
	if !IsMutation(c.Method) {
		add(fmt.Errorf("method %q is not a mutation", c.Method))
	}
	if !strings.HasPrefix(c.Path, "/") || !strings.HasPrefix(c.PathTemplate, "/") {
		add(errors.New("path and pathTemplate must start with /"))
	}
	if strings.ContainsAny(c.Path, " \r\n\x00#") || strings.ContainsAny(c.RawQuery, " \r\n\x00#") {
		add(errors.New("path or query contains forbidden characters"))
	}
	if c.Caller.Application == "" || c.Caller.Instance == "" {
		add(errors.New("caller application and instance are required"))
	}
	add(ValidatePrintableASCII("caller delegatedBy", c.Caller.DelegatedBy, 255))
	add(ValidatePrintableASCII("caller agentSession", c.Caller.AgentSession, 128))
	add(c.Headers.validate(true))
	if c.Body.Len() > MaxBodyBytes {
		add(fmt.Errorf("body exceeds %d bytes", MaxBodyBytes))
	}
	add(ValidateIdempotencyKey(c.IdempotencyKey))
	add(validReplyTopic(c.ReplyTo))
	if c.IssuedAt.IsZero() || c.Deadline.Before(c.IssuedAt) || !c.ExpiresAt.After(c.Deadline) {
		add(errors.New("times must satisfy issuedAt <= deadline < expiresAt"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("invalid command: %w", err)
	}
	return nil
}

// ValidateIdempotencyKey accepts "" (no key) or 1..255 printable ASCII chars.
func ValidateIdempotencyKey(k string) error {
	return ValidatePrintableASCII("idempotency key", k, 255)
}

// ValidatePrintableASCII accepts "" or 1..maxLen printable ASCII characters (0x20..0x7e).
func ValidatePrintableASCII(kind, s string, maxLen int) error {
	if len(s) > maxLen {
		return fmt.Errorf("%s longer than %d", kind, maxLen)
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return fmt.Errorf("%s must be printable ASCII", kind)
		}
	}
	return nil
}

// DedupKey identifies "the same mutation" for the bridge and is the Kafka key
// of the command and its result. With an Idempotency-Key it is the D4 scope
// (caller application, service, operation, key), so every retry of a request
// lands on the same partition and is seen by one bridge consumer in order.
// Without a key, each request is its own scope (Kafka redelivery only).
func (c Command) DedupKey() string {
	if c.IdempotencyKey == "" {
		return "r:" + c.RequestID
	}
	sh := getSHA256()
	sh.writeString(c.Caller.Application)
	sh.writeString(c.Service)
	sh.writeString(c.OperationID)
	sh.writeString(c.IdempotencyKey)
	var out [2 + sha256.Size*2]byte
	out[0] = 'i'
	out[1] = ':'
	hex.Encode(out[2:], sh.h.Sum(sh.sum[:0]))
	putSHA256(sh)
	return string(out[:])
}

// Fingerprint identifies the request payload within an idempotency scope. Same
// DedupKey with a different Fingerprint is a key reuse: answer 422 (D4).
// Headers other than Content-Type are excluded: retries legitimately differ
// in tracing, user-agent, date headers.
func (c Command) Fingerprint() string {
	sh := getSHA256()
	sh.writeString(c.Method)
	sh.writeString(c.Path)
	sh.writeString(c.RawQuery)
	sh.writeString(c.Headers.Get("content-type"))
	sh.writeBytes(c.Body.b)
	var out [sha256.Size * 2]byte
	hex.Encode(out[:], sh.h.Sum(sh.sum[:0]))
	putSHA256(sh)
	return string(out[:])
}

type sha256Hasher struct {
	h       hash.Hash
	scratch [128]byte
	sum     [sha256.Size]byte
}

var sha256Pool = sync.Pool{
	New: func() any { return &sha256Hasher{h: sha256.New()} },
}

func getSHA256() *sha256Hasher {
	sh := sha256Pool.Get().(*sha256Hasher)
	sh.h.Reset()
	return sh
}

func putSHA256(sh *sha256Hasher) {
	sha256Pool.Put(sh)
}

func (sh *sha256Hasher) writeString(s string) {
	b := strconv.AppendInt(sh.scratch[:0], int64(len(s)), 10)
	b = append(b, ':')
	if len(b)+len(s) <= len(sh.scratch) {
		b = append(b, s...)
		_, _ = sh.h.Write(b)
		return
	}
	_, _ = sh.h.Write(b)
	for len(s) > 0 {
		n := copy(sh.scratch[:], s)
		_, _ = sh.h.Write(sh.scratch[:n])
		s = s[n:]
	}
}

func (sh *sha256Hasher) writeBytes(p []byte) {
	b := strconv.AppendInt(sh.scratch[:0], int64(len(p)), 10)
	b = append(b, ':')
	_, _ = sh.h.Write(b)
	if len(p) > 0 {
		_, _ = sh.h.Write(p)
	}
}

// URL returns path and query relative to B's base URL.
func (c Command) URL() string {
	if c.RawQuery == "" {
		return c.Path
	}
	return c.Path + "?" + c.RawQuery
}
