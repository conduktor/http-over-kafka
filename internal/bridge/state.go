package bridge

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kgo"
)

// StateTopic is the dedup store of a service: a compacted changelog with one
// partition per command partition. Partition p is written only by the
// transactional producer owning command partition p, in the same transactions
// that publish Responses and Results, so the store can never disagree with
// what the gateway and the result stream saw.
func StateTopic(service string) string { return "http.bridge-state." + service }

func stateTopicDef(service string, partitions int32) kafkaenv.Topic {
	compact := "compact"
	maxBytes := strconv.Itoa(kafkaenv.MaxMessageBytes)
	return kafkaenv.Topic{Name: StateTopic(service), Partitions: partitions, Configs: map[string]*string{
		"cleanup.policy":    &compact,
		"max.message.bytes": &maxBytes,
	}}
}

// Reserved state keys. Dedup keys start with "r:" or "i:" (wire.DedupKey).
const (
	keyOffset         = "#offset"  // next command offset to process
	keyFence          = "#fence"   // written by each new owner; see partition.restore
	keyGenesis        = "#genesis" // the layout genesis whose claims this partition holds
	keyTransportedOps = "#ops"     // sorted sync/async operation keys already cut over
)

type phase string

const (
	// started is committed before B is called for a non-replayable operation.
	// Finding it without a matching "done" means B may have run.
	started phase = "started"
	done    phase = "done"
)

// stateCompressMinBytes is the JSON size above which state records are
// zstd-compressed on the wire. Small markers (#offset, #fence, #genesis,
// "started", and non-keyed "done" entries) remain plain JSON; idempotency-keyed
// entries carrying larger Response bodies shrink by 70-85% on the compacted
// state topic and during partition rebalances.
const stateCompressMinBytes = 512

// zstdMagic is the 4-byte Zstandard frame magic number (RFC 8878 §3.1.1).
// Uncompressed state records are JSON objects ('{', 0x7b) or strings ('"', 0x22),
// so the leading bytes unambiguously distinguish compressed records without a
// custom wrapper or breaking verifyStateRecord.
var zstdMagic = [4]byte{0x28, 0xb5, 0x2f, 0xfd}

var (
	stateZstdEnc = mustZstdEncoder()
	stateZstdDec = mustZstdDecoder()
)

func mustZstdEncoder() *zstd.Encoder {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		panic(err)
	}
	return enc
}

func mustZstdDecoder() *zstd.Decoder {
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderMaxMemory(2*uint64(kafkaenv.MaxMessageBytes)),
	)
	if err != nil {
		panic(err)
	}
	return dec
}

func isZstd(b []byte) bool {
	return len(b) >= len(zstdMagic) && [4]byte(b[:4]) == zstdMagic
}

func compressTight(raw []byte) []byte {
	return bytes.Clone(stateZstdEnc.EncodeAll(raw, nil))
}

func decodeStateValue(b []byte) ([]byte, error) {
	if !isZstd(b) {
		return b, nil
	}
	raw, err := stateZstdDec.DecodeAll(b, nil)
	if err != nil {
		return nil, fmt.Errorf("zstd state payload: %w", err)
	}
	return raw, nil
}

// entry is the in-memory dedup state of one wire.DedupKey.
type entry struct {
	RequestID   string
	Fingerprint string
	Phase       phase
	// Attempt identifies the process attempt that wrote "started", so the
	// writer can tell its own marker (and what it knows about it) from one
	// left by another instance.
	Attempt string
	Outcome wire.Outcome
	// zresp holds the zstd-compressed JSON of wire.Response for
	// idempotency-keyed scopes only. Plain redeliveries never need it, and
	// keeping a tight pointer-free compressed slice instead of an unpacked
	// *wire.Response in RAM for 24h cuts heap retention and GC pointer scanning
	// dramatically; response() decompresses on demand only on replay.
	// When StateDir != "", zresp is offloaded to responses.dat after commit
	// and cleared to nil, leaving only fixed-size value offsets below.
	zresp   []byte
	respOff int64
	respLen uint32
	respGen uint32
	respSum [32]byte
	// Unanswered marks a claim made by a genesis scan: the command itself
	// has not been answered yet (no Response, no Result).
	Unanswered bool
	// PurgeAfter is when the entry may be tombstoned: never before the
	// command could still be accepted by the verifier (ExpiresAt + skew).
	PurgeAfter time.Time
}

type wireEntry struct {
	RequestID   string          `json:"requestId"`
	Fingerprint string          `json:"fingerprint"`
	Phase       phase           `json:"phase"`
	Attempt     string          `json:"attempt,omitempty"`
	Outcome     wire.Outcome    `json:"outcome,omitempty"`
	Response    json.RawMessage `json:"response,omitempty"`
	Unanswered  bool            `json:"unanswered,omitempty"`
	PurgeAfter  time.Time       `json:"purgeAfter"`
}

func (e *entry) setResponse(r wire.Response) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	e.zresp = compressTight(b)
	e.respOff = 0
	e.respLen = 0
	e.respGen = 0
	e.respSum = [32]byte{}
	return nil
}

func (e *entry) hasResponse() bool { return e != nil && (len(e.zresp) > 0 || e.respLen > 0) }

func (e *entry) compressedResponseCap() int {
	if e == nil {
		return 0
	}
	return cap(e.zresp)
}

func decodeCompressedResponse(z []byte) (wire.Response, error) {
	raw, err := stateZstdDec.DecodeAll(z, nil)
	if err != nil {
		return wire.Response{}, fmt.Errorf("decompress stored response: %w", err)
	}
	var r wire.Response
	if err := json.Unmarshal(raw, &r); err != nil {
		return wire.Response{}, fmt.Errorf("decode stored response: %w", err)
	}
	return r, nil
}

func (e *entry) response() (wire.Response, error) {
	if e == nil || len(e.zresp) == 0 {
		return wire.Response{}, errors.New("entry has no stored response")
	}
	return decodeCompressedResponse(e.zresp)
}

func (e entry) MarshalJSON() ([]byte, error) {
	if len(e.zresp) == 0 && e.respLen > 0 {
		return nil, errors.New("cannot marshal disk-offloaded entry directly")
	}
	we := wireEntry{
		RequestID:   e.RequestID,
		Fingerprint: e.Fingerprint,
		Phase:       e.Phase,
		Attempt:     e.Attempt,
		Outcome:     e.Outcome,
		Unanswered:  e.Unanswered,
		PurgeAfter:  e.PurgeAfter,
	}
	if len(e.zresp) > 0 {
		raw, err := stateZstdDec.DecodeAll(e.zresp, nil)
		if err != nil {
			return nil, fmt.Errorf("decompress stored response: %w", err)
		}
		we.Response = json.RawMessage(raw)
	}
	return json.Marshal(we)
}

func (e *entry) UnmarshalJSON(b []byte) error {
	var we wireEntry
	if err := json.Unmarshal(b, &we); err != nil {
		return err
	}
	*e = entry{
		RequestID:   we.RequestID,
		Fingerprint: we.Fingerprint,
		Phase:       we.Phase,
		Attempt:     we.Attempt,
		Outcome:     we.Outcome,
		Unanswered:  we.Unanswered,
		PurgeAfter:  we.PurgeAfter,
	}
	if raw := bytes.TrimSpace(we.Response); len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		var r wire.Response
		if err := json.Unmarshal(raw, &r); err != nil {
			return fmt.Errorf("response: %w", err)
		}
		e.zresp = compressTight(raw)
	}
	return nil
}

// claims reports whether the entry pins its idempotency scope to its outcome.
// A retry with the same key executes anew only when B certainly did not run,
// or when the outcome is unknown but the operation may be replayed (D3).
func (e *entry) claims(replayable bool) bool {
	switch {
	case e.Phase == started:
		return true
	case e.Outcome == wire.OutcomeNotExecuted:
		return false
	case e.Outcome == wire.OutcomeUnknown:
		return !replayable
	}
	return true
}

type offsetValue struct {
	Next int64 `json:"next"`
}

type fenceValue struct {
	Instance string    `json:"instance"`
	At       time.Time `json:"at"`
}

// State records are signed by the bridge's own key: the state decides what
// a retry is served and whether B may run, so a record anyone with write
// access forged would launder a fake Response under the bridge's signature
// (D10) or erase a "started" marker. The signature binds topic, partition
// and key with the value, so a genuine record copied elsewhere does not
// verify either. Tombstones are signed too (empty value).
const signDomainState = "http-over-kafka/bridge-state/v1"

const (
	headerKeyID = "hok-kid"
	headerSig   = "hok-sig"
)

func stateSigned(topic string, partition int32, key string, value []byte) []byte {
	out := make([]byte, 0, len(topic)+1+12+1+len(key)+1+len(value))
	out = append(out, topic...)
	out = append(out, 0)
	out = strconv.AppendInt(out, int64(partition), 10)
	out = append(out, 0)
	out = append(out, key...)
	out = append(out, 0)
	out = append(out, value...)
	return out
}

func signedStateRecord(s *identity.Signer, topic string, partition int32, key string, value []byte) *kgo.Record {
	sig := s.Sign(signDomainState, stateSigned(topic, partition, key, value))
	sigB64 := make([]byte, base64.StdEncoding.EncodedLen(len(sig)))
	base64.StdEncoding.Encode(sigB64, sig)
	return &kgo.Record{Topic: topic, Partition: partition, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{
		{Key: headerKeyID, Value: []byte(s.KeyID())},
		{Key: headerSig, Value: sigB64},
	}}
}

// stateRecord encodes v (nil: tombstone) as a signed state record, compressing
// JSON payloads larger than stateCompressMinBytes with zstd before signing.
func stateRecord(s *identity.Signer, topic string, partition int32, key string, v any) (*kgo.Record, error) {
	if v == nil {
		return signedStateRecord(s, topic, partition, key, nil), nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("state %s: %w", key, err)
	}
	if len(b) > stateCompressMinBytes {
		b = stateZstdEnc.EncodeAll(b, nil)
	}
	return signedStateRecord(s, topic, partition, key, b), nil
}

// errStateTampered: a record of the state topic was not written by this
// bridge's key. Nothing about the partition can be trusted any more: a
// forged record may have replaced (and, after compaction, erased) a genuine
// entry, so ignoring it would not restore what it hid.
var errStateTampered = errors.New("dedup state tampered")

func verifyStateRecord(trust identity.TrustedKeys, rec *kgo.Record) error {
	var kid, sig string
	for _, h := range rec.Headers {
		switch h.Key {
		case headerKeyID:
			kid = string(h.Value)
		case headerSig:
			sig = string(h.Value)
		}
	}
	raw, err := base64.StdEncoding.DecodeString(sig)
	if err != nil || len(raw) == 0 {
		return fmt.Errorf("%w: unsigned record %q at offset %d", errStateTampered, rec.Key, rec.Offset)
	}
	if err := trust.Verify(kid, signDomainState, stateSigned(rec.Topic, rec.Partition, string(rec.Key), rec.Value), raw); err != nil {
		return fmt.Errorf("%w: record %q at offset %d: %s", errStateTampered, rec.Key, rec.Offset, err.Error())
	}
	return nil
}

// store is the in-memory view of one state partition, rebuilt by restore.
type store struct {
	entries        map[string]*entry
	next           int64      // persisted next offset; records below it are already handled
	genesis        string     // see keyGenesis
	transportedOps []string   // see keyTransportedOps
	disk           *diskStore // non-nil when Config.StateDir != ""
}

func normalizeOpList(ops []string) []string {
	if len(ops) == 0 {
		return nil
	}
	cp := slices.Clone(ops)
	slices.Sort(cp)
	return slices.Compact(cp)
}

func (s *store) apply(rec *kgo.Record) error {
	key := string(rec.Key)
	if key == keyFence {
		return nil
	}
	if rec.Value == nil && key != keyGenesis && key != keyOffset && key != keyTransportedOps {
		if s.disk != nil {
			prev := s.entries[key]
			s.disk.noteReplayDelete(key, prev != nil && prev.respLen > 0)
		}
		delete(s.entries, key)
		return nil
	}
	raw, err := decodeStateValue(rec.Value)
	if err != nil {
		return fmt.Errorf("state %s at %d: %w", key, rec.Offset, err)
	}
	switch key {
	case keyGenesis:
		if err := json.Unmarshal(raw, &s.genesis); err != nil {
			return fmt.Errorf("state genesis at %d: %w", rec.Offset, err)
		}
		if s.disk != nil {
			s.disk.noteReplayGenesis(s.genesis)
		}
	case keyTransportedOps:
		var ops []string
		if err := json.Unmarshal(raw, &ops); err != nil {
			return fmt.Errorf("state ops at %d: %w", rec.Offset, err)
		}
		s.transportedOps = normalizeOpList(ops)
		if s.disk != nil {
			s.disk.noteReplayOps(s.transportedOps)
		}
	case keyOffset:
		var o offsetValue
		if err := json.Unmarshal(raw, &o); err != nil {
			return fmt.Errorf("state offset at %d: %w", rec.Offset, err)
		}
		s.next = max(s.next, o.Next)
	default:
		var e entry
		if err := json.Unmarshal(raw, &e); err != nil {
			return fmt.Errorf("state %s at %d: %w", key, rec.Offset, err)
		}
		if s.disk != nil {
			prev := s.entries[key]
			if err := s.disk.offloadDuringReplay(key, &e, prev != nil && prev.respLen > 0); err != nil {
				return fmt.Errorf("offload state %s at %d: %w", key, rec.Offset, err)
			}
		}
		s.entries[key] = &e
	}
	return nil
}
