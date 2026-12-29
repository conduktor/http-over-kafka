package bridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

func testBridgeKeys(t *testing.T) (*identity.Signer, identity.TrustedKeys) {
	t.Helper()
	raw := bytes.Repeat([]byte{0x42}, 32)
	signer, err := identity.NewSigner(identity.RoleBridge, "bridge-k1", raw)
	if err != nil {
		t.Fatal(err)
	}
	return signer, signer.Self()
}

func largeJSONResponse(t *testing.T, reqID string, items int) (wire.Response, int) {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString(`{"orderId":"ord-987654321","status":"CONFIRMED","currency":"EUR","lineItems":[`)
	for i := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"sku":"SKU-%04d","description":"Enterprise streaming subscription seat tier standard","quantity":%d,"unitPriceCents":4900,"taxRate":0.20}`, i, (i%5)+1)
	}
	buf.WriteString(`]}`)
	rawBody := buf.Bytes()
	resp := wire.Response{
		V:         wire.Version,
		RequestID: reqID,
		Status:    201,
		Headers:   wire.Headers{"content-type": {"application/json"}, "location": {"/orders/ord-987654321"}},
		Body:      wire.NewBody(rawBody),
	}
	if err := resp.Validate(); err != nil {
		t.Fatal(err)
	}
	unpackedJSON, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	return resp, len(unpackedJSON)
}

func TestStateRecordCompressionAndInMemoryFootprint(t *testing.T) {
	signer, trust := testBridgeKeys(t)
	topic := StateTopic("orders")
	reqID := wire.NewRequestID()
	resp, rawRespBytes := largeJSONResponse(t, reqID, 120) // ~17 KB JSON response

	purge := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	orig := &entry{
		RequestID:   reqID,
		Fingerprint: strings.Repeat("a", 64),
		Phase:       done,
		Outcome:     wire.OutcomeSucceeded,
		PurgeAfter:  purge,
	}
	if err := orig.setResponse(resp); err != nil {
		t.Fatal(err)
	}

	// Verify in-memory compressed footprint (both len and backing array cap!).
	memCap := orig.compressedResponseCap()
	if memCap == 0 || memCap >= rawRespBytes/4 {
		t.Fatalf("in-memory compressed response cap = %d bytes, want < %d (raw JSON = %d)", memCap, rawRespBytes/4, rawRespBytes)
	}

	// Encode wire record: must be >512B plain JSON, so compressed with zstd on wire.
	plainEntryJSON, err := json.Marshal(orig)
	if err != nil {
		t.Fatal(err)
	}
	if len(plainEntryJSON) <= stateCompressMinBytes {
		t.Fatalf("plain JSON too small (%d bytes) to exercise compression threshold", len(plainEntryJSON))
	}

	rec, err := stateRecord(signer, topic, 2, "i:checkout:createOrder:idem-1", orig)
	if err != nil {
		t.Fatal(err)
	}
	if !isZstd(rec.Value) {
		t.Fatalf("wire value missing zstd magic prefix: first bytes = %x", rec.Value[:min(8, len(rec.Value))])
	}
	savingsPct := 100.0 * (1.0 - float64(len(rec.Value))/float64(len(plainEntryJSON)))
	t.Logf("large response entry: plain=%dB wireZstd=%dB (%.1f%% smaller) inMemCap=%dB",
		len(plainEntryJSON), len(rec.Value), savingsPct, memCap)
	if len(rec.Value) >= len(plainEntryJSON)/3 {
		t.Fatalf("expected >66%% wire byte savings, got plain=%d wire=%d", len(plainEntryJSON), len(rec.Value))
	}

	// Signature verifies unchanged over compressed bytes.
	if err := verifyStateRecord(trust, rec); err != nil {
		t.Fatalf("verifyStateRecord on compressed record: %v", err)
	}

	// Restore into store and verify metadata is immediately accessible while
	// response() unpacks identically on demand.
	st := store{entries: map[string]*entry{}}
	if err := st.apply(rec); err != nil {
		t.Fatalf("store.apply compressed record: %v", err)
	}
	got := st.entries["i:checkout:createOrder:idem-1"]
	if got == nil || got.RequestID != reqID || got.Phase != done || got.Outcome != wire.OutcomeSucceeded || !got.PurgeAfter.Equal(purge) {
		t.Fatalf("restored metadata mismatch: %+v", got)
	}
	if got.compressedResponseCap() >= rawRespBytes/4 {
		t.Fatalf("restored in-memory cap bloated to %d (raw=%d)", got.compressedResponseCap(), rawRespBytes)
	}
	gotResp, err := got.response()
	if err != nil {
		t.Fatalf("on-demand response(): %v", err)
	}
	if gotResp.Status != 201 || gotResp.Headers.Get("location") != "/orders/ord-987654321" ||
		!bytes.Equal(gotResp.Body.Bytes(), resp.Body.Bytes()) {
		t.Fatalf("decompressed response differs from original")
	}
}

func TestSmallStateRecordsStayPlainJSONAndTombstonesWork(t *testing.T) {
	signer, trust := testBridgeKeys(t)
	topic := StateTopic("payments")

	small := &entry{
		RequestID:   wire.NewRequestID(),
		Fingerprint: strings.Repeat("b", 64),
		Phase:       started,
		Attempt:     "0102030405060708",
		PurgeAfter:  time.Now().Add(5 * time.Minute).UTC(),
	}
	rec, err := stateRecord(signer, topic, 0, "r:req-small", small)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Value) == 0 || rec.Value[0] != '{' || isZstd(rec.Value) {
		t.Fatalf("small entry (<512B) should remain plain JSON starting with '{', got %q", rec.Value)
	}
	if err := verifyStateRecord(trust, rec); err != nil {
		t.Fatal(err)
	}

	st := store{entries: map[string]*entry{}}
	if err := st.apply(rec); err != nil {
		t.Fatal(err)
	}
	if e := st.entries["r:req-small"]; e == nil || e.Phase != started || e.Attempt != "0102030405060708" || e.hasResponse() {
		t.Fatalf("restored small entry: %+v", e)
	}

	// Tombstone deletes the entry.
	tomb, err := stateRecord(signer, topic, 0, "r:req-small", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyStateRecord(trust, tomb); err != nil {
		t.Fatal(err)
	}
	if err := st.apply(tomb); err != nil {
		t.Fatal(err)
	}
	if _, exists := st.entries["r:req-small"]; exists {
		t.Fatal("tombstone did not delete entry")
	}
}

func TestBackwardCompatibilityWithLegacyPlainJSONRecords(t *testing.T) {
	signer, trust := testBridgeKeys(t)
	topic := StateTopic("orders")
	reqID := wire.NewRequestID()
	resp, rawRespBytes := largeJSONResponse(t, reqID, 60) // ~8.5 KB plain JSON (>512B, uncompressed!)

	// Construct a legacy pre-compression plain JSON state record (>512 bytes, starts with '{').
	legacyPayload, err := json.Marshal(map[string]any{
		"requestId":   reqID,
		"fingerprint": strings.Repeat("c", 64),
		"phase":       "done",
		"outcome":     "Succeeded",
		"response":    resp,
		"purgeAfter":  time.Now().Add(12 * time.Hour).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(legacyPayload) <= stateCompressMinBytes || legacyPayload[0] != '{' {
		t.Fatalf("expected plain JSON > %dB, got len=%d", stateCompressMinBytes, len(legacyPayload))
	}
	legacyRec := signedStateRecord(signer, topic, 1, "i:checkout:createOrder:legacy-1", legacyPayload)

	if err := verifyStateRecord(trust, legacyRec); err != nil {
		t.Fatalf("verify legacy plain JSON record: %v", err)
	}
	st := store{entries: map[string]*entry{}}
	if err := st.apply(legacyRec); err != nil {
		t.Fatalf("apply legacy plain JSON record: %v", err)
	}
	e := st.entries["i:checkout:createOrder:legacy-1"]
	if e == nil || e.RequestID != reqID || !e.hasResponse() {
		t.Fatalf("legacy entry missing or incomplete: %+v", e)
	}
	// Even when restored from legacy uncompressed JSON on wire, in-memory store compresses it!
	if e.compressedResponseCap() >= rawRespBytes/4 {
		t.Fatalf("legacy entry not compressed in RAM: cap=%d raw=%d", e.compressedResponseCap(), rawRespBytes)
	}
	gotResp, err := e.response()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotResp.Body.Bytes(), resp.Body.Bytes()) {
		t.Fatal("legacy response body mismatch after restore")
	}
}

func TestTamperedCompressedStateRecordRejected(t *testing.T) {
	signer, trust := testBridgeKeys(t)
	otherSigner, err := identity.NewSigner(identity.RoleBridge, signer.KeyID(), bytes.Repeat([]byte{0x99}, 32))
	if err != nil {
		t.Fatal(err)
	}
	topic := StateTopic("payments")
	reqID := wire.NewRequestID()
	resp, _ := largeJSONResponse(t, reqID, 40)

	orig := &entry{
		RequestID:   reqID,
		Fingerprint: strings.Repeat("d", 64),
		Phase:       done,
		Outcome:     wire.OutcomeSucceeded,
		PurgeAfter:  time.Now().Add(time.Hour).UTC(),
	}
	if err := orig.setResponse(resp); err != nil {
		t.Fatal(err)
	}
	valid, err := stateRecord(signer, topic, 1, "i:checkout:createCharge:k1", orig)
	if err != nil {
		t.Fatal(err)
	}
	if !isZstd(valid.Value) {
		t.Fatal("expected zstd-compressed record")
	}

	cloneRec := func(r *kgo.Record) *kgo.Record {
		c := *r
		c.Key = bytes.Clone(r.Key)
		c.Value = bytes.Clone(r.Value)
		c.Headers = make([]kgo.RecordHeader, len(r.Headers))
		copy(c.Headers, r.Headers)
		return &c
	}

	cases := map[string]func() *kgo.Record{
		"flipped byte in compressed payload": func() *kgo.Record {
			c := cloneRec(valid)
			c.Value[len(c.Value)/2] ^= 0xff
			return c
		},
		"copied to another key": func() *kgo.Record {
			c := cloneRec(valid)
			c.Key = []byte("i:checkout:createCharge:k2")
			return c
		},
		"copied to another partition": func() *kgo.Record {
			c := cloneRec(valid)
			c.Partition = 2
			return c
		},
		"unsigned compressed payload": func() *kgo.Record {
			c := cloneRec(valid)
			c.Headers = nil
			return c
		},
		"signed by untrusted key": func() *kgo.Record {
			r, _ := stateRecord(otherSigner, topic, 1, "i:checkout:createCharge:k1", orig)
			return r
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			err := verifyStateRecord(trust, build())
			if !errors.Is(err, errStateTampered) {
				t.Fatalf("got %v, want errStateTampered", err)
			}
		})
	}

	// Also verify corrupt zstd frame fails closed in store.apply if signed.
	corruptZstd := append([]byte{0x28, 0xb5, 0x2f, 0xfd}, []byte("not-a-valid-zstd-frame")...)
	signedCorrupt := signedStateRecord(signer, topic, 1, "i:checkout:createCharge:bad", corruptZstd)
	st := store{entries: map[string]*entry{}}
	if err := st.apply(signedCorrupt); err == nil {
		t.Fatal("expected corrupt zstd payload to fail store.apply")
	}
}
