package bridge

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/klauspost/compress/zstd"
)

// signDomainDisk domain-separates local disk snapshots and WAL batch frames
// from Kafka wire signatures (D10).
const signDomainDisk = "http-over-kafka/bridge-disk/v1"

const (
	diskFormatVersion       = 1
	defaultCompactThreshold = 4096
	maxDiskFrameBytes       = 64 << 20  // 64 MiB defensive compressed frame cap
	maxDiskDecodedBytes     = 512 << 20 // 512 MiB cap for Ed25519-verified aggregate snapshot/WAL JSON

	diskSnapFile = "snapshot.dat"
	diskWALFile  = "wal.dat"
	diskRespFile = "responses.dat"
)

var (
	diskSnapMagic = [4]byte{'H', 'O', 'K', 'S'}
	diskWALMagic  = [4]byte{'H', 'O', 'K', 'W'}
	diskZstdDec   = mustDiskZstdDecoder()

	errDiskGenChanged = errors.New("disk blob generation changed")
	errDiskTampered   = errors.New("disk state failed integrity check")

	diskHashBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 64<<10)
			return &b
		},
	}
)

func mustDiskZstdDecoder() *zstd.Decoder {
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderMaxMemory(maxDiskDecodedBytes),
	)
	if err != nil {
		panic(err)
	}
	return dec
}

func decodeDiskPayload(b []byte) ([]byte, error) {
	if !isZstd(b) {
		return b, nil
	}
	raw, err := diskZstdDec.DecodeAll(b, nil)
	if err != nil {
		return nil, fmt.Errorf("zstd disk payload: %w", err)
	}
	if int64(len(raw)) > maxDiskDecodedBytes {
		return nil, fmt.Errorf("zstd disk payload exceeds %d bytes", maxDiskDecodedBytes)
	}
	return raw, nil
}

type diskRestoreResult string

const (
	diskRestoreCold        diskRestoreResult = "cold"
	diskRestoreIncremental diskRestoreResult = "incremental"
	diskRestoreFallback    diskRestoreResult = "fallback"
)

// diskIdentity binds a partition's local directory to the exact Kafka topics,
// partition layout, genesis, and bridge signing key that produced it. Any
// mismatch invalidates local state and forces a clean restore from Kafka 0.
type diskIdentity struct {
	Version          int    `json:"version"`
	Service          string `json:"service"`
	Partition        int32  `json:"partition"`
	StateTopicID     string `json:"stateTopicId"`
	CommandTopicID   string `json:"commandTopicId"`
	LayoutPartitions int    `json:"layoutPartitions"`
	LayoutGenesis    string `json:"layoutGenesis"`
	KeyID            string `json:"keyId"`
}

type diskEntry struct {
	RequestID   string       `json:"requestId"`
	Fingerprint string       `json:"fingerprint"`
	Phase       phase        `json:"phase"`
	Attempt     string       `json:"attempt,omitempty"`
	Outcome     wire.Outcome `json:"outcome,omitempty"`
	Unanswered  bool         `json:"unanswered,omitempty"`
	PurgeAfter  time.Time    `json:"purgeAfter"`
	RespOff     int64        `json:"respOff,omitempty"`
	RespLen     uint32       `json:"respLen,omitempty"`
	RespSum     []byte       `json:"respSum,omitempty"`
}

type diskSnapshot struct {
	Identity        diskIdentity         `json:"identity"`
	EpochID         string               `json:"epochId"`
	LastStateOffset int64                `json:"lastStateOffset"`
	Next            int64                `json:"next"`
	Genesis         string               `json:"genesis,omitempty"`
	TransportedOps  []string             `json:"transportedOps,omitempty"`
	RespFileSize    int64                `json:"respFileSize"`
	RespFileSHA256  []byte               `json:"respFileSha256"`
	Entries         map[string]diskEntry `json:"entries"`
}

type diskWALBatch struct {
	LastStateOffset int64                `json:"lastStateOffset"`
	Next            int64                `json:"next"`
	Genesis         *string              `json:"genesis,omitempty"`
	TransportedOps  *[]string            `json:"transportedOps,omitempty"`
	RespFileSize    int64                `json:"respFileSize"`
	RespFileSHA256  []byte               `json:"respFileSha256"`
	Upserts         map[string]diskEntry `json:"upserts,omitempty"`
	Deletes         []string             `json:"deletes,omitempty"`
}

func toDiskEntry(e *entry) diskEntry {
	de := diskEntry{
		RequestID:   e.RequestID,
		Fingerprint: e.Fingerprint,
		Phase:       e.Phase,
		Attempt:     e.Attempt,
		Outcome:     e.Outcome,
		Unanswered:  e.Unanswered,
		PurgeAfter:  e.PurgeAfter,
	}
	if e.respLen > 0 {
		de.RespOff = e.respOff
		de.RespLen = e.respLen
		de.RespSum = bytes.Clone(e.respSum[:])
	}
	return de
}

func fromDiskEntry(de diskEntry, gen uint32) (*entry, error) {
	e := &entry{
		RequestID:   de.RequestID,
		Fingerprint: de.Fingerprint,
		Phase:       de.Phase,
		Attempt:     de.Attempt,
		Outcome:     de.Outcome,
		Unanswered:  de.Unanswered,
		PurgeAfter:  de.PurgeAfter,
	}
	if de.RespLen > 0 {
		if de.RespOff < 0 || len(de.RespSum) != sha256.Size {
			return nil, fmt.Errorf("%w: invalid response blob metadata", errDiskTampered)
		}
		e.respOff = de.RespOff
		e.respLen = de.RespLen
		e.respGen = gen
		copy(e.respSum[:], de.RespSum)
	}
	return e, nil
}

// diskStore manages one partition's local checkpoint (snapshot.dat + wal.dat)
// and cold response blob store (responses.dat).
//
// Only the partition's single committer goroutine writes to diskStore (or runs
// compaction). Lane goroutines read responses concurrently via readResponse
// under rw.RLock using os.File.ReadAt.
type diskStore struct {
	dir              string
	snapPath         string
	walPath          string
	respPath         string
	id               diskIdentity
	signer           *identity.Signer
	log              *slog.Logger
	fdCount          *atomic.Int64
	compactThreshold int

	rw       sync.RWMutex
	respFile *os.File
	walFile  *os.File
	gen      uint32
	closed   bool

	// Committer / open goroutine fields.
	epochID         string
	lastStateOffset int64
	respSize        int64
	respHasher      hash.Hash
	walSize         int64
	walSeq          uint64
	walOps          int
	deadEntries     int
	dirty           bool
	needSnapshot    bool

	// Transient changes accumulated during open() Kafka replay & genesisClaims.
	replayUpserts   map[string]*entry
	replayDeleteSet map[string]struct{}
	replayGenesis   *string
	replayOps       *[]string
}

func partitionDiskDir(stateDir, service string, partition int32) string {
	return filepath.Join(stateDir, service, fmt.Sprintf("p-%d", partition))
}

func newEpochID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func sum32(h hash.Hash) [32]byte {
	var out [32]byte
	s := h.Sum(nil)
	copy(out[:], s)
	return out
}

func diskSnapSigned(service string, partition int32, payload []byte) []byte {
	b := fmt.Appendf(nil, "snap\x00%s\x00%d\x00", service, partition)
	return append(b, payload...)
}

func diskWALSigned(service string, partition int32, epochID string, seq uint64, payload []byte) []byte {
	b := fmt.Appendf(nil, "wal\x00%s\x00%d\x00%s\x00%d\x00", service, partition, epochID, seq)
	return append(b, payload...)
}

func marshalDiskPayload(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) > stateCompressMinBytes {
		return compressTight(raw), nil
	}
	return raw, nil
}

func mustUint32Len(n int) uint32 {
	if n < 0 || int64(n) > int64(^uint32(0)) {
		panic(fmt.Sprintf("blob size %d overflows uint32", n))
	}
	return uint32(n)
}

func mustUint16Len(n int) uint16 {
	if n < 0 || n > int(^uint16(0)) {
		panic(fmt.Sprintf("header size %d overflows uint16", n))
	}
	return uint16(n)
}

func encodeDiskFrame(magic [4]byte, signer *identity.Signer, signedMsg, payload []byte) []byte {
	kid := signer.KeyID()
	sig := signer.Sign(signDomainDisk, signedMsg)
	hdrLen := 4 + 4 + 2 + len(kid) + ed25519.SignatureSize
	out := make([]byte, hdrLen+len(payload))
	copy(out[0:4], magic[:])
	binary.BigEndian.PutUint32(out[4:8], mustUint32Len(len(payload)))
	binary.BigEndian.PutUint16(out[8:10], mustUint16Len(len(kid)))
	copy(out[10:10+len(kid)], kid)
	copy(out[10+len(kid):hdrLen], sig)
	copy(out[hdrLen:], payload)
	return out
}

func (d *diskStore) openTrackedFile(path string, flag int) (*os.File, error) {
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return nil, err
	}
	if d.fdCount != nil {
		d.fdCount.Add(1)
	}
	return f, nil
}

func (d *diskStore) closeTrackedFile(f **os.File) error {
	if *f == nil {
		return nil
	}
	err := (*f).Close()
	*f = nil
	if d.fdCount != nil {
		d.fdCount.Add(-1)
	}
	return err
}

// Close closes the open WAL and response blob file descriptors.
func (d *diskStore) Close() error {
	if d == nil {
		return nil
	}
	d.rw.Lock()
	defer d.rw.Unlock()
	d.closed = true
	err1 := d.closeTrackedFile(&d.walFile)
	err2 := d.closeTrackedFile(&d.respFile)
	return errors.Join(err1, err2)
}

// openDiskStore loads and verifies any existing checkpoint in dir, or resets
// dir when cold, mismatched, or tampered.
func openDiskStore(
	dir string,
	wantID diskIdentity,
	signer *identity.Signer,
	fenceOffset int64,
	compactThreshold int,
	log *slog.Logger,
	fdCount *atomic.Int64,
) (store, int64, bool, diskRestoreResult, error) {
	if compactThreshold <= 0 {
		compactThreshold = defaultCompactThreshold
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return store{}, 0, false, diskRestoreCold, fmt.Errorf("create state dir: %w", err)
	}
	cleanTempFiles(dir)

	d := &diskStore{
		dir:              dir,
		snapPath:         filepath.Join(dir, diskSnapFile),
		walPath:          filepath.Join(dir, diskWALFile),
		respPath:         filepath.Join(dir, diskRespFile),
		id:               wantID,
		signer:           signer,
		log:              log,
		fdCount:          fdCount,
		compactThreshold: compactThreshold,
		gen:              1,
		lastStateOffset:  -1,
		respHasher:       sha256.New(),
		replayUpserts:    map[string]*entry{},
		replayDeleteSet:  map[string]struct{}{},
	}

	hasSnap := fileExists(d.snapPath)
	hasWAL := fileExists(d.walPath)
	hasResp := fileExists(d.respPath)
	if !hasSnap && !hasWAL && !hasResp {
		st, err := d.initFresh()
		if err != nil {
			return store{}, 0, false, diskRestoreCold, err
		}
		return st, 0, false, diskRestoreCold, nil
	}

	st, err := d.tryLoadExisting(fenceOffset)
	if err != nil {
		log.Warn("local disk dedup state discarded; falling back to full Kafka restore",
			"partition", wantID.Partition, "dir", dir, "reason", err)
		_ = d.Close()
		if werr := wipeDirContents(dir); werr != nil {
			return store{}, 0, false, diskRestoreFallback, fmt.Errorf("wipe untrusted state dir: %w", werr)
		}
		st, err = d.initFresh()
		if err != nil {
			return store{}, 0, false, diskRestoreFallback, err
		}
		return st, 0, false, diskRestoreFallback, nil
	}

	startOffset := d.lastStateOffset + 1
	return st, startOffset, true, diskRestoreIncremental, nil
}

func (d *diskStore) initFresh() (store, error) {
	d.epochID = newEpochID()
	d.lastStateOffset = -1
	d.respSize = 0
	d.respHasher = sha256.New()
	d.walSize = 0
	d.walSeq = 0
	d.walOps = 0
	d.deadEntries = 0
	d.dirty = false
	d.closed = false
	d.needSnapshot = true
	d.replayUpserts = map[string]*entry{}
	d.replayDeleteSet = map[string]struct{}{}
	d.replayGenesis = nil
	d.replayOps = nil

	rf, err := d.openTrackedFile(d.respPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return store{}, fmt.Errorf("init responses file: %w", err)
	}
	wf, err := d.openTrackedFile(d.walPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("init wal file: %w", err)
	}
	d.respFile = rf
	d.walFile = wf
	return store{entries: map[string]*entry{}, disk: d}, nil
}

func (d *diskStore) tryLoadExisting(fenceOffset int64) (store, error) {
	snapBytes, err := os.ReadFile(d.snapPath)
	if err != nil {
		return store{}, fmt.Errorf("read snapshot: %w", err)
	}
	snap, err := d.verifyAndDecodeSnapshot(snapBytes)
	if err != nil {
		return store{}, err
	}
	if snap.Identity != d.id {
		return store{}, fmt.Errorf("identity mismatch: disk=%+v current=%+v", snap.Identity, d.id)
	}
	if snap.LastStateOffset < 0 || snap.LastStateOffset >= fenceOffset {
		return store{}, fmt.Errorf("snapshot offset %d invalid for fence %d", snap.LastStateOffset, fenceOffset)
	}
	if snap.RespFileSize < 0 || len(snap.RespFileSHA256) != sha256.Size {
		return store{}, fmt.Errorf("%w: invalid snapshot response file digest", errDiskTampered)
	}

	entries := make(map[string]*entry, len(snap.Entries))
	for k, de := range snap.Entries {
		e, err := fromDiskEntry(de, d.gen)
		if err != nil {
			return store{}, err
		}
		entries[k] = e
	}

	lastStateOffset := snap.LastStateOffset
	next := snap.Next
	genesis := snap.Genesis
	transportedOps := normalizeOpList(snap.TransportedOps)
	respSize := snap.RespFileSize
	var respSHA [32]byte
	copy(respSHA[:], snap.RespFileSHA256)

	// Read and verify WAL frames chained to snap.EpochID.
	walBytes, err := os.ReadFile(d.walPath)
	if err != nil {
		return store{}, fmt.Errorf("read wal: %w", err)
	}
	validWALPos := 0
	seq := uint64(0)
	walOps := 0
	deadEntries := 0
	truncatedWAL := false
	trust := d.signer.Self()

	for validWALPos < len(walBytes) {
		rem := walBytes[validWALPos:]
		if isAllZero(rem) {
			truncatedWAL = true
			break
		}
		// Partial trailing header: accept as truncated tail only if leading bytes match WAL magic prefix.
		if len(rem) < 10 {
			prefixLen := min(len(rem), len(diskWALMagic))
			if !bytes.Equal(rem[:prefixLen], diskWALMagic[:prefixLen]) {
				return store{}, fmt.Errorf("%w: invalid wal frame magic", errDiskTampered)
			}
			truncatedWAL = true
			break
		}
		if [4]byte(rem[0:4]) != diskWALMagic {
			return store{}, fmt.Errorf("%w: invalid wal frame magic", errDiskTampered)
		}
		payloadLen := binary.BigEndian.Uint32(rem[4:8])
		kidLen := int(binary.BigEndian.Uint16(rem[8:10]))
		if payloadLen > maxDiskFrameBytes || kidLen == 0 || kidLen > 64 {
			return store{}, fmt.Errorf("%w: corrupt wal frame header", errDiskTampered)
		}
		hdrLen := 10 + kidLen + ed25519.SignatureSize
		frameLen := hdrLen + int(payloadLen)
		if frameLen > len(rem) {
			// If kid is already completely present in the truncated frame and is foreign, treat as tampered.
			if len(rem) >= 10+kidLen && string(rem[10:10+kidLen]) != d.id.KeyID {
				return store{}, fmt.Errorf("%w: foreign key id in wal frame", errDiskTampered)
			}
			truncatedWAL = true
			break
		}

		kid := string(rem[10 : 10+kidLen])
		sig := rem[10+kidLen : hdrLen]
		payload := rem[hdrLen:frameLen]
		signedMsg := diskWALSigned(d.id.Service, d.id.Partition, snap.EpochID, seq, payload)
		if err := trust.Verify(kid, signDomainDisk, signedMsg, sig); err != nil {
			return store{}, fmt.Errorf("%w: wal frame %d signature: %s", errDiskTampered, seq, err.Error())
		}
		raw, err := decodeDiskPayload(payload)
		if err != nil {
			return store{}, fmt.Errorf("%w: decode wal frame %d: %s", errDiskTampered, seq, err.Error())
		}
		var batch diskWALBatch
		if err := json.Unmarshal(raw, &batch); err != nil {
			return store{}, fmt.Errorf("%w: unmarshal wal frame %d: %s", errDiskTampered, seq, err.Error())
		}
		if batch.LastStateOffset < lastStateOffset || batch.LastStateOffset >= fenceOffset {
			return store{}, fmt.Errorf("wal frame %d offset %d out of range [%d, %d)", seq, batch.LastStateOffset, lastStateOffset, fenceOffset)
		}
		if batch.RespFileSize < respSize || len(batch.RespFileSHA256) != sha256.Size {
			return store{}, fmt.Errorf("%w: invalid wal frame %d response digest", errDiskTampered, seq)
		}

		for _, k := range batch.Deletes {
			if prev := entries[k]; prev != nil {
				deadEntries++
			}
			delete(entries, k)
		}
		for k, de := range batch.Upserts {
			e, err := fromDiskEntry(de, d.gen)
			if err != nil {
				return store{}, err
			}
			if prev := entries[k]; prev != nil && prev.respLen > 0 {
				deadEntries++
			}
			entries[k] = e
		}
		next = max(next, batch.Next)
		if batch.Genesis != nil {
			genesis = *batch.Genesis
		}
		if batch.TransportedOps != nil {
			transportedOps = normalizeOpList(*batch.TransportedOps)
		}
		lastStateOffset = batch.LastStateOffset
		respSize = batch.RespFileSize
		copy(respSHA[:], batch.RespFileSHA256)
		walOps += max(1, len(batch.Upserts)+len(batch.Deletes))
		validWALPos += frameLen
		seq++
	}

	if truncatedWAL {
		d.log.Warn("truncating incomplete trailing disk WAL frame; missing tail will replay from Kafka",
			"partition", d.id.Partition, "validBytes", validWALPos, "totalBytes", len(walBytes), "lastStateOffset", lastStateOffset)
	}

	// Verify entry blob bounds against verified respSize.
	for k, e := range entries {
		if e.respLen > 0 && (e.respOff < 0 || e.respOff+int64(e.respLen) > respSize) {
			return store{}, fmt.Errorf("%w: entry %q response [%d, %d) exceeds responses.dat size %d",
				errDiskTampered, k, e.respOff, e.respOff+int64(e.respLen), respSize)
		}
	}

	// Open and verify responses.dat against the signed cumulative SHA-256 digest.
	rf, err := d.openTrackedFile(d.respPath, os.O_RDWR)
	if err != nil {
		return store{}, fmt.Errorf("open responses file: %w", err)
	}
	info, err := rf.Stat()
	if err != nil {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("stat responses file: %w", err)
	}
	if info.Size() < respSize {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("%w: responses.dat truncated (%d < %d)", errDiskTampered, info.Size(), respSize)
	}
	if info.Size() > respSize {
		if err := rf.Truncate(respSize); err != nil {
			_ = d.closeTrackedFile(&rf)
			return store{}, fmt.Errorf("truncate trailing responses bytes: %w", err)
		}
	}

	hasher := sha256.New()
	copyBuf := diskHashBufPool.Get().(*[]byte)
	copied, copyErr := io.CopyBuffer(hasher, io.NewSectionReader(rf, 0, respSize), *copyBuf)
	diskHashBufPool.Put(copyBuf)
	if copyErr != nil || copied != respSize {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("hash responses.dat: %w", copyErr)
	}
	if sum32(hasher) != respSHA {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("%w: responses.dat SHA-256 mismatch", errDiskTampered)
	}

	// Rewrite verified WAL prefix onto a fresh inode so any unlinked/fenced writer
	// FD cannot interleave bytes with this epoch, and any incomplete tail is gone.
	walTmp := d.walPath + ".tmp"
	wf, err := d.openTrackedFile(walTmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("create clean wal: %w", err)
	}
	if validWALPos > 0 {
		if _, err := wf.WriteAt(walBytes[:validWALPos], 0); err != nil {
			_ = d.closeTrackedFile(&wf)
			_ = d.closeTrackedFile(&rf)
			return store{}, fmt.Errorf("write clean wal: %w", err)
		}
	}
	if err := os.Rename(walTmp, d.walPath); err != nil {
		_ = d.closeTrackedFile(&wf)
		_ = d.closeTrackedFile(&rf)
		return store{}, fmt.Errorf("swap clean wal: %w", err)
	}

	d.respFile = rf
	d.walFile = wf
	d.epochID = snap.EpochID
	d.lastStateOffset = lastStateOffset
	d.respSize = respSize
	d.respHasher = hasher
	d.walSize = int64(validWALPos)
	d.walSeq = seq
	d.walOps = walOps
	d.deadEntries = deadEntries
	d.needSnapshot = false
	return store{entries: entries, next: next, genesis: genesis, transportedOps: transportedOps, disk: d}, nil
}

func (d *diskStore) verifyAndDecodeSnapshot(buf []byte) (diskSnapshot, error) {
	if len(buf) < 10 || [4]byte(buf[0:4]) != diskSnapMagic {
		return diskSnapshot{}, fmt.Errorf("%w: invalid snapshot magic", errDiskTampered)
	}
	payloadLen := binary.BigEndian.Uint32(buf[4:8])
	kidLen := int(binary.BigEndian.Uint16(buf[8:10]))
	if payloadLen > maxDiskFrameBytes || kidLen == 0 || kidLen > 64 {
		return diskSnapshot{}, fmt.Errorf("%w: invalid snapshot header", errDiskTampered)
	}
	hdrLen := 10 + kidLen + ed25519.SignatureSize
	if len(buf) != hdrLen+int(payloadLen) {
		return diskSnapshot{}, fmt.Errorf("%w: snapshot size mismatch (%d != %d)", errDiskTampered, len(buf), hdrLen+int(payloadLen))
	}
	kid := string(buf[10 : 10+kidLen])
	sig := buf[10+kidLen : hdrLen]
	payload := buf[hdrLen:]
	signedMsg := diskSnapSigned(d.id.Service, d.id.Partition, payload)
	if err := d.signer.Self().Verify(kid, signDomainDisk, signedMsg, sig); err != nil {
		return diskSnapshot{}, fmt.Errorf("%w: snapshot signature: %s", errDiskTampered, err.Error())
	}
	raw, err := decodeDiskPayload(payload)
	if err != nil {
		return diskSnapshot{}, fmt.Errorf("%w: decode snapshot: %s", errDiskTampered, err.Error())
	}
	var snap diskSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return diskSnapshot{}, fmt.Errorf("%w: unmarshal snapshot: %s", errDiskTampered, err.Error())
	}
	if snap.EpochID == "" {
		return diskSnapshot{}, fmt.Errorf("%w: empty snapshot epoch", errDiskTampered)
	}
	return snap, nil
}

// --- Replay hooks during open() & genesisClaims() ---

func (d *diskStore) noteReplayDelete(key string, prevHadResp bool) {
	delete(d.replayUpserts, key)
	d.replayDeleteSet[key] = struct{}{}
	d.walOps++
	if prevHadResp {
		d.deadEntries++
	}
}

func (d *diskStore) noteReplayGenesis(g string) {
	d.replayGenesis = &g
}

func (d *diskStore) noteReplayOps(ops []string) {
	cp := normalizeOpList(ops)
	d.replayOps = &cp
}

// offloadDuringReplay writes e.zresp (from a verified Kafka state record or
// committed genesis claim) to responses.dat and clears e.zresp immediately so
// cold restores never accumulate 24h response payloads in RAM.
func (d *diskStore) offloadDuringReplay(key string, e *entry, prevHadResp bool) error {
	if prevHadResp {
		d.deadEntries++
	}
	if len(e.zresp) > 0 {
		sum := sha256.Sum256(e.zresp)
		if _, err := d.respFile.WriteAt(e.zresp, d.respSize); err != nil {
			return fmt.Errorf("write replay response blob: %w", err)
		}
		_, _ = d.respHasher.Write(e.zresp)
		e.respOff = d.respSize
		e.respLen = mustUint32Len(len(e.zresp))
		e.respGen = d.gen
		e.respSum = sum
		d.respSize += int64(len(e.zresp))
		e.zresp = nil
	}
	delete(d.replayDeleteSet, key)
	d.replayUpserts[key] = e
	d.walOps++
	return nil
}

// finishOpen commits the checkpoint state reached at the end of open() (after
// replaying up to fence.Offset and committing any genesisClaims).
func (d *diskStore) finishOpen(st *store, highestStateOffset int64) error {
	defer func() {
		d.replayUpserts = nil
		d.replayDeleteSet = nil
		d.replayGenesis = nil
		d.replayOps = nil
	}()
	d.lastStateOffset = max(d.lastStateOffset, highestStateOffset)
	if d.needSnapshot {
		if d.deadEntries > 0 {
			return d.compact(st)
		}
		return d.writeInitialSnapshot(st)
	}
	if d.shouldCompact() {
		return d.compact(st)
	}
	// Incremental open: append one signed WAL frame advancing lastStateOffset
	// and capturing any replayed tail records or genesis claims.
	upserts := make(map[string]diskEntry, len(d.replayUpserts))
	for k, e := range d.replayUpserts {
		upserts[k] = toDiskEntry(e)
	}
	var deletes []string
	if len(d.replayDeleteSet) > 0 {
		deletes = make([]string, 0, len(d.replayDeleteSet))
		for k := range d.replayDeleteSet {
			deletes = append(deletes, k)
		}
		slices.Sort(deletes)
	}
	digest := sum32(d.respHasher)
	batch := diskWALBatch{
		LastStateOffset: d.lastStateOffset,
		Next:            st.next,
		Genesis:         d.replayGenesis,
		TransportedOps:  d.replayOps,
		RespFileSize:    d.respSize,
		RespFileSHA256:  digest[:],
		Upserts:         upserts,
		Deletes:         deletes,
	}
	return d.appendWALFrame(batch)
}

func (d *diskStore) writeInitialSnapshot(st *store) error {
	if err := d.respFile.Sync(); err != nil {
		return fmt.Errorf("sync responses.dat: %w", err)
	}
	if err := d.walFile.Sync(); err != nil {
		return fmt.Errorf("sync wal.dat: %w", err)
	}
	snapEntries := make(map[string]diskEntry, len(st.entries))
	for k, e := range st.entries {
		snapEntries[k] = toDiskEntry(e)
	}
	digest := sum32(d.respHasher)
	snap := diskSnapshot{
		Identity:        d.id,
		EpochID:         d.epochID,
		LastStateOffset: d.lastStateOffset,
		Next:            st.next,
		Genesis:         st.genesis,
		TransportedOps:  normalizeOpList(st.transportedOps),
		RespFileSize:    d.respSize,
		RespFileSHA256:  digest[:],
		Entries:         snapEntries,
	}
	if err := d.writeSnapshotFile(snap); err != nil {
		return err
	}
	d.needSnapshot = false
	d.walSize = 0
	d.walSeq = 0
	d.walOps = 0
	d.deadEntries = 0
	syncDir(d.dir)
	return nil
}

func (d *diskStore) writeSnapshotFile(snap diskSnapshot) error {
	payload, err := marshalDiskPayload(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	signedMsg := diskSnapSigned(d.id.Service, d.id.Partition, payload)
	frame := encodeDiskFrame(diskSnapMagic, d.signer, signedMsg, payload)
	tmp := d.snapPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create snapshot.tmp: %w", err)
	}
	if _, err := f.Write(frame); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write snapshot.tmp: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("sync snapshot.tmp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close snapshot.tmp: %w", err)
	}
	if err := os.Rename(tmp, d.snapPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename snapshot: %w", err)
	}
	return nil
}

func (d *diskStore) appendWALFrame(batch diskWALBatch) error {
	payload, err := marshalDiskPayload(batch)
	if err != nil {
		return fmt.Errorf("marshal wal batch: %w", err)
	}
	signedMsg := diskWALSigned(d.id.Service, d.id.Partition, d.epochID, d.walSeq, payload)
	frame := encodeDiskFrame(diskWALMagic, d.signer, signedMsg, payload)
	if _, err := d.walFile.WriteAt(frame, d.walSize); err != nil {
		return fmt.Errorf("write wal frame: %w", err)
	}
	d.walSize += int64(len(frame))
	d.walSeq++
	return nil
}

// --- Runtime batch commit (AFTER EndTransaction succeeds!) ---

type stagedBlob struct {
	off int64
	len uint32
	sum [32]byte
}

// commitBatch persists a committed Kafka transaction's state mutations to
// responses.dat and wal.dat. On success, each written entry's zresp is cleared
// from heap memory. On I/O failure, dirty is set and zresp stays intact in RAM
// so in-memory truth remains uncorrupted until the next reopen().
func (d *diskStore) commitBatch(
	maxStateOffset int64,
	writes map[string]*entry,
	purged []string,
	next int64,
	overwrittenBlobs int,
) error {
	if d == nil || d.dirty {
		return nil
	}

	// Snapshot running SHA-256 state before appending so failure leaves dirty cleanly.
	hasherCopy := sha256.New()
	if bm, ok := d.respHasher.(encoding.BinaryMarshaler); ok {
		if state, err := bm.MarshalBinary(); err == nil {
			_ = hasherCopy.(encoding.BinaryUnmarshaler).UnmarshalBinary(state)
		}
	}

	pos := d.respSize
	staged := make(map[string]stagedBlob, len(writes))
	upserts := make(map[string]diskEntry, len(writes))

	// Deterministic write order for reproducible blob layout.
	keys := make([]string, 0, len(writes))
	for k := range writes {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	d.rw.RLock()
	rf := d.respFile
	if d.closed || rf == nil {
		d.rw.RUnlock()
		d.dirty = true
		return errors.New("disk store closed")
	}
	for _, k := range keys {
		e := writes[k]
		de := diskEntry{
			RequestID:   e.RequestID,
			Fingerprint: e.Fingerprint,
			Phase:       e.Phase,
			Attempt:     e.Attempt,
			Outcome:     e.Outcome,
			Unanswered:  e.Unanswered,
			PurgeAfter:  e.PurgeAfter,
		}
		if len(e.zresp) > 0 {
			sum := sha256.Sum256(e.zresp)
			if _, err := rf.WriteAt(e.zresp, pos); err != nil {
				d.rw.RUnlock()
				d.dirty = true
				return fmt.Errorf("append response blob: %w", err)
			}
			_, _ = hasherCopy.Write(e.zresp)
			sb := stagedBlob{off: pos, len: mustUint32Len(len(e.zresp)), sum: sum}
			staged[k] = sb
			de.RespOff = sb.off
			de.RespLen = sb.len
			de.RespSum = bytes.Clone(sum[:])
			pos += int64(len(e.zresp))
		}
		upserts[k] = de
	}
	d.rw.RUnlock()

	lastOff := max(d.lastStateOffset, maxStateOffset)
	digest := sum32(hasherCopy)
	batch := diskWALBatch{
		LastStateOffset: lastOff,
		Next:            next,
		RespFileSize:    pos,
		RespFileSHA256:  digest[:],
		Upserts:         upserts,
		Deletes:         purged,
	}
	if err := d.appendWALFrame(batch); err != nil {
		d.dirty = true
		return err
	}

	// Both responses.dat and wal.dat writes succeeded: release heap zresp slices!
	for k, e := range writes {
		if sb, ok := staged[k]; ok {
			e.respOff = sb.off
			e.respLen = sb.len
			e.respGen = d.gen
			e.respSum = sb.sum
			e.zresp = nil
		}
	}
	d.respSize = pos
	d.respHasher = hasherCopy
	d.lastStateOffset = lastOff
	d.walOps += max(1, len(writes)+len(purged))
	d.deadEntries += len(purged) + overwrittenBlobs
	return nil
}

func (d *diskStore) shouldCompact() bool {
	if d == nil || d.dirty || d.compactThreshold <= 0 {
		return false
	}
	return d.walOps >= d.compactThreshold || d.deadEntries >= d.compactThreshold
}

// compact rewrites responses.dat with only surviving live entries, writes a
// fresh signed snapshot.dat, resets wal.dat to empty, and atomically swaps
// file handles and generation numbers.
//
// When mu is non-nil (runtime compaction from commitBatch), st.entries and
// the diskStore file handles are swapped together under mu + d.rw.Lock so
// concurrent lane replay calls never observe a closed file or stale offset.
func (d *diskStore) compactWithLock(mu *sync.Mutex, st *store) error {
	if d == nil || d.dirty {
		return nil
	}

	var (
		origEntries    map[string]*entry
		next           int64
		genesis        string
		transportedOps []string
	)
	if mu != nil {
		mu.Lock()
	}
	origEntries = make(map[string]*entry, len(st.entries))
	for k, e := range st.entries {
		origEntries[k] = e
	}
	next = st.next
	genesis = st.genesis
	transportedOps = normalizeOpList(st.transportedOps)
	if mu != nil {
		mu.Unlock()
	}

	newGen := d.gen + 1
	newEpoch := newEpochID()
	respTmpPath := d.respPath + ".tmp"
	walTmpPath := d.walPath + ".tmp"

	respTmp, err := d.openTrackedFile(respTmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		return fmt.Errorf("create compacted responses.tmp: %w", err)
	}
	cleanupRespTmp := func() {
		_ = d.closeTrackedFile(&respTmp)
		_ = os.Remove(respTmpPath)
	}

	keys := make([]string, 0, len(origEntries))
	for k := range origEntries {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	newHasher := sha256.New()
	var newRespSize int64
	newEntries := make(map[string]*entry, len(origEntries))
	snapEntries := make(map[string]diskEntry, len(origEntries))
	var scratch []byte

	for _, k := range keys {
		oldE := origEntries[k]
		ne := *oldE
		ne.zresp = nil
		if oldE.respLen > 0 {
			if int(oldE.respLen) > cap(scratch) {
				scratch = make([]byte, oldE.respLen)
			} else {
				scratch = scratch[:oldE.respLen]
			}
			d.rw.RLock()
			_, rerr := d.respFile.ReadAt(scratch, oldE.respOff)
			d.rw.RUnlock()
			if rerr != nil {
				cleanupRespTmp()
				return fmt.Errorf("read blob for compaction (%s): %w", k, rerr)
			}
			if sha256.Sum256(scratch) != oldE.respSum {
				cleanupRespTmp()
				return fmt.Errorf("%w: blob checksum mismatch during compaction (%s)", errStateTampered, k)
			}
			if _, err := respTmp.WriteAt(scratch, newRespSize); err != nil {
				cleanupRespTmp()
				return fmt.Errorf("write compacted blob: %w", err)
			}
			_, _ = newHasher.Write(scratch)
			ne.respOff = newRespSize
			ne.respLen = oldE.respLen
			ne.respGen = newGen
			ne.respSum = oldE.respSum
			newRespSize += int64(oldE.respLen)
		} else {
			ne.respOff = 0
			ne.respLen = 0
			ne.respGen = 0
			ne.respSum = [32]byte{}
		}
		newEntries[k] = &ne
		snapEntries[k] = toDiskEntry(&ne)
	}

	if err := respTmp.Sync(); err != nil {
		cleanupRespTmp()
		return fmt.Errorf("sync compacted responses.tmp: %w", err)
	}

	walTmp, err := d.openTrackedFile(walTmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		cleanupRespTmp()
		return fmt.Errorf("create compacted wal.tmp: %w", err)
	}
	cleanupAllTmp := func() {
		_ = d.closeTrackedFile(&walTmp)
		_ = os.Remove(walTmpPath)
		cleanupRespTmp()
	}
	if err := walTmp.Sync(); err != nil {
		cleanupAllTmp()
		return fmt.Errorf("sync compacted wal.tmp: %w", err)
	}

	// Prepare signed snapshot.tmp before swapping active files.
	digest := sum32(newHasher)
	snap := diskSnapshot{
		Identity:        d.id,
		EpochID:         newEpoch,
		LastStateOffset: d.lastStateOffset,
		Next:            next,
		Genesis:         genesis,
		TransportedOps:  transportedOps,
		RespFileSize:    newRespSize,
		RespFileSHA256:  digest[:],
		Entries:         snapEntries,
	}
	payload, err := marshalDiskPayload(snap)
	if err != nil {
		cleanupAllTmp()
		return fmt.Errorf("marshal compacted snapshot: %w", err)
	}
	signedMsg := diskSnapSigned(d.id.Service, d.id.Partition, payload)
	snapFrame := encodeDiskFrame(diskSnapMagic, d.signer, signedMsg, payload)
	snapTmpPath := d.snapPath + ".tmp"
	if err := writeAndSyncFile(snapTmpPath, snapFrame); err != nil {
		cleanupAllTmp()
		return fmt.Errorf("write compacted snapshot.tmp: %w", err)
	}

	// Critical section: swap files, generation, and st.entries atomically.
	if mu != nil {
		mu.Lock()
	}
	d.rw.Lock()
	if err := os.Rename(respTmpPath, d.respPath); err != nil {
		d.rw.Unlock()
		if mu != nil {
			mu.Unlock()
		}
		_ = os.Remove(snapTmpPath)
		cleanupAllTmp()
		return fmt.Errorf("swap compacted responses.dat: %w", err)
	}
	if err := os.Rename(walTmpPath, d.walPath); err != nil {
		d.dirty = true
		d.rw.Unlock()
		if mu != nil {
			mu.Unlock()
		}
		_ = os.Remove(snapTmpPath)
		_ = d.closeTrackedFile(&walTmp)
		_ = d.closeTrackedFile(&respTmp)
		return fmt.Errorf("swap compacted wal.dat: %w", err)
	}
	if err := os.Rename(snapTmpPath, d.snapPath); err != nil {
		d.dirty = true
		d.rw.Unlock()
		if mu != nil {
			mu.Unlock()
		}
		_ = d.closeTrackedFile(&walTmp)
		_ = d.closeTrackedFile(&respTmp)
		return fmt.Errorf("swap compacted snapshot.dat: %w", err)
	}

	_ = d.closeTrackedFile(&d.respFile)
	_ = d.closeTrackedFile(&d.walFile)
	d.respFile = respTmp
	d.walFile = walTmp
	d.gen = newGen
	d.epochID = newEpoch
	d.respSize = newRespSize
	d.respHasher = newHasher
	d.walSize = 0
	d.walSeq = 0
	d.walOps = 0
	d.deadEntries = 0
	d.needSnapshot = false
	st.entries = newEntries
	d.rw.Unlock()
	if mu != nil {
		mu.Unlock()
	}
	syncDir(d.dir)
	return nil
}

func (d *diskStore) compact(st *store) error {
	return d.compactWithLock(nil, st)
}

// --- Cold replay read path (thread-safe across concurrent lanes) ---

func (d *diskStore) readResponse(e *entry) (wire.Response, error) {
	if e == nil || e.respLen == 0 {
		return wire.Response{}, errors.New("entry has no stored response")
	}
	d.rw.RLock()
	if d.closed || d.respFile == nil {
		d.rw.RUnlock()
		return wire.Response{}, errStaleGen
	}
	if e.respGen != d.gen {
		d.rw.RUnlock()
		return wire.Response{}, errDiskGenChanged
	}
	buf := make([]byte, e.respLen)
	_, err := d.respFile.ReadAt(buf, e.respOff)
	d.rw.RUnlock()
	if err != nil {
		return wire.Response{}, fmt.Errorf("read stored response at %d (%d bytes): %w", e.respOff, e.respLen, err)
	}
	if sha256.Sum256(buf) != e.respSum {
		return wire.Response{}, fmt.Errorf("%w: disk response blob checksum mismatch", errStateTampered)
	}
	return decodeCompressedResponse(buf)
}

// --- Filesystem helpers ---

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func cleanTempFiles(dir string) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".tmp") {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

func wipeDirContents(dir string) error {
	ents, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	syncDir(dir)
	return nil
}

func writeAndSyncFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

func syncDir(dir string) {
	if f, err := os.Open(dir); err == nil {
		_ = f.Sync()
		_ = f.Close()
	}
}

func isAllZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}
