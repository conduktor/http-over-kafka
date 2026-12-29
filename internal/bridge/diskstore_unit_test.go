package bridge

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

func testDiskIdentity(signer *identity.Signer) diskIdentity {
	return diskIdentity{
		Version:          diskFormatVersion,
		Service:          "orders",
		Partition:        1,
		StateTopicID:     "state-uuid-1",
		CommandTopicID:   "cmd-uuid-1",
		LayoutPartitions: 3,
		LayoutGenesis:    "gen-0001",
		KeyID:            signer.KeyID(),
	}
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestDiskStoreUnit_IdentityBindingAllFieldsAndFenceCheck(t *testing.T) {
	signer, _ := testBridgeKeys(t)
	otherSigner, err := identity.NewSigner(identity.RoleBridge, "bridge-k2", bytes.Repeat([]byte{0x77}, 32))
	if err != nil {
		t.Fatal(err)
	}
	baseID := testDiskIdentity(signer)

	seedStore := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		var fds atomic.Int64
		st, startOff, restored, res, err := openDiskStore(dir, baseID, signer, 10, 4096, silentLogger(), &fds)
		if err != nil {
			t.Fatal(err)
		}
		if restored || startOff != 0 || res != diskRestoreCold {
			t.Fatalf("expected cold open, got restored=%v startOff=%d res=%s", restored, startOff, res)
		}
		reqID := wire.NewRequestID()
		resp, _ := largeJSONResponse(t, reqID, 30)
		e := &entry{
			RequestID:   reqID,
			Fingerprint: "fp-seed",
			Phase:       done,
			Outcome:     wire.OutcomeSucceeded,
			PurgeAfter:  time.Now().Add(time.Hour).UTC(),
		}
		if err := e.setResponse(resp); err != nil {
			t.Fatal(err)
		}
		if err := st.disk.offloadDuringReplay("i:checkout:createOrder:seed", e, false); err != nil {
			t.Fatal(err)
		}
		st.entries["i:checkout:createOrder:seed"] = e
		st.next = 7
		if err := st.disk.finishOpen(&st, 10); err != nil {
			t.Fatal(err)
		}
		if err := st.disk.Close(); err != nil {
			t.Fatal(err)
		}
		if fds.Load() != 0 {
			t.Fatalf("leaked fds: %d", fds.Load())
		}
		return dir
	}

	cases := map[string]struct {
		mutateID func(diskIdentity) diskIdentity
		signer   *identity.Signer
		fence    int64
	}{
		"Service mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.Service = "payments"; return id },
			signer:   signer, fence: 20,
		},
		"Partition mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.Partition = 2; return id },
			signer:   signer, fence: 20,
		},
		"StateTopicID mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.StateTopicID = "state-uuid-2"; return id },
			signer:   signer, fence: 20,
		},
		"CommandTopicID mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.CommandTopicID = "cmd-uuid-2"; return id },
			signer:   signer, fence: 20,
		},
		"LayoutPartitions mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.LayoutPartitions = 6; return id },
			signer:   signer, fence: 20,
		},
		"LayoutGenesis mismatch": {
			mutateID: func(id diskIdentity) diskIdentity { id.LayoutGenesis = "gen-0002"; return id },
			signer:   signer, fence: 20,
		},
		"KeyID / Signer rotation": {
			mutateID: func(_ diskIdentity) diskIdentity { return testDiskIdentity(otherSigner) },
			signer:   otherSigner, fence: 20,
		},
		"checkpointStateOffset >= fence.Offset": {
			mutateID: func(id diskIdentity) diskIdentity { return id },
			signer:   signer, fence: 10, // equal to checkpointed LastStateOffset=10 -> must invalidate!
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := seedStore(t)
			var fds atomic.Int64
			st, startOff, restored, res, err := openDiskStore(dir, tc.mutateID(baseID), tc.signer, tc.fence, 4096, silentLogger(), &fds)
			if err != nil {
				t.Fatal(err)
			}
			defer st.disk.Close()
			if restored || startOff != 0 || res != diskRestoreFallback {
				t.Fatalf("expected fallback invalidation, got restored=%v startOff=%d res=%s", restored, startOff, res)
			}
			if len(st.entries) != 0 || st.next != 0 {
				t.Fatalf("stale entries or next survived invalidation: entries=%d next=%d", len(st.entries), st.next)
			}
		})
	}
}

func TestDiskStoreUnit_WriteFailureMarksDirtyWithoutCorruptingInMemoryEntry(t *testing.T) {
	signer, _ := testBridgeKeys(t)
	id := testDiskIdentity(signer)
	dir := t.TempDir()
	var fds atomic.Int64

	st, _, _, _, err := openDiskStore(dir, id, signer, 0, 4096, silentLogger(), &fds)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.disk.finishOpen(&st, 0); err != nil {
		t.Fatal(err)
	}

	// Simulate an unexpected disk failure after Kafka EndTransaction by closing walFile early.
	_ = st.disk.closeTrackedFile(&st.disk.walFile)

	reqID := wire.NewRequestID()
	resp, _ := largeJSONResponse(t, reqID, 20)
	e := &entry{
		RequestID:   reqID,
		Fingerprint: "fp-dirty",
		Phase:       done,
		Outcome:     wire.OutcomeSucceeded,
		PurgeAfter:  time.Now().Add(time.Hour).UTC(),
	}
	if err := e.setResponse(resp); err != nil {
		t.Fatal(err)
	}
	err = st.disk.commitBatch(5, map[string]*entry{"k1": e}, nil, 1, 0)
	if err == nil {
		t.Fatal("expected disk write error when walFile is closed")
	}
	if !st.disk.dirty {
		t.Fatal("expected diskStore.dirty to be true after write failure")
	}
	// Crucial invariant: in-memory entry keeps zresp intact so replay continues to work until reopen!
	if len(e.zresp) == 0 {
		t.Fatal("failed disk write must not discard in-memory zresp")
	}
	gotResp, err := e.response()
	if err != nil || !bytes.Equal(gotResp.Body.Bytes(), resp.Body.Bytes()) {
		t.Fatalf("in-memory response corrupted after failed disk write: %v", err)
	}
	_ = st.disk.Close()
	if fds.Load() != 0 {
		t.Fatalf("leaked fds: %d", fds.Load())
	}
}

func TestDiskStoreUnit_RuntimeBlobTamperingRejectedOnReadAt(t *testing.T) {
	signer, _ := testBridgeKeys(t)
	id := testDiskIdentity(signer)
	dir := t.TempDir()
	var fds atomic.Int64

	st, _, _, _, err := openDiskStore(dir, id, signer, 0, 4096, silentLogger(), &fds)
	if err != nil {
		t.Fatal(err)
	}
	defer st.disk.Close()
	if err := st.disk.finishOpen(&st, 0); err != nil {
		t.Fatal(err)
	}

	reqID := wire.NewRequestID()
	resp, _ := largeJSONResponse(t, reqID, 25)
	e := &entry{
		RequestID:   reqID,
		Fingerprint: "fp-rt",
		Phase:       done,
		Outcome:     wire.OutcomeSucceeded,
		PurgeAfter:  time.Now().Add(time.Hour).UTC(),
	}
	if err := e.setResponse(resp); err != nil {
		t.Fatal(err)
	}
	if err := st.disk.commitBatch(3, map[string]*entry{"k-rt": e}, nil, 1, 0); err != nil {
		t.Fatal(err)
	}
	if len(e.zresp) != 0 {
		t.Fatalf("expected zresp cleared, got %d bytes", len(e.zresp))
	}

	// Flip a byte directly in responses.dat while the store is open!
	respPath := filepath.Join(dir, diskRespFile)
	raw, err := os.ReadFile(respPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xff
	if err := os.WriteFile(respPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	_, err = st.disk.readResponse(e)
	if !errors.Is(err, errStateTampered) {
		t.Fatalf("expected errStateTampered on live responses.dat corruption, got %v", err)
	}
}

func TestDiskStoreUnit_ConcurrentReadsDuringCompactionRaceFree(t *testing.T) {
	signer, _ := testBridgeKeys(t)
	id := testDiskIdentity(signer)
	dir := t.TempDir()
	var fds atomic.Int64

	st, _, _, _, err := openDiskStore(dir, id, signer, 0, 4096, silentLogger(), &fds)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.disk.finishOpen(&st, 0); err != nil {
		t.Fatal(err)
	}

	const nKeys = 20
	wantBodies := make([][]byte, nKeys)
	writes := map[string]*entry{}
	for i := range nKeys {
		reqID := wire.NewRequestID()
		resp, _ := largeJSONResponse(t, reqID, 20+i)
		wantBodies[i] = bytes.Clone(resp.Body.Bytes())
		e := &entry{
			RequestID:   reqID,
			Fingerprint: "fp",
			Phase:       done,
			Outcome:     wire.OutcomeSucceeded,
			PurgeAfter:  time.Now().Add(time.Hour).UTC(),
		}
		if err := e.setResponse(resp); err != nil {
			t.Fatal(err)
		}
		writes[fmt.Sprintf("k-%d", i)] = e
	}
	if err := st.disk.commitBatch(10, writes, nil, 20, 0); err != nil {
		t.Fatal(err)
	}
	for k, e := range writes {
		st.entries[k] = e
	}

	var mu sync.Mutex
	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; ; iter++ {
				select {
				case <-stopReaders:
					return
				default:
				}
				idx := (worker + iter) % nKeys
				key := fmt.Sprintf("k-%d", idx)
				var resp wire.Response
				var rerr error
				for range 3 {
					mu.Lock()
					e := st.entries[key]
					disk := st.disk
					mu.Unlock()
					resp, rerr = disk.readResponse(e)
					if errors.Is(rerr, errDiskGenChanged) {
						continue
					}
					break
				}
				if rerr != nil {
					t.Errorf("concurrent readResponse(%s): %v", key, rerr)
					return
				}
				if !bytes.Equal(resp.Body.Bytes(), wantBodies[idx]) {
					t.Errorf("concurrent readResponse(%s): body mismatch", key)
					return
				}
			}
		}(g)
	}

	// Run 15 compactions concurrently with the 8 reader goroutines!
	for round := range 15 {
		if err := st.disk.compactWithLock(&mu, &st); err != nil {
			close(stopReaders)
			wg.Wait()
			t.Fatalf("compact round %d: %v", round, err)
		}
	}
	close(stopReaders)
	wg.Wait()

	if err := st.disk.Close(); err != nil {
		t.Fatal(err)
	}
	if fds.Load() != 0 {
		t.Fatalf("leaked fds: %d", fds.Load())
	}
}
