package bridge

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/internal/wire"
)

func TestReviewLargeDiskSnapshotReuse(t *testing.T) {
	s, _ := testBridgeKeys(t)
	id := testDiskIdentity(s)
	dir := t.TempDir()
	var fds atomic.Int64
	open := func(fence int64) (store, bool) {
		st, start, incremental, mode, err := openDiskStore(dir, id, s, fence, 4096, slog.Default(), &fds)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("start=%d incremental=%t mode=%s keys=%d", start, incremental, mode, len(st.entries))
		return st, incremental
	}
	st, _ := open(1)
	until := time.Now().UTC().Add(time.Hour)
	const n = 70000
	for i := range n {
		rid := wire.NewRequestID()
		e := &entry{RequestID: rid, Fingerprint: strings.Repeat("a", 64), Phase: done, Outcome: wire.OutcomeSucceeded, PurgeAfter: until}
		r := wire.Response{V: wire.Version, RequestID: rid, Status: 201, Body: wire.NewBody([]byte(`{"id":"ok"}`))}
		if err := e.setResponse(r); err != nil {
			t.Fatal(err)
		}
		k := fmt.Sprintf("i:checkout:createOrder:%d", i)
		if err := st.disk.offloadDuringReplay(k, e, false); err != nil {
			t.Fatal(err)
		}
		st.entries[k] = e
	}
	st.genesis = id.LayoutGenesis
	st.transportedOps = []string{"createOrder"}
	st.next = n
	if err := st.disk.finishOpen(&st, n); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{diskSnapFile, diskWALFile, diskRespFile} {
		fi, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Log(name, fi.Size())
	}
	if err := st.disk.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, reused := open(n + 1)
	if len(reopened.transportedOps) != 1 || reopened.transportedOps[0] != "createOrder" {
		t.Errorf("transportedOps not preserved in snapshot: %v", reopened.transportedOps)
	}
	if err := reopened.disk.Close(); err != nil {
		t.Fatal(err)
	}
	if !reused || len(reopened.entries) != n || fds.Load() != 0 {
		t.Fatalf("large checkpoint not reused: reused=%t entries=%d fds=%d", reused, len(reopened.entries), fds.Load())
	}
}
