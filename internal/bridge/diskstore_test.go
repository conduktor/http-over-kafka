package bridge_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduktor/http-over-kafka/api"
	"github.com/conduktor/http-over-kafka/internal/bridge"
	"github.com/conduktor/http-over-kafka/internal/identity"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/kafkatest"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

// makeLargeOrderPayload builds a deterministic ~17 KB JSON order response body
// with unique per-order digests so compressed blobs stay realistic (~3.5 KB each)
// and replays verify byte-for-byte fidelity across distinct offsets.
func makeLargeOrderPayload(seq int) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `{"id":"ord-%04d","customerId":"cust-%04d","status":"CONFIRMED","currency":"EUR","items":[`, seq, seq)
	for i := range 95 {
		if i > 0 {
			buf.WriteByte(',')
		}
		seed := sha256.Sum256(fmt.Appendf(nil, "order-%d-item-%d", seq, i))
		fmt.Fprintf(&buf, `{"sku":"SKU-%04d","ref":%q,"description":"Enterprise streaming subscription tier","quantity":%d,"unitPriceCents":4900}`,
			i, hex.EncodeToString(seed[:]), (i%5)+1)
	}
	buf.WriteString(`]}`)
	return buf.Bytes()
}

type readyLog struct {
	Msg              string `json:"msg"`
	Partition        int32  `json:"partition"`
	RestoredFromDisk bool   `json:"restoredFromDisk"`
	StartOffset      int64  `json:"startOffset"`
	ReplayedRecords  int    `json:"replayedRecords"`
	Entries          int    `json:"entries"`
}

func parseReadyLogs(raw string) []readyLog {
	var out []readyLog
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var rl readyLog
		if err := json.Unmarshal([]byte(line), &rl); err == nil && rl.Msg == "partition ready" {
			out = append(out, rl)
		}
	}
	return out
}

func scrapeMetrics(reg *telemetry.Registry) string {
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// 1. Incremental restore across bridge restart: 50 keyed commands with ~17 KB
// JSON responses, zero zresp retained in heap memory, zero replayed Kafka state
// records on restart (only #fence added), and byte-for-byte replay via ReadAt.
func TestDiskStore_IncrementalRestoreAndZeroHeapResponses(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		body := makeLargeOrderPayload(n)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Location", fmt.Sprintf("/orders/ord-%04d", n))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	e := newEnv(t, "ord", api.Orders, srv.URL)
	e.stateDir = t.TempDir()

	var logs1 syncBuf
	reg1 := telemetry.NewRegistry()
	cfg1 := e.config()
	cfg1.Metrics = reg1
	cfg1.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs1), nil))

	b1, stop1 := e.startBridge(cfg1)
	kafkatest.Eventually(t, 30*time.Second, func() bool {
		return len(parseReadyLogs(logs1.String())) == partitions
	}, "all partitions cold-opened")

	if m := scrapeMetrics(reg1); !strings.Contains(m, fmt.Sprintf(`hok_bridge_disk_restores_total{result="cold",service=%q} %d`, e.service, partitions)) {
		t.Fatalf("expected %d cold disk restores in metrics:\n%s", partitions, m)
	}

	const count = 50
	origCmds := make([]wire.Command, count)
	origResps := make([]wire.Response, count)
	for i := range count {
		cmd := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
			fmt.Sprintf(`{"customerId":"cust-%d","items":[{"sku":"A1","quantity":1}]}`, i),
			fmt.Sprintf("idem-disk-%03d", i))
		origCmds[i] = cmd
		e.send(cmd)
	}
	for i, cmd := range origCmds {
		resp := e.await(cmd.RequestID, 30*time.Second)
		if resp.Status != http.StatusCreated || len(resp.Body.Bytes()) < 16_000 {
			t.Fatalf("cmd %d: unexpected status=%d bodyLen=%d", i, resp.Status, len(resp.Body.Bytes()))
		}
		origResps[i] = resp
	}
	if got := calls.Load(); got != count {
		t.Fatalf("upstream calls = %d, want %d", got, count)
	}

	// Verify cold offload: entries live in RAM without zresp slices!
	if memBytes := bridge.InMemoryResponseBytes(b1); memBytes != 0 {
		t.Fatalf("in-memory zresp bytes = %d, want 0 when StateDir is set", memBytes)
	}
	if entries := b1.DedupEntries(); entries < count {
		t.Fatalf("dedup entries = %d, want >= %d", entries, count)
	}
	if fds := bridge.OpenDiskFDs(b1); fds != 2*partitions {
		t.Fatalf("open disk FDs while running = %d, want %d", fds, 2*partitions)
	}

	stop1()
	if fds := bridge.OpenDiskFDs(b1); fds != 0 {
		t.Fatalf("leaked %d disk FDs after bridge stop", fds)
	}

	// Restart bridge with the same StateDir: must restore incrementally with 0 replayed records!
	var logs2 syncBuf
	reg2 := telemetry.NewRegistry()
	cfg2 := e.config()
	cfg2.Metrics = reg2
	cfg2.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs2), nil))

	b2, stop2 := e.startBridge(cfg2)
	var ready2 []readyLog
	kafkatest.Eventually(t, 30*time.Second, func() bool {
		ready2 = parseReadyLogs(logs2.String())
		return len(ready2) == partitions
	}, "all partitions incrementally opened")

	totalRestoredEntries := 0
	for _, rl := range ready2 {
		if !rl.RestoredFromDisk {
			t.Errorf("partition %d: restoredFromDisk=false, want true", rl.Partition)
		}
		if rl.StartOffset <= 0 {
			t.Errorf("partition %d: startOffset=%d, want > 0", rl.Partition, rl.StartOffset)
		}
		if rl.ReplayedRecords != 0 {
			t.Errorf("partition %d: replayedRecords=%d, want 0 (incremental checkpoint)", rl.Partition, rl.ReplayedRecords)
		}
		totalRestoredEntries += rl.Entries
	}
	if totalRestoredEntries < count {
		t.Fatalf("restored %d entries from disk, want >= %d", totalRestoredEntries, count)
	}
	if m := scrapeMetrics(reg2); !strings.Contains(m, fmt.Sprintf(`hok_bridge_disk_restores_total{result="incremental",service=%q} %d`, e.service, partitions)) {
		t.Fatalf("expected %d incremental disk restores in metrics:\n%s", partitions, m)
	}
	if memBytes := bridge.InMemoryResponseBytes(b2); memBytes != 0 {
		t.Fatalf("restored bridge holds %d zresp bytes in RAM, want 0", memBytes)
	}

	// Retry all 50 keyed commands: must replay exact ~17 KB bodies via ReadAt without calling B.
	for i := range count {
		retry := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
			fmt.Sprintf(`{"customerId":"cust-%d","items":[{"sku":"A1","quantity":1}]}`, i),
			fmt.Sprintf("idem-disk-%03d", i))
		e.send(retry)
		got := e.await(retry.RequestID, 30*time.Second)
		if got.ReplayOf != origCmds[i].RequestID || got.Status != http.StatusCreated {
			t.Fatalf("retry %d: replayOf=%q status=%d", i, got.ReplayOf, got.Status)
		}
		if !bytes.Equal(got.Body.Bytes(), origResps[i].Body.Bytes()) ||
			got.Headers.Get("location") != origResps[i].Headers.Get("location") {
			t.Fatalf("retry %d: replayed payload differs from original", i)
		}
	}
	if got := calls.Load(); got != count {
		t.Fatalf("upstream called during disk replays: calls=%d, want %d", got, count)
	}
	if got := b2.Replays(); got != count {
		t.Fatalf("bridge replays=%d, want %d", got, count)
	}

	stop2()
	if fds := bridge.OpenDiskFDs(b2); fds != 0 {
		t.Fatalf("leaked %d disk FDs after second stop", fds)
	}
}

// 2. Mid-WAL truncation recovery: truncate trailing bytes of wal.dat (simulating
// kill -9 mid-write after responses.dat append), restart bridge, and verify it
// truncates back to the last signed WAL batch and replays the missing tail from Kafka.
func TestDiskStore_MidWALTruncationRecovery(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(makeLargeOrderPayload(n))
	}))
	defer srv.Close()

	e := newEnv(t, "ord", api.Orders, srv.URL)
	e.stateDir = t.TempDir()
	stop1 := e.start(e.config())

	const count = 18
	origCmds := make([]wire.Command, count)
	origResps := make([]wire.Response, count)
	for i := range count {
		cmd := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
			fmt.Sprintf(`{"customerId":"cust-wal-%d","items":[{"sku":"W1","quantity":2}]}`, i),
			fmt.Sprintf("idem-wal-%02d", i))
		origCmds[i] = cmd
		e.send(cmd)
		origResps[i] = e.await(cmd.RequestID, 30*time.Second)
	}
	stop1()

	truncatedPartitions := 0
	for p := range int32(partitions) {
		walPath := filepath.Join(bridge.PartitionDiskDir(e.stateDir, e.service, p), "wal.dat")
		info, err := os.Stat(walPath)
		if err != nil {
			t.Fatalf("stat %s: %v", walPath, err)
		}
		if info.Size() > 24 {
			// Cut 19 bytes off the final signed WAL frame (leaving extra unreferenced
			// bytes at the tail of responses.dat, just like kill -9 mid-WAL write).
			if err := os.Truncate(walPath, info.Size()-19); err != nil {
				t.Fatalf("truncate %s: %v", walPath, err)
			}
			truncatedPartitions++
		}
	}
	if truncatedPartitions == 0 {
		t.Fatal("expected at least one partition with non-empty wal.dat to truncate")
	}

	var logs2 syncBuf
	reg2 := telemetry.NewRegistry()
	cfg2 := e.config()
	cfg2.Metrics = reg2
	cfg2.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs2), nil))

	b2, stop2 := e.startBridge(cfg2)
	var ready2 []readyLog
	kafkatest.Eventually(t, 30*time.Second, func() bool {
		ready2 = parseReadyLogs(logs2.String())
		return len(ready2) == partitions
	}, "partitions recovered after WAL truncation")

	totalReplayed := 0
	for _, rl := range ready2 {
		if !rl.RestoredFromDisk {
			t.Errorf("partition %d: expected incremental restore after trailing WAL truncation", rl.Partition)
		}
		totalReplayed += rl.ReplayedRecords
	}
	if totalReplayed == 0 {
		t.Fatalf("expected missing truncated WAL tail to be replayed from Kafka, got replayedRecords=0")
	}
	if !strings.Contains(logs2.String(), "truncating incomplete trailing disk WAL frame") {
		t.Fatalf("expected WAL truncation warning in logs:\n%s", logs2.String())
	}
	if m := scrapeMetrics(reg2); !strings.Contains(m, fmt.Sprintf(`hok_bridge_disk_restores_total{result="incremental",service=%q} %d`, e.service, partitions)) {
		t.Fatalf("expected incremental restore metric:\n%s", m)
	}
	if memBytes := bridge.InMemoryResponseBytes(b2); memBytes != 0 {
		t.Fatalf("in-memory zresp bytes = %d, want 0", memBytes)
	}

	for i := range count {
		retry := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
			fmt.Sprintf(`{"customerId":"cust-wal-%d","items":[{"sku":"W1","quantity":2}]}`, i),
			fmt.Sprintf("idem-wal-%02d", i))
		e.send(retry)
		got := e.await(retry.RequestID, 30*time.Second)
		if got.ReplayOf != origCmds[i].RequestID || !bytes.Equal(got.Body.Bytes(), origResps[i].Body.Bytes()) {
			t.Fatalf("retry %d mismatch after WAL truncation recovery", i)
		}
	}
	if got := calls.Load(); got != count {
		t.Fatalf("upstream calls = %d, want %d", got, count)
	}
	stop2()
}

// 3. Disk tampering defense: flip a byte in snapshot.dat, responses.dat, or
// wal.dat; on restart the bridge detects tampering, wipes the untrusted local
// partition directory, and restores verified truth from Kafka 0..fence.Offset.
func TestDiskStore_TamperingDefense(t *testing.T) {
	for _, targetFile := range []string{"snapshot.dat", "responses.dat", "wal.dat"} {
		t.Run(targetFile, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(calls.Add(1))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write(makeLargeOrderPayload(n))
			}))
			defer srv.Close()

			e := newEnv(t, "ord", api.Orders, srv.URL)
			e.stateDir = t.TempDir()
			stop1 := e.start(e.config())

			const count = 12
			origCmds := make([]wire.Command, count)
			origResps := make([]wire.Response, count)
			for i := range count {
				cmd := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
					fmt.Sprintf(`{"customerId":"cust-tamper-%d","items":[{"sku":"T1","quantity":1}]}`, i),
					fmt.Sprintf("idem-tamper-%02d", i))
				origCmds[i] = cmd
				e.send(cmd)
				origResps[i] = e.await(cmd.RequestID, 30*time.Second)
			}
			stop1()

			flipped := 0
			for p := range int32(partitions) {
				path := filepath.Join(bridge.PartitionDiskDir(e.stateDir, e.service, p), targetFile)
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("read %s: %v", path, err)
				}
				if len(data) == 0 {
					continue
				}
				// Flip a byte in the payload / body region of the file.
				data[len(data)/2] ^= 0xff
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatalf("write tampered %s: %v", path, err)
				}
				flipped++
			}
			if flipped == 0 {
				t.Fatalf("no non-empty %s found to tamper", targetFile)
			}

			var logs2 syncBuf
			reg2 := telemetry.NewRegistry()
			cfg2 := e.config()
			cfg2.Metrics = reg2
			cfg2.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs2), nil))

			b2, stop2 := e.startBridge(cfg2)
			kafkatest.Eventually(t, 30*time.Second, func() bool {
				return len(parseReadyLogs(logs2.String())) == partitions
			}, "all partitions recovered from Kafka fallback")

			if !strings.Contains(logs2.String(), "local disk dedup state discarded; falling back to full Kafka restore") {
				t.Fatalf("expected disk tamper fallback warning in logs:\n%s", logs2.String())
			}
			if m := scrapeMetrics(reg2); !strings.Contains(m, fmt.Sprintf(`hok_bridge_disk_restores_total{result="fallback",service=%q} %d`, e.service, flipped)) {
				t.Fatalf("expected %d fallback restores in metrics:\n%s", flipped, m)
			}
			if memBytes := bridge.InMemoryResponseBytes(b2); memBytes != 0 {
				t.Fatalf("in-memory zresp bytes = %d, want 0", memBytes)
			}

			for i := range count {
				retry := e.command(http.MethodPost, "createOrder", "/orders", "/orders", nil,
					fmt.Sprintf(`{"customerId":"cust-tamper-%d","items":[{"sku":"T1","quantity":1}]}`, i),
					fmt.Sprintf("idem-tamper-%02d", i))
				e.send(retry)
				got := e.await(retry.RequestID, 30*time.Second)
				if got.ReplayOf != origCmds[i].RequestID || !bytes.Equal(got.Body.Bytes(), origResps[i].Body.Bytes()) {
					t.Fatalf("retry %d mismatch after %s tamper fallback", i, targetFile)
				}
			}
			if got := calls.Load(); got != count {
				t.Fatalf("upstream calls = %d, want %d", got, count)
			}
			stop2()
		})
	}
}

// 4. Topic recreation & genesis change invalidation: deleting and recreating
// state+layout topics (or command+state+layout topics starting back at offset 0)
// while reusing the same StateDir on disk must discard stale disk state and
// never serve stale 201s, skip offset-0 commands, or double-debit!
func TestDiskStore_TopicRecreationAndGenesisChangeInvalidation(t *testing.T) {
	t.Run("prescribed operator reset of layout and state", func(t *testing.T) {
		pay, srv := paymentsB(t)
		e := newEnv(t, "pay", api.Payments, srv.URL)
		e.stateDir = t.TempDir()
		stop1 := e.start(e.config())

		var orig []wire.Command
		for i := range 12 {
			cmd := e.charge(fmt.Sprintf("acc-dreset-%d", i), fmt.Sprintf("key-dreset-%d", i))
			orig = append(orig, cmd)
			e.send(cmd)
		}
		for _, cmd := range orig {
			if r := e.await(cmd.RequestID, 30*time.Second); r.Status != http.StatusCreated {
				t.Fatalf("initial charge failed: %+v", r)
			}
		}
		stop1()

		// Operator reset: delete layout + state topics while keeping the old StateDir files!
		deleteTopics(t, bridge.LayoutTopic(e.service), bridge.StateTopic(e.service))

		var logs2 syncBuf
		reg2 := telemetry.NewRegistry()
		cfg2 := e.config()
		cfg2.Metrics = reg2
		cfg2.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs2), nil))

		_, stop2 := e.startBridge(cfg2)
		kafkatest.Eventually(t, 30*time.Second, func() bool {
			return len(parseReadyLogs(logs2.String())) == partitions
		}, "partitions ready after reset")

		if !strings.Contains(logs2.String(), "identity mismatch") {
			t.Fatalf("expected identity mismatch disk invalidation in logs:\n%s", logs2.String())
		}
		if m := scrapeMetrics(reg2); !strings.Contains(m, fmt.Sprintf(`hok_bridge_disk_restores_total{result="fallback",service=%q} %d`, e.service, partitions)) {
			t.Fatalf("expected fallback disk restores on reset:\n%s", m)
		}

		// Old keys must NOT replay stale 201s from old disk cache (they were claimed as unknown by genesis scan),
		// and must NEVER double-debit!
		for i, o := range orig {
			retry := e.charge(fmt.Sprintf("acc-dreset-%d", i), fmt.Sprintf("key-dreset-%d", i))
			e.send(retry)
			got := e.await(retry.RequestID, 30*time.Second)
			if got.ReplayOf != o.RequestID || got.Fault != wire.FaultOutcomeUnknown {
				t.Fatalf("retry %d served stale disk state instead of genesis unknown claim: %+v", i, got)
			}
			if d := pay.Account(fmt.Sprintf("acc-dreset-%d", i)).DebitCount; d != 1 {
				t.Fatalf("acc-dreset-%d debits = %d, want 1", i, d)
			}
		}

		// Fresh commands must execute normally.
		for i := range 6 {
			fresh := e.charge(fmt.Sprintf("acc-fresh-%d", i), fmt.Sprintf("key-fresh-%d", i))
			e.send(fresh)
			if r := e.await(fresh.RequestID, 30*time.Second); r.Status != http.StatusCreated {
				t.Fatalf("fresh charge %d failed: %+v", i, r)
			}
			if d := pay.Account(fmt.Sprintf("acc-fresh-%d", i)).DebitCount; d != 1 {
				t.Fatalf("acc-fresh-%d debits = %d, want 1", i, d)
			}
		}
		stop2()
	})

	t.Run("all topics recreated at offset 0 with reused StateDir", func(t *testing.T) {
		pay, srv := paymentsB(t)
		e := newEnv(t, "pay", api.Payments, srv.URL)
		e.stateDir = t.TempDir()
		stop1 := e.start(e.config())

		// Advance st.next watermark across partitions.
		for i := range 15 {
			c := e.charge(fmt.Sprintf("acc-pre-%d", i), "")
			e.send(c)
			if r := e.await(c.RequestID, 30*time.Second); r.Status != http.StatusCreated {
				t.Fatalf("pre charge %d: %+v", i, r)
			}
		}
		stop1()

		// Full cluster/service recreation: command, result, state, layout, and group all deleted & command recreated at offset 0!
		deleteTopics(t, wire.CommandTopic(e.service), wire.ResultTopic(e.service), bridge.StateTopic(e.service), bridge.LayoutTopic(e.service))
		_, _ = kafkatest.Admin(t).DeleteGroup(t.Context(), "hok-bridge."+e.service)
		kafkatest.CreateTopics(t, kafkaenv.CommandTopic(e.service, partitions))
		e.producer = kafkatest.Client(t, kgo.ProducerLinger(0))

		stop2 := e.start(e.config())
		// New commands start at Kafka offset 0! If stale disk st.next were used, they would be silently skipped!
		for i := range 9 {
			c := e.charge(fmt.Sprintf("acc-post0-%d", i), fmt.Sprintf("key-post0-%d", i))
			e.send(c)
			if r := e.await(c.RequestID, 30*time.Second); r.Status != http.StatusCreated {
				t.Fatalf("offset-0 command %d after topic recreation failed: %+v", i, r)
			}
			if d := pay.Account(fmt.Sprintf("acc-post0-%d", i)).DebitCount; d != 1 {
				t.Fatalf("acc-post0-%d debits = %d, want 1", i, d)
			}
		}
		stop2()
	})
}

// 5. Compaction & FD cleanup: expire old entries, trigger threshold compaction,
// verify responses.dat shrinks substantially on disk, verify open FDs stay
// bounded and drop to 0 on stop, and verify surviving entries replay accurately.
func TestDiskStore_CompactionAndFDCleanup(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(makeLargeOrderPayload(n))
	}))
	defer srv.Close()

	var nowNano atomic.Int64
	nowNano.Store(time.Now().UTC().UnixNano())
	nowFn := func() time.Time { return time.Unix(0, nowNano.Load()).UTC() }

	cmdAt := func(e *env, body, idemKey string) wire.Command {
		ts := nowFn()
		return wire.Command{
			V: wire.Version, RequestID: wire.NewRequestID(), Service: e.service, OperationID: "createOrder",
			Method: http.MethodPost, PathTemplate: "/orders", Path: "/orders",
			Caller:  wire.Caller{Application: "checkout", Instance: "checkout-1"},
			Headers: wire.Headers{"content-type": {"application/json"}}, Body: wire.NewBody([]byte(body)),
			IdempotencyKey: idemKey, ReplyTo: wire.ReplyTopic(e.gw),
			IssuedAt: ts, Deadline: ts.Add(10 * time.Second), ExpiresAt: ts.Add(5 * time.Minute),
		}
	}

	e := newEnv(t, "ord", api.Orders, srv.URL)
	e.stateDir = t.TempDir()

	cfg := e.config()
	cfg.Now = nowFn
	cfg.PurgeInterval = 10 * time.Millisecond
	cfg.CompactThreshold = 6 // trigger compaction as soon as expired batch purges >=6 entries on a partition

	b, stop := e.startBridge(cfg)

	const expiredCount = 30
	for i := range expiredCount {
		cmd := cmdAt(e, fmt.Sprintf(`{"customerId":"old-%d","items":[{"sku":"O1","quantity":1}]}`, i), fmt.Sprintf("old-key-%02d", i))
		e.send(cmd)
		if r := e.await(cmd.RequestID, 30*time.Second); r.Status != http.StatusCreated {
			t.Fatalf("old cmd %d: %+v", i, r)
		}
	}

	totalRespSize := func() int64 {
		var sum int64
		for p := range int32(partitions) {
			info, err := os.Stat(filepath.Join(bridge.PartitionDiskDir(e.stateDir, e.service, p), "responses.dat"))
			if err != nil {
				t.Fatalf("stat responses.dat p-%d: %v", p, err)
			}
			sum += info.Size()
		}
		return sum
	}
	sizeBefore := totalRespSize()
	if sizeBefore < 40_000 {
		t.Fatalf("expected substantial responses.dat size for %d large responses, got %d bytes", expiredCount, sizeBefore)
	}

	// Advance clock past 24h idempotency retention + TTL + clock skew.
	nowNano.Add(int64(26 * time.Hour))
	time.Sleep(25 * time.Millisecond)

	// Send 6 surviving commands ensuring every partition executes at least one commitBatch
	// that purges its expired entries and compacts responses.dat.
	hasher := kgo.StickyKeyPartitioner(nil).ForTopic(wire.CommandTopic(e.service))
	var survivingCmds []wire.Command
	var survivingResps []wire.Response
	for targetP := range partitions {
		for seq := 0; ; seq++ {
			idemKey := fmt.Sprintf("survive-p%d-%d", targetP, seq)
			cmd := cmdAt(e, fmt.Sprintf(`{"customerId":"survive-%d-%d","items":[{"sku":"S1","quantity":1}]}`, targetP, seq), idemKey)
			if hasher.Partition(&kgo.Record{Key: []byte(cmd.DedupKey())}, partitions) != targetP {
				continue
			}
			e.send(cmd)
			resp := e.await(cmd.RequestID, 30*time.Second)
			if resp.Status != http.StatusCreated {
				t.Fatalf("surviving cmd: %+v", resp)
			}
			survivingCmds = append(survivingCmds, cmd)
			survivingResps = append(survivingResps, resp)
			if len(survivingCmds) == 2*(targetP+1) {
				break
			}
		}
	}

	sizeAfter := totalRespSize()
	t.Logf("responses.dat total size before purge/compaction = %dB, after = %dB", sizeBefore, sizeAfter)
	if sizeAfter >= sizeBefore/2 {
		t.Fatalf("expected responses.dat to shrink by >50%% after compaction: before=%d after=%d", sizeBefore, sizeAfter)
	}
	if memBytes := bridge.InMemoryResponseBytes(b); memBytes != 0 {
		t.Fatalf("in-memory zresp bytes after compaction = %d, want 0", memBytes)
	}
	if fds := bridge.OpenDiskFDs(b); fds != 2*partitions {
		t.Fatalf("open disk FDs after compaction = %d, want %d", fds, 2*partitions)
	}
	for p := range int32(partitions) {
		dir := bridge.PartitionDiskDir(e.stateDir, e.service, p)
		ents, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, ent := range ents {
			if strings.HasSuffix(ent.Name(), ".tmp") {
				t.Fatalf("leftover temp file %s in %s", ent.Name(), dir)
			}
		}
	}

	callsBeforeReplay := calls.Load()
	for i, orig := range survivingCmds {
		retry := cmdAt(e, string(orig.Body.Bytes()), orig.IdempotencyKey)
		e.send(retry)
		got := e.await(retry.RequestID, 30*time.Second)
		if got.ReplayOf != orig.RequestID || !bytes.Equal(got.Body.Bytes(), survivingResps[i].Body.Bytes()) {
			t.Fatalf("surviving retry %d mismatch after compaction", i)
		}
	}
	if calls.Load() != callsBeforeReplay {
		t.Fatalf("upstream called during post-compaction replay")
	}

	stop()
	if fds := bridge.OpenDiskFDs(b); fds != 0 {
		t.Fatalf("leaked %d disk FDs after stop", fds)
	}

	// Verify compacted snapshot reloads cleanly on restart with 0 replayed records.
	var logs2 syncBuf
	cfg2 := e.config()
	cfg2.Now = nowFn
	cfg2.Log = slog.New(slog.NewJSONHandler(io.MultiWriter(testWriter{t}, &logs2), nil))
	b2, stop2 := e.startBridge(cfg2)
	var ready2 []readyLog
	kafkatest.Eventually(t, 30*time.Second, func() bool {
		ready2 = parseReadyLogs(logs2.String())
		return len(ready2) == partitions
	}, "restarted on compacted snapshot")
	for _, rl := range ready2 {
		if !rl.RestoredFromDisk || rl.ReplayedRecords != 0 {
			t.Fatalf("expected clean incremental open after compaction, got %+v", rl)
		}
	}
	for i, orig := range survivingCmds {
		retry := cmdAt(e, string(orig.Body.Bytes()), orig.IdempotencyKey)
		e.send(retry)
		got := e.await(retry.RequestID, 30*time.Second)
		if got.ReplayOf != orig.RequestID || !bytes.Equal(got.Body.Bytes(), survivingResps[i].Body.Bytes()) {
			t.Fatalf("surviving retry %d mismatch after restart on compacted snapshot", i)
		}
	}
	stop2()
	if fds := bridge.OpenDiskFDs(b2); fds != 0 {
		t.Fatalf("leaked %d disk FDs after second stop", fds)
	}
}

// 6a. TestCrashAtEveryStep with StateDir enabled across both the SIGKILLed
// subprocess and the takeover bridge (verifies uncommitted transactions at
// before-started-commit and before-commit never leak onto disk!).
func TestDiskStore_CrashAtEveryStep(t *testing.T) {
	cases := []struct {
		at      string
		crashed int
		final   int
		outcome wire.Outcome
	}{
		{"before-started-commit", 0, 1, wire.OutcomeSucceeded},
		{"after-started", 0, 0, wire.OutcomeUnknown},
		{"after-upstream", 1, 1, wire.OutcomeUnknown},
		{"before-commit", 1, 1, wire.OutcomeUnknown},
		{"after-commit", 1, 1, wire.OutcomeSucceeded},
	}
	for _, c := range cases {
		t.Run(c.at, func(t *testing.T) {
			pay, srv := paymentsB(t)
			e := newEnv(t, "dcrash", api.Payments, srv.URL)
			e.stateDir = t.TempDir()
			acc := "acc-disk-" + c.at
			cmd := e.charge(acc, "key-disk-"+c.at)

			p := e.proc("payments", c.at, 0)
			e.send(cmd)
			kafkatest.Eventually(t, 60*time.Second, p.exited, "bridge process killed at %s", c.at)
			if n := pay.Account(acc).DebitCount; n != c.crashed {
				t.Fatalf("debits after crash: %d, want %d", n, c.crashed)
			}
			if c.at == "before-commit" {
				if n := e.countRaw(cmd.RequestID, 1, 10*time.Second); n != 1 {
					t.Fatalf("uncommitted response records: %d", n)
				}
			}

			b, stop := e.startBridge(e.config())
			got := e.await(cmd.RequestID, 60*time.Second)
			rs := e.results()
			if n := len(e.responsesFor(cmd.RequestID)); n != 1 {
				t.Fatalf("%d committed responses", n)
			}
			res := resultsFor(rs, cmd.RequestID)
			if len(res) != 1 || res[0].Outcome != c.outcome || wire.OutcomeOf(got) != c.outcome {
				t.Fatalf("outcome: response %+v, results %+v", got, res)
			}
			if c.outcome == wire.OutcomeUnknown && (got.Status != 502 || got.Fault != wire.FaultOutcomeUnknown) {
				t.Fatalf("unknown must be explicit: %+v", got)
			}

			retry := e.charge(acc, "key-disk-"+c.at)
			e.send(retry)
			r := e.await(retry.RequestID, 30*time.Second)
			if r.ReplayOf != cmd.RequestID || r.Status != got.Status {
				t.Fatalf("retry: %+v", r)
			}
			if n := pay.Account(acc).DebitCount; n != c.final {
				t.Fatalf("debits at the end: %d, want %d", n, c.final)
			}
			if memBytes := bridge.InMemoryResponseBytes(b); memBytes != 0 {
				t.Fatalf("in-memory zresp bytes = %d, want 0", memBytes)
			}
			stop()
		})
	}
}

// 6b. TestForgedStateIsNeverServed (D10 TestD10_ForgedBridgeState equivalent)
// with StateDir enabled: incremental restore from (lastStateOffset + 1)..fence.Offset
// MUST still read and verify records injected into Kafka after the checkpoint,
// detect tampering, and stop without serving forged responses or double-charging.
func TestDiskStore_ForgedStateIsNeverServed(t *testing.T) {
	cases := map[string]func(e *env, orig *kgo.Record) *kgo.Record{
		"unsigned done entry for a new key": func(e *env, orig *kgo.Record) *kgo.Record {
			return forgedDone(e, "key-victim", nil)
		},
		"done entry signed by another key": func(e *env, orig *kgo.Record) *kgo.Record {
			s, _ := identity.NewSigner(identity.RoleBridge, e.bridgeSigner.KeyID(), make([]byte, 32))
			return forgedDone(e, "key-victim", s)
		},
		"genuine entry copied under another key": func(e *env, orig *kgo.Record) *kgo.Record {
			c := *orig
			c.Key = []byte(e.charge("acc-victim", "key-victim").DedupKey())
			c.Partition = int32(kgo.StickyKeyPartitioner(nil).ForTopic(wire.CommandTopic(e.service)).Partition(&kgo.Record{Key: c.Key}, partitions))
			return &c
		},
		"unsigned tombstone erasing an entry": func(e *env, orig *kgo.Record) *kgo.Record {
			return &kgo.Record{Topic: orig.Topic, Partition: orig.Partition, Key: orig.Key}
		},
	}
	for name, forge := range cases {
		t.Run(name, func(t *testing.T) {
			pay, srv := paymentsB(t)
			e := newEnv(t, "pay", api.Payments, srv.URL)
			e.stateDir = t.TempDir()
			stop := e.start(e.config())

			first := e.charge("acc-genuine", "key-genuine")
			e.send(first)
			if r := e.await(first.RequestID, 30*time.Second); r.Status != http.StatusCreated {
				t.Fatalf("%+v", r)
			}
			stop()

			var orig *kgo.Record
			kafkatest.Consume(t, bridge.StateTopic(e.service), 20*time.Second, func(rs []*kgo.Record) bool {
				for _, r := range rs {
					if string(r.Key) == first.DedupKey() {
						orig = r
					}
				}
				return orig != nil
			})
			cl := kafkatest.Client(t, kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0))
			if err := cl.ProduceSync(t.Context(), forge(e, orig)).FirstErr(); err != nil {
				t.Fatal(err)
			}

			b, err := bridge.New(e.config())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			err = b.Run(ctx)
			if err == nil || !strings.Contains(err.Error(), "dedup state tampered") {
				t.Fatalf("bridge with StateDir must stop on a forged Kafka state record, got %v", err)
			}
			for id, rs := range e.responsesFor0() {
				for _, r := range rs {
					if strings.Contains(string(r.Body.Bytes()), "forged") {
						t.Fatalf("forged response served to %s", id)
					}
				}
			}
			if n := pay.Account("acc-genuine").DebitCount; n != 1 {
				t.Fatalf("debits %d", n)
			}
			if fds := bridge.OpenDiskFDs(b); fds != 0 {
				t.Fatalf("leaked %d disk FDs after fatal tamper stop", fds)
			}
		})
	}
}
