package bridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/kafkaenv"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// partition owns one command partition: its transactional producer, its slice
// of the dedup store, and the processing of its records.
//
// Records are processed concurrently across dedup keys and strictly in order
// within one (a "lane" per key): only commands sharing a key can conflict,
// and a slow call to B holds back nothing but its own key. All writes go
// through one committer goroutine that groups concurrent requests into one
// transaction.
//
// The safety argument, in order:
//  1. Every commit goes through a producer whose transactional id is bound to
//     the partition. Opening one (open) bumps the epoch: every earlier
//     producer of that partition, in this process or a zombie elsewhere, is
//     fenced, and its open transaction is resolved before open returns.
//  2. open then commits a fence record and reads the state partition up to
//     it. Everything any previous owner ever committed is below the fence, so
//     the restored store is complete. Each successful open starts a new store
//     generation; a commit request decided against an older generation is
//     refused and its lane decides again against the restored truth.
//  3. B is called for a non-replayable command only after a "started" entry
//     for it has been committed by the current epoch. Any later owner sees
//     that entry and answers outcome_unknown instead of calling B again.
//  4. Response, Result, the entry's final state and the persisted offset
//     commit in one transaction: they exist together or not at all. The
//     persisted offset is a low watermark: every record below it is settled.
type partition struct {
	b    *Bridge
	cons *kgo.Client // the group consumer that assigned this partition
	id   int32
	ctx  context.Context // canceled when the partition is lost: abandon work
	end  context.CancelFunc
	// stop asks for a graceful exit: each lane finishes its current record.
	stop chan struct{}
	done chan struct{}

	reqs     chan *commitReq
	reopenCh chan chan struct{}
	cgone    chan struct{} // closed when the committer has exited
	slots    chan struct{} // MaxInFlight

	mu            sync.Mutex
	st            store
	gen           uint64        // store generation, bumped by each successful open
	genCh         chan struct{} // closed when gen changes
	lanes         map[string]*lane
	lanesWG       sync.WaitGroup
	inflight      map[int64]struct{} // dispatched, not settled
	maxSeen       int64
	stopping      bool
	paused        bool
	circuitPaused bool
	fetchPaused   bool

	// committer goroutine only
	prod      *kgo.Client
	lastPurge time.Time
}

func newPartition(b *Bridge, cons *kgo.Client, id int32) *partition {
	ctx, cancel := context.WithCancel(context.Background())
	return &partition{
		b: b, cons: cons, id: id, ctx: ctx, end: cancel,
		stop: make(chan struct{}), done: make(chan struct{}),
		reqs: make(chan *commitReq, 1024), reopenCh: make(chan chan struct{}, 1),
		cgone: make(chan struct{}), slots: make(chan struct{}, b.cfg.MaxInFlight),
		genCh: make(chan struct{}), lanes: map[string]*lane{}, inflight: map[int64]struct{}{}, maxSeen: -1,
	}
}

func (w *partition) triggerReopen(ctx context.Context) {
	ack := make(chan struct{})
	select {
	case w.reopenCh <- ack:
	case <-w.cgone:
		return
	case <-ctx.Done():
		return
	}
	select {
	case <-ack:
	case <-w.cgone:
	case <-ctx.Done():
	}
}

// lane holds the pending records of one dedup key.
type lane struct {
	key       string
	recs      []*kgo.Record
	cur       *attempt
	replaying bool
}

// attempt is what this process knows about the record a lane is working on.
// It survives a new store generation, not a restart.
type attempt struct {
	offset       int64
	requestID    string
	id           string // written into "started"; recognizes our own marker
	called       bool   // B may have received the request
	attempts     int
	resp         *wire.Response
	degradeLevel int // 0=full, 1=strip response to FaultResponseTooLarge, 2=also omit Result.Command.Body
}

func newAttemptID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type commitReq struct {
	gen       uint64
	requestID string
	out       []*kgo.Record
	writes    map[string]*entry
	offset    int64 // the record this settles; -1 for a "started" marker
	err       chan error
}

var (
	errStaleGen = errors.New("store generation changed; decide again")
	errStopped  = errors.New("partition stopped")
)

func (w *partition) stopped() bool {
	select {
	case <-w.stop:
		return true
	case <-w.ctx.Done():
		return true
	default:
		return false
	}
}

func (w *partition) run() {
	defer close(w.done)
	cctx, ccancel := context.WithCancel(context.Background())
	defer ccancel()
	go w.commitLoop(cctx)
	select {
	case <-w.stop:
	case <-w.ctx.Done():
	}
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
	w.lanesWG.Wait()
	ccancel()
	<-w.cgone
}

// push dispatches fetched records to their lanes.
func (w *partition) push(recs []*kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping {
		return
	}
	for _, rec := range recs {
		w.inflight[rec.Offset] = struct{}{}
		w.maxSeen = max(w.maxSeen, rec.Offset)
		key := string(rec.Key)
		l := w.lanes[key]
		if l == nil {
			l = &lane{key: key}
			w.lanes[key] = l
			w.lanesWG.Add(1)
			go w.runLane(l)
		}
		l.recs = append(l.recs, rec)
	}
	if len(w.inflight) > highWater && !w.paused {
		w.paused = true
		w.syncFetchPauseLocked()
	}
}

func (w *partition) setCircuitPaused(paused bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.circuitPaused = paused
	w.syncFetchPauseLocked()
}

func (w *partition) syncFetchPauseLocked() {
	want := w.paused || w.circuitPaused
	if want == w.fetchPaused {
		return
	}
	w.fetchPaused = want
	if want {
		w.cons.PauseFetchPartitions(map[string][]int32{w.b.cmdTopic: {w.id}})
	} else {
		w.cons.ResumeFetchPartitions(map[string][]int32{w.b.cmdTopic: {w.id}})
	}
}

func (w *partition) runLane(l *lane) {
	defer w.lanesWG.Done()
	ready := w.waitGen(0)
	for {
		w.mu.Lock()
		if !ready || w.stopping || len(l.recs) == 0 {
			// Records left behind are not settled: the watermark stays
			// below them and the next owner reads them again.
			delete(w.lanes, l.key)
			w.mu.Unlock()
			return
		}
		rec := l.recs[0]
		l.recs[0] = nil
		l.recs = l.recs[1:]
		w.mu.Unlock()
		select {
		case w.slots <- struct{}{}:
		case <-w.stop:
			ready = false
			continue
		case <-w.ctx.Done():
			ready = false
			continue
		}
		if !w.handle(l, rec) {
			ready = false
		}
		<-w.slots
	}
}

// handle processes rec until its outcome is durably recorded. A refused or
// failed commit means the store may not be what we decided against: wait
// for the committer to reload it from Kafka, then decide again.
func (w *partition) handle(l *lane, rec *kgo.Record) bool {
	for {
		w.mu.Lock()
		g := w.gen
		w.mu.Unlock()
		err := w.process(l, rec, g)
		if err == nil {
			l.cur = nil
			w.settle(rec)
			return true
		}
		if errors.Is(err, errStopped) {
			return false
		}
		if !errors.Is(err, errStaleGen) {
			w.b.log.Error("processing failed; waiting for the partition to recover", "partition", w.id, "offset", rec.Offset, "err", err)
		}
		if !w.waitGen(g) {
			return false
		}
	}
}

func (w *partition) settle(rec *kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.inflight, rec.Offset)
	if w.paused && len(w.inflight) < lowWater {
		w.paused = false
		w.syncFetchPauseLocked()
	}
}

// waitGen blocks until the store generation is past g.
func (w *partition) waitGen(g uint64) bool {
	for {
		w.mu.Lock()
		if w.gen > g {
			w.mu.Unlock()
			return true
		}
		ch := w.genCh
		w.mu.Unlock()
		select {
		case <-ch:
		case <-w.stop:
			return false
		case <-w.ctx.Done():
			return false
		case <-w.cgone:
			return false
		}
	}
}

func (w *partition) entry(key string) *entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.st.entries[key]
}

func (w *partition) submit(r *commitReq) error {
	r.err = make(chan error, 1)
	select {
	case w.reqs <- r:
	case <-w.cgone:
		return errStopped
	}
	select {
	case err := <-r.err:
		return err
	case <-w.cgone:
		return errStopped
	}
}

// --- committer ---

func (w *partition) commitLoop(ctx context.Context) {
	defer close(w.cgone)
	defer w.closeProducer()
	if !w.reopen(ctx) {
		return
	}
	for {
		var batch []*commitReq
		select {
		case r := <-w.reqs:
			batch = append(batch, r)
		case ack := <-w.reopenCh:
			ok := w.reopen(ctx)
			close(ack)
			if !ok {
				return
			}
			continue
		case <-ctx.Done():
			return
		}
	drain:
		for len(batch) < 256 {
			select {
			case r := <-w.reqs:
				batch = append(batch, r)
			default:
				break drain
			}
		}
		w.mu.Lock()
		g := w.gen
		w.mu.Unlock()
		var valid []*commitReq
		for _, r := range batch {
			if r.gen != g {
				r.err <- errStaleGen
				continue
			}
			valid = append(valid, r)
		}
		if len(valid) == 0 {
			continue
		}
		if err := w.commitBatch(valid); err != nil {
			w.b.log.Error("commit failed; reopening partition", "partition", w.id, "requests", len(valid), "err", err)
			for _, r := range valid {
				r.err <- err
			}
			if !w.reopen(ctx) {
				return
			}
			continue
		}
		for _, r := range valid {
			r.err <- nil
		}
		for len(w.reqs) == 0 && ctx.Err() == nil && !w.stopped() && w.purgeDue() {
			if err := w.commitBatch(nil); err != nil {
				w.b.log.Error("purge commit failed; reopening partition", "partition", w.id, "err", err)
				if !w.reopen(ctx) {
					return
				}
				break
			}
		}
	}
}

func (w *partition) purgeDue() bool {
	return w.b.now().Sub(w.lastPurge) >= w.b.cfg.PurgeInterval
}

func (w *partition) reopen(ctx context.Context) bool {
	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		if w.stopped() || ctx.Err() != nil {
			return false
		}
		w.closeProducer()
		st, err := w.open()
		if err == nil {
			w.mu.Lock()
			w.st = st
			w.gen++
			close(w.genCh)
			w.genCh = make(chan struct{})
			w.mu.Unlock()
			return true
		}
		w.b.log.Error("partition open failed", "partition", w.id, "err", err, "retryIn", backoff)
		select {
		case <-time.After(backoff):
		case <-w.stop:
			return false
		case <-w.ctx.Done():
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (w *partition) closeProducer() {
	if w.prod != nil {
		w.prod.Close()
		w.prod = nil
	}
	w.mu.Lock()
	disk := w.st.disk
	w.st.disk = nil
	w.mu.Unlock()
	if disk != nil {
		if err := disk.Close(); err != nil {
			w.b.log.Warn("close disk store failed", "partition", w.id, "err", err)
		}
	}
}

func (w *partition) diskIdentity() diskIdentity {
	return diskIdentity{
		Version:          diskFormatVersion,
		Service:          w.b.cfg.Service,
		Partition:        w.id,
		StateTopicID:     w.b.stateTopicID,
		CommandTopicID:   w.b.layout.CommandTopicID,
		LayoutPartitions: w.b.partitions,
		LayoutGenesis:    w.b.layout.Genesis,
		KeyID:            w.b.cfg.Signer.KeyID(),
	}
}

func (w *partition) open() (_ store, retErr error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(w.ctx, w.b.cfg.RestoreTimeout)
	defer cancel()
	if err := w.b.verifyState(ctx); err != nil {
		return store{}, err
	}
	prod, err := kgo.NewClient(kafkaenv.ClientOpts(w.b.cfg.Brokers,
		kgo.TransactionalID(fmt.Sprintf("hok-bridge.%s.%d", w.b.cfg.Service, w.id)),
		kgo.TransactionTimeout(w.b.cfg.TxnTimeout),
		kgo.RecordPartitioner(partitioner{kgo.StickyKeyPartitioner(nil)}),
		kgo.ProducerLinger(0),
		// Back-to-back transactions hit CONCURRENT_TRANSACTIONS while the
		// previous markers are written (about a millisecond); the 20ms
		// default retry interval would be the whole latency tail.
		kgo.ConcurrentTransactionsBackoff(2*time.Millisecond),
	)...)
	if err != nil {
		return store{}, err
	}
	w.prod = prod

	fence, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, keyFence, fenceValue{Instance: w.b.cfg.Instance, At: time.Now().UTC()})
	if err != nil {
		return store{}, err
	}
	if err := prod.BeginTransaction(); err != nil {
		return store{}, err
	}
	if err := prod.ProduceSync(ctx, fence).FirstErr(); err != nil {
		w.abort()
		return store{}, fmt.Errorf("fence: %w", err)
	}
	if err := prod.EndTransaction(ctx, kgo.TryCommit); err != nil {
		w.abort()
		return store{}, fmt.Errorf("fence commit: %w", err)
	}

	st := store{entries: map[string]*entry{}}
	startOffset := int64(0)
	restoredFromDisk := false
	if w.b.cfg.StateDir != "" {
		dir := partitionDiskDir(w.b.cfg.StateDir, w.b.cfg.Service, w.id)
		var res diskRestoreResult
		st, startOffset, restoredFromDisk, res, err = openDiskStore(
			dir, w.diskIdentity(), w.b.cfg.Signer, fence.Offset,
			w.b.cfg.CompactThreshold, w.b.log, &w.b.openDiskFDs,
		)
		if err != nil {
			return store{}, fmt.Errorf("disk store open: %w", err)
		}
		defer func() {
			if retErr != nil && st.disk != nil {
				_ = st.disk.Close()
			}
		}()
		w.b.metrics.diskRestores.Inc(telemetry.Labels{"service": w.b.cfg.Service, "result": string(res)})
	}

	consumeOff := kgo.NewOffset().AtStart()
	if startOffset > 0 {
		consumeOff = kgo.NewOffset().At(startOffset)
	}
	rc, err := kgo.NewClient(kafkaenv.ClientOpts(w.b.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{w.b.stateTopic: {w.id: consumeOff}}),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)...)
	if err != nil {
		return store{}, err
	}
	defer rc.Close()

	replayedRecords := 0
	for reached := false; !reached; {
		fs := rc.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return store{}, fmt.Errorf("restore: %w", err)
		}
		var ferr error
		fs.EachError(func(_ string, _ int32, err error) { ferr = errors.Join(ferr, err) })
		if ferr != nil {
			return store{}, fmt.Errorf("restore: %w", ferr)
		}
		for _, r := range fs.Records() {
			if r.Offset >= fence.Offset {
				reached = true
				break
			}
			if err := verifyStateRecord(w.b.cfg.Signer.Self(), r); err != nil {
				w.b.abandon(&layoutError{err.Error()})
				return store{}, err
			}
			replayedRecords++
			if err := st.apply(r); err != nil {
				return store{}, err
			}
		}
	}
	highestCommitted := fence.Offset
	currOps := w.b.transportedOps()
	if g := w.b.layout.Genesis; g != "" && st.genesis != g {
		genLast, err := w.genesisClaims(ctx, &st, currOps)
		if err != nil {
			return store{}, fmt.Errorf("genesis scan: %w", err)
		}
		highestCommitted = max(highestCommitted, genLast)
	} else if !slices.Equal(st.transportedOps, currOps) {
		cutLast, err := w.cutoverClaims(ctx, &st, currOps)
		if err != nil {
			return store{}, fmt.Errorf("cutover scan: %w", err)
		}
		highestCommitted = max(highestCommitted, cutLast)
	}
	if st.disk != nil {
		if err := st.disk.finishOpen(&st, highestCommitted); err != nil {
			w.b.log.Error("disk checkpoint finalize failed; marking dirty", "partition", w.id, "err", err)
			st.disk.dirty = true
		}
	}
	w.b.log.Info("partition ready",
		"partition", w.id,
		"restoredFromDisk", restoredFromDisk,
		"startOffset", startOffset,
		"replayedRecords", replayedRecords,
		"entries", len(st.entries),
		"next", st.next,
		"fence", fence.Offset,
		"took", time.Since(start),
	)
	return st, nil
}

// genesisClaims runs once per partition and dedup memory: it reads the
// commands of the idempotency window that predate the memory, on every
// command partition (they were hashed with whatever partition count held
// then), and claims as "outcome unknown" each idempotency scope that now
// belongs to this partition and has no entry. A retry of a key used before
// the memory began thus gets "unknown" instead of executing B.
func (w *partition) genesisClaims(ctx context.Context, st *store, currOps []string) (int64, error) {
	l := w.b.layout
	claims := map[string]*entry{}
	if err := w.scanObservedResults(ctx, st, claims, nil); err != nil {
		return -1, err
	}
	offsets := map[int32]kgo.Offset{}
	pending := map[int32]int64{} // partition -> last offset to read
	for idx := range l.MemoryStart {
		p := mustPartitionInt32(idx)
		if l.ScanFrom[p] < l.MemoryStart[p] {
			offsets[p] = kgo.NewOffset().At(l.ScanFrom[p])
			pending[p] = l.MemoryStart[p] - 1
		}
	}
	if len(offsets) > 0 {
		cl, err := kgo.NewClient(kafkaenv.ClientOpts(w.b.cfg.Brokers,
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{w.b.cmdTopic: offsets}),
			kgo.FetchIsolationLevel(kgo.ReadCommitted()),
			kgo.KeepControlRecords(),
		)...)
		if err != nil {
			return -1, err
		}
		defer cl.Close()
		for len(pending) > 0 {
			fs := cl.PollFetches(ctx)
			if err := ctx.Err(); err != nil {
				return -1, err
			}
			if err := fs.Err(); err != nil {
				return -1, err
			}
			fs.EachPartition(func(p kgo.FetchTopicPartition) {
				if last, ok := pending[p.Partition]; ok && p.Err == nil && p.LogStartOffset > last {
					delete(pending, p.Partition)
				}
			})
			for _, r := range fs.Records() {
				last, ok := pending[r.Partition]
				if !ok {
					continue
				}
				if r.Offset >= last {
					delete(pending, r.Partition)
				}
				if r.Offset > last || r.Attrs.IsControl() {
					continue
				}
				// Claims are taken even from commands that no longer verify
				// (signed by a retired gateway key, or forged): a claim only
				// ever withholds execution, so a wrong one costs a refusal,
				// a missing one a double effect.
				cmd, err := w.b.verifier.Verify(r)
				if err != nil && !errors.Is(err, wire.ErrStale) {
					if cmd, err = wire.DecodeCommandUnverified(r); err != nil {
						continue
					}
				}
				key := cmd.DedupKey()
				if cmd.IdempotencyKey == "" || w.b.expectedPartition([]byte(key)) != w.id || st.entries[key] != nil || claims[key] != nil {
					continue
				}
				resp := wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown,
					"this Idempotency-Key was used before the bridge's dedup memory began; its outcome is unknown and it is not executed again")
				ce := &entry{RequestID: cmd.RequestID, Fingerprint: cmd.Fingerprint(), Phase: done, Outcome: wire.OutcomeUnknown,
					Unanswered: true, PurgeAfter: cmd.IssuedAt.Add(w.b.idemWindow()).UTC()}
				if err := ce.setResponse(resp); err != nil {
					return -1, err
				}
				claims[key] = ce
			}
		}
	}
	// Claims and the marker commit together, in bounded transactions; the
	// marker goes last, so an interrupted scan is redone.
	keys := make([]string, 0, len(claims))
	for k := range claims {
		keys = append(keys, k)
	}
	lastCommitted := int64(-1)
	for i := 0; ; i += 256 {
		var recs []*kgo.Record
		for _, k := range keys[i:min(i+256, len(keys))] {
			r, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, k, claims[k])
			if err != nil {
				return -1, err
			}
			recs = append(recs, r)
		}
		last := i+256 >= len(keys)
		if last {
			or, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, keyTransportedOps, currOps)
			if err != nil {
				return -1, err
			}
			gr, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, keyGenesis, l.Genesis)
			if err != nil {
				return -1, err
			}
			recs = append(recs, or, gr)
		}
		if err := w.prod.BeginTransaction(); err != nil {
			return -1, err
		}
		if err := w.prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
			w.abort()
			return -1, err
		}
		if err := w.prod.EndTransaction(ctx, kgo.TryCommit); err != nil {
			w.abort()
			return -1, err
		}
		for _, r := range recs {
			lastCommitted = max(lastCommitted, r.Offset)
		}
		if last {
			break
		}
	}
	for k, e := range claims {
		if st.disk != nil {
			if err := st.disk.offloadDuringReplay(k, e, false); err != nil {
				return -1, err
			}
		}
		st.entries[k] = e
	}
	st.genesis = l.Genesis
	st.transportedOps = currOps
	if st.disk != nil {
		st.disk.noteReplayGenesis(l.Genesis)
		st.disk.noteReplayOps(currOps)
	}
	w.b.log.Info("genesis claims written", "partition", w.id, "claims", len(claims), "genesis", l.Genesis)
	return lastCommitted, nil
}

func newlyPromotedOps(prev, curr []string) map[string]bool {
	var promoted map[string]bool
	for _, op := range curr {
		if !slices.Contains(prev, op) {
			if promoted == nil {
				promoted = map[string]bool{}
			}
			promoted[op] = true
		}
	}
	return promoted
}

// cutoverClaims runs on an already-initialized service when one or more
// operations transition from ModeObserve to ModeSync/ModeAsync ("warm
// cutover"): it imports any authentic observed-result.v1 records within the
// idempotency window for the newly promoted operations and records currOps
// under keyTransportedOps before processing new commands.
func (w *partition) cutoverClaims(ctx context.Context, st *store, currOps []string) (int64, error) {
	promoted := newlyPromotedOps(st.transportedOps, currOps)
	claims := map[string]*entry{}
	if len(promoted) > 0 {
		if err := w.scanObservedResults(ctx, st, claims, promoted); err != nil {
			return -1, err
		}
	}
	keys := make([]string, 0, len(claims))
	for k := range claims {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	lastCommitted := int64(-1)
	for i := 0; ; i += 256 {
		var recs []*kgo.Record
		for _, k := range keys[i:min(i+256, len(keys))] {
			r, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, k, claims[k])
			if err != nil {
				return -1, err
			}
			recs = append(recs, r)
		}
		last := i+256 >= len(keys)
		if last {
			or, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, keyTransportedOps, currOps)
			if err != nil {
				return -1, err
			}
			recs = append(recs, or)
		}
		if err := w.prod.BeginTransaction(); err != nil {
			return -1, err
		}
		if err := w.prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
			w.abort()
			return -1, err
		}
		if err := w.prod.EndTransaction(ctx, kgo.TryCommit); err != nil {
			w.abort()
			return -1, err
		}
		for _, r := range recs {
			lastCommitted = max(lastCommitted, r.Offset)
		}
		if last {
			break
		}
	}
	for _, k := range keys {
		e := claims[k]
		if st.disk != nil {
			if err := st.disk.offloadDuringReplay(k, e, false); err != nil {
				return -1, err
			}
		}
		st.entries[k] = e
	}
	st.transportedOps = currOps
	if st.disk != nil {
		st.disk.noteReplayOps(currOps)
	}
	if len(promoted) > 0 {
		w.b.log.Info("observe->sync cutover claims written", "partition", w.id, "claims", len(claims), "promoted", len(promoted))
	}
	return lastCommitted, nil
}

// scanObservedResults imports observed-result.v1 records from the service's
// result topic into claims so an observe -> sync cutover (cold or warm) replays
// already-applied mutations instead of calling B again. When onlyOps is non-nil,
// only observations belonging to operations in onlyOps are imported.
func (w *partition) scanObservedResults(ctx context.Context, st *store, claims map[string]*entry, onlyOps map[string]bool) error {
	if w.b.admin == nil {
		return nil
	}
	resTopic := wire.ResultTopic(w.b.cfg.Service)
	ends, err := w.b.admin.ListEndOffsets(ctx, resTopic)
	if err != nil {
		return err
	}
	starts, err := w.b.admin.ListStartOffsets(ctx, resTopic)
	if err != nil {
		return err
	}
	now := w.b.now()
	windowStart := now.Add(-w.b.idemWindow())
	after, err := w.b.admin.ListOffsetsAfterMilli(ctx, windowStart.UnixMilli(), resTopic)
	if err != nil {
		return err
	}
	offsets := map[int32]kgo.Offset{}
	pending := map[int32]int64{}
	var offErr error
	ends.Each(func(end kadm.ListedOffset) {
		if offErr != nil || errors.Is(end.Err, kerr.UnknownTopicOrPartition) {
			return
		}
		start, ok1 := starts.Lookup(resTopic, end.Partition)
		from, ok2 := after.Lookup(resTopic, end.Partition)
		if end.Err != nil || !ok1 || start.Err != nil || !ok2 || from.Err != nil {
			offErr = fmt.Errorf("result offsets for partition %d unavailable", end.Partition)
			return
		}
		scanFrom := from.Offset
		if scanFrom < 0 || scanFrom > end.Offset {
			scanFrom = end.Offset
		}
		scanFrom = max(scanFrom, start.Offset)
		if scanFrom < end.Offset {
			offsets[end.Partition] = kgo.NewOffset().At(scanFrom)
			pending[end.Partition] = end.Offset - 1
		}
	})
	if offErr != nil {
		return offErr
	}
	if len(offsets) == 0 {
		return nil
	}
	cl, err := kgo.NewClient(kafkaenv.ClientOpts(w.b.cfg.Brokers,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{resTopic: offsets}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	trust := w.b.cfg.Keys.ForService(w.b.cfg.Service)
	for len(pending) > 0 {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fs.Err(); err != nil {
			return err
		}
		fs.EachPartition(func(p kgo.FetchTopicPartition) {
			if last, ok := pending[p.Partition]; ok && p.Err == nil && p.LogStartOffset > last {
				delete(pending, p.Partition)
			}
		})
		for _, r := range fs.Records() {
			last, ok := pending[r.Partition]
			if !ok {
				continue
			}
			if r.Offset >= last {
				delete(pending, r.Partition)
			}
			if r.Offset > last || r.Attrs.IsControl() {
				continue
			}
			res, err := wire.DecodeObservedResult(r, trust)
			if err != nil || res.Command.Service != w.b.cfg.Service || res.Command.IdempotencyKey == "" {
				continue
			}
			if onlyOps != nil && !onlyOps[commandTransportKey(res.Command)] {
				continue
			}
			key := res.Command.DedupKey()
			if w.b.expectedPartition([]byte(key)) != w.id || st.entries[key] != nil {
				continue
			}
			if prev := claims[key]; prev != nil && prev.claims(false) {
				continue
			}
			purge := res.Command.ExpiresAt.Add(2 * w.b.cfg.ClockSkew)
			if ret := res.CompletedAt.Add(w.b.cfg.IdempotencyRetention); ret.After(purge) {
				purge = ret
			}
			if !now.Before(purge) {
				continue
			}
			ce := &entry{
				RequestID:   res.Command.RequestID,
				Fingerprint: res.Command.Fingerprint(),
				Phase:       done,
				Outcome:     res.Outcome,
				Unanswered:  false,
				PurgeAfter:  purge.UTC(),
			}
			if err := ce.setResponse(res.Response); err != nil {
				return err
			}
			claims[key] = ce
		}
	}
	return nil
}

// abort is best effort: a failed abort leaves an open transaction that the
// next open (same transactional id) aborts, or the transaction timeout does.
func (w *partition) abort() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = w.prod.AbortBufferedRecords(ctx)
	_ = w.prod.EndTransaction(ctx, kgo.TryAbort)
}

// commitBatch writes the requests of one store generation in one
// transaction. The in-memory store and optional disk checkpoint change only
// once the Kafka commit is confirmed; on Kafka error the committer reopens.
func (w *partition) commitBatch(reqs []*commitReq) error {
	ctx, cancel := context.WithTimeout(context.Background(), w.b.cfg.TxnTimeout)
	defer cancel()
	var recs []*kgo.Record
	var stateRecs []*kgo.Record
	writes := map[string]*entry{}
	settling := map[int64]bool{}
	for _, r := range reqs {
		recs = append(recs, r.out...)
		for k, e := range r.writes {
			writes[k] = e
			sr, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, k, e)
			if err != nil {
				return err
			}
			recs = append(recs, sr)
			stateRecs = append(stateRecs, sr)
		}
		if r.offset >= 0 {
			settling[r.offset] = true
		}
	}
	w.mu.Lock()
	next := w.watermark(settling)
	purged := w.expired(writes)
	overwrittenBlobs := 0
	for k := range writes {
		if prev := w.st.entries[k]; prev != nil && prev.respLen > 0 {
			overwrittenBlobs++
		}
	}
	disk := w.st.disk
	w.mu.Unlock()
	if next > w.st.next {
		sr, err := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, keyOffset, offsetValue{Next: next})
		if err != nil {
			return err
		}
		recs = append(recs, sr)
		stateRecs = append(stateRecs, sr)
	}
	for _, k := range purged {
		sr, _ := stateRecord(w.b.cfg.Signer, w.b.stateTopic, w.id, k, nil)
		recs = append(recs, sr)
		stateRecs = append(stateRecs, sr)
	}
	if len(recs) == 0 {
		return nil
	}

	if err := w.prod.BeginTransaction(); err != nil {
		return err
	}
	if err := w.prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		w.abort()
		return err
	}
	for _, r := range reqs {
		if len(r.out) > 0 {
			w.b.cfg.Hooks.beforeCommit(r.requestID)
		} else if r.offset < 0 {
			w.b.cfg.Hooks.beforeStartedCommit(r.requestID)
		}
	}
	if err := w.prod.EndTransaction(ctx, kgo.TryCommit); err != nil {
		w.abort()
		return err
	}

	if disk != nil {
		maxStateOffset := int64(-1)
		for _, sr := range stateRecs {
			maxStateOffset = max(maxStateOffset, sr.Offset)
		}
		if err := disk.commitBatch(maxStateOffset, writes, purged, max(next, w.st.next), overwrittenBlobs); err != nil {
			w.b.log.Error("disk state write failed after Kafka commit; marking disk store dirty",
				"partition", w.id, "err", err)
		}
	}

	w.mu.Lock()
	for k, e := range writes {
		w.st.entries[k] = e
	}
	for _, k := range purged {
		delete(w.st.entries, k)
	}
	if next > w.st.next {
		w.st.next = next
		// Resume hint only; the authoritative position is st.next.
		w.cons.MarkCommitOffsets(map[string]map[int32]kgo.EpochOffset{w.b.cmdTopic: {w.id: {Epoch: -1, Offset: next}}})
	}
	w.mu.Unlock()

	if disk != nil && disk.shouldCompact() {
		if err := disk.compactWithLock(&w.mu, &w.st); err != nil {
			w.b.log.Warn("disk store compaction failed", "partition", w.id, "err", err)
		}
	}

	for _, r := range reqs {
		if len(r.out) > 0 {
			w.b.cfg.Hooks.afterCommit(r.requestID)
		}
	}
	return nil
}

// watermark is the lowest offset not settled once the records in settling
// are: everything below it is done. Caller holds mu.
func (w *partition) watermark(settling map[int64]bool) int64 {
	next := w.maxSeen + 1
	for o := range w.inflight {
		if !settling[o] && o < next {
			next = o
		}
	}
	return max(next, w.st.next)
}

// expired returns finished entries past their retention, at most once per
// purge interval and in bounded batches. An entry is only purgeable once its
// command can no longer pass verification, so a redelivery after the purge is
// answered "stale", never executed. Caller holds mu.
func (w *partition) expired(writing map[string]*entry) []string {
	now := w.b.now()
	if now.Sub(w.lastPurge) < w.b.cfg.PurgeInterval {
		return nil
	}
	var keys []string
	for k, e := range w.st.entries {
		_, rewritten := writing[k]
		l := w.lanes[k]
		if rewritten || (l != nil && l.replaying) || e.Phase != done || !now.After(e.PurgeAfter) || strings.HasPrefix(k, "#") {
			continue
		}
		keys = append(keys, k)
		if len(keys) == 512 {
			break
		}
	}
	if len(keys) < 512 {
		w.lastPurge = now
	}
	return keys
}

func (w *partition) isEntryExpired(e *entry) bool {
	return e != nil && e.Phase == done && !w.b.now().Before(e.PurgeAfter)
}

func (w *partition) isExpired(cmd wire.Command) error {
	now := w.b.now()
	if now.After(cmd.ExpiresAt.Add(w.b.cfg.ClockSkew)) {
		return fmt.Errorf("%w: expired %s ago", wire.ErrStale, now.Sub(cmd.ExpiresAt))
	}
	return nil
}

// --- decisions (lane goroutines) ---

// answeredKey marks a request answered without owning its dedup entry
// (replays, rejections): a redelivery must not answer or record it twice.
func answeredKey(requestID string) string { return "q:" + requestID }

func (w *partition) attemptFor(l *lane, rec *kgo.Record, cmd wire.Command) *attempt {
	if l.cur == nil || l.cur.offset != rec.Offset || l.cur.requestID != cmd.RequestID {
		l.cur = &attempt{offset: rec.Offset, requestID: cmd.RequestID, id: newAttemptID()}
	}
	return l.cur
}

func (w *partition) process(l *lane, rec *kgo.Record, g uint64) error {
	w.mu.Lock()
	below := rec.Offset < w.st.next
	w.mu.Unlock()
	if below {
		return nil // settled, by us or a previous owner
	}
	// Records of one dedup scope must meet in one partition, or two owners
	// would run the same command concurrently. The key is signed; the
	// partition is not, so it is checked.
	if want := w.b.expectedPartition(rec.Key); want != rec.Partition {
		w.b.log.Error("command on the wrong partition dropped: retries of its scope could run concurrently elsewhere",
			"partition", rec.Partition, "want", want, "offset", rec.Offset, "key", string(rec.Key))
		w.b.metrics.dropped.Inc()
		return nil
	}
	cmd, verr := w.b.verifier.Verify(rec)
	if verr != nil && !errors.Is(verr, wire.ErrStale) {
		// ReplyTo is untrusted: no reply, no result, B not called.
		w.b.log.Warn("command not authentic, dropped", "partition", rec.Partition, "offset", rec.Offset, "err", verr)
		w.b.dropped.Add(1)
		w.b.metrics.dropped.Inc()
		return nil
	}
	if e := w.entry(answeredKey(cmd.RequestID)); e != nil && !w.isEntryExpired(e) {
		return nil
	}
	key := cmd.DedupKey()
	e := w.entry(key)
	if e != nil && e.RequestID != cmd.RequestID && w.isEntryExpired(e) {
		e = nil
	}
	cur := w.attemptFor(l, rec, cmd)

	// Older than the dedup memory: a bridge whose state is gone may have
	// executed it, and nothing here can prove otherwise. Never execute;
	// answer unknown, and claim the idempotency scope so that a retry with
	// the same key gets this answer instead of running B.
	if w.b.beforeMemory(rec) {
		if e != nil && e.RequestID == cmd.RequestID && e.Phase == done && !e.Unanswered {
			return nil
		}
		w.b.log.Warn("command predates the dedup memory, not executed", "requestId", cmd.RequestID, "partition", rec.Partition, "offset", rec.Offset)
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown,
			"the command predates the bridge's dedup memory; it may have been applied by a previous deployment and was not executed again"),
			e == nil || e.RequestID == cmd.RequestID || !e.claims(false), g)
	}

	spec := w.b.currentSpec()
	if e != nil && e.RequestID == cmd.RequestID {
		if e.Phase == done {
			return nil // redelivery of a command whose outcome is already published
		}
		// "started": B was, or may have been, called for this very command.
		if e.Attempt == cur.id {
			if cur.resp != nil {
				op, _ := spec.Check(cmd)
				return w.completeAttempt(rec, cmd, op, cur, g)
			}
			if !cur.called {
				if op, err := spec.Check(cmd); err == nil {
					return w.execute(rec, cmd, op, cur, g)
				}
			}
		}
		if op, err := spec.Check(cmd); err == nil && op.Replayable() && verr == nil {
			w.b.log.Warn("replaying a replayable operation whose outcome is unknown", "requestId", cmd.RequestID, "operation", op.ID)
			return w.execute(rec, cmd, op, cur, g)
		}
		w.b.log.Warn("outcome unknown: B may have executed before a crash or takeover", "requestId", cmd.RequestID, "operation", cmd.OperationID)
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown,
			"the bridge stopped after the request may have reached the service; it was not retried"), true, g)
	}

	if verr != nil {
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultCommandStale, verr.Error()), e == nil, g)
	}
	if redacted, found := w.b.redactSecrets(cmd); len(found) > 0 {
		w.b.log.Error("command carries a credential declared by the contract; rejected without calling B",
			"requestId", cmd.RequestID, "locations", found)
		return w.complete(rec, redacted, wire.FaultResponse(cmd.RequestID, wire.FaultSecretInCommand,
			"the request carried "+strings.Join(found, ", ")), e == nil, g)
	}
	op, err := spec.Check(cmd)
	if err != nil {
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultOperationMismatch, err.Error()), e == nil, g)
	}
	if e != nil {
		// Another request of the same idempotency scope came first.
		if e.Fingerprint != cmd.Fingerprint() {
			return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultIdempotencyKeyReused,
				"this Idempotency-Key was first used with a different request (method, path, query, content-type or body)"), false, g)
		}
		if e.claims(op.Replayable()) {
			if e.Phase == done && e.hasResponse() {
				return w.replay(l, rec, cmd, e, g)
			}
			// Unreachable: the lane is sequential, the original's record
			// precedes this one and is settled first.
			return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultIdempotencyInFlight, ""), false, g)
		}
	}
	if cmd.IdempotencyKey != "" && w.b.now().Before(w.b.layout.BlindUntil) {
		// The memory began after commands of the idempotency window were
		// deleted: this key may have been used then. Not executed, not
		// claimed: once the window has passed, it may run.
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown,
			"the bridge's idempotency history is incomplete until "+w.b.layout.BlindUntil.Format(time.RFC3339)+
				"; a request with an Idempotency-Key it has not seen is not executed before then"), false, g)
	}
	if cur.resp != nil {
		return w.completeAttempt(rec, cmd, op, cur, g)
	}
	if cur.called && !op.Replayable() {
		return w.complete(rec, cmd, wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown, "dedup entry lost after the call"), true, g)
	}
	return w.execute(rec, cmd, op, cur, g)
}

func (w *partition) execute(rec *kgo.Record, cmd wire.Command, op *apispec.Operation, cur *attempt, g uint64) error {
	execSpan := w.b.tracer.Start(cmd.TraceParent, "bridge.execute", telemetry.SpanKindConsumer)
	execSpan.SetString("hok.service", w.b.cfg.Service)
	execSpan.SetString("hok.request_id", cmd.RequestID)
	execSpan.SetString("hok.operation_id", op.ID)
	execSpan.SetString("http.request.method", cmd.Method)
	execSpan.SetInt("messaging.kafka.partition", int64(rec.Partition))
	execSpan.SetInt("messaging.kafka.offset", rec.Offset)
	defer execSpan.End()

	t := Timing{RequestID: cmd.RequestID, OperationID: op.ID}
	t0 := time.Now()
	if !cmd.IssuedAt.IsZero() {
		w.b.metrics.queueAge.ObserveDuration(max(0, t0.Sub(cmd.IssuedAt)))
	}
	key := cmd.DedupKey()
	prev := w.entry(key)
	priorAttempt := prev != nil && prev.RequestID == cmd.RequestID && prev.Phase == started && prev.Attempt != cur.id
	isAsync := op.Mode == apispec.ModeAsync
	// Pre-TX-1 fail-fast gate for synchronous calls when the circuit breaker is
	// already open: B has provably not been called, so skip TX 1 completely.
	if !isAsync && !cur.called && !priorAttempt && w.b.ctrl.syncWouldRejectOnOpenCircuit(op.Policy.CircuitBreaker) {
		cbResp := wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable,
			"upstream circuit breaker is open; service B was not called")
		cur.resp = &cbResp
		cur.attempts = 1
		if err := w.completeAttempt(rec, cmd, op, cur, g); err != nil {
			execSpan.SetError(err.Error())
			return err
		}
		execSpan.SetInt("http.response.status_code", int64(cbResp.Status))
		execSpan.SetError(string(cbResp.Fault))
		return nil
	}

	if !op.Replayable() && (prev == nil || prev.Attempt != cur.id) {
		if err := w.isExpired(cmd); err != nil && !cur.called && !priorAttempt {
			stale := wire.FaultResponse(cmd.RequestID, wire.FaultCommandStale, err.Error())
			cur.resp = &stale
			if err := w.complete(rec, cmd, stale, true, g); err != nil {
				execSpan.SetError(err.Error())
				return err
			}
			execSpan.SetInt("http.response.status_code", int64(stale.Status))
			execSpan.SetError(string(stale.Fault))
			return nil
		}
		e := &entry{RequestID: cmd.RequestID, Fingerprint: cmd.Fingerprint(), Phase: started, Attempt: cur.id, PurgeAfter: w.purgeAfter(cmd)}
		if err := w.submit(&commitReq{gen: g, requestID: cmd.RequestID, writes: map[string]*entry{key: e}, offset: -1}); err != nil {
			execSpan.SetError(err.Error())
			return fmt.Errorf("commit started: %w", err)
		}
		w.b.cfg.Hooks.afterStarted(cmd.RequestID)
	}
	t.Started = time.Since(t0)

	maxTries := 1
	if op.Replayable() {
		maxTries = w.b.cfg.ReplayAttempts
	}
	if isAsync && op.Policy.AsyncRetry.MaxAttempts > 0 {
		maxTries = op.Policy.AsyncRetry.MaxAttempts
	}

	waitDeadline := cmd.Deadline
	if isAsync {
		waitDeadline = cmd.ExpiresAt
	}

	t1 := time.Now()
	var resp wire.Response
	for try := 1; ; try++ {
		if err := w.isExpired(cmd); err != nil {
			if !cur.called && !priorAttempt {
				stale := wire.FaultResponse(cmd.RequestID, wire.FaultCommandStale, err.Error())
				cur.resp = &stale
				cur.attempts = try
				if err := w.completeAttempt(rec, cmd, op, cur, g); err != nil {
					execSpan.SetError(err.Error())
					return err
				}
				execSpan.SetInt("http.response.status_code", int64(stale.Status))
				execSpan.SetError(string(stale.Fault))
				return nil
			}
			if resp.Status == 0 {
				resp = wire.FaultResponse(cmd.RequestID, wire.FaultOutcomeUnknown,
					"the command expired after an earlier attempt whose outcome is unknown")
			}
			break
		}

		probe, cbRejected, cbOK := w.b.ctrl.beforeCall(w.ctx, w.stop, op.Policy.CircuitBreaker, isAsync, waitDeadline)
		if !cbOK {
			return errStopped
		}
		if cbRejected {
			if !cur.called && !priorAttempt {
				resp = wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable,
					"upstream circuit breaker is open; service B was not called")
			} else if resp.Status == 0 {
				resp = wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable,
					"upstream circuit breaker remained open past command window")
			}
			break
		}

		_, rateExceeded, rateOK := w.b.ctrl.paceUpstream(w.ctx, w.stop, op.Policy.UpstreamRateLimitRPS, waitDeadline)
		if !rateOK {
			if probe {
				w.b.ctrl.recordOutcome(op.Policy.CircuitBreaker, true, wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable, "stopped"))
			}
			return errStopped
		}
		if rateExceeded {
			if probe {
				w.b.ctrl.recordOutcome(op.Policy.CircuitBreaker, true, wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable, "rate limit window exceeded"))
			}
			if !cur.called && !priorAttempt {
				resp = wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable,
					"upstream rate limit exceeded within command deadline; service B was not called")
			} else if resp.Status == 0 {
				resp = wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable,
					"upstream rate limit exceeded within command window")
			}
			break
		}

		capped := op.Policy.MaxInflight > 0
		if !w.b.ctrl.acquireInflight(w.ctx, w.stop, op.Policy.MaxInflight) {
			if probe {
				w.b.ctrl.recordOutcome(op.Policy.CircuitBreaker, true, wire.FaultResponse(cmd.RequestID, wire.FaultUpstreamUnavailable, "stopped"))
			}
			return errStopped
		}
		cur.called = true
		cur.attempts = try
		upSpan := w.b.tracer.StartChild(execSpan, cmd.TraceParent, "bridge.upstream", telemetry.SpanKindClient)
		upSpan.SetString("hok.service", w.b.cfg.Service)
		upSpan.SetString("hok.request_id", cmd.RequestID)
		upSpan.SetString("hok.operation_id", op.ID)
		upSpan.SetString("http.request.method", cmd.Method)
		upSpan.SetString("url.path", cmd.Path)
		upSpan.SetInt("hok.attempt", int64(try))
		resp = w.b.up.call(w.ctx, cmd, op)
		w.b.ctrl.releaseInflight(capped)
		w.b.ctrl.recordOutcome(op.Policy.CircuitBreaker, probe, resp)
		upSpan.SetInt("http.response.status_code", int64(resp.Status))
		if resp.Fault != "" {
			upSpan.SetError(string(resp.Fault))
		}
		upSpan.End()

		if try >= maxTries || w.ctx.Err() != nil {
			break
		}
		if isAsync && op.Policy.AsyncRetry.MaxAttempts > 1 {
			if !shouldRetryAsync(op, resp) {
				break
			}
			backoff := computeAsyncBackoff(op.Policy.AsyncRetry, try)
			if w.b.now().Add(backoff).After(cmd.ExpiresAt) {
				break
			}
			w.b.metrics.asyncRetries.Inc()
			w.b.log.Warn("async command transient upstream failure; retrying with exponential backoff",
				"requestId", cmd.RequestID, "try", try, "backoff", backoff, "status", resp.Status, "fault", resp.Fault)
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-w.stop:
				timer.Stop()
				return errStopped
			case <-w.ctx.Done():
				timer.Stop()
				return errStopped
			}
			continue
		}
		if resp.Fault != wire.FaultOutcomeUnknown || !op.Replayable() {
			break
		}
		w.b.log.Warn("replayable operation retried after unknown outcome", "requestId", cmd.RequestID, "try", try)
	}
	cur.resp = &resp
	t.Upstream = time.Since(t1)
	w.b.cfg.Hooks.afterUpstream(cmd.RequestID)

	t2 := time.Now()
	if err := w.completeAttempt(rec, cmd, op, cur, g); err != nil {
		execSpan.SetError(err.Error())
		return err
	}
	t.Complete = time.Since(t2)
	t.Total = time.Since(t0)
	execSpan.SetInt("http.response.status_code", int64(resp.Status))
	if resp.Fault != "" {
		execSpan.SetError(string(resp.Fault))
	}
	w.b.metrics.phaseStarted.ObserveDuration(t.Started)
	w.b.metrics.phaseUpstream.ObserveDuration(t.Upstream)
	w.b.metrics.phaseComplete.ObserveDuration(t.Complete)
	w.b.metrics.phaseTotal.ObserveDuration(t.Total)
	w.b.cfg.Hooks.onTiming(t)
	return nil
}

func approxKafkaRecordBytes(r *kgo.Record) int64 {
	if r == nil {
		return 0
	}
	n := int64(len(r.Topic) + len(r.Key) + len(r.Value) + 512)
	for _, h := range r.Headers {
		n += int64(len(h.Key) + len(h.Value) + 8)
	}
	return n
}

func degradeOversizedResponse(requestID string, orig wire.Response, limit int64) wire.Response {
	if orig.Fault != "" {
		return orig
	}
	fr := wire.FaultResponse(requestID, wire.FaultResponseTooLarge,
		fmt.Sprintf("encoded Kafka record exceeds topic max.message.bytes (%d bytes)", limit))
	fr.UpstreamStatus = orig.Status
	return fr
}

func (w *partition) completeAttempt(rec *kgo.Record, cmd wire.Command, op *apispec.Operation, cur *attempt, g uint64) error {
	resp := *cur.resp
	err := w.completeWithDegrade(rec, cmd, op, resp, true, max(1, cur.attempts), g, cur.degradeLevel)
	if err != nil && errors.Is(err, kerr.MessageTooLarge) && cur.degradeLevel < 2 {
		cur.degradeLevel++
		w.b.log.Warn("broker rejected post-execution TX 2 record as MESSAGE_TOO_LARGE; degrading body relay on retry to preserve at-most-once commit",
			"requestId", cmd.RequestID, "partition", w.id, "degradeLevel", cur.degradeLevel)
	}
	return err
}

// complete publishes the outcome of cmd: Response, Result, and either its
// dedup entry (ownEntry) or an "answered" marker, in one transaction.
func (w *partition) complete(rec *kgo.Record, cmd wire.Command, resp wire.Response, ownEntry bool, g uint64) error {
	return w.completeWithDegrade(rec, cmd, nil, resp, ownEntry, 1, g, 0)
}

func (w *partition) completeWithDegrade(rec *kgo.Record, cmd wire.Command, op *apispec.Operation, resp wire.Response, ownEntry bool, attempts int, g uint64, degradeLevel int) error {
	// Capture original command fingerprint BEFORE any Result.Command.Body degradation
	// so idempotency-key reuse verification in bridge-state remains exact.
	origFingerprint := cmd.Fingerprint()
	limit := w.b.resultMaxBytes.Load()
	if limit <= 0 {
		limit = kafkaenv.MaxMessageBytes
	}

	resCmd := cmd
	degraded := false
	if degradeLevel >= 1 && resp.Fault == "" {
		resp = degradeOversizedResponse(cmd.RequestID, resp, limit)
		degraded = true
	}
	if degradeLevel >= 2 {
		resCmd.Body = wire.NewBody(nil)
		degraded = true
	}

	buildResultAndReply := func(c wire.Command, r wire.Response) (wire.Result, *kgo.Record, *kgo.Record, bool, error) {
		res, err := wire.NewResult(c, r, w.b.now())
		if err != nil {
			return wire.Result{}, nil, nil, false, fmt.Errorf("result: %w", err)
		}
		resRec, err := wire.EncodeResult(res, w.b.cfg.Signer)
		if err != nil {
			return wire.Result{}, nil, nil, false, err
		}
		resRec.Partition = w.id
		repRec, hasRep := w.responseRecord(r, cmd.ReplyTo)
		return res, resRec, repRec, hasRep, nil
	}

	res, resultRec, replyRec, hasReply, err := buildResultAndReply(resCmd, resp)
	if err != nil {
		return err
	}

	// Proactive size guard when effective topic max.message.bytes was discovered via DescribeTopicConfigs.
	if (approxKafkaRecordBytes(resultRec) > limit || (hasReply && approxKafkaRecordBytes(replyRec) > limit)) && resp.Fault == "" {
		resp = degradeOversizedResponse(cmd.RequestID, resp, limit)
		degraded = true
		res, resultRec, replyRec, hasReply, err = buildResultAndReply(resCmd, resp)
		if err != nil {
			return err
		}
	}
	if approxKafkaRecordBytes(resultRec) > limit && resCmd.Body.Len() > 0 {
		if resp.Fault == "" {
			resp = degradeOversizedResponse(cmd.RequestID, resp, limit)
		}
		resCmd.Body = wire.NewBody(nil)
		degraded = true
		res, resultRec, replyRec, hasReply, err = buildResultAndReply(resCmd, resp)
		if err != nil {
			return err
		}
	}
	if degraded {
		w.b.metrics.oversizedDegraded.Inc()
	}

	out := []*kgo.Record{resultRec}
	if hasReply {
		out = append(out, replyRec)
	}
	var dlqReason string
	if ownEntry && op != nil && op.Mode == apispec.ModeAsync && op.Policy.AsyncRetry.DLQ &&
		(res.Outcome != wire.OutcomeSucceeded || resp.Status >= 500) {
		dlqReason = string(resp.Fault)
		if dlqReason == "" {
			dlqReason = fmt.Sprintf("upstream_http_%d", resp.Status)
		}
		dlqEntry := wire.DLQEntry{
			V:            wire.Version,
			Service:      w.b.cfg.Service,
			Reason:       dlqReason,
			Attempts:     max(1, attempts),
			FailedAt:     w.b.now().UTC(),
			Command:      resCmd,
			LastResponse: resp,
		}
		dlqRec, derr := wire.EncodeDLQ(dlqEntry, w.b.cfg.Signer)
		if derr == nil {
			if approxKafkaRecordBytes(dlqRec) > limit && dlqEntry.Command.Body.Len() > 0 {
				dlqEntry.Command.Body = wire.NewBody(nil)
				dlqRec, derr = wire.EncodeDLQ(dlqEntry, w.b.cfg.Signer)
			}
			if derr == nil {
				dlqRec.Partition = w.id
				out = append(out, dlqRec)
			}
		}
	}
	e := &entry{RequestID: cmd.RequestID, Fingerprint: origFingerprint, Phase: done, Outcome: res.Outcome, PurgeAfter: w.purgeAfter(cmd)}
	key := answeredKey(cmd.RequestID)
	if ownEntry {
		key = cmd.DedupKey()
		if cmd.IdempotencyKey != "" {
			if err := e.setResponse(resp); err != nil {
				return fmt.Errorf("compress response: %w", err)
			}
		}
	} else {
		e.PurgeAfter = cmd.ExpiresAt.Add(2 * w.b.cfg.ClockSkew).UTC()
	}
	if err := w.submit(&commitReq{gen: g, requestID: cmd.RequestID, out: out, writes: map[string]*entry{key: e}, offset: rec.Offset}); err != nil {
		return err
	}
	w.b.metrics.commands.Inc(telemetry.Labels{"service": w.b.cfg.Service, "outcome": string(res.Outcome)})
	if dlqReason != "" {
		w.b.metrics.dlq.Inc(telemetry.Labels{"service": w.b.cfg.Service, "reason": dlqReason})
	}
	return nil
}

func (w *partition) readResponse(key string, e *entry) (wire.Response, error) {
	if len(e.zresp) > 0 {
		return e.response()
	}
	for range 2 {
		w.mu.Lock()
		disk := w.st.disk
		if cur := w.st.entries[key]; cur != nil && cur.RequestID == e.RequestID {
			e = cur
		}
		w.mu.Unlock()
		if len(e.zresp) > 0 {
			return e.response()
		}
		if disk == nil {
			return wire.Response{}, errStaleGen
		}
		resp, err := disk.readResponse(e)
		if errors.Is(err, errDiskGenChanged) {
			continue
		}
		return resp, err
	}
	return wire.Response{}, errStaleGen
}

// replay answers an idempotent retry with the stored outcome. B is not called
// and no Result is produced: the original already has one.
func (w *partition) replay(l *lane, rec *kgo.Record, cmd wire.Command, e *entry, g uint64) error {
	if !cmd.IssuedAt.IsZero() {
		w.b.metrics.queueAge.ObserveDuration(max(0, time.Since(cmd.IssuedAt)))
	}
	w.mu.Lock()
	l.replaying = true
	w.mu.Unlock()
	resp, err := w.readResponse(cmd.DedupKey(), e)
	w.mu.Lock()
	l.replaying = false
	w.mu.Unlock()
	if err != nil {
		return fmt.Errorf("replay %s: %w", cmd.RequestID, err)
	}
	resp.RequestID = cmd.RequestID
	resp.ReplayOf = e.RequestID
	var out []*kgo.Record
	if r, ok := w.responseRecord(resp, cmd.ReplyTo); ok {
		out = append(out, r)
	}
	marker := &entry{RequestID: cmd.RequestID, Fingerprint: cmd.Fingerprint(), Phase: done, Outcome: e.Outcome,
		PurgeAfter: cmd.ExpiresAt.Add(2 * w.b.cfg.ClockSkew).UTC()}
	if err := w.submit(&commitReq{gen: g, requestID: cmd.RequestID, out: out, writes: map[string]*entry{answeredKey(cmd.RequestID): marker}, offset: rec.Offset}); err != nil {
		return err
	}
	w.b.replays.Add(1)
	w.b.metrics.replays.Inc()
	return nil
}

func (w *partition) responseRecord(resp wire.Response, replyTo string) (*kgo.Record, bool) {
	if !w.b.replyTopicExists(replyTo) {
		// The gateway instance is gone: nobody waits on this connection.
		// The Result still records the outcome; a retry gets it replayed.
		w.b.log.Warn("reply topic missing, response not sent", "replyTo", replyTo, "requestId", resp.RequestID)
		return nil, false
	}
	r, err := wire.EncodeResponse(resp, replyTo, w.b.cfg.Signer)
	if err != nil {
		w.b.log.Error("response not encodable, not sent", "requestId", resp.RequestID, "err", err)
		return nil, false
	}
	return r, true
}

func (w *partition) purgeAfter(cmd wire.Command) time.Time {
	t := cmd.ExpiresAt.Add(2 * w.b.cfg.ClockSkew)
	if cmd.IdempotencyKey != "" {
		if r := w.b.now().Add(w.b.cfg.IdempotencyRetention); r.After(t) {
			t = r
		}
	}
	return t.UTC()
}

// partitioner places state and result records on the command's partition
// number (topics are checked at startup to have equal partition counts) and
// hashes everything else (reply topics) the default way.
type partitioner struct{ hashed kgo.Partitioner }

func (p partitioner) ForTopic(t string) kgo.TopicPartitioner {
	if strings.HasPrefix(t, "http.responses.") {
		return p.hashed.ForTopic(t)
	}
	return kgo.ManualPartitioner().ForTopic(t)
}
