package eventupkeep

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/eventlog"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

const testTenantType ids.TenantTypeID = 100

var (
	errTestClosed    = errors.New("closed")
	errTestNotLeader = errors.New("not leader")
	errTestEntryLost = errors.New("entry lost")
)

type testIdent string

func (s testIdent) IdentName() string { return string(s) }

func testEventName() dberr.Ident { return dberr.IdentOf(testIdent("public.ev")) }

type memJournal struct {
	m       *statemachine.Machine
	lsn     logentry.LSN
	deletes []logentry.StreamDelete
}

func (j *memJournal) Append(_ context.Context, data []byte) (logentry.Appended, error) {
	j.lsn++
	lsn := j.lsn
	if err := j.m.Apply(lsn, data); err != nil {
		j.lsn--
		return nil, err
	}
	if e, err := logentry.DecodeEntry(lsn, data); err == nil {
		for _, mut := range e.Mutations {
			if d, ok := mut.(logentry.StreamDelete); ok {
				j.deletes = append(j.deletes, d)
			}
		}
	}
	return logentry.Accepted{Ticket: logentry.NewTicket(1, lsn)}, nil
}

func (j *memJournal) WaitCommitted(context.Context, logentry.Ticket) error { return nil }

type viewRead struct{ v *statemachine.View }

func (r viewRead) LSN() logentry.LSN { return r.v.LSN() }

func (r viewRead) Get(key []byte) (opt.Val[[]byte], error) {
	val, found, err := r.v.Get(key)
	if err != nil || !found {
		return opt.None[[]byte](), err
	}
	return opt.Some(bytes.Clone(val)), nil
}

func (r viewRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	var out []commitrequest.KeyValue
	if limit <= 0 {
		return out, nil
	}
	err := r.v.Scan(lower, upper, func(k, v []byte) error {
		out = append(out, commitrequest.KeyValue{Key: bytes.Clone(k), Value: bytes.Clone(v)})
		if len(out) == limit {
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		err = nil
	}
	return out, err
}

func (r viewRead) Close() error { return r.v.Close() }

type upkeepHarness struct {
	clk       *clock.Virtual
	ex        *background.Executor
	m         *statemachine.Machine
	j         *memJournal
	adj       *adjudicator.Adjudicator
	runner    *Runner
	uptimeNow *atomic.Int64
}

func newUpkeepHarness(t *testing.T, cacheBytes int64) *upkeepHarness {
	t.Helper()
	return newUpkeepHarnessWithSegmentSize(t, cacheBytes, 1<<20)
}

func newUpkeepHarnessWithSegmentSize(t *testing.T, cacheBytes, segSize int64) *upkeepHarness {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	pool := kv.NewPool(kv.PoolOptions{})
	uptimeNow := &atomic.Int64{}
	m, err := statemachine.Open(vfs.NewMem(), "shard", statemachine.Options{
		Tables: kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams: stream.Options{
			OnBroken:    func(error) {},
			Files:       pool.Files(),
			SegmentSize: segSize,
			Timeline: stream.LiveTimeline{
				Now: func() time.Duration { return time.Duration(uptimeNow.Load()) },
			},
		},
		Columnar: columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
	})
	if err != nil {
		_ = pool.Close()
		_ = ex.Close()
		t.Fatal(err)
	}
	j := &memJournal{m: m}
	views := m.Views()
	readState := func(_ context.Context, _ logentry.LSN) (commitrequest.StateRead, error) {
		v, verr := views.View()
		if verr != nil {
			return nil, verr
		}
		return viewRead{v}, nil
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:             j,
		Closed:              errTestClosed,
		NotLeader:           errTestNotLeader,
		EntryLost:           errTestEntryLost,
		Clock:               clk,
		ReadState:           readState,
		Extensions:          []kvstage.DomainExtension{eventlog.NewDecider()},
		DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		MaxStreamCacheBytes: cacheBytes,
	})
	sh := Shard{
		ID:           "shard_1",
		Machine:      m,
		CommittedLSN: func() logentry.LSN { return j.lsn },
		Leading:      func() (shardcommit.Leader, error) { return adj, nil },
		HasLeader:    func() bool { return true },
		WaitApplied:  func(context.Context) error { return nil },
	}
	r := New(Config{
		Clock:            clk,
		DeletableUpTo:    func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		WaitFor:          func(at ids.EpochMicros) time.Duration { return at.Time().Sub(clk.WallNow().Time()) },
		Executor:         ex,
		DataShards:       []Shard{sh},
		StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
		SyncEvents:       func(context.Context, ids.ShardID) error { return nil },
		SyncControlState: func(context.Context, ids.ShardID) error { return nil },
		SyncDrops:        func(context.Context, ids.ShardID) error { return nil },
	})
	t.Cleanup(func() {
		adj.StopWaiting()
		_ = m.Close()
		_ = pool.Close()
		_ = ex.Close()
	})
	return &upkeepHarness{clk: clk, ex: ex, m: m, j: j, adj: adj, runner: r, uptimeNow: uptimeNow}
}

func (h *upkeepHarness) putEventDesc(t *testing.T, id ids.ObjectID, maxAge opt.Val[ids.DurationMicros]) {
	t.Helper()
	ev := catalog.NewEvent(id)
	ev.MaxAge = maxAge
	raw, err := catalog.EncodeDescriptor(ev)
	if err != nil {
		t.Fatal(err)
	}
	ans, err := h.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:      h.j.lsn,
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(id), Value: raw}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("putEventDesc = (%+v, %v)", ans, err)
	}
	h.adj.Release(ans.Ticket)
}

func (h *upkeepHarness) mustDomainCommit(t *testing.T, ops ...commitrequest.DomainOp) commitrequest.Answer {
	t.Helper()
	ans, err := h.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           h.j.lsn,
		BaseCatalogVersion: ids.CatalogVersion(h.m.CatalogVersion()),
		DomainOps:          ops,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("mustDomainCommit = (%+v, %v)", ans, err)
	}
	if !ans.Ticket.IsZero() {
		h.adj.Release(ans.Ticket)
	}
	return ans
}

func emitOp(evID ids.ObjectID, tn keyspace.Tenant, seqTag int, lim commitrequest.EventLimits) commitrequest.EventEmit {
	var eid [16]byte
	eid[12] = byte(seqTag >> 24)
	eid[13] = byte(seqTag >> 16)
	eid[14] = byte(seqTag >> 8)
	eid[15] = byte(seqTag)
	ev := logentry.StreamEvent{
		EventID: eid,
		Payload: logentry.NewEventBytes([]byte("payload")),
	}
	if tid, has := tn.ID(); has {
		ev.HasTenant = true
		ev.TenantTypeID = tn.TypeID()
		ev.Tenant = tid
	}
	return commitrequest.EventEmit{Event: evID, Name: testEventName(), Limits: lim, Payload: ev}
}

func TestScatteredChunk0MidCollectionTruncateAndMidPassEmitPreserved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			evID      ids.ObjectID = 101
			tenantBEv              = scatteredScanBudget + 100 // > 65,536 so step 1 yields mid-collection at Cursor == 0
		)
		h := newUpkeepHarness(t, 16<<20)
		h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")
		tnC := keyspace.ForTenant(testTenantType, "c")

		// Seed Tenant A (pos 0), Tenant B (pos 1..tenantBEv), Tenant C (pos tenantBEv+1).
		// Use batch commits to stay fast in test.
		h.mustDomainCommit(t, emitOp(evID, tnA, 0, commitrequest.EventLimits{}))
		const batch = 512
		for base := 0; base < tenantBEv; base += batch {
			n := min(batch, tenantBEv-base)
			ops := make([]commitrequest.DomainOp, n)
			for i := range n {
				ops[i] = emitOp(evID, tnB, base+i+1, commitrequest.EventLimits{})
			}
			h.mustDomainCommit(t, ops...)
		}
		cPos := uint64(tenantBEv + 1)
		h.mustDomainCommit(t, emitOp(evID, tnC, tenantBEv+1, commitrequest.EventLimits{}))

		// Truncate Tenant A -> creates EventDiffPending{Cursor: 0, NeedsPass: false}.
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnA})

		// Step 1 of retireScattered scans 65,536 KV keys of chunk 0 and yields with Cursor == 0.
		st := h.runner.shards[0]
		v1, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		dpKey := eventkey.EventDiffPendingKey(evID)
		raw1, found, err := v1.Get(dpKey)
		if err != nil || !found {
			t.Fatalf("expected EventDiffPendingKey after truncating A: found=%v err=%v", found, err)
		}
		scanned, err := h.runner.retireScattered(t.Context(), st, v1, evID, dpKey, raw1, scatteredChunkPositions)
		_ = v1.Close()
		if err != nil {
			t.Fatalf("step 1 retireScattered: %v", err)
		}
		if scanned != scatteredScanBudget {
			t.Fatalf("step 1 scanned %d keys, want %d", scanned, scatteredScanBudget)
		}
		if st.held.Load() == nil || st.held.Load().isDone() {
			t.Fatal("expected partial heldCache after step 1 mid-collection yield")
		}

		// Commit Tenant B TRUNCATE while EventDiffPending.Cursor is still 0,
		// and emit a new event for Tenant C (pos >= endAtCollectionStart).
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnB})
		h.mustDomainCommit(t, emitOp(evID, tnC, tenantBEv+2, commitrequest.EventLimits{}))
		cPos2 := cPos + 1

		// Verify NextEventDiffPending wrote {Cursor: 0, NeedsPass: true}.
		vDP, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rawDP, found, err := vDP.Get(dpKey)
		_ = vDP.Close()
		if err != nil || !found {
			t.Fatalf("missing EventDiffPending after B truncate: found=%v err=%v", found, err)
		}
		dp, err := eventkey.DecodeEventDiffPending(rawDP)
		if err != nil || dp != (eventkey.EventDiffPending{Cursor: 0, NeedsPass: true}) {
			t.Fatalf("EventDiffPending after mid-collection B truncate = (%+v, %v), want {Cursor:0 NeedsPass:true}", dp, err)
		}

		// Run remaining scattered retirement steps to completion.
		for range 16 {
			ran, err := h.runner.shardRetire(t.Context(), st)
			if err != nil {
				t.Fatalf("shardRetire: %v", err)
			}
			h.runner.retirement.begin()
			if !ran {
				break
			}
		}

		// Verify 0 leaked positions in [0, cPos) and both Tenant C events (cPos, cPos2) preserved intact.
		vf, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vf.Close() }()
		if _, exists, err := vf.Get(dpKey); err != nil || exists {
			t.Fatalf("EventDiffPendingKey still present after completion: exists=%v err=%v", exists, err)
		}
		root, ok, err := vf.StreamRoot(evID)
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
		}
		for _, livePos := range []uint64{cPos, cPos2} {
			if root.Deleted.Contains(livePos) {
				t.Fatalf("live Tenant C position %d was deleted", livePos)
			}
		}
		// Every position in [0, cPos) must be deleted (0 leaked positions).
		if got := deadRanges(root, cPos, 10); len(got) != 0 {
			t.Fatalf("leaked Stream Store positions below %d: %+v", cPos, got)
		}
	})
}

func TestScatteredMidPassCursorGt0SecondTruncate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 102
		h := newUpkeepHarness(t, 16<<20)
		h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")
		tnC := keyspace.ForTenant(testTenantType, "c")

		// Seed A at 0, B at 1, C at 70,000 by injecting stream positions via EventEmit batches.
		h.mustDomainCommit(t, emitOp(evID, tnA, 0, commitrequest.EventLimits{}))
		h.mustDomainCommit(t, emitOp(evID, tnB, 1, commitrequest.EventLimits{}))
		const gap = int(scatteredWindow) + 100
		for base := 0; base < gap; base += 512 {
			n := min(512, gap-base)
			ops := make([]commitrequest.DomainOp, n)
			for i := range n {
				ops[i] = emitOp(evID, tnA, base+i+2, commitrequest.EventLimits{})
			}
			h.mustDomainCommit(t, ops...)
		}
		cPos := uint64(gap + 2)
		h.mustDomainCommit(t, emitOp(evID, tnC, int(cPos), commitrequest.EventLimits{}))

		// Truncate A -> EventDiffPending{Cursor: 0, NeedsPass: false}.
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnA})
		h.j.deletes = nil

		st := h.runner.shards[0]
		// One scattered step retires window [0, 65536), advancing Cursor to 65536.
		ran, err := h.runner.shardRetire(t.Context(), st)
		if err != nil || !ran {
			t.Fatalf("step 1 shardRetire = (%v, %v), want (true, nil)", ran, err)
		}
		if len(h.j.deletes) != 1 || !h.j.deletes[0].Erase {
			t.Fatalf("scattered retirement step 1 deletes = %+v, want 1 StreamDelete with Erase=true", h.j.deletes)
		}
		if stamps := h.m.StreamDeletedStamps(); len(stamps) == 0 {
			t.Fatal("scattered retirement with Erase=true recorded no StreamDeletedStamps")
		}
		// Now truncate B (at pos 1 < Cursor=65536).
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnB})

		vDP, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rawDP, found, err := vDP.Get(eventkey.EventDiffPendingKey(evID))
		_ = vDP.Close()
		if err != nil || !found {
			t.Fatalf("missing EventDiffPending after mid-pass truncate: found=%v err=%v", found, err)
		}
		dp, err := eventkey.DecodeEventDiffPending(rawDP)
		if err != nil || dp.Cursor != ids.StreamPos(scatteredWindow) || !dp.NeedsPass {
			t.Fatalf("EventDiffPending = (%+v, %v), want {Cursor:%d NeedsPass:true}", dp, err, scatteredWindow)
		}

		for range 16 {
			ran, err := h.runner.shardRetire(t.Context(), st)
			if err != nil {
				t.Fatalf("shardRetire: %v", err)
			}
			h.runner.retirement.begin()
			if !ran {
				break
			}
		}

		vf, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vf.Close() }()
		if _, exists, err := vf.Get(eventkey.EventDiffPendingKey(evID)); err != nil || exists {
			t.Fatalf("EventDiffPending still exists: %v %v", exists, err)
		}
		root, ok, err := vf.StreamRoot(evID)
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
		}
		if root.Deleted.Contains(cPos) {
			t.Fatalf("live Tenant C position %d deleted", cPos)
		}
		if got := deadRanges(root, cPos, 10); len(got) != 0 {
			t.Fatalf("leaked positions below %d: %+v", cPos, got)
		}
	})
}

func TestContiguousPrefixRetirementEraseAndCapAndResetShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 103
		h := newUpkeepHarness(t, 16<<20)
		h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
		tn := keyspace.ForTenant(testTenantType, "t1")

		// Seed 140 events (pos 0..139).
		ops := make([]commitrequest.DomainOp, 140)
		for i := range 140 {
			ops[i] = emitOp(evID, tn, i, commitrequest.EventLimits{})
		}
		h.mustDomainCommit(t, ops...)

		// Advance EventShardMinPosKey artificially to 140 and leave 70 alternating dead gaps below 140
		// by deleting odd positions via StreamDelete (leaving 70 even gaps).
		var oddRanges []logentry.StreamPosRange
		for p := uint64(1); p < 140; p += 2 {
			oddRanges = append(oddRanges, logentry.StreamPosRange{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)})
		}
		oldMinPos, err := eventkey.EventShardMinPosKey(evID, 0, tn)
		if err != nil {
			t.Fatal(err)
		}
		newMinPos, err := eventkey.EventShardMinPosKey(evID, 140, tn)
		if err != nil {
			t.Fatal(err)
		}
		ans, err := h.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           h.j.lsn,
			BaseCatalogVersion: ids.CatalogVersion(h.m.CatalogVersion()),
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: oldMinPos},
				logentry.TablePut{Key: newMinPos, Value: nil},
				logentry.StreamDelete{Stream: evID, Ranges: oddRanges, Erase: true},
			},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("seed gaps = (%+v, %v)", ans, err)
		}
		h.adj.Release(ans.Ticket)

		// First contiguous retire commit deletes at most 64 ranges with Erase: true.
		h.j.deletes = nil
		st := h.runner.shards[0]
		h.runner.retirement.begin()
		ran, err := h.runner.shardRetire(t.Context(), st)
		if err != nil || !ran {
			t.Fatalf("first retire = (%v, %v)", ran, err)
		}
		if len(h.j.deletes) != 1 || !h.j.deletes[0].Erase || len(h.j.deletes[0].Ranges) != maxRetiredRanges {
			t.Fatalf("first contiguous retire deletes = %+v, want 1 StreamDelete with Erase=true and %d ranges", h.j.deletes, maxRetiredRanges)
		}
		if stamps := h.m.StreamDeletedStamps(); len(stamps) == 0 {
			t.Fatal("contiguous retirement with Erase=true recorded no StreamDeletedStamps")
		}
		v1, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		root1, _, err := v1.StreamRoot(evID)
		_ = v1.Close()
		if err != nil {
			t.Fatal(err)
		}
		rem := deadRanges(root1, 140, 100)
		if len(rem) != 6 {
			t.Fatalf("remaining dead ranges after first contiguous retire = %d, want 6 (cap 64)", len(rem))
		}
		// Second contiguous retire finishes remaining 6 ranges.
		h.runner.retirement.begin()
		ran, err = h.runner.shardRetire(t.Context(), st)
		if err != nil || !ran {
			t.Fatalf("second retire = (%v, %v)", ran, err)
		}
		v2, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		root2, _, err := v2.StreamRoot(evID)
		_ = v2.Close()
		if err != nil {
			t.Fatal(err)
		}
		if left := deadRanges(root2, 140, 10); len(left) != 0 {
			t.Fatalf("dead ranges still remain after second retire: %+v", left)
		}
		// Verify segment erasure timestamp recorded via ResetShard clears heldCache/eventDefs/deadlines.
		st.held.Store(newHeldCache(evID, st.resetGen.Load(), 0, 10))
		st.nextDelete.Store(123)
		st.notedDelete.Store(456)
		genBefore := st.resetGen.Load()
		h.runner.ResetShard(st.shard.ID)
		if st.held.Load() != nil || st.resetGen.Load() != genBefore+1 || st.nextDelete.Load() != noTransition || st.notedDelete.Load() != noTransition {
			t.Fatalf("ResetShard did not reset shard state cleanly: held=%v gen=%d next=%d noted=%d", st.held.Load(), st.resetGen.Load(), st.nextDelete.Load(), st.notedDelete.Load())
		}
		// Prove ResetShard drops cached eventDefs even when CatalogVersion is unchanged.
		evAfter := catalog.NewEvent(evID)
		evAfter.MaxAge = opt.Some(ids.DurationMicrosOf(time.Hour))
		rawAfter, err := catalog.EncodeDescriptor(evAfter)
		if err != nil {
			t.Fatal(err)
		}
		h.j.lsn++
		entryRaw, err := logentry.EncodeEntry(logentry.Entry{
			LSN:            h.j.lsn,
			LeaderTime:     ids.StampOf(h.clk.WallNow().Time()) + ids.Stamp(h.j.lsn),
			CatalogVersion: h.m.CatalogVersion(),
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(evID), Value: rawAfter}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.m.Apply(h.j.lsn, entryRaw); err != nil {
			t.Fatal(err)
		}
		h.runner.ResetShard(st.shard.ID)
		v3, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defs3, err := h.runner.eventDefs.of(v3)
		_ = v3.Close()
		if err != nil || len(defs3) != 1 || defs3[0].maxAge != opt.Some(ids.DurationMicrosOf(time.Hour)) {
			t.Fatalf("after ResetShard eventDefs = (%+v, %v), want max_age=1h", defs3, err)
		}
		if len(h.j.deletes) != 2 || !h.j.deletes[1].Erase {
			t.Fatalf("second contiguous retire deletes = %+v, want 2 StreamDeletes with Erase=true", h.j.deletes)
		}
		if !slices.Equal(deadRanges(root2, 140, 10), nil) {
			t.Fatal("expected nil dead ranges")
		}
	})
}

func emitSizedOp(evID ids.ObjectID, tn keyspace.Tenant, seqTag int, payloadLen int, lim commitrequest.EventLimits) commitrequest.EventEmit {
	var eid [16]byte
	eid[12] = byte(seqTag >> 24)
	eid[13] = byte(seqTag >> 16)
	eid[14] = byte(seqTag >> 8)
	eid[15] = byte(seqTag)
	ev := logentry.StreamEvent{
		EventID: eid,
		Payload: logentry.NewEventBytes(bytes.Repeat([]byte{0xab}, payloadLen)),
	}
	if tid, has := tn.ID(); has {
		ev.HasTenant = true
		ev.TenantTypeID = tn.TypeID()
		ev.Tenant = tid
	}
	return commitrequest.EventEmit{Event: evID, Name: testEventName(), Limits: lim, Payload: ev}
}

type testWallShiftClock struct {
	base   clock.Clock
	offset atomic.Int64
}

func (c *testWallShiftClock) WallNow() clock.Wall {
	return c.base.WallNow().Add(time.Duration(c.offset.Load()))
}

func (c *testWallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func TestEventExpireMultiTenantPinImmunityStampsDeadSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 104
		maxAge := ids.DurationMicrosOf(10 * time.Minute)
		lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
		// Small SegmentSize with 300-byte payloads puts each event in its own .seg segment.
		h := newUpkeepHarnessWithSegmentSize(t, 16<<20, 256)
		h.putEventDesc(t, evID, opt.Some(maxAge))
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")

		t0 := h.clk.WallNow().Time()
		h.uptimeNow.Store(int64(time.Hour))
		h.adj.StopWaiting()
		wc := &testWallShiftClock{base: h.clk}
		views := h.m.Views()
		var deletable atomic.Int64
		deletable.Store(int64(ids.EpochMicrosOf(t0.Add(2 * time.Hour))))
		adj := adjudicator.Start(adjudicator.Config{
			Journal:    h.j,
			Closed:     errTestClosed,
			NotLeader:  errTestNotLeader,
			EntryLost:  errTestEntryLost,
			Clock:      wc,
			Floor:      h.j.lsn,
			LeaderTime: views.LeaderTime(),
			ReadState: func(_ context.Context, _ logentry.LSN) (commitrequest.StateRead, error) {
				v, verr := views.View()
				if verr != nil {
					return nil, verr
				}
				return viewRead{v}, nil
			},
			Extensions:          []kvstage.DomainExtension{eventlog.NewDecider()},
			DeletableUpTo:       func() ids.EpochMicros { return ids.EpochMicros(deletable.Load()) },
			MaxStreamCacheBytes: 16 << 20,
		})
		t.Cleanup(func() { adj.StopWaiting() })

		emitWith := func(op commitrequest.DomainOp) {
			t.Helper()
			ans, err := adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           h.j.lsn,
				BaseCatalogVersion: ids.CatalogVersion(h.m.CatalogVersion()),
				DomainOps:          []commitrequest.DomainOp{op},
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("emitWith = (%+v, %v)", ans, err)
			}
			adj.Release(ans.Ticket)
		}

		// Tenant A emits future-dated event at pos 0 (seg 0).
		wc.offset.Store(int64(2 * time.Hour))
		emitWith(emitSizedOp(evID, tnA, 1, 300, lim))

		// Rewind wall clock (keeping DeletableUpTo at t0+2h) and emit tenant B events at pos 1,2 (seg 1,2),
		// then another future-dated tenant A event at pos 3 (seg 3) to seal seg 2.
		wc.offset.Store(0)
		emitWith(emitSizedOp(evID, tnB, 2, 300, lim))
		emitWith(emitSizedOp(evID, tnB, 3, 300, lim))
		wc.offset.Store(int64(2 * time.Hour))
		emitWith(emitSizedOp(evID, tnA, 4, 300, lim))

		// Set clock and D to t0+30m: tenant B (t0) is expired, tenant A (t0+2h) is live.
		wc.offset.Store(int64(30 * time.Minute))
		deletable.Store(int64(ids.EpochMicrosOf(t0.Add(30 * time.Minute))))
		h.j.deletes = nil
		ans, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           h.j.lsn,
			BaseCatalogVersion: ids.CatalogVersion(h.m.CatalogVersion()),
			DomainOps:          []commitrequest.DomainOp{commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge}},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("EventExpire = (%+v, %v)", ans, err)
		}
		adj.Release(ans.Ticket)
		if len(h.j.deletes) != 1 || !h.j.deletes[0].Erase || !slices.Equal(h.j.deletes[0].Ranges, []logentry.StreamPosRange{{Start: 1, End: 3}}) {
			t.Fatalf("pin-immunity StreamDelete = %+v, want 1 Erase [1,3)", h.j.deletes)
		}
		stamps := h.m.StreamDeletedStamps()
		stamped := make(map[ids.StreamPos]time.Duration, len(stamps))
		for _, s := range stamps {
			if d, ok := s.DeletedAt.Get(); ok {
				stamped[s.First] = d
			}
		}
		if _, has := stamped[0]; has {
			t.Fatalf("tenant A live segment 0 was stamped for erasure: %+v", stamps)
		}
		if _, has := stamped[3]; has {
			t.Fatalf("tenant A live segment 3 was stamped for erasure: %+v", stamps)
		}
		for _, deadFirst := range []ids.StreamPos{1, 2} {
			if d, has := stamped[deadFirst]; !has || d != time.Hour {
				t.Fatalf("tenant B dead segment %d stamp = (%v, %v), want (1h, true); all=%+v", deadFirst, d, has, stamps)
			}
		}
	})
}

func TestScatteredMaxRangesCapNoLeak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			evID      ids.ObjectID = 105
			deadPairs              = maxScatteredRanges + 50 // 1050 alternating dead/live pairs in one 65,536 window
		)
		h := newUpkeepHarness(t, 16<<20)
		h.putEventDesc(t, evID, opt.None[ids.DurationMicros]())
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")

		total := deadPairs*2 + 1
		for base := 0; base < total; base += 512 {
			n := min(512, total-base)
			ops := make([]commitrequest.DomainOp, n)
			for i := range n {
				pos := base + i
				tn := tnA
				if pos%2 == 1 {
					tn = tnB
				}
				ops[i] = emitOp(evID, tn, pos, commitrequest.EventLimits{})
			}
			h.mustDomainCommit(t, ops...)
		}

		// Truncate B -> 1050 single-position dead ranges at odd positions 1, 3, ..., 2099.
		h.mustDomainCommit(t, commitrequest.EventTruncate{Event: evID, Tenant: tnB})
		h.j.deletes = nil

		st := h.runner.shards[0]
		h.runner.retirement.begin()
		ran, err := h.runner.shardRetire(t.Context(), st)
		if err != nil || !ran {
			t.Fatalf("step 1 shardRetire = (%v, %v), want (true, nil)", ran, err)
		}
		if len(h.j.deletes) != 1 || !h.j.deletes[0].Erase || len(h.j.deletes[0].Ranges) != maxScatteredRanges {
			t.Fatalf("step 1 StreamDelete = %+v, want 1 Erase with %d ranges", h.j.deletes, maxScatteredRanges)
		}
		dpKey := eventkey.EventDiffPendingKey(evID)
		v1, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		rawDP, found, err := v1.Get(dpKey)
		_ = v1.Close()
		if err != nil || !found {
			t.Fatalf("missing EventDiffPending after capped step 1: found=%v err=%v", found, err)
		}
		wantCursor := ids.StreamPos(maxScatteredRanges*2 + 1) // 2001
		dp, err := eventkey.DecodeEventDiffPending(rawDP)
		if err != nil || dp.Cursor != wantCursor {
			t.Fatalf("EventDiffPending after cap = (%+v, %v), want Cursor=%d", dp, err, wantCursor)
		}

		for range 8 {
			h.runner.retirement.begin()
			ran, err := h.runner.shardRetire(t.Context(), st)
			if err != nil {
				t.Fatalf("shardRetire: %v", err)
			}
			if !ran {
				break
			}
		}
		for i, d := range h.j.deletes {
			if !d.Erase {
				t.Fatalf("delete %d had Erase=false", i)
			}
		}
		vf, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vf.Close() }()
		if _, exists, err := vf.Get(dpKey); err != nil || exists {
			t.Fatalf("EventDiffPending still exists: %v %v", exists, err)
		}
		root, ok, err := vf.StreamRoot(evID)
		if err != nil || !ok {
			t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
		}
		for p := range total {
			wantDel := p%2 == 1
			if root.Deleted.Contains(uint64(p)) != wantDel {
				t.Fatalf("pos %d deleted=%v, want %v", p, root.Deleted.Contains(uint64(p)), wantDel)
			}
		}
	})
}

func TestEventUpkeepWaitPassSleepsForDeletableUpTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 106
		// 12m30s at 25x catch-up yields WaitFor = 30s (< sweepInterval = 1m and != 1s).
		maxAge := ids.DurationMicrosOf(12*time.Minute + 30*time.Second)
		h := newUpkeepHarness(t, 16<<20)
		t0 := ids.EpochMicrosOf(h.clk.WallNow().Time())
		var deletable atomic.Int64
		deletable.Store(int64(t0))
		h.runner.deletableUpTo = func() ids.EpochMicros { return ids.EpochMicros(deletable.Load()) }
		h.runner.waitFor = func(at ids.EpochMicros) time.Duration {
			d := ids.EpochMicros(deletable.Load())
			if at <= d {
				return 0
			}
			return at.Time().Sub(d.Time()) / 25
		}
		h.putEventDesc(t, evID, opt.Some(maxAge))
		tn := keyspace.ForTenant(testTenantType, "t1")
		h.mustDomainCommit(t, emitOp(evID, tn, 1, commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}))

		// Advance wall clock W past oldest + max_age while deletion clock D remains at t0.
		if _, err := h.clk.Advance(20 * time.Minute); err != nil {
			t.Fatal(err)
		}
		var next background.Next
		var err error
		for range 8 {
			next, err = h.runner.transitionStep(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if next != background.Now() {
				break
			}
		}
		wantWait := background.After(30 * time.Second)
		if next != wantWait {
			t.Fatalf("transitionStep with D<W returned %+v, want %+v", next, wantWait)
		}
		v1, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		raw1, found1, err := v1.Get(eventkey.EventShardStatsKey(evID))
		_ = v1.Close()
		if err != nil || !found1 {
			t.Fatalf("missing shard stats while D<W: found=%v err=%v", found1, err)
		}
		st1, err := eventkey.DecodeEventShardStats(raw1)
		if err != nil || st1.Count != 1 {
			t.Fatalf("event expired while D<W: stats=(%+v, %v)", st1, err)
		}

		// Once D catches up to oldest + max_age, transitionStep expires the event.
		deletable.Store(int64(t0.Add(maxAge)))
		h.runner.WakeIfDue(h.runner.shards[0].shard.ID)
		for range 8 {
			next, err = h.runner.transitionStep(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if next != background.Now() {
				break
			}
		}
		v2, err := h.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		raw2, found2, err := v2.Get(eventkey.EventShardStatsKey(evID))
		_ = v2.Close()
		if err != nil || !found2 {
			t.Fatalf("missing shard stats after D catch-up: found=%v err=%v", found2, err)
		}
		st2, err := eventkey.DecodeEventShardStats(raw2)
		if err != nil || st2.Count != 0 {
			t.Fatalf("after D catch-up Count = %d (err=%v), want 0", st2.Count, err)
		}
	})
}
