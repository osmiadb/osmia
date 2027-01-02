package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
)

type fakeEventExt struct {
	checkFn  func(ops []commitrequest.DomainOp, hasMutations, catalogChange bool) error
	wantsFn  func(loads *kvstage.Loads, ops []commitrequest.DomainOp)
	decideFn func(stage *kvstage.Stage, dctx kvstage.DecisionContext, ops []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision]
}

func (f *fakeEventExt) Kind() commitrequest.DomainKind { return commitrequest.DomainEvent }

func (f *fakeEventExt) Check(ops []commitrequest.DomainOp, hasMutations, catalogChange bool) error {
	if f.checkFn != nil {
		return f.checkFn(ops, hasMutations, catalogChange)
	}
	return nil
}

func (f *fakeEventExt) InitialWants(loads *kvstage.Loads, ops []commitrequest.DomainOp) {
	if f.wantsFn != nil {
		f.wantsFn(loads, ops)
	}
}

func (f *fakeEventExt) Decide(stage *kvstage.Stage, dctx kvstage.DecisionContext, ops []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
	return f.decideFn(stage, dctx, ops)
}

func newExtEnv(ext kvstage.DomainExtension, isFull func() bool) (*streamEnv, *fakeMetrics) {
	j := newJournal(0)
	cs := newChunkStore(j)
	clk := &streamClock{now: t0}
	fm := &fakeMetrics{}
	e := &streamEnv{j: j, cs: cs, clk: clk}
	e.a = Start(Config{
		Journal:       j,
		Clock:         clk,
		ReadChunk:     cs.read,
		ReadState:     cs.readState,
		Extensions:    []kvstage.DomainExtension{ext},
		Metrics:       fm,
		IsDiskFull:    isFull,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	return e, fm
}

type fakeMetrics struct {
	noMetrics
	emitted []struct {
		id ids.ObjectID
		n  uint64
	}
}

func (m *fakeMetrics) StreamEmitted(id ids.ObjectID, n uint64) {
	m.emitted = append(m.emitted, struct {
		id ids.ObjectID
		n  uint64
	}{id: id, n: n})
}

func TestDomainExtensionCacheAndConflictAndWALEntry(t *testing.T) {
	const evID ids.ObjectID = 77
	tn := keyspace.NoTenant()
	ptKey, err := eventkey.EventTenantStatsKey(evID, tn)
	if err != nil {
		t.Fatal(err)
	}
	conflictKey, err := eventkey.EventBySeqKey(evID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	winSpan, err := eventkey.EventBySeqSpan(evID, tn)
	if err != nil {
		t.Fatal(err)
	}
	evictSpan := eventkey.EventShardAgeSpan(evID)
	evictKey := eventkey.EventShardAgeKey(evID, 1, 1)

	ext := &fakeEventExt{
		decideFn: func(stage *kvstage.Stage, dctx kvstage.DecisionContext, ops []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
			w := kvcache.NewWindow(winSpan)
			w.Insert(conflictKey, []byte("seq1"))
			return kvstage.Ready(kvstage.DomainDecision{
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: ptKey, Value: []byte("stats-v1")},
					logentry.TablePut{Key: conflictKey, Value: []byte("seq1")},
				},
				CachePoints:    []kvcache.Point{{Key: ptKey, Value: opt.Some([]byte("stats-v1"))}},
				CacheWindows:   []*kvcache.Window{w},
				CacheRanges:    []commitrequest.Range{{Lower: evictSpan.Start, Upper: evictSpan.End}},
				ConflictWrites: []commitrequest.Range{commitrequest.Point(conflictKey)},
				AssignedEmits:  []commitrequest.AssignedEmit{{EventID: [16]byte{1}, Seq: 1, EmittedAt: dctx.At, VisibleAt: dctx.At}},
				Emitted:        []kvstage.EmittedCount{{ObjectID: evID, Count: 1}},
			})
		},
	}
	e, fm := newExtEnv(ext, nil)
	// Seed an item in evictSpan so CacheRanges invalidation is directly observable,
	// and preload winSpan as a known empty window so CacheWindows delta replay
	// keeps the window known instead of recording an unknown invalidation marker.
	e.a.streams.cache.PutPoint(evictKey, []byte("stale-age"), 0)
	warm := kvstage.NewLoads()
	warm.WantWindowFill(winSpan, 1, kvstage.DefaultWindow)
	if err := e.a.streams.cache.Preload(t.Context(), warm, e.cs.readState); err != nil {
		t.Fatalf("warm winSpan preload: %v", err)
	}
	if !e.a.streams.cache.HasPoint(evictKey) {
		t.Fatal("expected evictKey to be cached before commit")
	}

	req := commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
	}
	if req.NoWrite() {
		t.Fatal("DomainOps-only Request.NoWrite() = true, want false")
	}
	ans, err := e.a.Commit(t.Context(), req)
	if err != nil || ans.Kind != commitrequest.Committed || ans.LSN == 0 {
		t.Fatalf("DomainOps Commit = (%+v, %v), want Committed with LSN > 0", ans, err)
	}
	e.a.Release(ans.Ticket)
	if got := e.j.count(); got != 1 {
		t.Fatalf("journal entries = %d, want 1", got)
	}
	if len(fm.emitted) != 1 || fm.emitted[0].id != evID || fm.emitted[0].n != 1 {
		t.Fatalf("emitted metrics = %+v, want [{%d 1}]", fm.emitted, evID)
	}

	// CacheRanges evicted evictKey.
	if e.a.streams.cache.HasPoint(evictKey) {
		t.Fatal("CacheRanges did not evict evictKey from kvstage.Cache")
	}

	// Subsequent Point and Window reads hit cache directly (0 readState calls).
	loads := kvstage.NewLoads()
	loads.WantPoint(ptKey)
	loads.WantWindowFill(winSpan, 1, kvstage.DefaultWindow)
	viewsBefore := e.cs.viewCount()
	if err := e.a.streams.cache.Preload(t.Context(), loads, e.cs.readState); err != nil {
		t.Fatalf("cache preload after DomainDecision: %v", err)
	}
	if got := e.cs.viewCount() - viewsBefore; got != 0 {
		t.Fatalf("Preload after DomainDecision made %d readState calls, want 0 (CachePoints/CacheWindows hit)", got)
	}
	st := e.a.streams.cache.NewStage(loads)
	pv, _, ok := st.Point(ptKey).Unwrap()
	if !ok {
		t.Fatal("Point(ptKey) missed cache")
	}
	if got, has := pv.Get(); !has || !bytes.Equal(got, []byte("stats-v1")) {
		t.Fatalf("Point(ptKey) = (%q, %v), want (stats-v1, true)", got, has)
	}
	w := kvcache.NewWindow(winSpan)
	fv, _, ok := st.First(w).Unwrap()
	if !ok {
		t.Fatal("First(winSpan) missed cache after CacheWindows replay")
	}
	if fkv, has := fv.Get(); !has || !bytes.Equal(fkv.Key, conflictKey) || !bytes.Equal(fkv.Value, []byte("seq1")) {
		t.Fatalf("First(winSpan) = (%+v, %v), want (%x, seq1, true)", fkv, has, conflictKey)
	}

	// An overlapping snapshot reader at LSN 0 must abort with Conflict.
	conflictAns, err := e.a.Commit(t.Context(), commitrequest.Request{
		Snapshot: 0,
		Reads:    []commitrequest.Range{commitrequest.Point(conflictKey)},
	})
	if err != nil || conflictAns.Kind != commitrequest.Aborted || conflictAns.Reason != commitrequest.Conflict {
		t.Fatalf("overlapping reader = (%+v, %v), want Aborted(Conflict)", conflictAns, err)
	}
}

func TestDomainExtensionTransitionOnlyNoOpPreservesSchedule(t *testing.T) {
	wantDue := commitrequest.NextDue{DeleteDate: opt.Some(ids.EpochMicros(55555))}
	ext := &fakeEventExt{
		decideFn: func(*kvstage.Stage, kvstage.DecisionContext, []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
			return kvstage.Ready(kvstage.DomainDecision{
				More:    true,
				NextDue: wantDue,
			})
		},
	}
	e, _ := newExtEnv(ext, nil)
	ans, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventExpire{Event: 10, MaxAgeMicros: 1_000_000}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("EventExpire Commit = (%+v, %v), want Committed", ans, err)
	}
	if got := e.j.count(); got != 0 {
		t.Fatalf("no-op EventExpire appended %d WAL entries, want 0", got)
	}
	if !ans.More || ans.NextDue != wantDue {
		t.Fatalf("no-op EventExpire schedule = (More=%v, NextDue=%+v), want (true, %+v)", ans.More, ans.NextDue, wantDue)
	}
}

func TestDomainExtensionEmitCompletionAndEmitOrder(t *testing.T) {
	const evID ids.ObjectID = 77
	ext := &fakeEventExt{
		decideFn: func(_ *kvstage.Stage, dctx kvstage.DecisionContext, ops []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
			emits := make([]commitrequest.AssignedEmit, len(ops))
			for i := range ops {
				emits[i] = commitrequest.AssignedEmit{EventID: [16]byte{byte(0xE0 + i)}, Seq: ids.StreamSeq(i + 1), EmittedAt: dctx.At, VisibleAt: dctx.At}
			}
			return kvstage.Ready(kvstage.DomainDecision{
				AssignedEmits: emits,
				Emitted:       []kvstage.EmittedCount{{ObjectID: evID, Count: uint64(len(ops))}},
			})
		},
	}
	e, _ := newExtEnv(ext, nil)

	// (a) DomainOps-only with CompleteEmitResults.
	var gotIDs [][16]byte
	ans, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(_ context.Context, ae commitrequest.AssignedEmits) error {
			for _, em := range ae.Emits {
				gotIDs = append(gotIDs, em.EventID)
			}
			return nil
		})),
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("CompleteEmitResults Commit = (%+v, %v), want Committed", ans, err)
	}
	e.a.Release(ans.Ticket)
	if len(gotIDs) != 1 || gotIDs[0] != [16]byte{0xE0} {
		t.Fatalf("CompleteEmitResults got IDs %x, want [e0]", gotIDs)
	}

	// (b) DomainOps-only with CompleteEmitRecord.
	idemSpan, err := keyspace.IdempotencyKeySpan(keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	recKey := append(idemSpan.Start, 1)
	recMark := commitrequest.Mark{Key: recKey, Value: commitrequest.MarkCommitPos, Prefix: []byte{0x05}}
	ans2, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark, func(_ context.Context, ae commitrequest.AssignedEmits) ([]byte, error) {
			if len(ae.Emits) != 1 {
				return nil, errors.New("expected 1 emit")
			}
			return []byte("suffix"), nil
		})),
	})
	if err != nil || ans2.Kind != commitrequest.Committed {
		t.Fatalf("CompleteEmitRecord Commit = (%+v, %v), want Committed", ans2, err)
	}
	e.a.Release(ans2.Ticket)

	// (c) Zipping legacy + domain emits via EmitOrder.
	legacyOp := e.emit(1, "", 16, commitrequest.StreamLimits{})
	ans3, err := e.a.Commit(t.Context(), commitrequest.Request{
		StreamOps: []commitrequest.StreamOp{legacyOp},
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
		EmitOrder: []commitrequest.DomainKind{commitrequest.DomainEvent, commitrequest.DomainLegacyStream},
	})
	if err != nil || ans3.Kind != commitrequest.Committed || len(ans3.Emits) != 2 {
		t.Fatalf("EmitOrder zip Commit = (%+v, %v), want Committed with 2 emits", ans3, err)
	}
	e.a.Release(ans3.Ticket)
	if ans3.Emits[0].EventID != [16]byte{0xE0} || ans3.Emits[1].EventID != legacyOp.Event.EventID {
		t.Fatalf("EmitOrder zip order = [%x, %x], want [%x, %x]", ans3.Emits[0].EventID, ans3.Emits[1].EventID, [16]byte{0xE0}, legacyOp.Event.EventID)
	}

	// (d) Mismatched EmitOrder fails with INTERNAL before WAL append.
	before := e.j.count()
	_, err = e.a.Commit(t.Context(), commitrequest.Request{
		StreamOps: []commitrequest.StreamOp{e.emit(1, "", 16, commitrequest.StreamLimits{})},
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
		EmitOrder: []commitrequest.DomainKind{commitrequest.DomainEvent},
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
		t.Fatalf("mismatched EmitOrder err = %v, want INTERNAL", err)
	}
	if e.j.count() != before {
		t.Fatalf("mismatched EmitOrder appended WAL entry: %d -> %d", before, e.j.count())
	}

	// (e) Mixing legacy and domain emits with empty EmitOrder fails with INTERNAL before WAL append.
	_, err = e.a.Commit(t.Context(), commitrequest.Request{
		StreamOps: []commitrequest.StreamOp{e.emit(1, "", 16, commitrequest.StreamLimits{})},
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: evID}},
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.Internal {
		t.Fatalf("mixed emits without EmitOrder err = %v, want INTERNAL", err)
	}
	if e.j.count() != before {
		t.Fatalf("mixed emits without EmitOrder appended WAL entry: %d -> %d", before, e.j.count())
	}
}

func TestDomainExtensionGatesAndFailClosedTypeChecks(t *testing.T) {
	ext := &fakeEventExt{
		decideFn: func(*kvstage.Stage, kvstage.DecisionContext, []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
			return kvstage.Ready(kvstage.DomainDecision{})
		},
	}
	full := false
	e, _ := newExtEnv(ext, func() bool { return full })

	// Mixing RunsAlone StreamOp with DomainOps is rejected.
	if _, err := e.a.Commit(t.Context(), commitrequest.Request{
		StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerDeliver{Stream: 1, Consumer: 2, Max: 1}},
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: 77}},
	}); err == nil {
		t.Fatal("expected mixing RunsAlone StreamOp with DomainOps to fail")
	}

	// Typed-nil pointer receiver on value-receiver DomainOp fails closed.
	var typedNil *commitrequest.EventEmit
	if _, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{typedNil},
	}); err == nil {
		t.Fatal("expected typed-nil *commitrequest.EventEmit to fail closed")
	}

	// Raw 0x2f mutation alongside DomainOps without CatalogChange is rejected.
	rawMetaKey := eventkey.EventShardStatsKey(77)
	if _, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: 77}},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: rawMetaKey, Value: []byte("x")}},
	}); err == nil {
		t.Fatal("expected raw 0x2f mutation with DomainOps to fail")
	}

	// Raw 0x2e TablePut and CommitFill alongside DomainOps without CatalogChange are rejected.
	rawEntryKey, err := eventkey.EventBySeqKey(77, keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: 77}},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: rawEntryKey, Value: []byte("x")}},
	}); err == nil {
		t.Fatal("expected raw 0x2e TablePut with DomainOps to fail")
	}
	tmpl, err := commitrequest.NewValueTemplate(make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps:   []commitrequest.DomainOp{commitrequest.EventEmit{Event: 77}},
		CommitFills: []commitrequest.CommitFill{{Key: rawEntryKey, Template: tmpl}},
	}); err == nil {
		t.Fatal("expected raw 0x2e CommitFill with DomainOps to fail")
	}

	// DROP EVENT TableDeleteRange must invalidate cached 0x2e and 0x2f items.
	entrySpan := eventkey.EventEntryGroupSpan(77)
	metaSpan := eventkey.EventMetaGroupSpan(77)
	e.a.streams.cache.PutPoint(rawEntryKey, []byte("cached-entry"), 0)
	e.a.streams.cache.PutPoint(rawMetaKey, []byte("cached-meta"), 0)
	if !e.a.streams.cache.HasPoint(rawEntryKey) || !e.a.streams.cache.HasPoint(rawMetaKey) {
		t.Fatal("expected 0x2e and 0x2f items to be cached before DROP EVENT")
	}
	dropAns, err := e.a.Commit(t.Context(), commitrequest.Request{
		Mutations: []logentry.Mutation{
			logentry.TableDeleteRange{Lower: entrySpan.Start, Upper: entrySpan.End},
			logentry.TableDeleteRange{Lower: metaSpan.Start, Upper: metaSpan.End},
		},
	})
	if err != nil || dropAns.Kind != commitrequest.Committed {
		t.Fatalf("DROP EVENT range delete = (%+v, %v), want Committed", dropAns, err)
	}
	e.a.Release(dropAns.Ticket)
	if e.a.streams.cache.HasPoint(rawEntryKey) {
		t.Fatal("DROP EVENT TableDeleteRange did not evict cached 0x2e item")
	}
	if e.a.streams.cache.HasPoint(rawMetaKey) {
		t.Fatal("DROP EVENT TableDeleteRange did not evict cached 0x2f item")
	}

	// DiskFullPolicy defaults reject EventEmit and admit EventTruncate/EventPurgeTenant/EventExpire.
	full = true
	_, err = e.a.Commit(t.Context(), commitrequest.Request{
		DomainOps: []commitrequest.DomainOp{commitrequest.EventEmit{Event: 77}},
	})
	if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.DiskFull {
		t.Fatalf("DISK_FULL EventEmit err = %v, want DISK_FULL", err)
	}
	for _, op := range []commitrequest.DomainOp{
		commitrequest.EventTruncate{Event: 77},
		commitrequest.EventPurgeTenant{Event: 77, TenantTypeID: testTenantType, Tenant: "t1"},
		commitrequest.EventExpire{Event: 77, MaxAgeMicros: 1_000_000},
	} {
		ans, err := e.a.Commit(t.Context(), commitrequest.Request{DomainOps: []commitrequest.DomainOp{op}})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("DISK_FULL %T = (%+v, %v), want Committed", op, ans, err)
		}
		if !ans.Ticket.IsZero() {
			e.a.Release(ans.Ticket)
		}
	}
}
