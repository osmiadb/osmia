package adjudicator

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestDecideConflictOrderAndRebuildReadIndex(t *testing.T) {
	h := NewCommitHistory(0)
	k1 := Point([]byte("\x01row1"))
	k2 := Point([]byte("\x01row2"))
	k3 := Point([]byte("\x01row3"))
	bf := Point([]byte("\x01bf1"))

	h.Add(2, []Range{k1})
	h.Add(4, []Range{k2})
	h.AddBackfill(5, []Range{bf})

	// 1. Reads conflict wins over RebuildReads and RowOriginWrites.
	ans, ok := h.decideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{k3, k1},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 1, Ranges: []Range{k2}},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 1 || ans.LSN != 5 {
		t.Fatalf("Reads precedence = (%+v, %v), want Aborted Conflict Read=1 LSN=5", ans, ok)
	}

	// 2. RebuildReads conflict after L1 returns len(Reads)+j (preserving emptyRange placeholders).
	empty := Range{Lower: []byte{}, Upper: []byte{}}
	ans, ok = h.decideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{k3, empty},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 2, Ranges: []Range{k3, k2}},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 3 || ans.LSN != 5 {
		t.Fatalf("RebuildReads conflict = (%+v, %v), want Aborted Conflict Read=3 LSN=5", ans, ok)
	}

	// 3. RebuildReads checked at L1: write at LSN 4 is invisible when L1 == 4.
	ans, ok = h.decideConflict(0, 5, 3, Request{
		Snapshot:     1,
		Reads:        []Range{k3},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 4, Ranges: []Range{k2}},
	})
	if ok {
		t.Fatalf("RebuildReads at L1=4 conflicted with LSN 4 write: %+v", ans)
	}

	// 4. RebuildReads before occFloor fails with BeforeFloor.
	ans, ok = h.decideConflict(3, 5, 3, Request{
		Snapshot:     4,
		Reads:        []Range{k3},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 2, Ranges: []Range{k3}},
	})
	if !ok || ans.Kind != Aborted || ans.Reason != BeforeFloor || ans.Read != 0 {
		t.Fatalf("RebuildReads before occFloor = (%+v, %v), want BeforeFloor Read=0", ans, ok)
	}

	// 5. Ordinary Reads and RebuildReads and Watch never conflict with BackfillWrites.
	if ans, ok := h.decideConflict(0, 5, 3, Request{
		Snapshot:     1,
		Reads:        []Range{bf},
		RebuildReads: commitrequest.RebuildReads{Snapshot: 1, Ranges: []Range{bf}},
	}); ok {
		t.Fatalf("Reads/RebuildReads conflicted with BackfillWrites: %+v", ans)
	}
	if got := h.CheckWatch(1, []Range{bf}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch saw backfill lane write: %v", got)
	}

	// 6. RowOriginWrites overlapping BackfillWrites after max(S0, L1) returns BuildAgain
	// with Catalog >= max(catalogLSN, appendedLSN).
	ans, ok = h.decideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{bf},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 4},
		RowOriginWrites: []Range{bf},
	})
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 5 {
		t.Fatalf("RowOriginWrites overlap = (%+v, %v), want BuildAgain Catalog=5", ans, ok)
	}

	// 7. Once L1 advances to >= backfill LSN, RowOriginWrites no longer triggers BuildAgain.
	if ans, ok := h.decideConflict(0, 5, 3, Request{
		Snapshot:        1,
		Reads:           []Range{bf},
		RebuildReads:    commitrequest.RebuildReads{Snapshot: 5},
		RowOriginWrites: []Range{bf},
	}); ok {
		t.Fatalf("RowOriginWrites at L1=5 still triggered BuildAgain: %+v", ans)
	}
}

func TestCommitHistoryBackfillPendingLifecycleAndFailClosedEviction(t *testing.T) {
	bf := Point([]byte("\x01bf_row"))
	other := Point([]byte("\x01other"))
	watch := Point([]byte("\x08watch"))

	// Unapplied pending backfill triggers BuildAgain without affecting Reads or Watch.
	h := NewCommitHistory(0)
	t1 := logentry.NewTicket(2, 1)
	h.RecordPendingWithBackfill(t1, nil, []Range{bf})
	if got := h.Size(); got != int64(len(bf.Lower)) {
		t.Fatalf("Size with pendingBackfill = %d, want %d", got, len(bf.Lower))
	}
	if ans, ok := h.decideConflict(0, 1, 0, Request{Snapshot: 0, Reads: []Range{bf}}); ok {
		t.Fatalf("ordinary Reads conflicted with pendingBackfill: %+v", ans)
	}
	if got := h.CheckWatch(0, []Range{bf}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch leaked pendingBackfill: %v", got)
	}
	if ans, ok := h.decideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 1 {
		t.Fatalf("RowOriginWrites vs pendingBackfill = (%+v, %v), want BuildAgain Catalog=1", ans, ok)
	}

	// Exact Ticket match on AddApplied moves pendingBackfill into backfill without superseding watchOnly.
	h.AddApplied(t1, []Range{bf, watch})
	if got, want := h.Size(), int64(2*len(bf.Lower)+len(watch.Lower)); got != want {
		t.Fatalf("Size after AddApplied(bf+watch) = %d, want %d", got, want)
	}
	if got := h.CheckWatch(0, []Range{bf}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch missed bf in watchOnly after AddApplied: %v", got)
	}
	if ans, ok := h.decideConflict(0, 1, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("RowOriginWrites vs applied backfill = (%+v, %v), want BuildAgain", ans, ok)
	}

	// Mismatched term AddApplied drops stale pendingBackfill.
	h2 := NewCommitHistory(0)
	h2.RecordPendingWithBackfill(logentry.NewTicket(2, 5), nil, []Range{bf})
	h2.AddApplied(logentry.NewTicket(3, 5), []Range{other})
	if ans, ok := h2.decideConflict(0, 5, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); ok {
		t.Fatalf("different-term AddApplied kept stale pendingBackfill: %+v", ans)
	}

	// Apply-before-RecordPendingWithBackfill moves directly into backfill when ticket matches.
	h3 := NewCommitHistory(0)
	t10 := logentry.NewTicket(4, 10)
	h3.AddApplied(t10, []Range{bf})
	h3.RecordPendingWithBackfill(t10, nil, []Range{bf})
	if ans, ok := h3.decideConflict(0, 10, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("apply-first RecordPendingWithBackfill missed backfill overlap: (%+v, %v)", ans, ok)
	}
	if got := h3.CheckWatch(0, []Range{bf}); got != WatchHistoryChanged {
		t.Fatalf("apply-first RecordPendingWithBackfill clobbered watchOnly: %v", got)
	}

	// Apply-before-RecordPendingWithBackfill overflow past appliedTailCap fails closed on backfill.limited.
	h4 := NewCommitHistory(0)
	h4.AddApplied(logentry.NewTicket(4, 1), []Range{bf})
	for i := range appliedTailCap + 2 {
		h4.AddApplied(logentry.NewTicket(4, logentry.LSN(i+2)), nil)
	}
	h4.RecordPendingWithBackfill(logentry.NewTicket(4, 1), nil, []Range{bf})
	if ans, ok := h4.decideConflict(0, 100, 0, Request{Snapshot: 0, RowOriginWrites: []Range{other}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 100 {
		t.Fatalf("overflow RecordPendingWithBackfill = (%+v, %v), want fail-closed BuildAgain Catalog=100", ans, ok)
	}

	// DropTermPending clears only ended term's pendingBackfill while preserving applied backfill and newer terms.
	h5 := NewCommitHistory(0)
	var observed int64
	h5.SetSizeObserver(func(n int64) { observed = n })
	h5.AddBackfill(1, []Range{bf})
	h5.RecordPendingWithBackfill(logentry.NewTicket(2, 2), nil, []Range{other})
	h5.RecordPendingWithBackfill(logentry.NewTicket(3, 3), nil, []Range{Point([]byte("\x01keep"))})
	h5.DropTermPending(2)
	if observed != h5.Size() {
		t.Fatalf("observer size %d != Size() %d after DropTermPending", observed, h5.Size())
	}
	if ans, ok := h5.decideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{other}}); ok {
		t.Fatalf("DropTermPending(2) kept term-2 pendingBackfill: %+v", ans)
	}
	if ans, ok := h5.decideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{bf}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("DropTermPending(2) dropped applied backfill: (%+v, %v)", ans, ok)
	}
	if ans, ok := h5.decideConflict(0, 3, 0, Request{Snapshot: 0, RowOriginWrites: []Range{Point([]byte("\x01keep"))}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("DropTermPending(2) dropped term-3 pendingBackfill: (%+v, %v)", ans, ok)
	}

	// ResetWatchFloor clears backfill and pendingBackfill <= lsn while preserving pendingBackfill > lsn.
	h5.ResetWatchFloor(2)
	if ans, ok := h5.decideConflict(0, 3, 0, Request{Snapshot: 2, RowOriginWrites: []Range{Point([]byte("\x01keep"))}}); !ok || ans.Kind != BuildAgain {
		t.Fatalf("ResetWatchFloor(2) dropped pendingBackfill at 3: (%+v, %v)", ans, ok)
	}
	h5.ResetFloor(4)
	if h5.Size() != 0 || observed != 0 {
		t.Fatalf("ResetFloor(4) left size=%d observed=%d, want 0", h5.Size(), observed)
	}

	// Budget eviction of backfill raises backfill.limited (NOT conflict.limited).
	hb := NewCommitHistoryWithBudget(0, int64(len(bf.Lower)))
	hb.AddBackfill(5, []Range{bf})
	hb.AddBackfill(6, []Range{other})
	if ans, ok := hb.decideConflict(0, 6, 0, Request{Snapshot: 1, Reads: []Range{Point([]byte("\x01zz"))}}); ok {
		t.Fatalf("backfill eviction aborted ordinary reader: %+v", ans)
	}
	if ans, ok := hb.decideConflict(0, 6, 0, Request{Snapshot: 4, RowOriginWrites: []Range{Point([]byte("\x01zz"))}}); !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("backfill eviction missed fail-closed BuildAgain at anchor=4: (%+v, %v)", ans, ok)
	}
	if ans, ok := hb.decideConflict(0, 6, 0, Request{Snapshot: 4, RebuildReads: commitrequest.RebuildReads{Snapshot: 5}, RowOriginWrites: []Range{Point([]byte("\x01zz"))}}); ok {
		t.Fatalf("backfill eviction spuriously triggered BuildAgain at anchor=5: %+v", ans)
	}
}

func TestAdjudicatorCommitSupportsRowIDCounterRaise(t *testing.T) {
	j := newJournal(0)
	var stored map[string][]byte
	a := Start(Config{
		Journal: j,
		Clock:   fixedClock{},
		ReadChunk: func(_ context.Context, key []byte, _ logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
			if v, ok := stored[string(key)]; ok {
				return opt.Some(v), j.last, nil
			}
			return opt.None[[]byte](), j.last, nil
		},
	})
	ctrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(99), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	m := RowIDCounterMark(ctrKey)
	ans := commit(t, a, Request{
		Snapshot:      0,
		Marks:         []Mark{m},
		CounterRaises: []commitrequest.CounterRaise{{Key: ctrKey, Limit: ^uint64(0), Floor: 7}},
	})
	if ans.Kind != Committed {
		t.Fatalf("commit RowIdCounter raise = %+v, want Committed", ans)
	}
	next, err := a.TakeRowID(t.Context(), ctrKey, ans.LSN, func(logentry.LSN) (uint64, logentry.LSN, error) {
		return 0, ans.LSN, nil
	})
	if err != nil || next != 8 {
		t.Fatalf("TakeRowID after raise(7) = (%d, %v), want (8, nil)", next, err)
	}
}

func TestDecideConflictChecksOccFloorAndBackfillFloor(t *testing.T) {
	origin := []Range{Point([]byte("\x01row1"))}
	req := Request{Snapshot: 2, RowOriginWrites: origin}

	// occFloor > anchor forces BuildAgain with Catalog >= occFloor.
	hOcc := NewCommitHistory(0)
	ans, ok := hOcc.decideConflict(6, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("occFloor=6 anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// ResetWatchFloor(6) advances backfill.floor and clears backfill.limited.
	hWatch := NewCommitHistoryWithBudget(0, 1)
	hWatch.AddBackfill(4, origin)
	hWatch.ResetWatchFloor(6)
	ans, ok = hWatch.decideConflict(0, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("ResetWatchFloor(6) anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// ResetFloor(6) advances backfill.floor and zeroes backfill.limited.
	hFloor := NewCommitHistory(0)
	hFloor.ResetFloor(6)
	ans, ok = hFloor.decideConflict(0, 3, 1, req)
	if !ok || ans.Kind != BuildAgain || ans.Catalog != 6 {
		t.Fatalf("ResetFloor(6) anchor=2 = (%+v, %v), want BuildAgain Catalog=6", ans, ok)
	}

	// Anchor at or above floor does not trigger BuildAgain.
	if ans, ok := hFloor.decideConflict(0, 3, 1, Request{Snapshot: 6, RowOriginWrites: origin}); ok {
		t.Fatalf("ResetFloor(6) anchor=6 unexpectedly returned (%+v, %v)", ans, ok)
	}
}
