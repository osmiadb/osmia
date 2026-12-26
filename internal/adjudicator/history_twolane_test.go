package adjudicator

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func TestCommitHistoryTwoLanePendingIsolationAndWatchOnly(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01row"))
	desc := Point([]byte("\x08desc"))
	name := Point([]byte("\x09name"))

	// Unapplied leader append enters pending only: visible to CheckConflict,
	// invisible to CheckWatch.
	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{row})
	if r, idx, ok := h.CheckConflict(0, 0, []Range{row}); !ok || r != Conflict || idx != 0 {
		t.Fatalf("CheckConflict with pending row = (%v, %d, %v), want (Conflict, 0, true)", r, idx, ok)
	}
	if got := h.CheckWatch(0, []Range{row}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch leaked unapplied pending row: got %v, want WatchHistoryClean", got)
	}

	// Applying t1 moves row into conflict and puts extra watchWrites (0x08, 0x09)
	// into watchOnly only.
	h.AddApplied(t1, []Range{row, desc, name})
	if got, want := h.Size(), int64(len(row.Lower)+len(desc.Lower)+len(name.Lower)); got != want {
		t.Fatalf("Size after AddApplied = %d, want %d (no double count)", got, want)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{desc, name}); ok {
		t.Fatalf("CheckConflict aborted on watchOnly catalog keys: reason=%v", r)
	}
	if r, idx, ok := h.CheckConflict(0, 0, []Range{desc, row}); !ok || r != Conflict || idx != 1 {
		t.Fatalf("CheckConflict on [desc, row] = (%v, %d, %v), want (Conflict, 1, true)", r, idx, ok)
	}
	for label, rng := range map[string]Range{"row": row, "desc": desc, "name": name} {
		if got := h.CheckWatch(0, []Range{rng}); got != WatchHistoryChanged {
			t.Errorf("CheckWatch(0, %s) = %v, want WatchHistoryChanged", label, got)
		}
		if got := h.CheckWatch(1, []Range{rng}); got != WatchHistoryClean {
			t.Errorf("CheckWatch(1, %s) = %v, want WatchHistoryClean", label, got)
		}
	}
}

func TestCommitHistoryApplyBeforeRecordPendingAndTermMismatch(t *testing.T) {
	// Matching Ticket (term, lsn): apply runs before RecordPending.
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r1"))
	desc := Point([]byte("\x08d1"))
	t10 := logentry.NewTicket(2, 10)
	h.AddApplied(t10, []Range{row, desc})
	if r, _, ok := h.CheckConflict(0, 0, []Range{row}); ok {
		t.Fatalf("before RecordPending, CheckConflict saw %v, want clean", r)
	}
	h.RecordPending(t10, []Range{row})
	if got, want := h.Size(), int64(len(row.Lower)+len(desc.Lower)); got != want {
		t.Fatalf("Size after apply-first RecordPending = %d, want %d (no double count)", got, want)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{row}); !ok || r != Conflict {
		t.Fatalf("after apply-first RecordPending, CheckConflict(row) = (%v, %v), want Conflict", r, ok)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{desc}); ok {
		t.Fatalf("after apply-first RecordPending, CheckConflict(desc) = %v, want clean", r)
	}
	if got := h.CheckWatch(0, []Range{row}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(row) = %v, want WatchHistoryChanged", got)
	}
	if got := h.CheckWatch(0, []Range{desc}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(desc) = %v, want WatchHistoryChanged", got)
	}
	// Duplicate late RecordPending for the same already-consumed ticket is ignored.
	extra := Point([]byte("\x01extra"))
	h.RecordPending(t10, []Range{extra})
	if _, _, ok := h.CheckConflict(0, 0, []Range{extra}); ok {
		t.Fatal("duplicate RecordPending for consumed ticket entered conflict lane")
	}

	// Apply-first with empty watchWrites still matches appliedTail for the exact Ticket.
	t11 := logentry.NewTicket(2, 11)
	untracked := Point([]byte("synthetic-untracked"))
	h.AddApplied(t11, nil)
	h.RecordPending(t11, []Range{untracked})
	if r, _, ok := h.CheckConflict(0, 10, []Range{untracked}); !ok || r != Conflict {
		t.Fatalf("apply-first with empty watchWrites missed conflict: (%v, %v)", r, ok)
	}

	// Apply-first with a different term at the same LSN drops stale RecordPending.
	h2 := NewCommitHistory(0)
	stale := Point([]byte("\x01stale"))
	winner := Point([]byte("\x08winner"))
	h2.AddApplied(logentry.NewTicket(3, 5), []Range{winner})
	h2.RecordPending(logentry.NewTicket(2, 5), []Range{stale})
	if r, _, ok := h2.CheckConflict(0, 0, []Range{stale}); ok {
		t.Fatalf("different-term apply-first leaked stale write into conflict: %v", r)
	}
	if got := h2.CheckWatch(0, []Range{stale}); got != WatchHistoryClean {
		t.Fatalf("different-term apply-first leaked stale write into watch: %v", got)
	}
	if got := h2.CheckWatch(0, []Range{winner}); got != WatchHistoryChanged {
		t.Fatalf("different-term apply-first dropped winner write from watch: %v", got)
	}

	// Pending-first followed by a different-term AddApplied at the same LSN drops pending.
	h3 := NewCommitHistory(0)
	h3.RecordPending(logentry.NewTicket(2, 7), []Range{stale})
	h3.AddApplied(logentry.NewTicket(3, 7), []Range{winner})
	if r, _, ok := h3.CheckConflict(0, 0, []Range{stale}); ok {
		t.Fatalf("different-term AddApplied kept stale pending write in conflict: %v", r)
	}
	if got := h3.CheckWatch(0, []Range{winner}); got != WatchHistoryChanged {
		t.Fatalf("different-term AddApplied dropped winner write: %v", got)
	}
	if got := h3.Size(); got != int64(len(winner.Lower)) {
		t.Fatalf("different-term AddApplied size = %d, want %d", got, len(winner.Lower))
	}
}

func TestCommitHistoryDropTermPendingAndResetWatchFloor(t *testing.T) {
	h := NewCommitHistory(0)
	applied := Point([]byte("\x01app"))
	desc := Point([]byte("\x08dsc"))
	pend2 := Point([]byte("\x01p2"))
	pend3 := Point([]byte("\x01p3"))

	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{applied})
	h.AddApplied(t1, []Range{applied, desc})
	h.RecordPending(logentry.NewTicket(2, 2), []Range{pend2})
	h.RecordPending(logentry.NewTicket(3, 3), []Range{pend3})

	// DropTermPending(2) drops pend2 while keeping applied, desc, and pend3.
	h.DropTermPending(2)
	if r, _, ok := h.CheckConflict(0, 0, []Range{pend2}); ok {
		t.Fatalf("DropTermPending(2) kept pend2: %v", r)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{applied}); !ok || r != Conflict {
		t.Fatalf("DropTermPending(2) dropped applied conflict write: (%v, %v)", r, ok)
	}
	if got := h.CheckWatch(0, []Range{desc}); got != WatchHistoryChanged {
		t.Fatalf("DropTermPending(2) dropped watchOnly write: %v", got)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{pend3}); !ok || r != Conflict {
		t.Fatalf("DropTermPending(2) dropped term 3 pending write: (%v, %v)", r, ok)
	}

	// Late RecordPending for ended term 2 is ignored.
	late := Point([]byte("\x01late"))
	h.RecordPending(logentry.NewTicket(2, 4), []Range{late})
	if r, _, ok := h.CheckConflict(0, 0, []Range{late}); ok {
		t.Fatalf("late RecordPending after DropTermPending(2) entered pending: %v", r)
	}

	// ResetWatchFloor clears applied lanes, drops stale pending <= lsn, and
	// keeps watchFloor at lsn.
	h.ResetWatchFloor(5)
	if got := h.WatchFloor(); got != 5 {
		t.Fatalf("WatchFloor = %d, want 5", got)
	}
	if got := h.Size(); got != 0 {
		t.Fatalf("Size after ResetWatchFloor(5) = %d, want 0", got)
	}
	if got := h.CheckWatch(4, []Range{applied}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(4) after ResetWatchFloor(5) = %v, want WatchHistoryTrimmed", got)
	}
	if got := h.CheckWatch(5, []Range{applied}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch(5) after ResetWatchFloor(5) = %v, want WatchHistoryClean", got)
	}
}

func TestCommitHistoryPendingSupersedePreservesAppliedConflict(t *testing.T) {
	h := NewCommitHistory(0)
	k := Point([]byte("\x01k"))
	other := Point([]byte("\x01other"))
	t1 := logentry.NewTicket(2, 1)
	t2 := logentry.NewTicket(2, 2)
	t2Failover := logentry.NewTicket(3, 2)

	h.RecordPending(t1, []Range{k})
	h.RecordPending(t2, []Range{k})
	if got, want := h.Size(), int64(2*len(k.Lower)); got != want {
		t.Fatalf("Size with two pending writes to k = %d, want %d (retained bytes counted honestly)", got, want)
	}
	// Applying t1 must move t1's conflict write into conflict even though t2
	// wrote the same range while pending.
	h.AddApplied(t1, []Range{k})
	// Failover replaces t2 with a different-term entry writing other.
	h.AddApplied(t2Failover, []Range{other})
	if r, idx, ok := h.CheckConflict(0, 0, []Range{k}); !ok || r != Conflict || idx != 0 {
		t.Fatalf("CheckConflict(occFloor=0, snap=0, [k]) = (%v, %d, %v), want (Conflict, 0, true)", r, idx, ok)
	}
}

func TestCommitHistoryAppliedTailOverflowFailsClosed(t *testing.T) {
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r"))
	dup := Point([]byte("\x01dup"))
	other := Point([]byte("\x01other"))
	t1 := logentry.NewTicket(2, 1)
	h.AddApplied(t1, []Range{row})
	// Apply appliedTailCap more entries so t1 is evicted from appliedTail.
	for i := range appliedTailCap {
		h.AddApplied(logentry.NewTicket(2, logentry.LSN(i+2)), nil)
	}
	// First RecordPending for in-ring t2 consumes t2; a duplicate RecordPending
	// for the same consumed ticket is ignored without bumping limited.
	t2 := logentry.NewTicket(2, 2)
	h.RecordPending(t2, []Range{row})
	h.RecordPending(t2, []Range{dup})
	if r, _, ok := h.CheckConflict(0, 0, []Range{dup}); ok {
		t.Fatalf("duplicate RecordPending for in-ring consumed ticket aborted: (%v, %v)", r, ok)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{other}); ok {
		t.Fatalf("in-ring consumed ticket bumped conflict.limited: (%v, %v)", r, ok)
	}
	// Late RecordPending for t1 (older than the full ring's oldest LSN) fails closed.
	h.RecordPending(t1, []Range{row})
	if r, _, ok := h.CheckConflict(0, 0, []Range{other}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict after appliedTail overflow = (%v, %v), want (HistoryLimit, true)", r, ok)
	}
}

func TestCommitHistoryResetWatchFloorChecksConflictFloorAndPreservesPendingLimited(t *testing.T) {
	// 1. CheckConflict enforces conflict.floor raised by ResetWatchFloor even
	// when the caller supplies a lower occFloor.
	h := NewCommitHistory(0)
	row := Point([]byte("\x01r"))
	h.ResetWatchFloor(5)
	if r, _, ok := h.CheckConflict(0, 4, []Range{row}); !ok || r != BeforeFloor {
		t.Fatalf("CheckConflict(occFloor=0, snap=4) after ResetWatchFloor(5) = (%v, %v), want (BeforeFloor, true)", r, ok)
	}

	// 2. Pending eviction with conflict.limited > lsn survives ResetWatchFloor(lsn).
	hp := NewCommitHistoryWithBudget(0, 10)
	hp.RecordPending(logentry.NewTicket(2, 5), []Range{Point([]byte("\x0112345"))}) // 6B
	hp.RecordPending(logentry.NewTicket(2, 8), []Range{Point([]byte("\x01abcde"))}) // 6B -> evicts LSN 5, limited=5
	hp.ResetWatchFloor(3)
	if r, _, ok := hp.CheckConflict(3, 4, []Range{row}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(3, 4) with pending limited=5 after ResetWatchFloor(3) = (%v, %v), want (HistoryLimit, true)", r, ok)
	}
	if r, _, ok := hp.CheckConflict(0, 2, []Range{row}); !ok || r != BeforeFloor {
		t.Fatalf("CheckConflict(0, 2) after ResetWatchFloor(3) = (%v, %v), want (BeforeFloor, true)", r, ok)
	}

	// 3. conflict.limited <= lsn is cleared by ResetWatchFloor(lsn).
	hp.ResetWatchFloor(5)
	if r, _, ok := hp.CheckConflict(5, 5, []Range{row}); ok {
		t.Fatalf("CheckConflict(5, 5) after ResetWatchFloor(5) = (%v, %v), want clean", r, ok)
	}
}

func TestCommitHistoryCombinedBudgetAndLaneSpecificLimits(t *testing.T) {
	// 1. Evicting watchOnly bumps watchOnly.limited without causing false
	// HistoryLimit in CheckConflict.
	h := NewCommitHistoryWithBudget(0, 10)
	h.AddApplied(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0812345"))}) // 6B watchOnly
	t2 := logentry.NewTicket(1, 2)
	h.RecordPending(t2, []Range{Point([]byte("\x01abc"))}) // 4B pending -> 10B total
	h.AddApplied(t2, []Range{Point([]byte("\x01abc"))})    // 4B conflict + 6B watchOnly = 10B
	h.AddApplied(logentry.NewTicket(1, 3), []Range{Point([]byte("\x08x"))})
	// Total 12B > 10B: evicts oldest (LSN 1, watchOnly 6B) -> 6B left.
	if got := h.Size(); got != 6 {
		t.Fatalf("Size after watchOnly eviction = %d, want 6", got)
	}
	if got := h.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(0) after watchOnly eviction = %v, want WatchHistoryTrimmed", got)
	}
	if r, _, ok := h.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); ok {
		t.Fatalf("watchOnly eviction caused false CheckConflict abort: %v", r)
	}

	// 2. Evicting conflict bumps both conflict.limited and watchOnly.limited.
	hc := NewCommitHistoryWithBudget(0, 10)
	tc1 := logentry.NewTicket(1, 1)
	hc.RecordPending(tc1, []Range{Point([]byte("\x0112345"))}) // 6B conflict
	hc.AddApplied(tc1, []Range{Point([]byte("\x0112345"))})
	hc.AddApplied(logentry.NewTicket(1, 2), []Range{Point([]byte("\x08abcde"))}) // 6B watchOnly -> evicts LSN 1
	if got := hc.Size(); got != 6 {
		t.Fatalf("Size after conflict eviction = %d, want 6", got)
	}
	if r, _, ok := hc.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after conflict eviction = (%v, %v), want HistoryLimit", r, ok)
	}
	if got := hc.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(0) after conflict eviction = %v, want WatchHistoryTrimmed", got)
	}

	// 3. Evicting pending bumps conflict.limited without trimming watchOnly.
	hp := NewCommitHistoryWithBudget(0, 10)
	hp.RecordPending(logentry.NewTicket(1, 1), []Range{Point([]byte("\x0112345"))}) // 6B pending
	hp.RecordPending(logentry.NewTicket(1, 2), []Range{Point([]byte("\x01abcde"))}) // 6B pending -> evicts LSN 1
	if got := hp.Size(); got != 6 {
		t.Fatalf("Size after pending eviction = %d, want 6", got)
	}
	if r, _, ok := hp.CheckConflict(0, 0, []Range{Point([]byte("\x01zz"))}); !ok || r != HistoryLimit {
		t.Fatalf("CheckConflict(0) after pending eviction = (%v, %v), want HistoryLimit", r, ok)
	}
	if got := hp.CheckWatch(0, []Range{Point([]byte("\x08zz"))}); got != WatchHistoryClean {
		t.Fatalf("pending eviction trimmed CheckWatch: got %v, want WatchHistoryClean", got)
	}

	// 4. Two pending writes to the same range retain both pending entries'
	// bytes in the combined budget until applied into conflict, where
	// supersede collapses the applied size to one range.
	hs := NewCommitHistory(0)
	hot := Point([]byte("\x01hot"))
	s1 := logentry.NewTicket(2, 1)
	s2 := logentry.NewTicket(2, 2)
	hs.RecordPending(s1, []Range{hot})
	hs.RecordPending(s2, []Range{hot})
	if got, want := hs.Size(), int64(2*len(hot.Lower)); got != want {
		t.Fatalf("two pending writes size = %d, want %d", got, want)
	}
	hs.AddApplied(s1, []Range{hot})
	if got, want := hs.Size(), int64(2*len(hot.Lower)); got != want {
		t.Fatalf("size after s1 applied with s2 pending = %d, want %d", got, want)
	}
	if got := hs.CheckWatch(0, []Range{hot}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(0) after s1 applied = %v, want WatchHistoryChanged", got)
	}
	if got := hs.CheckWatch(1, []Range{hot}); got != WatchHistoryClean {
		t.Fatalf("CheckWatch(1) while s2 pending = %v, want WatchHistoryClean", got)
	}
	if r, _, ok := hs.CheckConflict(0, 1, []Range{hot}); !ok || r != Conflict {
		t.Fatalf("CheckConflict(1) while s2 pending = (%v, %v), want Conflict", r, ok)
	}
	hs.AddApplied(s2, []Range{hot})
	if got := hs.Size(); got != int64(len(hot.Lower)) {
		t.Fatalf("size after s2 applied (conflict supersede) = %d, want %d", got, len(hot.Lower))
	}
	if got := hs.CheckWatch(1, []Range{hot}); got != WatchHistoryChanged {
		t.Fatalf("CheckWatch(1) after s2 applied = %v, want WatchHistoryChanged", got)
	}
}

type applyBeforeRecordJournal struct {
	*journal
	onAppend func(logentry.Ticket)
}

func (j *applyBeforeRecordJournal) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	res, err := j.journal.Append(ctx, data)
	if err == nil && j.onAppend != nil {
		switch v := res.(type) {
		case logentry.Accepted:
			j.onAppend(v.Ticket)
		case logentry.Full:
			panic("applyBeforeRecordJournal.Append: unexpected Full")
		default:
			panic(fmt.Sprintf("applyBeforeRecordJournal.Append: unexpected result %T", res))
		}
	}
	return res, err
}

func TestAdjudicatorCommitForcesApplyBeforeRecordPendingAndSharedHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := memlimit.NewBudget(64 << 20)
		shared := NewCommitHistory(0)
		histMem := b.Reservation()
		shared.Reserve(histMem)
		defer histMem.Close()

		base := newJournal(0)
		row := Point([]byte("\x01k"))
		desc := Point([]byte("\x08d"))
		j := &applyBeforeRecordJournal{journal: base}
		a := Start(Config{
			Journal: j,
			Clock:   fixedClock{},
			Memory:  b,
			Term:    1,
			History: shared,
		})
		j.onAppend = func(ticket logentry.Ticket) {
			shared.AddApplied(ticket, []Range{row, desc})
		}

		ans := commit(t, a, Request{
			Snapshot:  0,
			Writes:    []Range{row},
			Mutations: puts("\x01k"),
		})
		if ans.Kind != Committed || ans.LSN != 1 {
			t.Fatalf("commit = %+v, want Committed LSN=1", ans)
		}
		if pos, ok := ans.CommitPos.Get(); !ok || pos.LSN != 1 {
			t.Fatalf("CommitPos = (%+v, %v), want Some(LSN=1)", pos, ok)
		}
		// Shared history survived and StopWaiting must not close histMem.
		reservedBefore := b.Reserved()
		if reservedBefore == 0 {
			t.Fatal("expected non-zero shared history reservation")
		}
		a.StopWaiting()
		if got := b.Reserved(); got != reservedBefore {
			t.Fatalf("StopWaiting released shared history reservation: got %d, want %d", got, reservedBefore)
		}
		if r, _, ok := shared.CheckConflict(0, 0, []Range{row}); !ok || r != Conflict {
			t.Fatalf("after StopWaiting, CheckConflict(row) = (%v, %v), want Conflict", r, ok)
		}
		if r, _, ok := shared.CheckConflict(0, 0, []Range{desc}); ok {
			t.Fatalf("after apply-before-RecordPending, CheckConflict(desc) = %v, want clean", r)
		}
		if got := shared.CheckWatch(0, []Range{desc}); got != WatchHistoryChanged {
			t.Fatalf("CheckWatch(desc) = %v, want WatchHistoryChanged", got)
		}
	})
}

func TestAnswerCommitPosPopulatedOnlyOnEntryCommit(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{
		Journal:       j,
		Clock:         fixedClock{},
		ShardMapEpoch: func() ids.ShardMapEpoch { return 7 },
	})

	// 1. NoWrite Committed -> CommitPos None.
	noWrite := commit(t, a, Request{Snapshot: 0, Reads: points("\x01a")})
	if noWrite.Kind != Committed || noWrite.CommitPos.IsSome() {
		t.Fatalf("NoWrite answer = %+v, want Committed with CommitPos=None", noWrite)
	}

	// 2. Real entry commit -> CommitPos Some with LSN, CatalogVersion, ShardMapEpoch, RefLSN.
	ref := logentry.LSN(42)
	withEntry := commit(t, a, Request{
		Snapshot:       0,
		Writes:         points("\x01a"),
		Mutations:      puts("\x01a"),
		SharedSnapshot: opt.Some(ref),
	})
	pos, ok := withEntry.CommitPos.Get()
	if !ok || pos.LSN != withEntry.LSN || pos.ShardMapEpoch != 7 || pos.RefLSN != opt.Some(ref) {
		t.Fatalf("real commit CommitPos = (%+v, %v), want LSN=%d Epoch=7 RefLSN=42", pos, ok, withEntry.LSN)
	}

	// 3. No-op transitionOnly commit -> CommitPos None.
	set := newTestSet()
	set.backgroundPaused = true
	e := newConsumerEnv(set)
	noopTrans := commit(t, e.a, Request{
		Snapshot:  e.j.last,
		StreamOps: []commitrequest.StreamOp{commitrequest.StreamPromote{Stream: 1}},
	})
	if noopTrans.Kind != Committed || noopTrans.CommitPos.IsSome() {
		t.Fatalf("transitionOnly no-entry answer = %+v, want Committed with CommitPos=None", noopTrans)
	}

	// 4. Held OutboxDeliver -> CommitPos None.
	held := commit(t, e.a, Request{
		Snapshot: e.j.last,
		StreamOps: []commitrequest.StreamOp{commitrequest.OutboxDeliver{
			Group: outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1},
			Name:  opt.Some(testQualifiedIdent("public", "s")),
			Events: []commitrequest.OutboxDeliverEvent{{
				OriginShardID: "shard_1",
				Event:         logentry.StreamEvent{EventID: [16]byte{7, 1}, EmittedAt: ids.EpochMicros(100)},
			}},
		}},
	})
	if held.Kind != Committed || held.CommitPos.IsSome() {
		t.Fatalf("held OutboxDeliver answer = %+v, want Committed with CommitPos=None", held)
	}
}

func TestCommitHistorySizeObserverTracksEveryMutation(t *testing.T) {
	h := NewCommitHistory(0)
	var seen []int64
	checkLast := func(label string, want int64) {
		t.Helper()
		if got := h.Size(); got != want {
			t.Fatalf("%s: Size() = %d, want %d", label, got, want)
		}
		if len(seen) == 0 || seen[len(seen)-1] != want {
			t.Fatalf("%s: observer saw %v, want last=%d", label, seen, want)
		}
	}

	h.SetSizeObserver(func(n int64) { seen = append(seen, n) })
	checkLast("initial", 0)

	row := Point([]byte("\x01row"))    // 4B
	desc := Point([]byte("\x08dsc"))   // 4B
	watch := Point([]byte("\x09name")) // 5B
	pend2 := Point([]byte("\x01p2"))   // 3B
	pend3 := Point([]byte("\x01p34"))  // 4B
	direct := Point([]byte("\x01dir")) // 4B

	// RecordPending -> AddApplied with matching pending plus watchOnly.
	t1 := logentry.NewTicket(2, 1)
	h.RecordPending(t1, []Range{row})
	checkLast("RecordPending(t1)", 4)
	h.AddApplied(t1, []Range{row, desc})
	checkLast("AddApplied(t1+watchOnly)", 8)

	// AddApplied with watchOnly-only foreign entry (no matching pending entry).
	h.AddApplied(logentry.NewTicket(2, 2), []Range{watch})
	checkLast("AddApplied(watchOnly-only)", 13)

	// Duplicate pending write for an existing conflict key doubles size, then
	// AddApplied collapses conflict back to one copy.
	t3 := logentry.NewTicket(2, 3)
	h.RecordPending(t3, []Range{row})
	checkLast("RecordPending(dup row)", 17)
	h.AddApplied(t3, []Range{row})
	checkLast("AddApplied(dup row supersede)", 13)

	// Direct Add updates observer.
	h.Add(4, []Range{direct})
	checkLast("Add(direct)", 17)

	// DropTermPending drops only term 2 pending entries.
	h.RecordPending(logentry.NewTicket(2, 5), []Range{pend2})
	checkLast("RecordPending(term2 pend2)", 20)
	h.RecordPending(logentry.NewTicket(3, 6), []Range{pend3})
	checkLast("RecordPending(term3 pend3)", 24)
	h.DropTermPending(2)
	checkLast("DropTermPending(2)", 21)

	// ResetWatchFloor clears applied lanes while preserving pending above lsn.
	h.ResetWatchFloor(5)
	checkLast("ResetWatchFloor(5)", 4)

	// ResetFloor clears all remaining lanes.
	h.ResetFloor(6)
	checkLast("ResetFloor(6)", 0)

	// Clearing observer stops notifications.
	beforeClear := len(seen)
	h.SetSizeObserver(nil)
	h.Add(7, []Range{direct})
	if len(seen) != beforeClear {
		t.Fatalf("observer fired after SetSizeObserver(nil): %v", seen)
	}

	// Adjudicator with shared History and Metrics keeps Metrics.TxHistorySize
	// synchronized across AddApplied (including watchOnly-only), DropTermPending,
	// and ResetWatchFloor.
	m := &historyMetrics{}
	shared := NewCommitHistory(0)
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Term: 2, History: shared, Metrics: m})
	if m.size != 0 {
		t.Fatalf("initial metric = %d, want 0", m.size)
	}
	ans := commit(t, a, Request{Snapshot: 0, Writes: []Range{row}, Mutations: puts("\x01row")})
	if ans.Kind != Committed || m.size != 4 {
		t.Fatalf("after commit: kind=%v metric=%d, want Committed and 4", ans.Kind, m.size)
	}
	shared.AddApplied(ans.Ticket, []Range{row, desc})
	if got := shared.Size(); got != 8 || m.size != got {
		t.Fatalf("after AddApplied(row+desc): size=%d metric=%d, want 8", got, m.size)
	}
	shared.AddApplied(logentry.NewTicket(2, 2), []Range{watch})
	if got := shared.Size(); got != 13 || m.size != got {
		t.Fatalf("after AddApplied(watchOnly): size=%d metric=%d, want 13", got, m.size)
	}
	shared.RecordPending(logentry.NewTicket(2, 3), []Range{pend2})
	if got := shared.Size(); got != 16 || m.size != got {
		t.Fatalf("after RecordPending(pend2): size=%d metric=%d, want 16", got, m.size)
	}
	shared.DropTermPending(2)
	if got := shared.Size(); got != 13 || m.size != got {
		t.Fatalf("after DropTermPending(2): size=%d metric=%d, want 13", got, m.size)
	}
	shared.ResetWatchFloor(10)
	if got := shared.Size(); got != 0 || m.size != got {
		t.Fatalf("after ResetWatchFloor(10): size=%d metric=%d, want 0", got, m.size)
	}

	// Starting an Adjudicator with shared History and nil Metrics preserves the
	// observer already registered on shared.
	Start(Config{Journal: newJournal(0), Clock: fixedClock{}, Term: 3, History: shared})
	shared.Add(11, []Range{row})
	if m.size != 4 {
		t.Fatalf("shared observer clobbered by nil Metrics: got %d, want 4", m.size)
	}
}
