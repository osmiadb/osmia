package adjudicator

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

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
		shared := commithistory.NewCommitHistory(0)
		histMem := b.Account(memlimit.CommitHistory)
		shared.Reserve(histMem)
		defer histMem.Close()

		base := newJournal(0)
		row := Point([]byte("\x01k"))
		desc := Point([]byte("\x08d"))
		j := &applyBeforeRecordJournal{journal: base}
		a := Start(Config{
			Journal:       j,
			Clock:         fixedClock{},
			Memory:        b,
			Term:          1,
			History:       shared,
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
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
		if got := shared.CheckWatch(0, []Range{desc}); got != commithistory.WatchHistoryChanged {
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
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) },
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

func TestAdjudicatorSharedHistorySizeObserverTracksEveryMutation(t *testing.T) {
	row := Point([]byte("\x01row"))
	desc := Point([]byte("\x08dsc"))
	watch := Point([]byte("\x09name"))
	pend2 := Point([]byte("\x01p2"))

	// Adjudicator with shared History and Metrics keeps Metrics.TxHistorySize
	// synchronized across AddApplied (including watchOnly-only), DropTermPending,
	// and ResetWatchFloor.
	m := &historyMetrics{}
	shared := commithistory.NewCommitHistory(0)
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, Term: 2, History: shared, Metrics: m, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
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
	Start(Config{Journal: newJournal(0), Clock: fixedClock{}, Term: 3, History: shared, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	shared.Add(11, []Range{row})
	if m.size != 4 {
		t.Fatalf("shared observer clobbered by nil Metrics: got %d, want 4", m.size)
	}
}
