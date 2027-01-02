package adjudicator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// adjustableClock moves only the wall clock via set; its monotonic reading
// stays at zero.
type adjustableClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *adjustableClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *adjustableClock) MonoNow() clock.Mono {
	return clock.MonoFromElapsed(0)
}

func (c *adjustableClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func TestLeaderClockReserveClosedTimeStrictlyAdvances(t *testing.T) {
	base := &adjustableClock{now: t0}
	lc := NewLeaderClock(base, opt.None[ids.Stamp]())
	closed := lc.ReserveClosedTime()
	if closed != ids.StampOf(t0) {
		t.Fatalf("ReserveClosedTime() = %d, want %d", closed, ids.StampOf(t0))
	}
	base.set(t0.Add(-time.Hour))
	if got := lc.StampNow(); got != closed.Next() {
		t.Fatalf("StampNow() after ReserveClosedTime and backward clock = %d, want %d", got, closed.Next())
	}
	if got := lc.Now(); got != ids.EpochMicrosOf(t0.Add(-time.Hour)) {
		t.Fatalf("Now() after backward clock = %d, want %d", got, ids.EpochMicrosOf(t0.Add(-time.Hour)))
	}
	if got, _ := lc.Next(opt.Some(closed)); got <= closed {
		t.Fatalf("Next(closed) = %d, want > %d", got, closed)
	}
	closed2 := lc.ReserveClosedTime()
	if closed2 <= closed {
		t.Fatalf("second ReserveClosedTime() = %d, want > %d", closed2, closed)
	}
	if got := lc.StampNow(); got != closed2.Next() {
		t.Fatalf("StampNow() after second ReserveClosedTime = %d, want %d", got, closed2.Next())
	}
}

type closeTimeJournal struct {
	mu        sync.Mutex
	last      logentry.LSN
	entries   []logentry.Entry
	committed logentry.LSN
	waiting   []func()
	holdWait  bool
}

func newCloseTimeJournal() *closeTimeJournal {
	return &closeTimeJournal{}
}

func (j *closeTimeJournal) Append(_ context.Context, data []byte) (logentry.Appended, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.last++
	e, err := logentry.DecodeEntry(j.last, data)
	if err != nil {
		return nil, err
	}
	j.entries = append(j.entries, e)
	if !j.holdWait {
		j.committed = j.last
	}
	return logentry.Accepted{Ticket: logentry.NewTicket(1, j.last)}, nil
}

func (j *closeTimeJournal) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	j.mu.Lock()
	if ticket.LSN() <= j.committed {
		j.mu.Unlock()
		return nil
	}
	woken := make(chan struct{})
	wake := sync.OnceFunc(func() { close(woken) })
	j.waiting = append(j.waiting, wake)
	j.mu.Unlock()
	defer context.AfterFunc(ctx, wake)()
	<-woken
	return ctx.Err()
}

func (j *closeTimeJournal) releaseAll() {
	j.mu.Lock()
	j.holdWait = false
	j.committed = j.last
	for _, wake := range j.waiting {
		wake()
	}
	j.waiting = nil
	j.mu.Unlock()
}

func (j *closeTimeJournal) entryAt(lsn logentry.LSN) logentry.Entry {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.entries[lsn-1]
}

func (j *closeTimeJournal) isCommitted(lsn logentry.LSN) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return lsn <= j.committed
}

func TestCloseTimeWaitsForInFlightDecideAndWALCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newCloseTimeJournal()
		j.holdWait = true
		clk := &adjustableClock{now: t0}
		a := Start(Config{Journal: j, Clock: clk, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) }})
		enteredFill := make(chan struct{})
		releaseFill := make(chan struct{})
		a.beforeFill = func() {
			close(enteredFill)
			<-releaseFill
		}

		commit1Done := make(chan commitrequest.Answer, 1)
		commit1Err := make(chan error, 1)
		go func() {
			ans, err := a.Commit(t.Context(), write(0, "a"))
			commit1Err <- err
			commit1Done <- ans
		}()
		<-enteredFill

		// Commit 1 already sampled T_0 = t0 inside decide and holds a.serial.
		// Start CloseTime now: it reserves closed >= T_0 and must block until
		// Commit 1 appends AND its entry is durably committed in WAL.
		closeDone := make(chan ids.Stamp, 1)
		closeErr := make(chan error, 1)
		go func() {
			closed, err := a.CloseTime(t.Context())
			closeErr <- err
			closeDone <- closed
		}()
		synctest.Wait()
		if len(closeDone) != 0 {
			t.Fatal("CloseTime returned while in-flight decide still held serial")
		}

		close(releaseFill)
		synctest.Wait()
		if j.isCommitted(1) {
			t.Fatal("test setup error: entry 1 committed before releaseAll")
		}
		if len(closeDone) != 0 {
			t.Fatal("CloseTime returned before in-flight entry 1 committed in WAL")
		}
		e1 := j.entryAt(1)

		j.releaseAll()
		if err := <-closeErr; err != nil {
			t.Fatalf("CloseTime: %v", err)
		}
		closed := <-closeDone
		if err := <-commit1Err; err != nil {
			t.Fatalf("commit 1: %v", err)
		}
		ans1 := <-commit1Done
		a.Release(ans1.Ticket)
		if !j.isCommitted(1) {
			t.Fatal("entry 1 is not committed after CloseTime returned")
		}
		if e1.LeaderTime > closed {
			t.Fatalf("in-flight entry 1 stamp %v > closed %v", e1.LeaderTime, closed)
		}

		// Subsequent commit must receive Entry.LeaderTime strictly after closed.
		a.beforeFill = nil
		ans2 := commit(t, a, write(1, "b"))
		e2 := j.entryAt(ans2.LSN)
		if e2.LeaderTime <= closed {
			t.Fatalf("subsequent entry stamp %v <= closed %v", e2.LeaderTime, closed)
		}
	})
}

func TestCloseTimeOnEndedTermReturnsLeaderUnavailable(t *testing.T) {
	t.Run("zero_appends", func(t *testing.T) {
		j := newCloseTimeJournal()
		a := Start(Config{Journal: j, Clock: &adjustableClock{now: t0}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) }})
		a.StopWaiting()
		_, err := a.CloseTime(t.Context())
		wantReason(t, "CloseTime after StopWaiting with zero appends", err, reasons.LeaderUnavailable)
	})

	t.Run("one_append", func(t *testing.T) {
		j := newCloseTimeJournal()
		a := Start(Config{Journal: j, Clock: &adjustableClock{now: t0}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) }})
		ans := commit(t, a, write(0, "a"))
		a.Release(ans.Ticket)
		a.StopWaiting()
		_, err := a.CloseTime(t.Context())
		wantReason(t, "CloseTime after StopWaiting with one append", err, reasons.LeaderUnavailable)
	})
}

// TestCloseTimeAtStopWaitsForTheJournalAfterStopWaiting closes the time after
// the limit of the stop passed, while the Journal still writes an entry.
func TestCloseTimeAtStopWaitsForTheJournalAfterStopWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newCloseTimeJournal()
		j.holdWait = true
		clk := &adjustableClock{now: t0}
		a := Start(Config{Journal: j, Clock: clk, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) }})
		a.StopWaiting()
		ans, err := a.Commit(t.Context(), write(0, "a"))
		if err != nil || ans.Kind != commitrequest.Unknown {
			t.Fatalf("the commit after the limit of the stop = %+v, %v, want Unknown", ans, err)
		}
		clk.set(t0.Add(time.Second))
		closed := make(chan ids.Stamp, 1)
		go func() {
			at, date, err := a.CloseTimeAtStop(t.Context())
			if err != nil {
				t.Error(err)
			}
			if date != ids.EpochMicrosOf(t0.Add(time.Second)) {
				t.Errorf("CloseTimeAtStop date = %v, want %v", date, ids.EpochMicrosOf(t0.Add(time.Second)))
			}
			closed <- at
		}()
		synctest.Wait()
		if len(closed) != 0 {
			t.Error("CloseTimeAtStop returned before the Journal committed the entry")
		}
		j.releaseAll()
		if at := <-closed; at != ids.StampOf(t0.Add(time.Second)) {
			t.Errorf("CloseTimeAtStop = %v, want %v", at, ids.StampOf(t0.Add(time.Second)))
		}
	})
}

func TestMarkCommitPosAndEmitCompletionAfterPromoteDueAndDataShardStamping(t *testing.T) {
	e := newStreamEnv(0)
	e.a = Start(Config{
		Journal:         e.j,
		Clock:           e.clk,
		ReadChunk:       e.cs.read,
		ReadState:       e.cs.readState,
		CatalogVersion:  11,
		ExternalCatalog: true,
		ShardMapEpoch:   func() ids.ShardMapEpoch { return 7 },
		DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
	lim := commitrequest.StreamLimits{}
	const sid logentry.StreamID = 42
	// Schedule an event visible at t0 + 10s.
	schedEmit := at(e.emit(sid, "", 16, lim), t0.Add(10*time.Second).UnixMicro(), 1)
	ansSched := commit(t, e.a, Request{BaseCatalogVersion: 11, StreamOps: []commitrequest.StreamOp{schedEmit}})
	if ansSched.Kind != Committed || ansSched.LSN != 1 {
		t.Fatalf("schedule emit = %+v, want Committed LSN 1", ansSched)
	}
	e1 := e.j.entry(t, 1)
	if e1.CatalogVersion != 11 || e1.ShardMapEpoch != 7 || e1.RefLSN.IsSome() {
		t.Fatalf("entry 1 metadata = (cat=%d epoch=%d ref=%+v), want (11, 7, None)", e1.CatalogVersion, e1.ShardMapEpoch, e1.RefLSN)
	}

	// Advance clock past visible_at so promoteDue appends entry 2 before entry 3.
	e.clk.now = t0.Add(20 * time.Second)
	mark := commitrequest.Mark{
		Key:    []byte("idem-pos"),
		Prefix: []byte{0x61, 0xaa},
		Value:  commitrequest.MarkCommitPos,
		Plus:   []uint64{uint64(time.Minute)},
		Suffix: []byte("resp"),
	}
	var finPos commitrequest.CommitPos
	req := Request{
		Snapshot:           1,
		BaseCatalogVersion: 11,
		SharedSnapshot:     opt.Some(logentry.LSN(5)),
		Marks:              []commitrequest.Mark{mark},
		StreamOps:          []commitrequest.StreamOp{e.emit(sid, "", 16, lim)},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(_ context.Context, ae commitrequest.AssignedEmits) error {
			finPos = ae.CommitPos
			return nil
		})),
	}
	ans := commit(t, e.a, req)
	if ans.Kind != Committed || ans.LSN != 3 {
		t.Fatalf("commit after promoteDue = %+v, want Committed LSN 3 (promote at 2)", ans)
	}
	// Promote entry at LSN 2 also carries Data Shard CatalogVersion and ShardMapEpoch.
	e2 := e.j.entry(t, 2)
	if e2.CatalogVersion != 11 || e2.ShardMapEpoch != 7 || e2.RefLSN.IsSome() {
		t.Fatalf("promoteDue entry 2 metadata = (cat=%d epoch=%d ref=%+v), want (11, 7, None)", e2.CatalogVersion, e2.ShardMapEpoch, e2.RefLSN)
	}
	e3 := e.j.entry(t, 3)
	ref3, hasRef3 := e3.RefLSN.Get()
	if e3.CatalogVersion != 11 || e3.ShardMapEpoch != 7 || !hasRef3 || ref3 != 5 {
		t.Fatalf("entry 3 metadata = (cat=%d epoch=%d ref=%+v), want (11, 7, Some(5))", e3.CatalogVersion, e3.ShardMapEpoch, e3.RefLSN)
	}
	wantPos := commitrequest.CommitPos{
		LSN:            3,
		RefLSN:         opt.Some(logentry.LSN(5)),
		CatalogVersion: 11,
		ShardMapEpoch:  7,
		Stamp:          e3.LeaderTime,
	}
	if finPos != wantPos {
		t.Fatalf("EmitCompletion CommitPos = %+v, want %+v", finPos, wantPos)
	}
	var gotMarkVal []byte
	for _, m := range e3.Mutations {
		if put, ok := m.(logentry.TablePut); ok && string(put.Key) == "idem-pos" {
			gotMarkVal = put.Value
		}
	}
	if len(gotMarkVal) != mark.EncodedLen() {
		t.Fatalf("filled MarkCommitPos len = %d, want %d", len(gotMarkVal), mark.EncodedLen())
	}
	posOff := len(mark.Prefix) + 2*commitrequest.LeaderTimeBytes
	gotPos, err := commitrequest.DecodeCommitPos([commitrequest.CommitPosBytes]byte(gotMarkVal[posOff:]))
	if err != nil || gotPos != wantPos {
		t.Fatalf("decoded MarkCommitPos = (%+v, %v), want %+v", gotPos, err, wantPos)
	}

	// Verify Some(0) RefLSN is preserved distinctly from None.
	ansZero := commit(t, e.a, Request{
		Snapshot:           3,
		BaseCatalogVersion: 11,
		SharedSnapshot:     opt.Some(logentry.LSN(0)),
		Mutations:          puts("zero-ref"),
	})
	e4 := e.j.entry(t, ansZero.LSN)
	ref4, hasRef4 := e4.RefLSN.Get()
	if !hasRef4 || ref4 != 0 {
		t.Fatalf("entry 4 RefLSN = %+v, want Some(0)", e4.RefLSN)
	}
}

type fullOnceJournal struct {
	closeTimeJournal
	fullNext bool
	opened   chan struct{}
	entered  chan struct{}
}

func (j *fullOnceJournal) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	j.mu.Lock()
	if j.fullNext {
		j.fullNext = false
		ch := j.opened
		ent := j.entered
		j.mu.Unlock()
		if ent != nil {
			close(ent)
		}
		return logentry.Full{Opened: ch}, nil
	}
	j.mu.Unlock()
	return j.closeTimeJournal.Append(ctx, data)
}

func (j *fullOnceJournal) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	j.mu.Lock()
	last := j.last
	j.mu.Unlock()
	if ticket.LSN() > last {
		return errors.New("wait for unappended ticket")
	}
	return j.closeTimeJournal.WaitCommitted(ctx, ticket)
}

func TestAppendFullWaitsAndCancelDoesNotAdvanceAppended(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := &fullOnceJournal{
			closeTimeJournal: *newCloseTimeJournal(),
			opened:           make(chan struct{}),
			entered:          make(chan struct{}),
		}
		a := Start(Config{Journal: j, Clock: &adjustableClock{now: t0}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) }})

		ans1 := commit(t, a, write(0, "first"))
		if ans1.Kind != Committed || ans1.LSN != 1 {
			t.Fatalf("first commit = %+v, want Committed LSN 1", ans1)
		}
		a.Release(ans1.Ticket)

		j.mu.Lock()
		j.fullNext = true
		j.mu.Unlock()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			_, err := a.Commit(ctx, write(1, "blocked"))
			errCh <- err
		}()
		<-j.entered
		synctest.Wait()
		if len(errCh) != 0 {
			t.Fatalf("Commit returned early while gate was full: %v", <-errCh)
		}
		cancel()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Commit canceled while waiting on Full = %v, want context.Canceled", err)
		}
		if a.appender.appended != 1 || a.appender.appendedAtomic.Load() != 1 || a.appender.lastTicket != ans1.Ticket {
			t.Fatalf("state advanced on canceled Full: appended=%d atomic=%d lastTicket=%+v, want 1/1/%+v",
				a.appender.appended, a.appender.appendedAtomic.Load(), a.appender.lastTicket, ans1.Ticket)
		}

		ans2 := commit(t, a, write(1, "after"))
		if ans2.Kind != Committed || ans2.LSN != 2 {
			t.Fatalf("commit after Full cleared = %+v, want Committed LSN 2", ans2)
		}
		if a.appender.appended != 2 || a.appender.appendedAtomic.Load() != 2 || a.appender.lastTicket != ans2.Ticket {
			t.Fatalf("state after recovery commit: appended=%d atomic=%d lastTicket=%+v, want 2/2/%+v",
				a.appender.appended, a.appender.appendedAtomic.Load(), a.appender.lastTicket, ans2.Ticket)
		}
		a.Release(ans2.Ticket)
	})
}
