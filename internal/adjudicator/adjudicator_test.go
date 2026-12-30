package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// errClosed is the error of the journal of the tests after it closed.
var errClosed = errors.New("the journal is closed")

// wantReason fails the test when err is not a *dberr.Error with the reason
// want.
func wantReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("%s: got %v, want the error %s", what, err, want.Reason())
	}
}

// A request whose entry the Journal does not take gets an error and no
// answer, and leaves no entry in the history.
func TestARequestThatTheJournalDoesNotTakeMakesNoEntry(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Closed: errClosed, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	j.appendErr = errClosed
	_, err := a.Commit(t.Context(), write(0, "a"))
	wantReason(t, "a commit on a closed journal", err, reasons.LeaderUnavailable)

	j.appendErr = errors.New("the disk failed")
	_, err = a.Commit(t.Context(), write(0, "a"))
	if err == nil || !errors.Is(err, j.appendErr) {
		t.Fatalf("a commit that the journal failed got %v, want the error of the journal", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	j.appendErr = nil
	if _, err := a.Commit(ctx, write(0, "a")); !errors.Is(err, context.Canceled) {
		t.Fatalf("a commit whose context ended got %v, want the end of the context", err)
	}

	if _, err := a.Commit(t.Context(), Request{Snapshot: 0, Mutations: puts("a"), Marks: []Mark{{Key: []byte("k")}}}); err == nil {
		t.Fatal("a request with a mark of no value got no error")
	}
	if n := j.count(); n != 0 {
		t.Fatalf("the journal took %d entries, want none", n)
	}
	if ans := commit(t, a, Request{Snapshot: 0, Reads: points("a")}); ans.Kind != Committed {
		t.Fatalf("a request that read a key that no entry wrote got %+v, want Committed", ans)
	}
}

// A request whose entry the Journal took, and did not confirm, gets Unknown
// with COMMIT_RESULT_UNKNOWN. The entry joins the history, because it can
// still commit.
func TestARequestThatTheJournalDoesNotConfirmIsUnknown(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	j.waitErr = errors.New("the replicas did not answer")
	ans := commit(t, a, write(0, "a"))
	if ans.Kind != Unknown {
		t.Fatalf("got %+v, want Unknown", ans)
	}
	wantReason(t, "a commit that the journal did not confirm", ans.Err, reasons.CommitResultUnknown)
	j.waitErr = nil
	if ans := commit(t, a, Request{Snapshot: 0, Reads: points("a")}); ans.Kind != Aborted || ans.Reason != Conflict || ans.LSN != 1 {
		t.Fatalf("a reader of the key of the unknown entry got %+v, want an abort that reads from LSN 1", ans)
	}
	if ctxs := a.StopWaiting(); len(ctxs) != 0 {
		t.Fatalf("StopWaiting returned %d contexts after the commits ended, want none", len(ctxs))
	}
}

// The answer to a request that conflicts names the first of its reads, in
// the order of the reads of the request, that an entry after its snapshot
// wrote into: also when the first entry that conflicts wrote only into a
// later read, and also in a run alone. A read that no entry wrote into
// before it does not count.
func TestTheAnswerToAConflictNamesTheFirstReadThatAnEntryWroteInto(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	for _, keys := range [][]string{{"c"}, {"b"}, {"a"}} {
		if ans := commit(t, a, write(j.last, keys...)); ans.Kind != Committed {
			t.Fatalf("the write of %v got %+v, want Committed", keys, ans)
		}
	}
	reads := append(points("x", "c"), Range{Lower: []byte("a"), Upper: []byte("b")}, Point([]byte("b")))
	for _, c := range []struct {
		snapshot logentry.LSN
		want     int
	}{
		// The entry 1 wrote c, the entry 2 wrote b, and the entry 3 wrote a.
		{0, 1},
		{1, 2},
		{2, 2},
	} {
		ans := commit(t, a, Request{Snapshot: c.snapshot, Reads: reads, Writes: points("y"), Mutations: puts("y")})
		if ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != c.want {
			t.Errorf("a request on the snapshot %d got %+v, want an abort on the conflict of the read %d", c.snapshot, ans, c.want)
		}
	}
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ans, err := alone.Commit(t.Context(), Request{Snapshot: 0, Reads: reads[1:], Writes: points("y"), Mutations: puts("y")})
	if err != nil || ans.Kind != Aborted || ans.Reason != Conflict || ans.Read != 0 {
		t.Errorf("a run alone on the snapshot 0 got %+v, %v, want an abort on the conflict of the read 0", ans, err)
	}
}

// commitKey is the key of the name of a commit in its context.
type commitKey struct{}

// StopWaiting ends the wait of a commit for the Journal, and returns its
// context. It also returns the context of a commit that the Adjudicator
// answered Committed, until its caller calls Release.
func TestStopWaitingEndsTheWaitsForTheJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		committedCtx := context.WithValue(t.Context(), commitKey{}, "committed")
		done, err := a.Commit(committedCtx, write(0, "a"))
		if err != nil || done.Kind != Committed {
			t.Fatalf("Commit: %+v, %v", done, err)
		}

		j.block = true
		waitingCtx := context.WithValue(t.Context(), commitKey{}, "waiting")
		answers := make(chan Answer, 1)
		go func() {
			ans, _ := a.Commit(waitingCtx, write(1, "b"))
			answers <- ans
		}()
		synctest.Wait()
		select {
		case <-a.Stopped():
			t.Fatal("Stopped closed before StopWaiting")
		default:
		}
		ctxs := a.StopWaiting()
		if len(ctxs) != 2 || !slices.Contains(ctxs, committedCtx) || !slices.Contains(ctxs, waitingCtx) {
			t.Fatalf("StopWaiting returned %d contexts, want the contexts of the two commits", len(ctxs))
		}
		ans := <-answers
		if ans.Kind != Unknown {
			t.Fatalf("the waiting commit got %+v, want Unknown", ans)
		}
		wantReason(t, "a commit whose wait ended", ans.Err, reasons.CommitResultUnknown)
		<-a.Stopped()

		a.Release(done.Ticket)
		if ctxs := a.StopWaiting(); len(ctxs) != 0 {
			t.Fatalf("StopWaiting returned %d contexts after the release, want none", len(ctxs))
		}
		// A commit after StopWaiting does not wait for the Journal.
		if ans := commit(t, a, write(2, "c")); ans.Kind != Unknown {
			t.Fatalf("a commit after StopWaiting got %+v, want Unknown", ans)
		}
	})
}

// TestStopWaitingDoesNotDropTermPending verifies that StopWaiting does not
// end the leadership term or drop pending writes from CommitHistory: both a
// write appended before StopWaiting and a write appended after StopWaiting
// remain visible to conflict checks for the live term.
func TestStopWaitingDoesNotDropTermPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Term: journalTerm, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})

		// Commit 1 before StopWaiting keeps its pending write across StopWaiting.
		first := commit(t, a, write(0, "pre"))
		if first.Kind != Committed || first.LSN != 1 {
			t.Fatalf("pre-StopWaiting commit = %+v, want Committed LSN=1", first)
		}
		a.StopWaiting()
		a.Release(first.Ticket)
		if r, _, ok := a.hist.CheckConflict(0, 0, points("pre")); !ok || r != Conflict {
			t.Fatalf("StopWaiting dropped pre-existing pending write: (%v, %v), want Conflict", r, ok)
		}

		// Commit 2 after StopWaiting appends LSN 2 (answered Unknown), and
		// Commit 3 at the same snapshot reading and writing the same key must
		// abort with Conflict instead of also appending.
		j.block = true
		c2 := commit(t, a, Request{Snapshot: 1, Reads: points("k"), Writes: points("k"), Mutations: puts("k")})
		if c2.Kind != Unknown || c2.LSN != 2 {
			t.Fatalf("first post-StopWaiting commit = %+v, want Unknown LSN=2", c2)
		}
		c3 := commit(t, a, Request{Snapshot: 1, Reads: points("k"), Writes: points("k"), Mutations: puts("k")})
		if c3.Kind != Aborted || c3.Reason != Conflict {
			t.Fatalf("second post-StopWaiting commit on same snapshot = %+v, want Aborted/Conflict", c3)
		}
		if got := j.count(); got != 2 {
			t.Fatalf("journal appended %d entries, want 2 (second post-StopWaiting commit must not append)", got)
		}
	})
}

// StopWaiting returns the context of a commit answered Committed whose
// caller waits for Stopped, and calls Release as soon as Stopped closes, as a
// caller that waits for the apply of the entry does. The hook runs the
// goroutines of the bubble right before StopWaiting takes the contexts. So a
// caller that StopWaiting woke before it took them calls Release first.
func TestStopWaitingReturnsTheCommitsThatItWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		ctx := context.WithValue(t.Context(), commitKey{}, "committed")
		ans, err := a.Commit(ctx, write(0, "a"))
		if err != nil || ans.Kind != Committed {
			t.Fatalf("Commit: %+v, %v", ans, err)
		}
		released := make(chan struct{})
		go func() {
			<-a.Stopped()
			a.Release(ans.Ticket)
			close(released)
		}()
		synctest.Wait()

		a.beforeStop = synctest.Wait
		ctxs := a.StopWaiting()
		<-released
		if len(ctxs) != 1 || ctxs[0] != ctx {
			t.Fatalf("StopWaiting returned %d contexts, want the one of the commit whose caller waits for Stopped", len(ctxs))
		}
	})
}

// While a run alone lasts, a commit waits. The request of the run alone reads
// the last entry, so it does not conflict.
func TestARunAloneDecidesNoOtherRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(4)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 4, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		commit(t, a, write(4, "a"))
		alone, err := a.Alone(t.Context())
		if err != nil {
			t.Fatalf("Alone: %v", err)
		}
		if alone.LSN() != 5 {
			t.Fatalf("the run alone reads LSN %d, want 5", alone.LSN())
		}
		answers := make(chan Answer, 1)
		go func() {
			ans, _ := a.Commit(t.Context(), write(5, "a"))
			if ans.Kind == Committed {
				a.Release(ans.Ticket)
			}
			answers <- ans
		}()
		synctest.Wait()
		if len(answers) != 0 {
			t.Fatal("a commit ran during the run alone")
		}
		ans, err := alone.Commit(t.Context(), Request{Snapshot: alone.LSN(), Reads: points("a"), Writes: points("a"), Mutations: puts("a"), BaseCatalogVersion: ids.CatalogVersion(alone.LSN())})
		if err != nil || ans.Kind != Committed || ans.LSN != 6 {
			t.Fatalf("the commit of the run alone got %+v, %v, want Committed at LSN 6", ans, err)
		}
		a.Release(ans.Ticket)
		alone.End()
		if _, err := alone.Commit(t.Context(), write(6, "b")); err == nil {
			t.Error("a second commit of the run alone got no error")
		}
		if ans := <-answers; ans.Kind != Committed || ans.LSN != 7 {
			t.Fatalf("the commit after the run alone got %+v, want Committed at LSN 7", ans)
		}
	})
}

// A panic in the wait of Outside leaves the run alone without the token of
// serial. The end of the run then gives back no token: it does not wait for
// one, and it does not take the token of a commit after the panic.
func TestTheEndOfARunAloneAfterAPanicInItsWaitOutsideGivesBackNoToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(4)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 4, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		alone, err := a.Alone(t.Context())
		if err != nil {
			t.Fatalf("Alone: %v", err)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Error("the wait of Outside did not panic")
				}
			}()
			if err := alone.Outside(t.Context(), func(context.Context) error { panic("a defect in the wait outside the token of serial") }); err != nil {
				t.Errorf("Outside returned %v, want a panic", err)
			}
		}()
		if ans := commit(t, a, write(4, "a")); ans.Kind != Committed || ans.LSN != 5 {
			t.Fatalf("the commit after the panic got %+v, want Committed at LSN 5", ans)
		}
		ended := make(chan struct{}, 1)
		go func() {
			alone.End()
			ended <- struct{}{}
		}()
		synctest.Wait()
		if len(ended) == 0 {
			t.Fatal("the end of the run alone waited for a token of serial that the run did not hold")
		}
		if ans := commit(t, a, write(5, "b")); ans.Kind != Committed || ans.LSN != 6 {
			t.Fatalf("the commit after the end of the run alone got %+v, want Committed at LSN 6", ans)
		}
	})
}

// A request whose mutations were built with an older catalog than the last
// entry that changed it gets BuildAgain. The same mutations built with the
// catalog of the answer commit.
func TestARequestBuiltWithAnOlderCatalogIsBuiltAgain(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	ddl := write(0, "catalog")
	ddl.CatalogChange = opt.Some(commitrequest.CatalogChange{})
	if ans := commit(t, a, ddl); ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("the change of the catalog got %+v, want Committed at LSN 1", ans)
	}
	req := write(0, "row")
	ans := commit(t, a, req)
	if ans.Kind != BuildAgain || ans.Catalog != 1 {
		t.Fatalf("a request built with the catalog at LSN 0 got %+v, want BuildAgain with the catalog at LSN 1", ans)
	}
	req.BaseCatalogVersion = ids.CatalogVersion(ans.Catalog)
	if ans := commit(t, a, req); ans.Kind != Committed || ans.LSN != 2 {
		t.Fatalf("the request built again got %+v, want Committed at LSN 2", ans)
	}
	// A request that conflicts aborts before the check of its catalog.
	req = write(0, "row")
	req.Reads = points("catalog")
	if ans := commit(t, a, req); ans.Kind != Aborted || ans.Reason != Conflict {
		t.Fatalf("a request that read the catalog got %+v, want a conflict", ans)
	}
}

// The mark of the highest object ID holds the highest ID that the
// Adjudicator gave when it appended the entry, also an ID that another
// transaction took after this one.
func TestAMarkHoldsTheHighestObjectIDAtTheAppend(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, ObjectIDs: 1, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	for want := uint64(2); want <= 3; want++ {
		if id, err := a.NewObjectID(); err != nil || id != want {
			t.Fatalf("NewObjectID: %d, %v, want %d", id, err, want)
		}
	}
	req := Request{Mutations: puts("t"), Marks: []Mark{{Key: []byte("counter"), Prefix: []byte{8}, Value: HighestObjectID}}}
	ans := commit(t, a, req)
	want := []logentry.Mutation{logentry.TablePut{Key: []byte("t"), Value: []byte("t")}, logentry.TablePut{Key: []byte("counter"), Value: []byte{8, 3}}}
	if got := j.entry(t, ans.LSN).Mutations; len(got) != 2 || !slices.EqualFunc(got, want, func(a, b logentry.Mutation) bool {
		pa, pb := a.(logentry.TablePut), b.(logentry.TablePut)
		return string(pa.Key) == string(pb.Key) && string(pa.Value) == string(pb.Value)
	}) {
		t.Fatalf("the entry has %v, want %v", got, want)
	}
	a.ids.highest = ^uint64(0)
	if _, err := a.NewObjectID(); err == nil {
		t.Fatal("NewObjectID gave an ID after the last one")
	}
}

// The mark of the leader time holds the leader time of its entry, which is
// the commit time, and that time plus each number of Plus, between Prefix and
// Suffix. Each time has 8 bytes, so the size of the value does not depend on
// the time.
func TestAMarkHoldsTheLeaderTimeOfItsEntry(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: &tickClock{now: t0}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) }})
	const ttl = uint64(time.Hour)
	req := Request{Marks: []Mark{{Key: []byte("record"), Prefix: []byte("p"), Value: commitrequest.LeaderTime, Plus: []uint64{ttl}, Suffix: []byte("response")}}}
	ans := commit(t, a, req)
	entry := j.entry(t, ans.LSN)
	if len(entry.Mutations) != 1 {
		t.Fatalf("the entry has %d mutations, want the write of the mark alone", len(entry.Mutations))
	}
	put := entry.Mutations[0].(logentry.TablePut)
	at := uint64(entry.LeaderTime.Time().UnixNano())
	want := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64([]byte("p"), at), at+ttl)
	want = append(want, "response"...)
	if string(put.Key) != "record" || !bytes.Equal(put.Value, want) {
		t.Fatalf("the mark wrote %q at %q, want %q at \"record\"", put.Value, put.Key, want)
	}
	if len(put.Value) != len("p")+2*commitrequest.LeaderTimeBytes+len("response") {
		t.Fatalf("the value has %d bytes, want %d", len(put.Value), len("p")+2*commitrequest.LeaderTimeBytes+len("response"))
	}
}

// An entry has a stamp strictly after the MinCommitTime of its request,
// also when the clock is behind it, and the answer gives that stamp. The
// entries after it strictly increase.
func TestAnEntryIsAtOrAfterTheMinCommitTimeOfItsRequest(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: &tickClock{now: t0}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(t0) }})
	write := []Mark{{Key: []byte("k"), Value: commitrequest.LeaderTime}}
	floor := ids.StampOf(t0.Add(time.Hour + time.Microsecond))
	ans := commit(t, a, Request{Marks: write, MinCommitTime: opt.Some(floor)})
	if at := j.entry(t, ans.LSN).LeaderTime; at != floor.Next() || ans.CommitStamp != at {
		t.Fatalf("the entry of a request with the MinCommitTime %d has the stamp %d, and the answer %d, want %d", floor, at, ans.CommitStamp, floor.Next())
	}
	prev := ans.CommitStamp
	ans = commit(t, a, Request{Marks: write})
	if at := j.entry(t, ans.LSN).LeaderTime; at <= prev || ans.CommitStamp != at {
		t.Fatalf("the next entry has the stamp %d, and the answer %d, want both > %d", at, ans.CommitStamp, prev)
	}
	prev = ans.CommitStamp
	ans = commit(t, a, Request{Marks: write, MinCommitTime: opt.Some(ids.StampOf(t0))})
	if at := j.entry(t, ans.LSN).LeaderTime; at <= prev {
		t.Fatalf("an entry with a MinCommitTime before the stamp has the stamp %d, want > %d", at, prev)
	}
}

// tickClock is a clock that moves forward by one nanosecond at each reading,
// so that two readings never give the same time.
type tickClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func (c *tickClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(time.Nanosecond)
	c.elapsed += time.Nanosecond
	return clock.WallOf(c.now)
}

func (c *tickClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.elapsed += time.Nanosecond
	return clock.MonoFromElapsed(c.elapsed)
}

// A Data Shard catalog sync entry carries CatalogVersion > 0 with
// CatalogChange set: the entry encodes CatalogVersion, BuildAgain returns
// the local LSN of that entry, and requests built with that CatalogVersion
// commit without BuildAgain.
func TestACatalogSyncRequestSetsEntryCatalogVersionAndChecksAgainstIt(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	syncReq := write(0, "catalog")
	syncReq.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](42)})
	ans := commit(t, a, syncReq)
	if ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("catalog sync commit got %+v, want Committed at LSN 1", ans)
	}
	if got := j.entry(t, 1).CatalogVersion; got != 42 {
		t.Fatalf("encoded Entry.CatalogVersion = %d, want 42", got)
	}
	stale := write(1, "row")
	stale.BaseCatalogVersion = 41
	if got := commit(t, a, stale); got.Kind != BuildAgain || got.Catalog != 1 {
		t.Fatalf("stale catalog request got %+v, want BuildAgain at local LSN 1", got)
	}
	fresh := write(1, "row")
	fresh.BaseCatalogVersion = 42
	if got := commit(t, a, fresh); got.Kind != Committed || got.LSN != 2 {
		t.Fatalf("fresh catalog request got %+v, want Committed at LSN 2", got)
	}
}

func TestACatalogSyncWithNoMutationsAdvancesCatalogVersion(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	syncReq := commitrequest.Request{
		CatalogChange: opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](10)}),
	}
	ans := commit(t, a, syncReq)
	if ans.Kind != Committed || !ans.CommitPos.IsSome() || ans.LSN != 1 {
		t.Fatalf("empty catalog sync got %+v, want Committed entry at LSN 1", ans)
	}
	if got := j.entry(t, 1).CatalogVersion; got != 10 {
		t.Fatalf("encoded Entry.CatalogVersion = %d, want 10", got)
	}
	stale := write(1, "row")
	stale.BaseCatalogVersion = 9
	if got := commit(t, a, stale); got.Kind != BuildAgain || got.Catalog != 1 {
		t.Fatalf("stale catalog request got %+v, want BuildAgain at local LSN 1", got)
	}
}

func TestACatalogChangeWithNoMutationsAndNoTargetMakesNoEntry(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	ans := commit(t, a, commitrequest.Request{CatalogChange: opt.Some(commitrequest.CatalogChange{})})
	if ans.Kind != Committed || ans.CommitPos.IsSome() {
		t.Fatalf("empty catalog change got %+v, want Committed with no entry", ans)
	}
	if got := len(j.entries); got != 0 {
		t.Fatalf("journal has %d entries, want 0", got)
	}
}

func TestACatalogSyncRequestRejectsNonIncreasingCatalogVersion(t *testing.T) {
	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	first := write(0, "catalog")
	first.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](42)})
	if got := commit(t, a, first); got.Kind != Committed || got.LSN != 1 {
		t.Fatalf("first catalog sync got %+v, want Committed at LSN 1", got)
	}

	// Same CatalogVersion with stale or even current Catalog must BuildAgain
	// without appending a duplicate entry.
	dup := write(1, "catalog")
	dup.BaseCatalogVersion = 42
	dup.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](42)})
	if got := commit(t, a, dup); got.Kind != BuildAgain || got.Catalog != 1 {
		t.Fatalf("duplicate CatalogVersion request got %+v, want BuildAgain at local LSN 1", got)
	}
	if got := len(j.entries); got != 1 {
		t.Fatalf("journal has %d entries after duplicate sync, want 1", got)
	}

	// Lower CatalogVersion is also rejected.
	lower := write(1, "catalog")
	lower.BaseCatalogVersion = 42
	lower.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](41)})
	if got := commit(t, a, lower); got.Kind != BuildAgain || got.Catalog != 1 {
		t.Fatalf("lower CatalogVersion request got %+v, want BuildAgain at local LSN 1", got)
	}

	// Restarting with initial CatalogVersion preserves the guard across terms.
	j2 := newJournal(5)
	restarted := Start(Config{Journal: j2, Clock: fixedClock{}, Floor: 5, CatalogVersion: 42, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	dupAfterRestart := write(5, "catalog")
	dupAfterRestart.BaseCatalogVersion = 42
	dupAfterRestart.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](42)})
	if got := commit(t, restarted, dupAfterRestart); got.Kind != BuildAgain || got.Catalog != 5 {
		t.Fatalf("post-restart duplicate CatalogVersion request got %+v, want BuildAgain at Floor 5", got)
	}
	next := write(5, "catalog")
	next.BaseCatalogVersion = 42
	next.CatalogChange = opt.Some(commitrequest.CatalogChange{Target: opt.Some[ids.CatalogVersion](43)})
	if got := commit(t, restarted, next); got.Kind != Committed || got.LSN != 6 {
		t.Fatalf("higher post-restart CatalogVersion got %+v, want Committed at LSN 6", got)
	}
}

// CatalogLSN returns 0 before any catalog update, Floor when started with an
// existing CatalogVersion, stays unchanged on non-catalog commits, and updates
// as soon as a catalog-changing entry is appended—even if the caller cancels
// during await and receives Unknown.
func TestCatalogLSNTracksAppendedCatalogEntryBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJournal(0)
		a := Start(Config{Journal: j, Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		if got := a.CatalogLSN(); got != 0 {
			t.Fatalf("initial CatalogLSN = %d, want 0", got)
		}

		// Non-catalog write does not advance CatalogLSN.
		if got := commit(t, a, write(0, "row")); got.Kind != Committed || got.LSN != 1 {
			t.Fatalf("non-catalog commit = %+v, want Committed at 1", got)
		}
		if got := a.CatalogLSN(); got != 0 {
			t.Fatalf("CatalogLSN after non-catalog write = %d, want 0", got)
		}

		// Hold commit durability so the catalog write appends without committing.
		j.block = true

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		type result struct {
			ans Answer
			err error
		}
		results := make(chan result, 1)
		go func() {
			req := write(1, "cat")
			req.CatalogChange = opt.Some(commitrequest.CatalogChange{})
			ans, err := a.Commit(ctx, req)
			results <- result{ans: ans, err: err}
		}()
		synctest.Wait()

		if got := a.CatalogLSN(); got != 2 {
			t.Fatalf("CatalogLSN while entry 2 is uncommitted = %d, want 2", got)
		}
		cancel()
		gotRes := <-results
		if gotRes.err != nil || gotRes.ans.Kind != Unknown || !errors.Is(gotRes.ans.Err, context.Canceled) {
			t.Fatalf("canceled catalog commit = (%+v, %v), want Unknown(context.Canceled)", gotRes.ans, gotRes.err)
		}
		if got := a.CatalogLSN(); got != 2 {
			t.Fatalf("CatalogLSN after canceled await = %d, want 2", got)
		}

		// Restarting with CatalogVersion > 0 initializes CatalogLSN to Floor.
		restarted := Start(Config{Journal: newJournal(7), Clock: fixedClock{}, Floor: 7, CatalogVersion: 7, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		if got := restarted.CatalogLSN(); got != 7 {
			t.Fatalf("restarted CatalogLSN = %d, want 7", got)
		}
	})
}
