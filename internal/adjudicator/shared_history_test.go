package adjudicator

import (
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestCommitHistoryBoundsEvictionAndResetFloor(t *testing.T) {
	h := NewCommitHistoryWithBudget(5, 10)
	if got := h.Floor(); got != 5 {
		t.Fatalf("Floor = %d, want 5", got)
	}

	// Snapshot before floor aborts with BeforeFloor.
	if reason, _, aborted := h.Check(4, points("\x01a")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(4) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) unexpectedly aborted before any writes")
	}

	// Writes at or below floor are ignored.
	h.Add(5, points("\x01a"))
	if _, _, aborted := h.Check(5, points("\x01a")); aborted {
		t.Fatalf("Check(5) aborted on write at floor")
	}

	// Add entries up to budget (4 + 6 = 10 bytes).
	h.Add(6, points("\x01a", "\x01b"))
	h.Add(7, points("\x01cdefg"))
	if got := h.Size(); got != 10 {
		t.Fatalf("Size = %d, want 10", got)
	}
	if reason, idx, aborted := h.Check(5, points("\x01z", "\x01b")); !aborted || reason != commitrequest.Conflict || idx != 1 {
		t.Fatalf("Check(5, [z, b]) = (%v, %d, %v), want (Conflict, 1, true)", reason, idx, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01b")); aborted {
		t.Fatalf("Check(6, [b]) unexpectedly aborted at write LSN")
	}

	// Adding 2 more bytes evicts LSN 6 (limited=6).
	h.Add(8, points("\x01g"))
	if reason, _, aborted := h.Check(5, points("\x01z")); !aborted || reason != commitrequest.HistoryLimit {
		t.Fatalf("Check(5, [z]) after eviction = (%v, %v), want HistoryLimit", reason, aborted)
	}
	if _, _, aborted := h.Check(6, points("\x01z")); aborted {
		t.Fatalf("Check(6, [z]) at evicted LSN unexpectedly aborted")
	}

	// Wide range write (TRUNCATE) conflicts with point read inside it.
	h.Add(9, []commitrequest.Range{{Lower: []byte("\x01m"), Upper: []byte("\x01p")}})
	if reason, idx, aborted := h.Check(8, points("\x01n")); !aborted || reason != commitrequest.Conflict || idx != 0 {
		t.Fatalf("Check(8, [n]) against wide range = (%v, %d, %v), want (Conflict, 0, true)", reason, idx, aborted)
	}

	// ResetFloor clears history and raises floor.
	h.ResetFloor(20)
	if got := h.Floor(); got != 20 {
		t.Fatalf("Floor after ResetFloor = %d, want 20", got)
	}
	if got := h.Size(); got != 0 {
		t.Fatalf("Size after ResetFloor = %d, want 0", got)
	}
	if reason, _, aborted := h.Check(19, points("\x01z")); !aborted || reason != commitrequest.BeforeFloor {
		t.Fatalf("Check(19) after ResetFloor(20) = (%v, %v), want BeforeFloor", reason, aborted)
	}
	if _, _, aborted := h.Check(20, points("\x01n")); aborted {
		t.Fatalf("Check(20) after ResetFloor(20) unexpectedly aborted")
	}
}

func TestCommitHistoryConcurrentAccess(t *testing.T) {
	h := NewCommitHistory(0)
	const writers = 1
	const readers = 4
	w := testworkers.Start(writers+readers, func(id int) error {
		if id == 0 {
			for i := 1; i <= 200; i++ {
				h.Add(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", i)))
			}
			return nil
		}
		for i := range 200 {
			_, _, _ = h.Check(logentry.LSN(i), points(fmt.Sprintf("\x01k%04d", (i%50)+1)))
		}
		return nil
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent CommitHistory access: %v", err)
	}
}

func TestAdjudicatorSharedHistoryOCCAndUnifiedOrder(t *testing.T) {
	shared := NewCommitHistory(0)
	// Advance Shard 0 far ahead of Data Shard so any Shard 0 LSN leak into
	// Answer.LSN is immediately caught.
	shared.Add(100, points("\x01shared_a"))
	shared.Add(105, points("\x01shared_b"))

	j := newJournal(0)
	a := Start(Config{Journal: j, Clock: fixedClock{}, SharedHistory: shared})

	// Commit two Data Shard writes so Data Shard appended LSN is 2.
	commit(t, a, write(0, "\x01local_a"))
	commit(t, a, write(1, "\x01local_b"))

	empty := commitrequest.Range{Lower: []byte{}, Upper: []byte{}}

	// 1. Only SharedReads conflicts: Answer.LSN must be Data Shard's 2, not 105.
	ans := commit(t, a, Request{
		Snapshot:       2,
		Reads:          []Range{empty, Point([]byte("\x01local_c"))},
		SharedSnapshot: 99,
		SharedReads:    []Range{Point([]byte("\x01shared_a")), empty},
		Writes:         points("\x01w1"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w1"), Value: []byte("v")}},
	})
	if ans.Kind != Aborted || ans.Reason != Conflict || !ans.SharedConflict || ans.Read != 0 || ans.LSN != 2 {
		t.Fatalf("shared-only conflict = %+v, want Aborted(Conflict, SharedConflict=true, Read=0, LSN=2)", ans)
	}

	// 2. Both conflict; SharedRead is at index 0 < LocalRead at index 1 -> picks SharedRead (index 0).
	ans = commit(t, a, Request{
		Snapshot:       0,
		Reads:          []Range{empty, Point([]byte("\x01local_a"))},
		SharedSnapshot: 99,
		SharedReads:    []Range{Point([]byte("\x01shared_a")), empty},
		Writes:         points("\x01w2"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w2"), Value: []byte("v")}},
	})
	if ans.Kind != Aborted || ans.Reason != Conflict || !ans.SharedConflict || ans.Read != 0 || ans.LSN != 2 {
		t.Fatalf("shared-before-local conflict = %+v, want SharedConflict=true Read=0 LSN=2", ans)
	}

	// 3. Both conflict; LocalRead is at index 0 < SharedRead at index 1 -> picks LocalRead (index 0).
	ans = commit(t, a, Request{
		Snapshot:       0,
		Reads:          []Range{Point([]byte("\x01local_a")), empty},
		SharedSnapshot: 99,
		SharedReads:    []Range{empty, Point([]byte("\x01shared_a"))},
		Writes:         points("\x01w3"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w3"), Value: []byte("v")}},
	})
	if ans.Kind != Aborted || ans.Reason != Conflict || ans.SharedConflict || ans.Read != 0 || ans.LSN != 2 {
		t.Fatalf("local-before-shared conflict = %+v, want SharedConflict=false Read=0 LSN=2", ans)
	}

	// 4. Alone.Commit also validates SharedReads and keeps Answer.LSN == a.appended.
	alone, err := a.Alone(t.Context())
	if err != nil {
		t.Fatalf("Alone: %v", err)
	}
	ans, err = alone.Commit(t.Context(), Request{
		Snapshot:       alone.LSN(),
		Reads:          []Range{empty},
		SharedSnapshot: 100,
		SharedReads:    []Range{Point([]byte("\x01shared_b"))},
		Writes:         points("\x01w4"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w4"), Value: []byte("v")}},
	})
	if err != nil {
		t.Fatalf("Alone.Commit: %v", err)
	}
	if ans.Kind != Aborted || ans.Reason != Conflict || !ans.SharedConflict || ans.Read != 0 || ans.LSN != 2 {
		t.Fatalf("Alone shared conflict = %+v, want Aborted(Conflict, SharedConflict=true, Read=0, LSN=2)", ans)
	}

	// 5. Non-conflicting SharedSnapshot at 105 commits cleanly and advances AppendedLSN.
	ans = commit(t, a, Request{
		Snapshot:       2,
		Reads:          []Range{Point([]byte("\x01local_a")), empty},
		SharedSnapshot: 105,
		SharedReads:    []Range{empty, Point([]byte("\x01shared_b"))},
		Writes:         points("\x01w5"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w5"), Value: []byte("v")}},
	})
	if ans.Kind != Committed || ans.LSN != 3 {
		t.Fatalf("non-conflicting commit = %+v, want Committed(3)", ans)
	}
	if got := a.AppendedLSN(); got != 3 {
		t.Fatalf("AppendedLSN = %d, want 3", got)
	}

	// 6. SharedHistory BeforeFloor aborts with BeforeFloor and Data Shard LSN.
	shared.ResetFloor(200)
	ans = commit(t, a, Request{
		Snapshot:       3,
		Reads:          []Range{empty},
		SharedSnapshot: 105,
		SharedReads:    []Range{Point([]byte("\x01shared_z"))},
		Writes:         points("\x01w6"),
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("\x01w6"), Value: []byte("v")}},
	})
	if ans.Kind != Aborted || ans.Reason != BeforeFloor || !ans.SharedConflict || ans.LSN != 3 {
		t.Fatalf("shared BeforeFloor = %+v, want Aborted(BeforeFloor, SharedConflict=true, LSN=3)", ans)
	}
}

// sharedWrite returns the request that reads the SHARED key shared on the
// snapshot of Shard 0 at sharedSnapshot, and writes key on the state at
// snapshot.
func sharedWrite(snapshot, sharedSnapshot logentry.LSN, shared, key string) Request {
	req := write(snapshot, key)
	req.SharedSnapshot, req.SharedReads = sharedSnapshot, points(shared)
	return req
}

// SharedProposedLSN gives the LSN of the last entry whose SHARED reads passed
// the check. While a commit whose SHARED reads passed the check has not
// appended its entry yet, SharedProposedLSN waits for it. A commit without
// SHARED reads, and a commit whose SHARED reads conflict, leave the LSN.
func TestSharedProposedLSNWaitsForACommitWhoseSharedReadsPassedTheCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shared := NewCommitHistory(0)
		shared.Add(10, points("\x01s"))
		j := newJournal(4)
		a := Start(Config{Journal: j, Clock: fixedClock{}, Floor: 4, SharedHistory: shared})
		proposed := func(want logentry.LSN) {
			t.Helper()
			if lsn, err := a.SharedProposedLSN(t.Context()); err != nil || lsn != want {
				t.Fatalf("SharedProposedLSN = %d, %v, want %d", lsn, err, want)
			}
		}
		proposed(0)
		if ans := commit(t, a, write(4, "\x01a")); ans.Kind != Committed || ans.LSN != 5 {
			t.Fatalf("the commit without SHARED reads got %+v, want Committed at LSN 5", ans)
		}
		proposed(0)
		if ans := commit(t, a, sharedWrite(5, 9, "\x01s", "\x01b")); ans.Kind != Aborted || !ans.SharedConflict {
			t.Fatalf("the commit that read the SHARED key before the write at LSN 10 got %+v, want Aborted with SharedConflict", ans)
		}
		proposed(0)

		// Each commit appends its entry while Append waits, so
		// SharedProposedLSN must wait for the append.
		commits := []struct {
			name   string
			commit func(req Request) (Answer, error)
		}{
			{"a commit", func(req Request) (Answer, error) { return a.Commit(t.Context(), req) }},
			{"the commit of a run alone", func(req Request) (Answer, error) {
				alone, err := a.Alone(t.Context())
				if err != nil {
					return Answer{}, err
				}
				req.Snapshot, req.Catalog = alone.LSN(), alone.LSN()
				return alone.Commit(t.Context(), req)
			}},
		}
		for i, c := range commits {
			want := logentry.LSN(6 + i)
			j.hold = make(chan struct{})
			answers := make(chan Answer, 1)
			go func() {
				ans, err := c.commit(sharedWrite(want-1, 10, "\x01s", fmt.Sprintf("\x01c%d", i)))
				if err != nil {
					ans = Answer{Kind: Unknown, Err: err}
				}
				if ans.Kind == Committed {
					a.Release(ans.Ticket)
				}
				answers <- ans
			}()
			synctest.Wait()
			lsns := make(chan logentry.LSN, 1)
			go func() {
				lsn, _ := a.SharedProposedLSN(t.Context())
				lsns <- lsn
			}()
			synctest.Wait()
			waited := len(lsns) == 0
			close(j.hold)
			lsn, ans := <-lsns, <-answers
			if !waited {
				t.Errorf("SharedProposedLSN returned while %s whose SHARED reads passed the check had not appended its entry", c.name)
			}
			if lsn != want || ans.Kind != Committed || ans.LSN != want {
				t.Fatalf("%s got %+v, and SharedProposedLSN then gave %d, want Committed at LSN %d and %d", c.name, ans, lsn, want, want)
			}
		}
	})
}
