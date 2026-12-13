package adjudicator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The errors of termJournal.
var (
	errNotLeader     = errors.New("the node is not the leader")
	errEntryLost     = errors.New("the entry is lost")
	errCommitUnknown = errors.New("the node cannot tell whether the entry commits")
)

// termJournal is a Journal whose leadership changes: a new term can give an
// LSN again that an entry of an earlier term got. The test decides the fate
// of each entry by its Ticket, and WaitCommitted waits for that fate.
type termJournal struct {
	mu   sync.Mutex
	term logentry.Term
	last logentry.LSN
	took map[logentry.Ticket]bool
	fate map[logentry.Ticket]error
	// changed closes when the test decides the fate of an entry.
	changed chan struct{}
	// appendErr, when it is not nil, is the error of each Append.
	appendErr error
}

func newTermJournal(term logentry.Term, last logentry.LSN) *termJournal {
	return &termJournal{term: term, last: last, took: map[logentry.Ticket]bool{}, fate: map[logentry.Ticket]error{}, changed: make(chan struct{})}
}

func (j *termJournal) Append(ctx context.Context, data []byte) (logentry.Ticket, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.appendErr != nil {
		return logentry.Ticket{}, j.appendErr
	}
	j.last++
	t := logentry.NewTicket(j.term, j.last)
	j.took[t] = true
	return t, nil
}

func (j *termJournal) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	for {
		j.mu.Lock()
		took := j.took[ticket]
		err, decided := j.fate[ticket]
		changed := j.changed
		j.mu.Unlock()
		switch {
		case !took:
			return fmt.Errorf("the journal of the test took no entry with the ticket of LSN %d in term %d", ticket.LSN(), ticket.Term())
		case decided:
			return err
		}
		//testcheck:allow each caller runs in a bubble of testing/synctest, and the wait ends with the fate of the entry or with ctx
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// newTerm starts the term term after the entry at last: the next entry gets
// the LSN after last.
func (j *termJournal) newTerm(term logentry.Term, last logentry.LSN) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.term, j.last = term, last
}

// decide gives the entry of ticket its fate: nil when it commits, and the
// error of WaitCommitted otherwise.
func (j *termJournal) decide(ticket logentry.Ticket, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.fate[ticket] = err
	close(j.changed)
	j.changed = make(chan struct{})
}

// startTermAdjudicator starts an Adjudicator on j after the entries up to
// floor, with the errors of termJournal.
func startTermAdjudicator(j *termJournal, floor logentry.LSN) *Adjudicator {
	return Start(Config{Journal: j, NotLeader: errNotLeader, EntryLost: errEntryLost, Clock: fixedClock{}, Floor: floor})
}

// result is the answer and the error of a commit.
type result struct {
	ans Answer
	err error
}

// commitIn sends req to a in a goroutine of the bubble, and returns the
// channel of its result.
func commitIn(a *Adjudicator, ctx context.Context, req Request) <-chan result {
	out := make(chan result, 1)
	//testcheck:allow each caller runs in a bubble of testing/synctest, which waits for the goroutine
	go func() {
		ans, err := a.Commit(ctx, req)
		out <- result{ans, err}
	}()
	return out
}

// Two entries of two terms get the same LSN: the entry of term 1 is lost,
// and the entry of term 3 commits. The commit of each entry waits by its
// own Ticket, so the commit of the lost entry never gets Committed from the
// commit of the other one, and fails with LEADER_UNAVAILABLE: the entry
// never commits. StopWaiting holds the context of each of them, also when
// they share the LSN.
func TestACommitWaitsForItsOwnEntryAndNotForAnotherAtItsLSN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newTermJournal(1, 4)
		a := startTermAdjudicator(j, 4)
		lostCtx := context.WithValue(t.Context(), commitKey{}, "lost")
		lost := commitIn(a, lostCtx, write(4, "a"))
		synctest.Wait()
		j.newTerm(3, 4)
		keptCtx := context.WithValue(t.Context(), commitKey{}, "kept")
		kept := commitIn(a, keptCtx, write(4, "b"))
		synctest.Wait()

		j.decide(logentry.NewTicket(3, 5), nil)
		synctest.Wait()
		select {
		case r := <-lost:
			t.Fatalf("the commit of the entry of term 1 at LSN 5 ended with %+v, %v when the entry of term 3 at LSN 5 committed", r.ans, r.err)
		default:
		}
		k := <-kept
		if k.err != nil || k.ans.Kind != Committed || k.ans.Ticket != logentry.NewTicket(3, 5) || k.ans.LSN != 5 {
			t.Fatalf("the commit of the entry of term 3 got %+v, %v, want Committed at LSN 5 in term 3", k.ans, k.err)
		}

		j.decide(logentry.NewTicket(1, 5), fmt.Errorf("another entry took its LSN: %w", errEntryLost))
		l := <-lost
		wantReason(t, "the commit of the lost entry", l.err, reasons.LeaderUnavailable)
		if l.ans.Kind != 0 || !l.ans.Ticket.IsZero() {
			t.Fatalf("the commit of the lost entry got the answer %+v, want none", l.ans)
		}

		if ctxs := a.StopWaiting(); len(ctxs) != 1 || ctxs[0] != keptCtx {
			t.Fatalf("StopWaiting returned %d contexts, want the context of the committed entry alone until its release", len(ctxs))
		}
		a.Release(k.ans.Ticket)
		if ctxs := a.StopWaiting(); len(ctxs) != 0 {
			t.Fatalf("StopWaiting returned %d contexts after the release, want none", len(ctxs))
		}
	})
}

// StopWaiting returns the context of each commit that waits, also of two
// commits whose entries share an LSN in two terms, in the order of their
// Tickets. Each of them answers Unknown with COMMIT_RESULT_UNKNOWN.
func TestStopWaitingHoldsEachEntryThatSharesAnLSN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newTermJournal(1, 4)
		a := startTermAdjudicator(j, 4)
		firstCtx := context.WithValue(t.Context(), commitKey{}, "term 1")
		first := commitIn(a, firstCtx, write(4, "a"))
		synctest.Wait()
		j.newTerm(3, 4)
		secondCtx := context.WithValue(t.Context(), commitKey{}, "term 3")
		second := commitIn(a, secondCtx, write(4, "b"))
		synctest.Wait()

		ctxs := a.StopWaiting()
		if !slices.Equal(ctxs, []context.Context{firstCtx, secondCtx}) {
			t.Fatalf("StopWaiting returned %d contexts, want the contexts of the entries of term 1 and term 3 in that order", len(ctxs))
		}
		for _, c := range []<-chan result{first, second} {
			r := <-c
			if r.err != nil || r.ans.Kind != Unknown {
				t.Fatalf("a commit whose wait StopWaiting ended got %+v, %v, want Unknown", r.ans, r.err)
			}
			wantReason(t, "a commit whose wait StopWaiting ended", r.ans.Err, reasons.CommitResultUnknown)
		}
	})
}

// The errors of the Journal tell whether the transaction committed. An
// Append that the node refuses because it is not the leader, and an entry
// that the Journal knows is lost, give LEADER_UNAVAILABLE: the transaction
// did not commit. A wait that cannot tell gives Unknown with
// COMMIT_RESULT_UNKNOWN.
func TestTheErrorsOfTheJournalTellWhetherTheTransactionCommitted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newTermJournal(1, 0)
		a := startTermAdjudicator(j, 0)

		j.appendErr = fmt.Errorf("the leader dropped the entry: %w", errNotLeader)
		_, err := a.Commit(t.Context(), write(0, "a"))
		wantReason(t, "a commit that the node refused as no leader", err, reasons.LeaderUnavailable)
		j.appendErr = nil

		unknown := commitIn(a, t.Context(), write(0, "b"))
		synctest.Wait()
		j.decide(logentry.NewTicket(1, 1), fmt.Errorf("the node lost the leadership: %w", errCommitUnknown))
		r := <-unknown
		if r.err != nil || r.ans.Kind != Unknown {
			t.Fatalf("a commit whose fate the journal cannot tell got %+v, %v, want Unknown", r.ans, r.err)
		}
		wantReason(t, "a commit whose fate the journal cannot tell", r.ans.Err, reasons.CommitResultUnknown)

		lost := commitIn(a, t.Context(), write(1, "c"))
		synctest.Wait()
		j.decide(logentry.NewTicket(1, 2), errEntryLost)
		r = <-lost
		wantReason(t, "a commit of a lost entry", r.err, reasons.LeaderUnavailable)

		if ctxs := a.StopWaiting(); len(ctxs) != 0 {
			t.Fatalf("StopWaiting returned %d contexts after the commits ended, want none", len(ctxs))
		}
	})
}

// saveIn calls SaveNumbers in a goroutine of the bubble, and returns the
// channel of its error.
func saveIn(a *Adjudicator, ctx context.Context, saves []commitrequest.Save) <-chan error {
	out := make(chan error, 1)
	//testcheck:allow each caller runs in a bubble of testing/synctest, which waits for the goroutine
	go func() { out <- a.SaveNumbers(ctx, saves) }()
	return out
}

// Right after the start of a term, SaveNumbers of a number that a state
// holds waits for no entry, also when the state is after the floor: a state
// holds only committed entries. SaveNumbers of a number that an entry of the
// term wrote waits for that entry by its Ticket, and not for another entry
// that took its LSN later: it fails with LEADER_UNAVAILABLE when the entry
// is lost, and also when the Journal cannot tell whether it commits.
func TestSaveNumbersWaitsForTheEntryOfTheTermByItsTicket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newTermJournal(2, 5)
		a := startTermAdjudicator(j, 5)
		s := &state{values: map[string]uint64{"read": 7}, lsn: 9}
		if err := a.RaiseCounter(t.Context(), counterMark("read"), 100, 0, s.read("read")); err != nil {
			t.Fatal(err)
		}
		if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("read"), Number: 7}}); err != nil {
			t.Fatalf("SaveNumbers of a number that a state holds = %v, want nil", err)
		}
		if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("unheld"), Number: 3}}); err != nil {
			t.Fatalf("SaveNumbers of a counter that the Adjudicator does not hold = %v, want nil", err)
		}
		if len(j.took) != 0 {
			t.Fatalf("the journal took %d entries, want none", len(j.took))
		}

		n := take(t, a, s, "c", 100)
		saved := saveIn(a, t.Context(), []commitrequest.Save{{Mark: counterMark("c"), Number: n}})
		synctest.Wait()
		j.decide(logentry.NewTicket(2, 6), nil)
		if err := <-saved; err != nil {
			t.Fatalf("SaveNumbers whose entry committed = %v, want nil", err)
		}

		// The entry of term 2 at LSN 7 writes the counter d. A new leader of
		// term 4 gives LSN 7 to another entry, which commits.
		ctx, cancel := context.WithCancel(t.Context())
		d := take(t, a, s, "d", 100)
		saved = saveIn(a, ctx, []commitrequest.Save{{Mark: counterMark("d"), Number: d}})
		synctest.Wait()
		cancel()
		if err := <-saved; !errors.Is(err, context.Canceled) {
			t.Fatalf("SaveNumbers whose context ended = %v, want the end of the context", err)
		}
		j.newTerm(4, 6)
		other := commitIn(a, t.Context(), write(6, "x"))
		synctest.Wait()
		j.decide(logentry.NewTicket(4, 7), nil)
		r := <-other
		if r.err != nil || r.ans.Ticket != logentry.NewTicket(4, 7) {
			t.Fatalf("the commit of term 4 got %+v, %v, want Committed at LSN 7 in term 4", r.ans, r.err)
		}
		a.Release(r.ans.Ticket)

		saved = saveIn(a, t.Context(), []commitrequest.Save{{Mark: counterMark("d"), Number: d}})
		synctest.Wait()
		select {
		case err := <-saved:
			t.Fatalf("SaveNumbers of the number of the entry of term 2 at LSN 7 ended with %v when the entry of term 4 at LSN 7 committed", err)
		default:
		}
		j.decide(logentry.NewTicket(2, 7), errEntryLost)
		wantReason(t, "SaveNumbers whose entry is lost", <-saved, reasons.LeaderUnavailable)

		e := take(t, a, s, "e", 100)
		saved = saveIn(a, t.Context(), []commitrequest.Save{{Mark: counterMark("e"), Number: e}})
		synctest.Wait()
		j.decide(logentry.NewTicket(4, 8), fmt.Errorf("the node lost the leadership: %w", errCommitUnknown))
		wantReason(t, "SaveNumbers whose entry the journal cannot tell", <-saved, reasons.LeaderUnavailable)

		if ctxs := a.StopWaiting(); len(ctxs) != 0 {
			t.Fatalf("StopWaiting returned %d contexts after the saves ended, want none", len(ctxs))
		}
	})
}
