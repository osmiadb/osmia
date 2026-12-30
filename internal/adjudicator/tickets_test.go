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
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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

func (j *termJournal) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.appendErr != nil {
		return nil, j.appendErr
	}
	j.last++
	t := logentry.NewTicket(j.term, j.last)
	j.took[t] = true
	return logentry.Accepted{Ticket: t}, nil
}

// WaitCommitted waits until the test decides the fate of the entry of
// ticket, or until ctx ends. The end of ctx wakes the wait as a fate does,
// so the wait has one channel, and the fate of the entry wins when both
// came.
func (j *termJournal) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	stop := context.AfterFunc(ctx, j.wake)
	defer stop()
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
		case ctx.Err() != nil:
			return ctx.Err()
		}
		<-changed
	}
}

// wake wakes each wait of WaitCommitted.
func (j *termJournal) wake() {
	j.mu.Lock()
	defer j.mu.Unlock()
	close(j.changed)
	j.changed = make(chan struct{})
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
	return Start(Config{Journal: j, NotLeader: errNotLeader, EntryLost: errEntryLost, Clock: fixedClock{}, Floor: floor, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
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
		if err := a.counters.use(counterMark("read"), 100, s.read("read"), a.locked(t.Context()), func(*counter) {}); err != nil {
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

// A wait for the tickets of a tenant waits for each ticket of the tenant that
// was given before it, and for no other ticket: not for a ticket of another
// tenant, and not for a ticket given after the wait began. A release of a
// ticket that is not held changes nothing.
func TestWaitRefTicketsWaitsForTheEarlierTicketsOfItsTenantOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		tn1 := keyspace.ForTenant(1, "t1")
		tn2 := keyspace.ForTenant(1, "t2")
		if err := a.WaitRefTickets(t.Context(), tn1); err != nil {
			t.Fatalf("WaitRefTickets with no ticket: %v", err)
		}

		other := a.AcquireRefTicket(tn2)
		if err := a.WaitRefTickets(t.Context(), tn1); err != nil {
			t.Fatalf("WaitRefTickets of a tenant while another tenant holds a ticket: %v", err)
		}

		first := a.AcquireRefTicket(tn1)
		second := a.AcquireRefTicket(tn1)
		done := make(chan error, 1)
		go func() { done <- a.WaitRefTickets(t.Context(), tn1) }()
		late := a.AcquireRefTicket(tn1)
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitRefTickets returned while two earlier tickets of its tenant were held")
		}

		a.ReleaseRefTicket(tn1, late, false)
		a.ReleaseRefTicket(tn1, other, false)
		a.ReleaseRefTicket(tn2, first, false)
		a.ReleaseRefTicket(tn1, second, false)
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitRefTickets returned while the first earlier ticket of its tenant was held")
		}

		a.ReleaseRefTicket(tn1, second, false)
		a.ReleaseRefTicket(tn1, first, false)
		synctest.Wait()
		if len(done) != 1 {
			t.Fatal("WaitRefTickets did not return after the earlier tickets of its tenant were released")
		}
		if err := <-done; err != nil {
			t.Fatalf("WaitRefTickets: %v", err)
		}

		late2 := a.AcquireRefTicket(tn1)
		a.ReleaseRefTicket(tn1, late2, false)
		a.ReleaseRefTicket(tn2, other, false)
		if n := len(a.refTickets.queues); n != 0 {
			t.Fatalf("the Adjudicator keeps %d queues of tickets after every ticket was released, want 0", n)
		}
	})
}

// A wait for the tickets of a tenant ends with its context, and leaves no
// queue behind.
func TestWaitRefTicketsEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		tn := keyspace.ForTenant(1, "t1")
		gen := a.AcquireRefTicket(tn)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- a.WaitRefTickets(ctx, tn) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitRefTickets after the end of its context = %v, want context.Canceled", err)
		}
		a.ReleaseRefTicket(tn, gen, false)
		if n := len(a.refTickets.queues); n != 0 {
			t.Fatalf("the Adjudicator keeps %d queues of tickets, want 0", n)
		}
	})
}

// appliedLSNs is the State Machine of a test: a wait for an LSN ends when
// the test applies it.
type appliedLSNs struct {
	mu      sync.Mutex
	applied logentry.LSN
	waits   map[logentry.LSN]chan struct{}
}

func (s *appliedLSNs) wait(lsn logentry.LSN) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waits == nil {
		s.waits = map[logentry.LSN]chan struct{}{}
	}
	c, ok := s.waits[lsn]
	if !ok {
		c = make(chan struct{})
		s.waits[lsn] = c
		if lsn <= s.applied {
			close(c)
		}
	}
	return c
}

// apply applies the entries up to lsn.
func (s *appliedLSNs) apply(lsn logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = lsn
	for l, c := range s.waits {
		if l <= lsn {
			close(c)
			delete(s.waits, l)
		}
	}
}

// A ticket whose commit ended after the Journal took its entry lasts until
// the State Machine applied the entry, also when the context of the commit
// ended first: a wait for the tickets of the tenant waits for the apply.
// It lasts until the term stops when the entry is not applied before. A
// ticket released with no entry ends at once.
func TestARefTicketLastsUntilItsEntryIsApplied(t *testing.T) {
	for _, stop := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			j := newTermJournal(1, 0)
			var sm appliedLSNs
			a := Start(Config{Journal: j, NotLeader: errNotLeader, EntryLost: errEntryLost, Clock: fixedClock{}, WaitApplied: sm.wait, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
			tn := keyspace.ForTenant(1, "t1")
			gen := a.AcquireRefTicket(tn)
			req := write(0, "\x01a")
			req.Tenant, req.RefTicket = tn, gen
			ctx, cancel := context.WithCancel(t.Context())
			out := commitIn(a, ctx, req)
			synctest.Wait()
			cancel()
			r := <-out
			if r.err != nil || r.ans.Kind != Unknown {
				t.Fatalf("the commit whose context ended after the append = %+v, %v, want Unknown", r.ans, r.err)
			}
			a.ReleaseRefTicket(tn, gen, true)

			done := make(chan error, 1)
			go func() { done <- a.WaitRefTickets(t.Context(), tn) }()
			synctest.Wait()
			if len(done) != 0 {
				t.Fatal("WaitRefTickets returned before the State Machine applied the entry of a released ticket")
			}
			if stop {
				a.StopWaiting()
			} else {
				sm.apply(1)
			}
			synctest.Wait()
			if len(done) != 1 {
				t.Fatalf("WaitRefTickets did not return after the end of the ticket (stop %v)", stop)
			}
			if err := <-done; err != nil {
				t.Fatalf("WaitRefTickets: %v", err)
			}
			if n := len(a.refTickets.queues); n != 0 || len(a.refTickets.held) != 0 {
				t.Fatalf("the Adjudicator keeps %d queues and %d held tickets after the end of the ticket, want none", n, len(a.refTickets.held))
			}

			none := a.AcquireRefTicket(tn)
			a.ReleaseRefTicket(tn, none, true)
			if n := len(a.refTickets.queues); n != 0 {
				t.Fatalf("a ticket with no entry lasts after its release in %d queues, want 0", n)
			}
		})
	}
}

// The Adjudicator of the Global Shard rejects a request that makes the data
// of the SHARED tables larger than the limit, after the bytes that the
// applied entries hold and the changes of the entries that it appended after
// them. A request that makes the data no larger commits over the limit.
func TestSharedDataLimitCountsTheAppliedAndTheAppendedEntries(t *testing.T) {
	j := newJournal(0)
	var appliedLSN logentry.LSN
	appliedBytes := int64(90)
	a := Start(Config{Journal: j, Clock: fixedClock{}, SharedData: opt.Some(SharedDataConfig{MaxBytes: 100, Applied: func() (logentry.LSN, int64) { return appliedLSN, appliedBytes }}), DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	grow := func(snapshot logentry.LSN, key string, delta int64) Request {
		req := write(snapshot, key)
		req.SharedDataDelta = delta
		return req
	}
	if ans := commit(t, a, grow(0, "\x01a", 10)); ans.Kind != Committed || ans.LSN != 1 {
		t.Fatalf("a request up to the limit got %+v, want Committed at LSN 1", ans)
	}
	rejected := func(name string, run func() (Answer, error)) {
		t.Helper()
		ans, err := run()
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.SizeLimitExceeded {
			t.Fatalf("%s got %+v, %v, want SIZE_LIMIT_EXCEEDED", name, ans, err)
		}
	}
	rejected("a request one byte over the limit after an appended entry", func() (Answer, error) {
		return a.Commit(t.Context(), grow(1, "\x01b", 1))
	})
	rejected("the request of a run alone over the limit", func() (Answer, error) {
		alone, err := a.Alone(t.Context())
		if err != nil {
			return Answer{}, err
		}
		return alone.Commit(t.Context(), grow(alone.LSN(), "\x01b", 1))
	})
	if n := j.count(); n != 1 {
		t.Fatalf("the journal has %d entries after the rejected requests, want 1", n)
	}
	if ans := commit(t, a, grow(1, "\x01c", 0)); ans.Kind != Committed {
		t.Fatalf("a request that changes no byte over the limit got %+v, want Committed", ans)
	}
	if ans := commit(t, a, grow(2, "\x01d", -5)); ans.Kind != Committed || ans.LSN != 3 {
		t.Fatalf("a request that makes the data smaller got %+v, want Committed at LSN 3", ans)
	}
	// The applied entries up to LSN 2 hold 100 bytes; the entry at LSN 3
	// is appended only.
	appliedLSN, appliedBytes = 2, 100
	if ans := commit(t, a, grow(3, "\x01e", 5)); ans.Kind != Committed {
		t.Fatalf("a request back up to the limit got %+v, want Committed", ans)
	}
	rejected("a request one byte over the limit after the applied entries", func() (Answer, error) {
		return a.Commit(t.Context(), grow(4, "\x01f", 1))
	})
}

// A wait for the tickets of every tenant waits for each ticket that was
// given before it, of each tenant and of each tenant type, and for no
// ticket given after the wait began.
func TestWaitAllRefTicketsWaitsForTheEarlierTicketsOfEveryTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
		if err := a.WaitAllRefTickets(t.Context()); err != nil {
			t.Fatalf("WaitAllRefTickets with no ticket: %v", err)
		}
		tn1 := keyspace.ForTenant(1, "t")
		tn2 := keyspace.ForTenant(2, "t")
		first := a.AcquireRefTicket(tn1)
		second := a.AcquireRefTicket(tn2)
		done := make(chan error, 1)
		go func() { done <- a.WaitAllRefTickets(t.Context()) }()
		synctest.Wait()
		late := a.AcquireRefTicket(tn1)
		a.ReleaseRefTicket(tn1, first, false)
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitAllRefTickets returned while an earlier ticket of another tenant type was held")
		}
		a.ReleaseRefTicket(tn2, second, false)
		synctest.Wait()
		if len(done) != 1 {
			t.Fatal("WaitAllRefTickets did not return after the earlier tickets of every tenant were released, while a later ticket is held")
		}
		if err := <-done; err != nil {
			t.Fatalf("WaitAllRefTickets: %v", err)
		}
		a.ReleaseRefTicket(tn1, late, false)
	})
}
