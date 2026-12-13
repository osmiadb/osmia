package boundary_test

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

// readyLeader returns the state of the leadership of l once l is the leader
// and the first entry of its term committed. It fails the test when the
// state changes to another one.
func readyLeader(t *testing.T, l journal.Log) journal.LeaderState {
	t.Helper()
	st, changed := l.LeaderState()
	for !st.Ready {
		if st.Term == 0 {
			t.Fatalf("LeaderState has term 0: %+v", st)
		}
		<-changed
		st, changed = l.LeaderState()
	}
	if !st.Leading {
		t.Fatalf("LeaderState = %+v: ready, and not leading", st)
	}
	return st
}

// TestTellsTheLeadership checks that the Journal tells whether its node is
// the leader, the term, and the LSN up to which a new leader applies before
// it checks commits and answers reads: the last committed LSN before the
// first entry of the term. The tickets of the entries have the term.
func TestTellsTheLeadership(t *testing.T) {
	t.Run("after the open", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.openLog(t)
			st := readyLeader(t, l)
			if st.ReadyLSN != 0 {
				t.Errorf("LeaderState of a log layer with no entries = %+v, want ReadyLSN 0", st)
			}
			for i := 1; i <= 3; i++ {
				ticket := mustAppend(t, l, payload(i))
				if ticket.Term() != st.Term {
					t.Errorf("Append of entry %d gave a ticket of term %d, want the term %d of the leader", i, ticket.Term(), st.Term)
				}
				if err := l.WaitCommitted(t.Context(), ticket); err != nil {
					t.Fatalf("WaitCommitted(%d): %v", ticket.LSN(), err)
				}
			}
			if got, _ := l.LeaderState(); got != st {
				t.Errorf("LeaderState after three commits = %+v, want %+v", got, st)
			}
		})
	})

	t.Run("across a restart", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			if ll.restart == nil {
				t.Skipf("the log layer %s keeps nothing across a restart", ll.name)
			}
			l := ll.openLog(t)
			appendCommitted(t, l, payloads(1, 4)...)
			l = ll.restart(t, l)
			st := readyLeader(t, l)
			if st.ReadyLSN != 4 {
				t.Errorf("LeaderState after a restart with 4 committed entries = %+v, want ReadyLSN 4", st)
			}
		})
	})

	t.Run("at Close", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.openLog(t)
			readyLeader(t, l)
			_, changed := l.LeaderState()
			if err := l.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			// The channel of LeaderState closes at Close: a wait on it
			// returns.
			<-changed
			if st, _ := l.LeaderState(); st.Leading || st.Ready {
				t.Errorf("LeaderState after Close = %+v, want a node that does not lead", st)
			}
		})
	})
}

// TestConfirmsTheLeadershipForARead checks that ReadLSN returns an LSN at
// or after each entry whose commit WaitCommitted reported before the call.
func TestConfirmsTheLeadershipForARead(t *testing.T) {
	forEachLogLayer(t, func(t *testing.T, ll logLayer) {
		l := ll.openLog(t)
		readyLeader(t, l)
		for i := 1; i <= 3; i++ {
			ticket := mustAppend(t, l, payload(i))
			if err := l.WaitCommitted(t.Context(), ticket); err != nil {
				t.Fatalf("WaitCommitted(%d): %v", ticket.LSN(), err)
			}
			lsn, err := l.ReadLSN(t.Context())
			if err != nil {
				t.Fatalf("ReadLSN after the commit of LSN %d: %v", ticket.LSN(), err)
			}
			if lsn < ticket.LSN() {
				t.Errorf("ReadLSN after the commit of LSN %d = %d, want LSN %d or after it", ticket.LSN(), lsn, ticket.LSN())
			}
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if lsn, err := l.ReadLSN(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("ReadLSN with an ended context = %d, %v, want %v", lsn, err, context.Canceled)
		}
	})
}

// TestWaitsForTheEntryOfTheTicket checks that WaitCommitted reports the
// commit of the entry of its ticket only: a ticket of the same LSN in
// another term names another entry.
func TestWaitsForTheEntryOfTheTicket(t *testing.T) {
	forEachLogLayer(t, func(t *testing.T, ll logLayer) {
		l := ll.openLog(t)
		first := mustAppend(t, l, payload(1))
		if err := l.WaitCommitted(t.Context(), first); err != nil {
			t.Fatalf("WaitCommitted(%d): %v", first.LSN(), err)
		}
		for _, other := range []logentry.Term{first.Term() - 1, first.Term() + 1} {
			if err := l.WaitCommitted(t.Context(), logentry.NewTicket(other, first.LSN())); err == nil {
				t.Errorf("WaitCommitted of LSN %d in term %d = nil, and the entry at LSN %d has term %d", first.LSN(), other, first.LSN(), first.Term())
			}
		}
	})
}
