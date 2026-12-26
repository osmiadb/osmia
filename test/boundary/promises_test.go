package boundary_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestAssignsLSNsInTheOrderOfReceipt checks that the Journal gives the
// entries LSNs in the order in which it receives them.
func TestAssignsLSNsInTheOrderOfReceipt(t *testing.T) {
	t.Run("one caller", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			for i := 1; i <= 5; i++ {
				if got := mustAppend(t, l, payload(i)).LSN(); got != logentry.LSN(i) {
					t.Fatalf("Append of entry %d returned LSN %d, want %d", i, got, i)
				}
			}
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, 5)
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(1, payloads(1, 5)))
		})
	})

	t.Run("many callers at once", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			const callers, each = 8, 50
			l := ll.open(t)
			// got[c] holds the LSNs that Append returned to caller c, in the
			// order of its calls.
			got := make([][]logentry.LSN, callers)
			data := func(c, i int) []byte { return fmt.Appendf(nil, "caller %d entry %d", c, i) }
			appends := testworkers.Start(callers, func(c int) error {
				for i := range each {
					res, err := l.Append(t.Context(), data(c, i))
					if err != nil {
						return fmt.Errorf("caller %d: Append of entry %d: %w", c, i, err)
					}
					var ticket logentry.Ticket
					switch v := res.(type) {
					case logentry.Accepted:
						ticket = v.Ticket
					case logentry.Full:
						return fmt.Errorf("caller %d: Append of entry %d returned Full; expected Accepted", c, i)
					default:
						return fmt.Errorf("caller %d: Append of entry %d returned unexpected result %T", c, i, res)
					}
					got[c] = append(got[c], ticket.LSN())
				}
				return nil
			})
			if err := appends.Wait(); err != nil {
				t.Fatal(err)
			}
			// want holds the data of each LSN. Each caller gets increasing
			// LSNs, and no two entries get the same LSN.
			want := make([][]byte, callers*each)
			for c, lsns := range got {
				for i, lsn := range lsns {
					if i > 0 && lsn <= lsns[i-1] {
						t.Fatalf("caller %d got LSN %d for entry %d after LSN %d for entry %d", c, lsn, i, lsns[i-1], i-1)
					}
					if lsn < 1 || int(lsn) > len(want) || want[lsn-1] != nil {
						t.Fatalf("caller %d got LSN %d for entry %d, want a new LSN from 1 to %d", c, lsn, i, len(want))
					}
					want[lsn-1] = data(c, i)
				}
			}
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, logentry.LSN(len(want)))
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(1, want))
		})
	})
}

// TestKeepsCommittedEntries checks that the Journal does not lose an entry
// that it reported as committed.
func TestKeepsCommittedEntries(t *testing.T) {
	t.Run("while the log layer stays open", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			// The caller uses its buffer again after Append. The entry keeps
			// the bytes that Append got.
			buf := []byte("entry 1")
			appendCommitted(t, l, buf)
			copy(buf, "changed")
			appendCommitted(t, l, payloads(2, 4)...)
			if got := l.CommittedLSN(); got != 4 {
				t.Errorf("CommittedLSN = %d, want 4", got)
			}
			first := newRecorder(t, l, 0)
			ru := start(t, l, first)
			ru.wait(t, 4)
			ru.stopCanceled(t)
			first.checkEvents(t, appliedFrom(1, payloads(1, 4)))

			// A second state machine gets every entry again, with the
			// entries that committed while no state machine ran.
			appendCommitted(t, l, payloads(5, 6)...)
			second := newRecorder(t, l, 0)
			ru = start(t, l, second)
			ru.wait(t, 6)
			ru.stopCanceled(t)
			second.checkEvents(t, appliedFrom(1, payloads(1, 6)))
		})
	})

	t.Run("across a restart", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			if ll.restart == nil {
				t.Skipf("the log layer %s keeps nothing across a restart", ll.name)
			}
			l := ll.open(t)
			appendCommitted(t, l, payloads(1, 4)...)
			l = ll.restart(t, l)
			if got := l.CommittedLSN(); got != 4 {
				t.Errorf("CommittedLSN after the restart = %d, want 4", got)
			}
			if got := mustAppend(t, l, payload(5)).LSN(); got != 5 {
				t.Errorf("Append after the restart returned LSN %d, want 5", got)
			}
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, 5)
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(1, payloads(1, 5)))
		})
	})
}

// TestPassesOnlyCommittedEntriesInLSNOrderOnce checks that the Journal
// passes to the State Machine only the committed entries, in LSN order, each
// one once. The recorder reports an entry that is not committed when the Log
// Layer passes it, and an entry that is not the one after the last.
func TestPassesOnlyCommittedEntriesInLSNOrderOnce(t *testing.T) {
	t.Run("entries before and while it runs", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			const callers, each = 4, 25
			l := ll.open(t)
			appendCommitted(t, l, payloads(1, 3)...)
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			var mu sync.Mutex
			want := make(map[logentry.LSN][]byte)
			appends := testworkers.Start(callers, func(c int) error {
				for i := range each {
					data := fmt.Appendf(nil, "caller %d entry %d", c, i)
					res, err := l.Append(t.Context(), data)
					if err != nil {
						return fmt.Errorf("caller %d: Append of entry %d: %w", c, i, err)
					}
					var ticket logentry.Ticket
					switch v := res.(type) {
					case logentry.Accepted:
						ticket = v.Ticket
					case logentry.Full:
						return fmt.Errorf("caller %d: Append of entry %d returned Full; expected Accepted", c, i)
					default:
						return fmt.Errorf("caller %d: Append of entry %d returned unexpected result %T", c, i, res)
					}
					mu.Lock()
					want[ticket.LSN()] = data
					mu.Unlock()
				}
				return nil
			})
			if err := appends.Wait(); err != nil {
				t.Fatal(err)
			}
			last := logentry.LSN(3 + callers*each)
			ru.wait(t, last)
			ru.stopCanceled(t)
			entries := payloads(1, 3)
			for lsn := logentry.LSN(4); lsn <= last; lsn++ {
				entries = append(entries, want[lsn])
			}
			r.checkEvents(t, appliedFrom(1, entries))
		})
	})

	t.Run("an entry that Append refused", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if res, err := l.Append(ctx, []byte("refused")); err == nil {
				t.Fatalf("Append with an ended context returned %#v, want an error", res)
			}
			// The refused entry got no LSN, so the next entry gets LSN 1.
			first := mustAppend(t, l, payload(1))
			if first.LSN() != 1 {
				t.Fatalf("Append after the refused entry returned LSN %d, want 1", first.LSN())
			}
			if err := l.WaitCommitted(t.Context(), first); err != nil {
				t.Fatalf("WaitCommitted(1): %v", err)
			}
			if got := l.CommittedLSN(); got != 1 {
				t.Errorf("CommittedLSN = %d, want 1", got)
			}
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, 1)
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(1, payloads(1, 1)))
		})
	})
}

// TestStartsAStateMachineAfterTheCheckpoint checks that the Journal keeps
// every committed entry after the last checkpoint that it got, and passes to
// a State Machine that starts the entries after its state, in the order in
// which a State Machine that ran from the start got them. A State Machine
// whose state is before the checkpoint gets the entries after its state when
// the Journal still keeps them, or Run fails with corrupted data: the state
// lost what the checkpoint made durable.
func TestStartsAStateMachineAfterTheCheckpoint(t *testing.T) {
	const checkpoint = 4
	// setup appends 8 entries while a first state machine runs, and passes
	// the checkpoint after the sixth. The first state machine gets every
	// entry.
	setup := func(t *testing.T, ll logLayer) journal.Log {
		l := ll.open(t)
		first := newRecorder(t, l, 0)
		ru := start(t, l, first)
		appendCommitted(t, l, payloads(1, 6)...)
		ru.wait(t, 6)
		if err := l.Checkpointed(checkpoint); err != nil {
			t.Fatalf("Checkpointed: %v", err)
		}
		appendCommitted(t, l, payloads(7, 8)...)
		ru.wait(t, 8)
		ru.stopCanceled(t)
		first.checkEvents(t, appliedFrom(1, payloads(1, 8)))
		return l
	}
	cases := []struct {
		name string
		// applied is the LSN up to which the state of the state machine
		// has the entries when it starts.
		applied logentry.LSN
	}{
		{"a state machine that restarts at the checkpoint", checkpoint},
		{"a state machine that restarts after the checkpoint", 6},
		{"a state machine that restarts at the last entry", 8},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			forEachLogLayer(t, func(t *testing.T, ll logLayer) {
				l := setup(t, ll)
				r := newRecorder(t, l, c.applied)
				ru := start(t, l, r)
				ru.wait(t, 8)
				// An entry that commits after the start passes after the
				// others.
				appendCommitted(t, l, payload(9))
				ru.wait(t, 9)
				ru.stopCanceled(t)
				r.checkEvents(t, appliedFrom(c.applied+1, payloads(int(c.applied)+1, 9)))
			})
		})
	}

	t.Run("a state machine before the checkpoint", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			for applied := range logentry.LSN(checkpoint) {
				l := setup(t, ll)
				r := newRecorder(t, l, applied)
				err := journaltest.RunTo(t.Context(), l, r, 8)
				switch {
				case err == nil:
					r.checkEvents(t, appliedFrom(applied+1, payloads(int(applied)+1, 8)))
				case !errors.Is(err, journal.ErrDataCorrupted):
					t.Errorf("Run for a state at LSN %d = %v, want the entries or an error of corrupted data", applied, err)
				default:
					r.checkEvents(t, nil)
				}
			}
		})
	})

	t.Run("a state machine at the checkpoint across a restart", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			if ll.restart == nil {
				t.Skipf("the log layer %s keeps nothing across a restart", ll.name)
			}
			l := ll.restart(t, setup(t, ll))
			r := newRecorder(t, l, checkpoint)
			ru := start(t, l, r)
			ru.wait(t, 8)
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(checkpoint+1, payloads(checkpoint+1, 8)))
		})
	})
}

// TestFailsAsTheInterfaceSays checks the errors that journal.Log gives.
func TestFailsAsTheInterfaceSays(t *testing.T) {
	t.Run("WaitCommitted of a ticket that no entry has", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			first := mustAppend(t, l, payload(1))
			if err := l.WaitCommitted(t.Context(), first); err != nil {
				t.Fatalf("WaitCommitted(%d): %v", first.LSN(), err)
			}
			for _, ticket := range []logentry.Ticket{
				{},
				logentry.NewTicket(first.Term(), 2),
			} {
				if err := l.WaitCommitted(t.Context(), ticket); err == nil {
					t.Errorf("WaitCommitted of LSN %d in term %d = nil, want an error", ticket.LSN(), ticket.Term())
				}
			}
		})
	})

	t.Run("Checkpointed at an LSN after the last committed entry", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			appendCommitted(t, l, payloads(1, 3)...)
			if err := l.Checkpointed(4); err == nil {
				t.Error("Checkpointed after the last committed LSN succeeded, want an error")
			}
			if err := l.Checkpointed(2); err != nil {
				t.Fatalf("Checkpointed at LSN 2: %v", err)
			}
			for _, lsn := range []logentry.LSN{0, 1, 2} {
				if err := l.Checkpointed(lsn); err != nil {
					t.Errorf("Checkpointed at LSN %d after the checkpoint at LSN 2 = %v, want nil", lsn, err)
				}
			}
			// The calls changed nothing: a state machine at the checkpoint
			// gets the entry after it.
			r := newRecorder(t, l, 2)
			ru := start(t, l, r)
			ru.wait(t, 3)
			ru.stopCanceled(t)
			r.checkEvents(t, []event{applied(3, payload(3))})
		})
	})

	t.Run("a second Run while one runs", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			appendCommitted(t, l, payload(1))
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, 1)
			err := l.Run(t.Context(), newRecorder(t, l, 0))
			if err == nil || errors.Is(err, journal.ErrClosed) {
				t.Errorf("the second Run returned %v, want an error that is not ErrClosed", err)
			}
			ru.stopCanceled(t)
		})
	})

	t.Run("Run with a state machine that fails", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			appendCommitted(t, l, payloads(1, 3)...)
			r := newRecorder(t, l, 0)
			r.failAt = 2
			if err := l.Run(t.Context(), r); !errors.Is(err, errApply) {
				t.Fatalf("Run returned %v, want the error of the state machine", err)
			}
			r.checkEvents(t, appliedFrom(1, payloads(1, 1)))
			// The state machine did not apply the entry at LSN 2, so the
			// next Run passes it again.
			ru := start(t, l, r)
			ru.wait(t, 3)
			ru.stopCanceled(t)
			r.checkEvents(t, appliedFrom(1, payloads(1, 3)))
		})
	})

	t.Run("Run with a state machine ahead of the log", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			appendCommitted(t, l, payload(1))
			err := l.Run(t.Context(), newRecorder(t, l, 2))
			if err == nil || errors.Is(err, journal.ErrClosed) {
				t.Errorf("Run returned %v, want an error that is not ErrClosed", err)
			}
		})
	})

	t.Run("after Close", func(t *testing.T) {
		forEachLogLayer(t, func(t *testing.T, ll logLayer) {
			l := ll.open(t)
			first := mustAppend(t, l, payload(1))
			r := newRecorder(t, l, 0)
			ru := start(t, l, r)
			ru.wait(t, 1)
			if err := l.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := ru.Wait(t.Context()); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("the Run at Close returned %v, want ErrClosed", err)
			}
			if res, err := l.Append(t.Context(), payload(2)); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("Append = %#v, %v, want ErrClosed", res, err)
			}
			if err := l.WaitCommitted(t.Context(), first); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("WaitCommitted = %v, want ErrClosed", err)
			}
			if lsn, err := l.ReadLSN(t.Context()); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("ReadLSN = %d, %v, want ErrClosed", lsn, err)
			}
			if err := l.Run(t.Context(), newRecorder(t, l, 0)); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
			if err := l.Checkpointed(1); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("Checkpointed = %v, want ErrClosed", err)
			}
			if err := l.Close(); !errors.Is(err, journal.ErrClosed) {
				t.Errorf("the second Close = %v, want ErrClosed", err)
			}
		})
	})
}
