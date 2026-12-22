package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// waitingTx is an interactive transaction that waits for the test, as one
// whose server waits for the next message of its client. It runs one INSERT,
// then waits until the test lets it go on, runs one SELECT, and ends with
// end.
type waitingTx struct {
	id  int64
	end End
	// waiting closes when the transaction waits, and next lets it go on.
	waiting, next chan struct{}
	// done receives the error of Transaction.
	done chan error
	// selected is the error of the SELECT after the wait.
	selected error
}

// newWaiting returns a transaction that waits for the test. Its INSERT
// writes the row with the id id into the table t of the tests.
func newWaiting(id int64, end End) *waitingTx {
	return &waitingTx{id: id, end: end, waiting: make(chan struct{}), next: make(chan struct{}), done: make(chan error, 1)}
}

// run is the function of the server of w, which Transaction calls.
func (w *waitingTx) run(tx *Interactive) (End, error) {
	if _, err := tx.Execute(step("INSERT INTO t (id, name, ok) VALUES ($p1, 'w', NULL)", i64(w.id))); err != nil {
		return Rollback, err
	}
	close(w.waiting)
	<-w.next
	_, w.selected = tx.Execute(step("SELECT * FROM t"))
	return w.end, nil
}

// finish lets w go on, and returns the error of Transaction.
func (w *waitingTx) finish() error {
	close(w.next)
	return <-w.done
}

// wantEnded fails the test unless no transaction of l is in progress, and
// no snapshot lives. The metrics m record the number in progress of the
// interactive transactions.
func wantEnded(t *testing.T, what string, l *Processor, m *recordedMetrics) {
	t.Helper()
	m.mu.Lock()
	n := m.inProgress[kindInteractive]
	m.mu.Unlock()
	if n != 0 {
		t.Errorf("%s: metrics record %d interactive transactions in progress, want 0", what, n)
	}
	if n := l.Snapshots().Len(); n != 0 {
		t.Errorf("%s: %d snapshots live, want 0", what, n)
	}
}

// The end of the context of the request aborts an interactive transaction
// that waits for its client at once: it releases its snapshot and its count
// in progress before the server reads the next message. Its next statement
// and its commit fail with the error of the context, and it ends once.
func TestTheEndOfTheContextAbortsAWaitingInteractiveTransactionAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		metrics := newRecordedMetrics()
		l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step(createT))
		ctx, cancel := context.WithCancel(t.Context())
		w := newWaiting(1, Commit)
		go func() { w.done <- l.Transaction(ctx, Begin{Cap: internalcap.MintLoopbackDataTx()}, w.run) }()
		<-w.waiting
		cancel()
		synctest.Wait()
		wantEnded(t, "while the transaction waits after the end of its context", l, metrics)
		if err := w.finish(); !errors.Is(err, context.Canceled) {
			t.Errorf("Transaction = %v, want the end of its context", err)
		}
		if !errors.Is(w.selected, context.Canceled) {
			t.Errorf("the SELECT after the end of the context = %v, want the end of the context", w.selected)
		}
		wantEnded(t, "after the transaction", l, metrics)
		checkRows(t, "SELECT after the transaction", query(t, l, "SELECT * FROM t"), [][]types.Value{})
	})
}

// The commit of another transaction after the limit of the snapshot of an
// interactive transaction that waits for its client aborts it: it releases
// its snapshot and its count in progress. Its next statement and its commit
// fail with SNAPSHOT_EXPIRED, which names the transaction.
func TestACommitPastTheLimitAbortsAWaitingInteractiveTransaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		metrics := newRecordedMetrics()
		c := &setClock{now: t0}
		l, err := startOn(t.Context(), e.log, e.machine.Views(), c, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, step(createT))
		w := newWaiting(1, Commit)
		go func() { w.done <- l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, w.run) }()
		<-w.waiting
		c.set(t0.Add(snapshots.HoldMax + time.Nanosecond))
		batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)"))
		wantEnded(t, "after a commit past the limit of the waiting transaction", l, metrics)
		err = w.finish()
		wantReason(t, "the commit of the transaction past the limit", err, reasons.SnapshotExpired)
		wantReason(t, "the SELECT of the transaction past the limit", w.selected, reasons.SnapshotExpired)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || !strings.HasPrefix(e.Error(), snapshots.HolderTransaction.String()+" ") {
			t.Errorf("the error of the transaction past the limit is %q, want a message that begins with %q", err, snapshots.HolderTransaction.String())
		}
		wantEnded(t, "after the transaction", l, metrics)
		checkRows(t, "SELECT after the transaction", query(t, l, "SELECT * FROM t"), [][]types.Value{row(i64(2), str("b"), types.Null())})
	})
}

// Drain waits for an interactive transaction in progress, which runs its
// statements and commits meanwhile. A new interactive transaction is
// refused with LEADER_UNAVAILABLE, and does not call its function.
func TestDrainWaitsForAnInteractiveTransactionInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step(createT))
		w := newWaiting(1, Commit)
		go func() { w.done <- l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, w.run) }()
		<-w.waiting
		drained := make(chan error, 1)
		go func() { drained <- l.Drain(t.Context()) }()
		synctest.Wait()
		if len(drained) != 0 {
			t.Fatal("Drain returned while an interactive transaction is in progress")
		}
		err := l.Transaction(t.Context(), Begin{Tenant: tenant.Key{}, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
			t.Error("Transaction called its function after Drain began")
			return Rollback, nil
		})
		wantReason(t, "Transaction after Drain began", err, reasons.LeaderUnavailable)
		if err := w.finish(); err != nil || w.selected != nil {
			t.Errorf("the transaction in progress = %v, and its SELECT = %v, want its commit", err, w.selected)
		}
		if err := <-drained; err != nil {
			t.Errorf("Drain = %v after the transaction committed, want nil", err)
		}
	})
}

// abortingAdjudicator answers each commit request with Aborted for its
// reason, as the Adjudicator answers a request that it aborts, and counts
// the requests.
type abortingAdjudicator struct {
	Adjudicator
	reason   commitrequest.Reason
	last     func() logentry.LSN
	requests int
}

func (a *abortingAdjudicator) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	a.requests++
	return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: a.reason, LSN: a.last()}, nil
}

// The commit of an interactive transaction that the Adjudicator aborts fails
// with TX_CONFLICT, for each reason of the abort. The leader sends the
// request once, and does not run the transaction again. The metrics count
// one conflict of the kind INTERACTIVE_TX, and a conflict at the budget of
// the history as such too.
func TestAnAbortedCommitFailsAnInteractiveTransactionWithTxConflict(t *testing.T) {
	for _, c := range []struct {
		name    string
		reason  commitrequest.Reason
		limited int
	}{
		{"conflict", commitrequest.Conflict, 0},
		{"history limit", commitrequest.HistoryLimit, 1},
		{"before the floor", commitrequest.BeforeFloor, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := newRecordedMetrics()
			l := startWith(t, m)
			batch(t, l, step(createT))
			adj := &abortingAdjudicator{Adjudicator: l.adj, reason: c.reason, last: func() logentry.LSN { return mustReadLSN(t, l.journal) }}
			l.adj = adj
			err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
				_, err := tx.Execute(step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
				return Commit, err
			})
			wantReason(t, "the commit that the Adjudicator aborted", err, reasons.TxConflict)
			if adj.requests != 1 {
				t.Errorf("the leader sent %d commit requests, want 1", adj.requests)
			}
			if m.conflicts[kindInteractive] != 1 || m.limited[kindInteractive] != c.limited || m.commits[kindInteractive] != 0 {
				t.Errorf("the metrics count %v conflicts, %v conflicts at the budget of the history, and %v commits, want 1 of %s, %d, and none", m.conflicts, m.limited, m.commits, kindInteractive, c.limited)
			}
			wantEnded(t, "after the abort", l, m)
		})
	}
}
