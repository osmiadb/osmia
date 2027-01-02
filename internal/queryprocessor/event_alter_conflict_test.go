package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
)

// eventsLater makes an event of EMIT visible an hour after the commit, so
// that scheduled_events() reads it.
const eventsLater = " VISIBLE AFTER 1h"

// A transaction that emitted an event with a value of a column of the
// events of a Stream, which an ALTER STREAM after its snapshot dropped,
// fails with OBJECT_NOT_FOUND, as an EMIT after the drop would: an
// interactive transaction at its commit, and a batch, which the server does
// not run again. A transaction that used the DEFAULT of a column that the
// change changed, or that read a column that the change dropped, and wrote,
// fails with TX_CONFLICT. No event of them shows.
func TestATransactionAcrossAnAlterOfTheEventsCommitsInTheOrderOfTheCommits(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM ev (k INT64, v STRING DEFAULT 'x', d Nullable(INT64), e Nullable(INT64), f Nullable(INT64))"))
	across := func(what string, steps []string, change string, want reasons.Error) {
		t.Helper()
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			for _, sql := range steps {
				if _, err := it.Execute(step(sql)); err != nil {
					return Rollback, err
				}
			}
			batch(t, p, step("ALTER STREAM ev "+change))
			return Commit, nil
		})
		if got := errorReason(err); got != want {
			t.Errorf("a transaction that %s = %v, want %s", what, err, want.Reason())
		}
	}
	across("wrote a dropped column", []string{"EMIT INTO ev (k, v, d) VALUES (1, 'b', 5)" + eventsLater}, "DROP COLUMN d", reasons.ObjectNotFound)
	across("left out the column whose DEFAULT changed", []string{"EMIT INTO ev (k) VALUES (2)" + eventsLater}, "ALTER COLUMN v SET DEFAULT 'y'", reasons.TxConflict)
	across("read a dropped column and wrote", []string{"SELECT * FROM scheduled_events(ev)", "EMIT INTO ev (k, v) VALUES (3, 'c')" + eventsLater}, "DROP COLUMN e", reasons.TxConflict)

	runs := 0
	_, _, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT INTO ev (k, v, f) VALUES (4, 'd', 6)" + eventsLater)},
		Fit: func([]exec.Result) error {
			runs++
			if runs == 1 {
				batch(t, p, step("ALTER STREAM ev DROP COLUMN f"))
			}
			return nil
		},
		Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	if errorReason(err) != reasons.ObjectNotFound || runs != 1 {
		t.Errorf("a batch that wrote a dropped column = %v after %d runs, want OBJECT_NOT_FOUND after one", err, runs)
	}
	if got := query(t, p, "SELECT k FROM scheduled_events(ev)"); len(got.Rows) != 0 {
		t.Errorf("the events after the transactions that failed = %v, want none", got.Rows)
	}
}

// Across DROP STREAM, DROP QUEUE, or DROP EVENT, an interactive transaction
// that emitted fails with OBJECT_NOT_FOUND, one that read the events and wrote
// another table fails with TX_CONFLICT and writes nothing, and one that only
// read commits.
func TestATransactionAcrossADropOfTheEvents(t *testing.T) {
	streamProc := newEnv(t, true).start(t, &fixedClock{t0})
	eventProc, _ := startEventProcessorWithClock(t, newEventWallClock(t0))
	for _, tc := range []struct {
		kind      string
		proc      *Processor
		emitSQL   string
		readStmts []string
		onlyRead  string
	}{
		{kind: "STREAM", proc: streamProc, emitSQL: "EMIT INTO ev (k) VALUES (3)" + eventsLater, readStmts: []string{"SELECT * FROM scheduled_events(ev)"}, onlyRead: "SELECT * FROM scheduled_events(ev)"},
		{kind: "QUEUE", proc: streamProc, emitSQL: "EMIT INTO ev (k) VALUES (3)" + eventsLater, readStmts: []string{"SELECT * FROM scheduled_events(ev)"}, onlyRead: "SELECT * FROM scheduled_events(ev)"},
		{kind: "EVENT", proc: eventProc, emitSQL: "EMIT INTO ev (k) VALUES (3)", readStmts: []string{"SELECT * FROM ev", "SELECT count(*) FROM ev", "EXPLAIN SELECT * FROM ev"}, onlyRead: "SELECT * FROM ev"},
	} {
		p := tc.proc
		create := "CREATE " + tc.kind + " ev (k INT64)"
		batch(t, p, step(create), step("CREATE TABLE evp (code STRING, PRIMARY KEY (code))"))
		dropped := func(what string, steps []string, want reasons.Error) {
			t.Helper()
			err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
				for _, sql := range steps {
					if _, err := it.Execute(step(sql)); err != nil {
						return Rollback, err
					}
				}
				batch(t, p, step("DROP "+tc.kind+" ev"))
				return Commit, nil
			})
			if got := errorReason(err); got != want {
				t.Errorf("a transaction of the %s that %s = %v, want %s", tc.kind, what, err, want.Reason())
			}
			batch(t, p, step(create))
		}
		dropped("emitted", []string{tc.emitSQL}, reasons.ObjectNotFound)
		for _, readSQL := range tc.readStmts {
			dropped("read the events via "+readSQL+" and wrote another table", []string{readSQL, "INSERT INTO evp (code) VALUES ('a')"}, reasons.TxConflict)
			if got := query(t, p, "SELECT code FROM evp"); len(got.Rows) != 0 {
				t.Errorf("the rows of evp after TX_CONFLICT (%s %s) = %v, want none", tc.kind, readSQL, got.Rows)
			}
		}
		dropped("only read the events", []string{tc.onlyRead}, reasons.Error{})
		batch(t, p, step("DROP "+tc.kind+" ev"), step("DROP TABLE evp"))
	}
}
