package queryprocessor

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// receiptIn returns the receipt that the first row of the result of the
// statement step of a batch returns in its first column.
func receiptIn(t *testing.T, l *Processor, sql string) types.Value {
	t.Helper()
	res := batch(t, l, step(sql))
	if len(res[0].Rows) != 1 || res[0].Rows[0][0].IsNull() {
		t.Fatalf("%s returned %v, want a receipt", sql, res[0].Rows)
	}
	return res[0].Rows[0][0]
}

// A batch that runs alone reads the names of the scheduled events on its
// snapshot, before the entry that makes the due events of its Stream
// visible ahead of its own entry. An EMIT that found the name taken there,
// and ignores the conflict, emits nothing, though the name is free when the
// Adjudicator applies the request: the transaction decides, and the request
// has no event for the EMIT.
func TestARunAloneDecidesTheNamesOnItsSnapshot(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s"))
	batch(t, l, step("EMIT INTO s TYPE 'first' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED 'n'"))
	c.now = t0.Add(time.Hour)
	steps := []Step{
		step("EMIT INTO s TYPE 'second' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED 'n' ON CONFLICT IGNORE"),
		step("EMIT INTO s TYPE 'other' PAYLOAD X''"),
	}
	res, err := l.runAlone(t.Context(), batchRun{req: newRequest(t.Context(), tenant.ID{}), parsed: parseSteps(t, steps), steps: steps})
	if err != nil || res[0].Count != 0 || res[1].Count != 1 {
		t.Fatalf("the batch that ran alone = %v, %v, want the counts 0 and 1", res, err)
	}
	if n := eventCount(t, l, tenant.ID{}, "SELECT * FROM s WHERE type = 'first'"); n != 1 {
		t.Errorf("the stream has %d visible events of the type first, want the 1 that became visible", n)
	}
	if n := eventCount(t, l, tenant.ID{}, "SELECT * FROM s"); n != 2 {
		t.Errorf("the stream has %d visible events, want the 2 of the types first and other", n)
	}
	if res := batch(t, l, steps[0]); res[0].Count != 1 {
		t.Errorf("the EMIT of the name after the event became visible has the count %d, want 1", res[0].Count)
	}
}

// An EMIT with a name reads the key of the name: a commit after the
// snapshot that adds, cancels, or makes visible a scheduled event with the
// name conflicts with the transaction, whether the EMIT emitted its event or
// ignored it. The commit of the transaction itself makes the due events of
// the Stream visible in an entry before its own, and conflicts with it. A
// commit on another name does not conflict.
func TestANamedEmitConflictsWithTheCommitsOnItsName(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	named := func(name, extra string) Step {
		return step("EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED ? "+extra, types.StringValue(name))
	}
	id := 0
	// check runs read in a transaction that also writes a row, then
	// between, and then commits the transaction.
	check := func(name string, read Step, between func(), conflict bool) {
		t.Run(name, func(t *testing.T) {
			tx := begin(t, l)
			id++
			runInTenant(t, l, tx, tenant.ID{}, read, step("INSERT INTO w (id) VALUES (?)", types.Int64Value(int64(id))))
			between()
			err := l.commit(t.Context(), tx, l.adj.Commit)
			if _, ok := errors.AsType[conflictError](err); ok != conflict || !ok && err != nil {
				t.Errorf("the commit = %v, want a conflict %t", err, conflict)
			}
		})
	}
	check("an EMIT of the name", named("free", ""), func() { batch(t, l, named("free", "")) }, true)
	check("an EMIT of another name", named("mine", ""), func() { batch(t, l, named("yours", "")) }, false)
	receipt := receiptIn(t, l, "EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED 'held' RETURNING receipt")
	check("a CANCEL of the event with the name", named("held", "ON CONFLICT IGNORE"), func() { batch(t, l, step("CANCEL ?", receipt)) }, true)
	batch(t, l, named("due", ""))
	check("the commit makes the event with the name visible", named("due", "ON CONFLICT IGNORE"), func() { c.now = c.now.Add(2 * time.Minute) }, true)
}

// A CANCEL requires that the Stream of its receipt exists at the commit: a
// drop of the Stream after the snapshot makes the receipt invalid, and the
// commit fails with RECEIPT_INVALID. An EMIT of a scheduled event to a
// Stream that a commit after the snapshot dropped fails with
// OBJECT_NOT_FOUND, as any EMIT does.
func TestADropOfTheStreamMakesTheReceiptOfACancelInvalid(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s"), step("CREATE STREAM t"))
	receipt := receiptIn(t, l, "EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt")
	for _, c := range []struct {
		statement Step
		drop      string
		want      reasons.Error
	}{
		{step("CANCEL ?", receipt), "DROP STREAM s", reasons.ReceiptInvalid},
		{step("EMIT INTO t TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"), "DROP STREAM t", reasons.ObjectNotFound},
	} {
		err := l.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(c.statement); err != nil {
				return Rollback, err
			}
			if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step(c.drop)}, nil, nil); err != nil {
				return Rollback, err
			}
			return Commit, nil
		})
		wantReason(t, "the commit of "+c.statement.SQL+" after "+c.drop, err, c.want)
	}
}

// EXPLAIN of an EMIT with a visibility and a name, and of a CANCEL, shows no
// read: the read of the key of a name is no read of a table or of a Stream.
// The reads of the FROM of an EMIT show.
func TestExplainOfAScheduledEmitAndOfACancel(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	for _, c := range []struct {
		sql  string
		rows int
	}{
		{"EXPLAIN EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING receipt", 0},
		{"EXPLAIN CANCEL 'not a receipt'", 0},
		{"EXPLAIN EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AT NOW() NAMED CAST(id AS STRING) FROM w", 1},
	} {
		if res := batch(t, l, step(c.sql)); len(res[0].Rows) != c.rows {
			t.Errorf("%s gave %v, want %d rows", c.sql, res[0].Rows, c.rows)
		}
	}
}

// Each event that an EMIT of a transaction gave a name holds the name for
// the later EMITs of the transaction, whatever its time: no event of the
// transaction is visible before the commit. The commit decides the time.
func TestAnEventOfTheTransactionHoldsItsName(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s"))
	_, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{
		step("EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z' NAMED 'p'"),
		step("EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'p'"),
	}, nil, nil)
	wantReason(t, "the second EMIT of a name in a transaction", err, reasons.NamedEventExists)
	if res := batch(t, l, step("EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z' NAMED 'p'")); res[0].Count != 1 {
		t.Fatalf("the EMIT of a visible event with the name has the count %d, want 1", res[0].Count)
	}
	if res := batch(t, l, step("EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'p'")); res[0].Count != 1 {
		t.Errorf("the EMIT of the name of a visible event has the count %d, want 1", res[0].Count)
	}
}

// The receipt that an EMIT returns in an interactive transaction is the
// receipt that the commit gives the event.
func TestTheReceiptOfAnInteractiveEmitIsTheReceiptOfTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s"))
	var got []types.Value
	var it *Interactive
	err := l.Transaction(t.Context(), Begin{}, func(i *Interactive) (End, error) {
		it = i
		for _, sql := range []string{
			"EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt",
			"EMIT INTO s TYPE 'e' PAYLOAD X'' RETURNING receipt",
		} {
			res, err := i.Execute(step(sql))
			if err != nil {
				return Rollback, err
			}
			got = append(got, res.Rows[0][0])
		}
		return Commit, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	emitted := it.Emitted()
	if len(emitted) != 2 || got[0].IsNull() || got[0].AsString() != emitted[0].Receipt || !got[1].IsNull() || emitted[1].Receipt != "" {
		t.Errorf("the EMITs returned %v, and the commit gave %+v, want the same receipt, and none for the event with no visibility", got, emitted)
	}
}
