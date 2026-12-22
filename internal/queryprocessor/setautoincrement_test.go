package queryprocessor

import (
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// counterRows returns the rows of system.auto_increments that a Query with
// the tenant tn reads, with CROSS TENANT when cross is true, as (table,
// column, tenant_type, tenant, last_value).
func counterRows(t *testing.T, l *Processor, tn tenant.Key, cross bool) [][]types.Value {
	t.Helper()
	sql := "SELECT table_name, column_name, tenant_type, tenant, last_value FROM system.auto_increments"
	if cross {
		sql = "CROSS TENANT " + sql
	}
	res := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	if err := l.Query(t.Context(), tn, sql, nil, res); err != nil {
		t.Fatalf("Query %q: %v", sql, err)
	}
	return res.Rows
}

// wantCounterRows fails the test when got does not have the rows want, in
// that order.
func wantCounterRows(t *testing.T, what string, got, want [][]types.Value) {
	t.Helper()
	wantRows(t, what, exec.Result{Rows: got}, want)
}

// counterRow is a row of counterRows of the column id of the table name.
func counterRow(name, tenantType, tn string, last uint64) []types.Value {
	tt, id := types.Null(), types.Null()
	if tn != "" {
		tt, id = str(tenantType), str(tn)
	}
	return row(str(name), str("id"), tt, id, types.Uint64Value(last))
}

// SET AUTO_INCREMENT raises the counter for the later INSERTs of its own
// transaction, and at the commit. A value at the counter or below it, and 0,
// leave the counter. The statement has no rows and no count, and EXPLAIN of
// it reads nothing. system.auto_increments shows the committed counter.
func TestSetAutoIncrementRaisesTheCounterAtTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createCounted))
	wantCounterRows(t, "before a number", counterRows(t, l, tenant.Key{}, false), [][]types.Value{})
	res := batch(t, l,
		step("SET AUTO_INCREMENT ON counted (id) = 100"),
		step("INSERT INTO counted (name) VALUES ('a') RETURNING id"),
		step("SET AUTO_INCREMENT ON public.counted (id) = $p1", i64(50)),
		step("SET AUTO_INCREMENT ON counted (id) = 0"),
		step("INSERT INTO counted (name) VALUES ('b') RETURNING id"),
	)
	if res[0].MatchedCount.IsSome() || res[0].ChangedCount.IsSome() || res[0].Rows != nil || res[0].Columns != nil {
		t.Errorf("the result of SET AUTO_INCREMENT is %+v, want none", res[0])
	}
	wantRows(t, "the INSERT after the raise", res[1], [][]types.Value{{i64(101)}})
	wantRows(t, "the INSERT after the lower values", res[4], [][]types.Value{{i64(102)}})
	wantCounterRows(t, "after the commit", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 102)})

	explained := batch(t, l, step("EXPLAIN SET AUTO_INCREMENT ON counted (id) = 5000"))
	if len(explained[0].Rows) != 0 {
		t.Errorf("EXPLAIN SET AUTO_INCREMENT has the reads %v, want none", explained[0].Rows)
	}
	batch(t, l, step("SET AUTO_INCREMENT ON counted (id) = 1000"))
	wantCounterRows(t, "after the raise alone", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 1000)})
	wantRows(t, "the INSERT of the next batch", batch(t, l, step("INSERT INTO counted (name) VALUES ('c') RETURNING id"))[0], [][]types.Value{{i64(1001)}})
}

// A transaction that does not commit raises no counter: a batch that fails
// after the statement, a dry run, and an interactive transaction that rolls
// back. A raise to the highest number of the column fails the INSERT after
// it with VALUE_OUT_OF_RANGE, and leaves the counter of the other
// transactions below it.
func TestASetAutoIncrementThatDoesNotCommitRaisesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l, step(createCounted))
		batch(t, l, step("INSERT INTO counted (name) VALUES ('a')"))
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{
			step("SET AUTO_INCREMENT ON counted (id) = 500"),
			step("INSERT INTO counted (id, name) VALUES (1, 'twice')"),
		}, nil, nil)
		wantReason(t, "the batch that fails after the raise", err, reasons.UniqueViolation)
		dry, _, err := l.ExecuteBatch(t.Context(), Batch{DryRun: true, Steps: []Step{
			step("SET AUTO_INCREMENT ON counted (id) = 700"),
			step("INSERT INTO counted (name) VALUES ('dry') RETURNING id"),
		},
			Auth: DataBatch(internalcap.MintLoopbackDataTx()),
		})
		if err != nil {
			t.Fatal(err)
		}
		wantRows(t, "the INSERT of the dry run", dry[1], [][]types.Value{{i64(701)}})
		_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{
			step("SET AUTO_INCREMENT ON counted (id) = $p1", i64(math.MaxInt64)),
			step("INSERT INTO counted (name) VALUES ('full')"),
		}, nil, nil)
		wantReason(t, "the INSERT after the raise to the highest number", err, reasons.ValueOutOfRange)
		open := openInteractive(t, l)
		open.execute(t, "SET AUTO_INCREMENT ON counted (id) = 900")
		if err := open.end(Rollback); err != nil {
			t.Fatal(err)
		}
		wantCounterRows(t, "after the transactions that did not commit", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 1)})
		wantRows(t, "the next INSERT", batch(t, l, step("INSERT INTO counted (name) VALUES ('b') RETURNING id"))[0], [][]types.Value{{i64(2)}})
	})
}

// SET AUTO_INCREMENT on a table with a tenant column raises the counter of
// the tenant of the transaction. TRUNCATE TABLE keeps the counter and the
// raise of its transaction, and PURGE TENANT deletes the counter, with the
// raise of its transaction before it.
func TestSetAutoIncrementRaisesTheCounterOfTheTenant(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createTenantType), step(createNotes))
	in := func(name string, steps ...Step) []exec.Result {
		t.Helper()
		tn, err := tkString(l, name)
		if err != nil {
			t.Fatal(err)
		}
		res, err := executeTx(l, t.Context(), tn, steps, nil, nil)
		if err != nil {
			t.Fatalf("the batch of the tenant %s: %v", name, err)
		}
		return res
	}
	insert := step("INSERT INTO notes (body) VALUES ('n') RETURNING id")
	in("a", step("SET AUTO_INCREMENT ON notes (id) = 10"), step("TRUNCATE TABLE notes"))
	wantRows(t, "the INSERT after the raise and TRUNCATE TABLE", in("a", insert)[0], [][]types.Value{{i64(11)}})
	wantRows(t, "the INSERT of another tenant", in("b", insert)[0], [][]types.Value{{i64(1)}})
	in("a", step("SET AUTO_INCREMENT ON notes (id) = 50"), step("PURGE TENANT"))
	wantRows(t, "the INSERT after the raise and PURGE TENANT", in("a", insert)[0], [][]types.Value{{i64(1)}})
	in("a", step("PURGE TENANT"), step("SET AUTO_INCREMENT ON notes (id) = 20"))
	wantRows(t, "the INSERT after PURGE TENANT and the raise", in("a", insert)[0], [][]types.Value{{i64(21)}})
}

// system.auto_increments shows the counters of the tenant of a Query with a
// tenant, the counters without a tenant to a Query without one, and both to
// a CROSS TENANT query. A read-only transaction reads the counters of its
// snapshot in the modes 1 and 2.
func TestSystemAutoIncrementsShowsTheCountersOfTheModeOfTheQuery(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createCounted), step(createTenantType), step(createNotes))
	batch(t, l, step("SET AUTO_INCREMENT ON counted (id) = 7"))
	ta, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	tb, err := tkString(l, "b")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tn tenant.Key
		n  int64
	}{{ta, 3}, {tb, 5}} {
		if _, err := executeTx(l, t.Context(), tc.tn, []Step{step("SET AUTO_INCREMENT ON notes (id) = $p1", i64(tc.n))}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	tenantType := "public.tk_string"
	wantCounterRows(t, "the mode 1", counterRows(t, l, ta, false), [][]types.Value{counterRow("notes", tenantType, "a", 3)})
	wantCounterRows(t, "the mode 2", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 7)})
	got := counterRows(t, l, tenant.Key{}, true)
	if len(got) != 3 {
		t.Fatalf("the mode 3 has the rows %v, want 3", got)
	}
	wantCounterRows(t, "the mode 3 without a tenant", got[:1], [][]types.Value{counterRow("counted", "", "", 7)})
	for _, r := range got[1:] {
		if r[3].AsString() == "a" {
			wantCounterRows(t, "the mode 3 of the tenant a", [][]types.Value{r}, [][]types.Value{counterRow("notes", tenantType, "a", 3)})
		} else {
			wantCounterRows(t, "the mode 3 of the tenant b", [][]types.Value{r}, [][]types.Value{counterRow("notes", tenantType, "b", 5)})
		}
	}

	view := step("SELECT table_name, column_name, tenant_type, tenant, last_value FROM system.auto_increments")
	for _, tc := range []struct {
		tn   tenant.Key
		want [][]types.Value
	}{
		{ta, [][]types.Value{counterRow("notes", tenantType, "a", 3)}},
		{tenant.Key{}, [][]types.Value{counterRow("counted", "", "", 7)}},
	} {
		res, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tc.tn, ReadOnly: true, Steps: []Step{view}, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
		if err != nil {
			t.Fatalf("the read-only batch of the view: %v", err)
		}
		wantRows(t, "the read-only batch of the view", res[0], tc.want)
	}
	for _, b := range []Batch{{Steps: []Step{view}}, {Steps: []Step{view}, DryRun: true}, {Tenant: ta, Steps: []Step{view}}} {
		b.Auth = DataBatch(internalcap.MintLoopbackDataTx())
		_, _, err := l.ExecuteBatch(t.Context(), b)
		wantReason(t, "the view in a batch that may write", err, reasons.InvalidRequest)
	}
}

// SET AUTO_INCREMENT reads no row and no counter: two transactions that
// raise one counter at the same time, and a transaction that inserts
// meanwhile, all commit, and the counter takes the highest raise. It writes
// the column, so a DROP TABLE after its snapshot makes its commit fail with
// OBJECT_NOT_FOUND.
func TestSetAutoIncrementReadsNoKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l, step(createCounted))
		first, second := openInteractive(t, l), openInteractive(t, l)
		first.execute(t, "SET AUTO_INCREMENT ON counted (id) = 30")
		second.execute(t, "SET AUTO_INCREMENT ON counted (id) = 20")
		batch(t, l, step("INSERT INTO counted (name) VALUES ('meanwhile')"))
		if err := first.end(Commit); err != nil {
			t.Fatalf("the commit of the first raise: %v", err)
		}
		if err := second.end(Commit); err != nil {
			t.Fatalf("the commit of the second raise: %v", err)
		}
		wantCounterRows(t, "after both raises", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 30)})

		dropped := openInteractive(t, l)
		dropped.execute(t, "SET AUTO_INCREMENT ON counted (id) = 40")
		batch(t, l, step("DROP TABLE counted"))
		wantReason(t, "the commit after DROP TABLE", dropped.end(Commit), reasons.ObjectNotFound)
	})
}

// A batch that runs alone raises its counter at its commit, as a batch that
// runs with others does: the run holds the token of the Adjudicator, and
// its commit makes the Adjudicator hold the counter through the run. Its
// INSERT after the raise takes a number above it.
func TestABatchThatRunsAloneRaisesItsCounter(t *testing.T) {
	clock := &fixedClock{t0}
	l := startW(t, clock, nil)
	batch(t, l, step(createCounted))
	everyRun := make([][]Step, concurrentRuns)
	for i := range everyRun {
		everyRun[i] = []Step{addTen}
	}
	c := &contender{t: t, l: l, clock: clock, others: everyRun, took: time.Millisecond}
	steps := []Step{addOne, step("SET AUTO_INCREMENT ON counted (id) = 500"), step("INSERT INTO counted (name) VALUES ('alone') RETURNING id")}
	res, err := executeTx(l, t.Context(), tenant.Key{}, steps, c.fit, nil)
	if err != nil {
		t.Fatalf("the batch that runs alone: %v", err)
	}
	if c.alone() != 1 {
		t.Fatalf("the batch ran %+v, want its last run alone", c.runs)
	}
	// Each run that conflicted took a number above the raise, which the
	// counter gives no more.
	if got := res[2].Rows[0][0].AsInt64(); got <= 500 {
		t.Errorf("the INSERT of the run alone took %d, want a number above the raise to 500", got)
	}
	batch(t, l, step("SET AUTO_INCREMENT ON counted (id) = 600"))
	wantCounterRows(t, "after the raises", counterRows(t, l, tenant.Key{}, false), [][]types.Value{counterRow("counted", "", "", 600)})
}

// SET AUTO_INCREMENT writes the counter of its column, so a change of the
// table after its snapshot fails it with OBJECT_NOT_FOUND, as it fails a
// write of the column: an ALTER TABLE that drops the column, and a DROP
// TABLE, also one that creates the table again. An interactive transaction
// fails at its commit, and a batch fails after one run, and does not run
// again into the table created again. No counter shows a raise of them.
func TestSetAutoIncrementAcrossAChangeOfItsTableFails(t *testing.T) {
	p := newEnv(t, true).start(t, &fixedClock{t0})
	const create = "CREATE TABLE seqs (k INT64, seq INT64 AUTO_INCREMENT, PRIMARY KEY (k))"
	raise := step("SET AUTO_INCREMENT ON seqs (seq) = 40")
	for _, tc := range []struct {
		changes []Step
		// kept is true when the table exists after the changes.
		kept bool
	}{
		{[]Step{step("ALTER TABLE seqs DROP COLUMN seq")}, true},
		{[]Step{step("DROP TABLE seqs")}, false},
		{[]Step{step("DROP TABLE seqs"), step(create)}, true},
	} {
		what := tc.changes[0].SQL
		reset := func() {
			if tc.kept {
				batch(t, p, step("DROP TABLE seqs"))
			}
			batch(t, p, step(create))
		}
		batch(t, p, step(create))
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(raise); err != nil {
				return Rollback, err
			}
			batch(t, p, tc.changes...)
			return Commit, nil
		})
		wantReason(t, "an interactive SET AUTO_INCREMENT across "+what, err, reasons.ObjectNotFound)
		if got := counterRows(t, p, tenant.Key{}, false); len(got) != 0 {
			t.Errorf("the counters after an interactive SET AUTO_INCREMENT across %s = %v, want none", what, got)
		}
		reset()
		runs := 0
		_, _, err = p.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{raise},
			Fit: func([]exec.Result) error {
				if runs++; runs == 1 {
					batch(t, p, tc.changes...)
				}
				return nil
			},
			Auth: DataBatch(internalcap.MintLoopbackDataTx())})
		if errorReason(err) != reasons.ObjectNotFound || runs != 1 {
			t.Errorf("a batch SET AUTO_INCREMENT across %s = %v after %d runs, want OBJECT_NOT_FOUND after one", what, err, runs)
		}
		if got := counterRows(t, p, tenant.Key{}, false); len(got) != 0 {
			t.Errorf("the counters after a batch SET AUTO_INCREMENT across %s = %v, want none", what, got)
		}
		if tc.kept {
			batch(t, p, step("DROP TABLE seqs"))
		}
	}
}
