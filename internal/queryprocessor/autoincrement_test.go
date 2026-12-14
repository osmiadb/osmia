package queryprocessor

import (
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The table of the tests of the counters: id takes the numbers.
const createCounted = "CREATE TABLE counted (id INT64 AUTO_INCREMENT, name STRING, PRIMARY KEY (id))"

// ids returns the values of the column id of the rows of counted, in the
// order of id.
func ids(t *testing.T, l *Processor) []int64 {
	t.Helper()
	var out []int64
	for _, r := range query(t, l, "SELECT id FROM counted ORDER BY id").Rows {
		out = append(out, r[0].AsInt64())
	}
	return out
}

// wantIDs fails the test when the rows of counted do not have the ids want.
func wantIDs(t *testing.T, what string, l *Processor, want ...int64) {
	t.Helper()
	got := ids(t, l)
	if len(got) != len(want) {
		t.Errorf("%s: the rows have the ids %v, want %v", what, got, want)
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s: the rows have the ids %v, want %v", what, got, want)
			return
		}
	}
}

// An INSERT that does not write an AUTO_INCREMENT column gives each row the
// next number of the counter, from 1, in the order of the rows. A value that
// an INSERT writes itself raises the counter when it is at the counter or
// above it, and the next numbers follow it.
func TestAnAutoIncrementColumnNumbersTheRowsFromOne(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createCounted))
	res := batch(t, l,
		step("INSERT INTO counted (name) VALUES ('a'), ('b') RETURNING id"),
		step("INSERT INTO counted (name) SELECT name FROM counted ORDER BY id"),
	)
	wantRows(t, "RETURNING", res[0], [][]types.Value{{i64(1)}, {i64(2)}})
	wantIDs(t, "after the first rows", l, 1, 2, 3, 4)
	batch(t, l,
		step("INSERT INTO counted (id, name) VALUES (10, 'x')"),
		step("INSERT INTO counted (id, name) VALUES (7, 'y')"),
		step("INSERT INTO counted (name) VALUES ('z')"),
	)
	wantIDs(t, "after the written values", l, 1, 2, 3, 4, 7, 10, 11)
}

// The counter of a table with a tenant column is a counter of each tenant,
// from 1.
func TestEachTenantNumbersItsRowsFromOne(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE notes (tenant_id tk_string, id INT64 AUTO_INCREMENT, body STRING, PRIMARY KEY (tenant_id, id)) TENANT KEY (tenant_id)"))
	for _, name := range []string{"ta", "tb", "ta"} {
		tn, err := tkString(l, name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(l, t.Context(), tn, []Step{step("INSERT INTO notes (body) VALUES ('n')")}, nil, nil); err != nil {
			t.Fatalf("INSERT of the tenant %s: %v", name, err)
		}
	}
	got := query(t, l, "CROSS TENANT SELECT tenant_id, id FROM notes ORDER BY tenant_id, id")
	wantRows(t, "the rows of the tenants", got, [][]types.Value{
		{str("ta"), i64(1)}, {str("ta"), i64(2)}, {str("tb"), i64(1)},
	})

	// A row of another tenant fails before it takes a number of the
	// counter of that tenant.
	ta, err := tkString(l, "ta")
	if err != nil {
		t.Fatal(err)
	}
	_, err = executeTx(l, t.Context(), ta, []Step{step("INSERT INTO notes (tenant_id, body) VALUES ('tb', 'n')")}, nil, nil)
	wantReason(t, "an INSERT of a row of another tenant", err, reasons.TenantMismatch)
	tb, err := tkString(l, "tb")
	if err != nil {
		t.Fatal(err)
	}
	res, err := executeTx(l, t.Context(), tb, []Step{step("INSERT INTO notes (body) VALUES ('n') RETURNING id")}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantRows(t, "the next number of the tenant tb", res[0], [][]types.Value{{i64(2)}})
}

// last_insert_value() gives the value of a column of the last row that the
// transaction added to the table, also a column without AUTO_INCREMENT. A
// transaction that added no row to the table gets INVALID_REQUEST.
func TestLastInsertValueGivesTheLastRowOfTheTransaction(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createCounted), step("CREATE TABLE lines (id INT64 AUTO_INCREMENT, parent INT64, name STRING, PRIMARY KEY (id))"))
	res := batch(t, l,
		step("INSERT INTO counted (name) VALUES ('a'), ('b')"),
		step("INSERT INTO lines (parent, name) VALUES (last_insert_value(counted.id), last_insert_value(public.counted.name))"),
		step("SELECT last_insert_value(counted.id) AS c, last_insert_value(lines.id) AS l, last_insert_value(lines.parent) AS p"),
	)
	wantRows(t, "the last rows", res[2], [][]types.Value{{i64(2), i64(1), i64(2)}})
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("SELECT last_insert_value(counted.id) AS c")}, nil, nil)
	wantReason(t, "last_insert_value() in a batch that added no row", err, reasons.InvalidRequest)
}

// A batch that the server runs again takes new numbers: the numbers of the
// run that conflicted are never given again.
func TestABatchThatRunsAgainTakesNewNumbers(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createCounted))
	batch(t, l, step("INSERT INTO counted (name) VALUES ('first')"))
	// The batch reads the row that the other batch changes after the read,
	// so its first run conflicts.
	runs := 0
	fit := func([]exec.Result) error {
		if runs++; runs == 1 {
			batch(t, l, step("UPDATE counted SET name = 'changed' WHERE id = 1"))
		}
		return nil
	}
	steps := []Step{step("SELECT * FROM counted"), step("INSERT INTO counted (name) VALUES ('again')")}
	if _, err := executeTx(l, t.Context(), tenant.Key{}, steps, fit, nil); err != nil {
		t.Fatalf("the batch that conflicts once: %v", err)
	}
	if runs != 2 {
		t.Fatalf("the batch ran %d times, want 2", runs)
	}
	wantIDs(t, "after the batch ran again", l, 1, 3)
}

// A batch that runs alone takes its numbers through the run, which holds the
// token that the Adjudicator needs to append an entry that makes room for a
// counter. Its numbers follow those of the runs before it. The row takes
// two numbers: its AUTO_INCREMENT number and its row ID.
func TestABatchThatRunsAloneTakesItsNumbersThroughTheRun(t *testing.T) {
	clock := &fixedClock{t0}
	l := startW(t, clock, nil)
	batch(t, l, step(createCounted))
	everyRun := make([][]Step, concurrentRuns)
	for i := range everyRun {
		everyRun[i] = []Step{addTen}
	}
	c := &contender{t: t, l: l, clock: clock, others: everyRun, took: time.Millisecond}
	steps := []Step{addOne, step("INSERT INTO counted (name) VALUES ('alone') RETURNING id")}
	res, err := executeTx(l, t.Context(), tenant.Key{}, steps, c.fit, nil)
	if err != nil {
		t.Fatalf("the batch that runs alone: %v", err)
	}
	if c.alone() != 1 {
		t.Fatalf("the batch ran %+v, want its last run alone", c.runs)
	}
	if n := l.adj.(*testAdjudicator).aloneNumbers.Load(); n != 2 {
		t.Errorf("the run alone took %d numbers through the run, want 2", n)
	}
	wantRows(t, "the number of the run alone", res[1], [][]types.Value{{i64(int64(concurrentRuns) + 1)}})
}

// Two transactions that insert at the same time take different numbers, and
// both commit: the counter is no read of a transaction. A transaction that
// ends with no commit gives back no number.
func TestConcurrentInsertsTakeDifferentNumbersAndNoNumberIsGivenAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l, step(createCounted))
		first := openInteractive(t, l)
		second := openInteractive(t, l)
		wantRows(t, "the first INSERT", first.execute(t, "INSERT INTO counted (name) VALUES ('1') RETURNING id"), [][]types.Value{{i64(1)}})
		wantRows(t, "the second INSERT", second.execute(t, "INSERT INTO counted (name) VALUES ('2') RETURNING id"), [][]types.Value{{i64(2)}})
		if err := second.end(Commit); err != nil {
			t.Fatalf("the commit of the second transaction: %v", err)
		}
		if err := first.end(Commit); err != nil {
			t.Fatalf("the commit of the first transaction: %v", err)
		}
		wantIDs(t, "after both commits", l, 1, 2)

		rolled := openInteractive(t, l)
		wantRows(t, "the INSERT that rolls back", rolled.execute(t, "INSERT INTO counted (name) VALUES ('x') RETURNING id"), [][]types.Value{{i64(3)}})
		if err := rolled.end(Rollback); err != nil {
			t.Fatalf("the rollback: %v", err)
		}
		batch(t, l, step("INSERT INTO counted (name) VALUES ('after the rollback')"))
		wantIDs(t, "after the rollback", l, 1, 2, 4)
	})
}

// A new term of a leader gives no number of a committed row, and no number
// that an interactive transaction showed before it, also when that
// transaction did not commit.
func TestANewTermGivesNoNumberOfTheTermBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l, step(createCounted))
		batch(t, l, step("INSERT INTO counted (name) VALUES ('a'), ('b')"))
		next := startLeader(t, e)
		batch(t, next, step("INSERT INTO counted (name) VALUES ('c')"))
		wantIDs(t, "after the commits of two terms", next, 1, 2, 3)

		shown := openInteractive(t, next)
		wantRows(t, "the number that the transaction shows", shown.execute(t, "INSERT INTO counted (name) VALUES ('shown') RETURNING id"), [][]types.Value{{i64(4)}})
		// The save of the number waits for the commit of its entry, and a
		// leader starts after the State Machine applied every committed
		// entry, as the node starts it.
		if err := e.run.WaitApplied(t.Context(), e.log.CommittedLSN()); err != nil {
			t.Fatal(err)
		}
		last := startLeader(t, e)
		if err := shown.end(Rollback); err != nil {
			t.Fatalf("the rollback of the shown number: %v", err)
		}
		batch(t, last, step("INSERT INTO counted (name) VALUES ('d')"))
		if got := ids(t, last); got[len(got)-1] <= 4 {
			t.Errorf("the third term gave the number %d, and a transaction of the term before showed 4", got[len(got)-1])
		}
	})
}

// TRUNCATE TABLE keeps the counters, and PURGE TENANT deletes the counters
// of its tenant, which then numbers its rows from 1 again. The counters of
// the other tenants stay.
func TestPurgeTenantDeletesTheCountersOfTheTenantAndTruncateKeepsThem(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE notes (tenant_id tk_string, id INT64 AUTO_INCREMENT, body STRING, PRIMARY KEY (tenant_id, id)) TENANT KEY (tenant_id)"))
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
	in("a", insert, insert)
	in("b", insert)
	in("a", step("TRUNCATE TABLE notes"))
	wantRows(t, "the INSERT after TRUNCATE TABLE", in("a", insert)[0], [][]types.Value{{i64(3)}})
	in("a", step("PURGE TENANT"))
	wantRows(t, "the INSERT after PURGE TENANT", in("a", insert)[0], [][]types.Value{{i64(1)}})
	wantRows(t, "the INSERT of the other tenant", in("b", insert)[0], [][]types.Value{{i64(2)}})
}

// createNotes creates the table notes, whose counter is a counter of each
// tenant.
// createTenantType creates the tenant type of the tenant column of notes.
const createTenantType = "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"

const createNotes = "CREATE TABLE notes (tenant_id tk_string, id INT64 AUTO_INCREMENT, body STRING, PRIMARY KEY (tenant_id, id)) TENANT KEY (tenant_id)"

// A PURGE TENANT that commits after the snapshot of a transaction deletes
// the counter of the tenant, which gives its numbers from 1 again, while the
// snapshot still has the rows of the tenant with those numbers. The
// transaction cannot commit, so a number that it takes there fails it with
// TX_CONFLICT, and not with UNIQUE_VIOLATION on the rows of its snapshot.
func TestATransactionThatTakesANumberAfterAPurgeOfTheCounterConflicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		l := startLeader(t, e)
		batch(t, l, step(createTenantType), step(createNotes))
		ta, err := tkString(l, "a")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := executeTx(l, t.Context(), ta, []Step{step("INSERT INTO notes (body) VALUES ('x'), ('y')")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		old := openInteractiveIn(t, l, ta)
		wantRows(t, "the rows of the snapshot", old.execute(t, "SELECT count(*) FROM notes"), [][]types.Value{{i64(2)}})
		if _, err := executeTx(l, t.Context(), ta, []Step{step("PURGE TENANT")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		old.in <- openStep{sql: "INSERT INTO notes (body) VALUES ('z')"}
		wantReason(t, "the INSERT after the purge of the counter", (<-old.out).err, reasons.TxConflict)
		wantReason(t, "the end of the transaction", old.end(Rollback), reasons.TxConflict)
		res, err := executeTx(l, t.Context(), ta, []Step{step("INSERT INTO notes (body) VALUES ('z') RETURNING id")}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := res[0].Rows[0][0].AsInt64(); got < 1 {
			t.Errorf("the INSERT after the purge took the number %d", got)
		}
	})
}

// A batch whose run takes a number after a PURGE TENANT of the tenant of the
// row deleted the counter after the snapshot of the run runs again from a
// new snapshot, which has no row of the tenant, and commits.
func TestABatchThatTakesANumberAfterAPurgeOfTheCounterRunsAgain(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createTenantType), step(createNotes))
	ta, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), ta, []Step{step("INSERT INTO notes (body) VALUES ('x'), ('y')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	l.adj.(*testAdjudicator).beforeTake = func() {
		if _, err := executeTx(l, t.Context(), ta, []Step{step("PURGE TENANT")}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	res, err := executeTx(l, t.Context(), ta, []Step{step("INSERT INTO notes (body) VALUES ('z') RETURNING id")}, nil, nil)
	if err != nil {
		t.Fatalf("the batch that takes a number after the purge of the counter: %v", err)
	}
	got := query(t, l, "CROSS TENANT SELECT tenant_id, id FROM notes")
	wantRows(t, "the rows after the batch", got, [][]types.Value{{str("a"), res[0].Rows[0][0]}})
}

// wantRows fails the test when res does not have the rows want, in that
// order.
func wantRows(t *testing.T, what string, res exec.Result, want [][]types.Value) {
	t.Helper()
	if !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("%s: the rows are %v, want %v", what, res.Rows, want)
	}
}

// openTx is an interactive transaction that runs the statements that the
// test sends, one at a time, in a goroutine of a bubble of synctest.
type openTx struct {
	in   chan openStep
	out  chan openResult
	done chan error
}

// openStep is a statement for an openTx, or its end when sql is empty.
type openStep struct {
	sql string
	end End
}

// openResult is the result of a statement of an openTx.
type openResult struct {
	res exec.Result
	err error
}

// openInteractive begins an interactive transaction on l, which waits for
// the statements of the test. The test calls it in a bubble of synctest.
func openInteractive(t *testing.T, l *Processor) *openTx {
	return openInteractiveIn(t, l, tenant.Key{})
}

func openInteractiveIn(t *testing.T, l *Processor, tn tenant.Key) *openTx {
	o := &openTx{in: make(chan openStep), out: make(chan openResult), done: make(chan error, 1)}
	//testcheck:allow each caller runs in a bubble of testing/synctest, which waits for the goroutine
	go func() {
		o.done <- l.Transaction(t.Context(), Begin{Tenant: tn}, func(it *Interactive) (End, error) {
			for s := range o.in {
				if s.sql == "" {
					return s.end, nil
				}
				res, err := it.Execute(step(s.sql))
				o.out <- openResult{res: res, err: err}
			}
			return Rollback, nil
		})
	}()
	return o
}

// execute runs the statement sql in o, and fails the test when it fails.
func (o *openTx) execute(t *testing.T, sql string) exec.Result {
	t.Helper()
	o.in <- openStep{sql: sql}
	r := <-o.out
	if r.err != nil {
		t.Fatalf("%s: %v", sql, r.err)
	}
	return r.res
}

// end ends o with end, and returns the error of Transaction.
func (o *openTx) end(end End) error {
	o.in <- openStep{end: end}
	return <-o.done
}
