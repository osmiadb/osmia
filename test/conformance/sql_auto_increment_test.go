package conformance

import (
	"math"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file declare AUTO_INCREMENT columns, insert rows with
// and without their values, and read the numbers back with RETURNING, with
// SELECT, and with last_insert_value().

// The tables of the tests of this file: orders numbers its rows, lines holds
// the number of an order, and notes numbers the rows of each tenant.
const (
	createNumberedOrders = "CREATE TABLE orders (id INT64 AUTO_INCREMENT, item STRING, PRIMARY KEY (id))"
	createNumberedLines  = "CREATE TABLE lines (id INT64 AUTO_INCREMENT, order_id INT64, item STRING, PRIMARY KEY (id))"
	createNumberedNotes  = "CREATE TABLE notes (tenant_id STRING, id INT64 AUTO_INCREMENT, body STRING, TENANT KEY (tenant_id), PRIMARY KEY (tenant_id, id))"
)

// idColumn is the column of the results that return id alone.
var idColumn = []*osmiav1.Column{{Name: "id", Type: "INT64"}}

// An INSERT that does not write an AUTO_INCREMENT column numbers its rows
// from 1, in the order of the rows, and RETURNING returns the numbers. A
// value that an INSERT writes itself raises the counter when it is at the
// counter or above it, and a lower value leaves the counter. A table with
// TENANT KEY numbers the rows of each tenant from 1. last_insert_value()
// returns a column of the last row that the transaction added to a table,
// and fails with INVALID_REQUEST in a transaction that added none. After the
// largest value of the type, an INSERT that needs a number fails with
// VALUE_OUT_OF_RANGE. A column of another type, or one that allows NULL,
// cannot have AUTO_INCREMENT. After a restart, the counter gives numbers
// above the numbers that it gave before.
func TestAutoIncrementNumbersTheRowsOfATableAndOfEachTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createNumberedOrders),
				sqlStep(createNumberedLines),
				sqlStep(createNumberedNotes),
			)
			r := cl.batch(t,
				sqlStep("INSERT INTO orders (item) VALUES ('a'), ('b') RETURNING id"),
				sqlStep("INSERT INTO lines (order_id, item) VALUES (last_insert_value(orders.id), last_insert_value(orders.item))"),
				sqlStep("SELECT last_insert_value(lines.id) AS line, last_insert_value(lines.order_id) AS order_id, last_insert_value(lines.item) AS item"),
			)
			checkResult(t, "INSERT ... RETURNING id", r[0], idColumn, int64Rows(1, 2), true)
			checkResult(t, "last_insert_value()", r[2],
				[]*osmiav1.Column{{Name: "line", Type: "INT64"}, {Name: "order_id", Type: "INT64"}, {Name: "item", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(2), stringValue("b"))}, true)

			cl.batch(t,
				sqlStep("INSERT INTO orders (id, item) VALUES (10, 'x')"),
				sqlStep("INSERT INTO orders (id, item) VALUES (5, 'y')"),
				sqlStep("INSERT INTO orders (item) VALUES ('z')"),
			)
			cl.checkBoth(t, "SELECT id FROM orders", nil, idColumn, int64Rows(1, 2, 5, 10, 11), false)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("SELECT last_insert_value(orders.id) AS id"))

			for _, tn := range []string{"t1", "t2", "t1"} {
				cl.batchIn(t, tn, sqlStep("INSERT INTO notes (body) VALUES ('n')"))
			}
			cl.checkIn(t, "t1", "SELECT id FROM notes", idColumn, int64Rows(1, 2), false)
			cl.checkIn(t, "t2", "SELECT id FROM notes", idColumn, int64Rows(1), false)

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			// A restart can leave a gap of numbers, which depends on the
			// send mode, so the test does not record the number.
			r = cl.mustGenerate(t, sqlStep("INSERT INTO orders (item) VALUES ('after') RETURNING id"))
			if got := r[0].GetRows().GetRows(); len(got) != 1 || got[0].GetValues()[0].GetInt64Value() <= 11 {
				t.Errorf("the INSERT after the earlier numbers returned %v, want a number above 11", got)
			}

			cl.batch(t, sqlStep("INSERT INTO orders (id, item) VALUES (?, 'last')", int64Value(math.MaxInt64)))
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, sqlStep("INSERT INTO orders (item) VALUES ('over')"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE bad (id STRING AUTO_INCREMENT, PRIMARY KEY (id))"))
			cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE bad (id INT64, n Nullable(INT64) AUTO_INCREMENT, PRIMARY KEY (id))"))
		},
	})
}

// Two transactions that insert at the same time take different numbers, in
// the order in which their statements ran, and both commit: the counter is
// no read of a transaction. A transaction that rolls back gives back no
// number, and a later INSERT takes the next one.
func TestConcurrentInsertsTakeDifferentNumbers(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createNumberedOrders))
		first := cl.begin(t, &osmiav1.BeginTx{})
		second := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the INSERT of the first transaction", first.run(t, sqlStep("INSERT INTO orders (item) VALUES ('first') RETURNING id")), idColumn, int64Rows(1), true)
		checkResult(t, "the INSERT of the second transaction", second.run(t, sqlStep("INSERT INTO orders (item) VALUES ('second') RETURNING id")), idColumn, int64Rows(2), true)
		checkResult(t, "the next INSERT of the first transaction", first.run(t, sqlStep("INSERT INTO orders (item) VALUES ('third') RETURNING id")), idColumn, int64Rows(3), true)
		if got := second.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of the second transaction = %v, want committed", got)
		}
		if got := first.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of the first transaction = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT id FROM orders", nil, idColumn, int64Rows(1, 2, 3), false)

		rolled := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the INSERT that rolls back", rolled.run(t, sqlStep("INSERT INTO orders (item) VALUES ('gone') RETURNING id")), idColumn, int64Rows(4), true)
		if got, _ := rolled.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("RollbackTx = %v, want rolled back", got)
		}
		r := cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('after the rollback') RETURNING id"))
		checkResult(t, "the INSERT after the rollback", r[0], idColumn, int64Rows(5), true)
	}))
}

// A number that a transaction showed is never given again, also when the
// transaction rolled back, and after the server stopped without warning.
// Each committed row keeps its number, and the next INSERT takes a higher
// one.
func TestNoNumberIsGivenAgainAfterTheServerStops(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createNumberedOrders))
		cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('a'), ('b')"))
		shown := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the INSERT of the transaction that rolls back", shown.run(t, sqlStep("INSERT INTO orders (item) VALUES ('shown') RETURNING id")), idColumn, int64Rows(3), true)
		if got, _ := shown.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("RollbackTx = %v, want rolled back", got)
		}
		if c.configuration == configSingleNode {
			if err := s.p.proc.Kill(); err != nil {
				t.Fatalf("kill osmia: %v", err)
			}
			if code := s.p.wait(t); code != -1 {
				t.Fatalf("osmia exited with %d after SIGKILL, want -1", code)
			}
			s = startDiskServer(t, []string{"--data-dir", s.dataDir}, nil)
			cl = newClient(t, s, c.entryPoint)
		}
		cl.checkBoth(t, "SELECT id FROM orders", nil, idColumn, int64Rows(1, 2), false)
		r := cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('after') RETURNING id"))
		if got := r[0].GetRows().GetRows(); len(got) != 1 || got[0].GetValues()[0].GetInt64Value() <= 3 {
			t.Errorf("the INSERT after the rollback and the stop returned %v, want a number above 3, which the transaction showed", got)
		}
	}))
}
