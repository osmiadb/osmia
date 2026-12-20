package conformance

import (
	"math"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file declare AUTO_INCREMENT columns, insert rows with
// and without their values, and read the numbers back with RETURNING, with
// SELECT, and across steps with SqlStep.step_params.

// The tables of the tests of this file: orders numbers its rows, lines holds
// the number of an order, and notes numbers the rows of each tenant.
const (
	createNumberedOrders = "CREATE TABLE orders (id INT64 AUTO_INCREMENT, item STRING, PRIMARY KEY (id))"
	createNumberedLines  = "CREATE TABLE lines (id INT64 AUTO_INCREMENT, order_id INT64, item STRING, PRIMARY KEY (id))"
	createNumberedNotes  = "CREATE TABLE notes (tenant_id tk_string, id INT64 AUTO_INCREMENT, body STRING, PRIMARY KEY (tenant_id, id)) TENANT KEY (tenant_id)"
)

// idColumn is the column of the results that return id alone.
var idColumn = []*osmiav1.Column{{Name: "id", Type: "INT64"}}

// An INSERT that does not write an AUTO_INCREMENT column numbers its rows
// from 1, in the order of the rows, and RETURNING returns the numbers. A
// value that an INSERT writes itself raises the counter when it is at the
// counter or above it, and a lower value leaves the counter. A table with
// TENANT KEY numbers the rows of each tenant from 1. Returning columns pass
// across steps through SqlStep.step_params, and calling the retired
// last_insert_value() fails with SQL_SYNTAX. After the
// largest value of the type, an INSERT that needs a number fails with
// VALUE_OUT_OF_RANGE. A column of another type, or one that allows NULL,
// cannot have AUTO_INCREMENT. After a restart, the counter gives numbers
// above the numbers that it gave before.
func TestAutoIncrementNumbersTheRowsOfATableAndOfEachTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createNumberedOrders),
				sqlStep(createNumberedLines),
				sqlStep(createTKString), sqlStep(createNumberedNotes), sqlStep(createSharedCodes),
			)
			r := cl.batch(t,
				sqlStep("INSERT INTO orders (item) VALUES ('a'), ('b') RETURNING id"),
			)
			checkResult(t, "INSERT ... RETURNING id", r[0], idColumn, int64Rows(1, 2), true)

			r = cl.batch(t,
				sqlStep("INSERT INTO orders (id, item) VALUES (10, 'x')"),
				sqlStep("INSERT INTO orders (id, item) VALUES (5, 'y')"),
				sqlStep("INSERT INTO orders (item) VALUES ('z') RETURNING id, item"),
				&osmiav1.SqlStep{
					Sql:        "INSERT INTO lines (order_id, item) VALUES ($order_id, $item) RETURNING id",
					StepParams: map[string]*osmiav1.StepRef{"order_id": refCol(2, "id"), "item": refCol(2, "item")},
				},
				&osmiav1.SqlStep{
					Sql:        "SELECT id AS line, order_id, item FROM lines WHERE id = $line",
					StepParams: map[string]*osmiav1.StepRef{"line": refCol(3, "id")},
				},
			)
			checkResult(t, "RETURNING + step_params", r[4],
				[]*osmiav1.Column{{Name: "line", Type: "INT64"}, {Name: "order_id", Type: "INT64"}, {Name: "item", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(11), stringValue("z"))}, true)
			cl.checkBoth(t, "SELECT id FROM orders", nil, idColumn, int64Rows(1, 2, 5, 10, 11), false)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "7"}}, sqlStep("SELECT last_insert_value(orders.id) AS id"))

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

			cl.batch(t, sqlStep("INSERT INTO orders (id, item) VALUES ($p1, 'last')", int64Value(math.MaxInt64)))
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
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

// The tables of the tests of SET AUTO_INCREMENT: tickets numbers its rows
// with the nominal type seq_no over UINT64, and the SHARED table codes
// numbers its rows.
const (
	createSeqNo       = "CREATE TYPE seq_no AS UINT64"
	createTickets     = "CREATE TABLE tickets (id seq_no AUTO_INCREMENT, note STRING, PRIMARY KEY (id))"
	createSharedCodes = "CREATE TABLE codes (id INT64 AUTO_INCREMENT, code STRING, PRIMARY KEY (id)) SHARED"
)

// counterView is the query of the counter of the column id of a table in
// system.auto_increments, and counterColumns its columns.
const counterView = "SELECT table_name, tenant, last_value FROM system.auto_increments WHERE table_name = $p1"

var counterColumns = []*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "tenant", Type: "Nullable(STRING)"}, {Name: "last_value", Type: "UINT64"}}

// autoIncrementRow is a row of counterView.
func autoIncrementRow(table, tenant string, last uint64) *osmiav1.Row {
	tn := nullValue()
	if tenant != "" {
		tn = stringValue(tenant)
	}
	return values(stringValue(table), tn, uint64Value(last))
}

// SET AUTO_INCREMENT raises the counter of an AUTO_INCREMENT column: the
// later INSERTs of its transaction take the numbers after the value, and
// its commit keeps it, also after a restart. A value at the counter or below
// it, and 0, leave the counter. The value is an expression of the type of
// the column, also of a nominal type, and a parameter takes that type. A
// table with TENANT KEY has a counter for each tenant, which a transaction
// with the tenant raises. A request without a tenant raises the counter of
// a SHARED table, which the queries without a tenant and the CROSS TENANT
// queries show. The statement has no rows and no count, and EXPLAIN of it
// reads nothing. After a raise to the largest value of the
// type, an INSERT that needs a number fails with VALUE_OUT_OF_RANGE.
func TestSetAutoIncrementRaisesTheCounter(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createNumberedOrders), sqlStep(createSeqNo), sqlStep(createTickets),
				sqlStep(createTKString), sqlStep(createNumberedNotes), sqlStep(createSharedCodes),
			)
			r := cl.batch(t,
				sqlStep("SET AUTO_INCREMENT ON orders (id) = 100"),
				sqlStep("INSERT INTO orders (item) VALUES ('a') RETURNING id"),
				sqlStep("SET AUTO_INCREMENT ON public.orders (id) = $p1", int64Value(50)),
				sqlStep("SET AUTO_INCREMENT ON orders (id) = 0"),
				sqlStep("INSERT INTO orders (item) VALUES ('b') RETURNING id"),
			)
			if got := r[0]; got.GetMatchedCount() != 0 || got.GetChangedCount() != 0 || len(got.GetRows().GetRows()) != 0 {
				t.Errorf("the result of SET AUTO_INCREMENT = %v, want no rows and no count", got)
			}
			checkResult(t, "the INSERT after the raise", r[1], idColumn, int64Rows(101), true)
			checkResult(t, "the INSERT after the lower values", r[4], idColumn, int64Rows(102), true)
			if rows := cl.batch(t, sqlStep("EXPLAIN SET AUTO_INCREMENT ON orders (id) = 5000"))[0].GetRows().GetRows(); len(rows) != 0 {
				t.Errorf("EXPLAIN SET AUTO_INCREMENT has the reads %v, want none", rows)
			}
			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 1000"))
			cl.checkQueryParamsIn(t, "", counterView, []*osmiav1.Value{stringValue("orders")}, counterColumns, []*osmiav1.Row{autoIncrementRow("orders", "", 1000)}, false)

			cl.batchIn(t, "t1", sqlStep("SET AUTO_INCREMENT ON notes (id) = 20"))
			cl.checkQueryParamsIn(t, "t1", counterView, []*osmiav1.Value{stringValue("notes")}, counterColumns, []*osmiav1.Row{autoIncrementRow("notes", "t1", 20)}, false)
			r = cl.batchIn(t, "t1", sqlStep("INSERT INTO notes (body) VALUES ('n') RETURNING id"))
			checkResult(t, "the INSERT of the raised tenant", r[0], idColumn, int64Rows(21), true)
			r = cl.batchIn(t, "t2", sqlStep("INSERT INTO notes (body) VALUES ('n') RETURNING id"))
			checkResult(t, "the INSERT of another tenant", r[0], idColumn, int64Rows(1), true)

			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON codes (id) = 70"))
			codes := []*osmiav1.Row{autoIncrementRow("codes", "", 70)}
			cl.checkQueryParamsIn(t, "", counterView, []*osmiav1.Value{stringValue("codes")}, counterColumns, codes, false)
			cl.checkQueryParamsIn(t, "", "CROSS TENANT "+counterView, []*osmiav1.Value{stringValue("codes")}, counterColumns, codes, false)
			r = cl.batch(t, sqlStep("INSERT INTO codes (code) VALUES ('c') RETURNING id"))
			checkResult(t, "the INSERT of the raised SHARED table", r[0], idColumn, int64Rows(71), true)

			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON tickets (id) = $p1", uint64Value(math.MaxUint64-1)), sqlStep("INSERT INTO tickets (note) VALUES ('last')"))
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, sqlStep("INSERT INTO tickets (note) VALUES ('over')"))
			full := cl.executeTx(t, sqlBatch("SET AUTO_INCREMENT ON orders (id) = 9223372036854775807", "INSERT INTO orders (item) VALUES ('over')"))
			checkFailure(t, "the INSERT after the raise to the largest INT64", full, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE", metadata: map[string]string{"stepIndex": "1"}})

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			cl.checkQueryParamsIn(t, "", counterView, []*osmiav1.Value{stringValue("orders")}, counterColumns, []*osmiav1.Row{autoIncrementRow("orders", "", 1000)}, false)
			r = cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('after') RETURNING id"))
			if got := r[0].GetRows().GetRows(); len(got) != 1 || got[0].GetValues()[0].GetInt64Value() <= 1000 {
				t.Errorf("the INSERT after the raise to 1000 returned %v, want a number above 1000", got)
			}
		},
	})
}

// SET AUTO_INCREMENT fails with INVALID_REQUEST in a read-only transaction,
// on a column without AUTO_INCREMENT, on a view of the namespace system, on
// a table with TENANT KEY without a tenant or with a tenant of another
// tenant type, and on a table without TENANT KEY with a tenant, also a
// SHARED table. A table or a column that does not exist fails with
// OBJECT_NOT_FOUND. A value of another type than the column fails with
// TYPE_MISMATCH, also the base type of a nominal type. NULL fails with
// INVALID_VALUE, and a negative value with VALUE_OUT_OF_RANGE.
func TestSetAutoIncrementRejectsWhatIsNotACounter(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the rules are checked before the statement writes; the interactive form sends the same statements"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createNumberedOrders), sqlStep(createSeqNo), sqlStep(createTickets),
				sqlStep(createTKString), sqlStep(createNumberedNotes), sqlStep(createTKInt64), sqlStep(createSharedCodes),
			)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			ro := &osmiav1.ExecuteTxRequest{ReadOnly: true, Steps: sqlSteps("SET AUTO_INCREMENT ON orders (id) = 5")}
			checkFailure(t, "SET AUTO_INCREMENT in a read-only batch", cl.executeTx(t, ro), stepFailure(invalid, 1))
			for _, tc := range []struct {
				tenant, sql string
				want        failure
			}{
				{"", "SET AUTO_INCREMENT ON orders (item) = 5", invalid},
				{"", "SET AUTO_INCREMENT ON system.tables (id) = 5", invalid},
				{"", "SET AUTO_INCREMENT ON notes (id) = 5", invalid},
				{"t1", "SET AUTO_INCREMENT ON orders (id) = 5", invalid},
				{"t1", "SET AUTO_INCREMENT ON codes (id) = 5", invalid},
				{ofType("tk_int64", "7"), "SET AUTO_INCREMENT ON notes (id) = 5", invalid},
				{"", "SET AUTO_INCREMENT ON nope (id) = 5", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.nope"}}},
				{"", "SET AUTO_INCREMENT ON orders (nope) = 5", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.orders.nope"}}},
				{"", "SET AUTO_INCREMENT ON orders (id) = NULL", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"", "SET AUTO_INCREMENT ON orders (id) = -1", failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}},
			} {
				cl.failsIn(t, tc.tenant, tc.want, sqlStep(tc.sql))
			}
			for _, sql := range []string{
				"SET AUTO_INCREMENT ON orders (id) = 'x'",
				"SET AUTO_INCREMENT ON orders (id) = CAST(5 AS UINT64)",
				"SET AUTO_INCREMENT ON tickets (id) = CAST(5 AS UINT64)",
			} {
				checkFailureAt(t, "ExecuteTx of "+sql, cl.executeTx(t, sqlBatch(sql)), failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}, 0)
			}
			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON tickets (id) = 7"), sqlStep("SET AUTO_INCREMENT ON tickets (id) = $p1", uint64Value(8)))
		},
	})
}

// A transaction that does not commit raises no counter: a transaction that
// rolls back, a dry run, and a batch that fails after the statement. Two
// transactions that raise one counter at the same time, and a transaction
// that inserts meanwhile, all commit: the statement reads nothing. The
// counter takes the highest raise.
func TestSetAutoIncrementThatDoesNotCommitRaisesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createNumberedOrders))
		cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('a')"))

		rolled := cl.begin(t, &osmiav1.BeginTx{})
		rolled.run(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 500"))
		if got, _ := rolled.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("RollbackTx = %v, want rolled back", got)
		}
		dry := &osmiav1.ExecuteTxRequest{DryRun: true, Steps: sqlSteps("SET AUTO_INCREMENT ON orders (id) = 600")}
		if got := cl.executeTx(t, dry); got.code != 0 {
			t.Fatalf("the dry run of SET AUTO_INCREMENT = %v, want its results", got)
		}
		failed := cl.executeTx(t, sqlBatch("SET AUTO_INCREMENT ON orders (id) = 700", "INSERT INTO orders (id, item) VALUES (1, 'twice')"))
		checkFailureAt(t, "the batch that fails after the raise", failed, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION"}, 1)
		r := cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('b') RETURNING id"))
		checkResult(t, "the INSERT after the raises that did not commit", r[0], idColumn, int64Rows(2), true)

		first := cl.begin(t, &osmiav1.BeginTx{})
		second := cl.begin(t, &osmiav1.BeginTx{})
		first.run(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 30"))
		second.run(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 20"))
		cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('meanwhile')"))
		for _, tx := range []*txStream{first, second} {
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("CommitTx of a raise = %v, want committed", got)
			}
		}
		r = cl.batch(t, sqlStep("INSERT INTO orders (item) VALUES ('after the raises') RETURNING id"))
		checkResult(t, "the INSERT after both raises", r[0], idColumn, int64Rows(31), true)
	}))
}

// A request of a fenced tenant raises the counter of the tenant only with
// the fence_token of the fence: without it, SET AUTO_INCREMENT fails with
// TENANT_FENCED, and raises nothing.
func TestSetAutoIncrementOfAFencedTenantNeedsItsFenceToken(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := fenceClient{newClient(t, s, c.entryPoint)}
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createNumberedNotes))
			token := fenceToken("a")
			cl.ok(t, "FENCE TENANT", token, sqlStep("FENCE TENANT"))
			fences := cl.fences(t)
			if len(fences) != 1 {
				t.Fatalf("system.tenant_fences has the fences %v after FENCE TENANT, want one", fences)
			}
			wantFenced(t, "SET AUTO_INCREMENT without a fence_token", cl.tx(t, "", sqlStep("SET AUTO_INCREMENT ON notes (id) = 30")), fences[0])
			cl.ok(t, "SET AUTO_INCREMENT with the fence_token", token, sqlStep("SET AUTO_INCREMENT ON notes (id) = 20"))
			got, res := cl.sendResponse(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: token, Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO notes (body) VALUES ('n') RETURNING id")}})
			if got.code != 0 {
				t.Fatalf("the INSERT with the fence_token = %v, want a commit", got)
			}
			checkResult(t, "the INSERT after the raise with the fence_token", res.GetResults()[0], idColumn, int64Rows(21), true)
		},
	})
}
