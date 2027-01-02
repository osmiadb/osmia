package conformance

import (
	"math"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file declare AUTO_INCREMENT columns, insert rows with
// and without their values, and read the numbers back with RETURNING, with
// SELECT, and across steps via SqlStep.step_params in batch mode and Params in
// interactive mode.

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
// TENANT KEY numbers the rows of each tenant from 1. Returned columns pass
// across steps through SqlStep.step_params in batch mode and through Params in
// interactive mode, and calling the retired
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

			switch c.sendMode {
			case sendBatch:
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
			case sendInteractive:
				tx := cl.transaction(t)
				answer, err := exchange(tx.stream, beginMessage(&osmiav1.BeginTx{}))
				if err != nil {
					t.Fatalf("BeginTx = %v", err)
				}
				if answer.GetBegun() == nil {
					t.Fatalf("the answer to BeginTx is %v, want begun", answer)
				}
				execStep := func(st *osmiav1.SqlStep) *osmiav1.StepResult {
					t.Helper()
					ans, err := exchange(tx.stream, executeMessage(st))
					if err != nil {
						t.Fatalf("execute %q = %v", st.GetSql(), err)
					}
					if ans.GetStep() == nil {
						t.Fatalf("the answer to %q is %v, want its result", st.GetSql(), ans)
					}
					return ans.GetStep()
				}
				r = make([]*osmiav1.StepResult, 5)
				r[0] = execStep(sqlStep("INSERT INTO orders (id, item) VALUES (10, 'x')"))
				r[1] = execStep(sqlStep("INSERT INTO orders (id, item) VALUES (5, 'y')"))
				r[2] = execStep(sqlStep("INSERT INTO orders (item) VALUES ('z') RETURNING id, item"))
				orderRows := r[2].GetRows().GetRows()
				if len(orderRows) != 1 || len(orderRows[0].GetValues()) != 2 {
					t.Fatalf("INSERT INTO orders RETURNING id, item = %v, want 1 row with 2 values", r[2])
				}
				orderRow := orderRows[0].GetValues()
				r[3] = execStep(&osmiav1.SqlStep{
					Sql:    "INSERT INTO lines (order_id, item) VALUES ($order_id, $item) RETURNING id",
					Params: map[string]*osmiav1.Value{"order_id": orderRow[0], "item": orderRow[1]},
				})
				lineRows := r[3].GetRows().GetRows()
				if len(lineRows) != 1 || len(lineRows[0].GetValues()) != 1 {
					t.Fatalf("INSERT INTO lines RETURNING id = %v, want 1 row with 1 value", r[3])
				}
				r[4] = execStep(&osmiav1.SqlStep{
					Sql:    "SELECT id AS line, order_id, item FROM lines WHERE id = $line",
					Params: map[string]*osmiav1.Value{"line": lineRows[0].GetValues()[0]},
				})
				answer, err = exchange(tx.stream, commitMessage)
				if err != nil {
					t.Fatalf("CommitTx = %v", err)
				}
				committed := answer.GetCommitted()
				if committed == nil {
					t.Fatalf("the answer to CommitTx is %v, want committed", answer)
				}
				if err := endsWithNoError(tx.stream); err != nil {
					t.Fatalf("CommitTx end = %v", err)
				}
				record(t, "ExecuteTx", &osmiav1.ExecuteTxResponse{Results: r, Replayed: committed.GetReplayed(), Watermark: committed.GetWatermark(), Stamp: committed.GetStamp()}, nil)
			default:
				t.Fatalf("unexpected send mode %q", c.sendMode)
			}
			checkResult(t, "RETURNING across steps", r[4],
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

// Explicit AUTO_INCREMENT values raise the counter only for accepted rows of
// committed statements. Failed statements, skipped rows under ON ROW ERROR
// SKIP, and ignored or unchanged conflict rows leave the counter unchanged.
// In an INSERT ... ON CONFLICT DO UPDATE statement that both updates an
// AUTO_INCREMENT column to a higher value and omits it for later inserted
// rows, the inserted rows receive numbers above the raised value, and a
// failure later in the statement leaves the counter unchanged.
func TestAutoIncrementExplicitRaisesCommitOnlyOnAcceptedRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE seq_items (k STRING, id INT64 AUTO_INCREMENT, pid INT64, v INT64, PRIMARY KEY (k), INDEX (pid), CONSTRAINT v_ok CHECK (v >= 0), LINK p (pid) TO parents ENFORCED)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO parents (id) VALUES (1)"),
				sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('u1', 1, 1, 10)"),
			)
			checkErr := failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"constraint": "v_ok", "objectName": "public.seq_items", "objectType": "TABLE"}}
			refErr := failure{code: connect.CodeFailedPrecondition, reason: "REFERENCE_VIOLATION", metadata: map[string]string{"link": "p", "objectName": "public.seq_items", "objectType": "TABLE"}}
			refErrRow2 := failure{code: connect.CodeFailedPrecondition, reason: "REFERENCE_VIOLATION", metadata: map[string]string{"link": "p", "objectName": "public.seq_items", "objectType": "TABLE", "rowIndex": "2"}}
			cl.fails(t, checkErr, sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('bad', 100, 1, -1)"))
			cl.fails(t, refErr, sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('badlink', 100, 999, 1)"))
			cl.fails(t, checkErr, sqlStep("UPDATE seq_items SET id = 100, v = -1 WHERE k = 'u1'"))
			cl.fails(t, refErrRow2, sqlStep("INSERT INTO seq_items (k, pid, v) VALUES ('u1', 1, 1), ('auto', 1, 1), ('badlink', 999, 1) ON CONFLICT (k) DO UPDATE SET id = 100"))
			cl.batch(t,
				sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('u1', 100, 1, 1) ON CONFLICT (k) DO NOTHING"),
				sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('u1', 100, 1, 1) ON CONFLICT (k) DO UPDATE SET v = 10"),
				sqlStep("INSERT INTO seq_items (k, id, pid, v) VALUES ('skip1', 200, 1, -1), ('skip2', 300, 999, 1) ON ROW ERROR SKIP"),
			)
			r := cl.batch(t, sqlStep("INSERT INTO seq_items (k, pid, v) VALUES ('probe', 1, 1) RETURNING id"))
			if got := r[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got >= 100 {
				t.Fatalf("counter poisoned after failed/skipped/ignored writes: got %d, want < 100", got)
			}

			r = cl.batch(t, sqlStep("INSERT INTO seq_items (k, pid, v) VALUES ('u1', 1, 1), ('i1', 1, 1), ('probe', 1, 1), ('i2', 1, 1) ON CONFLICT (k) DO UPDATE SET id = CASE WHEN seq_items.k = 'u1' THEN 50 ELSE 80 END RETURNING k, id"))
			rows := r[0].GetRows().GetRows()
			if len(rows) != 4 {
				t.Fatalf("mixed upsert returned %d rows, want 4", len(rows))
			}
			got0 := rows[0].GetValues()[1].GetInt64Value()
			got1 := rows[1].GetValues()[1].GetInt64Value()
			got2 := rows[2].GetValues()[1].GetInt64Value()
			got3 := rows[3].GetValues()[1].GetInt64Value()
			if got0 != 50 || got1 <= 50 || got2 != 80 || got3 <= 80 {
				t.Fatalf("mixed upsert ids = [%d %d %d %d], want [50, >50, 80, >80]", got0, got1, got2, got3)
			}
			after := cl.batch(t, sqlStep("INSERT INTO seq_items (k, pid, v) VALUES ('after', 1, 1) RETURNING id"))
			if got := after[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got <= got3 {
				t.Fatalf("next INSERT id = %d, want > %d", got, got3)
			}
		},
	})
}
