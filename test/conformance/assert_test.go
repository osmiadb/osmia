package conformance

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file check assert, the condition on the count of a
// statement of a batch.

// The conditions of assert.
func countEq(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountEq{CountEq: n}}
}

func countMin(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountMin{CountMin: n}}
}

func countMax(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountMax{CountMax: n}}
}

// Each condition of assert holds at its number and on its side of it, and
// the batch commits. A condition that does not hold aborts the whole batch
// with ASSERTION_FAILED and the number of the statement. assert checks the
// count of its statement when the statement runs, so a later write of the
// batch does not change it.
func TestAssertChecksTheCountOfItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			// insert returns the step that inserts the row of accounts with
			// the id id and the condition a.
			insert := func(id int64, a *osmiav1.Assertion) *osmiav1.SqlStep {
				return &osmiav1.SqlStep{Sql: "INSERT INTO accounts (id, owner, active) VALUES (?, '" + markerSQLLiteral + "', NULL)", Params: []*osmiav1.Value{int64Value(id)}, Assert: a}
			}
			selectAll := func(a *osmiav1.Assertion) *osmiav1.SqlStep {
				return &osmiav1.SqlStep{Sql: "SELECT * FROM accounts", Assert: a}
			}
			// The table is empty. The SELECT before the INSERT counts no
			// row, and the SELECT after it counts one.
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{
				selectAll(countEq(0)), selectAll(countMax(0)),
				insert(1, countEq(1)),
				selectAll(countEq(1)), selectAll(countMin(1)), selectAll(countMax(1)), selectAll(countMin(0)), selectAll(countMax(2)),
			}})
			if got.code != 0 || len(res.GetResults()) != 8 {
				t.Fatalf("ExecuteTx with conditions that hold = %v, want 8 results", got)
			}
			// The table has one row. In each batch, the INSERT counts 1, and
			// each SELECT after it counts 2.
			for _, f := range []struct {
				step int
				a    *osmiav1.Assertion
			}{{0, countEq(2)}, {0, countMax(0)}, {1, countEq(0)}, {1, countMax(1)}, {2, countMin(3)}} {
				steps := []*osmiav1.SqlStep{insert(10, nil), selectAll(nil), selectAll(nil)}
				steps[f.step].Assert = f.a
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: steps})
				wantError(t, fmt.Sprintf("ExecuteTx with %v on the statement %d", f.a, f.step), got, connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": fmt.Sprint(f.step)})
			}
			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(rows.GetRows()) != 1 {
				t.Errorf("Query after the batches whose assert failed = %v with %d rows, want the one row of the batch that committed", got, len(rows.GetRows()))
			}
		},
	})
}

// assert on a statement that has no count, such as DDL and TRUNCATE TABLE,
// is an invalid request, and so is assert with no condition. The batch
// applies nothing.
func TestAssertOnAStatementWithNoCountIsAnInvalidRequest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE temp_t (id INT64, PRIMARY KEY (id))"))
			for _, tc := range []struct {
				ddl   bool
				name  string
				steps []*osmiav1.SqlStep
			}{
				{true, "count_eq 0 on CREATE TABLE", []*osmiav1.SqlStep{{Sql: createAccounts, Assert: countEq(0)}}},
				{true, "count_max 0 on CREATE TABLE", []*osmiav1.SqlStep{{Sql: "CREATE TABLE others (id INT64, PRIMARY KEY (id))"}, {Sql: createAccounts, Assert: countMax(0)}}},
				{true, "assert with no condition", []*osmiav1.SqlStep{{Sql: "CREATE TABLE others (id INT64, PRIMARY KEY (id))"}, {Sql: createAccounts, Assert: &osmiav1.Assertion{}}}},
				{false, "count_eq 0 on TRUNCATE TABLE", []*osmiav1.SqlStep{{Sql: "INSERT INTO temp_t (id) VALUES (1)"}, {Sql: "TRUNCATE TABLE temp_t", Assert: countEq(0)}}},
			} {
				var got outcome
				if tc.ddl {
					res, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Statements: tc.steps})
					got = record(t, "ExecuteTx", res, err)
				} else {
					got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: tc.steps})
				}
				wantError(t, "ExecuteTx with "+tc.name, got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": fmt.Sprint(len(tc.steps) - 1)})
			}
			cl.checkBoth(t, "SELECT * FROM temp_t", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, false)
			for _, table := range []string{"accounts", "others"} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + table})
				wantError(t, "Query of "+table+" after the refused batches", got, connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "TABLE", "objectName": "public." + table})
			}
		},
	})
}

// assert checks the result of its statement after the statement ran. So a
// statement with assert that fails by itself returns its own error, and not
// ASSERTION_FAILED or the INVALID_REQUEST of assert on a statement with no
// count. This holds for DDL, which has no count, and for DML and a query,
// which have one. The batch applies nothing.
func TestAssertOnAStatementThatFailsGivesTheErrorOfTheStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			const insert = "INSERT INTO accounts (id, owner, active) VALUES (1, '" + markerSQLLiteral + "', NULL)"
			const extraInsert = "INSERT INTO accounts (id, owner, active) VALUES (2, '" + markerSQLLiteral + "', NULL)"
			cl.batch(t, sqlStep(insert))
			const createOthers = "CREATE TABLE others (id INT64, PRIMARY KEY (id))"
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.accounts"}},
				sqlStep(createOthers),
				&osmiav1.SqlStep{Sql: createAccounts, Assert: countEq(0)})
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.accounts", "constraint": "_pkey"}},
				sqlStep(extraInsert),
				&osmiav1.SqlStep{Sql: insert, Assert: countEq(1)})
			cl.fails(t, missingTable("gone"),
				sqlStep(extraInsert),
				&osmiav1.SqlStep{Sql: "SELECT * FROM gone", Assert: countMax(0)})
			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(rows.GetRows()) != 1 {
				t.Errorf("Query of accounts after the failed batches = %v with %d rows, want the one row of the first batch", got, len(rows.GetRows()))
			}
			got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM others"})
			checkFailure(t, "Query of others after the failed batches", got, missingTable("others"))
		},
	})
}
