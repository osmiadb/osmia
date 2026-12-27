package conformance

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check assert, the condition on the count of a
// statement of a batch.

// The conditions of assert.
func matchedEq(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: n}}}
}

func matchedMin(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: n}}}
}

func matchedMax(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Count{Count: n}}}
}

func changedEq(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: n}}}
}

func changedMin(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: n}}}
}

func changedMax(n uint64) *osmiav1.Assertion {
	return &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Count{Count: n}}}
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
				return &osmiav1.SqlStep{Sql: "INSERT INTO accounts (id, owner, active) VALUES ($p1, '" + markerSQLLiteral + "', NULL)", Params: paramsOf(int64Value(id)), Assert: a}
			}
			selectAll := func(a *osmiav1.Assertion) *osmiav1.SqlStep {
				return &osmiav1.SqlStep{Sql: "SELECT * FROM accounts", Assert: a}
			}
			// The table is empty. The SELECT before the INSERT counts no
			// row, and the SELECT after it counts one.
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				selectAll(matchedEq(0)), selectAll(matchedMax(0)),
				insert(1, changedEq(1)),
				selectAll(matchedEq(1)), selectAll(matchedMin(1)), selectAll(matchedMax(1)), selectAll(matchedMin(0)), selectAll(matchedMax(2)),
			}})
			if got.code != 0 || len(res.GetResults()) != 8 {
				t.Fatalf("ExecuteTx with conditions that hold = %v, want 8 results", got)
			}
			// The table has one row. In each batch, the INSERT counts 1, and
			// each SELECT after it counts 2.
			for _, f := range []struct {
				step int
				a    *osmiav1.Assertion
				meta map[string]string
			}{
				{0, changedEq(2), map[string]string{"stepIndex": "0", "changedCount": "1"}},
				{0, changedMin(2), map[string]string{"stepIndex": "0", "changedCount": "1"}},
				{0, changedMax(0), map[string]string{"stepIndex": "0", "changedCount": "1"}},
				{1, matchedEq(0), map[string]string{"stepIndex": "1", "matchedCount": "2"}},
				{1, matchedMax(1), map[string]string{"stepIndex": "1", "matchedCount": "2"}},
				{2, matchedMin(3), map[string]string{"stepIndex": "2", "matchedCount": "2"}},
			} {
				steps := []*osmiav1.SqlStep{insert(10, nil), selectAll(nil), selectAll(nil)}
				steps[f.step].Assert = f.a
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: steps})
				wantError(t, fmt.Sprintf("ExecuteTx with %v on the statement %d", f.a, f.step), got, connect.CodeFailedPrecondition, "ASSERTION_FAILED", f.meta)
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
				{true, "matched_eq 0 on CREATE TABLE", []*osmiav1.SqlStep{{Sql: createAccounts, Assert: matchedEq(0)}}},
				{true, "matched_max 0 on CREATE TABLE", []*osmiav1.SqlStep{{Sql: "CREATE TABLE others (id INT64, PRIMARY KEY (id))"}, {Sql: createAccounts, Assert: matchedMax(0)}}},
				{true, "assert with no condition", []*osmiav1.SqlStep{{Sql: "CREATE TABLE others (id INT64, PRIMARY KEY (id))"}, {Sql: createAccounts, Assert: &osmiav1.Assertion{}}}},
				{false, "matched_eq 0 on TRUNCATE TABLE", []*osmiav1.SqlStep{{Sql: "INSERT INTO temp_t (id) VALUES (1)"}, {Sql: "TRUNCATE TABLE temp_t", Assert: matchedEq(0)}}},
			} {
				var got outcome
				if tc.ddl {
					res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: tc.steps})
					got = record(t, "ExecuteTx", res, err)
				} else {
					got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: tc.steps})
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
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"stepIndex": "1"}},
				sqlStep(createOthers),
				&osmiav1.SqlStep{Sql: createAccounts, Assert: matchedEq(0)})
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.accounts", "constraint": "_pkey"}},
				sqlStep(extraInsert),
				&osmiav1.SqlStep{Sql: insert, Assert: changedEq(1)})
			cl.fails(t, missingTable("gone"),
				sqlStep(extraInsert),
				&osmiav1.SqlStep{Sql: "SELECT * FROM gone", Assert: matchedMax(0)})
			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(rows.GetRows()) != 1 {
				t.Errorf("Query of accounts after the failed batches = %v with %d rows, want the one row of the first batch", got, len(rows.GetRows()))
			}
			got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM others"})
			checkFailure(t, "Query of others after the failed batches", got, missingTable("others"))
		},
	})
}

func matchedParam(op osmiav1.BoundOp, name string) *osmiav1.Assertion {
	return &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_Param{Param: name}}}
}

func matchedParamLen(op osmiav1.BoundOp, name string) *osmiav1.Assertion {
	return &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_ParamLen{ParamLen: name}}}
}

func changedParamLen(op osmiav1.BoundOp, name string) *osmiav1.Assertion {
	return &osmiav1.Assertion{Changed: &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_ParamLen{ParamLen: name}}}
}

// TestDynamicCountBoundAssertions checks param and param_len assertions end to
// end: Map entry counts vs 2*entries, Array lengths, ParamOmitted vs ParamNull
// (including exact CAST and unnest), negative INT64, 0 and MaxUint64, Nominal
// rejection, cross-axis contradictions, INSERT ... ON CONFLICT DO UPDATE,
// idempotency_key reuse on differing CountBound, and EL-1 non-leakage.
func TestDynamicCountBoundAssertions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TYPE doc_id AS INT64"),
				sqlStep("CREATE TABLE items (id INT64, tag doc_id, m Map(STRING, INT64), PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO items (id, tag, m) VALUES (1, 10, MAP['a' => 1, 'b' => 2]), (2, 20, MAP['c' => 3])"),
			)

			// Map param_len resolves to entry count (2), not 2*entries (4).
			twoEntries := mapValue(stringValue("a"), int64Value(1), stringValue("b"), int64Value(2))
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE m = $m",
				Params: map[string]*osmiav1.Value{"m": twoEntries},
				Assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "m"),
			}}})
			wantError(t, "Map param_len mismatch", got, connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "0", "matchedCount": "1"})
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE m = $m OR id = 2",
				Params: map[string]*osmiav1.Value{"m": twoEntries},
				Assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "m"),
			}}}); got.code != 0 {
				t.Fatalf("Map param_len matching 2 rows = %v, want ok", got)
			}

			// Array param_len with 0 and 2 elements.
			for _, tc := range []struct {
				name string
				ids  *osmiav1.Value
			}{
				{"empty array", arrayValue()},
				{"two-element array", arrayValue(int64Value(10), int64Value(11))},
			} {
				if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
					Sql:    "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
					Params: map[string]*osmiav1.Value{"ids": tc.ids},
					Assert: changedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "ids"),
				}}}); got.code != 0 {
					t.Fatalf("%s param_len = %v, want ok", tc.name, got)
				}
			}

			// Omitted OPTIONAL -> INVALID_REQUEST; supplied OPTIONAL succeeds.
			wantError(t, "omitted OPTIONAL", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE OPTIONAL (id = $n)",
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
			}}}), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE OPTIONAL (id = $n)",
				Params: map[string]*osmiav1.Value{"n": int64Value(1)},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
			}}}); got.code != 0 {
				t.Fatalf("supplied OPTIONAL = %v, want ok", got)
			}

			// ParamNull on exact CAST and unnest -> INVALID_VALUE.
			wantError(t, "NULL exact CAST INT64", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items LIMIT CAST($n AS INT64)",
				Params: map[string]*osmiav1.Value{"n": nullValue()},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
			}}}), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "0"})
			wantError(t, "NULL unnest Array", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
				Params: map[string]*osmiav1.Value{"ids": nullValue()},
				Assert: changedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "ids"),
			}}}), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "0"})

			// Nominal over INT64 -> TYPE_MISMATCH with sqlOffset.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE tag = $tag",
				Params: map[string]*osmiav1.Value{"tag": int64Value(10)},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "tag"),
			}}})
			if got.code != connect.CodeInvalidArgument || got.reason != "TYPE_MISMATCH" || got.metadata["stepIndex"] != "0" || got.metadata["sqlOffset"] == "" {
				t.Errorf("Nominal param = %v, want TYPE_MISMATCH with stepIndex=0 and sqlOffset", got)
			}

			// 0 and MaxUint64.
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE CAST(id AS UINT64) = $n",
				Params: map[string]*osmiav1.Value{"n": uint64Value(0)},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
			}}}); got.code != 0 {
				t.Fatalf("UINT64 0 = %v, want ok", got)
			}
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE CAST(id AS UINT64) = $n",
				Params: map[string]*osmiav1.Value{"n": uint64Value(math.MaxUint64)},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_MAX, "n"),
			}}}); got.code != 0 {
				t.Fatalf("UINT64 MaxUint64 max = %v, want ok", got)
			}

			// INT64 0 is valid for param (distinguishes n < 0 from n <= 0).
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE id = $n",
				Params: map[string]*osmiav1.Value{"n": int64Value(0)},
				Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
			}}}); got.code != 0 {
				t.Fatalf("INT64 0 = %v, want ok", got)
			}

			// Empty 0-entry Map is valid for param_len and resolves to 0.
			emptyMap := mapValue()
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE m = $m",
				Params: map[string]*osmiav1.Value{"m": emptyMap},
				Assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "m"),
			}}}); got.code != 0 {
				t.Fatalf("empty Map param_len matching 0 rows = %v, want ok", got)
			}
			wantError(t, "empty Map param_len mismatch", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "SELECT id FROM items WHERE m = $m OR id = 1",
				Params: map[string]*osmiav1.Value{"m": emptyMap},
				Assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "m"),
			}}}), connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "0", "matchedCount": "1"})

			// param_len on static STRING and INT64 -> TYPE_MISMATCH with sqlOffset.
			for _, tc := range []struct {
				name  string
				sql   string
				param string
				val   *osmiav1.Value
			}{
				{"STRING", "SELECT id FROM items WHERE CAST(id AS STRING) = $s", "s", stringValue("1")},
				{"INT64", "SELECT id FROM items WHERE id = $n", "n", int64Value(1)},
			} {
				got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
					Sql:    tc.sql,
					Params: map[string]*osmiav1.Value{tc.param: tc.val},
					Assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, tc.param),
				}}})
				if got.code != connect.CodeInvalidArgument || got.reason != "TYPE_MISMATCH" || got.metadata["stepIndex"] != "0" || got.metadata["sqlOffset"] == "" {
					t.Errorf("param_len static %s = %v, want TYPE_MISMATCH with stepIndex=0 and sqlOffset", tc.name, got)
				}
			}

			// param_len with mismatched runtime wire value on Array/Map returns
			// TYPE_MISMATCH without panicking.
			for _, tc := range []struct {
				name   string
				sql    string
				param  string
				assert *osmiav1.Assertion
			}{
				{
					name:   "INT64 for Array",
					sql:    "INSERT INTO items (id, tag, m) SELECT id, CAST(1 AS doc_id), MAP['x' => 1] FROM unnest($ids) AS u(id)",
					param:  "ids",
					assert: changedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "ids"),
				},
				{
					name:   "INT64 for Map",
					sql:    "SELECT id FROM items WHERE m = $m",
					param:  "m",
					assert: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "m"),
				},
			} {
				got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
					Sql:    tc.sql,
					Params: map[string]*osmiav1.Value{tc.param: int64Value(42)},
					Assert: tc.assert,
				}}})
				if got.code != connect.CodeInvalidArgument || got.reason != "TYPE_MISMATCH" || got.metadata["stepIndex"] != "0" || got.metadata["sqlOffset"] == "" {
					t.Errorf("param_len runtime %s = %v, want TYPE_MISMATCH with stepIndex=0 and sqlOffset", tc.name, got)
				}
			}

			// Cross-axis contradiction: fixed/fixed -> INVALID_REQUEST; dynamic -> INVALID_VALUE.
			wantError(t, "fixed cross-axis contradiction", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql: "UPDATE items SET tag = CAST(1 AS doc_id) WHERE id = 1",
				Assert: &osmiav1.Assertion{
					Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Count{Count: 1}},
					Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 2}},
				},
			}}}), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})
			wantError(t, "dynamic cross-axis contradiction", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql:    "UPDATE items SET tag = CAST(1 AS doc_id) WHERE id = $m",
				Params: map[string]*osmiav1.Value{"m": int64Value(1)},
				Assert: &osmiav1.Assertion{
					Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Param{Param: "m"}},
					Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 2}},
				},
			}}}), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "0"})

			// INSERT ... ON CONFLICT DO UPDATE allows matched_eq=0, changed_eq=1 on fresh insert.
			if got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{
				Sql: "INSERT INTO items (id, tag, m) VALUES (99, CAST(1 AS doc_id), MAP['a' => 1]) ON CONFLICT (id) DO UPDATE SET tag = excluded.tag",
				Assert: &osmiav1.Assertion{
					Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 0}},
					Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 1}},
				},
			}}}); got.code != 0 {
				t.Fatalf("upsert fresh insert matched=0 changed=1 = %v, want ok", got)
			}

			// EL-1 non-leakage on ASSERTION_FAILED, negative INT64, invalid wire name, and missing param.
			const sentinel = "987654321"
			for _, tc := range []struct {
				name   string
				step   *osmiav1.SqlStep
				code   connect.Code
				reason string
				meta   map[string]string
			}{
				{
					name: "ASSERTION_FAILED sentinel",
					step: &osmiav1.SqlStep{
						Sql:    "SELECT id FROM items LIMIT $n",
						Params: map[string]*osmiav1.Value{"n": int64Value(987654321)},
						Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
					},
					code:   connect.CodeFailedPrecondition,
					reason: "ASSERTION_FAILED",
					meta:   map[string]string{"stepIndex": "0", "matchedCount": "5"},
				},
				{
					name: "negative INT64 sentinel",
					step: &osmiav1.SqlStep{
						Sql:    "SELECT id FROM items WHERE id = $n",
						Params: map[string]*osmiav1.Value{"n": int64Value(-987654321)},
						Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
					},
					code:   connect.CodeInvalidArgument,
					reason: "INVALID_VALUE",
					meta:   map[string]string{"stepIndex": "0"},
				},
				{
					name: "invalid wire param name sentinel",
					step: &osmiav1.SqlStep{
						Sql:    "SELECT id FROM items",
						Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "BadParam987654321"),
					},
					code:   connect.CodeInvalidArgument,
					reason: "INVALID_VALUE",
					meta:   map[string]string{"stepIndex": "0"},
				},
				{
					name: "missing param name sentinel",
					step: &osmiav1.SqlStep{
						Sql:    "SELECT id FROM items",
						Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "missing_987654321"),
					},
					code:   connect.CodeInvalidArgument,
					reason: "INVALID_REQUEST",
					meta:   map[string]string{"stepIndex": "0"},
				},
			} {
				res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{tc.step}})
				wantError(t, tc.name, record(t, "ExecuteTx", res, err), tc.code, tc.reason, tc.meta)
				if err != nil && strings.Contains(err.Error(), sentinel) {
					t.Errorf("%s error %q leaked sentinel %q", tc.name, err.Error(), sentinel)
				}
			}
		},
	})
}

// TestAssertPreExecutionOrdering checks that bind errors win over invalid
// assertions and that pre-execution assertion rejections win over
// execution-time errors, aborting the whole batch without applying earlier
// steps.
func TestAssertPreExecutionOrdering(t *testing.T) {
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
			const divUpdate = "UPDATE accounts SET active = true WHERE 1 / (id - id) = 0"
			const paramDivUpdate = "UPDATE accounts SET active = true WHERE id = $m AND 1 / (id - id) = 0"
			cl.batch(t, sqlStep(insert))

			// Bind error (OBJECT_NOT_FOUND) beats invalid assertions.
			for _, tc := range []struct {
				name   string
				assert *osmiav1.Assertion
			}{
				{"invalid axis on missing table", changedEq(0)},
				{"missing param on missing table", matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "missing")},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep(extraInsert),
					{Sql: "SELECT * FROM gone", Assert: tc.assert},
				}})
				wantError(t, tc.name, got, connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "TABLE", "objectName": "public.gone", "stepIndex": "1"})
			}

			// Controls confirm execution really hits UNIQUE_VIOLATION and DIVISION_BY_ZERO.
			wantError(t, "duplicate insert control", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{Sql: insert, Assert: changedEq(1)},
			}}), connect.CodeAlreadyExists, "UNIQUE_VIOLATION", map[string]string{"objectType": "TABLE", "objectName": "public.accounts", "constraint": "_pkey", "stepIndex": "1"})
			wantError(t, "div-by-zero UPDATE control", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{Sql: divUpdate, Assert: matchedMin(0)},
			}}), connect.CodeOutOfRange, "DIVISION_BY_ZERO", map[string]string{"stepIndex": "1"})
			wantError(t, "parameterized div-by-zero UPDATE control", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{Sql: paramDivUpdate, Params: map[string]*osmiav1.Value{"m": int64Value(1)}, Assert: matchedMin(0)},
			}}), connect.CodeOutOfRange, "DIVISION_BY_ZERO", map[string]string{"stepIndex": "1"})

			// Pre-execution assertion errors beat execution-time errors.
			wantError(t, "invalid Matched axis beats UNIQUE_VIOLATION", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{Sql: insert, Assert: matchedEq(0)},
			}}), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"})
			wantError(t, "fixed cross-axis contradiction beats DIVISION_BY_ZERO", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{
					Sql: divUpdate,
					Assert: &osmiav1.Assertion{
						Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Count{Count: 1}},
						Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 2}},
					},
				},
			}}), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"})
			wantError(t, "dynamic cross-axis contradiction beats DIVISION_BY_ZERO", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				sqlStep(extraInsert),
				{
					Sql:    paramDivUpdate,
					Params: map[string]*osmiav1.Value{"m": int64Value(1)},
					Assert: &osmiav1.Assertion{
						Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MAX, Target: &osmiav1.CountBound_Param{Param: "m"}},
						Changed: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_MIN, Target: &osmiav1.CountBound_Count{Count: 2}},
					},
				},
			}}), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "1"})

			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(rows.GetRows()) != 1 {
				t.Errorf("Query after failed batches = %v with %d rows, want 1", got, len(rows.GetRows()))
			}
		},
	})
}

// TestDynamicCountBoundIdempotency verifies that ExecuteTx returns
// IDEMPOTENCY_KEY_REUSED when an idempotency_key is reused with a different
// CountBound target.
func TestDynamicCountBoundIdempotency(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("interactive idempotency keys hash BeginTx rather than individual step assertions"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO items (id) VALUES (1)"))
			idemReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "assert-bound-key",
				Steps: []*osmiav1.SqlStep{
					sqlStep("DELETE FROM items WHERE id = 999"),
					{
						Sql:    "SELECT id FROM items LIMIT $n",
						Params: map[string]*osmiav1.Value{"n": int64Value(1)},
						Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n"),
					},
				},
			}
			if got, _ := cl.executeTxResponse(t, idemReq); got.code != 0 {
				t.Fatalf("first idempotent ExecuteTx = %v, want ok", got)
			}
			idemReq.Steps[1].Assert = matchedEq(1)
			wantError(t, "reused key with different CountBound", cl.executeTx(t, idemReq), connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)
		},
	})
}

// TestCountBoundWithStepParams verifies param and param_len CountBound
// composition over SqlStep.step_params, including dynamic cross-axis
// contradiction on 0 projected rows.
func TestCountBoundWithStepParams(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("step_params runs in ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE source_ids (id INT64, qty INT64, opt_qty Nullable(INT64), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE tasks (id INT64, state STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO source_ids (id, qty, opt_qty) VALUES (1, 2, NULL), (2, -3, 1)"),
				sqlStep("INSERT INTO tasks (id, state) VALUES (1, 'OPEN'), (2, 'OPEN'), (3, 'OPEN')"),
			)

			// matched_eq = { param_len = "ids" } + changed_min = 1 over step_params succeeds on 2 rows.
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT id FROM source_ids ORDER BY id"),
					{
						Sql:        "UPDATE tasks SET state = 'DONE' WHERE has($ids, id)",
						StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")},
						Assert: &osmiav1.Assertion{
							Matched: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "ids").Matched,
							Changed: changedMin(1).Changed,
						},
					},
				},
			})
			if got.code != 0 || res.GetResults()[1].GetMatchedCount() != 2 || res.GetResults()[1].GetChangedCount() != 2 {
				t.Fatalf("CountBound param_len over step_params = %v, %v", got, res)
			}

			// matched_eq = { param_len = "ids" } + changed_min = 1 fails with INVALID_VALUE when 0 rows projected.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT id FROM source_ids WHERE id = 999"),
					{
						Sql:        "UPDATE tasks SET state = 'OPEN' WHERE has($ids, id)",
						StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")},
						Assert: &osmiav1.Assertion{
							Matched: matchedParamLen(osmiav1.BoundOp_BOUND_OP_EQ, "ids").Matched,
							Changed: changedMin(1).Changed,
						},
					},
				},
			})
			wantError(t, "0 projected rows cross-axis contradiction", got, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "1"})

			// matched_eq = { param = "qty" } over StepRef.column succeeds when matching.
			got, res = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT qty FROM source_ids WHERE id = 1"),
					{
						Sql:        "SELECT id FROM tasks ORDER BY id LIMIT $qty",
						StepParams: map[string]*osmiav1.StepRef{"qty": refCol(0, "qty")},
						Assert:     matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "qty"),
					},
				},
			})
			if got.code != 0 || res.GetResults()[1].GetMatchedCount() != 2 {
				t.Fatalf("CountBound param over step_params = %v, %v", got, res)
			}

			// SingleColumn NULL on exact CAST($p AS INT64) with assert.matched = { param = "p" }
			// fails with INVALID_VALUE before TYPE_MISMATCH.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT opt_qty FROM source_ids WHERE id = 1"),
					{
						Sql:        "SELECT id FROM tasks LIMIT CAST($p AS INT64)",
						StepParams: map[string]*osmiav1.StepRef{"p": refCol(0, "opt_qty")},
						Assert:     matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "p"),
					},
				},
			})
			wantError(t, "SingleColumn NULL exact CAST with CountBound param", got, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "1"})

			// SingleColumn negative INT64 with assert.matched = { param = "qty" } fails with INVALID_VALUE.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT qty FROM source_ids WHERE id = 2"),
					{
						Sql:        "SELECT id FROM tasks ORDER BY id LIMIT $qty",
						StepParams: map[string]*osmiav1.StepRef{"qty": refCol(0, "qty")},
						Assert:     matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "qty"),
					},
				},
			})
			wantError(t, "SingleColumn negative INT64 with CountBound param", got, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "1"})
		},
	})
}
