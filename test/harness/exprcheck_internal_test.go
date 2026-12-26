package harness

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The operations of exprScriptRequests, by their numbers in the history.
const (
	exprOpDDL = iota
	exprOpSetup
	exprOpRead
	exprOpUpdate
	exprOpDivision
	exprOpIDs
	exprOpIDQuery
	exprOpMoreIDs
	exprOpReadOnly
)

// exprScriptOutcomes are the outcomes of the operations of
// exprScriptRequests.
var exprScriptOutcomes = []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.Fail, history.OK, history.OK, history.OK, history.OK}

// exprScriptRequests are requests with expressions that one worker sends
// one after the other: reads of expressions of the columns of exTable, a
// change of a row to expressions of its values, a read that divides by 0,
// inserts of the values of uuidv7() and NOW(), the Query of them, and a
// batch that only reads expressions.
func exprScriptRequests() []workload.TxOp {
	batch := func(steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp("", steps...)
	}
	query := func(sql string, params ...history.Value) workload.TxOp {
		return workload.QueryStepOp("", history.Step{SQL: sql, Params: params})
	}
	row := func(k, i int64, d string) []history.Value {
		return []history.Value{
			history.Int64Value(k), history.Int64Value(i), history.DecimalValue(d), history.ArrayValue(history.Int64Value(1), history.Int64Value(2)),
			history.MapValue(history.MapEntry{Key: history.StringValue("a"), Value: history.Int64Value(5)}),
			history.StructValue(history.Int64Value(k), history.NullValue(), history.StructValue(history.DecimalValue("1.25"), history.ArrayValue(history.Int64Value(k)))),
			history.JSONValue(`{"a":[1,{"b":"x"}],"s":"str"}`),
		}
	}
	read := "SELECT k, i * 2, d / 3, x.st.z.v, m['a'], json_value(j, '$.a[1].b'), CASE WHEN i > 0 THEN d ELSE 0 END FROM ex AS x ORDER BY k"
	ddlOp := batch(history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateExTable}, history.Step{SQL: workload.CreateGenTable})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(10), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		exprOpDDL: ddlOp,
		exprOpSetup: batch(
			history.Step{SQL: "INSERT INTO ex (k, i, d, a, m, st, j) VALUES ($p1, $p2, $p3, $p4, $p5, $p6, $p7), ($p8, $p9, $p10, $p11, $p12, $p13, $p14)", Params: slices.Concat(row(0, 7, "2.5"), row(3, 0, "-1.0001"))},
			workload.MarkerStep(1),
		),
		exprOpRead:     query(read),
		exprOpUpdate:   batch(history.Step{SQL: "UPDATE ex SET i = i + 1, d = round(d * 1.5, 4), st = st WHERE k = $p1", Params: []history.Value{history.Int64Value(0)}}, workload.MarkerStep(2)),
		exprOpDivision: query("SELECT k, 10 / i FROM ex WHERE k = $p1", history.Int64Value(3)),
		exprOpIDs: batch(
			history.Step{SQL: "INSERT INTO gen (u, m, i, t) VALUES (uuidv7(), $p1, $p2, NOW()), (uuidv7(), $p3, $p4, NOW())", Params: []history.Value{history.Int64Value(3), history.Int64Value(0), history.Int64Value(3), history.Int64Value(1)}},
			workload.MarkerStep(3),
		),
		exprOpIDQuery: query(workload.IDQuery),
		exprOpMoreIDs: batch(
			history.Step{SQL: "INSERT INTO gen (u, m, i, t) VALUES (uuidv7(), $p1, $p2, NOW())", Params: []history.Value{history.Int64Value(4), history.Int64Value(0)}},
			workload.MarkerStep(4),
		),
		exprOpReadOnly: batch(history.Step{SQL: read}, history.Step{SQL: "SELECT k, has(a, k), length(a) FROM ex WHERE k BETWEEN $p1 AND $p2 ORDER BY k", Params: []history.Value{history.Int64Value(0), history.Int64Value(5)}}),
	}
}

// exprScriptRun runs exprScriptRequests on a server, and returns the
// history, the commits, and the content of the Table / State layer that the
// server kept at its stop.
func exprScriptRun(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	return runScript(t, exprScriptRequests(), exprScriptOutcomes)
}

func TestTheChecksFindNoViolationInTheExpressionScript(t *testing.T) {
	ops, commits, state := exprScriptRun(t)
	if ops[exprOpDivision].Reason != "DIVISION_BY_ZERO" {
		t.Fatalf("the read that divides by 0 failed with %q, want DIVISION_BY_ZERO", ops[exprOpDivision].Reason)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	vs = append(vs, check.CheckState(state, sqlmodel.DefaultTenantLayout())...)
	// The serial run sends the values of uuidv7() and NOW() that the entries
	// wrote, and writes the same rows of gen.
	vs = append(vs, runSerialCheck(t, ops, commits, state)...)
	if len(vs) > 0 {
		t.Errorf("the checks reported %v on the expression script, want none", vs)
	}
}

// withResult returns ops with the value at the row and the column of the
// result of statement 0 of operation i changed to v.
func withResult(ops []history.Op, i, row, col int, v history.Value) []history.Op {
	ops = slices.Clone(ops)
	op := ops[i]
	res := op.Response.Results[0]
	res.Rows = slices.Clone(res.Rows)
	res.Rows[row] = slices.Clone(res.Rows[row])
	res.Rows[row][col] = v
	op.Response = &history.Response{Results: []history.StepResult{res}}
	ops[i] = op
	return ops
}

// A read of an expression with another value than the rules give sees no
// committed state.
func TestCheckTransactionsReportsAReadOfAnotherComputedValue(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	if got := history.RowText(ops[exprOpRead].Response.Results[0].Rows[0]); got != `[{"int64":0},{"int64":14},{"decimal":"0.833333333"},{"decimal":"1.2500"},{"int64":5},{"string":"x"},{"decimal":"2.5000"}]` {
		t.Fatalf("the read of expressions returned %s", got)
	}
	// The quotient rounded half to even, and not half away from 0.
	ops = withResult(ops, exprOpRead, 0, 2, history.DecimalValue("0.833333334"))
	checkReports(t, ops, commits, "TX-4", "the reads of operation 2 see no committed state")
}

// An entry that writes another value than the expressions of its statements
// give on the state before it is a violation of TX-3.
func TestCheckTransactionsReportsAnEntryWithAnotherComputedValue(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	commits = slices.Clone(commits)
	ex := tableAfter(t, commits, workload.ExTable)
	u := commitOf(t, commits, 2)
	commits[u] = editEntry(t, commits[u], func(mutations []logentry.Mutation) []logentry.Mutation {
		for k, eff := range mutations {
			p, ok := eff.(logentry.TablePut)
			if !ok || !catalog.RowSpan(ex.ID).Contains(p.Key) {
				continue
			}
			st, err := (codec.Table{TableRef: catalog.TableRef{Def: ex}}).DecodeStored(p.Key, p.Value)
			if err != nil {
				t.Fatal(err)
			}
			kv, err := st.Row(nil, codec.Every())
			if err != nil {
				t.Fatal(err)
			}
			row := kv.Values()
			row[1] = types.Int64Value(9)
			if _, p.Value, err = (codec.Table{TableRef: catalog.TableRef{Def: ex}}).EncodeRow(row); err != nil {
				t.Fatal(err)
			}
			mutations[k] = p
		}
		return mutations
	})
	checkReports(t, ops, commits, "TX-3", "operation 3", `writes the row [{"int64":0}]`, `{"int64":9}`, `{"int64":8}`)
}

// An error with a reason that the statements give on no state that the
// request can read is a violation of TX-4.
func TestCheckTransactionsReportsAnErrorThatNoStateGives(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	ops = slices.Clone(ops)
	op := ops[exprOpDivision]
	op.Reason = "VALUE_OUT_OF_RANGE"
	ops[exprOpDivision] = op
	checkReports(t, ops, commits, "TX-4", "operation 4 failed with VALUE_OUT_OF_RANGE", "they can give DIVISION_BY_ZERO")
}

// A value of uuidv7() that is not greater than a value of a request that
// ended before it does not grow in the order of the generation.
func TestCheckTransactionsReportsAUUIDv7ThatDoesNotGrow(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	ops = withResult(ops, exprOpIDQuery, 0, 0, history.UUIDValue("00000000-0000-7000-8000-000000000000"))
	checkReports(t, ops, commits, "", "operation 6 started after operation 5 ended", "the values of uuidv7() grow in the order of their generation")
}

// A request whose outcome is unknown can run after the client gave up on it.
// Its values of uuidv7() and NOW() then come after those of a request that
// the client sent next: here the inserts of operation 4 commit, the client
// gives up on them before the result arrives, and the Query that it sends
// next gets smaller values.
func TestCheckTransactionsOrdersNoValueAfterAnEndWithAnUnknownOutcome(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	ops = withResult(ops, exprOpIDQuery, 0, 0, history.UUIDValue("00000000-0000-7000-8000-000000000000"))
	ops = withResult(ops, exprOpIDQuery, 0, 1, history.TimestampValue(0, 0))
	op := ops[exprOpIDs]
	op.Outcome, op.Response, op.Error = history.Unknown, nil, "deadline_exceeded: context deadline exceeded"
	ops[exprOpIDs] = op
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("the checks reported %v, want none", vs)
	}
}

// A value of uuidv7() of another version is not a value of uuidv7().
func TestCheckTransactionsReportsAUUIDOfAnotherVersion(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	u, err := uuidvalue.Parse(*ops[exprOpIDQuery].Response.Results[0].Rows[0][0].UUID)
	if err != nil {
		t.Fatal(err)
	}
	u[6] = u[6]&0x0f | 0x40
	ops = withResult(ops, exprOpIDQuery, 0, 0, history.UUIDValue(u.String()))
	checkReports(t, ops, commits, "", "operation 6 got the value", "which is not a UUID of the version 7")
}

// A NOW() before the NOW() and the commit time of a request that ended
// before it goes back with the time of the leader.
func TestCheckTransactionsReportsANowThatGoesBack(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	ops = withResult(ops, exprOpIDQuery, 0, 1, history.TimestampValue(0, 0))
	checkReports(t, ops, commits, "TX-7", "operation 6 started after operation 5 ended", "the time of the leader does not go back")
}

// A transaction writes one value of NOW(), which is not later than its
// commit time.
func TestCheckTransactionsReportsAnotherNowInOneTransaction(t *testing.T) {
	ops, commits, _ := exprScriptRun(t)
	commits = slices.Clone(commits)
	gen := tableAfter(t, commits, workload.GenTable)
	c := commitOf(t, commits, 3)
	commits[c] = editEntry(t, commits[c], func(mutations []logentry.Mutation) []logentry.Mutation {
		for k, eff := range mutations {
			p, ok := eff.(logentry.TablePut)
			if !ok || !catalog.RowSpan(gen.ID).Contains(p.Key) {
				continue
			}
			st, err := (codec.Table{TableRef: catalog.TableRef{Def: gen}}).DecodeStored(p.Key, p.Value)
			if err != nil {
				t.Fatal(err)
			}
			kv, err := st.Row(nil, codec.Every())
			if err != nil {
				t.Fatal(err)
			}
			row := kv.Values()
			if row[2].AsInt64() != 0 {
				continue
			}
			later, ok := row[3].AsTimestamp().Add(mustInterval("1 minute"))
			if !ok {
				t.Fatal("a minute after NOW() is outside the range of TIMESTAMP")
			}
			row[3] = types.TimestampValue(later)
			if _, p.Value, err = (codec.Table{TableRef: catalog.TableRef{Def: gen}}).EncodeRow(row); err != nil {
				t.Fatal(err)
			}
			mutations[k] = p
		}
		return mutations
	})
	checkReports(t, ops, commits, "TX-7", "the transaction of operation 5", "which is the same in one transaction")
	checkReports(t, ops, commits, "TX-7", "the transaction of operation 5 wrote the value", "which is after its commit time")
}
