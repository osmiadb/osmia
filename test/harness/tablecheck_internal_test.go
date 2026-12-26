package harness

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/opt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The operations of ruleRequests, by their numbers in the history.
const (
	rDDL = iota
	rSetupShared
	rSetupTA
	rSetupTB
	rPaths
	rChildren
	rChildPaths
	rIn
	rUnique
	rCheck
	rReference
	rDependents
	rNumbers
	rIndexed
	rManager
	rAfter
)

// ruleRequests are requests on the tables of the rules that one worker sends
// one after the other, so that the history and the commits are the same in
// each run. The tenants ta and tb each number their rows of apTable from 1,
// so both have a row at the key 1, and each has a child of it in acTable.
// In emTable, the tenant ta has the row 0, its reports 1 and 2, and 3, the
// report of 1.
func ruleRequests() []workload.TxOp {
	i, s, null := history.Int64Value, history.StringValue, history.NullValue()
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	query := func(sql string, params ...history.Value) workload.TxOp {
		return workload.QueryStepOp("", step(sql, params...))
	}
	batch := func(tn string, steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp(tn, steps...)
	}
	ddl := []history.Step{{SQL: workload.CreateTenantType}, {SQL: workload.CreateMarkerTable}, {SQL: workload.CreateTenantMarkerTable}}
	for _, sql := range workload.CreateRuleTables {
		ddl = append(ddl, history.Step{SQL: sql})
	}
	ddlOp := batch("", ddl...)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(10), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		rDDL: ddlOp,
		rSetupShared: batch("",
			step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8)", i(0), i(0), i(0), s("a"), i(1), i(1), i(1), s("b")),
			step("INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3)", i(10), i(0), s("c")),
			workload.MarkerStep(1)),
		rSetupTA: batch("ta",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4)", i(100), s("a1"), i(90), s("a2")),
			step("INSERT INTO ac (p, k, w) VALUES ($p1, $p2, $p3)", i(1), i(0), s("x")),
			step("INSERT INTO em (id, m, w) VALUES ($p1, $p2, $p3), ($p4, $p5, $p6), ($p7, $p8, $p9), ($p10, $p11, $p12)",
				i(0), null, s("e0"), i(1), i(0), s("e1"), i(2), i(0), s("e2"), i(3), i(1), s("e3")),
			workload.MarkerStepIn("ta", 11)),
		rSetupTB: batch("tb",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2)", i(100), s("b1")),
			step("INSERT INTO ac (p, k, w) VALUES ($p1, $p2, $p3)", i(1), i(0), s("y")),
			workload.MarkerStepIn("tb", 12)),
		rPaths:      query("CROSS TENANT " + workload.PathsAndChildren),
		rChildren:   query("CROSS TENANT SELECT x.g, x.id, x.n, x.d, ARRAY(SELECT c.k FROM ac AS c WHERE c.p = x.id AND c.g = x.g ORDER BY k) AS ks FROM ap AS x"),
		rChildPaths: query("CROSS TENANT SELECT c.g, c.p, c.pl.n, c.pl.d FROM ac AS c"),
		rIn:         query("SELECT c.id FROM nc AS c WHERE c.p IN (SELECT x.id FROM np AS x WHERE x.c = $p1)", i(0)),
		rUnique:     batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4)", i(5), i(1), i(0), s("f")), workload.MarkerStep(2)),
		rCheck:      batch("ta", step("UPDATE ap SET n = n + $p1, w = $p2 WHERE id = $p3", i(-200), s("f"), i(1)), workload.MarkerStepIn("ta", 3)),
		rReference:  batch("tb", step("INSERT INTO ac (p, k, w) VALUES ($p1, $p2, $p3)", i(2), i(5), s("f")), workload.MarkerStepIn("tb", 4)),
		rDependents: batch("", step("DELETE FROM np WHERE id = $p1", i(0)), workload.MarkerStep(5)),
		rNumbers: batch("ta",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4) RETURNING id, n, d", i(100), s("a3"), i(80), s("a4")),
			step("UPDATE ap SET n = n + $p1, w = $p2 WHERE id = $p3 RETURNING id, n, d", i(10), s("a1"), i(1)),
			workload.MarkerStepIn("ta", 6)),
		rIndexed: batch("", step("UPDATE np SET c = $p1, u = $p2, w = $p3 WHERE id = $p4", i(2), null, s("b"), i(1)), workload.MarkerStep(7)),
		rManager: batch("ta", step("DELETE FROM em WHERE id = $p1 OR m = $p2", i(1), i(1)), workload.MarkerStepIn("ta", 8)),
		rAfter:   query("SELECT x.id, x.u, x.c FROM np AS x WHERE x.c = $p1", i(2)),
	}
}

// ruleScript runs ruleRequests on a server, and returns the history, the
// commits, and the content of the Table / State layer that the server kept
// at its stop.
func ruleScript(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	reqs := ruleRequests()
	want := make([]history.Outcome, len(reqs))
	for i := range want {
		want[i] = history.OK
	}
	for _, i := range []int{rUnique, rCheck, rReference, rDependents} {
		want[i] = history.Fail
	}
	return runScript(t, reqs, want)
}

func TestTheChecksFindNoViolationInTheRuleScript(t *testing.T) {
	ops, commits, state := ruleScript(t)
	c, err := check.Transactions(ops, commits)
	if err != nil || len(c.Violations()) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the rule script, want none", c.Violations(), err)
	}
	if vs := check.CheckState(state, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the state of the rule script, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the rule script, want none", vs)
	}
	for _, name := range []string{check.SceneManagerAndReports, check.SceneEqualNumbers} {
		if c.Scenes()[name] == 0 {
			t.Errorf("the scene %s did not happen in the rule script", name)
		}
	}
	if n := check.CountRuleScenes(ops, len(ops))[check.ScenePathsWithoutTenant]; n != 1 {
		t.Errorf("the scene %s happened %d times in the rule script, want 1", check.ScenePathsWithoutTenant, n)
	}
}

// The script gives the rows and the errors that the rules give, which the
// model of the checks also computes: a test of the script against the model
// alone would pass with a model that agrees with a wrong server. A path and
// a list of children without a tenant ID read the rows of the tenant of
// their row, so the equal keys of two tenants do not mix.
func TestTheRuleScriptReturnsTheRowsOfTheRules(t *testing.T) {
	ops, _, _ := ruleScript(t)
	i, s, null := history.Int64Value, history.StringValue, history.NullValue()
	arr := func(vs ...history.Value) history.Value { return history.ArrayValue(vs...) }
	for _, tc := range []struct {
		op, step int
		want     [][]history.Value
	}{
		{rPaths, 0, [][]history.Value{
			rowOf(i(0), null, null, null, arr(i(1), i(2))),
			rowOf(i(1), i(0), s("e0"), null, arr(i(3))),
			rowOf(i(2), i(0), s("e0"), null, arr()),
			rowOf(i(3), i(1), s("e1"), i(0), arr()),
		}},
		{rChildren, 0, [][]history.Value{
			rowOf(s("ta"), i(1), i(100), i(200), arr(i(0))),
			rowOf(s("ta"), i(2), i(90), i(180), arr()),
			rowOf(s("tb"), i(1), i(100), i(200), arr(i(0))),
		}},
		{rChildPaths, 0, [][]history.Value{rowOf(s("ta"), i(1), i(100), i(200)), rowOf(s("tb"), i(1), i(100), i(200))}},
		{rIn, 0, [][]history.Value{rowOf(i(10))}},
		{rNumbers, 0, [][]history.Value{rowOf(i(3), i(100), i(200)), rowOf(i(4), i(80), i(160))}},
		{rNumbers, 1, [][]history.Value{rowOf(i(1), i(110), i(220))}},
		{rAfter, 0, [][]history.Value{rowOf(i(1), null, i(2))}},
	} {
		got := history.RowSet(ops[tc.op].Response.Results[tc.step].Rows)
		if want := history.RowSet(tc.want); !slices.Equal(got, want) {
			t.Errorf("statement %d of operation %d returned %v, want %v", tc.step, tc.op, got, want)
		}
	}
	for op, reason := range map[int]string{rUnique: "UNIQUE_VIOLATION", rCheck: "CHECK_VIOLATION", rReference: "REFERENCE_VIOLATION", rDependents: "DEPENDENTS_EXIST"} {
		if ops[op].Reason != reason {
			t.Errorf("operation %d failed with %q, want %s", op, ops[op].Reason, reason)
		}
	}
	if got := ops[rManager].Response.Results[0].MatchedCount; got != 2 {
		t.Errorf("the DELETE of a manager and its report deleted %d rows, want 2", got)
	}
}

// withParam returns ops with the parameter k of statement j of operation i
// set to v.
func withParam(ops []history.Op, i, j, k int, v history.Value) []history.Op {
	ops = slices.Clone(ops)
	op := ops[i]
	req := *op.Request
	steps := slices.Clone(req.Steps())
	steps[j].Params = slices.Clone(steps[j].Params)
	steps[j].Params[k] = v
	req, err := req.WithSteps(steps)
	if err != nil {
		panic(err)
	}
	op.Request = &req
	ops[i] = op
	return ops
}

// A request that failed with the error of a rule whose statements give that
// error on no state that the request can have read is a violation of TX-4:
// the server failed it on a state that no commit made, or ran the rule
// wrongly.
func TestCheckTransactionsReportsAnErrorOfARuleThatNoStateGives(t *testing.T) {
	for _, tc := range []struct {
		name    string
		op, k   int
		v       history.Value
		reason  string
		message string
	}{
		{"a unique value that no row has", rUnique, 1, history.Int64Value(7), "UNIQUE_VIOLATION", "operation 8 failed with UNIQUE_VIOLATION"},
		{"an amount that keeps the CHECK", rCheck, 0, history.Int64Value(0), "CHECK_VIOLATION", "operation 9 failed with CHECK_VIOLATION"},
		{"a link to a row of the tenant", rReference, 0, history.Int64Value(1), "REFERENCE_VIOLATION", "operation 10 failed with REFERENCE_VIOLATION"},
		{"the delete of a row that no link names", rDependents, 0, history.Int64Value(1), "DEPENDENTS_EXIST", "operation 11 failed with DEPENDENTS_EXIST"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, commits, _ := ruleScript(t)
			checkReports(t, withParam(ops, tc.op, 0, tc.k, tc.v), commits, "TX-4", tc.message, "give that error on no committed state")
		})
	}
}

// A path or a list of children without a tenant ID that reads a row of
// another tenant gives rows of no state.
func TestCheckTransactionsReportsAPathAndChildrenOfAnotherTenant(t *testing.T) {
	i, s := history.Int64Value, history.StringValue
	for _, tc := range []struct {
		name string
		op   int
		rows [][]history.Value
	}{
		{"a path to the row of another tenant", rChildPaths, [][]history.Value{rowOf(s("ta"), i(1), i(100), i(200)), rowOf(s("tb"), i(1), i(90), i(180))}},
		{"the children of two tenants", rChildren, [][]history.Value{
			rowOf(s("ta"), i(1), i(100), i(200), history.ArrayValue(i(0), i(0))),
			rowOf(s("ta"), i(2), i(90), i(180), history.ArrayValue()),
			rowOf(s("tb"), i(1), i(100), i(200), history.ArrayValue(i(0), i(0))),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, commits, _ := ruleScript(t)
			checkReports(t, withRows(ops, tc.op, 0, tc.rows...), commits, "TX-4", "see no committed state")
		})
	}
}

// An entry that writes a generated column with another value than its
// expression gives writes that its statements do not give (TX-3).
func TestCheckTransactionsReportsAGeneratedColumnOfAnotherValue(t *testing.T) {
	ops, commits, state := ruleScript(t)
	ap := tableOf(t, state, workload.ApTable)
	d, _ := ap.ColumnIndexByName("d")
	k := commitOf(t, commits, 6)
	commits = slices.Clone(commits)
	commits[k] = editEntry(t, commits[k], func(ms []logentry.Mutation) []logentry.Mutation {
		for j, eff := range ms {
			p, ok := eff.(logentry.TablePut)
			if !ok || !catalog.RowSpan(ap.ID).Contains(p.Key) {
				continue
			}
			st, err := (codec.Table{TableRef: catalog.TableRef{Def: ap}}).DecodeStored(p.Key, p.Value)
			if err != nil {
				t.Fatal(err)
			}
			kv, err := st.Row(nil, codec.Every())
			if err != nil {
				t.Fatal(err)
			}
			row, rowID := kv.Values(), kv.RowID()
			row[d] = types.Int64Value(row[d].AsInt64() + 1)
			_, value, err := codec.Table{TableRef: catalog.TableRef{Def: ap}}.EncodeRow(row)
			if err != nil {
				t.Fatal(err)
			}
			if rowID != 0 {
				value = codec.PrependRowID(value, rowID)
			}
			ms[j] = logentry.TablePut{Key: p.Key, Value: value}
			break
		}
		return ms
	})
	checkReports(t, ops, commits, "TX-3", "operation 12", "and its statements write")
}

// An entry that lacks a write of an entry of an index, or that writes an
// entry that no statement writes, breaks TX-2.
func TestCheckTransactionsReportsTheEntriesOfAnIndexThatNoStatementWrites(t *testing.T) {
	ops, commits, state := ruleScript(t)
	np := tableOf(t, state, workload.NpTable)
	k := commitOf(t, commits, 7)
	isEntry := func(eff logentry.Mutation) bool {
		p, ok := eff.(logentry.TablePut)
		return ok && bytes.HasPrefix(p.Key, keys.IndexEntry.Tag()) && tablekey.IndexEntryGroupSpan(np.ID).Contains(p.Key)
	}
	edited := slices.Clone(commits)
	edited[k] = editEntry(t, commits[k], func(ms []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(ms, isEntry)
	})
	checkReports(t, ops, edited, "TX-2", "operation 13", "does not write the entry")
	edited[k] = editEntry(t, commits[k], func(ms []logentry.Mutation) []logentry.Mutation {
		for _, eff := range ms {
			if isEntry(eff) {
				p := eff.(logentry.TablePut)
				return append(ms, logentry.TablePut{Key: append(slices.Clone(p.Key), 0), Value: p.Value})
			}
		}
		t.Fatal("the entry of the UPDATE writes no entry of the index")
		return ms
	})
	checkReports(t, ops, edited, "TX-2", "operation 13", "which no statement of the batch writes")
}

// An entry that writes a counter of an AUTO_INCREMENT column whose numbers
// no statement of its batch takes breaks TX-2.
func TestCheckTransactionsReportsACounterThatNoStatementTakes(t *testing.T) {
	ops, commits, state := ruleScript(t)
	ap := tableOf(t, state, workload.ApTable)
	id, _ := ap.ColumnIndexByName("id")
	key, err := check.CounterKey(sqlmodel.DefaultTenantLayout(), ap, int(id), "tb")
	if err != nil {
		t.Fatal(err)
	}
	k := commitOf(t, commits, 7)
	commits = slices.Clone(commits)
	commits[k] = editEntry(t, commits[k], func(ms []logentry.Mutation) []logentry.Mutation {
		return append(ms, logentry.TablePut{Key: []byte(key), Value: []byte{8, 9}})
	})
	checkReports(t, ops, commits, "TX-2", "operation 13", "which no statement of the batch takes numbers from")
}

// A same-batch INSERT followed by DELETE on a tenanted bitmap-indexed table
// allocates and deletes a transient row ID in that tenant's own counter space.
// A pre-existing row with the same numeric row ID in another tenant must not
// mask that transient row ID during TX-2 entry prediction.
func TestCheckTransactionsTransientTenantRowIDDoesNotCollideAcrossTenants(t *testing.T) {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	batch := func(tn string, steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp(tn, steps...)
	}
	ddlOp := batch("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateRuleTables[2]})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(10), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		batch("tenant-0",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4)", i(100), s("t0-1"), i(100), s("t0-2")),
			workload.MarkerStepIn("tenant-0", 1)),
		batch("tenant-1",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2)", i(100), s("t1-1")),
			workload.MarkerStepIn("tenant-1", 2)),
		batch("tenant-1",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2)", i(100), s("t1-2")),
			step("DELETE FROM ap WHERE id = $p1", i(2)),
			workload.MarkerStepIn("tenant-1", 3)),
	}
	want := []history.Outcome{history.OK, history.OK, history.OK, history.OK}
	ops, commits, state := runScript(t, reqs, want)
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatalf("CheckTransactions returned error: %v", err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported violations on same-batch INSERT+DELETE across tenants: %v", c.Violations())
	}
	if vs := check.CheckState(state, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState reported violations: %v", vs)
	}
}

// TX-2: an entry that writes a row of an input row that ON ROW ERROR SKIP
// skipped, with the row ID of a row that it wrote.
func TestCheckTransactionsReportsARowOfASkippedInputRow(t *testing.T) {
	ops, commits, _ := skipScript(t)
	commits = slices.Clone(commits)
	k := commitOf(t, commits, 2)
	written := rowKeyIn(t, commits, workload.NpTable, history.Int64Value(3), history.NullValue(), history.Int64Value(1), history.StringValue("b"))
	skipped := rowKeyIn(t, commits, workload.NpTable, history.Int64Value(5), history.NullValue(), history.Int64Value(1), history.StringValue("b"))
	commits[k] = editEntry(t, commits[k], func(mutations []logentry.Mutation) []logentry.Mutation {
		for _, m := range mutations {
			if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, written) {
				return append(mutations, logentry.TablePut{Key: skipped, Value: p.Value})
			}
		}
		t.Fatal("the entry of the skip script writes no row 3 of np")
		return nil
	})
	checkReports(t, ops, commits, "TX-2", fmt.Sprintf("operation %d writes the row [{\"int64\":5}]", skSkipParents), "which no statement of the batch writes")
}

// rowIDPutOf returns a put of the entry of the commit of the marker m whose
// key is in the span that span gives for the table np.
func rowIDPutOf(t *testing.T, commits []history.Commit, m int64, span func(ids.ObjectID) keyspace.Span) logentry.TablePut {
	t.Helper()
	np := rowSpanOf(t, commits, workload.NpTable)
	id, err := check.RowTable(np.Start)
	if err != nil {
		t.Fatal(err)
	}
	for _, eff := range effectsOf(t, commits[commitOf(t, commits, m)]) {
		if p, ok := eff.(logentry.TablePut); ok && span(id).Contains(p.Key) {
			return p
		}
	}
	t.Fatalf("the entry of the marker %d writes no key of the span of the table np", m)
	return logentry.TablePut{}
}

// TX-2: an entry that writes a row_id_map entry for an input row that ON
// ROW ERROR SKIP skipped: the next row ID after the row that the statement
// wrote, which no row of the entry has.
func TestCheckTransactionsReportsARowIDOfASkippedInputRow(t *testing.T) {
	ops, commits, _ := skipScript(t)
	commits = slices.Clone(commits)
	written := rowIDPutOf(t, commits, 2, tablekey.RowIdMapGroupSpan)
	table, tenant, rowID, err := tablekey.DecodeRowIdMapKey(written.Key, 0)
	if err != nil {
		t.Fatal(err)
	}
	skipped, err := tablekey.RowIdMapKey(table, tenant, rowID+1)
	if err != nil {
		t.Fatal(err)
	}
	k := commitOf(t, commits, 2)
	commits[k] = editEntry(t, commits[k], func(mutations []logentry.Mutation) []logentry.Mutation {
		return append(mutations, logentry.TablePut{Key: skipped, Value: written.Value})
	})
	checkReports(t, ops, commits, "TX-2", fmt.Sprintf("operation %d", skSkipParents), fmt.Sprintf("writes the entry %x, which no statement of the batch writes", skipped))
}

// TX-2: an entry of an INSERT that skips each of its input rows, which
// writes the row_id_counter of the table: no row of the entry took a row
// ID.
func TestCheckTransactionsReportsARowIDCounterOfSkippedInputRows(t *testing.T) {
	ops, commits, _ := skipScript(t)
	commits = slices.Clone(commits)
	counter := rowIDPutOf(t, commits, 2, tablekey.RowIdCounterGroupSpan)
	k := commitOf(t, commits, 10)
	commits[k] = editEntry(t, commits[k], func(mutations []logentry.Mutation) []logentry.Mutation {
		return append(mutations, counter)
	})
	checkReports(t, ops, commits, "TX-2", fmt.Sprintf("operation %d", skAllSkipped), fmt.Sprintf("writes the row_id_counter %x, which no statement of the batch allocates row IDs from", counter.Key))
}

// TX-2: an entry that gives a row the number of a counter of an
// AUTO_INCREMENT column that an input row skipped by ON ROW ERROR SKIP took
// before it: the numbers of the two rows that it wrote leave no number
// between them for the skipped row.
func TestCheckTransactionsReportsTheNumberOfASkippedInputRow(t *testing.T) {
	ops, commits, _ := skipScript(t)
	commits = slices.Clone(commits)
	rows := ops[skNumbers].Response.Results[0].Rows
	if len(rows) != 2 || rows[0][0].Int64 == nil || rows[1][0].Int64 == nil {
		t.Fatalf("the insert into ap of the skip script returned %v, want two rows", rows)
	}
	first, second := *rows[0][0].Int64, *rows[1][0].Int64
	if second < first+2 {
		t.Fatalf("the insert into ap of the skip script gave the numbers %d and %d, with no number between them for its skipped row", first, second)
	}
	tables := tablesAfter(t, commits)
	ap := tables[workload.ApTable]
	g, err := sqlmodel.TenantValue(ap.Columns[0], "ta")
	if err != nil {
		t.Fatal(err)
	}
	keyOf := func(id int64) []byte {
		key, err := check.RowRawKey(ap, []history.Value{g, history.Int64Value(id), history.Int64Value(2), history.Int64Value(4), history.StringValue("n")})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	from, to := keyOf(second), keyOf(first+1)
	k := commitOf(t, commits, 4)
	moved := false
	commits[k] = editEntry(t, commits[k], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, m := range mutations {
			if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, from) {
				mutations[i], moved = logentry.TablePut{Key: to, Value: p.Value}, true
			}
		}
		return mutations
	})
	if !moved {
		t.Fatal("the entry of the insert into ap of the skip script writes no row of its last number")
	}
	checkReports(t, ops, commits, "TX-2", fmt.Sprintf("gives the number %d to a row of the INSERT into the table ap after the number %d, and 1 rows between them took numbers that no row has", first+1, first))
}

// The serial run writes the numbers that the committed entry of an INSERT
// with ON ROW ERROR SKIP gave to its rows, and 0 for its skipped row, also
// when the response of the transaction is lost: the model gives the input
// rows that the statement skipped on the state before the entry.
func TestSerialNumbersPinTheNumbersOfASkipWithALostResponse(t *testing.T) {
	ops, commits, state := skipScript(t)
	ops = slices.Clone(ops)
	rows := ops[skNumbers].Response.Results[0].Rows
	if len(rows) != 2 || rows[0][0].Int64 == nil || rows[1][0].Int64 == nil {
		t.Fatalf("the insert into ap of the skip script returned %v, want two rows", rows)
	}
	first, second := *rows[0][0].Int64, *rows[1][0].Int64
	ops[skNumbers].Outcome, ops[skNumbers].Response = history.Unknown, nil
	c, err := check.Transactions(ops, commits)
	if err != nil || len(c.Violations()) > 0 {
		t.Fatalf("CheckTransactions reported %v, %v on the skip script with a lost response, want none", c.Violations(), err)
	}
	lsn := commits[commitOf(t, commits, 4)].LSN
	steps := c.SerialNumbers(skNumbers, lsn)
	want := fmt.Sprintf("INSERT INTO ap (id, n, w) VALUES (%d, $p1, $p2), (0, $p3, $p4), (%d, $p5, $p6) ON ROW ERROR SKIP", first, second)
	if !strings.HasPrefix(steps[0].SQL, want) {
		t.Errorf("the serial run sends %q for the insert into ap, want %q", steps[0].SQL, want)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the skip script with a lost response, want none", vs)
	}
}
