package check

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A counter that gives a number of a committed row again breaks the rule
// of AUTO_INCREMENT, until a range that an entry deletes holds the counter.
func TestCheckNumbersReportsANumberThatACounterGivesTwice(t *testing.T) {
	c := &TxChecker{}
	var ns tablecheck.NumberState
	key, err := CounterKey(&catalog.Table{ID: 7, ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "id", AutoIncrement: true}}}}, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	tablecheck.CheckNumbers(&ns, &c.findings, 1, map[string][]history.Value{key: {history.Int64Value(1), history.Int64Value(2)}}, nil, nil)
	tablecheck.CheckNumbers(&ns, &c.findings, 2, map[string][]history.Value{key: {history.Int64Value(3)}}, nil, nil)
	if len(c.Violations()) > 0 {
		t.Fatalf("checkNumbers reported %v on numbers that the counter gave once, want none", c.Violations())
	}
	tablecheck.CheckNumbers(&ns, &c.findings, 3, map[string][]history.Value{key: {history.Int64Value(2)}}, nil, nil)
	if len(c.Violations()) != 1 || !bytes.Contains([]byte(c.Violations()[0].Message), []byte("gives the number 2 twice")) {
		t.Errorf("checkNumbers reported %v on a number that the counter gave twice, want one violation", c.Violations())
	}
	span := tablekey.AutoIncrementGroupSpan(7)
	tablecheck.CheckNumbers(&ns, &c.findings, 4, map[string][]history.Value{key: {history.Int64Value(1)}}, []logentry.TableDeleteRange{{Lower: span.Start, Upper: span.End}}, nil)
	if len(c.Violations()) != 1 {
		t.Errorf("checkNumbers reported %v on a number after the delete of its counter, want only the first violation", c.Violations())
	}
}

// TestCountRuleScenesCountsTheScenesOfTheHistory checks the scenes of the
// tables of the rules that the history shows: inserts of one unique value,
// updates of an indexed column and of the column of a generated column,
// inserts of numbered rows of two tenants, and the delete of a parent with
// the insert of its child, in a tenant and without a tenant column. Batches
// of one worker, and batches that do not overlap, do not count.
func TestCountRuleScenesCountsTheScenesOfTheHistory(t *testing.T) {
	op := func(w, invoked, ended int, tn string, o history.Outcome, steps ...history.Step) history.Op {
		var tnOpt opt.Val[string]
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		req := &history.Request{Tenant: tnOpt, Body: history.ExecuteTxRequest{Steps: steps}}
		return history.Op{Worker: w, Request: req, Outcome: o, Invoked: invoked, Ended: ended}
	}
	i, s := history.Int64Value, history.StringValue
	unique := func(u int64) history.Step {
		return history.Step{SQL: "INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{i(9), i(u), i(0), s("m")}}
	}
	indexed := history.Step{SQL: "UPDATE np SET c = $p1, w = $p2 WHERE id = $p3", Params: []history.Value{i(1), s("m"), i(0)}}
	generated := history.Step{SQL: "UPDATE ap SET n = n + $p1, w = $p2 WHERE id = $p3", Params: []history.Value{i(1), s("m"), i(1)}}
	number := history.Step{SQL: "INSERT INTO ap (n, w) VALUES ($p1, $p2)", Params: []history.Value{i(100), s("m")}}
	deleteAP := history.Step{SQL: "DELETE FROM ap WHERE id = $p1", Params: []history.Value{i(2)}}
	child := history.Step{SQL: "INSERT INTO ac (g, p, k, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{s("ta"), i(2), i(5), s("m")}}
	deleteNP := history.Step{SQL: "DELETE FROM np WHERE id = $p1", Params: []history.Value{i(1)}}
	plainChild := history.Step{SQL: "INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3)", Params: []history.Value{i(9), i(1), s("m")}}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		want Scenes
	}{
		{"inserts of one unique value", []history.Op{op(0, 0, 3, "", history.Fail, unique(1)), op(1, 1, 2, "", history.OK, unique(1))}, Scenes{SceneUniqueContention: 2}},
		{"inserts of two unique values", []history.Op{op(0, 0, 3, "", history.OK, unique(1)), op(1, 1, 2, "", history.OK, unique(2))}, Scenes{}},
		{"updates of an indexed column of one worker", []history.Op{op(0, 0, 1, "", history.OK, indexed), op(0, 2, 3, "", history.OK, indexed)}, Scenes{}},
		{"updates of an indexed column", []history.Op{op(0, 0, 3, "", history.OK, indexed), op(1, 1, 2, "", history.OK, indexed)}, Scenes{SceneIndexedUpdates: 2}},
		{"updates of a generated column", []history.Op{op(0, 0, 3, "ta", history.OK, generated), op(1, 1, 2, "", history.Fail, generated)}, Scenes{SceneGeneratedUpdates: 2}},
		{"numbers of two tenants", []history.Op{op(0, 0, 3, "ta", history.OK, number), op(1, 1, 2, "tb", history.OK, number)}, Scenes{SceneTenantNumbers: 2}},
		{"numbers of one tenant", []history.Op{op(0, 0, 3, "ta", history.OK, number), op(1, 1, 2, "ta", history.OK, number)}, Scenes{}},
		{"numbers that do not overlap", []history.Op{op(0, 0, 1, "ta", history.OK, number), op(1, 2, 3, "tb", history.OK, number)}, Scenes{}},
		{"a parent delete and a child insert", []history.Op{op(0, 0, 3, "ta", history.OK, deleteAP), op(1, 1, 2, "", history.Fail, child)}, Scenes{SceneParentDeleteChildInsert: 1}},
		{"a parent delete and a child insert of another tenant", []history.Op{op(0, 0, 3, "tb", history.OK, deleteAP), op(1, 1, 2, "", history.Fail, child)}, Scenes{}},
		{"a parent delete and a child insert without a tenant", []history.Op{op(0, 0, 3, "", history.OK, deleteNP), op(1, 1, 2, "", history.OK, plainChild)}, Scenes{SceneParentDeleteChildInsertNoTenant: 1}},
	} {
		got := CountRuleScenes(tc.ops, 4)
		for _, name := range RuleSceneNames {
			if got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

// TestCheckAutoIncrementsReportsTheBreaks checks the checks of SET
// AUTO_INCREMENT and of the reads of system.auto_increments on the fixture
// fence_tenant: a read of a value that the counter never had, a read
// without a tenant with a counter of apTable, a read of another tenant, a
// read of no row or of two rows of the counter, a SET AUTO_INCREMENT above
// the counter that the entry writes, and the numbers after it, are
// violations.
func TestCheckAutoIncrementsReportsTheBreaks(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	row := func(ops []history.Op) []history.Value { return ops[fenceOpCounters].Response.Results[0].Rows[0] }
	if got := row(ops); len(got) != autoIncrementsColumns || got[4].Uint64 == nil {
		t.Fatalf("the read of system.auto_increments of the fixture has the row %v", got)
	}
	withRead := func(change func(ops []history.Op, r []history.Value)) []history.Op {
		out := slices.Clone(ops)
		op := out[fenceOpCounters]
		r := slices.Clone(row(ops))
		res := op.Response.Results[0]
		res.Rows = [][]history.Value{r}
		op.Response = &history.Response{Results: []history.StepResult{res}}
		out[fenceOpCounters] = op
		change(out, r)
		return out
	}
	cases := []struct {
		name string
		ops  []history.Op
		inv  string
		part string
	}{
		{"a value that the counter never had", withRead(func(_ []history.Op, r []history.Value) { r[4] = history.Uint64Value(*r[4].Uint64 + 1) }), "TX-3", "last_value"},
		{"a counter of apTable without a tenant", withRead(func(ops []history.Op, _ []history.Value) {
			req := *ops[fenceOpCounters].Request
			req.Tenant = opt.None[string]()
			ops[fenceOpCounters].Request = &req
		}), "TX-3", "without a tenant"},
		{"a counter of another tenant", withRead(func(_ []history.Op, r []history.Value) { r[3] = history.StringValue("fence-z") }), "TN-1", "reads the counter of the tenant"},
		{"no row of the counter of the tenant", withRead(func(ops []history.Op, _ []history.Value) {
			ops[fenceOpCounters].Response.Results[0].Rows = nil
		}), "TX-3", "reads no row"},
		{"two rows of the counter of the tenant", withRead(func(ops []history.Op, r []history.Value) {
			ops[fenceOpCounters].Response.Results[0].Rows = [][]history.Value{r, r}
		}), "TX-3", "reads two rows"},
	}
	for _, tc := range cases {
		wantViolation(t, tc.name, checkFenceFixture(t, tc.ops, commits, shardOf).Violations(), tc.inv, tc.part)
	}
	raised := slices.Clone(ops)
	req := *raised[fenceOpFence].Request
	steps := slices.Clone(req.Steps())
	steps[1].Params = []history.Value{history.Int64Value(1 << 20)}
	req = replaceSteps(req, steps)
	raised[fenceOpFence].Request = &req
	vs := checkFenceFixture(t, raised, commits, shardOf).Violations()
	wantViolation(t, "a SET AUTO_INCREMENT above the counter of its entry", vs, "TX-2", "raises it to 1048576")
	wantViolation(t, "a number below the SET AUTO_INCREMENT before it", vs, "TX-3", "after its SET AUTO_INCREMENT")
}

// TestCheckRaisesChecksEachNumberAgainstTheRaisesBeforeIt runs a batch of
// SET AUTO_INCREMENT = 10, an INSERT, SET AUTO_INCREMENT = 20, and an
// INSERT: the number of the first INSERT is above 10 and need not be above
// 20, and the number of the second INSERT is above 20.
func TestCheckRaisesChecksEachNumberAgainstTheRaisesBeforeIt(t *testing.T) {
	tbl := &catalog.Table{
		ID: 7,
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64), AutoIncrement: true},
				{ID: 2, Name: "v", Type: types.Of(types.Int64)},
			},
			MaxColumnID: 2,
		},
		PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{1}},
	}
	m := txmodel.NewModel()
	applyTableFixture(t, m, 1, "t", tbl)
	key, err := CounterKey(tbl, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	raise := func(b *txmodel.BatchRun, n int) {
		t.Helper()
		p, err := syntax.Parse(fmt.Sprintf("SET AUTO_INCREMENT ON t (id) = %d", n))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Run(p.Statement, nil); err != nil {
			t.Fatal(err)
		}
	}
	insert := func(b *txmodel.BatchRun, v int) {
		t.Helper()
		p, err := syntax.Parse(fmt.Sprintf("INSERT INTO t (v) VALUES (%d)", v))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.Run(p.Statement, nil); err != nil {
			t.Fatal(err)
		}
	}
	check := func(first, second int64) []history.Violation {
		recorded := []history.Value{history.Int64Value(first), history.Int64Value(second)}
		b := txmodel.NewBatchRun(txmodel.BatchRunConfig{
			Model:        m,
			Changes:      txmodel.NewEntryChanges(),
			EventHist:    nil,
			Tenant:       "",
			SharedTables: nil,
			IDs:          sqlmodel.AnyVolatile{},
			Numbers:      map[string][]history.Value{key: recorded},
			Recorded:     map[string][]history.Value{key: recorded},
			MissingName:  nil,
			EmitFails:    nil,
			EmitResult:   nil,
			DLQFails:     nil,
		})
		raise(b, 10)
		insert(b, 100)
		raise(b, 20)
		insert(b, 200)
		c := &TxChecker{tables: tablecheck.NewTracker()}
		ctrBytes := encodeCounterFixture(t, uint64(second))
		rowIDKey, rerr := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
		if rerr != nil {
			t.Fatal(rerr)
		}
		c.tables.CheckNumbers(&c.findings, 1, nil, nil, map[string][]byte{key: ctrBytes})
		ws := b.WriteSnapshot()
		c.tables.CheckEntryWrites(m.View(tablecheck.MatchPageResult), 1, tablecheck.BatchWrites{
			Entries:        ws.Entries,
			RowIDMapValues: ws.RowIDMapValues,
			RevValues:      ws.RevValues,
			BitmapDeltas:   ws.BitmapDeltas,
			Ranges:         ws.Ranges,
			Counters:       ws.Counters,
			RowIDCounters:  ws.RowIDCounters,
			Raises:         ws.Raises,
			Recorded:       ws.Recorded,
		}, tablecheck.WriteChanges{
			Counters:      map[string][]byte{key: ctrBytes},
			RowIDCounters: map[string][]byte{string(rowIDKey): encodeRowIDCounterFixture(t, 2)},
		}, func(inv, format string, args ...any) {
			c.findings.AddViolation(inv, format, args...)
		}, func(name string, n uint64) {
			c.findings.RecordScene(name, n)
		})
		return c.Violations()
	}
	if vs := check(11, 21); len(vs) > 0 {
		t.Errorf("checkRaises reported %v on the numbers 11 and 21, want none", vs)
	}
	wantViolation(t, "a number of the second INSERT below the second SET AUTO_INCREMENT", check(11, 15), "TX-3", "the number 15")
	wantViolation(t, "a number of the first INSERT below the first SET AUTO_INCREMENT", check(9, 21), "TX-3", "the number 9")
}

// TestRowStatementRunsTheStatementsWithoutRows checks that the checks of
// the errors run a batch with SET AUTO_INCREMENT, FENCE TENANT, or UNFENCE
// TENANT: a failure of another statement of such a batch, such as
// NOT_NULL_VIOLATION, is an error that the checks compute.
func TestRowStatementRunsTheStatementsWithoutRows(t *testing.T) {
	for _, sql := range []string{"SET AUTO_INCREMENT ON " + workload.ApTable + " (id) = $p1", "FENCE TENANT REPLACE $p1", "FENCE TENANT FORCE", "UNFENCE TENANT"} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		if names, ok := rowStatement(p.Statement); !ok || len(names) > 0 {
			t.Errorf("rowStatement of %q returned %v and %v, want no table and true", sql, names, ok)
		}
	}
}
