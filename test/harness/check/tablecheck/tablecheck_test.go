package tablecheck_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestCheckNumbersReportsANumberThatACounterGivesTwice(t *testing.T) {
	state := &tablecheck.NumberState{Given: map[string]map[string]logentry.LSN{}}
	f := checkcore.NewFindings(nil, nil)
	key, err := checkcore.CounterKey(sqlmodel.DefaultTenantLayout(), &catalog.Table{ID: 7, ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "id", AutoIncrement: true}}}}, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	tablecheck.CheckNumbers(state, f, 1, map[string][]history.Value{key: {history.Int64Value(1), history.Int64Value(2)}}, nil, nil)
	tablecheck.CheckNumbers(state, f, 2, map[string][]history.Value{key: {history.Int64Value(3)}}, nil, nil)
	if len(f.Violations()) > 0 {
		t.Fatalf("CheckNumbers reported %v, want none", f.Violations())
	}
	tablecheck.CheckNumbers(state, f, 3, map[string][]history.Value{key: {history.Int64Value(2)}}, nil, nil)
	if len(f.Violations()) != 1 || !bytes.Contains([]byte(f.Violations()[0].Message), []byte("gives the number 2 twice")) {
		t.Errorf("CheckNumbers reported %v, want one violation", f.Violations())
	}
	span := tablekey.AutoIncrementGroupSpan(7)
	tablecheck.CheckNumbers(state, f, 4, map[string][]history.Value{key: {history.Int64Value(1)}}, []logentry.TableDeleteRange{{Lower: span.Start, Upper: span.End}}, nil)
	if len(f.Violations()) != 1 {
		t.Errorf("CheckNumbers reported %v after counter delete, want only first violation", f.Violations())
	}
}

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
		want checkcore.Scenes
	}{
		{"inserts of one unique value", []history.Op{op(0, 0, 3, "", history.Fail, unique(1)), op(1, 1, 2, "", history.OK, unique(1))}, checkcore.Scenes{tablecheck.SceneUniqueContention: 2}},
		{"inserts of two unique values", []history.Op{op(0, 0, 3, "", history.OK, unique(1)), op(1, 1, 2, "", history.OK, unique(2))}, checkcore.Scenes{}},
		{"updates of an indexed column of one worker", []history.Op{op(0, 0, 1, "", history.OK, indexed), op(0, 2, 3, "", history.OK, indexed)}, checkcore.Scenes{}},
		{"updates of an indexed column", []history.Op{op(0, 0, 3, "", history.OK, indexed), op(1, 1, 2, "", history.OK, indexed)}, checkcore.Scenes{tablecheck.SceneIndexedUpdates: 2}},
		{"updates of a generated column", []history.Op{op(0, 0, 3, "ta", history.OK, generated), op(1, 1, 2, "", history.Fail, generated)}, checkcore.Scenes{tablecheck.SceneGeneratedUpdates: 2}},
		{"numbers of two tenants", []history.Op{op(0, 0, 3, "ta", history.OK, number), op(1, 1, 2, "tb", history.OK, number)}, checkcore.Scenes{tablecheck.SceneTenantNumbers: 2}},
		{"numbers of one tenant", []history.Op{op(0, 0, 3, "ta", history.OK, number), op(1, 1, 2, "ta", history.OK, number)}, checkcore.Scenes{}},
		{"numbers that do not overlap", []history.Op{op(0, 0, 1, "ta", history.OK, number), op(1, 2, 3, "tb", history.OK, number)}, checkcore.Scenes{}},
		{"a parent delete and a child insert", []history.Op{op(0, 0, 3, "ta", history.OK, deleteAP), op(1, 1, 2, "", history.Fail, child)}, checkcore.Scenes{tablecheck.SceneParentDeleteChildInsert: 1}},
		{"a parent delete and a child insert of another tenant", []history.Op{op(0, 0, 3, "tb", history.OK, deleteAP), op(1, 1, 2, "", history.Fail, child)}, checkcore.Scenes{}},
		{"a parent delete and a child insert without a tenant", []history.Op{op(0, 0, 3, "", history.OK, deleteNP), op(1, 1, 2, "", history.OK, plainChild)}, checkcore.Scenes{tablecheck.SceneParentDeleteChildInsertNoTenant: 1}},
	} {
		got := tablecheck.CountRuleScenes(tc.ops, nil, 4)
		for _, name := range tablecheck.RuleSceneNames {
			if got[name] != tc.want[name] {
				t.Errorf("%s: scene %s = %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

func TestRowStatementRunsTheStatementsWithoutRows(t *testing.T) {
	for _, sql := range []string{"SET AUTO_INCREMENT ON " + workload.ApTable + " (id) = $p1", "FENCE TENANT REPLACE $p1", "FENCE TENANT FORCE", "UNFENCE TENANT"} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		if names, ok := tablecheck.RowStatement(p.Statement); !ok || len(names) > 0 {
			t.Errorf("RowStatement(%q) = %v, %v; want nil, true", sql, names, ok)
		}
	}
}

// TestNowIsBoundedByTheCommitStampWhenThereIsOne checks that a value of NOW()
// after the commit stamp of its transaction is a violation of TX-7, and that
// a commit with no recorded stamp has no upper bound.
func TestNowIsBoundedByTheCommitStampWhenThereIsOne(t *testing.T) {
	now := workload.ClockStart.Add(time.Hour).Truncate(time.Microsecond)
	written := history.TimestampValue(now.Unix(), int32(now.Nanosecond()))
	for _, tc := range []struct {
		name   string
		stamps map[logentry.LSN]ids.Stamp
		want   int
	}{
		{name: "no stamp", stamps: map[logentry.LSN]ids.Stamp{}},
		{name: "stamp at the value", stamps: map[logentry.LSN]ids.Stamp{2: ids.StampOf(now)}},
		{name: "stamp before the value", stamps: map[logentry.LSN]ids.Stamp{2: ids.StampOf(now.Add(-time.Microsecond))}, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops:         []history.Op{{ID: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}}},
				LSNs:        []logentry.LSN{2},
				CommitOp:    map[logentry.LSN]int{2: 0},
				LeaderStamp: tc.stamps,
			}
			idx := &checkcore.IdempotencyIndex{Marker: []int64{0}, Group: []int{-1}}
			rows := map[logentry.LSN][]tablecheck.GenRow{2: {{U: history.UUIDValue("01890000-0000-7000-8000-000000000001"), T: written}}}
			f := checkcore.NewFindings(nil, nil)
			tablecheck.CheckIDs(h, idx, rows, f)
			got := f.Violations()
			if len(got) != tc.want || tc.want > 0 && got[0].Invariant != "TX-7" {
				t.Fatalf("CheckIDs reported %v, want %d violations of TX-7", got, tc.want)
			}
		})
	}
}
