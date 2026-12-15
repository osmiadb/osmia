package check

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A counter that gives a number of a committed row again breaks the rule
// of AUTO_INCREMENT, until a range that an entry deletes holds the counter.
func TestCheckNumbersReportsANumberThatACounterGivesTwice(t *testing.T) {
	c := &TxChecker{given: map[string]map[string]logentry.LSN{}}
	key, err := CounterKey(&catalog.Table{ID: 7, Columns: []catalog.Column{{ID: 1, Name: "id", AutoIncrement: true}}}, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	c.checkNumbers(1, map[string][]history.Value{key: {history.Int64Value(1), history.Int64Value(2)}}, &entryChanges{})
	c.checkNumbers(2, map[string][]history.Value{key: {history.Int64Value(3)}}, &entryChanges{})
	if len(c.violations) > 0 {
		t.Fatalf("checkNumbers reported %v on numbers that the counter gave once, want none", c.violations)
	}
	c.checkNumbers(3, map[string][]history.Value{key: {history.Int64Value(2)}}, &entryChanges{})
	if len(c.violations) != 1 || !bytes.Contains([]byte(c.violations[0].Message), []byte("gives the number 2 twice")) {
		t.Errorf("checkNumbers reported %v on a number that the counter gave twice, want one violation", c.violations)
	}
	span := keyspace.AutoIncrementGroupSpan(7)
	c.checkNumbers(4, map[string][]history.Value{key: {history.Int64Value(1)}}, &entryChanges{ranges: []logentry.TableDeleteRange{{Lower: span.Start, Upper: span.End}}})
	if len(c.violations) != 1 {
		t.Errorf("checkNumbers reported %v on a number after the delete of its counter, want only the first violation", c.violations)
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
		req := &history.Request{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps}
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
