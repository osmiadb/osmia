package ddlcheck

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const testEventID catalog.ObjectID = 50

func testEventsDef(t *testing.T, id catalog.ObjectID, sql string) sqlmodel.EventDef {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	s := p.Statement.(*syntax.CreateStream)
	d := sqlmodel.EventDef{Stream: catalog.NewStream(id)}
	var e catalog.EventSchema
	for k, cd := range s.Columns {
		typ, err := sqlmodel.TypeOf(cd.Type)
		if err != nil {
			t.Fatal(err)
		}
		typ, maxField, err := typ.GiveFieldIDs(0)
		if err != nil {
			t.Fatal(err)
		}
		e.Columns = append(e.Columns, catalog.Column{ID: catalog.ColumnID(k + 1), Name: cd.Name.Name, Type: typ, MaxFieldID: maxField})
	}
	e.MaxColumnID = catalog.ColumnID(len(e.Columns))
	d.Stream.Schema = e
	return d
}

func testMustType(t *testing.T, sql string) types.Type {
	t.Helper()
	p, err := syntax.Parse("CREATE TABLE x (c " + sql + ", PRIMARY KEY (c))")
	if err != nil {
		t.Fatal(err)
	}
	typ, terr := sqlmodel.TypeOf(p.Statement.(*syntax.CreateTable).Columns[0].Type)
	if terr != nil {
		t.Fatal(terr)
	}
	return typ
}

func testStructOf(t *testing.T, fields ...types.Field) types.Type {
	t.Helper()
	st, err := types.StructOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	n, err := types.NullableOf(st)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func testAddColumn(t *testing.T, d sqlmodel.EventDef, name, sql, def string, v types.Value) {
	t.Helper()
	e := &d.Stream.Schema
	e.MaxColumnID++
	c := catalog.Column{ID: e.MaxColumnID, Name: name, Type: testMustType(t, sql)}
	if def != "" {
		c.Default = &catalog.Expression{SQL: def}
	}
	nsID, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	objID, err := types.ParseName("object", "alt_ev_s")
	if err != nil {
		t.Fatal(err)
	}
	b, err := codec.OriginDefaultIdent(catalog.KindStream, "public.alt_ev_s", dberr.Qualified(dberr.IdentOf(nsID), dberr.IdentOf(objID)), c, v)
	if err != nil {
		t.Fatal(err)
	}
	c.HasOriginDefault, c.OriginDefault = true, b
	e.Columns = append(e.Columns, c)
}

func testColumn(t *testing.T, d sqlmodel.EventDef, name string) *catalog.Column {
	t.Helper()
	e := &d.Stream.Schema
	pos := slices.IndexFunc(e.Columns, func(c catalog.Column) bool { return c.Name == name })
	if pos < 0 {
		t.Fatalf("the definition has no column %s", name)
	}
	return &e.Columns[pos]
}

// TestReadValuesFollowTheChangesOfTheEvents projects an event through ADD
// COLUMN, DROP COLUMN, SET DATA TYPE, and the changes of the fields of a
// Struct: a read with the definition after them returns the value of ADD
// COLUMN in the added column, the fields by their IDs, and no dropped
// column, and counts the scenes of a read of an event from before a column
// and of a dropped column. Another value, a dropped column, and a column out
// of the order of the definition are differences.
func TestReadValuesFollowTheChangesOfTheEvents(t *testing.T) {
	before := testEventsDef(t, testEventID, "CREATE STREAM alt_ev_s (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), p DECIMAL(10, 2))")
	after := before.Clone()
	e := &after.Stream.Schema
	e.Columns = slices.DeleteFunc(e.Columns, func(c catalog.Column) bool { return c.Name == "w" })
	n, _ := types.NullableOf(types.Of(types.Int64))
	sn, _ := types.NullableOf(types.Of(types.String))
	testColumn(t, after, "s").Type = testStructOf(t, types.Field{Name: "bb", ID: 2, Type: sn}, types.Field{Name: "a", ID: 3, Type: n})
	testColumn(t, after, "p").Type = testMustType(t, "DECIMAL(12, 2)")
	testAddColumn(t, after, "c", "Nullable(INT64)", "3", types.Int64Value(3))
	ce := checkcore.StreamEventView{ID: [16]byte{1}, LSN: 5}
	c := NewChecker()
	var findings checkcore.Findings
	before.Stream.Schema.Columns[2].Type = testStructOf(t, types.Field{Name: "a", ID: 1, Type: types.Of(types.Int64)}, types.Field{Name: "b", ID: 2, Type: sn})
	c.values[ce.ID] = eventValues{cols: before.Schema().Columns, values: []history.Value{history.Int64Value(1), history.StringValue("w1"), history.StructValue(history.Int64Value(2), history.StringValue("b1")), history.DecimalValue("1.50")}}
	tbl := sqlmodel.EventTable(testEventID, after.Schema())
	res := history.StepResult{Columns: []history.Column{{Name: "_event_id"}, {Name: "k"}, {Name: "s"}, {Name: "p"}, {Name: "c"}}}
	rc := readColumnsOf(res)
	row := []history.Value{history.UUIDValue("x"), history.Int64Value(1), history.StructValue(history.StringValue("b1"), history.NullValue()), history.DecimalValue("1.50"), history.Int64Value(3)}
	if d := c.readValuesDiff(tbl, rc, [][]history.Value{row}, []checkcore.StreamEventView{ce}, true); d != "" {
		t.Fatalf("readValuesDiff = %q on the projection of the event, want none", d)
	}
	c.countReadScenes(&checkcore.HistoryIndex{}, &findings, history.Op{Request: &history.Request{}}, tbl, rc, true, []checkcore.StreamEventView{ce}, false)
	if findings.Scenes()[checkcore.SceneEventsOriginRead] != 1 || findings.Scenes()[checkcore.SceneEventsDroppedHidden] != 1 {
		t.Fatalf("countReadScenes = %v, want a read of an event from before a column and of a dropped column", findings.Scenes())
	}
	// A read of other columns than the added one, and not of every column,
	// shows neither the value of ADD COLUMN nor the drop of a column.
	findings = checkcore.Findings{}
	c.countReadScenes(&checkcore.HistoryIndex{}, &findings, history.Op{Request: &history.Request{}}, tbl, readColumnsOf(history.StepResult{Columns: []history.Column{{Name: "_event_id"}, {Name: "k"}}}), false, []checkcore.StreamEventView{ce}, false)
	if len(findings.Scenes()) != 0 {
		t.Fatalf("countReadScenes = %v on a read of the column k, want no scene", findings.Scenes())
	}
	for name, edit := range map[string]func(r []history.Value) ([]history.Value, ReadColumns){
		"in the column c": func(r []history.Value) ([]history.Value, ReadColumns) {
			r[4] = history.Int64Value(5)
			return r, rc
		},
		"in the column s": func(r []history.Value) ([]history.Value, ReadColumns) {
			r[2] = history.StructValue(history.StringValue("b1"), history.Int64Value(2))
			return r, rc
		},
		"no column w": func(r []history.Value) ([]history.Value, ReadColumns) {
			return append(r, history.StringValue("w1")), readColumnsOf(history.StepResult{Columns: append(slices.Clone(res.Columns), history.Column{Name: "w"})})
		},
		"not in the order": func(r []history.Value) ([]history.Value, ReadColumns) {
			return r, readColumnsOf(history.StepResult{Columns: []history.Column{{Name: "_event_id"}, {Name: "s"}, {Name: "k"}, {Name: "p"}, {Name: "c"}}})
		},
	} {
		r, cols := edit(slices.Clone(row))
		if d := c.readValuesDiff(tbl, cols, [][]history.Value{r}, []checkcore.StreamEventView{ce}, true); !strings.Contains(d, name) {
			t.Errorf("readValuesDiff = %q with the edit of %s, want a difference that says it", d, name)
		}
	}
}

func TestCheckEventStraddlesAndAlterReadsTolerateTruncation(t *testing.T) {
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleWriteDropped)}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: "SELECT * FROM alt_ev_s"}}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER STREAM alt_ev_s DROP COLUMN d0"}}}}}},
	}
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	var findings checkcore.Findings
	CheckEventStraddles(EventStraddleEnv{Ops: ops, Windows: nil, CanSnapshotExpire: nil, PlanBrokenAt: nil, Findings: &findings})
	c := NewChecker()
	c.CheckAlterEventReads(Env{
		History:          &checkcore.HistoryIndex{Ops: ops, Statements: make([][]syntax.Statement, len(ops))},
		Idempotency:      &checkcore.IdempotencyIndex{Group: []int{-1, -1}, Marker: []int64{0, 0}},
		Model:            nil,
		Streams:          nil,
		StreamTable:      nil,
		StreamTableNames: nil,
		CheckReadOrder:   nil,
		Findings:         &findings,
	})
	if len(findings.Violations()) != 0 {
		t.Fatalf("truncated event straddle/read produced false violations: %v", findings.Violations())
	}
}

func TestCheckEventStraddlesJudgesTheEndOfATransaction(t *testing.T) {
	const (
		conflict = "TX_CONFLICT"
		expired  = "SNAPSHOT_EXPIRED"
		full     = "DISK_FULL"
	)
	window := func(at int) []history.DiskSpaceWindow {
		return []history.DiskSpaceWindow{{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{At: at})}}
	}
	for _, tc := range []struct {
		name      string
		reason    string // Empty for a commit.
		windows   []history.DiskSpaceWindow
		canExpire bool
		nilExpire bool // CanSnapshotExpire is nil.
		brokenAt  map[int]int
		want      string // The invariant of the violation, or empty.
	}{
		{"commit", "", window(0), true, false, map[int]int{0: 0}, "TX-3"},
		{"disk full in a window", full, window(0), false, false, nil, ""},
		{"disk full before a window", full, window(30), false, false, nil, "OP-1"},
		{"expired snapshot", expired, nil, true, false, nil, ""},
		{"expired snapshot too early", expired, nil, false, false, nil, "OP-1"},
		{"conflict of an expired snapshot", conflict, nil, true, false, nil, ""},
		{"conflict", conflict, nil, false, false, nil, "OP-1"},
		{"expired snapshot with a nil func", expired, nil, false, true, nil, "OP-1"},
		{"conflict with a nil func", conflict, nil, false, true, nil, "OP-1"},
		{"sent after the plan broke", conflict, nil, false, false, map[int]int{0: 9}, ""},
		{"sent before the plan broke", conflict, nil, false, false, map[int]int{0: 11}, "OP-1"},
		{"plan of another life broke", conflict, nil, false, false, map[int]int{1: 9}, "OP-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := history.Op{ID: 0, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleWriteDropped)}}, Outcome: history.OK, Invoked: 10, Ended: 20}
			if tc.reason != "" {
				tx.Outcome, tx.Reason = history.Fail, tc.reason
			}
			change := history.Op{ID: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER STREAM alt_ev_s DROP COLUMN d0"}}}}, Outcome: history.OK, Invoked: 12, Ended: 13}
			var canExpire func(history.Op) bool
			if !tc.nilExpire {
				canExpire = func(history.Op) bool { return tc.canExpire }
			}
			var findings checkcore.Findings
			CheckEventStraddles(EventStraddleEnv{
				Ops:               []history.Op{tx, change},
				Windows:           tc.windows,
				CanSnapshotExpire: canExpire,
				PlanBrokenAt:      tc.brokenAt,
				Findings:          &findings,
			})
			var got []string
			for _, v := range findings.Violations() {
				got = append(got, v.Invariant)
			}
			var want []string
			if tc.want != "" {
				want = []string{tc.want}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("violations = %v, want %v", findings.Violations(), want)
			}
		})
	}
}
