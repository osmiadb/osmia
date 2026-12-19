package sqlmodel_test

import (
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// idX is the object ID of the table x of the nested fixture.
const idX catalog.ObjectID = 102

// nestedSnapshot returns the catalog of a snapshot with the table x (k, xs,
// m, s): xs is an Array of Struct(a, b), m a Map of STRING to Struct(a, b),
// and s a Struct(a, b Struct(c, d)).
func nestedSnapshot(t *testing.T) *sqlmodel.Catalog {
	t.Helper()
	i64, str := types.Of(types.Int64), types.Of(types.String)
	ab := must(types.StructOf([]types.Field{{Name: "a", Type: i64}, {Name: "b", Type: str}}))
	cd := must(types.StructOf([]types.Field{{Name: "c", Type: i64}, {Name: "d", Type: str}}))
	x := catalog.NewTable(idX)
	k := must(x.AddColumn("k", i64))
	must(x.AddColumn("xs", nullable(t, must(types.ArrayOf(ab)))))
	must(x.AddColumn("m", nullable(t, must(types.MapOf(str, ab)))))
	must(x.AddColumn("s", nullable(t, must(types.StructOf([]types.Field{{Name: "a", Type: i64}, {Name: "b", Type: cd}})))))
	if err := x.SetPrimaryKey("x_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog()
	if err := c.PutTable("x", x); err != nil {
		t.Fatal(err)
	}
	return c
}

// editFields returns t with edit applied to the fields of each Struct in
// it, through Nullable, Array, and Map, from the inside out.
func editFields(t *testing.T, tp types.Type, edit func([]types.Field) []types.Field) types.Type {
	t.Helper()
	n := tp.NonNull()
	typ, ok := n.Kind().SQLType()
	if !ok {
		return tp
	}
	wrap := func(out types.Type) types.Type {
		if tp.Nullable() {
			return nullable(t, out)
		}
		return out
	}
	// A type without a field stays as it is.
	keep := func() types.Type { return tp }
	return typ.Match(sqltypes.Cases[func() types.Type]{
		Bool:      keep,
		Int64:     keep,
		Uint64:    keep,
		Decimal:   keep,
		Float64:   keep,
		String:    keep,
		Bytes:     keep,
		Uuid:      keep,
		Timestamp: keep,
		Date:      keep,
		Interval:  keep,
		Json:      keep,
		Array: func() types.Type {
			return wrap(must(types.ArrayOf(editFields(t, n.Elem(), edit))))
		},
		Struct: func() types.Type {
			fields := slices.Clone(n.Fields())
			for i := range fields {
				fields[i].Type = editFields(t, fields[i].Type, edit)
			}
			return wrap(must(types.StructOf(edit(fields))))
		},
		Map: func() types.Type {
			return wrap(must(types.MapOf(n.Key(), editFields(t, n.Value(), edit))))
		},
	})()
}

// withFields returns snap with edit applied to the fields of each column of
// the table id.
func withFields(t *testing.T, snap *sqlmodel.Catalog, id catalog.ObjectID, edit func([]types.Field) []types.Field) *sqlmodel.Catalog {
	t.Helper()
	c := snap.Clone()
	old, name, _ := snap.TableByID(id)
	nt := old.Clone()
	for i := range nt.Columns {
		nt.Columns[i].Type = editFields(t, nt.Columns[i].Type, edit)
	}
	if err := c.PutTable(name, nt); err != nil {
		t.Fatal(err)
	}
	return c
}

// renameFields renames each field of a name of from to the name of to.
func renameFields(from map[string]string) func([]types.Field) []types.Field {
	return func(fields []types.Field) []types.Field {
		for i, f := range fields {
			if n, ok := from[f.Name]; ok {
				fields[i].Name = n
			}
		}
		return fields
	}
}

// replaceField drops each field of the name, and adds a field of the same
// name and type with another ID: DROP FIELD and then ADD FIELD.
func replaceField(name string) func([]types.Field) []types.Field {
	return func(fields []types.Field) []types.Field {
		for i, f := range fields {
			if f.Name == name {
				fields = append(slices.Delete(fields, i, i+1), types.Field{Name: name, ID: f.ID + 100, Type: f.Type})
				break
			}
		}
		return fields
	}
}

// dropField drops each field of the name.
func dropField(name string) func([]types.Field) []types.Field {
	return func(fields []types.Field) []types.Field {
		return slices.DeleteFunc(fields, func(f types.Field) bool { return f.Name == name })
	}
}

// nestedState returns a state of the table x of c with two rows.
func nestedState(t *testing.T, c *sqlmodel.Catalog) *sqlmodel.State {
	t.Helper()
	s := sqlmodel.NewState(c)
	from, _, _ := nestedSnapshot(t).TableByID(idX)
	to, _ := s.Def(idX)
	i64, str := history.Int64Value, history.StringValue
	ab := func(a int64, b string) sqlmodel.Value { return history.StructValue(i64(a), str(b)) }
	for _, row := range [][]sqlmodel.Value{
		{i64(1), history.ArrayValue(ab(11, "p"), ab(12, "q")), history.MapValue(history.MapEntry{Key: str("k"), Value: ab(13, "r")}), history.StructValue(i64(14), history.StructValue(i64(15), str("s")))},
		{i64(2), history.ArrayValue(ab(21, "t")), history.MapValue(history.MapEntry{Key: str("k"), Value: ab(23, "u")}), history.StructValue(i64(24), history.StructValue(i64(25), str("v")))},
	} {
		if err := s.Put(idX, sqlmodel.ProjectRow(row, from, to)); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// checkUnparse checks that Unparse of the statement sql of the snapshot snap
// for the catalog cur gives want, that the text binds against cur, and that
// on the state st of cur it gives what the statement of the snapshot gives,
// rows in their order.
func checkUnparse(t *testing.T, snap, cur *sqlmodel.Catalog, st sqlmodel.Tables, sql string, params []sqlmodel.Value, want string) {
	t.Helper()
	b, err := sqlmodel.Bind(snap, parse(t, sql), params)
	if err != nil {
		t.Errorf("Bind %q: %v", sql, err)
		return
	}
	text, err := sqlmodel.Unparse(b, cur)
	if err != nil {
		t.Errorf("Unparse %q: %v", sql, err)
		return
	}
	if text != want {
		t.Errorf("Unparse %q\n got %s\nwant %s", sql, text, want)
	}
	again, err := sqlmodel.Bind(cur, parse(t, text), params)
	if err != nil {
		t.Errorf("Bind the text %q against the catalog: %v", text, err)
		return
	}
	if snapRun, textRun := run(t, b, st), run(t, again, st); !reflect.DeepEqual(snapRun, textRun) {
		t.Errorf("%q\nthe statement of the snapshot gives %+v\nits text for the catalog gives %+v", sql, snapRun, textRun)
	}
}

func TestUnparseNamesTheRenamedFieldsOfEveryStep(t *testing.T) {
	snap := nestedSnapshot(t)
	cur := withFields(t, snap, idX, renameFields(map[string]string{"a": "aa", "c": "cc"}))
	st := nestedState(t, cur)
	for _, tc := range []struct{ sql, want string }{{
		sql:  "SELECT xs[1].a AS r FROM x",
		want: `SELECT "xs"[1]."aa" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT xs[1].(a, b AS bb) AS r FROM x",
		want: `SELECT "xs"[1].("aa" AS "a", "b" AS "bb") AS "r" FROM "x"`,
	}, {
		sql:  "SELECT m['k'].a AS r FROM x",
		want: `SELECT "m"['k']."aa" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT (s).a AS r FROM x",
		want: `SELECT "s"."aa" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT s.(b).b.c AS r FROM x",
		want: `SELECT "s".("b" AS "b")."b"."cc" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT s.(a, b.(c AS z)) AS r FROM x",
		want: `SELECT "s".("aa" AS "a", "b".("cc" AS "z") AS "b") AS "r" FROM "x"`,
	}, {
		sql:  "SELECT (s).b.(c) AS r FROM x",
		want: `SELECT "s"."b".("cc" AS "c") AS "r" FROM "x"`,
	}} {
		checkUnparse(t, snap, cur, st, tc.sql, nil, tc.want)
	}
}

func TestADroppedFieldOrLinkIsAMissingName(t *testing.T) {
	snap := nestedSnapshot(t)
	for _, tc := range []struct {
		name string
		cur  *sqlmodel.Catalog
		sql  []string
	}{{
		name: "DROP FIELD a",
		cur:  withFields(t, snap, idX, dropField("a")),
		sql:  []string{"SELECT xs[1].a FROM x", "SELECT xs[1].(a) AS r FROM x", "SELECT m['k'].a FROM x", "SELECT (s).a FROM x", "SELECT s.a FROM x", "SELECT s.(a) AS r FROM x"},
	}, {
		name: "DROP FIELD c",
		cur:  withFields(t, snap, idX, dropField("c")),
		sql:  []string{"SELECT s.(b).b.c AS r FROM x", "SELECT s.b.(c) AS r FROM x", "SELECT (s).b.c FROM x"},
	}, {
		// The new field has the name of the old one, and not its ID.
		name: "DROP FIELD a, ADD FIELD a",
		cur:  withFields(t, snap, idX, replaceField("a")),
		sql:  []string{"SELECT xs[1].a FROM x", "SELECT m['k'].(a) AS r FROM x", "SELECT (s).a FROM x", "SELECT s.a FROM x", "SELECT s.(a) AS r FROM x"},
	}} {
		st := nestedState(t, tc.cur)
		for _, sql := range tc.sql {
			b := must(sqlmodel.Bind(snap, parse(t, sql), nil))
			if text, err := sqlmodel.Unparse(b, tc.cur); !sqlmodel.MissingName(err) {
				t.Errorf("%s: Unparse %q = %q, %v, want an error of a missing name", tc.name, sql, text, err)
			}
			if res, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Run(b); !sqlmodel.MissingName(err) {
				t.Errorf("%s: Run %q = %+v, %v, want an error of a missing name", tc.name, sql, res, err)
			}
		}
	}
}

func TestADroppedAndAddedLinkIsAMissingName(t *testing.T) {
	snap := snapshot(t)
	cur := snap.Clone()
	old, _, _ := snap.TableByID(idT)
	tt := old.Clone()
	lnk := tt.Links[0]
	tt.Links = nil
	must(tt.AddLink(catalog.Link{Name: lnk.Name, Columns: lnk.Columns, TargetTable: lnk.TargetTable, TargetSchema: lnk.TargetSchema, TargetName: lnk.TargetName, Enforced: lnk.Enforced}))
	if tt.Links[0].ID == lnk.ID {
		t.Fatalf("the new link has the ID %d of the old one", lnk.ID)
	}
	if err := cur.PutTable("t", tt); err != nil {
		t.Fatal(err)
	}
	st := state(t, cur)
	for _, sql := range []string{"SELECT owner.name FROM t", "SELECT owner.(id) AS o FROM t", "SELECT k FROM t WHERE owner.id = 1"} {
		b := must(sqlmodel.Bind(snap, parse(t, sql), nil))
		if text, err := sqlmodel.Unparse(b, cur); !sqlmodel.MissingName(err) {
			t.Errorf("Unparse %q = %q, %v, want an error of a missing name", sql, text, err)
		}
		if res, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Run(b); !sqlmodel.MissingName(err) {
			t.Errorf("Run %q = %+v, %v, want an error of a missing name", sql, res, err)
		}
		// The binding of the same catalog runs.
		if _, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Run(must(sqlmodel.Bind(cur, parse(t, sql), nil))); err != nil {
			t.Errorf("Run %q bound against the catalog of the state: %v", sql, err)
		}
	}
}

func TestUnparseDropsPublicForAFromItemWithAS(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	checkUnparse(t, snap, cur, state(t, cur), "SELECT public.t.v FROM t ORDER BY v", nil,
		`SELECT "t"."w" AS "v" FROM "u" AS "t" ORDER BY "v" NULLS LAST`)
	// A table that keeps its name keeps public.
	checkUnparse(t, snap, snap, state(t, snap), "SELECT public.t.v FROM t ORDER BY v", nil,
		`SELECT "public"."t"."v" AS "v" FROM "t" ORDER BY "v" NULLS LAST`)
	// As the server binds it, a FROM item with AS has no qualifier with
	// public.
	if _, err := sqlmodel.Bind(snap, parse(t, "SELECT public.x.v FROM t AS x"), nil); !sqlmodel.MissingName(err) {
		t.Errorf("Bind of public.<alias> = %v, want an error of a missing name", err)
	}
}

func TestUnparseGivesTheKeysOfGroupByAndNotTheirAliases(t *testing.T) {
	snap := snapshot(t)
	// The snapshot has no column w, which RENAME COLUMN v TO w adds: the
	// alias w of the snapshot is a column of the catalog.
	cur := renamed(t, snap)
	checkUnparse(t, snap, cur, state(t, cur), "SELECT k AS w, count(*) AS n FROM t GROUP BY w HAVING w > 0 ORDER BY w", nil,
		`SELECT "k" AS "w", count(*) AS "n" FROM "u" AS "t" GROUP BY "k" HAVING "k" > 0 ORDER BY "w" NULLS LAST`)
	checkUnparse(t, snap, cur, state(t, cur), "SELECT k + 1 AS w, count(*) AS n FROM t GROUP BY w HAVING w > 1 ORDER BY w", nil,
		`SELECT "k" + 1 AS "w", count(*) AS "n" FROM "u" AS "t" GROUP BY "k" + 1 HAVING ("k" + 1) > 1 ORDER BY "w" NULLS LAST`)
}

// withKK returns the renamed catalog of snap after RENAME COLUMN k TO kk.
func withKK(t *testing.T, snap *sqlmodel.Catalog) *sqlmodel.Catalog {
	t.Helper()
	c := renamed(t, snap)
	old, name, _ := c.TableByID(idT)
	u := old.Clone()
	u.Columns[0].Name = "kk"
	if err := c.PutTable(name, u); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestOrderByAColumnThatTheSelectLeavesOut(t *testing.T) {
	snap := snapshot(t)
	cur := withKK(t, snap)
	st := state(t, cur)
	i64, null := history.Int64Value, history.NullValue()
	for _, tc := range []struct {
		sql    string
		params []sqlmodel.Value
		want   string
		rows   [][]sqlmodel.Value
	}{{
		sql:  "SELECT v, o FROM t ORDER BY k ASC",
		want: `SELECT "w" AS "v", "o" AS "o" FROM "u" AS "t" ORDER BY "t"."kk" NULLS LAST`,
		rows: [][]sqlmodel.Value{{i64(10), i64(1)}, {null, i64(2)}, {i64(30), null}},
	}, {
		sql:  "SELECT v, o FROM t ORDER BY k DESC",
		want: `SELECT "w" AS "v", "o" AS "o" FROM "u" AS "t" ORDER BY "t"."kk" DESC NULLS FIRST`,
		rows: [][]sqlmodel.Value{{i64(30), null}, {null, i64(2)}, {i64(10), i64(1)}},
	}, {
		// The name of the result kk does not hide the column kk.
		sql:  "SELECT o AS kk FROM t ORDER BY k DESC LIMIT 2",
		want: `SELECT "o" AS "kk" FROM "u" AS "t" ORDER BY "t"."kk" DESC NULLS FIRST LIMIT 2`,
		rows: [][]sqlmodel.Value{{null}, {i64(2)}},
	}, {
		sql:  "SELECT o FROM t AS x ORDER BY k + 0 DESC, x.k",
		want: `SELECT "o" AS "o" FROM "u" AS "x" ORDER BY "kk" + 0 DESC NULLS FIRST, "x"."kk" NULLS LAST`,
		rows: [][]sqlmodel.Value{{null}, {i64(2)}, {i64(1)}},
	}, {
		sql:    "SELECT o FROM t ORDER BY SWITCH $p1 WHEN 'up' THEN k WHEN 'down' THEN k DESC END",
		params: []sqlmodel.Value{history.StringValue("down")},
		want:   `SELECT "o" AS "o" FROM "u" AS "t" ORDER BY SWITCH $p1 WHEN 'up' THEN "t"."kk" NULLS LAST WHEN 'down' THEN "t"."kk" DESC NULLS FIRST END`,
		rows:   [][]sqlmodel.Value{{null}, {i64(2)}, {i64(1)}},
	}, {
		sql:  "SELECT count(*) AS n FROM t GROUP BY k ORDER BY k DESC",
		want: `SELECT count(*) AS "n" FROM "u" AS "t" GROUP BY "kk" ORDER BY "t"."kk" DESC NULLS FIRST`,
		rows: [][]sqlmodel.Value{{i64(1)}, {i64(1)}, {i64(1)}},
	}, {
		sql:  "SELECT ARRAY(SELECT v FROM t WHERE v IS NOT NULL ORDER BY k DESC) AS a",
		want: `SELECT ARRAY(SELECT "w" AS "v" FROM "u" AS "t" WHERE "w" IS NOT NULL ORDER BY "t"."kk" DESC NULLS FIRST) AS "a"`,
		rows: [][]sqlmodel.Value{{history.ArrayValue(i64(30), i64(10))}},
	}} {
		b, err := sqlmodel.Bind(snap, parse(t, tc.sql), tc.params)
		if err != nil {
			t.Errorf("Bind %q: %v", tc.sql, err)
			continue
		}
		if got := run(t, b, st); !reflect.DeepEqual(got.rows, tc.rows) {
			t.Errorf("Run %q = %v, want the rows %v in their order", tc.sql, got.rows, tc.rows)
		}
		checkUnparse(t, snap, cur, st, tc.sql, tc.params, tc.want)
	}
}

func TestBindFailsForAMissingColumnOfOrderBy(t *testing.T) {
	snap := snapshot(t)
	for sql, params := range map[string][]sqlmodel.Value{
		"SELECT v FROM t ORDER BY nosuch": nil,
		// The branch of the parameter names k, and another branch a column
		// that the table does not have.
		"SELECT v FROM t ORDER BY SWITCH $p1 WHEN 'up' THEN k WHEN 'other' THEN nosuch END":                 {history.StringValue("up")},
		"SELECT v FROM t ORDER BY SWITCH $p1 DEFAULT 'up' WHEN 'up' THEN k WHEN 'other' THEN k, nosuch END": {history.OmittedValue()},
	} {
		if _, err := sqlmodel.Bind(snap, parse(t, sql), params); !sqlmodel.MissingName(err) {
			t.Errorf("Bind %q with %v = %v, want an error of a missing name", sql, params, err)
		}
	}
}

func TestOrderGivesThePositionsOfTheColumnsOfTheResult(t *testing.T) {
	snap := snapshot(t)
	b := must(sqlmodel.Bind(snap, parse(t, "SELECT v, k AS x FROM t ORDER BY x DESC, v"), nil))
	got, err := b.Order()
	want := []sqlmodel.SortKey{{Pos: 1, Desc: true, NullsFirst: true}, {Pos: 0}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Order = %v, %v, want %v", got, err, want)
	}
	hidden := must(sqlmodel.Bind(snap, parse(t, "SELECT v FROM t ORDER BY k"), nil))
	if got, err := hidden.Order(); err == nil {
		t.Errorf("Order of a column that the result leaves out = %v, want an error", got)
	}
}

// idE is the object ID of the Stream e of eventsCatalogs.
const idE catalog.ObjectID = 103

// eventsCatalogs returns the catalog of snapshot with the Stream e (k, c),
// and the catalog of renamed with e after RENAME COLUMN c TO d and RENAME
// TO e2.
func eventsCatalogs(t *testing.T) (snap, cur *sqlmodel.Catalog) {
	t.Helper()
	e := catalog.NewTable(idE)
	must(e.AddColumn("k", types.Of(types.Int64)))
	must(e.AddColumn("c", nullable(t, types.Of(types.Int64))))
	snap = snapshot(t)
	if err := snap.PutEvents("e", e); err != nil {
		t.Fatal(err)
	}
	cur = renamed(t, snap)
	e2 := e.Clone()
	e2.Columns[1].Name = "d"
	if err := cur.PutEvents("e2", e2); err != nil {
		t.Fatal(err)
	}
	return snap, cur
}

func TestUnparseNamesTheStreamsOfEmitsAndOfReadsOfEvents(t *testing.T) {
	snap, cur := eventsCatalogs(t)
	for _, tc := range []struct{ sql, want string }{{
		sql:  "EMIT INTO e (k, c) VALUES ($p1, $p2), (3, NULL) ORDERING KEY $p3 VISIBLE AFTER $p4 NAMED $p5 ON CONFLICT IGNORE ON ROW ERROR SKIP RETURNING _receipt, c",
		want: `EMIT INTO "e2" ("k", "d") VALUES ($p1, $p2), (3, NULL) ORDERING KEY $p3 VISIBLE AFTER $p4 NAMED $p5 ON CONFLICT IGNORE ON ROW ERROR SKIP RETURNING "_receipt" AS "_receipt", "d" AS "c"`,
	}, {
		sql:  "EMIT ASYNC INTO e (k, c) VALUES (h.k, h.v) HEADERS $p1 VISIBLE AT $p2 FROM t AS h WHERE h.v > 0 ORDER BY h.o DESC",
		want: `EMIT ASYNC INTO "e2" ("k", "d") VALUES ("h"."k", "h"."w") HEADERS $p1 VISIBLE AT $p2 FROM "u" AS "h" WHERE "h"."w" > 0 ORDER BY "h"."o" DESC NULLS FIRST`,
	}, {
		sql:  "EMIT INTO e",
		want: `EMIT INTO "e2"`,
	}, {
		sql:  "SELECT _event_id, c FROM e WHERE _seq = $p1 AND e.c > 0",
		want: `SELECT "_event_id" AS "_event_id", "d" AS "c" FROM "e2" AS "e" WHERE ("_seq" = $p1) AND ("e"."d" > 0)`,
	}, {
		sql:  "SELECT * FROM e ORDER BY _seq",
		want: `SELECT "e"."_event_id" AS "_event_id", "e"."_seq" AS "_seq", "e"."_emitted_at" AS "_emitted_at", "e"."_visible_at" AS "_visible_at", "e"."_ordering_key" AS "_ordering_key", "e"."_name" AS "_name", "e"."_headers" AS "_headers", "e"."_caused_by" AS "_caused_by", "e"."k" AS "k", "e"."d" AS "c" FROM "e2" AS "e" ORDER BY "_seq" NULLS LAST`,
	}, {
		sql:  "SELECT _receipt, e.c FROM scheduled_events(e)",
		want: `SELECT "_receipt" AS "_receipt", "e2"."d" AS "c" FROM scheduled_events("e2")`,
	}, {
		sql:  "SELECT x.c FROM scheduled_events(e) AS x",
		want: `SELECT "x"."d" AS "c" FROM scheduled_events("e2") AS "x"`,
	}} {
		b, err := sqlmodel.Bind(snap, parse(t, tc.sql), nil)
		if err != nil {
			t.Errorf("Bind %q: %v", tc.sql, err)
			continue
		}
		text, err := sqlmodel.Unparse(b, cur)
		if err != nil {
			t.Errorf("Unparse %q: %v", tc.sql, err)
			continue
		}
		if text != tc.want {
			t.Errorf("Unparse %q\n got %s\nwant %s", tc.sql, text, tc.want)
		}
		if _, err := sqlmodel.Bind(cur, parse(t, text), nil); err != nil {
			t.Errorf("Bind the text %q against the catalog: %v", text, err)
		}
		if _, err := sqlmodel.Bind(cur, parse(t, tc.sql), nil); !sqlmodel.MissingName(err) {
			t.Errorf("Bind %q against the catalog after the renames: %v, want an error of a missing name", tc.sql, err)
		}
	}
}

func TestADroppedColumnOfAStreamIsAMissingName(t *testing.T) {
	snap, _ := eventsCatalogs(t)
	cur := snap.Clone()
	old, _, _ := snap.TableByID(idE)
	e := old.Clone()
	e.Columns = e.Columns[:1]
	if err := cur.PutEvents("e", e); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"EMIT INTO e (k, c) VALUES (1, 2)", "EMIT INTO e (k) VALUES (1) RETURNING c", "SELECT c FROM e", "SELECT _seq FROM scheduled_events(e) WHERE c = 1"} {
		b := must(sqlmodel.Bind(snap, parse(t, sql), nil))
		if text, err := sqlmodel.Unparse(b, cur); !sqlmodel.MissingName(err) {
			t.Errorf("Unparse %q = %q, %v, want an error of a missing name", sql, text, err)
		}
	}
	// scheduled_events() reads a Stream or a Queue, and not a table.
	if _, err := sqlmodel.Bind(snap, parse(t, "SELECT k FROM scheduled_events(t)"), nil); !sqlmodel.MissingName(err) {
		t.Errorf("Bind of scheduled_events() of a table: %v, want an error of a missing name", err)
	}
}

func TestTheModelRunsNoEmitFromATableAndNoReadOfEvents(t *testing.T) {
	snap, _ := eventsCatalogs(t)
	st := state(t, snap)
	b := must(sqlmodel.Bind(snap, parse(t, "EMIT INTO e (k, c) VALUES (h.k, h.v) FROM t AS h"), nil))
	if _, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Emit(b); !sqlmodel.NotRun(err) {
		t.Errorf("Emit from a table: %v, want a form that the model does not run", err)
	}
	b = must(sqlmodel.Bind(snap, parse(t, "SELECT k FROM e"), nil))
	if _, err := sqlmodel.NewTx(st, "", sqlmodel.TxOptions{}).Run(b); !sqlmodel.NotRun(err) {
		t.Errorf("Run of a read of events: %v, want a form that the model does not run", err)
	}
	if _, ok := b.Whole(); ok {
		t.Errorf("Whole of a read of events = true, want false")
	}
}
