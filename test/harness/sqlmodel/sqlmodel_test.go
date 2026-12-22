package sqlmodel_test

import (
	"errors"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// The object IDs of the tables of the tests.
const (
	idT catalog.ObjectID = 100
	idP catalog.ObjectID = 101
)

// must returns v, and panics on err: the fixtures of the tests build no
// definition that fails.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func nullable(t *testing.T, x types.Type) types.Type {
	t.Helper()
	return must(types.NullableOf(x))
}

// snapshot returns the catalog of a snapshot: the table t (k, v, s, o) with
// the Struct s (a, b) and the link owner of o to p (id, name).
func snapshot(t *testing.T) *sqlmodel.Catalog {
	t.Helper()
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	p := catalog.NewTable(idP)
	id := must(p.AddColumn("id", types.Of(types.Int64)))
	must(p.AddColumn("name", types.Of(types.String)))
	if err := p.SetPrimaryKey("p_pk", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	tt := catalog.NewTable(idT)
	k := must(tt.AddColumn("k", types.Of(types.Int64)))
	must(tt.AddColumn("v", nullable(t, types.Of(types.Int64))))
	st := must(types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: nullable(t, types.Of(types.String))}}))
	must(tt.AddColumn("s", nullable(t, st)))
	o := must(tt.AddColumn("o", nullable(t, types.Of(types.Int64))))
	if err := tt.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	must(tt.AddLink(catalog.Link{Name: "owner", Columns: []catalog.ColumnID{o}, TargetTable: idP, TargetSchema: catalog.PublicName, TargetName: "p", Enforced: false}))
	if err := c.PutTable("p", p); err != nil {
		t.Fatal(err)
	}
	if err := c.PutTable("t", tt); err != nil {
		t.Fatal(err)
	}
	return c
}

// renamed returns the catalog of snap after RENAME TABLE t TO u, RENAME
// COLUMN v TO w, RENAME FIELD s.a TO aa, RENAME TABLE p TO q, and RENAME
// COLUMN name TO label: the same IDs under other names.
func renamed(t *testing.T, snap *sqlmodel.Catalog) *sqlmodel.Catalog {
	t.Helper()
	c := snap.Clone()
	tt, _, _ := snap.TableByID(idT)
	u := tt.Clone()
	u.Columns[1].Name = "w"
	old := u.Columns[2].Type.NonNull().Fields()
	fields := []types.Field{{Name: "aa", ID: old[0].ID, Type: old[0].Type}, old[1]}
	u.Columns[2].Type = nullable(t, must(types.StructOf(fields)))
	p, _, _ := snap.TableByID(idP)
	q := p.Clone()
	q.Columns[1].Name = "label"
	for i := range u.Links {
		u.Links[i].TargetName = "q"
	}
	c.DropTable(idT)
	c.DropTable(idP)
	if err := c.PutTable("q", q); err != nil {
		t.Fatal(err)
	}
	if err := c.PutTable("u", u); err != nil {
		t.Fatal(err)
	}
	return c
}

// state returns a state of the tables of c with three rows of t and two
// rows of p.
func state(t *testing.T, c *sqlmodel.Catalog) *sqlmodel.State {
	t.Helper()
	s := sqlmodel.NewState(c)
	i64, str := history.Int64Value, history.StringValue
	null := history.NullValue()
	for _, row := range [][]sqlmodel.Value{{i64(1), str("one")}, {i64(2), str("two")}} {
		if err := s.Put(idP, row); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range [][]sqlmodel.Value{
		{i64(1), i64(10), history.StructValue(i64(1), str("x")), i64(1)},
		{i64(2), null, null, i64(2)},
		{i64(3), i64(30), history.StructValue(i64(3), null), null},
	} {
		if err := s.Put(idT, row); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func parse(t *testing.T, sql string) syntax.Statement {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return p.Statement
}

// outcome is what a statement gives on a state: the names of the columns of
// its result, its rows, the changes of the transaction, and the outcomes of
// its input rows.
type outcome struct {
	cols     []string
	rows     [][]sqlmodel.Value
	changes  []sqlmodel.Change
	outcomes *sqlmodel.RowOutcomes
}

func run(t *testing.T, b *sqlmodel.Bound, st sqlmodel.Tables) outcome {
	t.Helper()
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	res, err := tx.Run(b)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	out := outcome{rows: res.Rows, outcomes: res.Outcomes}
	for _, c := range res.Columns {
		out.cols = append(out.cols, c.Name)
	}
	for _, ch := range tx.Changes() {
		def, _ := st.Def(ch.Table)
		ch.Values = sqlmodel.ProjectRow(ch.Values, ch.Def, def)
		ch.Def = nil
		out.changes = append(out.changes, ch)
	}
	return out
}

func TestBindResolvesEveryNameBeforeItReadsARow(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	st := state(t, cur)
	for _, sql := range []string{
		// A column of SET of an UPDATE that no row passes.
		"UPDATE u SET v = 1 WHERE k = -1",
		// A column of a condition that a FALSE before it leaves out.
		"SELECT k FROM u WHERE FALSE AND v = 1",
		"SELECT k FROM u WHERE k < 0 AND v = 1",
		// A field of a Struct and a column of the target of a link.
		"SELECT s.a FROM u WHERE FALSE",
		"SELECT owner.name FROM u WHERE FALSE",
		// A column of RETURNING of a DELETE that deletes no row.
		"DELETE FROM u WHERE k = -1 RETURNING v",
		// A column of an INSERT that ON CONFLICT DO NOTHING leaves out.
		"INSERT INTO u (k, v) VALUES (1, 1) ON CONFLICT (k) DO NOTHING",
		// The old name of a table.
		"SELECT k FROM t WHERE FALSE",
	} {
		_, err := sqlmodel.Bind(cur, parse(t, sql), nil)
		if !sqlmodel.MissingName(err) {
			t.Errorf("Bind %q against the renamed catalog = %v, want an error of a missing name before any row", sql, err)
		}
		b, err := sqlmodel.Bind(snap, parse(t, sql), nil)
		if sql == "SELECT k FROM t WHERE FALSE" || sql == "INSERT INTO u (k, v) VALUES (1, 1) ON CONFLICT (k) DO NOTHING" {
			continue
		}
		if err != nil {
			// The statement names u, which the snapshot does not have.
			if !sqlmodel.MissingName(err) {
				t.Errorf("Bind %q against the snapshot: %v", sql, err)
			}
			continue
		}
		if _, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b); err != nil {
			t.Errorf("run %q bound against the snapshot on the renamed state: %v", sql, err)
		}
	}
}

func TestEvaluationReadsTheBoundIDsOnARenamedState(t *testing.T) {
	snap := snapshot(t)
	b, err := sqlmodel.Bind(snap, parse(t, "SELECT k, v, s.a, owner.name FROM t WHERE v > $p1 ORDER BY k"), []sqlmodel.Value{history.Int64Value(0)})
	if err != nil {
		t.Fatal(err)
	}
	// The catalog changes after the binding: the binding keeps the names of
	// the snapshot, and reads the rows by their IDs.
	cur := renamed(t, snap)
	got := run(t, b, state(t, cur))
	if want := []string{"k", "v", "a", "name"}; !slices.Equal(got.cols, want) {
		t.Errorf("the columns of the result = %v, want the names of the snapshot %v", got.cols, want)
	}
	i64 := history.Int64Value
	want := [][]sqlmodel.Value{{i64(1), i64(10), i64(1), history.StringValue("one")}, {i64(3), i64(30), i64(3), history.NullValue()}}
	if !reflect.DeepEqual(got.rows, want) {
		t.Errorf("the rows = %v, want %v", got.rows, want)
	}
	// The same rows on the state of the snapshot.
	if again := run(t, b, state(t, snap)); !reflect.DeepEqual(again.rows, got.rows) {
		t.Errorf("the rows on the snapshot = %v, want %v", again.rows, got.rows)
	}
}

func TestAStatementFailsWhenTheStateNoLongerHasAColumnThatItNames(t *testing.T) {
	snap := snapshot(t)
	cur := snap.Clone()
	tt, _, _ := snap.TableByID(idT)
	dropped := tt.Clone()
	dropped.Columns = slices.Delete(dropped.Columns, 1, 2)
	if err := cur.PutTable("t", dropped); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(cur)
	if err := st.Put(idT, []sqlmodel.Value{history.Int64Value(1), history.NullValue(), history.Int64Value(4)}); err != nil {
		t.Fatal(err)
	}
	reads := must(sqlmodel.Bind(snap, parse(t, "SELECT v FROM t WHERE k = 5"), nil))
	if _, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(reads); !sqlmodel.MissingName(err) {
		t.Errorf("a read of the dropped column = %v, want an error of a missing name", err)
	}
	// o is the fourth column of the snapshot and the third of the state:
	// the read takes it by its ID.
	other := must(sqlmodel.Bind(snap, parse(t, "SELECT k, o FROM t"), nil))
	if got := run(t, other, st); !reflect.DeepEqual(got.rows, [][]sqlmodel.Value{{history.Int64Value(1), history.Int64Value(4)}}) {
		t.Errorf("a read of the other columns gives %v, want the row by the IDs of its columns", got.rows)
	}
}

// unparseCase is a statement of a snapshot, its parameters, and the text
// that Unparse gives for the renamed catalog.
type unparseCase struct {
	sql    string
	params []sqlmodel.Value
	want   string
}

var unparseCases = []unparseCase{{
	sql:  "SELECT * FROM t ORDER BY k",
	want: `SELECT "t"."k" AS "k", "t"."w" AS "v", "t"."s" AS "s", "t"."o" AS "o" FROM "u" AS "t" ORDER BY "k" NULLS LAST`,
}, {
	sql:    "SELECT t.v, 'v' AS lit, v + 1 AS v2, s.a, s.(a, b AS bb) AS proj FROM t WHERE v > $p1 ORDER BY v DESC",
	params: []sqlmodel.Value{history.Int64Value(0)},
	want:   `SELECT "t"."w" AS "v", 'v' AS "lit", "w" + 1 AS "v2", "s"."aa" AS "a", "s".("aa" AS "a", "b" AS "bb") AS "proj" FROM "u" AS "t" WHERE "w" > $p1 ORDER BY "v" DESC NULLS FIRST`,
}, {
	sql:  "SELECT k AS v FROM t AS x WHERE x.v IS NOT NULL ORDER BY v",
	want: `SELECT "k" AS "v" FROM "u" AS "x" WHERE "x"."w" IS NOT NULL ORDER BY "v" NULLS LAST`,
}, {
	sql:  "SELECT owner.name AS n, owner.(id, name) AS o FROM t WHERE o IS NOT NULL ORDER BY n",
	want: `SELECT "owner"."label" AS "n", "owner".("id" AS "id", "label" AS "name") AS "o" FROM "u" AS "t" WHERE "o" IS NOT NULL ORDER BY "n" NULLS LAST`,
}, {
	sql:  "WITH v AS (SELECT v FROM t WHERE v IS NOT NULL) SELECT v FROM v ORDER BY v",
	want: `WITH "v" AS (SELECT "w" AS "v" FROM "u" AS "t" WHERE "w" IS NOT NULL) SELECT "v" AS "v" FROM "v" ORDER BY "v" NULLS LAST`,
}, {
	sql:  "SELECT v, count(*) AS n FROM t GROUP BY v HAVING count(*) > 0 ORDER BY v",
	want: `SELECT "w" AS "v", count(*) AS "n" FROM "u" AS "t" GROUP BY "w" HAVING count(*) > 0 ORDER BY "v" NULLS LAST`,
}, {
	sql:    "SELECT k, v FROM t ORDER BY SWITCH $p1 WHEN 'up' THEN k WHEN 'down' THEN k DESC END LIMIT 2",
	params: []sqlmodel.Value{history.StringValue("down")},
	want:   `SELECT "k" AS "k", "w" AS "v" FROM "u" AS "t" ORDER BY SWITCH $p1 WHEN 'up' THEN "k" NULLS LAST WHEN 'down' THEN "k" DESC NULLS FIRST END LIMIT 2`,
}, {
	sql:    "UPDATE t SET v = t.v + 1 WHERE k = $p1 RETURNING v, s.a",
	params: []sqlmodel.Value{history.Int64Value(1)},
	want:   `UPDATE "u" SET "w" = "u"."w" + 1 WHERE "k" = $p1 RETURNING "w" AS "v", "s"."aa" AS "a"`,
}, {
	sql:    "UPDATE t SET OPTIONAL v = $p2 WHERE k = $p1",
	params: []sqlmodel.Value{history.Int64Value(1), history.OmittedValue()},
	want:   `UPDATE "u" SET OPTIONAL "w" = $p2 WHERE "k" = $p1`,
}, {
	sql:    "INSERT INTO t (k, v, o) VALUES ($p1, $p2, 1), (1, 'v', 2) ON CONFLICT (k) DO UPDATE SET v = excluded.v ON ROW ERROR SKIP RETURNING *",
	params: []sqlmodel.Value{history.Int64Value(3), history.Int64Value(7)},
	want:   `INSERT INTO "u" ("k", "w", "o") VALUES ($p1, $p2, 1), (1, 'v', 2) ON CONFLICT ("k") DO UPDATE SET "w" = "excluded"."w" ON ROW ERROR SKIP RETURNING "u"."k" AS "k", "u"."w" AS "v", "u"."s" AS "s", "u"."o" AS "o"`,
}, {
	sql:    "DELETE FROM t WHERE k = $p1 AND OPTIONAL (v = $p2) RETURNING k",
	params: []sqlmodel.Value{history.Int64Value(3), history.OmittedValue()},
	want:   `DELETE FROM "u" WHERE ("k" = $p1) AND OPTIONAL ("w" = $p2) RETURNING "k" AS "k"`,
}, {
	sql:    "DELETE FROM t WHERE k = $p1 AND OPTIONAL (v = $p2) RETURNING k",
	params: []sqlmodel.Value{history.Int64Value(3), history.Int64Value(99)},
	want:   `DELETE FROM "u" WHERE ("k" = $p1) AND OPTIONAL ("w" = $p2) RETURNING "k" AS "k"`,
}, {
	sql:  "SELECT k FROM t WHERE v IN (SELECT v FROM t WHERE k > 1) AND EXISTS (SELECT 1 FROM p WHERE p.id = t.o) ORDER BY k",
	want: `SELECT "k" AS "k" FROM "u" AS "t" WHERE ("w" IN (SELECT "w" AS "v" FROM "u" AS "t" WHERE "k" > 1)) AND EXISTS (SELECT 1 FROM "q" AS "p" WHERE "p"."id" = "t"."o") ORDER BY "k" NULLS LAST`,
}, {
	sql:  "SELECT k FROM t WHERE (k, o) IN (SELECT t2.k, t2.o FROM t AS t2 WHERE t2.k > 1) AND (k, v) NOT IN ((1, 'a'), (2, NULL)) ORDER BY k",
	want: `SELECT "k" AS "k" FROM "u" AS "t" WHERE (("k", "o") IN (SELECT "t2"."k" AS "k", "t2"."o" AS "o" FROM "u" AS "t2" WHERE "t2"."k" > 1)) AND (("k", "w") NOT IN ((1, 'a'), (2, NULL))) ORDER BY "k" NULLS LAST`,
}}

func TestUnparseGivesTheStatementOfTheSnapshotInTheNamesOfTheCatalog(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	for _, tc := range unparseCases {
		b, err := sqlmodel.Bind(snap, parse(t, tc.sql), tc.params)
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
		if _, err := sqlmodel.Bind(cur, parse(t, tc.sql), tc.params); !sqlmodel.MissingName(err) {
			t.Errorf("the text of the snapshot %q binds against the renamed catalog: %v", tc.sql, err)
		}
		again, err := sqlmodel.Bind(cur, parse(t, text), tc.params)
		if err != nil {
			t.Errorf("Bind the text %q against the renamed catalog: %v", text, err)
			continue
		}
		snapRun := run(t, b, state(t, cur))
		textRun := run(t, again, state(t, cur))
		if !reflect.DeepEqual(snapRun, textRun) {
			t.Errorf("%q\nthe statement of the snapshot gives %+v\nits text for the renamed catalog gives %+v", tc.sql, snapRun, textRun)
		}
		// The text names the objects of the catalog that it binds against.
		if same, err := sqlmodel.Unparse(again, cur); err != nil || same != text {
			t.Errorf("Unparse of the text %q against its own catalog = %q, %v, want the text", text, same, err)
		}
	}
}

func TestUnparseFailsForAnObjectThatTheCatalogDoesNotHave(t *testing.T) {
	snap := snapshot(t)
	b := must(sqlmodel.Bind(snap, parse(t, "SELECT v FROM t"), nil))
	cur := snap.Clone()
	cur.DropTable(idT)
	if _, err := sqlmodel.Unparse(b, cur); !sqlmodel.MissingName(err) {
		t.Errorf("Unparse for a catalog without the table = %v, want an error of a missing name", err)
	}
}

func TestBindRefusesTheParametersThatTheServerRefuses(t *testing.T) {
	snap := snapshot(t)
	for sql, params := range map[string][]sqlmodel.Value{
		"SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'up' THEN k END":         {history.StringValue("sideways")},
		"SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'up' THEN k END LIMIT 1": {history.OmittedValue()},
		"SELECT k FROM t WHERE OPTIONAL (k = $p1 AND v = $p2)":             {history.Int64Value(1), history.OmittedValue()},
		"SELECT k FROM t WHERE OPTIONAL (k = $p1) AND k = $p1":             {history.Int64Value(1)},
	} {
		_, err := sqlmodel.Bind(snap, parse(t, sql), params)
		var r *sqlmodel.Refusal
		if !errors.As(err, &r) {
			t.Errorf("Bind %q with %v = %v, want a refusal", sql, params, err)
		}
	}
}
