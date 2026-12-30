package sqlmodel_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// idY is the object ID of the table y of the linked fixture.
const idY catalog.ObjectID = 103

// linkedSnapshot returns the catalog of nestedSnapshot with the table y (k,
// xk), whose link xr of xk names a row of x.
func linkedSnapshot(t *testing.T) *sqlmodel.Catalog {
	t.Helper()
	c := nestedSnapshot(t)
	y := catalog.NewTable(idY)
	k := must(y.AddColumn("k", types.Of(types.Int64)))
	xk := must(y.AddColumn("xk", nullable(t, types.Of(types.Int64))))
	if err := y.SetPrimaryKey("y_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	must(y.AddLink(catalog.Link{Name: "xr", Columns: []catalog.ColumnID{xk}, TargetTable: idX, TargetSchema: catalog.PublicName, TargetName: "x", Enforced: false}))
	if err := c.PutTable("y", y); err != nil {
		t.Fatal(err)
	}
	return c
}

// linkedState returns nestedState of c with two rows of y, which name the
// rows of x in the other order.
func linkedState(t *testing.T, c *sqlmodel.Catalog) *sqlmodel.State {
	t.Helper()
	s := nestedState(t, c)
	for _, row := range [][]sqlmodel.Value{{history.Int64Value(1), history.Int64Value(2)}, {history.Int64Value(2), history.Int64Value(1)}} {
		if err := s.Put(idY, row); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestUnparseParenthesizesTheKeyOfAnAliasOfGroupBy(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	st := state(t, cur)
	checkUnparse(t, snap, cur, st, "SELECT k + 1 AS w, count(*) AS n FROM t GROUP BY w HAVING -w < 0 ORDER BY w", nil,
		`SELECT "k" + 1 AS "w", count(*) AS "n" FROM "u" AS "t" GROUP BY "k" + 1 HAVING (-("k" + 1)) < 0 ORDER BY "w" NULLS LAST`)
	// Without the parentheses, 2 * "k" + 1 > 5 passes only the key 4.
	checkUnparse(t, snap, cur, st, "SELECT k + 1 AS w, count(*) AS n FROM t GROUP BY w HAVING 2 * w > 5 ORDER BY w", nil,
		`SELECT "k" + 1 AS "w", count(*) AS "n" FROM "u" AS "t" GROUP BY "k" + 1 HAVING (2 * ("k" + 1)) > 5 ORDER BY "w" NULLS LAST`)
	b := must(sqlmodel.Bind(snap, parse(t, "SELECT k + 1 AS w, count(*) AS n FROM t GROUP BY w HAVING 2 * w > 5 ORDER BY w"), nil))
	i64 := history.Int64Value
	if got, want := run(t, b, st).rows, [][]sqlmodel.Value{{i64(3), i64(1)}, {i64(4), i64(1)}}; !reflect.DeepEqual(got, want) {
		t.Errorf("Run = %v, want %v", got, want)
	}
}

func TestOrderByKeepsTheFailureOfItsValues(t *testing.T) {
	snap := snapshot(t)
	st := state(t, snap)
	for _, sql := range []string{
		"SELECT v FROM t ORDER BY 1 / 0",
		"SELECT 1 / 0 AS x FROM t ORDER BY x",
		"SELECT k FROM t ORDER BY k / 0 DESC LIMIT 2",
	} {
		b := must(sqlmodel.Bind(snap, parse(t, sql), nil))
		res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
		var fe *sqlmodel.FailError
		if !errors.As(err, &fe) || fe.Fails&sqlmodel.FailZero == 0 {
			t.Errorf("Run %q = %+v, %v, want a failure of a division by zero", sql, res, err)
		}
	}
}

func TestUnparseOrdersByTheColumnThatANameOfTwoColumnsHides(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	st := state(t, cur)
	i64, null := history.Int64Value, history.NullValue()
	for _, tc := range []struct {
		sql, want string
		rows      [][]sqlmodel.Value
	}{{
		// The first column a is o, and the key is v.
		sql:  "SELECT o AS a, v AS a FROM t ORDER BY v",
		want: `SELECT "o" AS "a", "w" AS "a" FROM "u" AS "t" ORDER BY "t"."w" NULLS LAST`,
		rows: [][]sqlmodel.Value{{i64(1), i64(10)}, {null, i64(30)}, {i64(2), null}},
	}, {
		sql:  "SELECT o AS v, v FROM t ORDER BY t.v",
		want: `SELECT "o" AS "v", "w" AS "v" FROM "u" AS "t" ORDER BY "t"."w" NULLS LAST`,
		rows: [][]sqlmodel.Value{{i64(1), i64(10)}, {null, i64(30)}, {i64(2), null}},
	}, {
		// The name v alone is the item with AS v, which is o.
		sql:  "SELECT v, o AS v FROM t ORDER BY v",
		want: `SELECT "w" AS "v", "o" AS "v" FROM "u" AS "t" ORDER BY "t"."o" NULLS LAST`,
		rows: [][]sqlmodel.Value{{i64(10), i64(1)}, {null, i64(2)}, {i64(30), null}},
	}} {
		b := must(sqlmodel.Bind(snap, parse(t, tc.sql), nil))
		if got := run(t, b, st).rows; !reflect.DeepEqual(got, tc.rows) {
			t.Errorf("Run %q = %v, want the rows %v in their order", tc.sql, got, tc.rows)
		}
		checkUnparse(t, snap, cur, st, tc.sql, nil, tc.want)
	}
}

func TestUnparseOrderByOfAKeyOfGroupByWritesTheKey(t *testing.T) {
	nested := nestedSnapshot(t)
	renamedA := withFields(t, nested, idX, renameFields(map[string]string{"a": "aa"}))
	// A key of a column and its fields has no qualifier, as GROUP BY writes
	// it: the server finds such a key by its text.
	checkUnparse(t, nested, renamedA, nestedState(t, renamedA), "SELECT count(*) AS n FROM x GROUP BY s.a ORDER BY s.a DESC", nil,
		`SELECT count(*) AS "n" FROM "x" GROUP BY "s"."aa" ORDER BY "s"."aa" DESC NULLS FIRST`)
	snap := snapshot(t)
	cur := withKK(t, snap)
	checkUnparse(t, snap, cur, state(t, cur), "SELECT k AS v, count(*) AS n FROM t GROUP BY k ORDER BY k", nil,
		`SELECT "kk" AS "v", count(*) AS "n" FROM "u" AS "t" GROUP BY "kk" ORDER BY "v" NULLS LAST`)
}

func TestUnparseNamesTheFieldsOfAFoldOfAFold(t *testing.T) {
	snap := linkedSnapshot(t)
	cur := withFields(t, snap, idX, renameFields(map[string]string{"a": "aa", "c": "cc"}))
	st := linkedState(t, cur)
	for _, tc := range []struct{ sql, want string }{{
		sql:  "SELECT (xs[1]).a AS r FROM x",
		want: `SELECT ("xs"[1])."aa" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT ((s).b).c AS r FROM x",
		want: `SELECT ("s"."b")."cc" AS "r" FROM "x"`,
	}, {
		sql:  "SELECT xs[1].a AS r, count(*) AS n FROM x GROUP BY xs",
		want: `SELECT "xs"[1]."aa" AS "r", count(*) AS "n" FROM "x" GROUP BY "xs"`,
	}, {
		sql:  "SELECT xr.(s).s.a AS r FROM y",
		want: `SELECT "xr".("s" AS "s")."s"."aa" AS "r" FROM "y"`,
	}, {
		sql:  "SELECT s.(b).(b).b.c AS r FROM x",
		want: `SELECT "s".("b" AS "b").("b" AS "b")."b"."cc" AS "r" FROM "x"`,
	}} {
		checkUnparse(t, snap, cur, st, tc.sql, nil, tc.want)
	}
}

func TestADroppedFieldAfterAFoldOrAProjectionIsAMissingName(t *testing.T) {
	snap := linkedSnapshot(t)
	for _, tc := range []struct {
		name string
		cur  *sqlmodel.Catalog
		sql  []string
	}{{
		name: "DROP FIELD a",
		cur:  withFields(t, snap, idX, dropField("a")),
		sql: []string{
			"SELECT (xs[1]).a AS r FROM x",
			"SELECT xs[1].a AS r, count(*) AS n FROM x GROUP BY xs",
			"SELECT xr.(s).s.a AS r FROM y",
			"SELECT xr.(s).(s).s.a AS r FROM y",
		},
	}, {
		name: "DROP FIELD c",
		cur:  withFields(t, snap, idX, dropField("c")),
		sql:  []string{"SELECT ((s).b).c AS r FROM x", "SELECT s.(b).(b).b.c AS r FROM x", "SELECT s.(b).(b.(c)).b AS r FROM x"},
	}, {
		name: "DROP FIELD a, ADD FIELD a",
		cur:  withFields(t, snap, idX, replaceField("a")),
		sql:  []string{"SELECT (xs[1]).a AS r FROM x", "SELECT xs[1].a AS r, count(*) AS n FROM x GROUP BY xs", "SELECT xr.(s).s.a AS r FROM y"},
	}} {
		st := linkedState(t, tc.cur)
		for _, sql := range tc.sql {
			b := must(sqlmodel.Bind(snap, parse(t, sql), nil))
			if text, err := sqlmodel.Unparse(b, tc.cur); !sqlmodel.MissingName(err) {
				t.Errorf("%s: Unparse %q = %q, %v, want an error of a missing name", tc.name, sql, text, err)
			}
			if res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b); !sqlmodel.MissingName(err) {
				t.Errorf("%s: Run %q = %+v, %v, want an error of a missing name", tc.name, sql, res, err)
			}
		}
	}
}

// Unparse prints AS, ORDER BY, and LIMIT of an UPDATE and of a DELETE with
// the names of the catalog: the alias stays, and the table and the columns
// take their new names.
func TestUnparsePrintsTheAliasOrderAndLimitOfAWrite(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	st := state(t, cur)
	checkUnparse(t, snap, cur, st, "UPDATE t AS a SET v = a.v + 1 WHERE a.k > 1 ORDER BY v DESC, k LIMIT 1 RETURNING a.k", nil,
		`UPDATE "u" AS "a" SET "w" = "a"."w" + 1 WHERE "a"."k" > 1 ORDER BY "a"."w" DESC NULLS FIRST, "a"."k" NULLS LAST LIMIT 1 RETURNING "a"."k" AS "k"`)
	checkUnparse(t, snap, cur, st, "DELETE FROM t WHERE t.v IS NOT NULL ORDER BY t.k DESC LIMIT $p1", []sqlmodel.Value{history.Int64Value(1)},
		`DELETE FROM "u" WHERE "u"."w" IS NOT NULL ORDER BY "u"."k" DESC NULLS FIRST LIMIT $p1`)
	// '*' of RETURNING names the columns through the alias, which hides the
	// name of the table.
	checkUnparse(t, snap, cur, st, "UPDATE t AS a SET v = a.v + 1 WHERE a.k < 3 ORDER BY k DESC RETURNING *", nil,
		`UPDATE "u" AS "a" SET "w" = "a"."w" + 1 WHERE "a"."k" < 3 ORDER BY "a"."k" DESC NULLS FIRST RETURNING "a"."k" AS "k", "a"."w" AS "v", "a"."s" AS "s", "a"."o" AS "o"`)
	checkUnparse(t, snap, cur, st, "DELETE FROM t AS a ORDER BY a.v LIMIT 2 RETURNING a.*", nil,
		`DELETE FROM "u" AS "a" ORDER BY "a"."w" NULLS LAST LIMIT 2 RETURNING "a"."k" AS "k", "a"."w" AS "v", "a"."s" AS "s", "a"."o" AS "o"`)
}

func TestUnparseFormatsIntervalLiteralsAsUnitForm(t *testing.T) {
	snap := snapshot(t)
	cur := renamed(t, snap)
	st := state(t, cur)
	checkUnparse(t, snap, cur, st, "SELECT 1d2h AS a, 0s AS b, -1h30m AS c, 1d - -1h30m AS d FROM t ORDER BY k LIMIT 1", nil,
		`SELECT 1d2h AS "a", 0s AS "b", -1h30m AS "c", 1d - (-1h30m) AS "d" FROM "u" AS "t" ORDER BY "t"."k" NULLS LAST LIMIT 1`)

	q := parse(t, "SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d FROM t ORDER BY k LIMIT 1").(*syntax.Query)
	items := q.Selects[0].Items
	items[0].Expr = &syntax.TypedLiteral{Type: syntax.TypeInterval, Text: syntax.NewLiteralText("1d2h")}
	items[1].Expr = &syntax.TypedLiteral{Type: syntax.TypeInterval, Text: syntax.NewLiteralText("0s")}
	items[2].Expr = &syntax.TypedLiteral{Type: syntax.TypeInterval, Text: syntax.NewLiteralText("-1h30m")}
	items[3].Expr = &syntax.Fold{
		First: &syntax.TypedLiteral{Type: syntax.TypeInterval, Text: syntax.NewLiteralText("1d")},
		Steps: []syntax.Step{{
			Op: syntax.OpSub,
			Y:  &syntax.TypedLiteral{Type: syntax.TypeInterval, Text: syntax.NewLiteralText("-1h30m")},
		}},
	}
	b := must(sqlmodel.Bind(snap, q, nil))
	want := `SELECT 1d2h AS "a", 0s AS "b", (-1h30m) AS "c", 1d - (-1h30m) AS "d" FROM "u" AS "t" ORDER BY "t"."k" NULLS LAST LIMIT 1`
	got, err := sqlmodel.Unparse(b, cur)
	if err != nil {
		t.Fatalf("Unparse(TypedLiteral interval): %v", err)
	}
	if got != want {
		t.Errorf("Unparse(TypedLiteral interval)\n got %s\nwant %s", got, want)
	}
	again, err := sqlmodel.Bind(cur, parse(t, got), nil)
	if err != nil {
		t.Fatalf("Bind %q: %v", got, err)
	}
	if snapRun, textRun := run(t, b, st), run(t, again, st); !reflect.DeepEqual(snapRun, textRun) {
		t.Errorf("TypedLiteral interval\nthe statement of the snapshot gives %+v\nits text for the catalog gives %+v", snapRun, textRun)
	}
}
