package sqlmodel_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The ID of the table ex of exState.
const idEx catalog.ObjectID = 200

// A reference to a field of a Struct column, such as st.x, reads the row of
// the FROM item that has the column, also in a term that compares the key k
// of that item. The model reads every row for such a term, and keeps the
// rows for which it holds, as the server does.
func TestTheModelReadsAStructFieldInATermOfTheKey(t *testing.T) {
	st := exState(t)
	row, ok, err := st.Row(idEx, `[{"int64":1}]`)
	if err != nil || !ok {
		t.Fatalf("the row of ex: %v, %v", ok, err)
	}
	other := append([]sqlmodel.Value(nil), row...)
	other[0] = history.Int64Value(5)
	if err := st.Put(idEx, other); err != nil {
		t.Fatal(err)
	}
	b, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT x.k FROM ex AS x WHERE st.x = x.k"), nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || history.RowText(res.Rows[0]) != history.RowText([]sqlmodel.Value{history.Int64Value(5)}) {
		t.Fatalf("got the rows %v, want the row of k 5", res.Rows)
	}
}

// TestAStringInThePlaceOfATimestampNeedsItsOffset checks the value of a
// string in the place of a TIMESTAMP: the instant that its offset gives. A
// string without an offset is a form that the load does not send.
func TestAStringInThePlaceOfATimestampNeedsItsOffset(t *testing.T) {
	v, _, ok, err := sqlmodel.Eval(nil, nil, &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText("2026-01-15T09:00:00+09:00")}, types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	if want := "2026-01-15T00:00:00Z"; !ok || v.Timestamp == nil || *v.Timestamp != want {
		t.Errorf("the string in a place of TIMESTAMP gives %v, want %s", v, want)
	}
	if _, _, _, err := sqlmodel.Eval(nil, nil, &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText("2026-01-15T09:00:00")}, types.Of(types.Timestamp)); err == nil {
		t.Error("the model gives a value for a string without an offset in a place of TIMESTAMP")
	}
}

// deleteFails runs the DELETE of the table of the condition where on st
// for the tenant tn, with the parameters params, and returns whether its
// error is certain, and the reasons of the errors that it can end with.
func deleteFails(t *testing.T, st *sqlmodel.State, tn, table, where string, params ...sqlmodel.Value) (failed bool, fails sqlmodel.Failures) {
	t.Helper()
	b, err := sqlmodel.Bind(st.Catalog(), parse(t, "DELETE FROM "+table+" WHERE "+where), params)
	if err != nil {
		t.Fatal(err)
	}
	res, err := sqlmodel.NewTx(st, tn, sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
	if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
		return true, fe.Fails
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Writes) > 0 {
		t.Fatalf("DELETE FROM %s WHERE %s deletes %d rows, want none", table, where, len(res.Writes))
	}
	return false, res.Fails
}

// The server reads a AND (b AND c) as a AND b AND c, and narrows the rows
// that it reads by every term of that one chain. So a term of the key in an
// AND in parentheses leaves the rows outside its range out, and the error of
// a term before it on such a row can happen or not. An OR does not narrow
// the rows.
func TestTheModelNarrowsTheKeyByATermInANestedAnd(t *testing.T) {
	st := exState(t)
	for _, tc := range []struct {
		where  string
		failed bool
	}{
		{`k = 1 AND (((s LIKE 'a\b' ESCAPE '\') AND (k >= 100)) AND FALSE)`, false},
		{`k = 1 AND (s LIKE 'a\b' ESCAPE '\') AND (k >= 100)`, false},
		{`k = 1 AND ((s LIKE 'a\b' ESCAPE '\') AND FALSE)`, true},
		{`k = 1 AND (((s LIKE 'a\b' ESCAPE '\') OR (k >= 100)) AND FALSE)`, true},
	} {
		failed, fails := deleteFails(t, st, "", "ex", tc.where)
		if failed != tc.failed || fails != sqlmodel.FailInvalid {
			t.Errorf("WHERE %s: failed %t, errors %s; want failed %t, errors %s", tc.where, failed, fails, tc.failed, sqlmodel.FailInvalid)
		}
	}
}

// narrowState returns a state of the tables ex (exState), cx (a, b, s)
// with the primary key (a, b), and tx (g, k, s) with the tenant column g,
// each with one row.
func narrowState(t *testing.T) *sqlmodel.State {
	t.Helper()
	base := exState(t)
	c := base.Catalog().Clone()
	ns := must(types.NullableOf(types.Of(types.String)))
	cx := catalog.NewTable(201)
	a := must(cx.AddColumn("a", types.Of(types.Int64)))
	bc := must(cx.AddColumn("b", types.Of(types.Int64)))
	must(cx.AddColumn("s", ns))
	if err := cx.SetPrimaryKey("cx_pk", []catalog.ColumnID{a, bc}); err != nil {
		t.Fatal(err)
	}
	tx := catalog.NewTable(202)
	g := must(tx.AddColumn("g", types.NominalOf(types.NominalTarget{ID: ids.ObjectID(sqlmodel.TenantType), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))))
	k := must(tx.AddColumn("k", types.Of(types.Int64)))
	must(tx.AddColumn("s", ns))
	if err := tx.SetPrimaryKey("tx_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	tx.TenantColumn, tx.TenantType = g, ids.TenantTypeID(sqlmodel.TenantType)
	if err := c.PutTable("cx", cx); err != nil {
		t.Fatal(err)
	}
	if err := c.PutTable("tx", tx); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(c)
	row, _, err := base.Row(idEx, `[{"int64":1}]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []struct {
		id  catalog.ObjectID
		row []sqlmodel.Value
	}{
		{idEx, row},
		{201, []sqlmodel.Value{history.Int64Value(1), history.Int64Value(1), history.StringValue("a")}},
		{202, []sqlmodel.Value{history.StringValue("ta"), history.Int64Value(1), history.StringValue("a")}},
	} {
		if err := st.Put(p.id, p.row); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// The server narrows the rows that it reads by a range of the primary key
// that it builds as its planner does, and evaluates the condition on each
// row of the range. On a row of the range, the error of a term before the
// term of the key is certain. The range takes '=', 'IS NOT DISTINCT FROM',
// '<', '<=', '>', '>=', BETWEEN, IN a list, (<cols>) IN a list,
// has(<array>, <col>), and IS NULL on a column of the key against an
// expression that reads no column of the row, and the columns of the key
// in their order. It takes no '!=', NOT BETWEEN, NOT IN, or comparison with
// a column of the row. A read of every tenant of a table with a tenant
// column reads every row.
func TestTheModelNarrowsTheKeyAsTheServerBuildsTheRange(t *testing.T) {
	const bad = `(s LIKE 'a\b' ESCAPE '\')`
	st := narrowState(t)
	for _, tc := range []struct {
		table, where string
		everyTenant  bool
		failed       bool
	}{
		{"ex", bad + " AND k != 5", false, true},
		{"ex", bad + " AND k != 1", false, true},
		{"ex", bad + " AND k IN (5, 6)", false, false},
		{"ex", bad + " AND k NOT IN (5, 6)", false, true},
		{"ex", bad + " AND k IS NULL", false, false},
		{"ex", bad + " AND k IS NOT NULL", false, true},
		{"ex", bad + " AND k IS NOT DISTINCT FROM 5", false, false},
		{"ex", bad + " AND 5 IS NOT DISTINCT FROM k", false, false},
		{"ex", bad + " AND k IS NOT DISTINCT FROM 1", false, true},
		{"ex", bad + " AND k IS NOT DISTINCT FROM NULL", false, false},
		{"ex", bad + " AND k IS NOT DISTINCT FROM i", false, true},
		{"ex", bad + " AND k > CAST($p1 AS INT64)", false, false},
		{"ex", bad + " AND (CAST($p1 AS INT64) + 3) < k", false, false},
		{"ex", bad + " AND k > i", false, true},
		{"ex", bad + " AND k BETWEEN 5 AND 6", false, false},
		{"ex", bad + " AND k NOT BETWEEN 0 AND 2", false, true},
		{"ex", bad + " AND has(ARRAY[-1, -2], k)", false, false},
		{"ex", bad + " AND HAS(ARRAY[-1, -2], k)", false, false},
		{"ex", `k = 1 AND (('_' NOT LIKE 'a\b' ESCAPE '\') AND has(ARRAY[-1, -2], k))`, false, false},
		{"ex", bad + " AND has(ARRAY[1, 2], k)", false, true},
		{"ex", bad + " AND has(ARRAY[i], k)", false, true},
		{"ex", bad + " AND has(NULL, k)", false, false},
		{"cx", bad + " AND b = 5", false, true},
		{"cx", bad + " AND a > 0 AND b = 5", false, true},
		{"cx", bad + " AND a = 1 AND b = 5", false, false},
		{"cx", bad + " AND a IN (1, 2) AND b > 5", false, false},
		{"cx", bad + " AND has(ARRAY[1, 2], a) AND b > 5", false, false},
		{"cx", bad + " AND a IS NOT DISTINCT FROM 1 AND b > 5", false, false},
		{"cx", bad + " AND (a, b) IN ((1, 5), (2, 1))", false, false},
		{"cx", bad + " AND (b, a) IN ((5, 1), (1, 2))", false, false},
		{"cx", bad + " AND (a, b) IN ((1, 1), (2, 2))", false, true},
		{"tx", bad + " AND k IN (5, 6)", false, false},
		{"tx", bad + " AND k IN (5, 6)", true, true},
		{"ex", bad + " AND k IN (5, 6)", true, false},
	} {
		tn := "ta"
		if tc.everyTenant {
			tn = ""
		}
		if failed, _ := deleteFails(t, st, tn, tc.table, tc.where, history.Int64Value(2)); failed != tc.failed {
			t.Errorf("%s WHERE %s, every tenant %t: the error is certain: %t, want %t", tc.table, tc.where, tc.everyTenant, failed, tc.failed)
		}
	}
}

// CASE without ELSE and NULLIF give NULL, so their type is Nullable, also
// for an Array, which the column of the operand does not allow to be NULL.
// CASE with ELSE keeps the type of its branches.
func TestCaseWithoutElseAndNullifHaveANullableType(t *testing.T) {
	st := exState(t)
	for _, tc := range []struct {
		expr     string
		nullable bool
	}{
		{"CASE WHEN i = 0 THEN a END", true},
		{"CASE WHEN i = 7 THEN a END", true},
		{"CASE i WHEN 0 THEN a END", true},
		{"NULLIF(a, ARRAY[1, 2, 3])", true},
		{"NULLIF(a, ARRAY[1])", true},
		{"NULLIF(k, 7)", true},
		{"CASE WHEN i = 0 THEN k END", true},
		{"CASE WHEN i = 0 THEN a ELSE ARRAY[5] END", false},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT "+tc.expr+" FROM ex"), nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			if err != nil {
				t.Fatal(err)
			}
			if typ := res.Columns[0].Type; typ.Nullable() != tc.nullable {
				t.Errorf("the model gives the type %s, want one that allows NULL: %v", typ, tc.nullable)
			}
		})
	}
}

// linkState returns the tables c and p, where the column pid of c names a
// row of p through the link lp, ENFORCED when enforced, and the state where
// the one row of c names a row of p that does not exist.
func linkState(t *testing.T, enforced bool) *sqlmodel.State {
	t.Helper()
	st := must(types.StructOf([]types.Field{{Name: "x", Type: types.Of(types.Int64)}, {Name: "y", Type: types.Of(types.String)}}))
	p := catalog.NewTable(302)
	pid := must(p.AddColumn("id", types.Of(types.Int64)))
	must(p.AddColumn("st", st))
	if err := p.SetPrimaryKey("p_pk", []catalog.ColumnID{pid}); err != nil {
		t.Fatal(err)
	}
	c := catalog.NewTable(301)
	cid := must(c.AddColumn("id", types.Of(types.Int64)))
	ref := must(c.AddColumn("pid", types.Of(types.Int64)))
	if err := c.SetPrimaryKey("c_pk", []catalog.ColumnID{cid}); err != nil {
		t.Fatal(err)
	}
	must(c.AddLink(catalog.Link{Name: "lp", Columns: []catalog.ColumnID{ref}, TargetTable: 302, TargetSchema: catalog.PublicName, TargetName: "p", Enforced: enforced}))
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := cat.PutTable("p", p); err != nil {
		t.Fatal(err)
	}
	if err := cat.PutTable("c", c); err != nil {
		t.Fatal(err)
	}
	s := sqlmodel.NewState(cat)
	if err := s.Put(301, []sqlmodel.Value{history.Int64Value(1), history.Int64Value(9)}); err != nil {
		t.Fatal(err)
	}
	return s
}

// A path over a link without ENFORCED whose row names no row of the target
// gives NULL, of the type of the end of the path that can be NULL: also for
// a column of the primary key of the target, whose value the row has, and
// for a field of a Struct column of the target and a projection of it. The
// same path over LINK ... ENFORCED fails with a reference error, of the
// type of the end of the path, except a path to a column of the primary key
// of the target, which takes the value from the row without a read of the
// target.
func TestAPathOverAMissingTargetGivesNullOfTheTypeOfItsEnd(t *testing.T) {
	sx := must(types.StructOf([]types.Field{{Name: "x", ID: 1, Type: types.Of(types.Int64)}}))
	for _, tc := range []struct {
		sql  string
		want types.Type
		key  bool
	}{
		{"SELECT lp.id FROM c", types.Of(types.Int64), true},
		{"SELECT lp.st.x FROM c", types.Of(types.Int64), false},
		{"SELECT lp.st.(x) FROM c", sx, false},
	} {
		for _, enforced := range []bool{false, true} {
			st := linkState(t, enforced)
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, tc.sql), nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			fe, failed := errors.AsType[*sqlmodel.FailError](err)
			if err != nil && !failed {
				t.Fatalf("%s (enforced %v): %v", tc.sql, enforced, err)
			}
			switch {
			case enforced && tc.key:
				if failed || res.Fails != 0 || len(res.Rows) != 1 || history.RowText(res.Rows[0]) != history.RowText([]sqlmodel.Value{history.Int64Value(9)}) {
					t.Errorf("%s over LINK ... ENFORCED: got %v, %v, want 9", tc.sql, res, err)
				}
			case enforced:
				if !failed || fe.Fails != sqlmodel.FailReference || !b.Columns()[0].Type.Equal(tc.want) {
					t.Errorf("%s over LINK ... ENFORCED: got %v of the type %s, want the error %s of the type %s", tc.sql, err, b.Columns()[0].Type, sqlmodel.FailReference, tc.want)
				}
			default:
				want := must(types.NullableOf(tc.want))
				if failed || res.Fails != 0 || len(res.Rows) != 1 || !res.Rows[0][0].IsNull() || !res.Columns[0].Type.Equal(want) {
					t.Errorf("%s over LINK: got %v, %v, want NULL of the type %s", tc.sql, res, err, want)
				}
			}
		}
	}
}

// The server can narrow the rows that it reads through another path than
// the primary key: a unique constraint, an index, a link, or a subquery of
// IN. The model does not follow the choice of the planner among the paths,
// so with a term that can take such a path, the error of a row is only
// possible; without one, it is certain.
func TestATermOfAnotherPathMakesTheErrorOfARowPossible(t *testing.T) {
	ns := must(types.NullableOf(types.Of(types.String)))
	ix := catalog.NewTable(203)
	k := must(ix.AddColumn("k", types.Of(types.Int64)))
	u := must(ix.AddColumn("u", types.Of(types.Int64)))
	n := must(ix.AddColumn("n", types.Of(types.Int64)))
	must(ix.AddColumn("s", ns))
	arrT := must(types.ArrayOf(types.Of(types.String)))
	tags := must(ix.AddColumn("tags", arrT))
	if err := ix.SetPrimaryKey("ix_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	must(ix.AddUnique("ix_u", []catalog.ColumnID{u}))
	must(ix.AddIndex(n))
	must(ix.AddIndex(tags))
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("ix", ix); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(c)
	if err := st.Put(203, []sqlmodel.Value{history.Int64Value(1), history.Int64Value(1), history.Int64Value(1), history.StringValue("a"), history.ArrayValue(history.StringValue("a"))}); err != nil {
		t.Fatal(err)
	}
	const bad = `(s LIKE 'a\b' ESCAPE '\')`
	for _, tc := range []struct {
		where  string
		failed bool
	}{
		{bad + " AND k != 5", true},
		{bad + " AND u = 5", false},
		{bad + " AND u IS NOT DISTINCT FROM 5", false},
		{bad + " AND n IN (5, 6)", false},
		{bad + " AND n BETWEEN 5 AND 6", false},
		{bad + " AND has(ARRAY[5, 6], n)", false},
		{bad + " AND has(ARRAY[5, 6], u)", false},
		{bad + " AND has(tags, 'z')", false},
		{bad + " AND has_all(tags, ARRAY['z'])", false},
		{bad + " AND has_any(tags, ARRAY['z'])", false},
		{bad + " AND has_any(ARRAY['z'], tags)", false},
		{bad + " AND has(tags, s)", true},
		{bad + " AND (u, n) IN ((5, 6))", false},
		{bad + " AND k IN (SELECT x.k FROM ix AS x WHERE x.k = 5)", false},
		{bad + " AND u != 5", true},
		{bad + " AND n > k", true},
	} {
		if failed, _ := deleteFails(t, st, "", "ix", tc.where); failed != tc.failed {
			t.Errorf("WHERE %s: the error is certain: %t, want %t", tc.where, failed, tc.failed)
		}
	}
}
