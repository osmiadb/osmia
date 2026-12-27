package bind

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// tables is a catalog with the namespace public, the tenant types of
// testTenantTypes, and the tables of byName.
type tables map[string]*catalog.Table

// testTenantTypes are the tenant types of each catalog of tables, by their
// names: tk_string, tk_uuid, tk_int64, and tk_uint64.
var testTenantTypes = map[string]*catalog.NominalType{
	"tk_string": {ID: 900, Base: types.Of(types.String), IsTenant: true},
	"tk_uuid":   {ID: 901, Base: types.Of(types.UUID), IsTenant: true},
	"tk_int64":  {ID: 902, Base: types.Of(types.Int64), IsTenant: true},
	"tk_uint64": {ID: 903, Base: types.Of(types.Uint64), IsTenant: true},
}

func (c tables) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	if t, ok := c[name]; ok {
		return t.Object(), true, nil
	}
	if nt, ok := testTenantTypes[name]; ok {
		return nt.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c tables) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, t := range c {
		if t.ID == id {
			return t, true, nil
		}
	}
	for _, nt := range testTenantTypes {
		if nt.ID == id {
			return nt, true, nil
		}
	}
	return nil, false, nil
}

// twoTables returns a catalog with the tables t and u:
//
//	t: id INT64, name STRING, PRIMARY KEY (id)
//	u: id INT64, ref INT64, tags Array(STRING), PRIMARY KEY (id)
func twoTables(t *testing.T) tables {
	t.Helper()
	tags, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	u := catalog.NewTable(8)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "ref", Type: types.Of(types.Int64)}, {Name: "tags", Type: tags}} {
		if _, err := u.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tables{"t": items(t), "u": u}
}

// selectIn returns the SELECT sql after bind in the catalog c.
func selectIn(t *testing.T, sql string, c catalog.Reader) *Select {
	t.Helper()
	s, err := bindIn(t, sql, c, c)
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return s.(*Select)
}

// The row of a query holds the columns of the items of its FROM, in the
// order of the items. An expression reads the slots of that row, and its
// Deps count the items up to the last that it reads.
func TestTheRowOfAQueryHoldsTheColumnsOfTheItemsOfFromInTheirOrder(t *testing.T) {
	c := twoTables(t)
	sel := selectIn(t, "SELECT tag, u.ref, 1 + 1 AS two, u.id + u.ref AS both FROM u, unnest(u.tags) AS tag WHERE u.ref = 4", c)
	if len(sel.From) != 2 || len(sel.From[0].Columns) != 3 || len(sel.From[1].Columns) != 1 {
		t.Fatalf("FROM binds to %+v, want the table u and then unnest", sel.From)
	}
	if sel.From[0].At >= sel.From[1].At {
		t.Errorf("the items are at the offsets %d and %d, want the order of the statement", sel.From[0].At, sel.From[1].At)
	}
	for i, want := range []struct {
		slot opt.Val[int]
		deps Deps
	}{
		{opt.Some(3), Deps{Items: 2}},
		{opt.Some(1), Deps{Items: 1}},
		{opt.None[int](), Deps{}},
		{opt.None[int](), Deps{Items: 1}},
	} {
		slot, ok := sel.Items[i].LocalSlot()
		var got opt.Val[int]
		if ok {
			got = opt.Some(slot)
		}
		if x := sel.Items[i]; got != want.slot || x.Deps != want.deps {
			t.Errorf("the item %d reads the slot %v with %+v, want the slot %v with %+v", i, got, x.Deps, want.slot, want.deps)
		}
	}
	if sel.Where.Deps != (Deps{Items: 1}) {
		t.Errorf("WHERE reads %+v, want the first item alone", sel.Where.Deps)
	}
	row := []types.Value{types.Int64Value(30), types.Int64Value(4), types.ArrayValue(nil), types.StringValue("a")}
	want := []types.Value{types.StringValue("a"), types.Int64Value(4), types.Int64Value(2), types.Int64Value(34)}
	for i, x := range sel.Items {
		if v, err := x.Eval(row, &Env{Work: unlimited{}}); err != nil || !types.Equal(v, want[i]) {
			t.Errorf("the item %d = %v, %v; want %v", i, v, err, want[i])
		}
	}
	// WHERE of the first item takes a row of that item alone.
	if v, err := sel.Where.Eval(row[:3], &Env{Work: unlimited{}}); err != nil || !v.AsBool() {
		t.Errorf("WHERE on the row of the first item = %v, %v; want TRUE", v, err)
	}
}

// '*' gives the columns of every item of FROM in their order, and <name>.*
// the columns of one. The column of unnest has the type of the elements.
func TestTheColumnsOfTheItemsOfFromHaveTheTypesOfTheRowsOfTheQuery(t *testing.T) {
	c := twoTables(t)
	names := func(cols []Column) []string {
		out := make([]string, len(cols))
		for i, c := range cols {
			out[i] = c.Name + " " + c.Type.String()
		}
		return out
	}
	for _, q := range []struct {
		sql  string
		want []string
	}{
		{"SELECT * FROM u, unnest(u.tags) AS tag", []string{"id INT64", "ref INT64", "tags Array(STRING)", "tag STRING"}},
		{"SELECT tag, u.id FROM u, unnest(u.tags) AS tag", []string{"tag STRING", "id INT64"}},
		{"SELECT public.u.*, tag FROM u, unnest(tags) AS tag", []string{"id INT64", "ref INT64", "tags Array(STRING)", "tag STRING"}},
		{"SELECT ref + 1 FROM u, unnest(u.tags)", []string{" INT64"}},
		{"SELECT unnest FROM u, unnest(u.tags)", []string{"unnest STRING"}},
	} {
		if got := names(selectIn(t, q.sql, c).Columns); !slices.Equal(got, q.want) {
			t.Errorf("%s has the columns %q, want %q", q.sql, got, q.want)
		}
	}
}

// A name alone that is a column of two items of FROM, and two items of
// FROM that one name alone refers to, fail with INVALID_REQUEST: bind does
// not choose one. A name in front of a column names an item by the name
// that AS gives, and then not by the name of its table. The argument of
// unnest reads the item before it.
func TestANameThatDoesNotNameOneColumnOfFromFails(t *testing.T) {
	c := twoTables(t)
	for _, q := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT ref FROM u, unnest(u.tags) AS ref", reasons.InvalidRequest},
		{"SELECT 1 AS one FROM u, unnest(u.tags) AS u", reasons.InvalidRequest},
		{"SELECT u.id FROM u AS a, unnest(a.tags) AS tag", reasons.ObjectNotFound},
		{"SELECT x.* FROM u, unnest(u.tags) AS tag", reasons.ObjectNotFound},
		{"SELECT a.id FROM u AS a, unnest(b.tags) AS tag", reasons.ObjectNotFound},
		{"SELECT a.nothing FROM u AS a, unnest(a.tags)", reasons.ObjectNotFound},
		{"SELECT a.id FROM u AS a, unnest(a.ref)", reasons.TypeMismatch},
		{"SELECT * FROM u, unnest(u.tags) AS tag ORDER BY tags", reasons.TypeMismatch},
		{"SELECT ref, u.id, public.u.id, tag FROM u, unnest(u.tags) AS tag", reasons.Error{}},
		{"SELECT a.id FROM u AS a, unnest(a.tags) AS tag ORDER BY tag", reasons.Error{}},
	} {
		_, err := bindIn(t, q.sql, c, c)
		if got := reasonOf(err); got != q.want || (err == nil) != (q.want == reasons.Error{}) {
			t.Errorf("bind of %q: %v, want the reason %v", q.sql, err, q.want)
		}
	}
}

// existsForTest registers the function test_exists for the test t. Its
// argument is a subquery, and it is TRUE when the subquery has a row: it
// binds the subquery, and runs it through the Env, as each expression of a
// subquery does.
func existsForTest(t *testing.T) {
	t.Helper()
	registerForTest(t, function{name: "test_exists", compile: func(b exprBinder, e *syntax.Call, sc *scope) (*Expr, error) {
		q, err := queryBinder(b).subquery(e.Args[0].(*syntax.Subquery).Query, sc)
		if err != nil {
			return nil, err
		}
		return q.expr(types.Of(types.Bool), func(row []types.Value, env *Env) (types.Value, error) {
			found := false
			err := env.Queries.Run(q.Ref(), row, env, func([]types.Value, int) (bool, error) {
				found = true
				return false, nil
			})
			return types.BoolValue(found), err
		}), nil
	}})
}

// oneScan runs each subquery as a scan of rows, the rows of the one item of
// its FROM, with its WHERE. runs counts the runs of each subquery by its
// Index.
type oneScan struct {
	rows       [][]types.Value
	subqueries []*BoundSubquery
	runs       map[int]int
}

func (r *oneScan) Run(q SubqueryRef, row []types.Value, env *Env, fn func(row []types.Value, size int) (bool, error)) (err error) {
	r.runs[q.Index]++
	inner := env.CopyForChild()
	inner.Outer = &Frame{Row: row, Outer: env.Outer}
	defer func() {
		if aerr := env.Absorb(&inner); err == nil {
			err = aerr
		}
	}()
	sq := r.subqueries[q.Index]
	for _, in := range r.rows {
		if sq.Query.Where != nil {
			v, err := sq.Query.Where.Eval(in, &inner)
			if err != nil {
				return err
			}
			if v.IsNull() || !v.AsBool() {
				continue
			}
		}
		if more, err := fn(in, 0); err != nil || !more {
			return err
		}
	}
	return nil
}

// SubqueryCache returns a new cache at each call: oneScan keeps nothing.
func (r *oneScan) SubqueryCache() *SubqueryCache { return NewSubqueryCache(testStatement()) }

// Follow finds no row: the tests of oneScan follow no path.
func (*oneScan) SemiMode(SemiJoinID, *Env) (SemiMode, error) { return SemiUnchosen, nil }

// ProbeSemi runs the Probe of s for the row of the key key, as the executor
// does for a statement that chose for no semi-join.
func (r *oneScan) ProbeSemi(s SemiJoinRef, key, row []types.Value, env *Env) (bool, error) {
	found := false
	err := r.Run(s.Probe, s.ProbeFrame(key, row), env, func([]types.Value, int) (bool, error) {
		found = true
		return false, nil
	})
	return found, err
}

func (r *oneScan) Follow(PathRef, []types.Value, string) ([]types.Value, bool, error) {
	return nil, false, nil
}

// A subquery reads the row of the query level that encloses it by the
// names of that level, after the names of its own FROM, and the rows of
// the levels further out. Its expression reads what the subquery reads
// from outside: the Deps of the subquery count the items of the level of
// the expression, and say whether a level further out is read. The
// statement holds its subqueries, each before the subqueries inside it.
func TestASubqueryReadsTheRowsOfTheLevelsThatEncloseIt(t *testing.T) {
	existsForTest(t)
	c := twoTables(t)
	for _, q := range []struct {
		sql string
		// deps are the Deps of each subquery, by its Index, and where the
		// Deps of WHERE.
		deps  []Deps
		where Deps
	}{
		{"SELECT u.id FROM u, unnest(u.tags) AS tag WHERE test_exists((SELECT 1 AS one FROM u AS v WHERE v.ref = 7))", []Deps{{}}, Deps{}},
		{"SELECT u.id FROM u, unnest(u.tags) AS tag WHERE test_exists((SELECT 1 AS one FROM u AS v WHERE v.ref = u.id))", []Deps{{Items: 1}}, Deps{Items: 1}},
		{"SELECT u.id FROM u, unnest(u.tags) AS tag WHERE test_exists((SELECT 1 AS one FROM t AS v WHERE v.name = tag AND v.id = u.id))", []Deps{{Items: 2}}, Deps{Items: 2}},
		// The name id is a column of the level of the subquery, so the
		// subquery reads no level that encloses it.
		{"SELECT name FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE id = 7))", []Deps{{}}, Deps{}},
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE ref = name))", nil, Deps{}},
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE test_exists((SELECT 1 AS one FROM u AS w WHERE w.ref = t.id AND w.id = u.id))))", []Deps{{Items: 1}, {Items: 1, Outer: true}}, Deps{Items: 1}},
		{"SELECT id FROM t WHERE id = 1 AND test_exists((SELECT 1 AS one FROM u WHERE test_exists((SELECT 1 AS one FROM u AS w WHERE w.id = u.id))))", []Deps{{}, {Items: 1}}, Deps{Items: 1}},
	} {
		s, err := bindIn(t, q.sql, c, c)
		if q.deps == nil {
			if reasonOf(err) != reasons.TypeMismatch {
				t.Errorf("bind of %q: %v, want TYPE_MISMATCH: the subquery reads the STRING of the level that encloses it", q.sql, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("bind of %q: %v", q.sql, err)
			continue
		}
		sel := s.(*Select)
		var got []Deps
		for i, sq := range sel.Subqueries {
			if sq.Meta.Index != i {
				t.Errorf("%s: the subquery %d has the Index %d", q.sql, i, sq.Meta.Index)
			}
			got = append(got, sq.Meta.Deps)
		}
		if !slices.Equal(got, q.deps) || sel.Where.Deps != q.where {
			t.Errorf("%s: the subqueries read %+v and WHERE %+v, want %+v and %+v", q.sql, got, sel.Where.Deps, q.deps, q.where)
		}
	}
}

// The expression of a subquery runs the subquery through the Env, for the
// row of its evaluation: the query reads that row as the row of the level
// that encloses it, and the rows of the levels further out through the
// frames of the Env. Each evaluation runs the subquery again.
func TestAnExpressionRunsItsSubqueryForTheRowOfItsEvaluation(t *testing.T) {
	existsForTest(t)
	c := twoTables(t)
	i := types.Int64Value
	u := [][]types.Value{{i(1), i(10), types.ArrayValue(nil)}, {i(2), i(20), types.ArrayValue(nil)}}
	for _, q := range []struct {
		sql  string
		want []bool
		runs map[int]int
	}{
		// For each row of t: a row of u with ref = t.id.
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE ref = t.id))", []bool{true, false, true}, map[int]int{0: 3}},
		// A row v of u with a row w of u whose id is the id of v, and whose
		// ref is the id of the row of t, two levels out. The subquery of v
		// stops at its first row, so the subquery of w runs once for the
		// first row of t, and two times for each of the others.
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u AS v WHERE test_exists((SELECT 1 AS one FROM u AS w WHERE w.id = v.id AND w.ref = t.id))))", []bool{true, false, true}, map[int]int{0: 3, 1: 5}},
		// AND does not reach the subquery for a row whose id is not 10.
		{"SELECT id FROM t WHERE id = 10 AND test_exists((SELECT 1 AS one FROM u WHERE ref = t.id))", []bool{true, false, false}, map[int]int{0: 1}},
	} {
		sel := selectIn(t, q.sql, c)
		runner := &oneScan{rows: u, subqueries: sel.Subqueries, runs: map[int]int{}}
		env := &Env{Work: unlimited{}, Queries: runner}
		var got []bool
		for _, id := range []int64{10, 15, 20} {
			v, err := sel.Where.Eval([]types.Value{i(id), types.StringValue("a")}, env)
			if err != nil {
				t.Fatalf("%s for the id %d: %v", q.sql, id, err)
			}
			got = append(got, v.AsBool())
		}
		if !slices.Equal(got, q.want) {
			t.Errorf("%s = %v for the rows of t, want %v", q.sql, got, q.want)
		}
		for index, want := range q.runs {
			if runner.runs[index] != want {
				t.Errorf("%s runs the subquery %d %d times, want %d", q.sql, index, runner.runs[index], want)
			}
		}
	}
}

// A subquery with a Volatile expression is Volatile, and so is the
// expression that runs it. A Volatile expression of the query around a
// subquery does not make the subquery Volatile.
func TestASubqueryWithAVolatileExpressionIsVolatile(t *testing.T) {
	existsForTest(t)
	registerForTest(t, function{name: "test_volatile", volatile: true, compile: func(exprBinder, *syntax.Call, *scope) (*Expr, error) {
		return constantOf(types.Int64Value(1), types.Of(types.Int64)), nil
	}})
	c := twoTables(t)
	for _, q := range []struct {
		sql      string
		volatile []bool
		where    bool
	}{
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE ref = test_volatile()))", []bool{true}, true},
		{"SELECT test_volatile() AS v FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE ref = 1))", []bool{false}, false},
		{"SELECT id FROM t WHERE test_volatile() = 1 AND test_exists((SELECT 1 AS one FROM u WHERE ref = 1))", []bool{false}, true},
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE test_exists((SELECT test_volatile() AS v FROM u AS w))))", []bool{true, true}, true},
		{"SELECT id FROM t WHERE test_exists((SELECT 1 AS one FROM u WHERE test_exists((SELECT 1 AS one FROM u AS w)) AND ref = test_volatile()))", []bool{true, false}, true},
	} {
		sel := selectIn(t, q.sql, c)
		var got []bool
		for _, sq := range sel.Subqueries {
			got = append(got, sq.Meta.Volatile)
		}
		if !slices.Equal(got, q.volatile) || sel.Where.Volatile != q.where {
			t.Errorf("%s: the subqueries are Volatile %v and WHERE %t, want %v and %t", q.sql, got, sel.Where.Volatile, q.volatile, q.where)
		}
	}
}

// A step makes ORDER BY read the rows of the result with orderByResult: a
// name in ORDER BY is then the name of a column of the result, and its
// expression reads the slot of that column in a row of the result. A name
// of FROM that is no column of the result is not there. The scope of
// another SELECT part of a query is a sibling of the first: it has no name
// of the first, and the query still reads the levels that enclose it
// through both.
func TestOrderByReadsTheRowsOfTheResultWhenAStepSaysSo(t *testing.T) {
	c := twoTables(t)
	parsed, perr := syntax.Parse("SELECT name AS n, id + 1 AS next, id FROM t ORDER BY next DESC, n, id * 2")
	if perr != nil {
		t.Fatal(perr)
	}
	q := parsed.Statement.(*syntax.Query)
	bindPart := func() (queryBinder, selectPart) {
		b := queryBinder(newBinder(bindConfig{catalog: Catalog{Uses: c, Reads: c}}, nil, 0))
		sel, err := b.bindSelectPart(q.Selects[0], newScope(nil))
		if err != nil {
			t.Fatal(err)
		}
		return b, sel
	}
	b, sel := bindPart()
	keys, err := b.orderBy(q.OrderBy, sel)
	if err != nil {
		t.Fatal(err)
	}
	// The rows that the items read: an item with AS is the key itself, and
	// another key reads the slots of FROM.
	if keys[0].Value != sel.query.Items[1] || keys[1].Value != sel.query.Items[0] || keys[2].Value.Deps != (Deps{Items: 1}) || sel.query.OrderByResult {
		t.Errorf("ORDER BY of the rows of FROM binds to %+v", keys)
	}
	b, sel = bindPart()
	sel.orderByResult()
	if keys, err = b.orderBy(q.OrderBy, sel); err != nil {
		t.Fatal(err)
	}
	s0, ok0 := keys[0].Value.LocalSlot()
	s1, ok1 := keys[1].Value.LocalSlot()
	if !sel.query.OrderByResult || !ok0 || !ok1 || s0 != 1 || !keys[0].Desc || s1 != 0 {
		t.Errorf("ORDER BY of the rows of the result binds to the slots (%d, %v) and (%d, %v), want (1, true) and (0, true)", s0, ok0, s1, ok1)
	}
	row := []types.Value{types.StringValue("a"), types.Int64Value(8), types.Int64Value(7)}
	if v, err := keys[2].Value.Eval(row, &Env{Work: unlimited{}}); err != nil || v.AsInt64() != 14 {
		t.Errorf("the key id * 2 on a row of the result = %v, %v; want 14", v, err)
	}
	other, perr := syntax.Parse("SELECT id FROM t ORDER BY name")
	if perr != nil {
		t.Fatal(perr)
	}
	oq := other.Statement.(*syntax.Query)
	osel, err := b.bindSelectPart(oq.Selects[0], newScope(nil))
	if err != nil {
		t.Fatal(err)
	}
	osel.orderByResult()
	if _, err := b.orderBy(oq.OrderBy, osel); reasonOf(err) != reasons.ObjectNotFound {
		t.Errorf("ORDER BY name on a result with the column id alone: %v, want OBJECT_NOT_FOUND", err)
	}

	outer := newScope(nil)
	outer.put(tableRelation(Table{Object: "o", Schema: "public", TableRef: sel.query.From[0].Source.(*Table).TableRef}, nil))
	first := newScope(outer)
	first.put(tableRelation(*sel.query.From[0].Source.(*Table), nil))
	second := first.sibling()
	ref := func(parts ...string) *syntax.ColumnRef {
		r := &syntax.ColumnRef{}
		for _, p := range parts {
			r.Parts = append(r.Parts, &syntax.Ident{Name: p})
		}
		return r
	}
	if _, _, _, _, err := second.resolveMember(ref("t", "id")); reasonOf(err) != reasons.ObjectNotFound {
		t.Errorf("the sibling scope resolves t.id: %v, want OBJECT_NOT_FOUND", err)
	}
	if defScope, lvl, m, _, err := second.resolveMember(ref("o", "name")); err != nil {
		t.Errorf("the sibling scope resolves o.name: %v", err)
	} else if x, err := defScope.read(columnRef{rel: m.rel, pos: m.pos}, lvl, 0, opt.None[OptionalID]()); err != nil || !x.Deps.Outer || first.level.outer != (Deps{Items: 1}) {
		t.Errorf("the sibling scope resolves o.name to %+v, %v, and the level reads %+v; want a column of the level outside, and its first item", x, err, first.level.outer)
	}
}

// Each clause and each expression that this server does not run fails with
// UNIMPLEMENTED in the step of its area.
func TestTheStepOfAClauseThatThisServerDoesNotRunFails(t *testing.T) {
	c := twoTables(t)
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT id FROM t ORDER BY 1", reasons.Unimplemented},
		{"SELECT name FROM t GROUP BY 1", reasons.Unimplemented},
		{"START JOB INSERT INTO t (id) SELECT id, name FROM t", reasons.InvalidRequest},
	} {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Errorf("parse %q: %v", tc.sql, perr)
			continue
		}
		if _, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{}); reasonOf(err) != tc.want {
			t.Errorf("bind of %q: %v, want %v", tc.sql, err, tc.want.Reason())
		}
	}
}

// A statement counts the columns of each table that it reads: the columns
// that its expressions read, in each clause, also from a subquery, every
// column for '*', and none for count(*) alone.
func TestAStatementCountsTheColumnsThatItReads(t *testing.T) {
	tbl := catalog.NewTable(7)
	for _, name := range []string{"a", "b", "c", "d"} {
		if _, err := tbl.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat := oneTable{t: tbl, reads: new(int)}
	for _, c := range []struct {
		sql         string
		outer, temp []int
	}{
		{"SELECT b FROM t", []int{1}, nil},
		{"SELECT * FROM t", []int{0, 1, 2, 3}, nil},
		{"SELECT a FROM t WHERE b = 1 ORDER BY c", []int{0, 1, 2}, nil},
		{"SELECT count(*) AS n FROM t", []int{}, nil},
		{"SELECT max(c) AS m FROM t GROUP BY b HAVING min(d) > 0", []int{1, 2, 3}, nil},
		{"SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.b = t.c)", []int{0, 2}, []int{1}},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{})
		if err != nil {
			t.Fatalf("bind %q: %v", c.sql, err)
		}
		sel := bound.Statement.(*Select)
		if got := sel.From[0].Source.(*Table).Reads.Positions(); !slices.Equal(got, c.outer) {
			t.Errorf("%s: the statement reads the columns %v of t, want %v", c.sql, got, c.outer)
		}
		if c.temp != nil {
			inner := sel.Subqueries[0].Query.From[0].Source.(*Table)
			if got := inner.Reads.Positions(); !slices.Equal(got, c.temp) {
				t.Errorf("%s: the subquery reads the columns %v of u, want %v", c.sql, got, c.temp)
			}
		}
	}
}

func TestCheckPageShapeRejectsStandaloneUnnest(t *testing.T) {
	c := twoTables(t)
	for _, sql := range []string{
		"SELECT x FROM unnest(ARRAY[1]) AS x ORDER BY x",
		"SELECT x FROM UNNEST(ARRAY[1]) AS x ORDER BY x",
		"SELECT u.id FROM unnest($p1) AS u(id INT64) ORDER BY u.id",
	} {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		if err := CheckPageShape(p.Statement.(*syntax.Query)); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("CheckPageShape(%q) = %v, want INVALID_REQUEST", sql, err)
		}
		if _, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Query: true, Paginated: true}); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("paginated Bind(%q) = %v, want INVALID_REQUEST", sql, err)
		}
	}
	for _, sql := range []string{
		"SELECT seq FROM scheduled_events(s) ORDER BY seq",
		"SELECT event_id FROM dead_letters(w) ORDER BY event_id",
	} {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		if err := CheckPageShape(p.Statement.(*syntax.Query)); err != nil {
			t.Errorf("CheckPageShape(%q) = %v, want nil", sql, err)
		}
	}
}

func TestResultScopeKeepsColumnIdentsInOrderByErrors(t *testing.T) {
	c := twoTables(t)
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`SELECT 1 AS a UNION SELECT 2 AS a ORDER BY (SELECT a, a)`, "have the name a,"},
		{`SELECT DISTINCT id AS "Foo" FROM t ORDER BY (SELECT "Foo", "Foo")`, "have the name Foo,"},
	} {
		_, err := bindInBound(t, tc.sql, c, c)
		if reasonOf(err) != reasons.InvalidRequest || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want INVALID_REQUEST containing %q", tc.sql, err, tc.want)
		}
	}
}

func TestExprStoredKeepsNameID(t *testing.T) {
	c := twoTables(t)
	bound, err := bindInBound(t, `SELECT id FROM t`, c, c)
	if err != nil {
		t.Fatal(err)
	}
	x := bound.Statement.(*Select).Items[0]
	stored := x.Stored(3)
	if stored.name != x.name || stored.nameID != x.nameID || stored.nameID.String() == "" {
		t.Errorf("Stored() kept (name=%q, nameID=%q), want (%q, %q)", stored.name, stored.nameID.String(), x.name, x.nameID.String())
	}
}

func TestSelectItemOutputName(t *testing.T) {
	firstItem := func(t *testing.T, sql string) *syntax.SelectItem {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement.(*syntax.Query).Selects[0].Items[0]
	}
	cases := []struct {
		name   string
		item   *syntax.SelectItem
		want   string
		wantOK bool
	}{
		{name: "nil item", item: nil},
		{name: "unqualified star", item: firstItem(t, "SELECT * FROM t")},
		{name: "qualified star", item: firstItem(t, "SELECT t.* FROM t")},
		{name: "explicit alias on expression", item: firstItem(t, "SELECT 1 + 2 AS total FROM t"), want: "total", wantOK: true},
		{name: "explicit alias overrides column", item: firstItem(t, "SELECT id AS renamed FROM t"), want: "renamed", wantOK: true},
		{name: "unqualified identifier", item: firstItem(t, "SELECT sh FROM t"), want: "sh", wantOK: true},
		{name: "qualified identifier", item: firstItem(t, "SELECT s.sh FROM t AS s"), want: "sh", wantOK: true},
		{name: "postfix field", item: firstItem(t, "SELECT (s).sh FROM t AS s"), want: "sh", wantOK: true},
		{name: "postfix project direct", item: firstItem(t, "SELECT s.sh.(label) FROM t AS s"), want: "sh", wantOK: true},
		{name: "postfix field then project", item: firstItem(t, "SELECT (s).sh.(label) FROM t AS s"), want: "sh", wantOK: true},
		{name: "postfix index then field", item: firstItem(t, "SELECT s.arr[0].sh FROM t AS s")},
		{name: "postfix json", item: firstItem(t, "SELECT s.doc->'k' FROM t AS s")},
		{name: "unnamed arithmetic", item: firstItem(t, "SELECT 1 + 2 FROM t")},
		{name: "unnamed call", item: firstItem(t, "SELECT lower('A') FROM t")},
		{name: "nil expr without alias", item: &syntax.SelectItem{}},
		{name: "empty column ref", item: &syntax.SelectItem{Expr: &syntax.ColumnRef{}}},
		{name: "fold with non-column first", item: &syntax.SelectItem{Expr: &syntax.Fold{
			First: &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText("1")},
			Steps: []syntax.Step{{Op: syntax.OpField, Name: &syntax.Ident{Name: "sh"}}},
		}}},
		{name: "postfix field with nil name", item: &syntax.SelectItem{Expr: &syntax.Fold{
			First: &syntax.ColumnRef{Parts: []*syntax.Ident{{Name: "s"}}},
			Steps: []syntax.Step{{Op: syntax.OpField}},
		}}},
		{name: "postfix project with empty column ref", item: &syntax.SelectItem{Expr: &syntax.Fold{
			First: &syntax.ColumnRef{},
			Steps: []syntax.Step{{Op: syntax.OpProject}},
		}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := SelectItemOutputName(tc.item)
			if got != tc.want || ok != tc.wantOK {
				t.Fatalf("SelectItemOutputName = (%q, %t), want (%q, %t)", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}
