package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// pairs returns the table with the object ID 7:
//
//	a INT64, b STRING, c INT64, PRIMARY KEY (a, b)
func pairs(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: types.Of(types.String)}, {Name: "c", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// oneTable is a catalog with the namespace public and its table t alone.
type oneTable struct{ t *catalog.Table }

func (c oneTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "t":
		return c.t.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.t.ID {
		return c.t, true, nil
	}
	return nil, false, nil
}

// planOf returns the plan of the statement sql on the table public.t, with
// the kinds of the values params.
func planOf(t *testing.T, tbl *catalog.Table, sql string, params []types.Value) Plan {
	t.Helper()
	return Build(boundOf(t, tbl, sql, params))
}

// boundOf returns the statement sql on the table public.t after bind.
func boundOf(t *testing.T, tbl *catalog.Table, sql string, _ []types.Value) bind.Statement {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return s.Statement
}

// unlimited is the account of the evaluations of the tests, which never
// stops them.
type unlimited struct{}

func (unlimited) Pass(int) error          { return nil }
func (unlimited) RecordComputedValue(int) {}

// bound is a bound of a range with its value.
type bound struct {
	value     types.Value
	inclusive bool
}

// sameBound reports whether a and b are the same bound.
func sameBound(a, b bound) bool { return a.inclusive == b.inclusive && types.Equal(a.value, b.value) }

// column is the conditions on a column of a range, with their values.
type column struct {
	equal        [][]types.Value
	lower, upper []bound
}

// sameColumn reports whether a and b are the same conditions.
func sameColumn(a, b column) bool {
	return slices.EqualFunc(a.equal, b.equal, func(x, y []types.Value) bool { return slices.EqualFunc(x, y, types.Equal) }) &&
		slices.EqualFunc(a.lower, b.lower, sameBound) && slices.EqualFunc(a.upper, b.upper, sameBound)
}

// rangeValues returns the conditions of the range r with the values params
// of the parameters.
func rangeValues(t *testing.T, r Range, params []types.Value) []column {
	t.Helper()
	eval := func(x bind.EvalExpr) types.Value {
		v, err := x.Eval(nil, &bind.Env{Params: params, Work: unlimited{}})
		if err != nil {
			t.Fatalf("evaluate an end of the range: %v", err)
		}
		return v
	}
	var out []column
	for _, c := range r.Columns {
		var col column
		for _, eq := range c.Equal {
			vs := []types.Value{}
			if eq.IsNull {
				col.equal = append(col.equal, vs)
				continue
			}
			for _, x := range eq.Values {
				vs = append(vs, eval(x))
			}
			col.equal = append(col.equal, vs)
		}
		for _, b := range c.Lower {
			col.lower = append(col.lower, bound{eval(b.Value), b.Inclusive})
		}
		for _, b := range c.Upper {
			col.upper = append(col.upper, bound{eval(b.Value), b.Inclusive})
		}
		out = append(out, col)
	}
	return out
}

// The ranges of the primary key that a statement reads take the conditions
// of equality on the first columns of the key: '=', IN with a list, and IS
// NULL, which has no value. They then take the conditions of '<', '<=',
// '>', '>=', and BETWEEN on the next column, from the outermost chain of
// AND, which takes in the terms of an AND in parentheses. Each such condition on a column of the ranges narrows them, also a
// second condition on one column. Another condition does not narrow the
// ranges. The columns of the ranges are the range_columns of EXPLAIN.
func TestTheRangeOfAScanFollowsTheConditionsOnThePrimaryKey(t *testing.T) {
	tbl := pairs(t)
	i, s, null := types.Int64Value, types.StringValue, types.Null()
	after := func(v types.Value) bound { return bound{value: v} }
	from := func(v types.Value) bound { return bound{value: v, inclusive: true} }
	is := func(vs ...types.Value) []types.Value { return append([]types.Value{}, vs...) }
	eq := func(vss ...[]types.Value) column { return column{equal: vss} }
	cols := func(cs ...column) []column { return cs }
	for _, c := range []struct {
		where   string
		params  []types.Value
		want    []column
		columns []string
	}{
		{where: "TRUE"},
		{where: "a = 1", want: cols(eq(is(i(1)))), columns: []string{"a"}},
		{where: "1 = a", want: cols(eq(is(i(1)))), columns: []string{"a"}},
		{where: "a = 1 AND b = 'x'", want: cols(eq(is(i(1))), eq(is(s("x")))), columns: []string{"a", "b"}},
		{where: "b = 'x' AND a = 1 AND c = 3", want: cols(eq(is(i(1))), eq(is(s("x")))), columns: []string{"a", "b"}},
		{where: "a = 1 AND b > 'x'", want: cols(eq(is(i(1))), column{lower: []bound{after(s("x"))}}), columns: []string{"a", "b"}},
		{where: "a = 1 AND b >= 'x' AND b < 'z'", want: cols(eq(is(i(1))), column{lower: []bound{from(s("x"))}, upper: []bound{after(s("z"))}}), columns: []string{"a", "b"}},
		{where: "a > 1 AND a <= 5", want: cols(column{lower: []bound{after(i(1))}, upper: []bound{from(i(5))}}), columns: []string{"a"}},
		{where: "5 >= a AND 1 < a", want: cols(column{lower: []bound{after(i(1))}, upper: []bound{from(i(5))}}), columns: []string{"a"}},
		{where: "a > 1 AND a > $p1", params: []types.Value{i(3)}, want: cols(column{lower: []bound{after(i(1)), after(i(3))}}), columns: []string{"a"}},
		{where: "a > 1 AND b = 'x'", want: cols(column{lower: []bound{after(i(1))}}), columns: []string{"a"}},
		{where: "a = 1 AND a = 2", want: cols(eq(is(i(1)), is(i(2)))), columns: []string{"a"}},
		{where: "a = 1 AND a > 0 AND b = 'x'", want: cols(column{equal: [][]types.Value{is(i(1))}, lower: []bound{after(i(0))}}, eq(is(s("x")))), columns: []string{"a", "b"}},
		{where: "a > 5 AND a < 3", want: cols(column{lower: []bound{after(i(5))}, upper: []bound{after(i(3))}}), columns: []string{"a"}},
		{where: "a = $p1", params: []types.Value{null}, want: cols(eq(is(null))), columns: []string{"a"}},
		{where: "a = 1 AND b < $p1", params: []types.Value{null}, want: cols(eq(is(i(1))), column{upper: []bound{after(null)}}), columns: []string{"a", "b"}},
		{where: "a BETWEEN 1 AND 5", want: cols(column{lower: []bound{from(i(1))}, upper: []bound{from(i(5))}}), columns: []string{"a"}},
		{where: "a = 1 AND b BETWEEN 'x' AND $p1", params: []types.Value{s("z")}, want: cols(eq(is(i(1))), column{lower: []bound{from(s("x"))}, upper: []bound{from(s("z"))}}), columns: []string{"a", "b"}},
		{where: "a BETWEEN 1 AND 5 AND a > 2", want: cols(column{lower: []bound{from(i(1)), after(i(2))}, upper: []bound{from(i(5))}}), columns: []string{"a"}},
		{where: "a IN (3, $p1, 1)", params: []types.Value{i(2)}, want: cols(eq(is(i(3), i(2), i(1)))), columns: []string{"a"}},
		{where: "a IN (1) AND b IN ('y', 'x')", want: cols(eq(is(i(1))), eq(is(s("y"), s("x")))), columns: []string{"a", "b"}},
		{where: "a IN (1, 2) AND a = 2 AND b < 'x'", want: cols(eq(is(i(1), i(2)), is(i(2))), column{upper: []bound{after(s("x"))}}), columns: []string{"a", "b"}},
		{where: "a IN (1, 2) AND (a = 2 AND b < 'x')", want: cols(eq(is(i(1), i(2)), is(i(2))), column{upper: []bound{after(s("x"))}}), columns: []string{"a", "b"}},
		{where: "(a = 1 AND (c = 3 AND (b = 'x')))", want: cols(eq(is(i(1))), eq(is(s("x")))), columns: []string{"a", "b"}},
		{where: "a IS NULL", want: cols(eq(is())), columns: []string{"a"}},
		{where: "a IS NULL AND b IS NULL AND c IS NULL", want: cols(eq(is()), eq(is())), columns: []string{"a", "b"}},
		{where: "a = 1 AND b IS NULL", want: cols(eq(is(i(1))), eq(is())), columns: []string{"a", "b"}},
		{where: "a NOT BETWEEN 1 AND 5"},
		{where: "1 BETWEEN a AND 5"},
		{where: "a BETWEEN c AND 5"},
		{where: "a NOT IN (1, 2)"},
		{where: "a IN (1, c)"},
		{where: "1 IN (a, 2)"},
		{where: "a IS NOT NULL"},
		{where: "NOT a IS NULL"},
		{where: "b = 'x'"},
		{where: "b IN ('x')"},
		{where: "a = 1 OR a = 2"},
		{where: "a = 1 OR (a = 2 AND b = 'x')"},
		{where: "a = c"},
		{where: "c = 1"},
		{where: "a * 1 = 1"},
		{where: "a + c = 1"},
		{where: "NOT a = 1"},
		{where: "a != 1"},
	} {
		p := planOf(t, tbl, "SELECT * FROM t WHERE "+c.where, c.params)
		scans := Scans(p)
		if _, ok := p.(*Select); !ok || len(scans) != 1 {
			t.Fatalf("the plan of %q is %#v, want a SELECT with a scan", c.where, p)
		}
		if got := rangeValues(t, scans[0].Range, c.params); !slices.EqualFunc(got, c.want, sameColumn) {
			t.Errorf("the range of %q = %+v, want %+v", c.where, got, c.want)
		}
		reads := Reads(p)
		if len(reads) != 1 || !slices.Equal(reads[0].RangeColumns, c.columns) {
			t.Errorf("the reads of %q = %v, want one read with the range columns %v", c.where, reads, c.columns)
		}
	}
}

// A comparison with a Volatile expression, such as a call of uuidv7(),
// narrows no range: the expression has a value for each row, and none for
// the whole statement. An IN with a Volatile value in its list narrows
// nothing either. The other terms of AND narrow the range as before.
func TestAVolatileExpressionNarrowsNoRange(t *testing.T) {
	tbl := pairs(t)
	for _, c := range []struct {
		where string
		// operand returns the operand of WHERE that is Volatile.
		operand func(where *bind.Expr) *bind.Expr
		columns []string
	}{
		{"a = 1", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.CompareForm).Right }, nil},
		{"1 = a", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.CompareForm).Left }, nil},
		{"a = 1 AND b = 'x'", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.AndForm).Terms[1].Form().(bind.CompareForm).Right }, []string{"a"}},
		{"a = 1 AND b = 'x'", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.AndForm).Terms[0].Form().(bind.CompareForm).Right }, nil},
		{"a > 1 AND a < 5", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.AndForm).Terms[0].Form().(bind.CompareForm).Right }, []string{"a"}},
		{"a IN (1, 2)", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.InForm).List[1] }, nil},
		{"a IN (1, 2) AND a = 3", func(w *bind.Expr) *bind.Expr { return w.Form().(bind.AndForm).Terms[0].Form().(bind.InForm).List[0] }, []string{"a"}},
	} {
		sel := boundOf(t, tbl, "SELECT * FROM t WHERE "+c.where, nil).(*bind.Select)
		c.operand(sel.Where).Volatile = true
		p := Build(sel).(*Select)
		for _, col := range Scans(p)[0].Range.Columns {
			var eqVals []bind.EvalExpr
			for _, eq := range col.Equal {
				eqVals = append(eqVals, eq.Values...)
			}
			for _, x := range slices.Concat(eqVals, boundValues(col.Lower), boundValues(col.Upper)) {
				if x.Volatile() {
					t.Errorf("the range of %q has a Volatile value", c.where)
				}
			}
		}
		if reads := Reads(p); len(reads) != 1 || !slices.Equal(reads[0].RangeColumns, c.columns) {
			t.Errorf("the reads of %q with a Volatile operand = %v, want one read with the range columns %v", c.where, reads, c.columns)
		}
	}
}

// boundValues returns the values of the bounds bs.
func boundValues(bs []scanplan.Bound[bind.EvalExpr]) []bind.EvalExpr {
	out := make([]bind.EvalExpr, len(bs))
	for i, b := range bs {
		out[i] = b.Value
	}
	return out
}

// The plan holds no value of a parameter: the same statement with other
// values of the same kinds has the same range, and the executor evaluates
// its ends with the values.
func TestAPlanHoldsNoValueOfAParameter(t *testing.T) {
	tbl := pairs(t)
	const sql = "UPDATE t SET c = $p1 WHERE a = $p2 AND b >= $p3"
	first := []types.Value{types.Int64Value(1), types.Int64Value(2), types.StringValue("x")}
	second := []types.Value{types.Int64Value(9), types.Int64Value(8), types.StringValue("y")}
	p := planOf(t, tbl, sql, first)
	u, ok := p.(*Update)
	if !ok {
		t.Fatalf("the plan of %q is %#v, want an UPDATE", sql, p)
	}
	for _, params := range [][]types.Value{first, second} {
		want := []column{{equal: [][]types.Value{params[1:2]}}, {lower: []bound{{params[2], true}}}}
		if got := rangeValues(t, u.Scan.Range, params); !slices.EqualFunc(got, want, sameColumn) {
			t.Errorf("the range of the plan with %v = %+v; want the values of the parameters", params, got)
		}
		if v, err := u.Values[0].Eval(nil, &bind.Env{Params: params, Work: unlimited{}}); err != nil || !types.Equal(v, params[0]) {
			t.Errorf("the value of SET with %v = %v, %v, want %v", params, v, err, params[0])
		}
	}
	if got := Reads(planOf(t, tbl, sql, second)); len(got) != 1 || got[0].String() != Reads(p)[0].String() {
		t.Errorf("the reads with other values = %v, want %v", got, Reads(p))
	}
}

// EXPLAIN shows a read for each scan of a table: none for INSERT and for a
// SELECT without FROM.
func TestTheReadsOfAPlanAreItsScans(t *testing.T) {
	tbl := pairs(t)
	for sql, want := range map[string][]string{
		"SELECT 1":                                   nil,
		"SELECT * FROM t":                            {"TABLE public.t PRIMARY_KEY ()"},
		"SELECT * FROM public.t WHERE a = 1":         {"TABLE public.t PRIMARY_KEY (a)"},
		"DELETE FROM t WHERE a = 1 AND b < 'x'":      {"TABLE public.t PRIMARY_KEY (a, b)"},
		"UPDATE t SET c = 1":                         {"TABLE public.t PRIMARY_KEY ()"},
		"INSERT INTO t (a, b, c) VALUES (1, 'x', 2)": nil,
	} {
		var got []string
		for _, r := range Reads(planOf(t, tbl, sql, nil)) {
			got = append(got, r.String())
		}
		if !slices.Equal(got, want) {
			t.Errorf("the reads of %q = %q, want %q", sql, got, want)
		}
	}
}

// tenantTable returns the table public.t with the tenant column tn, and the
// columns a, its primary key, and c, INT64.
func tenantTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "a", Type: types.Of(types.Int64)}, {Name: "c", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// A required term of WHERE that reads the table only through its tenant
// column is settled once for each tenant, in a statement with a tenant and
// in a CROSS TENANT query. A term that reads another column, runs a
// subquery that reads the table, or is Volatile is not. In a statement with
// a tenant, such a term also bounds a range of the primary key; a CROSS
// TENANT query takes the conditions on the tenant column instead.
func TestATermThatReadsTheTenantColumnAloneIsSettledForEachTenant(t *testing.T) {
	tbl := tenantTable(t)
	ten, err := tenant.Parse(typestest.TenantTypeID, "x", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	scanOf := func(where string, req bind.Request) *Scan {
		t.Helper()
		sql := "SELECT * FROM t WHERE " + where
		if req.Query {
			sql = "CROSS TENANT " + sql
		}
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		c := oneTable{t: tbl}
		s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, req)
		if err != nil {
			t.Fatalf("bind %q: %v", where, err)
		}
		return Scans(Build(s.Statement))[0]
	}
	for _, c := range []struct {
		where   string
		filter  int
		bounded bool
	}{
		{where: "tn = 'x'", filter: 1},
		{where: "char_length(CAST(tn AS STRING)) > 3 AND c = 1", filter: 1},
		{where: "a < char_length(CAST(tn AS STRING))", filter: 0, bounded: true},
		{where: "a + char_length(CAST(tn AS STRING)) < 10", filter: 0, bounded: true},
		{where: "CAST(tn AS STRING) || CAST(c AS STRING) = 'x1'"},
		{where: "a < c + char_length(CAST(tn AS STRING))"},
		{where: "EXISTS (SELECT 1 FROM t AS u WHERE u.tn = t.tn)"},
		{where: "tn IN (SELECT u.tn FROM t AS u WHERE u.c = t.c)"},
		{where: "OPTIONAL (tn = $p1)"},
		{where: "char_length(CAST(tn AS STRING)) > 3 OR c = 1"},
	} {
		s := scanOf(c.where, bind.Request{Scope: bind.ScopeOf(ten)})
		var filter int
		if s.Fold != nil {
			filter = len(s.Fold.Filter)
		}
		if filter != c.filter {
			t.Errorf("%s: %d terms to settle for the tenant, want %d", c.where, filter, c.filter)
		}
		if bounded := len(s.Range.Columns) > 0; bounded != c.bounded {
			t.Errorf("%s: the range is %+v, bounded %v, want %v", c.where, s.Range, bounded, c.bounded)
		}
	}
	for _, c := range []struct {
		where  string
		tenant bool
	}{
		{where: "tn = 'x'", tenant: true},
		{where: "tn IN ('x', 'y') AND tn > $p1", tenant: true},
		{where: "tn BETWEEN 'a' AND 'b'", tenant: true},
		{where: "char_length(CAST(tn AS STRING)) > 3"},
		{where: "c = 1"},
	} {
		s := scanOf(c.where, bind.Request{Query: true})
		if !s.Table.EveryTenant() {
			t.Fatalf("%s: the scan reads one tenant", c.where)
		}
		if got := s.Fold != nil && s.Fold.Tenant != nil; got != c.tenant {
			t.Errorf("%s: conditions on the tenant column %v, want %v", c.where, got, c.tenant)
		}
		if len(s.Range.Columns) > 0 {
			t.Errorf("%s: a CROSS TENANT scan has the range %+v, want none", c.where, s.Range)
		}
	}
}
