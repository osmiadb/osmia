package bind

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bindParts binds sql in the catalog c with the request req as Bind does,
// and returns the binder after the statement, and the result.
func bindParts(t *testing.T, sql string, c catalog.Reader, req Request) (stmtBinder, Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b := newBinder(configOf(Catalog{Uses: c, Reads: c}, req), p.ParamNames, p.Params)
	st, err := b.statement(p.Statement)
	if err != nil {
		return b, Bound{}, err
	}
	params, err := b.s.out.paramTable()
	if err != nil {
		return b, Bound{}, err
	}
	optionals, err := b.s.out.optionalItems(params)
	if err != nil {
		return b, Bound{}, err
	}
	return b, Bound{Statement: st, Params: params, Optionals: optionals}, nil
}

// checkOnce fails t unless the binder b met each occurrence of a parameter
// of the statement once, and the subqueries of the statement are distinct
// and have the Index of their places.
func checkOnce(t *testing.T, sql string, b stmtBinder) {
	t.Helper()
	var all []int
	for _, occ := range b.s.out.occurrences {
		all = append(all, occ...)
	}
	slices.Sort(all)
	if len(slices.Compact(slices.Clone(all))) != len(all) {
		t.Errorf("%s: the occurrences of the parameters %v hold an occurrence twice", sql, b.s.out.occurrences)
	}
	for i, q := range b.s.out.subqueries {
		if q.Meta.Index != i || slices.Index(b.s.out.subqueries, q) != i {
			t.Errorf("%s: the subquery at %d has the Index %d", sql, i, q.Meta.Index)
		}
	}
}

// A query of WITH binds once, where the WITH is, whether no item of FROM,
// one item, or two items name it. So its parameters, their types and
// offsets, which of them the statement requires, and its OPTIONAL items
// with their offsets and controls are the same in each form, and an
// OPTIONAL item that a request cannot omit fails in each form. The
// statement holds the subquery of the query only when an item names it,
// and then once.
func TestAQueryOfWithGivesItsParametersOnceWhetherAnItemNamesItOrNot(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, body := range []string{
		"SELECT id FROM t WHERE id = $a",
		"SELECT id FROM t WHERE OPTIONAL (name = $s)",
		"SELECT id FROM t WHERE id = $a AND OPTIONAL (name = $s) AND OPTIONAL (note = $s AND id > $b)",
		"SELECT id FROM t WHERE id IN (SELECT u.id FROM t AS u WHERE u.name = $s) AND OPTIONAL (note = $n)",
		"SELECT id FROM t WHERE id = $a AND OPTIONAL (id > $a)",
	} {
		type form struct {
			sql        string
			subqueries int
		}
		forms := []form{
			{"WITH x AS (%s) SELECT id FROM t", 0},
			{"WITH x AS (%s), y AS (SELECT id FROM x) SELECT id FROM t", 0},
			{"WITH x AS (%s) SELECT id FROM x", -1},
			{"WITH x AS (%s) SELECT id FROM x WHERE EXISTS (SELECT 1 FROM x AS y)", -1},
			{"WITH x AS (%s), y AS (SELECT id FROM x) SELECT id FROM y WHERE EXISTS (SELECT 1 FROM x)", -1},
		}
		var first Bound
		var firstErr error
		for i, f := range forms {
			sql := fmt.Sprintf(f.sql, body)
			b, got, err := bindParts(t, sql, c, Request{})
			if i == 0 {
				first, firstErr = got, err
			}
			if reasonOf(err) != reasonOf(firstErr) {
				t.Errorf("%s: %v, and %v without an item that names the query", sql, err, firstErr)
				continue
			}
			if err != nil {
				continue
			}
			checkOnce(t, sql, b)
			if !slices.EqualFunc(got.Params, first.Params, func(x, y ParamEntry) bool {
				return x.Name == y.Name && x.Required == y.Required && x.Pos == y.Pos && x.Type.Equal(y.Type)
			}) {
				t.Errorf("%s: the parameters %+v, and %+v without an item that names the query", sql, got.Params, first.Params)
			}
			if !slices.EqualFunc(got.Optionals, first.Optionals, func(x, y OptionalItem) bool {
				return x.Pos == y.Pos && x.Switch == y.Switch && slices.Equal(x.Controls, y.Controls)
			}) {
				t.Errorf("%s: the OPTIONAL items %+v, and %+v without an item that names the query", sql, got.Optionals, first.Optionals)
			}
			if subqueries := len(got.Statement.(*Select).Subqueries); f.subqueries == 0 && subqueries != 0 || f.subqueries < 0 && subqueries == 0 {
				t.Errorf("%s: %d subqueries", sql, subqueries)
			}
		}
	}
}

// A query of WITH of a CROSS TENANT query counts the targets across tenants
// that it reads once, whether no item of FROM, one item, or two items name
// it, and it fails the statement when it reads a GLOBAL table, also when no
// item names it.
func TestAQueryOfWithCountsItsTargetsAcrossTenantsOnce(t *testing.T) {
	cat := modeTables(t)
	for _, c := range []struct {
		sql     string
		targets int
		want    reasons.Error
	}{
		{"CROSS TENANT WITH w AS (SELECT k FROM ta) SELECT k FROM tb", 2, reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT k FROM ta) SELECT k FROM w", 1, reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT k FROM ta) SELECT k FROM w WHERE EXISTS (SELECT 1 FROM w AS v)", 1, reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT k FROM ta), v AS (SELECT k FROM w) SELECT k FROM v WHERE k IN (SELECT k FROM w)", 1, reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT k FROM ta) SELECT k FROM s", 1, reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT k FROM g) SELECT k FROM ta", 0, reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT k FROM g) SELECT k FROM w", 0, reasons.InvalidRequest},
	} {
		b, _, err := bindParts(t, c.sql, cat, Request{Query: true})
		if got := reasonOf(err); got != c.want {
			t.Errorf("bind %q: %v, want the reason %v", c.sql, err, c.want)
			continue
		}
		if err == nil && b.s.out.crossTargets != c.targets {
			t.Errorf("%s reads %d targets across tenants, want %d", c.sql, b.s.out.crossTargets, c.targets)
		}
	}
}

// A query of WITH that no item of FROM names reads nothing outside itself:
// the levels that enclose the WITH, at any depth, read no slot of the rows
// around them for it, so a subquery that holds such a WITH is not
// correlated through it, and a CROSS TENANT query does not take it as a
// correlated subquery. An item that names the query reads what the query
// reads.
func TestAQueryOfWithThatNoItemNamesReadsNothingOutsideItself(t *testing.T) {
	c := twoTables(t)
	for _, q := range []struct {
		sql   string
		slots []int
	}{
		{"SELECT (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id) SELECT count(*) FROM u) AS c FROM t", nil},
		{"SELECT (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id) SELECT count(*) FROM w) AS c FROM t", []int{0}},
		{"SELECT (SELECT count(*) FROM u WHERE EXISTS (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id) SELECT 1 FROM u AS x)) AS c FROM t", nil},
		{"SELECT (SELECT count(*) FROM u WHERE EXISTS (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id) SELECT 1 FROM w)) AS c FROM t", []int{0}},
		{"SELECT (SELECT count(*) FROM u WHERE EXISTS (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id), y AS (SELECT id FROM w) SELECT 1 FROM u AS x)) AS c FROM t", nil},
		{"SELECT (SELECT count(*) FROM u WHERE EXISTS (WITH w AS (SELECT v.id FROM u AS v WHERE v.ref = t.id), y AS (SELECT id FROM w) SELECT 1 FROM y)) AS c FROM t", []int{0}},
	} {
		b, got, err := bindParts(t, q.sql, c, Request{})
		if err != nil {
			t.Fatalf("bind %s: %v", q.sql, err)
		}
		checkOnce(t, q.sql, b)
		sq := got.Statement.(*Select).Subqueries[0]
		if !slices.Equal(sq.Meta.Slots, q.slots) || sq.Meta.Deps.None() != (q.slots == nil) {
			t.Errorf("%s: the subquery reads the slots %v with the Deps %+v, want %v", q.sql, sq.Meta.Slots, sq.Meta.Deps, q.slots)
		}
	}
	cat := modeTables(t)
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CROSS TENANT SELECT o.k, (WITH w AS (SELECT i.k FROM s AS i WHERE i.k = o.k) SELECT max(x.v) FROM ta AS x) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT SELECT o.k, (WITH w AS (SELECT i.k FROM s AS i WHERE i.k = o.k) SELECT max(x.v) FROM ta AS x WHERE x.k IN (SELECT k FROM w)) FROM ta AS o", reasons.InvalidRequest},
	} {
		if _, _, err := bindParts(t, c.sql, cat, Request{Query: true}); reasonOf(err) != c.want {
			t.Errorf("bind %q: %v, want the reason %v", c.sql, err, c.want)
		}
	}
}

// A volatile function in a query of WITH makes the subqueries that run the
// query Volatile, and not the subquery that holds the WITH when no item of
// FROM names the query.
func TestAQueryOfWithIsVolatileOnlyWhereAnItemNamesIt(t *testing.T) {
	existsForTest(t)
	registerForTest(t, function{name: "test_volatile", volatile: true, compile: func(exprBinder, *syntax.Call, *scope) (*Expr, error) {
		return constantOf(types.Int64Value(1), types.Of(types.Int64)), nil
	}})
	c := twoTables(t)
	for _, q := range []struct {
		sql      string
		volatile bool
	}{
		{"SELECT id FROM t WHERE test_exists((WITH w AS (SELECT test_volatile() AS v) SELECT 1 AS one FROM u))", false},
		{"SELECT id FROM t WHERE test_exists((WITH w AS (SELECT test_volatile() AS v) SELECT 1 AS one FROM w))", true},
	} {
		sel := selectIn(t, q.sql, c)
		if got := sel.Subqueries[0].Meta.Volatile; got != q.volatile {
			t.Errorf("%s: the subquery is Volatile %t, want %t", q.sql, got, q.volatile)
		}
	}
}

func TestUppercaseCTEColumnInGroupByAndAliasErrors(t *testing.T) {
	c := twoTables(t)

	// Uppercase quoted output column in a CTE referenced outside GROUP BY
	// returns INVALID_REQUEST without panicking.
	_, err := bindInBound(t, `WITH w AS (SELECT id AS "Foo", id AS b FROM t) SELECT "Foo" FROM w GROUP BY b`, c, c)
	if reasonOf(err) != reasons.InvalidRequest || err == nil || !strings.Contains(err.Error(), "w.Foo") {
		t.Errorf("uppercase CTE column in GROUP BY = %v, want INVALID_REQUEST mentioning w.Foo", err)
	}

	// Aliased CTE reports the alias (not the CTE definition name) in
	// missingColumn, duplicate FROM, ambiguous column, and GROUP BY errors.
	for _, tc := range []struct {
		sql  string
		want reasons.Error
		has  string
	}{
		{`WITH w AS (SELECT id AS a FROM t) SELECT x.missing FROM w AS x`, reasons.ObjectNotFound, "x.missing"},
		{`WITH w AS (SELECT id AS a FROM t) SELECT 1 FROM w AS x, unnest(ARRAY[1]) AS x`, reasons.InvalidRequest, "the name x"},
		{`WITH w AS (SELECT id AS a FROM t) SELECT a FROM w AS x, unnest(ARRAY[1]) AS a`, reasons.InvalidRequest, "column of x"},
		{`WITH w AS (SELECT id AS "Foo", id AS b FROM t) SELECT "Foo" FROM w AS x GROUP BY b`, reasons.InvalidRequest, "x.Foo"},
	} {
		_, err := bindInBound(t, tc.sql, c, c)
		if reasonOf(err) != tc.want || err == nil || !strings.Contains(err.Error(), tc.has) {
			t.Errorf("%s: got %v, want %v containing %q", tc.sql, err, tc.want, tc.has)
		}
		if err != nil && strings.Contains(err.Error(), "of w") {
			t.Errorf("%s: error %q leaked CTE definition name w instead of alias x", tc.sql, err.Error())
		}
	}
}
