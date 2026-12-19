package plan

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// tables is a catalog with the namespace public and the tables of the map,
// by name.
type tables map[string]*catalog.Table

func (c tables) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if t, ok := c[name]; ok && ns == catalog.PublicID {
		return t.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c tables) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, t := range c {
		if t.ID == id {
			return t, true, nil
		}
	}
	return nil, false, nil
}

// joined returns a catalog with the table t of pairs, and the table u:
//
//	u: id INT64, a INT64, PRIMARY KEY (id)
func joined(t *testing.T) tables {
	t.Helper()
	u := catalog.NewTable(8)
	for _, name := range []string{"id", "a"} {
		if _, err := u.AddColumn(name, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tables{"t": pairs(t), "u": u}
}

// selectOf returns the SELECT sql after bind in the catalog c.
func selectOf(t *testing.T, c catalog.Reader, sql string) *bind.Select {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return s.Statement.(*bind.Select)
}

// shape returns the kinds of the node n and of the nodes under it.
func shape(n Node) string {
	name := strings.TrimPrefix(fmt.Sprintf("%T", n), "*plan.")
	if s, ok := n.(*Sort); ok && s.Store {
		name = "SortStore"
	}
	if s, ok := n.(*Scan); ok && s.Reverse {
		name = "ScanReverse"
	}
	inputs := n.Inputs()
	if len(inputs) == 0 {
		return name
	}
	parts := make([]string, len(inputs))
	for i, in := range inputs {
		parts[i] = shape(in)
	}
	return name + "(" + strings.Join(parts, ", ") + ")"
}

// readsOf returns the reads of the plan p, as EXPLAIN shows them.
func readsOf(p Plan) []string {
	var out []string
	for _, r := range Reads(p) {
		out = append(out, r.String())
	}
	return out
}

// The range of the first item of FROM takes the terms of WHERE that
// compare a column of its primary key with parameters and literals. A term
// with a column of unnest after the comma narrows nothing, and unnest is no
// read. The reads are in the order of the statement.
func TestTheRangeOfTheFirstItemFollowsWhere(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql  string
		want []string
	}{
		{"SELECT * FROM u, unnest(ARRAY[u.a]) AS x WHERE u.id = $p1", []string{"TABLE public.u PRIMARY_KEY (id)"}},
		{"SELECT * FROM u, unnest(ARRAY[u.a]) AS x WHERE u.id = x", []string{"TABLE public.u PRIMARY_KEY ()"}},
		{"SELECT * FROM t, unnest(ARRAY[t.c]) AS x WHERE t.a = 1 AND t.b > 'x' AND x = 2", []string{"TABLE public.t PRIMARY_KEY (a, b)"}},
		{"SELECT * FROM t, unnest(ARRAY[t.c]) AS x WHERE t.a = x OR t.a = 1", []string{"TABLE public.t PRIMARY_KEY ()"}},
	} {
		p := Build(selectOf(t, c, q.sql))
		if got := readsOf(p); !slices.Equal(got, q.want) {
			t.Errorf("the reads of %q = %q, want %q", q.sql, got, q.want)
		}
	}
}

// The nodes of a query run the clauses in one order: the items of FROM in
// a join, WHERE, the sort, LIMIT, and the items of the SELECT last. A join
// evaluates WHERE itself, and a query of one table or of none has a node
// for it. A query with no FROM has one row. A sort is not there when the
// rows of the first table are in the order of ORDER BY, and it stores its
// keys only when an item of the SELECT takes one. A Materialize under the
// items reads the columns of a type of variable size that only the items
// read, after WHERE and LIMIT, when the scan can give its rows in any order.
func TestTheNodesOfAQueryRunItsClausesInOneOrder(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql   string
		want  string
		width int
	}{
		{"SELECT 1 AS one", "Project(OneRow)", 1},
		{"SELECT 1 AS one WHERE FALSE", "Project(Filter(OneRow))", 1},
		{"SELECT a FROM t", "Project(Scan)", 1},
		{"SELECT a, b FROM t WHERE c = 1", "Project(Materialize(Filter(Scan)))", 2},
		{"SELECT a, b FROM t WHERE c = 1 LIMIT 1", "Project(Limit(Filter(Scan)))", 2},
		{"SELECT a, b FROM t WHERE c = 1 ORDER BY c, b, a LIMIT 1", "Project(Limit(Sort(Filter(Scan))))", 2},
		{"SELECT a FROM t ORDER BY c", "Project(Sort(Scan))", 1},
		{"SELECT a FROM t ORDER BY c LIMIT 2", "Project(Limit(Sort(Scan)))", 1},
		{"SELECT c AS x, a FROM t ORDER BY x", "Project(SortStore(Scan))", 2},
		{"SELECT c + 1 AS x, a FROM t WHERE a > 1 ORDER BY b, x DESC", "Project(SortStore(Filter(Scan)))", 2},
		// The rows of a scan are in the order of the primary key.
		{"SELECT c FROM t ORDER BY a", "Project(Scan)", 1},
		{"SELECT c FROM t WHERE c > 1 ORDER BY a, b LIMIT 3", "Project(Limit(Filter(Scan)))", 1},
		{"SELECT c FROM t ORDER BY b", "Project(Sort(Scan))", 1},
		{"SELECT c FROM t ORDER BY a DESC", "Project(ScanReverse)", 1},
		{"SELECT c FROM t ORDER BY a DESC, b DESC LIMIT 5", "Project(Limit(ScanReverse))", 1},
		{"SELECT c FROM t ORDER BY a DESC, b LIMIT 5", "Project(Limit(Sort(Scan)))", 1},
		{"SELECT * FROM u, unnest(ARRAY[u.a]) AS x", "Project(Join(Scan, Unnest))", 3},
		// A join keeps the order of the rows of its first item.
		{"SELECT x FROM u, unnest(ARRAY[u.a]) AS x WHERE x > 1 ORDER BY u.id LIMIT 1", "Project(Limit(Join(Scan, Unnest)))", 1},
		{"SELECT u.a FROM u, unnest(ARRAY[u.a]) AS x ORDER BY x", "Project(Sort(Join(Scan, Unnest)))", 1},
		{"SELECT x + 1 AS y FROM u, unnest(ARRAY[u.a]) AS x ORDER BY y, u.id", "Project(SortStore(Join(Scan, Unnest)))", 1},
	} {
		p := Build(selectOf(t, c, q.sql)).(*Select)
		if got := shape(p.Root); got != q.want || p.Root.Width() != q.width {
			t.Errorf("the nodes of %q are %s with the width %d, want %s with the width %d", q.sql, got, p.Root.Width(), q.want, q.width)
		}
	}
	p := Build(selectOf(t, c, "SELECT x + 1 AS y FROM u, unnest(ARRAY[u.a]) AS x ORDER BY y, u.id")).(*Select)
	sort := p.Root.(*Project).Input.(*Sort)
	v, err := p.Root.(*Project).Items[0].Eval([]types.Value{types.Int64Value(0), types.Int64Value(0), types.Int64Value(0), types.Int64Value(77)}, &bind.Env{})
	if sort.Input.Width() != 3 || sort.Width() != 5 || err != nil || v.AsInt64() != 77 {
		t.Errorf("the sort has the widths %d and %d, and the item evaluated to %v (%v); want 3, 5, and 77 from slot 3", sort.Input.Width(), sort.Width(), v, err)
	}
}

// A join evaluates each term of WHERE after the first item at which the
// row has every column that the term reads, so that a row that the term
// removes joins no further item. The terms keep their order: a term is
// never before the item of the term before it. A term that reads no column
// is a term of the first item. A Volatile term has a value for each row of
// the whole join, so it is a term of the last item, and so are the terms
// after it. A WHERE that is no AND is one term.
func TestAJoinEvaluatesEachTermOfWhereAfterTheFirstItemThatHasItsColumns(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql string
		// want is the number of the terms of each item.
		want []int
	}{
		{"", []int{0, 0}},
		{" WHERE u.a = 1", []int{1, 0}},
		{" WHERE x = 1", []int{0, 1}},
		{" WHERE u.a = 1 AND u.id > 2 AND x = 2", []int{2, 1}},
		// A term after a term of a later item stays after it.
		{" WHERE u.a = 1 AND x = 2 AND u.id = 3", []int{1, 2}},
		{" WHERE x = 2 AND u.a = 1", []int{0, 2}},
		{" WHERE u.a = x AND u.a = 1", []int{0, 2}},
		{" WHERE u.a = 1 OR x = 2", []int{0, 1}},
		// The terms of an AND in parentheses are terms of the outermost AND.
		{" WHERE (u.a = 1 OR u.a = 2) AND (x = 2 AND u.id = 1)", []int{1, 2}},
		{" WHERE 1 = 2 AND x = 2", []int{1, 1}},
		{" WHERE NOT (u.a = 1 AND x = 2)", []int{0, 1}},
		{" WHERE u.a = 1 AND uuidv4() = uuidv4() AND u.id = 2", []int{1, 2}},
		{" WHERE uuidv7() > uuidv7()", []int{0, 1}},
	} {
		q.sql = "SELECT u.id FROM u, unnest(ARRAY[u.a, u.id]) AS x" + q.sql
		sel := selectOf(t, c, q.sql)
		join := Build(sel).(*Select).Root.(*Project).Input.(*Join)
		var got []int
		var placed []bind.EvalExpr
		for _, item := range join.Items {
			got = append(got, len(item.Where))
			placed = append(placed, item.Where...)
		}
		if !slices.Equal(got, q.want) || !slices.Equal(placed, bind.AsEvalSlice(terms(sel.Where))) {
			t.Errorf("the items of %q have %v terms of WHERE, want %v, with the terms in their order", q.sql, got, q.want)
		}
	}
}

// A query whose ORDER BY reads the rows of its result evaluates the items
// of the SELECT first, and sorts their values: the sort is above the items,
// and LIMIT above the sort.
func TestAQueryThatSortsTheRowsOfItsResultEvaluatesItsItemsFirst(t *testing.T) {
	c := joined(t)
	for sql, want := range map[string]string{
		"SELECT c AS x, a FROM t":                    "Project(Scan)",
		"SELECT c AS x, a FROM t ORDER BY x":         "Sort(Project(Scan))",
		"SELECT c AS x, a FROM t WHERE a > 1":        "Project(Filter(Scan))",
		"SELECT c AS x, a FROM t ORDER BY x LIMIT 1": "Limit(Sort(Project(Scan)))",
		"SELECT c AS x, a FROM t LIMIT 1":            "Limit(Project(Scan))",
	} {
		sel := selectOf(t, c, sql)
		// The key reads the slot of the column x of the result.
		for i := range sel.Order {
			sel.Order[i].Value = sel.Items[0].Stored(0)
		}
		sel.OrderByResult = true
		p := Build(sel).(*Select)
		if got := shape(p.Root); got != want || p.Root.Width() != 2 {
			t.Errorf("the nodes of %q are %s with the width %d, want %s with the width 2", sql, got, p.Root.Width(), want)
		}
	}
}

// The plan of a statement holds the plan of each of its subqueries, at the
// Index of the subquery. The reads of the statement are the scans of its
// nodes and of the nodes of its subqueries, in the order in which the
// tables appear in the text. A node that two nodes read gives its scans
// once.
func TestTheReadsOfAPlanAreInTheOrderOfTheText(t *testing.T) {
	c := joined(t)
	// The spaces put the table of each subquery at an offset of its own:
	// the table u of first is after the table of sel, and the table t of
	// second is after it.
	sel := selectOf(t, c, "SELECT * FROM t, unnest(ARRAY[t.a]) AS x")
	first := selectOf(t, c, "SELECT a FROM            u WHERE id = 1")
	second := selectOf(t, c, "SELECT c FROM                                     t WHERE a = 1 AND b = 'x'")
	sel.Subqueries = []*bind.BoundSubquery{{Meta: bind.SubqueryMeta{Index: 0}, Query: &second.Query}, {Meta: bind.SubqueryMeta{Index: 1}, Query: &first.Query}}
	p := Build(sel)
	if subs := Subqueries(p); len(subs) != 2 || shape(subs[0]) != "Project(Filter(Scan))" || subs[0].(*Project).Input.(*Filter).Input.(*Scan).Table.Name != "public.t" {
		t.Fatalf("the plan has the subqueries %v, want the plan of each at its Index", subs)
	}
	const (
		whole  = "TABLE public.t PRIMARY_KEY ()"
		inner1 = "TABLE public.u PRIMARY_KEY (id)"
		inner2 = "TABLE public.t PRIMARY_KEY (a, b)"
	)
	if got, want := readsOf(p), []string{whole, inner1, inner2}; !slices.Equal(got, want) {
		t.Errorf("the reads of the statement with its subqueries = %q, want %q", got, want)
	}
	// The table of an UPDATE and of a DELETE is before every other table,
	// and an INSERT scans no table itself.
	table := *sel.From[0].Source.(*bind.Table)
	for _, c := range []struct {
		s    bind.Statement
		want []string
	}{
		{&bind.Update{Table: table, Nested: sel.Nested}, []string{whole, inner1, inner2}},
		{&bind.Delete{Table: table, Nested: sel.Nested}, []string{whole, inner1, inner2}},
		{&bind.Insert{Table: table, Nested: sel.Nested}, []string{inner1, inner2}},
	} {
		p := Build(c.s)
		if got := readsOf(p); len(Subqueries(p)) != 2 || !slices.Equal(got, c.want) {
			t.Errorf("the plan of %T has %d subqueries and the reads %q, want 2 and %q", c.s, len(Subqueries(p)), got, c.want)
		}
	}
	scan := &Scan{Table: *sel.From[0].Source.(*bind.Table), At: 3}
	shared := &Select{Root: &Join{Items: []JoinItem{{Input: &Filter{Input: scan}}, {Input: &Limit{Input: scan}}}}}
	if got := Scans(shared); len(got) != 1 || got[0] != scan {
		t.Errorf("the scans of a plan whose two nodes read one scan = %v, want the scan once", got)
	}
}

// The node of an item of FROM comes from the function of the type of its
// source. A source with no function is a defect of the program, and stops
// it.
func TestAnItemOfFromWithNoFunctionForItsSourceStopsThePlan(t *testing.T) {
	sel := selectOf(t, joined(t), "SELECT * FROM t")
	sel.From[0].Source = nil
	defer func() {
		if recover() == nil {
			t.Error("the plan of an item with no source did not stop")
		}
	}()
	Build(sel)
}

// The scan of the top-level query of a SELECT is Unordered when nothing
// above it needs the order of the keys: the query has no ORDER BY, or sorts
// its rows. A sort under LIMIT whose keys can tie sorts the rows that tie by
// the primary key, so its scan is Unordered too. Its late columns are the columns of a type of
// variable size that only the items read, under a filter or LIMIT, which a
// Materialize reads.
func TestTheScanOfAQueryIsUnorderedWhenNothingNeedsItsOrder(t *testing.T) {
	c := joined(t)
	for _, q := range []struct {
		sql       string
		unordered bool
		late      []int
	}{
		{"SELECT a FROM t", true, nil},
		{"SELECT a, b FROM t", true, nil},
		{"SELECT a, b FROM t WHERE c = 1", true, []int{1}},
		{"SELECT a, b FROM t LIMIT 3", false, nil},
		{"SELECT a, b FROM t WHERE b = 'x'", true, nil},
		{"SELECT b FROM t ORDER BY c LIMIT 2", true, nil},
		{"SELECT b FROM t ORDER BY c, a LIMIT 2", true, nil},
		{"SELECT b FROM t ORDER BY c, b, a + 0 LIMIT 2", true, nil},
		{"SELECT b FROM t ORDER BY c, b, a LIMIT 2", true, nil},
		{"SELECT b FROM t ORDER BY b, a LIMIT 2", true, nil},
		{"SELECT b FROM t ORDER BY c", true, nil},
		{"SELECT c FROM t ORDER BY a", false, nil},
		{"SELECT a, count(*) AS n FROM t GROUP BY a", false, nil},
		{"SELECT x FROM u, unnest(ARRAY[u.a]) AS x", false, nil},
	} {
		p := Build(selectOf(t, c, q.sql))
		s := Scans(p)[0]
		if s.Unordered != q.unordered || !slices.Equal(s.Late, q.late) {
			t.Errorf("the scan of %q is Unordered %v with the late columns %v, want %v and %v", q.sql, s.Unordered, s.Late, q.unordered, q.late)
		}
	}
}
