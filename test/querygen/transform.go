package querygen

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Case is a generated query, and the forms whose rows the specification
// makes the same as its rows.
type Case struct {
	// Transformation names the rewrite that made the forms.
	Transformation string
	// Query is the text of the query.
	Query string
	// Features lists the structured AST features emitted inside Query.
	Features []string
	// Params holds the named parameters of type BOOL that the request of
	// Query sends, by their values. The request leaves out each other
	// parameter of Query. A form has no parameter.
	Params map[string]bool
	Forms  []Form
}

// Form is a form of the query of a case: statements whose rows, put
// together as Rows says, are the rows of the query.
type Form struct {
	Name       string
	Statements []string
	Rows       Rows
	// Wider is true when the form evaluates an expression on a row where
	// the query does not need it: the form can fail where the query does
	// not, because an error of an expression that a result does not need
	// need not occur.
	Wider bool
	// Narrower is true when the query evaluates an expression on a row
	// where the form does not need it: the form can give rows where the
	// query fails. Without it, the form evaluates each expression of the
	// query on the rows where the query evaluates it, and fails where the
	// query fails.
	Narrower bool
}

// Rows says how the rows of the statements of a form make the rows of the
// form. The zero value puts the rows of the statements one after another.
type Rows struct {
	// Dedup is the number of the first statements whose rows the form
	// gives once each: a row equal to a row before it is left out, as
	// DISTINCT and UNION leave it out. The rows of the later statements
	// follow as they are.
	Dedup int
	// Ordered is true when the rows of the query are in an order that its
	// ORDER BY decides: they are the first Limit rows of the one statement
	// of the form, in order.
	Ordered bool
	Limit   int
}

// transformations are the transformations, in the order in which Cases
// makes them. Each makes a query, and its forms.
var transformations = []struct {
	name string
	make func(*Gen) Case
}{
	{"where", (*Gen).where},
	{"optional", (*Gen).optional},
	{"in", (*Gen).in},
	{"with", (*Gen).with},
	{"union", (*Gen).union},
	{"limit", (*Gen).limit},
	{"aggregate", (*Gen).aggregate},
	{"group", (*Gen).group},
	{"distinct", (*Gen).distinct},
}

// Transformations returns the names of the transformations, in the order
// in which Cases makes them.
func Transformations() []string {
	names := make([]string, len(transformations))
	for i, tr := range transformations {
		names[i] = tr.name
	}
	return names
}

// Cases returns n cases of each transformation on the tables of the last
// Schema, in turns.
func (g *Gen) Cases(n int) []Case {
	var out []Case
	for range n {
		for _, tr := range transformations {
			c := tr.make(g)
			c.Transformation = tr.name
			out = append(out, c)
		}
	}
	return out
}

// partition returns the three conditions that split the rows by the value
// of the condition p: TRUE, FALSE, and NULL.
func partition(p string) []string {
	return []string{paren(p), "NOT " + paren(p), paren(p) + " IS NULL"}
}

// and returns the condition a AND b, or b when a is "".
func and(a, b string) string {
	if a == "" {
		return b
	}
	return paren(a) + " AND " + paren(b)
}

// split returns the forms of the query q, whose one SELECT becomes the
// SELECTs parts: one statement that joins them with UNION ALL, and one
// statement for each. The forms evaluate the condition that splits the
// rows, which the query does not.
func split(q *query, parts []*selectCore) []Form {
	all := &query{with: q.with, parts: parts, all: []bool{true, true}}
	each := make([]string, len(parts))
	for i, p := range parts {
		each[i] = (&query{with: q.with, parts: []*selectCore{p}}).String()
	}
	return []Form{
		{Name: "UNION ALL of the parts", Statements: []string{all.String()}, Wider: true},
		{Name: "each part", Statements: each, Wider: true},
	}
}

// where returns a query, and the forms that split its rows by a condition
// p: the rows of WHERE p, of WHERE NOT p, and of WHERE p IS NULL, each with
// the WHERE of the query before it.
func (g *Gen) where() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	s := q.parts[0]
	g.inWith = true
	p := g.pred(s.sc, 2)
	g.inWith = false
	var parts []*selectCore
	for _, c := range partition(p) {
		part := s.clone()
		part.where = and(s.where, c)
		parts = append(parts, part)
	}
	return Case{Query: q.String(), Forms: split(q, parts), Features: q.featureList()}
}

// optional returns a query whose WHERE has the term OPTIONAL (p OR $off),
// and its form without OPTIONAL: the request of the query leaves out $off,
// and the form has no term of p; or it sends FALSE, and the form has the
// term p; or it sends TRUE, and the form has no term of p. A query whose
// request leaves out the term does not evaluate p, as the form does not.
func (g *Gen) optional() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	s := q.parts[0]
	g.inWith = true
	p := g.pred(s.sc, 2)
	g.inWith = false
	form := s.clone()
	term := "OPTIONAL (" + paren(p) + " OR $off)"
	if s.where == "" {
		s.where = term
	} else {
		s.where = paren(s.where) + " AND " + term
	}
	c := Case{Query: q.String(), Features: q.featureList()}
	f := Form{Name: "without the term"}
	switch g.r.IntN(3) {
	case 0:
	case 1:
		c.Params = map[string]bool{"off": false}
		form.where = and(form.where, p)
		f = Form{Name: "with the term p", Wider: true, Narrower: true}
	default:
		c.Params = map[string]bool{"off": true}
		f.Narrower = true
	}
	f.Statements = []string{(&query{with: q.with, parts: []*selectCore{form}}).String()}
	c.Forms = []Form{f}
	return c
}

// in returns a query whose WHERE has x IN (S) in its outermost AND, and
// its form with EXISTS (S') in its place, where S' is S with the condition
// that its column equals x: a row passes the WHERE of the query when a row
// of S is equal to x, and the subquery S reads the rows of the query at
// times. The query evaluates the column of S on the rows of S that the
// form leaves out, and the form evaluates x on each row of S.
func (g *Gen) in() Case {
	q := g.top(shape{items: [2]int{1, 2}})
	s := q.parts[0]
	// Every table has a key of INT64.
	t := g.one2(g.exprType(s.sc), int64Type)
	var x string
	xFeats := g.captureFeatures(func() {
		x = paren(g.operand(s.sc, t, 1))
	})
	sub := g.core(s.sc, shape{items: [2]int{1, 2}, types: []*typ{t}})
	// Fewer conditions, so that more rows pass.
	if g.r.IntN(2) == 0 {
		s.where = ""
		s.whereFeats = nil
	}
	if g.r.IntN(2) == 0 {
		sub.where = ""
		sub.whereFeats = nil
	}
	// A column of S, most often, so that rows of S are equal to x.
	var same []ref
	for _, c := range sub.sc.cols {
		if c.t.base() == t.base() {
			same = append(same, c)
		}
	}
	if len(same) > 0 && g.r.IntN(4) > 0 {
		chosen := pick(g, same)
		sub.items[0].text = chosen.text
		if chosen.t.nominal != "" {
			sub.itemFeats[0] = map[string]bool{"query_nominal_type": true}
		} else {
			sub.itemFeats[0] = nil
		}
	}
	if s.whereFeats == nil {
		s.whereFeats = map[string]bool{}
	}
	maps.Copy(s.whereFeats, xFeats)
	sub.collectFeatures(s.whereFeats)
	ex := sub.clone()
	ex.where = and(sub.where, paren(sub.items[0].text)+" = "+x)
	form := s.clone()
	s.where = and(s.where, x+" IN ("+sub.String()+")")
	form.where = and(form.where, "EXISTS ("+ex.String()+")")
	f := &query{with: q.with, parts: []*selectCore{form}}
	return Case{Query: q.String(), Forms: []Form{{Name: "EXISTS", Statements: []string{f.String()}, Wider: true, Narrower: true}}, Features: q.featureList()}
}

// tableItem finds the name of a table that a FROM item reads, and its
// alias after it, in the text of a query: the generated names of the
// tables, the queries of WITH, and the aliases differ, and no constant has
// the text.
var tableItem = regexp.MustCompile(`\bt([0-9]+) AS `)

// with returns a query, and its forms with WITH: the query as a query
// of WITH; each table that it reads as a query of WITH that reads the
// whole table; and each subquery that reads no outer row as a query of
// WITH, which the subquery reads whole. A query of WITH runs where an item
// of FROM names it, as the subquery runs where the query evaluates it.
func (g *Gen) with() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	c := Case{Query: q.String(), Features: q.featureList()}
	whole := append(slices.Clone(q.with), &withQuery{name: "z", text: q.body()})
	c.Forms = append(c.Forms, Form{Name: "the query in WITH", Statements: []string{withText(whole) + "SELECT * FROM z"}})

	// The range of a table does not narrow the read of a query of WITH, so
	// the form evaluates the conditions on the rows that the range leaves
	// out.
	// A CTE does not carry a base table's LINK definitions, so wrap tables in
	// WITH only when the query does not traverse any LINK path or projection.
	if !g.hasLink {
		tables := map[string]bool{}
		for _, m := range tableItem.FindAllStringSubmatch(c.Query, -1) {
			tables[m[1]] = true
		}
		var ws []*withQuery
		for _, n := range slices.Sorted(maps.Keys(tables)) {
			ws = append(ws, &withQuery{name: "v" + n, text: "SELECT * FROM t" + n})
		}
		for _, w := range q.with {
			ws = append(ws, &withQuery{name: w.name, text: tableItem.ReplaceAllString(w.text, "v$1 AS ")})
		}
		c.Forms = append(c.Forms, Form{Name: "each table in WITH", Statements: []string{withText(ws) + tableItem.ReplaceAllString(q.body(), "v$1 AS ")}, Wider: true})
	}

	// The longest subqueries first: a subquery in a subquery that moved to
	// WITH moves to a query of WITH before it.
	lifts := slices.Clone(g.lifts)
	slices.SortStableFunc(lifts, func(a, b string) int { return len(b) - len(a) })
	body := q.body()
	var lifted []*withQuery
	for _, s := range lifts {
		name := "x" + strconv.Itoa(len(lifted))
		from, to := paren(s), "(SELECT * FROM "+name+")"
		found := strings.Contains(body, from)
		body = strings.ReplaceAll(body, from, to)
		for _, w := range lifted {
			found = found || strings.Contains(w.text, from)
			w.text = strings.ReplaceAll(w.text, from, to)
		}
		if found {
			lifted = append([]*withQuery{{name: name, text: s}}, lifted...)
		}
	}
	if len(lifted) > 0 {
		c.Forms = append(c.Forms, Form{Name: "each subquery without an outer row in WITH", Statements: []string{withText(append(slices.Clone(q.with), lifted...)) + body}})
	}
	return c
}

// union returns a query of two or three SELECTs that UNION joins, with or
// without ALL, and its forms: each SELECT alone, whose rows the test puts
// together; the SELECTs with UNION ALL, whose rows the test gives once each,
// when the last UNION has no ALL; and the SELECTs in the other order, when
// the order does not change which rows are left out.
func (g *Gen) union() Case {
	q := &query{with: g.start()}
	first := g.core(nil, shape{items: [2]int{1, 3}})
	q.parts = []*selectCore{first}
	for range 1 + g.r.IntN(2) {
		q.parts = append(q.parts, g.core(nil, shape{items: [2]int{1, 3}, types: first.types()}))
		q.all = append(q.all, g.r.IntN(2) == 0)
	}
	dedup := 0
	for i, all := range q.all {
		if !all {
			dedup = i + 2
		}
	}
	c := Case{Query: q.String(), Features: q.featureList()}
	each := make([]string, len(q.parts))
	for i, p := range q.parts {
		each[i] = (&query{with: q.with, parts: []*selectCore{p}}).String()
	}
	c.Forms = append(c.Forms, Form{Name: "each SELECT", Statements: each, Rows: Rows{Dedup: dedup}})
	if dedup == len(q.parts) {
		all := &query{with: q.with, parts: q.parts, all: make([]bool, len(q.all))}
		for i := range all.all {
			all.all[i] = true
		}
		c.Forms = append(c.Forms, Form{Name: "UNION ALL, once each", Statements: []string{all.String()}, Rows: Rows{Dedup: 1}})
	}
	if dedup == 0 || dedup == len(q.parts) {
		rev := &query{with: q.with, parts: slices.Clone(q.parts), all: slices.Clone(q.all)}
		slices.Reverse(rev.parts)
		c.Forms = append(c.Forms, Form{Name: "the SELECTs in the other order", Statements: []string{rev.String()}})
	}
	return c
}

// limit returns a query with ORDER BY and LIMIT, whose order is that of the
// keys of its tables, and its form without LIMIT, whose rows the test cuts.
// The form evaluates the items of the rows that LIMIT leaves out.
func (g *Gen) limit() Case {
	q := g.top(shape{items: [2]int{1, 3}, tables: true})
	s := q.parts[0]
	s.orderBy = g.keyOrder(s)
	full := q.String()
	n := 1 + g.r.IntN(4)
	if g.r.IntN(8) == 0 {
		n = 0
	}
	s.limit = strconv.Itoa(n)
	return Case{Query: q.String(), Forms: []Form{{Name: "without LIMIT", Statements: []string{full}, Rows: Rows{Ordered: true, Limit: n}, Wider: true}}, Features: q.featureList()}
}
