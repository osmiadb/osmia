package querygen

import (
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// aggregateItem returns the item of a grouped SELECT of sc with the alias
// alias: a call of an aggregate function whose value over the rows is the
// value of another function over its values on the parts of a split of the
// rows. It returns the call that combines those values, which reads the
// column alias of the parts. count combines with sum, and COALESCE makes the
// sum of no counts 0 and gives it the type of count. sum takes the exact
// types alone: the sum of FLOAT64 depends on the order of its values.
func (g *Gen) aggregateItem(sc *scope, alias string) (it item, combine string) {
	for {
		t := g.exprType(sc)
		switch n := g.r.IntN(5); {
		case n == 0:
			return item{text: "count(*)", alias: alias, t: int64Type}, "coalesce(sum(" + alias + "), 0)"
		case n == 1:
			return item{text: "count(" + g.expr(sc, t, 2) + ")", alias: alias, t: int64Type}, "coalesce(sum(" + alias + "), 0)"
		case n == 2 && t.nominal == "" && (t.kind == sqltypes.Int64 || t.kind == sqltypes.Uint64 || t.kind == sqltypes.Decimal):
			return item{text: "sum(" + g.expr(sc, t, 2) + ")", alias: alias, t: nullable(t)}, "sum(" + alias + ")"
		case n > 2 && t.ordered():
			f := g.one("min", "max")
			return item{text: f + "(" + g.expr(sc, t, 2) + ")", alias: alias, t: nullable(t)}, f + "(" + alias + ")"
		}
	}
}

// groupKey returns a key of GROUP BY of sc: an expression that is no integer
// literal, which GROUP BY takes as the position of an item.
func (g *Gen) groupKey(sc *scope) string {
	for {
		k := g.operand(sc, g.exprType(sc), 1)
		if _, err := strconv.Atoi(k); err != nil {
			return k
		}
	}
}

// grouped makes the SELECT s grouped: its items become the keys keys, and
// one to three calls of aggregate functions that compose. It returns the
// call that combines each item over the parts of a split of the rows: the
// key itself for a key.
func (g *Gen) grouped(s *selectCore, keys []string, keyFeats []map[string]bool) []string {
	s.groupBy = keys
	s.items = nil
	s.itemFeats = nil
	var combine []string
	for i, k := range keys {
		alias := "c" + strconv.Itoa(i)
		s.items = append(s.items, item{text: k, alias: alias})
		s.itemFeats = append(s.itemFeats, keyFeats[i])
		combine = append(combine, alias)
	}
	for range 1 + g.r.IntN(3) {
		var it item
		var c string
		itFeats := g.captureFeatures(func() {
			it, c = g.aggregateItem(s.sc, "c"+strconv.Itoa(len(s.items)))
		})
		s.items = append(s.items, it)
		s.itemFeats = append(s.itemFeats, itFeats)
		combine = append(combine, c)
	}
	return combine
}

// combined returns the form of the grouped query q, whose one SELECT is s,
// that splits its rows by the condition p: s over the rows of WHERE p, of
// WHERE NOT p, and of WHERE p IS NULL, each with the WHERE of s before it,
// with UNION ALL in the query of WITH z, and a SELECT of z that groups its
// rows again by the keys of s and combines the aggregates by combine. The
// form evaluates p, which the query does not.
func combined(q *query, s *selectCore, combine []string, p string) Form {
	var parts []*selectCore
	for _, c := range partition(p) {
		part := s.clone()
		part.where = and(s.where, c)
		parts = append(parts, part)
	}
	split := &query{parts: parts, all: []bool{true, true}}
	ws := append(slices.Clone(q.with), &withQuery{name: "z", text: split.body()})
	items := make([]string, len(combine))
	for i, c := range combine {
		items[i] = c + " AS " + s.items[i].alias
	}
	text := withText(ws) + "SELECT " + strings.Join(items, ", ") + " FROM z"
	if len(s.groupBy) > 0 {
		text += " GROUP BY " + strings.Join(combine[:len(s.groupBy)], ", ")
	}
	return Form{Name: "the parts in WITH, combined", Statements: []string{text}, Wider: true}
}

// aggregate returns a query whose items are calls of aggregate functions
// that compose, without GROUP BY, and its form that splits the rows by a
// condition p and combines the values of the parts: count by sum, sum by
// sum, min by min, and max by max.
func (g *Gen) aggregate() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	s := q.parts[0]
	combine := g.grouped(s, nil, nil)
	g.inWith = true
	p := g.pred(s.sc, 2)
	g.inWith = false
	return Case{Query: q.String(), Forms: []Form{combined(q, s, combine, p)}, Features: q.featureList()}
}

// group returns a query with GROUP BY of one or two keys, whose items are
// the keys and calls of aggregate functions that compose, and its form that
// splits the rows by a condition p and combines the values of the parts in
// each group.
func (g *Gen) group() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	s := q.parts[0]
	var keys []string
	var keyFeats []map[string]bool
	addKey := func() {
		var k string
		f := g.captureFeatures(func() {
			k = g.groupKey(s.sc)
		})
		keys = append(keys, k)
		keyFeats = append(keyFeats, f)
	}
	addKey()
	if g.r.IntN(2) == 0 {
		addKey()
	}
	combine := g.grouped(s, keys, keyFeats)
	g.inWith = true
	p := g.pred(s.sc, 2)
	g.inWith = false
	return Case{Query: q.String(), Forms: []Form{combined(q, s, combine, p)}, Features: q.featureList()}
}

// distinct returns a query with DISTINCT, and its forms: the query without
// DISTINCT, whose rows the test gives once each, and the query with GROUP
// BY its items, when no item is an integer literal.
func (g *Gen) distinct() Case {
	q := g.top(shape{items: [2]int{1, 3}})
	s := q.parts[0]
	c := Case{Forms: []Form{{Name: "without DISTINCT, once each", Statements: []string{q.String()}, Rows: Rows{Dedup: 1}}}, Features: q.featureList()}
	var keys []string
	for _, it := range s.items {
		if _, err := strconv.Atoi(it.text); err == nil {
			keys = nil
			break
		}
		keys = append(keys, it.text)
	}
	if keys != nil {
		s.groupBy = keys
		c.Forms = append(c.Forms, Form{Name: "GROUP BY the items", Statements: []string{q.String()}})
		s.groupBy = nil
	}
	s.distinct = true
	c.Query = q.String()
	return c
}
