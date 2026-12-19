package querygen

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

// maxLevel is the deepest level of a subquery. The outermost query is at
// the level 0.
const maxLevel = 2

// scope is what the expressions of a clause read: the columns of the FROM
// items of a query level, their link bindings, and the scopes of the levels
// around it.
type scope struct {
	outer *scope
	level int
	cols  []ref
	links []linkBinding
	pks   []pkBinding
}

// linkBinding describes one declared LINK reachable from a FROM alias in scope.
type linkBinding struct {
	path   string
	target *table
	null   bool
}

// pkBinding describes the primary key columns of one table FROM item in scope.
type pkBinding struct {
	alias string
	cols  []string
}

// linkPathKind classifies the shape of a LINK path ref.
type linkPathKind uint8

const (
	linkPathNone linkPathKind = iota
	linkPathSingle
	linkPathComposite
	linkPathMultiHop
)

// ref is a column that an expression reads: its text, its type, and its LINK
// path classification.
type ref struct {
	text     string
	t        *typ
	isLink   bool
	linkKind linkPathKind
}

// fromItem is an item of FROM. The second item is unnest after a comma,
// whose argument reads the first.
type fromItem struct {
	// source is the name of a table, the name of a query of WITH, or a call
	// of unnest.
	source, alias string
	// table is true for a table of the schema.
	table bool
	// tb is the backing schema table when table is true.
	tb *table
	// cols are the columns of the item.
	cols []ref
}

// item is an item of SELECT: an expression of the type t, named alias.
type item struct {
	text, alias string
	t           *typ
}

// selectCore is a SELECT without WITH and UNION.
type selectCore struct {
	// distinct is true for SELECT DISTINCT.
	distinct bool
	items    []item
	from     []fromItem
	where    string
	// groupBy holds the keys of GROUP BY.
	groupBy []string
	orderBy []string
	limit   string
	// sc is the scope of the WHERE and the items.
	sc *scope
	// Per-clause structured AST features kept with each clause so discarding
	// or replacing a clause drops its features cleanly.
	fromFeats  map[string]bool
	whereFeats map[string]bool
	itemFeats  []map[string]bool
}

// collectFeatures copies all kept clause features of s into dst.
func (s *selectCore) collectFeatures(dst map[string]bool) {
	maps.Copy(dst, s.fromFeats)
	maps.Copy(dst, s.whereFeats)
	for _, f := range s.itemFeats {
		maps.Copy(dst, f)
	}
}

// String returns the text of s.
func (s *selectCore) String() string {
	var b strings.Builder
	b.WriteString("SELECT ")
	if s.distinct {
		b.WriteString("DISTINCT ")
	}
	for i, it := range s.items {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(it.text + " AS " + it.alias)
	}
	b.WriteString(" FROM ")
	for i, f := range s.from {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(f.source + " AS " + f.alias)
	}
	if s.where != "" {
		b.WriteString(" WHERE " + s.where)
	}
	if len(s.groupBy) > 0 {
		b.WriteString(" GROUP BY " + strings.Join(s.groupBy, ", "))
	}
	if len(s.orderBy) > 0 {
		b.WriteString(" ORDER BY " + strings.Join(s.orderBy, ", "))
	}
	if s.limit != "" {
		b.WriteString(" LIMIT " + s.limit)
	}
	return b.String()
}

// types returns the types of the items of s.
func (s *selectCore) types() []*typ {
	ts := make([]*typ, len(s.items))
	for i, it := range s.items {
		ts[i] = it.t
	}
	return ts
}

// tablesOnly reports whether each FROM item of s is a table.
func (s *selectCore) tablesOnly() bool {
	for _, f := range s.from {
		if !f.table {
			return false
		}
	}
	return true
}

// clone returns a copy of s whose FROM items change without changing s.
func (s *selectCore) clone() *selectCore {
	c := *s
	c.from = append([]fromItem(nil), s.from...)
	return &c
}

// withQuery is a query of WITH: its name, its text, and the types of its
// columns, c0, c1, and so on.
type withQuery struct {
	name, text string
	types      []*typ
}

// query is a query: its queries of WITH, and the SELECT parts that UNION
// joins.
type query struct {
	with  []*withQuery
	parts []*selectCore
	// all[i] is true when the UNION before parts[i+1] has ALL.
	all []bool
}

// String returns the text of q.
func (q *query) String() string {
	return withText(q.with) + q.body()
}

// featureList returns the sorted structured AST features across all kept
// clauses of q's SELECT parts.
func (q *query) featureList() []string {
	feats := map[string]bool{}
	for _, p := range q.parts {
		p.collectFeatures(feats)
	}
	return slices.Sorted(maps.Keys(feats))
}

// body returns the text of q without its WITH.
func (q *query) body() string {
	var b strings.Builder
	for i, p := range q.parts {
		if i > 0 {
			b.WriteString(" UNION ")
			if q.all[i-1] {
				b.WriteString("ALL ")
			}
		}
		b.WriteString(p.String())
	}
	return b.String()
}

// withText returns the WITH of the queries ws, with a space after it, or ""
// when ws is empty.
func withText(ws []*withQuery) string {
	if len(ws) == 0 {
		return ""
	}
	defs := make([]string, len(ws))
	for i, w := range ws {
		defs[i] = w.name + " AS (" + w.text + ")"
	}
	return "WITH " + strings.Join(defs, ", ") + " "
}

// shape is what a generated SELECT must be.
type shape struct {
	// items are the number of the FROM items, from the first to the last.
	// A SELECT has at most two: the second is unnest after a comma, so a
	// SELECT of tables alone has one.
	items [2]int
	// tables is true when each FROM item is a table of the schema.
	tables bool
	// types are the types of the items of SELECT, or nil for items of
	// random types.
	types []*typ
	// one is true when the SELECT returns at most one row: it reads tables
	// only, and has LIMIT 1 after an order by their keys.
	one bool
	// limit is true when the SELECT can have LIMIT after an order by the
	// keys of its tables.
	limit bool
}

// alias returns a new alias for a FROM item, with the prefix p.
func (g *Gen) alias(p string) string {
	g.names++
	return p + strconv.Itoa(g.names-1)
}

// core returns a SELECT of the shape sh at the level below outer, or at
// the level 0 when outer is nil.
func (g *Gen) core(outer *scope, sh shape) *selectCore {
	prevWhere := g.inWhere
	g.inWhere = false
	defer func() { g.inWhere = prevWhere }()

	sc := &scope{outer: outer}
	if outer != nil {
		sc.level = outer.level + 1
	}
	s := &selectCore{sc: sc}
	n := sh.items[0] + g.r.IntN(sh.items[1]-sh.items[0]+1)
	if n > 2 {
		n = 2
	}
	if sh.tables || sh.one {
		n = 1
	}
	// A query of WITH runs again where an item names it, and a subquery
	// that reads an outer row runs again for each row: an item of WITH is
	// in the outermost level, or alone in a subquery of the level 1, so that
	// the work of a query stays small.
	with := !sh.tables && !sh.one && (sc.level == 0 || sc.level == 1 && n == 1)
	s.fromFeats = g.captureFeatures(func() {
		for i := range n {
			s.from = append(s.from, g.fromItem(sc, i, sh.tables || sh.one, with))
		}
	})
	if outer != nil && g.r.IntN(3) > 0 || outer == nil && g.r.IntN(2) == 0 {
		s.whereFeats = g.captureFeatures(func() {
			g.inWhere = outer == nil
			s.where = g.pred(sc, 2)
			// A condition on a key narrows the range of a read.
			if k, ok := g.keyCond(sc); ok && g.r.IntN(2) == 0 {
				s.where = and(k, s.where)
			}
			g.inWhere = false
		})
	}
	types := sh.types
	if types == nil {
		for range 1 + g.r.IntN(3) {
			types = append(types, g.exprType(sc))
		}
	}
	for i, t := range types {
		itFeats := g.captureFeatures(func() {
			if sh.types == nil && i == 0 && len(sc.links) > 0 && g.r.IntN(3) == 0 {
				if proj, pt, ok := g.linkProjection(sc); ok {
					s.items = append(s.items, item{text: proj, alias: "c" + strconv.Itoa(i), t: pt})
					return
				}
			}
			if sh.types == nil && i == 0 && g.r.IntN(5) == 0 {
				if proj, pt, ok := g.structProjection(sc); ok {
					s.items = append(s.items, item{text: proj, alias: "c" + strconv.Itoa(i), t: pt})
					return
				}
			}
			s.items = append(s.items, item{text: g.expr(sc, t, 2), alias: "c" + strconv.Itoa(i), t: t})
		})
		s.itemFeats = append(s.itemFeats, itFeats)
	}
	switch {
	case sh.one:
		s.orderBy = g.keyOrder(s)
		s.limit = "1"
	case sh.limit && g.r.IntN(3) == 0 && s.tablesOnly():
		s.orderBy = g.keyOrder(s)
		s.limit = strconv.Itoa(g.r.IntN(4))
	}
	return s
}

// linkProjection returns a LINK multi-field projection x.(...) in sc and its
// exact Struct type: PK-only, multi-field with alias, or nested sub.(...).
func (g *Gen) linkProjection(sc *scope) (string, *typ, bool) {
	if len(sc.links) == 0 {
		return "", nil, false
	}
	lb := pick(g, sc.links)
	g.hasLink = true
	// Collect scalar target columns safe for JSON/Struct literals if reused in UNION.
	var scalarCols []column
	for _, c := range lb.target.cols {
		if c.t.kind != sqltypes.Map && c.t.kind != sqltypes.Array && c.t.kind != sqltypes.Struct && c.t.kind != sqltypes.Json {
			scalarCols = append(scalarCols, c)
		}
	}
	var parts []string
	var fields []field
	// Choice 0: PK-only projection (exercises PK shortcut & partial-NULL short-circuit).
	// Choice 1: multi-field with alias.
	// Choice 2: nested multi-field projection sub.(c, d) when target has a LINK.
	choice := g.r.IntN(3)
	if choice == 2 && len(lb.target.links) == 0 {
		choice = 1
	}
	switch choice {
	case 0:
		g.mark("link_proj_pk_only")
		for _, pk := range lb.target.pk {
			parts = append(parts, pk)
			fields = append(fields, field{name: pk, t: int64Type})
		}
	case 1:
		parts = append(parts, lb.target.pk[0])
		fields = append(fields, field{name: lb.target.pk[0], t: int64Type})
		if len(scalarCols) > 0 {
			g.mark("link_proj_alias")
			c := pick(g, scalarCols)
			parts = append(parts, c.name+" AS f1")
			fields = append(fields, field{name: "f1", t: c.t})
		}
	case 2:
		g.mark("link_proj_nested")
		parts = append(parts, lb.target.pk[0])
		fields = append(fields, field{name: lb.target.pk[0], t: int64Type})
		if len(scalarCols) > 0 {
			g.mark("link_proj_alias")
			c := pick(g, scalarCols)
			parts = append(parts, c.name+" AS f1")
			fields = append(fields, field{name: "f1", t: c.t})
		}
		sub := lb.target.links[0]
		var subParts []string
		var subFields []field
		subParts = append(subParts, sub.target.pk[0])
		subFields = append(subFields, field{name: sub.target.pk[0], t: int64Type})
		var subScalars []column
		for _, c := range sub.target.cols {
			if c.t.kind != sqltypes.Map && c.t.kind != sqltypes.Array && c.t.kind != sqltypes.Struct && c.t.kind != sqltypes.Json {
				subScalars = append(subScalars, c)
			}
		}
		if len(subScalars) > 0 {
			sc0 := pick(g, subScalars)
			subParts = append(subParts, sc0.name+" AS s1")
			subFields = append(subFields, field{name: "s1", t: sc0.t})
		}
		parts = append(parts, sub.name+".("+strings.Join(subParts, ", ")+")")
		subTyp := &typ{kind: sqltypes.Struct, fields: subFields, null: sub.nullable()}
		fields = append(fields, field{name: sub.name, t: subTyp})
	}
	st := &typ{kind: sqltypes.Struct, fields: fields, null: lb.null}
	return lb.path + ".(" + strings.Join(parts, ", ") + ")", st, true
}

// structProjection returns a Struct multi-field projection x.(a, b AS bb) on a
// Struct column in sc (including Nullable(Struct) short-circuit cases).
func (g *Gen) structProjection(sc *scope) (string, *typ, bool) {
	var structs []ref
	for _, r := range sc.cols {
		if r.t.kind == sqltypes.Struct && len(r.t.fields) >= 2 && !r.isLink {
			structs = append(structs, r)
		}
	}
	if len(structs) == 0 {
		return "", nil, false
	}
	r := pick(g, structs)
	g.mark("struct_proj")
	f0, f1 := r.t.fields[0], r.t.fields[1]
	st := &typ{
		kind: sqltypes.Struct,
		null: r.t.null,
		fields: []field{
			{name: f0.name, t: f0.t},
			{name: "bb", t: f1.t},
		},
	}
	return r.text + ".(" + f0.name + ", " + f1.name + " AS bb)", st, true
}

// keyOrder returns an ORDER BY of the keys of the tables of s, which reads
// only tables: no two rows of s have the same keys.
func (g *Gen) keyOrder(s *selectCore) []string {
	var keys []string
	for _, f := range s.from {
		pks := []string{"id"}
		if f.tb != nil {
			pks = f.tb.pk
		}
		for _, pk := range pks {
			k := f.alias + "." + pk
			if g.r.IntN(3) == 0 {
				k += " DESC"
			}
			if g.r.IntN(4) == 0 {
				k += g.one(" NULLS FIRST", " NULLS LAST")
			}
			keys = append(keys, k)
		}
	}
	return keys
}

// fromItem returns the FROM item i of the level of sc, and adds its
// columns to sc. The second item is unnest after a comma, whose argument
// reads the first item and has no subquery. When tables is true, the item
// is a table. It names a query of WITH only when with is true.
func (g *Gen) fromItem(sc *scope, i int, tables, with bool) fromItem {
	var f fromItem
	switch n := g.r.IntN(10); {
	case i > 0:
		arr := g.one2(int64sType, stringsType, nomInt64sType, nomStringsType)
		g.noSub = true
		f = fromItem{source: g.unnest(sc, arr), alias: g.alias("u")}
		g.noSub = false
		f.cols = []ref{{text: f.alias, t: arr.elem}}
	case tables || n < 6 || n < 8 && (len(g.withs) == 0 || !with):
		tb := pick(g, g.s.tables)
		f = fromItem{source: tb.name, alias: g.alias("a"), table: true, tb: tb}
		sc.pks = append(sc.pks, pkBinding{alias: f.alias, cols: tb.pk})
		for _, pk := range tb.pk {
			f.cols = append(f.cols, ref{text: f.alias + "." + pk, t: int64Type})
		}
		for _, c := range tb.cols {
			f.cols = append(f.cols, ref{text: f.alias + "." + c.name, t: c.t})
		}
		for _, c := range tb.extra {
			f.cols = append(f.cols, ref{text: f.alias + "." + c.name, t: c.t})
		}
		addLinkPaths := func(prefix string, target *table, null bool, lk linkPathKind) {
			pkTyp := int64Type
			if null {
				pkTyp = nullable(int64Type)
			}
			for _, pk := range target.pk {
				f.cols = append(f.cols, ref{text: prefix + "." + pk, t: pkTyp, isLink: true, linkKind: lk})
			}
			for _, c := range target.cols {
				t := c.t
				if null {
					t = nullable(t)
				}
				f.cols = append(f.cols, ref{text: prefix + "." + c.name, t: t, isLink: true, linkKind: lk})
			}
		}
		for _, l := range tb.links {
			p := f.alias + "." + l.name
			sc.links = append(sc.links, linkBinding{path: p, target: l.target, null: l.nullable()})
			lk := linkPathSingle
			if len(l.cols) >= 2 {
				lk = linkPathComposite
			}
			addLinkPaths(p, l.target, l.nullable(), lk)
			// Also add 2-hop link paths (e.g. t2.ml.p.*).
			for _, l2 := range l.target.links {
				addLinkPaths(p+"."+l2.name, l2.target, l.nullable() || l2.nullable(), linkPathMultiHop)
			}
		}
	case n < 8:
		w := pick(g, g.withs)
		f = fromItem{source: w.name, alias: g.alias("a")}
		for j, t := range w.types {
			f.cols = append(f.cols, ref{text: f.alias + ".c" + strconv.Itoa(j), t: t})
		}
	default:
		arr := g.one2(int64sType, stringsType, nomInt64sType, nomStringsType)
		f = fromItem{source: g.unnest(sc, arr), alias: g.alias("u")}
		f.cols = []ref{{text: f.alias, t: arr.elem}}
	}
	sc.cols = append(sc.cols, f.cols...)
	return f
}

// unnest returns unnest of an Array of the type arr in sc. unnest takes no
// Nullable Array, and an Array expression can be NULL, so the argument is
// COALESCE of the expression and an Array value, which is not NULL.
func (g *Gen) unnest(sc *scope, arr *typ) string {
	return "unnest(COALESCE(" + g.expr(sc, arr, 1) + ", " + g.value(arr) + "))"
}

// subquery returns a SELECT of the shape sh in sc. When lifting, it
// records the SELECT if it reads no column of a level around it.
func (g *Gen) subquery(sc *scope, sh shape) string {
	prevWhere := g.inWhere
	g.inWhere = false
	defer func() { g.inWhere = prevWhere }()

	saved, level := g.lowest, sc.level+1
	g.lowest = level
	sh.items = [2]int{1, maxLevel - sc.level}
	first := g.core(sc, sh)
	g.mergeSelectCore(first)
	s := first.String()
	if !sh.one && first.limit == "" && g.r.IntN(5) == 0 {
		second := g.core(sc, shape{items: sh.items, types: first.types()})
		g.mergeSelectCore(second)
		s += " UNION " + g.one("", "ALL ") + second.String()
	}
	if g.lowest >= level && g.lifting {
		g.lifts = append(g.lifts, s)
	}
	g.lowest = min(saved, g.lowest)
	return s
}

// withQueries returns zero to two queries of WITH, each of which can read
// the queries before it.
func (g *Gen) withQueries() []*withQuery {
	var ws []*withQuery
	for i := range g.r.IntN(3) {
		if g.r.IntN(2) == 0 {
			break
		}
		g.withs = ws
		s := g.core(nil, shape{items: [2]int{1, 1}, limit: true})
		ws = append(ws, &withQuery{name: "w" + strconv.Itoa(i), text: s.String(), types: s.types()})
	}
	g.withs = ws
	return ws
}

// start begins a new query: its aliases, its queries of WITH, and its
// subqueries to lift.
func (g *Gen) start() []*withQuery {
	g.names, g.lifts, g.withs, g.hasLink = 0, nil, nil, false
	g.features = map[string]bool{}
	g.inWhere = false
	g.inWith = true
	ws := g.withQueries()
	g.inWith = false
	return ws
}

// top returns a query of one SELECT of the shape sh, with queries of WITH
// at times. It records the subqueries of the SELECT to lift.
func (g *Gen) top(sh shape) *query {
	q := &query{with: g.start()}
	g.lifting = true
	q.parts = []*selectCore{g.core(nil, sh)}
	g.lifting = false
	return q
}

// SwitchCase is a SELECT with ORDER BY SWITCH $sort on one of the twin
// tables of SwitchTables, with the reference query of each branch.
type SwitchCase struct {
	// Indexed reads the table with indexes, and Plain the table without.
	Indexed, Plain string
	// Labels holds the labels of the branches, in the order of the text,
	// and Default the label of DEFAULT, or "" when the switch has none.
	Labels  []string
	Default string
	// Refs holds, by label, a query of the table without indexes that gives
	// the rows of the branch in their whole order: the order of the branch
	// with the primary key after it, in the direction of its last item.
	Refs map[string]string
}

// SwitchTables returns the twin tables of SwitchCase: sw_indexed, with an
// index on a and on b, and sw_plain, without index. Each has the columns id
// (the primary key), a Nullable(INT64), b STRING, and c Nullable(INT64).
func SwitchTables() []string {
	const cols = "id INT64, a Nullable(INT64), b STRING, c Nullable(INT64), PRIMARY KEY (id)"
	return []string{
		"CREATE TABLE sw_indexed (" + cols + ", INDEX (a), INDEX (b))",
		"CREATE TABLE sw_plain (" + cols + ")",
	}
}

// SwitchRows returns the statements that insert n rows with the ids from
// first into each of the tables of SwitchTables. The values come from small
// ranges, with NULL, so the orders have ties.
func SwitchRows(r *rand.Rand, first, n int) []string {
	var rows []string
	nullable := func() string {
		if r.IntN(4) == 0 {
			return "NULL"
		}
		return strconv.Itoa(r.IntN(4))
	}
	for i := range n {
		rows = append(rows, fmt.Sprintf("(%d, %s, '%c', %s)", first+i, nullable(), 'p'+rune(r.IntN(3)), nullable()))
	}
	values := strings.Join(rows, ", ")
	return []string{
		"INSERT INTO sw_indexed (id, a, b, c) VALUES " + values,
		"INSERT INTO sw_plain (id, a, b, c) VALUES " + values,
	}
}

// NewSwitchCase returns a SwitchCase of 1 to 5 branches. Each branch sorts
// by one or two of the columns, in either direction, with or without NULLS
// FIRST or NULLS LAST, so some branches read in the order of a key or an
// index and others sort the rows. The query can have WHERE on an indexed
// column.
func NewSwitchCase(r *rand.Rand) SwitchCase {
	cols := []string{"a", "b", "c", "id"}
	var where string
	switch r.IntN(3) {
	case 1:
		where = " WHERE a >= 1"
	case 2:
		where = " WHERE b <> 'q'"
	}
	out := SwitchCase{Refs: map[string]string{}}
	var branches []string
	for i := range 1 + r.IntN(5) {
		label := fmt.Sprintf("by_%d", i)
		perm := r.Perm(len(cols))
		var items []string
		desc := false
		hasID := false
		for _, j := range perm[:1+r.IntN(2)] {
			item := cols[j]
			hasID = hasID || item == "id"
			desc = r.IntN(2) == 0
			if desc {
				item += " DESC"
			} else if r.IntN(2) == 0 {
				item += " ASC"
			}
			switch r.IntN(3) {
			case 1:
				item += " NULLS FIRST"
			case 2:
				item += " NULLS LAST"
			}
			items = append(items, item)
		}
		order := strings.Join(items, ", ")
		branches = append(branches, "WHEN '"+label+"' THEN "+order)
		ref := order
		if !hasID {
			ref += ", id"
			if desc {
				ref += " DESC"
			}
		}
		out.Labels = append(out.Labels, label)
		out.Refs[label] = "SELECT id, a, b, c FROM sw_plain" + where + " ORDER BY " + ref
	}
	sw := " ORDER BY SWITCH $sort"
	if r.IntN(2) == 0 {
		out.Default = out.Labels[r.IntN(len(out.Labels))]
		sw += " DEFAULT '" + out.Default + "'"
	}
	sw += " " + strings.Join(branches, " ") + " END"
	out.Indexed = "SELECT id, a, b, c FROM sw_indexed" + where + sw
	out.Plain = "SELECT id, a, b, c FROM sw_plain" + where + sw
	return out
}
