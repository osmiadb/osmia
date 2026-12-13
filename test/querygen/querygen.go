// Package querygen makes tables, rows, and queries, and rewrites each query
// into other forms whose rows the specification makes the same as its rows.
// It is the generator of the transformation check of the queries. IndexGen
// makes the tables and the statements of the check that indexes do not
// change the rows of a read.
//
// The generator knows the rules of the types and of the clauses from the
// specification, and shares no code with the server. It does not know the
// values that a query returns: a test runs a query and its forms on a
// server, and compares the rows of the server with each other. A query
// reads the tables, the queries of WITH, and unnest in FROM, with unnest
// after a comma, follows the links of the tables with paths, and has WHERE, subqueries of each form, which read
// the rows of the outer queries at times, UNION, ORDER BY with LIMIT,
// GROUP BY with the aggregate functions, DISTINCT, and expressions of each
// type.
package querygen

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// Gen makes tables, rows, and queries from a source of random numbers.
type Gen struct {
	r *rand.Rand
	s *Schema
	// names counts the aliases of the FROM items of the query being made,
	// so that each alias is new in the query.
	names int
	// withs holds the queries of WITH that a FROM item of the query being
	// made can name.
	withs []*withQuery
	// lowest is the lowest level of a query whose column the subquery being
	// made reads.
	lowest int
	// lifts records the subqueries that read no outer row, while lifting is
	// true.
	lifts   []string
	lifting bool
	// noSub is true while the generator makes the argument of unnest after
	// a comma, which has no subquery.
	noSub bool
	// hasLink is true when the current query traverses any table LINK path or
	// LINK projection, preventing table-in-WITH rewrites (CTEs have no LINKs).
	hasLink bool
	// inWith is true while generating WITH CTE bodies; inWhere is true while
	// generating top-level WHERE predicates. features records exact AST
	// features emitted in the main query.
	inWith   bool
	inWhere  bool
	features map[string]bool
}

// mark records a structured AST feature emitted in the main query.
func (g *Gen) mark(feat string) {
	if g.inWith {
		return
	}
	if g.features == nil {
		g.features = map[string]bool{}
	}
	g.features[feat] = true
}

// captureFeatures runs fn while recording marked features into a fresh set
// rather than g.features, returning the captured set.
func (g *Gen) captureFeatures(fn func()) map[string]bool {
	prev := g.features
	captured := map[string]bool{}
	g.features = captured
	fn()
	g.features = prev
	return captured
}

// mergeSelectCore copies all kept clause features of s into g.features.
func (g *Gen) mergeSelectCore(s *selectCore) {
	if g.inWith || s == nil {
		return
	}
	if g.features == nil {
		g.features = map[string]bool{}
	}
	s.collectFeatures(g.features)
}

// New returns a Gen that takes its choices from r.
func New(r *rand.Rand) *Gen { return &Gen{r: r} }

// Schema is the generated tables and their rows.
type Schema struct {
	tables []*table
}

// tableLink is a LINK declared on a generated table. null is true when a
// constituent column is Nullable.
type tableLink struct {
	name     string
	cols     []string
	target   *table
	null     bool
	enforced bool
}

// nullable reports whether a path across l can give NULL: a constituent
// column is Nullable, or l is a default link whose target row can be
// missing.
func (l tableLink) nullable() bool { return l.null || !l.enforced }

// table is a generated table: its primary key columns (all INT64), data
// columns of every built-in and nominal type, optional non-PK link columns,
// and declared LINKs.
type table struct {
	name   string
	shared bool
	pk     []string
	cols   []column
	extra  []column
	links  []tableLink
	rows   [][]string
}

// column is a column of a table: its name and its type.
type column struct {
	name string
	t    *typ
}

// Schema returns the tables t0 to t3 and their rows:
//   - t0: PRIMARY KEY (id), SHARED
//   - t1: PRIMARY KEY (p_id, id), LINK p (p_id) TO t0 ENFORCED (PK prefix, no
//     index)
//   - t2: PRIMARY KEY (id), LINK l (l_id) TO t0, LINK ml (l_id, m_id) TO t1
//     ENFORCED (column-sharing composite Nullable LINK with partial-NULL rows,
//     and the indexes that the ENFORCED link needs)
//   - t3: PRIMARY KEY (id), LINK l (l_id) TO t0, whose rows can name a row
//     that t0 does not have
//
// All built-in types and nominal scalar/Nullable/Array/Struct/Map types appear
// across the tables.
func (g *Gen) Schema() *Schema {
	t0 := &table{name: "t0", shared: true, pk: []string{"id"}}
	t1 := &table{name: "t1", pk: []string{"p_id", "id"}}
	t1.links = []tableLink{{name: "p", cols: []string{"p_id"}, target: t0, enforced: true}}
	t2 := &table{
		name:  "t2",
		pk:    []string{"id"},
		extra: []column{{name: "l_id", t: nullable(int64Type)}, {name: "m_id", t: nullable(int64Type)}},
	}
	t2.links = []tableLink{
		{name: "l", cols: []string{"l_id"}, target: t0, null: true},
		{name: "ml", cols: []string{"l_id", "m_id"}, target: t1, null: true, enforced: true},
	}
	t3 := &table{
		name:  "t3",
		pk:    []string{"id"},
		extra: []column{{name: "l_id", t: nullable(int64Type)}},
	}
	t3.links = []tableLink{
		{name: "l", cols: []string{"l_id"}, target: t0, null: true},
	}
	s := &Schema{tables: []*table{t0, t1, t2, t3}}
	add := func(tb *table, t *typ) {
		tb.cols = append(tb.cols, column{name: "c" + strconv.Itoa(len(tb.cols)+1), t: t})
	}
	for _, t := range columnTypes {
		add(s.tables[g.r.IntN(len(s.tables))], t)
	}
	for _, tb := range s.tables {
		for range 2 {
			add(tb, pick(g, columnTypes))
		}
		g.r.Shuffle(len(tb.cols), func(i, j int) { tb.cols[i], tb.cols[j] = tb.cols[j], tb.cols[i] })
		for i := range tb.cols {
			tb.cols[i].name = "c" + strconv.Itoa(i+1)
		}
	}

	// Populate t0 (always at least 3 rows so t1 and t2 links can target it).
	n0 := 3 + g.r.IntN(4)
	for id := 1; id <= n0; id++ {
		row := []string{strconv.Itoa(id)}
		for _, c := range t0.cols {
			row = append(row, g.rowValue(c.t))
		}
		t0.rows = append(t0.rows, row)
	}

	// Populate t1 with composite PK (p_id, id) and PK-prefix LINK p (p_id) TO t0.
	n1 := 3 + g.r.IntN(4)
	for id := 1; id <= n1; id++ {
		pID := pick(g, t0.rows)[0]
		row := []string{pID, strconv.Itoa(id)}
		for _, c := range t1.cols {
			row = append(row, g.rowValue(c.t))
		}
		t1.rows = append(t1.rows, row)
	}

	// Populate t2 with full non-NULL, both partial-NULL shapes, and full-NULL
	// rows for column-sharing LINK l (l_id) TO t0 and LINK ml (l_id, m_id) TO t1.
	n2 := 4 + g.r.IntN(4)
	for idx := range n2 {
		id := idx + 1
		row := []string{strconv.Itoa(id)}
		for _, c := range t2.cols {
			row = append(row, g.rowValue(c.t))
		}
		mode := idx
		if mode >= 4 {
			mode = g.r.IntN(4)
		}
		var lID, mID string
		switch mode {
		case 0:
			target := pick(g, t1.rows)
			lID, mID = target[0], target[1]
		case 1:
			lID, mID = pick(g, t0.rows)[0], "NULL"
		case 2:
			lID, mID = "NULL", "999"
		default:
			lID, mID = "NULL", "NULL"
		}
		row = append(row, lID, mID)
		t2.rows = append(t2.rows, row)
	}

	// Populate t3 (occasionally empty to exercise empty-table queries).
	n3 := 2 + g.r.IntN(5)
	if g.r.IntN(20) == 0 {
		n3 = 0
	}
	for id := 1; id <= n3; id++ {
		row := []string{strconv.Itoa(id)}
		for _, c := range t3.cols {
			row = append(row, g.rowValue(c.t))
		}
		l := "NULL"
		switch g.r.IntN(5) {
		case 0:
		case 1:
			l = "9001"
		default:
			l = pick(g, t0.rows)[0]
		}
		row = append(row, l)
		t3.rows = append(t3.rows, row)
	}

	g.s = s
	return s
}

// Create returns the DDL statements that create the nominal types and tables
// of s.
func (s *Schema) Create() []string {
	var out []string
	for _, nt := range nominalTypes {
		out = append(out, "CREATE TYPE IF NOT EXISTS "+nt.nominal+" AS "+nt.scalarBase())
	}
	for _, tb := range s.tables {
		var defs []string
		for _, pk := range tb.pk {
			defs = append(defs, pk+" INT64")
		}
		for _, c := range tb.cols {
			defs = append(defs, c.name+" "+c.t.String())
		}
		for _, c := range tb.extra {
			defs = append(defs, c.name+" "+c.t.String())
		}
		defs = append(defs, "PRIMARY KEY ("+strings.Join(tb.pk, ", ")+")")
		var indexed []string
		for _, l := range tb.links {
			if !l.enforced {
				defs = append(defs, "LINK "+l.name+" ("+strings.Join(l.cols, ", ")+") TO "+l.target.name)
				continue
			}
			defs = append(defs, "LINK "+l.name+" ("+strings.Join(l.cols, ", ")+") TO "+l.target.name+" ENFORCED")
			if len(l.cols) <= len(tb.pk) && slices.Equal(tb.pk[:len(l.cols)], l.cols) {
				continue
			}
			for _, c := range l.cols {
				if !slices.Contains(indexed, c) && (len(tb.pk) != 1 || tb.pk[0] != c) {
					indexed = append(indexed, c)
					defs = append(defs, "INDEX ("+c+")")
				}
			}
		}
		scope := ""
		if tb.shared {
			scope = " SHARED"
		}
		out = append(out, "CREATE TABLE "+tb.name+" ("+strings.Join(defs, ", ")+")"+scope)
	}
	return out
}

// Insert returns the DML statements that insert the rows of s.
func (s *Schema) Insert() []string {
	var out []string
	for _, tb := range s.tables {
		if len(tb.rows) == 0 {
			continue
		}
		names := append([]string(nil), tb.pk...)
		for _, c := range tb.cols {
			names = append(names, c.name)
		}
		for _, c := range tb.extra {
			names = append(names, c.name)
		}
		rows := make([]string, len(tb.rows))
		for i, row := range tb.rows {
			rows[i] = "(" + strings.Join(row, ", ") + ")"
		}
		out = append(out, "INSERT INTO "+tb.name+" ("+strings.Join(names, ", ")+") VALUES "+strings.Join(rows, ", "))
	}
	return out
}

// one returns one of the strings ss.
func (g *Gen) one(ss ...string) string { return ss[g.r.IntN(len(ss))] }

// of returns one of the strings ss.
func (g *Gen) of(ss []string) string { return ss[g.r.IntN(len(ss))] }

// pick returns one of the items of xs.
func pick[T any](g *Gen, xs []T) T { return xs[g.r.IntN(len(xs))] }
