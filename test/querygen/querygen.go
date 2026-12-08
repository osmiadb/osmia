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
}

// New returns a Gen that takes its choices from r.
func New(r *rand.Rand) *Gen { return &Gen{r: r} }

// Schema is the generated tables and their rows.
type Schema struct {
	tables []*table
}

// table is a generated table: the primary key id, INT64, columns of other
// types, and at times the link column l, Nullable(INT64) with LINK l_lnk (l) TO t0, which a query
// follows with a path: l.<column of t0>.
type table struct {
	name string
	cols []column
	rows [][]string
	// link is the table t0 when the table has the link l, or nil. The
	// last value of each row is the value of l.
	link *table
}

// column is a column of a table: its name and its type.
type column struct {
	name string
	t    *typ
}

// Schema returns the tables t0 to t3 and their rows. Each type of the
// columns is in a table, and each table has some types again, so that the
// columns of two tables compare. A table has 2 to 7 rows, and no row at
// times. Each of t1 to t3 has the link l to t0 at times, whose value is the
// id of a row of t0, or NULL.
func (g *Gen) Schema() *Schema {
	s := &Schema{tables: make([]*table, 4)}
	for i := range s.tables {
		s.tables[i] = &table{name: "t" + strconv.Itoa(i)}
	}
	add := func(tb *table, t *typ) {
		tb.cols = append(tb.cols, column{name: "c" + strconv.Itoa(len(tb.cols)+1), t: t})
	}
	for _, t := range columnTypes {
		add(s.tables[g.r.IntN(len(s.tables))], t)
	}
	for _, tb := range s.tables {
		for range 3 {
			add(tb, pick(g, columnTypes))
		}
		g.r.Shuffle(len(tb.cols), func(i, j int) { tb.cols[i], tb.cols[j] = tb.cols[j], tb.cols[i] })
		for i := range tb.cols {
			tb.cols[i].name = "c" + strconv.Itoa(i+1)
		}
		n := 2 + g.r.IntN(6)
		if g.r.IntN(20) == 0 {
			n = 0
		}
		if tb != s.tables[0] && g.r.IntN(2) == 0 {
			tb.link = s.tables[0]
		}
		for id := 1; id <= n; id++ {
			row := []string{strconv.Itoa(id)}
			for _, c := range tb.cols {
				row = append(row, g.rowValue(c.t))
			}
			if tb.link != nil {
				l := "NULL"
				if len(tb.link.rows) > 0 && g.r.IntN(4) > 0 {
					l = pick(g, tb.link.rows)[0]
				}
				row = append(row, l)
			}
			tb.rows = append(tb.rows, row)
		}
	}
	g.s = s
	return s
}

// Create returns the DDL statements that create the tables of s.
func (s *Schema) Create() []string {
	var out []string
	for _, tb := range s.tables {
		defs := []string{"id INT64"}
		for _, c := range tb.cols {
			defs = append(defs, c.name+" "+c.t.String())
		}
		if tb.link != nil {
			defs = append(defs, "l_id Nullable(INT64)")
		}
		tail := ", PRIMARY KEY (id)"
		if tb.link != nil {
			tail += ", LINK l (l_id) TO " + tb.link.name
		}
		out = append(out, "CREATE TABLE "+tb.name+" ("+strings.Join(defs, ", ")+tail+")")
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
		names := []string{"id"}
		for _, c := range tb.cols {
			names = append(names, c.name)
		}
		if tb.link != nil {
			names = append(names, "l_id")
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
