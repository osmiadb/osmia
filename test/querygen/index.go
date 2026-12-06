package querygen

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// IndexGen makes two sets of tables with the same columns and the same
// rows, and statements that read and write both sets. The tables of the
// set with indexes have multiple inline single-column INDEX (<column>)
// declarations across scalar and Array columns, unique constraints, and
// links, whose automatic REF indexes and reverse keys the reads can
// choose. The tables of the other set have none of them: an INT64 column
// takes the place of each link. A statement has a form for each set, and
// the two forms must give the same rows.
//
// The conditions combine AND, OR, and NOT over equality, IN with values
// and with a query, range bounds, BETWEEN, IS NULL / IS NOT NULL, has,
// has_any, and has_all (including empty ARRAY[]), and paths. A read
// follows a link with a path in the set with indexes, and with a subquery
// that reads the target by its primary key in the other set. ORDER BY
// covers ASC, DESC, NULLS FIRST, and NULLS LAST across unpaginated and
// paginated reads.
type IndexGen struct {
	r      *rand.Rand
	tables []*itable
	// names counts the aliases of the statement being made.
	names int
}

// Twin is a statement with a form for each set of tables.
type Twin struct {
	// Indexed reads and writes the tables with indexes, and Plain the
	// tables without them.
	Indexed, Plain string
	// Ordered is true when the rows of the statement have one order.
	Ordered bool
}

// pair is a text with a form for each set of tables: the form for the
// tables with indexes first.
type pair [2]string

// both returns the pair whose two forms are s.
func both(s string) pair { return pair{s, s} }

// cat returns the pair of the forms of ps put together.
func cat(ps ...pair) pair {
	var out pair
	for _, p := range ps {
		out[0] += p[0]
		out[1] += p[1]
	}
	return out
}

// joined returns the pair of the forms of ps with sep between them.
func joined(sep string, ps []pair) pair {
	var out pair
	for i, p := range ps {
		if i > 0 {
			out = cat(out, both(sep))
		}
		out = cat(out, p)
	}
	return out
}

// KeyLink is the name of the link that begins the primary key of a table
// with indexes.
const KeyLink = "o"

// valueKind is the kind of a column of the generated tables.
type valueKind int

const (
	intKind valueKind = iota
	stringKind
	intsKind
	stringsKind
)

// icol is a column of a generated table besides its links.
type icol struct {
	name string
	kind valueKind
	null bool
	// lo and hi bound the INT64 constants that conditions compare it
	// with. The values of the rows are in the bounds.
	lo, hi int64
}

// icols are the columns of each generated table besides its links: id is
// the primary key, u has the values of one row each, and a and s together
// have the values of one row each when s is not NULL.
var icols = []icol{
	{name: "id", kind: intKind},
	{name: "a", kind: intKind, lo: -2, hi: 4},
	{name: "b", kind: intKind, null: true, lo: -2, hi: 4},
	{name: "s", kind: stringKind, null: true},
	{name: "u", kind: intKind, null: true, lo: 0, hi: 40},
	{name: "tags", kind: intsKind},
	{name: "names", kind: stringsKind},
}

// columnType returns the type of the column c.
func columnType(c icol) string {
	var t string
	switch c.kind {
	case intKind:
		t = "INT64"
	case stringKind:
		t = "STRING"
	case intsKind:
		return "Array(INT64)"
	case stringsKind:
		return "Array(STRING)"
	}
	if c.null {
		return "Nullable(" + t + ")"
	}
	return t
}

// The values of the generated rows, and the constants of the conditions.
var (
	istrings = []string{"''", "'a'", "'b'", "'ab'", "'B'"}
	ielems   = []string{"'a'", "'b'", "'c'"}
)

// ilink is a link of a generated table: its column and the index of its
// target in the tables.
type ilink struct {
	name   string
	target int
	null   bool
}

// itable is a generated table: its links, the keys of the set with indexes,
// and what the generator knows of its rows.
type itable struct {
	name  string
	links []ilink
	// keys are the unique constraints and the single-column inline indexes of
	// the table in the set with indexes, as the text in the parentheses of
	// CREATE TABLE.
	uniques, indexes []string
	// keyLink is the link whose column begins the primary key in the set
	// with indexes, (keyLink, id), or "". The primary key of the other set
	// is id alone, so it narrows no read by the link.
	keyLink string
	rows    []*irow
	// next is the key of the next row that an INSERT adds.
	next int64
}

// irow is a row of a generated table: the values that a unique constraint
// or a link takes, as constants. The other columns change in writes that
// the generator does not follow.
type irow struct {
	id   int64
	a    string
	s, u string
	// links holds the key that each link names, or 0 for NULL.
	links []int64
}

// NewIndexGen returns an IndexGen that takes its choices from r. Its
// tables are t0, whose link up names a row of t0 or is NULL, t1, whose
// link p names a row of t0, and t2, whose link q names a row of t1 or is
// NULL and whose link r names a row of t0, and t3, whose link o names a row
// of t1 and begins its primary key in the set with indexes, which makes the
// primary key the reverse key of o.
func NewIndexGen(r *rand.Rand) *IndexGen {
	g := &IndexGen{r: r, tables: []*itable{
		{name: "t0", links: []ilink{{name: "up", target: 0, null: true}}},
		{name: "t1", links: []ilink{{name: "p", target: 0}}},
		{name: "t2", links: []ilink{{name: "q", target: 1, null: true}, {name: "r", target: 0}}},
		{name: "t3", links: []ilink{{name: KeyLink, target: 1}}, keyLink: KeyLink},
	}}
	for _, tb := range g.tables {
		tb.next = 1
		scalars := []string{"a", "b", "s", "u"}
		if tb.keyLink != "" {
			scalars = append(scalars, "id")
		}
		r.Shuffle(len(scalars), func(i, j int) { scalars[i], scalars[j] = scalars[j], scalars[i] })
		nScalar := 2 + r.IntN(len(scalars)-1)
		tb.indexes = append([]string(nil), scalars[:nScalar]...)
		if tb.keyLink != "" && r.IntN(2) == 0 {
			tb.indexes = append(tb.indexes, "id")
		}
		arrays := []string{"tags", "names"}
		r.Shuffle(len(arrays), func(i, j int) { arrays[i], arrays[j] = arrays[j], arrays[i] })
		tb.indexes = append(tb.indexes, arrays[:1+r.IntN(len(arrays))]...)
		slices.Sort(tb.indexes)
		tb.indexes = slices.Compact(tb.indexes)

		uniques := []string{"u", "a, s", "s, a", "u, b"}
		r.Shuffle(len(uniques), func(i, j int) { uniques[i], uniques[j] = uniques[j], uniques[i] })
		tb.uniques = uniques[:1+r.IntN(2)]
	}
	return g
}

// tableName returns the names of the table i in the two sets.
func (g *IndexGen) tableName(i int) pair {
	return pair{"i_" + g.tables[i].name, "p_" + g.tables[i].name}
}

// Create returns the statements that create the tables of both sets and
// the indexes of the set with indexes. The names of the keys of a table
// are letters in a random order, so that the order of their bytes, which
// decides between two keys, differs from run to run.
func (g *IndexGen) Create() []Twin {
	var out []Twin
	for i, tb := range g.tables {
		name := g.tableName(i)
		letters := []byte("bcdefghjkmnpqrstvwxyz")
		g.r.Shuffle(len(letters), func(i, j int) { letters[i], letters[j] = letters[j], letters[i] })
		keyName := func() string {
			n := string(letters[0]) + "_" + tb.name
			letters = letters[1:]
			return n
		}
		var defs []pair
		for _, c := range icols {
			defs = append(defs, both(c.name+" "+columnType(c)))
		}
		for _, l := range tb.links {
			typ := pair{"REF(" + g.tableName(l.target)[0] + ")", "INT64"}
			if l.null {
				typ = cat(both("Nullable("), typ, both(")"))
			}
			defs = append(defs, cat(both(l.name+" "), typ))
		}
		if tb.keyLink != "" {
			defs = append(defs, pair{"PRIMARY KEY (" + tb.keyLink + ", id)", "PRIMARY KEY (id)"})
		} else {
			defs = append(defs, both("PRIMARY KEY (id)"))
		}
		for _, u := range tb.uniques {
			defs = append(defs, pair{"CONSTRAINT " + keyName() + " UNIQUE (" + u + ")", ""})
		}
		for _, k := range tb.indexes {
			defs = append(defs, pair{"INDEX (" + k + ")", ""})
		}
		create := cat(both("CREATE TABLE "), name, both(" ("), joinSkipEmpty(defs), both(")"))
		out = append(out, Twin{Indexed: create[0], Plain: create[1]})
	}
	return out
}

// joinSkipEmpty returns the pair of the forms of ps with ", " between
// them, and leaves out an empty form.
func joinSkipEmpty(ps []pair) pair {
	var out pair
	for side := range out {
		var ss []string
		for _, p := range ps {
			if p[side] != "" {
				ss = append(ss, p[side])
			}
		}
		out[side] = strings.Join(ss, ", ")
	}
	return out
}

// Insert returns the statements that insert n new rows into each table,
// the first table first, so that each link names a row that is there.
func (g *IndexGen) Insert(n int) []Twin {
	var out []Twin
	for i, tb := range g.tables {
		var rows []string
		for range n {
			row := &irow{id: tb.next}
			tb.next += 1 + int64(g.r.IntN(2))
			tb.rows = append(tb.rows, row)
			g.fill(i, row)
			rows = append(rows, "("+strings.Join(g.rowValues(i, row), ", ")+")")
		}
		var names []string
		for _, c := range icols {
			names = append(names, c.name)
		}
		for _, l := range tb.links {
			names = append(names, l.name)
		}
		stmt := " (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(rows, ", ")
		name := g.tableName(i)
		out = append(out, Twin{Indexed: "INSERT INTO " + name[0] + stmt, Plain: "INSERT INTO " + name[1] + stmt})
	}
	return out
}

// fill sets the values of the row of the table i that a unique constraint
// or a link takes: u and the pair of a and s are new, and each link names a
// row of its target, the row itself at times when it is in the same table.
func (g *IndexGen) fill(i int, row *irow) {
	tb := g.tables[i]
	row.u = g.newU(tb, row)
	row.a, row.s = g.newAS(tb, row)
	row.links = make([]int64, len(tb.links))
	for j, l := range tb.links {
		row.links[j] = g.target(l, row, i)
	}
}

// target returns a key for the link l of row, a row of the table i: the
// key of a row of the target, or 0 for NULL.
func (g *IndexGen) target(l ilink, row *irow, i int) int64 {
	if l.null && g.r.IntN(4) == 0 {
		return 0
	}
	if l.target == i && g.r.IntN(8) == 0 {
		return row.id
	}
	// The target of a link that cannot be NULL has rows: the rows of a
	// round go into the first tables first, and a row that a link names
	// stays.
	return pick(g.gen(), g.tables[l.target].rows).id
}

// gen returns a Gen that shares the source of random numbers of g.
func (g *IndexGen) gen() *Gen { return &Gen{r: g.r} }

// newU returns a value of u for row: NULL, or a value that no other row of
// tb has.
func (g *IndexGen) newU(tb *itable, row *irow) string {
	if g.r.IntN(3) == 0 {
		return "NULL"
	}
	for {
		v := strconv.Itoa(g.r.IntN(40))
		if !slices.ContainsFunc(tb.rows, func(r *irow) bool { return r != row && r.u == v }) {
			return v
		}
	}
}

// newAS returns values of a and s for row: no other row of tb has both
// when s is not NULL.
func (g *IndexGen) newAS(tb *itable, row *irow) (a, s string) {
	for {
		a = strconv.Itoa(g.r.IntN(5) - 1)
		s = "NULL"
		if g.r.IntN(4) > 0 {
			s = g.gen().of(istrings)
		}
		if s == "NULL" || !slices.ContainsFunc(tb.rows, func(r *irow) bool { return r != row && r.a == a && r.s == s }) {
			return a, s
		}
	}
}

// rowValues returns the values of the columns of row, a row of the table
// i, in the order of the columns. b, tags, and names take new values.
func (g *IndexGen) rowValues(i int, row *irow) []string {
	vs := []string{strconv.FormatInt(row.id, 10), row.a, g.bValue(), row.s, row.u, g.ints(), g.strs()}
	for _, k := range row.links {
		vs = append(vs, keyText(k))
	}
	return vs
}

// keyText returns the constant of the key k, or NULL for 0.
func keyText(k int64) string {
	if k == 0 {
		return "NULL"
	}
	return strconv.FormatInt(k, 10)
}

// bValue returns a value of b.
func (g *IndexGen) bValue() string {
	if g.r.IntN(4) == 0 {
		return "NULL"
	}
	return strconv.Itoa(g.r.IntN(5) - 1)
}

// ints returns an Array(INT64) of 0 to 3 small elements, which can repeat.
func (g *IndexGen) ints() string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS Array(INT64))"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = strconv.Itoa(g.r.IntN(5))
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// strs returns an Array(STRING) of 0 to 3 elements, which can repeat.
func (g *IndexGen) strs() string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS Array(STRING))"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = g.gen().of(ielems)
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// referenced reports whether a link of a row names row, a row of the table
// i.
func (g *IndexGen) referenced(i int, row *irow) bool {
	for _, tb := range g.tables {
		for j, l := range tb.links {
			if l.target != i {
				continue
			}
			for _, r := range tb.rows {
				if r.links[j] == row.id {
					return true
				}
			}
		}
	}
	return false
}

// Write returns a statement that changes the rows of both sets: an UPDATE
// of one row that changes the values of its keys and its links, a DELETE of
// one row that no link names, or an UPDATE or a DELETE whose generated
// condition chooses its rows. The last two return the keys of their rows,
// and change only the columns that no key and no link of the generator
// holds, or delete the rows of t2 and t3, which no link names.
func (g *IndexGen) Write() Twin {
	g.names = 0
	i := g.r.IntN(len(g.tables))
	tb := g.tables[i]
	name := g.tableName(i)
	switch n := g.r.IntN(8); {
	case n < 3 && len(tb.rows) > 0:
		row := pick(g.gen(), tb.rows)
		sets := []string{"b = " + g.bValue()}
		if g.r.IntN(2) == 0 {
			row.u = g.newU(tb, row)
			sets = append(sets, "u = "+row.u)
		}
		if g.r.IntN(2) == 0 {
			row.a, row.s = g.newAS(tb, row)
			sets = append(sets, "a = "+row.a, "s = "+row.s)
		}
		if g.r.IntN(2) == 0 {
			sets = append(sets, "tags = "+g.ints(), "names = "+g.strs())
		}
		for j, l := range tb.links {
			if g.r.IntN(2) == 0 {
				row.links[j] = g.target(l, row, i)
				sets = append(sets, l.name+" = "+keyText(row.links[j]))
			}
		}
		set := " SET " + strings.Join(sets, ", ") + " WHERE id = " + strconv.FormatInt(row.id, 10)
		return Twin{Indexed: "UPDATE " + name[0] + set, Plain: "UPDATE " + name[1] + set}
	case n < 4:
		var free []*irow
		for _, r := range tb.rows {
			if !g.referenced(i, r) {
				free = append(free, r)
			}
		}
		if len(free) > 0 {
			row := pick(g.gen(), free)
			tb.rows = slices.DeleteFunc(tb.rows, func(r *irow) bool { return r == row })
			where := " WHERE id = " + strconv.FormatInt(row.id, 10)
			return Twin{Indexed: "DELETE FROM " + name[0] + where, Plain: "DELETE FROM " + name[1] + where}
		}
	}
	src := source{q: name, table: i}
	where := g.where(src, 1)
	if i >= 2 && g.r.IntN(2) == 0 {
		// No link names a row of t2 or t3. The rows that the statement
		// deletes stay in the rows of the
		// generator: their values of the keys are not taken by new rows,
		// and a later write of one of them changes no row in either set.
		s := cat(both("DELETE FROM "), name, both(" WHERE "), where, both(" RETURNING id"))
		return Twin{Indexed: s[0], Plain: s[1]}
	}
	s := cat(both("UPDATE "), name, both(" SET b = "+g.bValue()+", tags = "+g.ints()+" WHERE "), where, both(" RETURNING id, b"))
	return Twin{Indexed: s[0], Plain: s[1]}
}

// source is a read of a table that expressions read: the name that
// qualifies its columns, and the index of the table.
type source struct {
	q     pair
	table int
}

// operand is an expression of a column of a read, or of a column at the
// end of a path from it.
type operand struct {
	text pair
	col  icol
	// link is the link that the operand is, or nil.
	link *ilink
	// keyOf is the index of the table whose primary key the operand
	// holds, when it is a key or a link.
	keyOf int
	// nullPath is true when the operand follows a link that can be NULL.
	nullPath bool
}

// alias returns a new alias.
func (g *IndexGen) alias() string {
	g.names++
	return "z" + strconv.Itoa(g.names)
}

// own returns the operands of the columns of the read src itself.
func (g *IndexGen) own(src source) []operand {
	var out []operand
	for _, c := range icols {
		out = append(out, operand{text: cat(src.q, both("."+c.name)), col: c, keyOf: src.table})
	}
	for _, l := range g.tables[src.table].links {
		out = append(out, operand{text: cat(src.q, both("."+l.name)), col: icol{name: l.name, kind: intKind, null: l.null}, link: &l, keyOf: l.target})
	}
	return out
}

// follow returns the operand of the column c of the row that the link op
// names: a path in the set with indexes, and a subquery that reads the
// target by its primary key in the other set.
func (g *IndexGen) follow(op operand, c icol) operand {
	z := g.alias()
	target := g.tableName(op.link.target)
	out := operand{
		text:     pair{op.text[0] + "." + c.name, "(SELECT " + z + "." + c.name + " FROM " + target[1] + " AS " + z + " WHERE " + z + ".id = " + op.text[1] + ")"},
		col:      c,
		keyOf:    op.link.target,
		nullPath: op.nullPath || op.link.null,
	}
	if op.link.null {
		out.col.null = true
	}
	return out
}

// operand returns an operand of the read src: a column of its own, or a
// column at the end of a path of one or two links from it. An Array is at
// the end of no path through a link that can be NULL: that path gives the
// empty Array, and the subquery that takes its place gives NULL.
func (g *IndexGen) operand(src source) operand {
	ops := g.own(src)
	op := pick(g.gen(), ops)
	for hops := 0; op.link != nil && hops < 2 && g.r.IntN(3) == 0; hops++ {
		target := g.tables[op.link.target]
		var next []operand
		for _, c := range icols {
			if (c.kind == intsKind || c.kind == stringsKind) && (op.nullPath || op.link.null) {
				continue
			}
			next = append(next, g.follow(op, c))
		}
		for _, l := range target.links {
			n := g.follow(op, icol{name: l.name, kind: intKind, null: l.null || op.nullPath || op.link.null})
			n.link = &l
			n.keyOf = l.target
			next = append(next, n)
		}
		op = pick(g.gen(), next)
	}
	return op
}

// keyStep returns the key of the row that the link op names: the step to
// the primary key in the set with indexes, which reads no row, and the
// INT64 column itself in the other set. A link has no order, and the key
// has one.
func keyStep(op operand) operand {
	op.text[0] += ".id"
	op.col.name = "id"
	op.link = nil
	return op
}

// constant returns a constant to compare with the operand op.
func (g *IndexGen) constant(op operand) string {
	switch op.col.kind {
	case stringKind:
		return g.gen().of(istrings)
	case intsKind:
		return strconv.Itoa(g.r.IntN(6) - 1)
	case stringsKind:
		return g.gen().of(ielems)
	case intKind:
	}
	if op.link != nil || op.col.name == "id" {
		return strconv.Itoa(g.r.IntN(int(g.tables[op.keyOf].next) + 1))
	}
	return strconv.FormatInt(op.col.lo+g.r.Int64N(op.col.hi-op.col.lo+1), 10)
}

// constants returns 1 to 3 constants to compare with op, occasionally
// including NULL to exercise 3-valued IN and NOT IN semantics.
func (g *IndexGen) constants(op operand) []string {
	vs := make([]string, 1+g.r.IntN(3))
	for i := range vs {
		if g.r.IntN(10) == 0 {
			vs[i] = "NULL"
		} else {
			vs[i] = g.constant(op)
		}
	}
	return vs
}

// arrayConstant returns an Array of 0 to 3 constants of the elements of
// the Array op.
func (g *IndexGen) arrayConstant(op operand) string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS " + columnType(op.col) + ")"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = g.constant(op)
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// where returns the condition of WHERE of a read of src: 1 to 3 terms that
// AND joins, or a compound OR / NOT expression. depth is the depth of the
// subqueries that a term can still have.
func (g *IndexGen) where(src source, depth int) pair {
	if g.r.IntN(6) == 0 {
		return g.boolExpr(src, depth, 2)
	}
	terms := make([]pair, 1+g.r.IntN(3))
	for i := range terms {
		terms[i] = g.boolExpr(src, depth, 2)
	}
	return joined(" AND ", terms)
}

// boolExpr returns a boolean expression over src combining AND, OR, and NOT
// up to boolDepth levels deep.
func (g *IndexGen) boolExpr(src source, subDepth, boolDepth int) pair {
	if boolDepth > 0 {
		switch n := g.r.IntN(20); {
		case n < 3:
			return cat(both("NOT ("), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 6:
			return cat(both("("), g.boolExpr(src, subDepth, boolDepth-1), both(" OR "), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 8:
			return cat(both("("), g.boolExpr(src, subDepth, boolDepth-1), both(" AND "), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 11 && subDepth > 0:
			if t, ok := g.queryTerm(src, subDepth-1); ok {
				return t
			}
		}
	}
	return g.leafTerm(src)
}

// leafTerm returns a single predicate on an operand of src.
func (g *IndexGen) leafTerm(src source) pair {
	op := g.operand(src)
	if op.col.kind == intsKind || op.col.kind == stringsKind {
		x := op.text
		switch g.r.IntN(5) {
		case 0, 1:
			return cat(both("has("), x, both(", "+g.constant(op)+")"))
		case 2:
			return cat(both("has_any("), x, both(", "+g.arrayConstant(op)+")"))
		case 3:
			return cat(both("has_any("+g.arrayConstant(op)+", "), x, both(")"))
		}
		return cat(both("has_all("), x, both(", "+g.arrayConstant(op)+")"))
	}
	n := g.r.IntN(14)
	if op.link != nil && (n >= 9 || n >= 6 && !op.col.null) {
		// The comparisons and BETWEEN take the key of a link.
		op = keyStep(op)
	}
	x := op.text
	switch {
	case n < 3:
		return cat(x, both(" = "+g.constant(op)))
	case n < 4:
		return cat(both(g.constant(op)+" = "), x)
	case n < 6:
		return cat(x, both(" IN ("+strings.Join(g.constants(op), ", ")+")"))
	case n < 8:
		return cat(x, both(" IS NULL"))
	case n < 9:
		return cat(x, both(" IS NOT NULL"))
	case n < 11:
		return cat(x, both(" "+g.gen().one("<", "<=", ">", ">=")+" "+g.constant(op)))
	case n < 12:
		return cat(both(g.constant(op)+" "+g.gen().one("<", "<=", ">", ">=")+" "), x)
	}
	lo, hi := g.constant(op), g.constant(op)
	return cat(x, both(" BETWEEN "+lo+" AND "+hi))
}

// queryTerm returns a term of src with a subquery: a link or a column IN
// the values of a column of a query that reads another table, or EXISTS of
// the rows whose link names the row of src. ok is false when src has no
// link and no table links to it, and the choice fell on them.
func (g *IndexGen) queryTerm(src source, depth int) (pair, bool) {
	own := g.own(src)
	switch g.r.IntN(3) {
	case 0:
		var links []operand
		for _, op := range own {
			if op.link != nil {
				links = append(links, op)
			}
		}
		if len(links) == 0 {
			return pair{}, false
		}
		op := pick(g.gen(), links)
		z := g.alias()
		sub := source{q: both(z), table: op.link.target}
		return cat(op.text, both(" IN (SELECT "+z+".id FROM "), g.tableName(op.link.target), both(" AS "+z+" WHERE "), g.where(sub, depth), both(")")), true
	case 1:
		var cols []operand
		for _, op := range own {
			if (op.col.kind == intKind || op.col.kind == stringKind) && op.link == nil {
				cols = append(cols, op)
			}
		}
		op := pick(g.gen(), cols)
		z := g.alias()
		other := g.r.IntN(len(g.tables))
		sub := source{q: both(z), table: other}
		col := "s"
		if op.col.kind == intKind {
			col = g.gen().one("a", "b", "u")
		}
		return cat(op.text, both(" IN (SELECT "+z+"."+col+" FROM "), g.tableName(other), both(" AS "+z+" WHERE "), g.where(sub, depth), both(")")), true
	}
	child, ok := g.child(src)
	if !ok {
		return pair{}, false
	}
	z := g.alias()
	sub := source{q: both(z), table: child.table}
	cond := cat(both(z+"."+child.link+" = "), src.q, both(".id"))
	if g.r.IntN(2) == 0 {
		cond = cat(cond, both(" AND "), g.where(sub, depth))
	}
	return cat(both("EXISTS (SELECT 1 FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(")")), true
}

// childLink is a link that names a row of a table: the index of its table,
// and its column.
type childLink struct {
	table int
	link  string
}

// child returns a link that names the rows of the table of src. ok is false
// when no link names them.
func (g *IndexGen) child(src source) (childLink, bool) {
	var out []childLink
	for i, tb := range g.tables {
		for _, l := range tb.links {
			if l.target == src.table {
				out = append(out, childLink{table: i, link: l.name})
			}
		}
	}
	if len(out) == 0 {
		return childLink{}, false
	}
	return pick(g.gen(), out), true
}

// item returns an item of the SELECT list of a read of src: an operand,
// the Array of the keys of the rows whose link names its row, in the order
// of the keys, or the count of those rows that meet a condition.
func (g *IndexGen) item(src source) pair {
	if child, ok := g.child(src); ok && g.r.IntN(4) == 0 {
		z := g.alias()
		sub := source{q: both(z), table: child.table}
		cond := cat(both(z+"."+child.link+" = "), src.q, both(".id"))
		if g.r.IntN(2) == 0 {
			return cat(both("ARRAY(SELECT "+z+".id FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(" ORDER BY "+z+".id)"))
		}
		return cat(both("(SELECT count(*) FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(" AND "), g.where(sub, 0), both(")"))
	}
	return g.operand(src).text
}

// Query returns a query of one table, with conditions, subqueries, and
// paths, and at times ORDER BY (covering ASC, DESC, NULLS FIRST, NULLS LAST)
// with or without LIMIT.
func (g *IndexGen) Query() Twin {
	g.names = 0
	i := g.r.IntN(len(g.tables))
	src := source{q: both("t"), table: i}
	items := []pair{both("t.id")}
	for range 1 + g.r.IntN(3) {
		items = append(items, g.item(src))
	}
	q := cat(both("SELECT "), joined(", ", items), both(" FROM "), g.tableName(i), both(" AS t"))
	if g.r.IntN(6) > 0 {
		q = cat(q, both(" WHERE "), g.where(src, 1))
	}
	ordered := false
	if g.r.IntN(5) < 3 {
		numKeys := 1
		if g.r.IntN(3) == 0 {
			numKeys = 2
		}
		var orderParts []pair
		for range numKeys {
			var key pair
			if g.r.IntN(4) < 3 {
				key = both("t." + g.gen().one("a", "b", "s", "u", "id"))
			} else {
				for {
					op := g.operand(src)
					if op.link != nil {
						op = keyStep(op)
					}
					if op.col.kind == intKind || op.col.kind == stringKind {
						key = op.text
						break
					}
				}
			}
			dir := g.gen().one("", " ASC", " DESC")
			nulls := g.gen().one("", " NULLS FIRST", " NULLS LAST")
			orderParts = append(orderParts, cat(key, both(dir+nulls)))
		}
		orderParts = append(orderParts, both("t.id"+g.gen().one("", " ASC", " DESC")))
		q = cat(q, both(" ORDER BY "), joined(", ", orderParts))
		if g.r.IntN(2) == 0 {
			q = cat(q, both(" LIMIT "+strconv.Itoa(1+g.r.IntN(5))))
		}
		ordered = true
	}
	return Twin{Indexed: q[0], Plain: q[1], Ordered: ordered}
}

// PaginatedTwin is a paginated query pair with unpaginated reference forms
// whose explicit ORDER BY matches primary-key auto-completion.
type PaginatedTwin struct {
	// Indexed reads the tables with indexes; Plain reads the tables without them.
	Indexed, Plain string
	// RefIndexed and RefPlain are unpaginated queries with explicit PK tie-breaking.
	RefIndexed, RefPlain string
	// SameOrder is true when Indexed and Plain share the same completed ORDER BY.
	SameOrder bool
}

// PaginatedQuery returns a single-table SELECT with ORDER BY (and no LIMIT)
// covering ASC/DESC, NULLS FIRST/LAST, single and multi-column keys, nullable
// and non-nullable columns, indexed and unindexed columns, and PK auto-completion.
func (g *IndexGen) PaginatedQuery() PaginatedTwin {
	g.names = 0
	i := g.r.IntN(len(g.tables))
	tb := g.tables[i]
	src := source{q: both("t"), table: i}
	items := []pair{both("t.id")}
	for range 1 + g.r.IntN(3) {
		items = append(items, g.item(src))
	}
	base := cat(both("SELECT "), joined(", ", items), both(" FROM "), g.tableName(i), both(" AS t"))
	if g.r.IntN(6) > 0 {
		base = cat(base, both(" WHERE "), g.where(src, 1))
	}

	type orderCol struct {
		text pair
		name string
	}
	// Candidate scalar columns on the base table (avoid paths that join).
	candidates := []orderCol{
		{both("t.id"), "id"},
		{both("t.a"), "a"},
		{both("t.b"), "b"},
		{both("t.s"), "s"},
		{both("t.u"), "u"},
	}
	for _, l := range tb.links {
		candidates = append(candidates, orderCol{pair{"t." + l.name + ".id", "t." + l.name}, l.name})
	}

	numKeys := 1
	if g.r.IntN(3) == 0 {
		numKeys = 2
	}
	var orderParts []pair
	seen := map[string]bool{}
	lastDesc := false
	for k := 0; k < numKeys; k++ {
		c := pick(g.gen(), candidates)
		if seen[c.name] {
			continue
		}
		seen[c.name] = true
		desc := g.r.IntN(2) == 1
		lastDesc = desc
		dir := ""
		if desc {
			dir = " DESC"
		} else if g.r.IntN(2) == 0 {
			dir = " ASC"
		}
		nulls := ""
		switch g.r.IntN(3) {
		case 1:
			nulls = " NULLS FIRST"
		case 2:
			nulls = " NULLS LAST"
		}
		orderParts = append(orderParts, cat(c.text, both(dir+nulls)))
	}

	q := cat(base, both(" ORDER BY "), joined(", ", orderParts))

	// Build unpaginated reference queries with explicit PK completion matching
	// pagination's rule: missing PK columns appended in PK definition order
	// with lastDesc (ASC NULLS LAST when !lastDesc, DESC NULLS FIRST when lastDesc).
	pkDir := " ASC NULLS LAST"
	if lastDesc {
		pkDir = " DESC NULLS FIRST"
	}
	refIdx := q[0]
	refPlain := q[1]
	if tb.keyLink != "" {
		// Indexed t3 has PRIMARY KEY (o, id). Because t.o.id is a path expression
		// (not a bare column slot), bind auto-completes t.o (ordered by its INT64
		// target key) and t.id unless already present by slot.
		if !seen[tb.keyLink] {
			refIdx += ", t." + tb.keyLink + ".id" + pkDir
		}
		if !seen["id"] {
			refIdx += ", t.id" + pkDir
		}
	} else {
		if !seen["id"] {
			refIdx += ", t.id" + pkDir
		}
	}
	if !seen["id"] {
		refPlain += ", t.id" + pkDir
	}

	return PaginatedTwin{
		Indexed:    q[0],
		Plain:      q[1],
		RefIndexed: refIdx,
		RefPlain:   refPlain,
		SameOrder:  tb.keyLink == "" || seen["id"],
	}
}
