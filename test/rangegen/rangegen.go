// Package rangegen makes tables, rows, and statements for the check that
// the ranges that EXPLAIN shows agree with the conflicts of a transaction.
//
// It knows the rule of the specification for the conditions that narrow the
// range of a read, and shares no code with the server. A statement keeps
// each term of its conditions with its meaning. From the range columns that
// EXPLAIN shows for each read, Conflicts says whether a write of a row
// conflicts with a transaction that ran the statement: the row before the
// write or the row after it meets every condition on those columns that has
// a form that narrows a range, for some read of its table. A read by the
// primary key reads the rows of its range, and a read by an index reads the
// entries of its range and the rows of those entries, so both conflict
// with a write that changes a row of the range, or brings one into it. The
// writes change the column of the indexes, so a write of a row in the range
// of an index writes an entry in it, also when the read did not reach the
// row.
package rangegen

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// Kind is the kind of a column of a primary key, or of the column x.
type Kind int

// The kinds of the columns of the keys.
const (
	Int64 Kind = iota
	String
	// Decimal is DECIMAL(3, 1).
	Decimal
)

// typeNames holds the name of the type of each kind.
var typeNames = [...]string{Int64: "INT64", String: "STRING", Decimal: "DECIMAL(3, 1)"}

// Value is a value of a column of a key, or NULL. A DECIMAL holds its value
// in hundredths, so that a constant can have more digits after the point
// than the column.
type Value struct {
	Kind Kind
	Null bool
	// Int is the value of an INT64, and the hundredths of a DECIMAL.
	Int int64
	// Str is the value of a STRING.
	Str string
}

// SQL returns v as a literal.
func (v Value) SQL() string {
	switch {
	case v.Null:
		return "NULL"
	case v.Kind == String:
		return "'" + v.Str + "'"
	case v.Kind == Decimal:
		return v.Text()
	}
	return strconv.FormatInt(v.Int, 10)
}

// Text returns the text of a DECIMAL: its digits, with one digit after the
// point, or two when the hundredths need them.
func (v Value) Text() string {
	n, sign := v.Int, ""
	if n < 0 {
		n, sign = -n, "-"
	}
	if n%10 == 0 {
		return fmt.Sprintf("%s%d.%d", sign, n/100, n%100/10)
	}
	return fmt.Sprintf("%s%d.%02d", sign, n/100, n%100)
}

// compare returns the order of a and b, two values of one kind that are not
// NULL.
func compare(a, b Value) int {
	if a.Kind == String {
		return strings.Compare(a.Str, b.Str)
	}
	switch {
	case a.Int < b.Int:
		return -1
	case a.Int > b.Int:
		return 1
	}
	return 0
}

// The values of the columns of the keys of the rows of each kind, and the
// constants of the conditions besides them. A constant of a DECIMAL can have
// a second digit after the point, which no row has: it is between two
// values of the column that are next to each other.
var (
	domains = [...][]Value{
		Int64:   ints(-1, 0, 1, 2, 3),
		String:  strs("a", "b", "c"),
		Decimal: decs(-10, 0, 10, 20, 50),
	}
	constants = [...][]Value{
		Int64:   ints(-2, 4),
		String:  strs("", "aa", "bb", "d"),
		Decimal: decs(-6, -4, 4, 6, 15, 16, 34),
	}
)

func ints(ns ...int64) []Value {
	vs := make([]Value, len(ns))
	for i, n := range ns {
		vs[i] = Value{Kind: Int64, Int: n}
	}
	return vs
}

func strs(ss ...string) []Value {
	vs := make([]Value, len(ss))
	for i, s := range ss {
		vs[i] = Value{Kind: String, Str: s}
	}
	return vs
}

func decs(ns ...int64) []Value {
	vs := make([]Value, len(ns))
	for i, n := range ns {
		vs[i] = Value{Kind: Decimal, Int: n}
	}
	return vs
}

// Table is a generated table: the columns of its primary key, k0, k1, and so
// on, the column x of the kind X, which allows NULL, and the column v
// INT64, with the unique constraints Uniques and the indexes Indexes. A row
// of the table holds the values of its columns in this order: the column i
// of a row is the column i of the key, and the column len(Key) is x.
type Table struct {
	Name    string
	Key     []Kind
	X       Kind
	Uniques []Index
	Indexes []Index
}

// Index is a unique constraint or an index of a generated table: its name,
// and the positions of its columns in a row, each in descending order when
// its element of Desc is true. A unique constraint has no column in
// descending order.
type Index struct {
	Name    string
	Columns []int
	Desc    []bool
}

// Column returns the name of the column i of a row of t.
func (t Table) Column(i int) string {
	if i == len(t.Key) {
		return "x"
	}
	return "k" + strconv.Itoa(i)
}

// kind returns the kind of the column i of a row of t.
func (t Table) kind(i int) Kind {
	if i == len(t.Key) {
		return t.X
	}
	return t.Key[i]
}

// KeyColumns returns the names of the columns of the key of t that EXPLAIN
// names with keyType and name: the primary key, or an index of t. ok is
// false when t has no such key.
func (t Table) KeyColumns(keyType, name string) (cols []string, ok bool) {
	if keyType == "PRIMARY KEY" {
		for i := range t.Key {
			cols = append(cols, t.Column(i))
		}
		return cols, true
	}
	keys := t.Indexes
	if keyType == "UNIQUE" {
		keys = t.Uniques
	} else if keyType != "INDEX" {
		return nil, false
	}
	for _, ix := range keys {
		if ix.Name == name {
			for _, c := range ix.Columns {
				cols = append(cols, t.Column(c))
			}
			return cols, true
		}
	}
	return nil, false
}

// Create returns the CREATE TABLE of t with its inline indexes.
func (t Table) Create() []string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + t.Name + " (")
	names := make([]string, len(t.Key))
	for i, k := range t.Key {
		names[i] = t.Column(i)
		b.WriteString(names[i] + " " + typeNames[k] + ", ")
	}
	b.WriteString("x Nullable(" + typeNames[t.X] + "), v INT64, PRIMARY KEY (" + strings.Join(names, ", ") + ")")
	for _, u := range t.Uniques {
		cols := make([]string, len(u.Columns))
		for i, c := range u.Columns {
			cols[i] = t.Column(c)
		}
		b.WriteString(", CONSTRAINT " + u.Name + " UNIQUE (" + strings.Join(cols, ", ") + ")")
	}
	for _, ix := range t.Indexes {
		b.WriteString(", INDEX (" + t.Column(ix.Columns[0]) + ")")
	}
	b.WriteString(")")
	return []string{b.String()}
}

// Insert returns the INSERT of the row of t with the values row of the key
// and of x.
func (t Table) Insert(row []Value) string {
	cols := make([]string, len(row))
	vs := make([]string, len(row))
	for i, v := range row {
		cols[i] = t.Column(i)
		vs[i] = v.SQL()
	}
	return "INSERT INTO " + t.Name + " (" + strings.Join(cols, ", ") + ", v) VALUES (" + strings.Join(vs, ", ") + ", 0)"
}

// Update returns the UPDATE of the row of t with the key key, which writes x
// into the column x.
func (t Table) Update(key []Value, x Value) string {
	conds := make([]string, len(key))
	for i, v := range key {
		conds[i] = t.Column(i) + " = " + v.SQL()
	}
	return "UPDATE " + t.Name + " SET v = v + 1, x = " + x.SQL() + " WHERE " + strings.Join(conds, " AND ")
}

// SelectRows returns the SELECT of the rows of t: the columns of the key,
// x, and then v.
func (t Table) SelectRows() string {
	names := make([]string, len(t.Key))
	for i := range t.Key {
		names[i] = t.Column(i)
	}
	return "SELECT " + strings.Join(names, ", ") + ", x, v FROM " + t.Name
}

// Keys returns every key that a row of t can have: the product of the
// values of its columns.
func (t Table) Keys() [][]Value {
	keys := [][]Value{nil}
	for _, k := range t.Key {
		var next [][]Value
		for _, key := range keys {
			for _, v := range domains[k] {
				next = append(next, append(key[:len(key):len(key)], v))
			}
		}
		keys = next
	}
	return keys
}

// Gen makes tables, rows, and statements from a source of random numbers.
type Gen struct {
	r *rand.Rand
}

// New returns a Gen that takes its choices from r.
func New(r *rand.Rand) *Gen { return &Gen{r: r} }

// Tables returns a table for each kind, named g0, g1, and so on, each with a
// primary key of one to three columns, and a single-column index on x. The
// first column of the key of each table has its kind, so that the ranges of
// every kind start a key. Half of the tables have the unique constraint u0 on
// x and then the columns of the key, which no two rows break, as the primary
// key holds them apart.
func (g *Gen) Tables() []Table {
	ts := make([]Table, len(typeNames))
	for i := range ts {
		ts[i] = Table{Name: "g" + strconv.Itoa(i), Key: []Kind{Kind(i)}, X: Kind(g.r.IntN(len(typeNames)))}
		for range g.r.IntN(3) {
			ts[i].Key = append(ts[i].Key, Kind(g.r.IntN(len(typeNames))))
		}
		ts[i].Indexes = append(ts[i].Indexes, Index{
			Name:    "x",
			Columns: []int{len(ts[i].Key)},
			Desc:    []bool{false},
		})
		if g.r.IntN(2) == 0 {
			u := Index{Name: "u0", Columns: []int{len(ts[i].Key)}, Desc: []bool{false}}
			for c := range ts[i].Key {
				u.Columns = append(u.Columns, c)
				u.Desc = append(u.Desc, false)
			}
			ts[i].Uniques = append(ts[i].Uniques, u)
		}
	}
	return ts
}

// Rows returns some of the keys of t, each with a value of x.
func (g *Gen) Rows(t Table) [][]Value {
	var rows [][]Value
	for _, key := range t.Keys() {
		if g.r.IntN(3) == 0 {
			rows = append(rows, append(key[:len(key):len(key)], g.X(t, nil)))
		}
	}
	return rows
}

// X returns a value of x for a row of t: a value of the domain of its kind,
// or NULL for one of four values. The value is not the value of x of the row
// old, when old is not nil.
func (g *Gen) X(t Table, old []Value) Value {
	for {
		v := Value{Kind: t.X, Null: true}
		if g.r.IntN(4) != 0 {
			v = g.pick(domains[t.X])
		}
		if old == nil {
			return v
		}
		if o := old[len(t.Key)]; v.Null != o.Null || !v.Null && compare(v, o) != 0 {
			return v
		}
	}
}

// Statement is a generated statement on the tables, with the meaning of
// the terms of its conditions.
type Statement struct {
	SQL    string
	Params []Value
	// Tables are the tables that the statement reads, in the order of the
	// text: the table of FROM, and the table of the subquery of the last
	// term of WHERE when it has one.
	Tables []Table
	terms  []term
}

// term is a term of the outermost AND of WHERE, or of the WHERE of the
// subquery.
type term struct {
	// sub is true for a term of the WHERE of the subquery, which reads the
	// second table. A term of the outer WHERE reads the first table alone:
	// the statement evaluates the subquery, after the terms before it, only
	// for a row of the first table for which they are all TRUE.
	sub bool
	// narrow is true when the term has a form that narrows a range: it
	// compares the column col of a row of the table of the item item, a
	// column of the key or x, with constants, parameters, or columns of the
	// first table.
	narrow    bool
	item, col int
	// value returns the value of the term for the row row of the item, and
	// the row first of the first table. A row holds the values of the
	// columns of the key, of x, and then of v. The key and x alone are
	// enough for a term that narrows a range.
	value func(row, first []Value) truth
}

// truth is a value of the logic of SQL: FALSE, UNKNOWN, or TRUE, in their
// order, so that AND is the least of two values, and OR the greatest.
type truth int

const (
	isFalse truth = iota
	isUnknown
	isTrue
)

// not returns NOT t.
func not(t truth) truth { return isTrue - t }

// compared returns the truth of the comparison of a with b, which holds
// when holds is true for their order. It is UNKNOWN when one is NULL.
func compared(a, b Value, holds func(int) bool) truth {
	switch {
	case a.Null || b.Null:
		return isUnknown
	case holds(compare(a, b)):
		return isTrue
	}
	return isFalse
}

// Conflicts reports whether a write that changes the row old of the table
// named table into the row next conflicts with a transaction that ran s,
// when EXPLAIN shows the range columns cols for each read of s, in their
// order, and the tables held the rows rows, by their names, when s ran. old
// is nil for a write that inserts next. A row holds the values of the key
// and of x. The write conflicts when old or next is in the range of a read
// of the table: it meets each term that narrows the read on a column of
// cols. The second table is read for each row of the first table in the
// range of the first read for which each term of the outer WHERE is TRUE.
//
// The rule of the evaluation of AND says that a term after a FALSE term
// gives no error, and not whether the statement reads the table of its
// subquery, so certain is false when a row of the write is in the range of
// the second table for rows that the terms before the subquery remove
// alone: the write may conflict, or not.
func (s *Statement) Conflicts(table string, old, next []Value, cols [][]string, rows map[string][][]Value) (conflict, certain bool) {
	written := [][]Value{next}
	if old != nil {
		written = append(written, old)
	}
	in := func(item int, first []Value) bool {
		return slices.ContainsFunc(written, func(row []Value) bool { return s.narrowed(item, cols[item], row, first) })
	}
	inAnyLeaf := func(item int, first []Value) bool {
		if !slices.Equal(cols[item], []string{"x"}) {
			return false
		}
		return slices.ContainsFunc(written, func(row []Value) bool {
			for _, tm := range s.terms {
				if tm.narrow && tm.item == item && s.Tables[item].Column(tm.col) == "x" && tm.value(row, first) == isTrue {
					return true
				}
			}
			return false
		})
	}
	maybe := false
	for i, t := range s.Tables {
		if t.Name != table {
			continue
		}
		if i == 0 {
			if in(0, nil) {
				return true, true
			}
			if inAnyLeaf(0, nil) {
				maybe = true
			}
			continue
		}
		if i != 1 {
			continue
		}
		for _, first := range rows[s.Tables[0].Name] {
			if !s.narrowed(0, cols[0], first, nil) {
				continue
			}
			if !in(1, first) {
				if inAnyLeaf(1, first) {
					maybe = true
				}
				continue
			}
			if s.kept(first) {
				return true, true
			}
			maybe = true
		}
	}
	return false, !maybe
}

// kept reports whether each term of the outer WHERE is TRUE for the row
// first of the first table, so that the statement runs the subquery for it.
func (s *Statement) kept(first []Value) bool {
	return !slices.ContainsFunc(s.terms, func(t term) bool { return !t.sub && t.value(first, nil) != isTrue })
}

// narrowed reports whether the row row of the table of the item item meets
// each term that narrows its read on a column of cols, for the row first of
// the first table.
func (s *Statement) narrowed(item int, cols []string, row, first []Value) bool {
	for _, t := range s.terms {
		if !t.narrow || t.item != item || !slices.Contains(cols, s.Tables[item].Column(t.col)) {
			continue
		}
		if t.value(row, first) != isTrue {
			return false
		}
	}
	return true
}

// Statement returns a statement on the tables ts: a SELECT, an UPDATE, or
// a DELETE of one table, or a SELECT of one table whose last term of WHERE
// has a subquery that reads a second table, at times at the values of the
// row of the first.
func (g *Gen) Statement(ts []Table) *Statement {
	s := &Statement{}
	if g.r.IntN(2) == 0 {
		t := ts[g.r.IntN(len(ts))]
		s.Tables = []Table{t}
		where := g.where(s, func() int { return 0 }, false)
		switch g.r.IntN(4) {
		case 0:
			s.SQL = "UPDATE " + t.Name + " SET v = v + 1" + where
		case 1:
			s.SQL = "DELETE FROM " + t.Name + where
		default:
			// ORDER BY the first column of the key, ascending, gives the
			// rows of a read by the primary key in the order of the scan, so
			// that LIMIT can stop it.
			s.SQL = "SELECT * FROM " + t.Name + where
			switch g.r.IntN(4) {
			case 0:
				s.SQL += " ORDER BY " + t.Column(0)
			case 1:
				s.SQL += " ORDER BY " + t.Column(g.r.IntN(len(t.Key)+1)) + []string{"", " DESC"}[g.r.IntN(2)]
			}
			if g.r.IntN(2) == 0 {
				s.SQL += " LIMIT " + strconv.Itoa(1+g.r.IntN(2))
			}
		}
		return s
	}
	a, b := ts[g.r.IntN(len(ts))], ts[g.r.IntN(len(ts))]
	s.Tables = []Table{a, b}
	where := g.where(s, func() int { return 0 }, true)
	if where == "" {
		where = " WHERE "
	} else {
		where += " AND "
	}
	// count(*) is never NULL, so the last term is TRUE: it reads the second
	// table, and removes no row.
	s.SQL = "SELECT * FROM " + a.Name + " AS a" + where + "(SELECT count(*) FROM " + b.Name + " AS b" + g.sub(s) + ") >= 0"
	return s
}

// sub returns the WHERE of the subquery of s, or nothing: terms on the
// second table, whose values can read the row of the first.
func (g *Gen) sub(s *Statement) string {
	var conds []string
	for range g.r.IntN(3) {
		conds = append(conds, g.term(s, 1, true, true))
	}
	if len(conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conds, " AND ")
}

// where returns the WHERE of s, or nothing: terms on the item that item
// gives. The columns have the names of the aliases a and b when aliased is
// true.
func (g *Gen) where(s *Statement, item func() int, aliased bool) string {
	var conds []string
	for range g.r.IntN(4) {
		conds = append(conds, g.term(s, item(), false, aliased))
	}
	if len(conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conds, " AND ")
}

// operand is a value of a condition: its text, and its value for the key
// first of the row of the first table.
type operand struct {
	sql   string
	value func(first []Value) Value
}

// term adds a term on the table of the item item of s to s, and returns its
// text. sub is true for a term of the WHERE of the subquery.
func (g *Gen) term(s *Statement, item int, sub, aliased bool) string {
	t := s.Tables[item]
	name := func(col string) string {
		if aliased {
			return string(rune('a'+item)) + "." + col
		}
		return col
	}
	if g.r.IntN(6) == 0 {
		// A condition on the column v narrows nothing.
		v := len(t.Key) + 1
		n := Value{Kind: Int64, Int: int64(g.r.IntN(2))}
		ops := []struct {
			sql   string
			value func(row []Value) truth
		}{
			{" = " + n.SQL(), func(row []Value) truth { return compared(row[v], n, func(c int) bool { return c == 0 }) }},
			{" >= " + n.SQL(), func(row []Value) truth { return compared(row[v], n, func(c int) bool { return c >= 0 }) }},
			{" IS NOT NULL", func([]Value) truth { return isTrue }},
		}
		op := ops[g.r.IntN(len(ops))]
		s.terms = append(s.terms, term{sub: sub, item: item, value: func(row, _ []Value) truth { return op.value(row) }})
		return name("v") + op.sql
	}
	// The first column of the key starts every range of the primary key, and
	// x starts most indexes, so most terms are on one of them.
	col := 0
	switch g.r.IntN(5) {
	case 0, 1:
		col = len(t.Key)
	case 2:
		col = g.r.IntN(len(t.Key) + 1)
	}
	kind := t.kind(col)
	c := name(t.Column(col))
	x := func() operand { return g.operand(s, item, kind) }
	tm := term{sub: sub, item: item, col: col, narrow: true}
	// cmp returns the truth of the comparison of the column with o, which
	// holds when holds is true for their order.
	cmp := func(o operand, holds func(int) bool) func(row, first []Value) truth {
		return func(row, first []Value) truth { return compared(row[col], o.value(first), holds) }
	}
	eq := func(c int) bool { return c == 0 }
	in := func(list []operand) func(row, first []Value) truth {
		return func(row, first []Value) truth {
			t := isFalse
			for _, o := range list {
				t = max(t, cmp(o, eq)(row, first))
			}
			return t
		}
	}
	// between returns the truth of BETWEEN lo AND hi, which is UNKNOWN
	// when an operand is NULL, also when one comparison is FALSE.
	between := func(lo, hi operand) func(row, first []Value) truth {
		return func(row, first []Value) truth {
			if row[col].Null || lo.value(first).Null || hi.value(first).Null {
				return isUnknown
			}
			return min(cmp(lo, func(c int) bool { return c >= 0 })(row, first), cmp(hi, func(c int) bool { return c <= 0 })(row, first))
		}
	}
	var sql string
	compare := func(op string, holds func(int) bool) {
		v := x()
		if g.r.IntN(2) == 0 {
			sql = c + " " + op + " " + v.sql
		} else {
			sql = v.sql + " " + flipped[op] + " " + c
		}
		tm.value = cmp(v, holds)
	}
	switch g.r.IntN(14) {
	case 0, 1, 2:
		compare("=", eq)
	case 3, 4, 5:
		list := make([]operand, 1+g.r.IntN(4))
		texts := make([]string, len(list))
		for i := range list {
			list[i] = x()
			texts[i] = list[i].sql
		}
		sql = c + " IN (" + strings.Join(texts, ", ") + ")"
		tm.value = in(list)
	case 6, 7, 8:
		ops := []string{"<", "<=", ">", ">="}
		op := ops[g.r.IntN(len(ops))]
		compare(op, map[string]func(int) bool{
			"<":  func(c int) bool { return c < 0 },
			"<=": func(c int) bool { return c <= 0 },
			">":  func(c int) bool { return c > 0 },
			">=": func(c int) bool { return c >= 0 },
		}[op])
	case 9:
		lo, hi := x(), x()
		sql = c + " BETWEEN " + lo.sql + " AND " + hi.sql
		tm.value = between(lo, hi)
	case 10:
		// No column of a key is NULL, and x can be.
		sql = c + " IS NULL"
		tm.value = func(row, _ []Value) truth {
			if row[col].Null {
				return isTrue
			}
			return isFalse
		}
	default:
		// A form that narrows nothing. The operands are made in the order
		// of the text, which numbers the parameters.
		tm.narrow = false
		switch g.r.IntN(6) {
		case 0:
			v := x()
			sql = c + " != " + v.sql
			tm.value = cmp(v, func(c int) bool { return c != 0 })
		case 1:
			v, w := x(), x()
			sql = c + " NOT IN (" + v.sql + ", " + w.sql + ")"
			f := in([]operand{v, w})
			tm.value = func(row, first []Value) truth { return not(f(row, first)) }
		case 2:
			sql = c + " IS NOT NULL"
			tm.value = func(row, _ []Value) truth {
				if row[col].Null {
					return isFalse
				}
				return isTrue
			}
		case 3:
			v := x()
			vc := len(t.Key) + 1
			sql = "NOT (" + c + " = " + v.sql + " AND " + name("v") + " >= 0)"
			f := cmp(v, eq)
			tm.value = func(row, first []Value) truth {
				vCond := compared(row[vc], Value{Kind: Int64, Int: 0}, func(c int) bool { return c >= 0 })
				return not(min(f(row, first), vCond))
			}
		case 4:
			v := x()
			vc := len(t.Key) + 1
			sql = "(" + c + " = " + v.sql + " OR " + name("v") + " = 0)"
			f := cmp(v, eq)
			tm.value = func(row, first []Value) truth {
				vCond := compared(row[vc], Value{Kind: Int64, Int: 0}, func(c int) bool { return c == 0 })
				return max(f(row, first), vCond)
			}
		default:
			v, w := x(), x()
			sql = c + " NOT BETWEEN " + v.sql + " AND " + w.sql
			f := between(v, w)
			tm.value = func(row, first []Value) truth { return not(f(row, first)) }
		}
	}
	s.terms = append(s.terms, tm)
	return sql
}

// flipped holds the operator that compares b with a, for each operator that
// compares a with b.
var flipped = map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}

// operand returns a value of the kind kind for a condition on the table of
// the item item of s: a literal, NULL, a parameter, which it adds to s, or
// a column of the key or x of the first table when item is the second.
func (g *Gen) operand(s *Statement, item int, kind Kind) operand {
	if item == 1 {
		first := s.Tables[0]
		var cols []int
		for i := range len(first.Key) + 1 {
			if first.kind(i) == kind {
				cols = append(cols, i)
			}
		}
		if len(cols) > 0 && g.r.IntN(3) == 0 {
			col := cols[g.r.IntN(len(cols))]
			return operand{sql: "a." + first.Column(col), value: func(first []Value) Value { return first[col] }}
		}
	}
	switch n := g.r.IntN(40); {
	case n == 0:
		return fixed("NULL", Value{Kind: kind, Null: true})
	case n < 8:
		// A parameter of a DECIMAL has the digits of the column, so that it
		// takes the type of the column.
		v := g.pick(domains[kind])
		s.Params = append(s.Params, v)
		return fixed("?", v)
	case n < 16:
		v := g.pick(constants[kind])
		return fixed(v.SQL(), v)
	}
	v := g.pick(domains[kind])
	return fixed(v.SQL(), v)
}

// fixed returns the operand with the text sql and the value v.
func fixed(sql string, v Value) operand {
	return operand{sql: sql, value: func([]Value) Value { return v }}
}

// pick returns one of vs.
func (g *Gen) pick(vs []Value) Value { return vs[g.r.IntN(len(vs))] }
