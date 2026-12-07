// Package rangegen makes multi-index tables, rows, and statements for checking
// that the rows returned by EXPLAIN agree with actual OCC read-write conflicts.
//
// It knows the specification rules for narrowing conditions across primary
// keys, UNIQUE constraints, and single-column bitmap indexes (including AND,
// OR, NOT, and ORDER BY on a separate indexed column), and shares no code with
// the server. From the EXPLAIN rows for each table read, Conflicts reports
// whether a write conflicts, whether the outcome is certain, and which
// (key_type, key_name) entries from EXPLAIN can report the TX_CONFLICT.
package rangegen

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// Kind is the kind of a column of a primary key or of an indexed column.
type Kind int

// The kinds of the columns of the keys and indexes.
const (
	Int64 Kind = iota
	String
	// Decimal is DECIMAL(3, 1).
	Decimal
	// StringArray is Array(STRING) (non-null).
	StringArray
)

// scalarKinds is the number of scalar column kinds usable in primary keys.
const scalarKinds = 3

// typeNames holds the name of the type of each kind.
var typeNames = [...]string{Int64: "INT64", String: "STRING", Decimal: "DECIMAL(3, 1)", StringArray: "Array(STRING)"}

// Value is a value of a column of a key or index, or NULL. A DECIMAL holds its
// value in hundredths, so that a constant can have more digits after the point
// than the column.
type Value struct {
	Kind Kind
	Null bool
	// Int is the value of an INT64, and the hundredths of a DECIMAL.
	Int int64
	// Str is the value of a STRING.
	Str string
	// Elems holds the elements of a StringArray.
	Elems []string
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
	case v.Kind == StringArray:
		if len(v.Elems) == 0 {
			return "CAST(ARRAY[] AS Array(STRING))"
		}
		parts := make([]string, len(v.Elems))
		for i, s := range v.Elems {
			parts[i] = "'" + s + "'"
		}
		return "ARRAY[" + strings.Join(parts, ", ") + "]"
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

// Equal reports whether a and b represent the same column value (treating two
// NULLs as equal for change detection).
func (a Value) Equal(b Value) bool {
	return valuesEqual(a, b)
}

// valuesEqual reports whether a and b represent the same column value (treating
// two NULLs as equal for change detection).
func valuesEqual(a, b Value) bool {
	if a.Kind == StringArray || b.Kind == StringArray {
		return a.Kind == b.Kind && slices.Equal(a.Elems, b.Elems)
	}
	if a.Null || b.Null {
		return a.Null == b.Null
	}
	return compare(a, b) == 0
}

// distinctElems returns the sorted distinct elements of a StringArray value.
func distinctElems(v Value) []string {
	if len(v.Elems) == 0 {
		return nil
	}
	out := slices.Clone(v.Elems)
	slices.Sort(out)
	return slices.Compact(out)
}

// changedArrayElems returns the sorted distinct elements present in exactly one
// of old and next (the forward 0x00 bitmap keys written by UPDATE).
func changedArrayElems(old, next Value) []string {
	a, b := distinctElems(old), distinctElems(next)
	var out []string
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch strings.Compare(a[i], b[j]) {
		case 0:
			i++
			j++
		case -1:
			out = append(out, a[i])
			i++
		default:
			out = append(out, b[j])
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

// The values of the columns of the keys and indexes of the rows of each kind,
// and the constants of the conditions besides them. A constant of a DECIMAL
// can have a second digit after the point, which no row has: it is between two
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
	tagDomain    = []string{"p", "q", "r"}
	tagConstants = []string{"p", "q", "r", "s"}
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

// ExtraCols is the number of indexed extra columns (x, y, z, tags) on each table.
const ExtraCols = 4

// scalarExtraCols is the number of nullable scalar indexed columns (x, y, z).
const scalarExtraCols = 3

// Table is a generated table: primary key columns k0, k1, ..., three nullable
// scalar indexed columns x, y, z, an indexed Array(STRING) column tags, and an
// unindexed column v INT64, with unique constraints Uniques and inline
// single-column indexes Indexes. A row holds columns in order:
// [k0.., x, y, z, tags, v] (or without v for write payloads).
type Table struct {
	Name    string
	Key     []Kind
	Extra   [ExtraCols]Kind
	Uniques []Index
	Indexes []Index
}

// Index is a unique constraint or a single-column inline index of a table.
type Index struct {
	Name    string
	Columns []int
}

// sameEntry reports whether the rows old and next have the same values in
// the columns of the unique constraint name of t, so that the entry of the
// row does not change.
func (t Table) sameEntry(name string, old, next []Value) bool {
	for _, u := range t.Uniques {
		if u.Name != name {
			continue
		}
		for _, c := range u.Columns {
			if !valuesEqual(old[c], next[c]) {
				return false
			}
		}
		return true
	}
	return false
}

// Column returns the name of column i of a row of t.
func (t Table) Column(i int) string {
	switch i - len(t.Key) {
	case 0:
		return "x"
	case 1:
		return "y"
	case 2:
		return "z"
	case 3:
		return "tags"
	case 4:
		return "v"
	default:
		return "k" + strconv.Itoa(i)
	}
}

// ColIndex returns the column index of name in t, or -1 if absent.
func (t Table) ColIndex(name string) int {
	for i := range len(t.Key) + ExtraCols + 1 {
		if t.Column(i) == name {
			return i
		}
	}
	return -1
}

// kind returns the kind of column i of a row of t.
func (t Table) kind(i int) Kind {
	if i >= len(t.Key) && i < len(t.Key)+ExtraCols {
		return t.Extra[i-len(t.Key)]
	}
	if i == len(t.Key)+ExtraCols {
		return Int64
	}
	return t.Key[i]
}

// IndexedColumns returns the set of column indexes of t that have a single-
// column inline INDEX.
func (t Table) IndexedColumns() map[int]bool {
	out := make(map[int]bool, len(t.Indexes))
	for _, ix := range t.Indexes {
		if len(ix.Columns) == 1 {
			out[ix.Columns[0]] = true
		}
	}
	return out
}

// KeyColumns returns the names of the columns of the key of t that EXPLAIN
// names with keyType and name. ok is false when t has no such key.
func (t Table) KeyColumns(keyType, name string) (cols []string, ok bool) {
	if keyType == "PRIMARY_KEY" {
		if name != "" {
			return nil, false
		}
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

// Create returns the CREATE TABLE statement of t with its inline indexes.
func (t Table) Create() []string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + t.Name + " (")
	names := make([]string, len(t.Key))
	for i, k := range t.Key {
		names[i] = t.Column(i)
		b.WriteString(names[i] + " " + typeNames[k] + ", ")
	}
	for j := range ExtraCols {
		if t.Extra[j] == StringArray {
			b.WriteString(t.Column(len(t.Key)+j) + " " + typeNames[t.Extra[j]] + ", ")
		} else {
			b.WriteString(t.Column(len(t.Key)+j) + " Nullable(" + typeNames[t.Extra[j]] + "), ")
		}
	}
	b.WriteString("v INT64, PRIMARY KEY (" + strings.Join(names, ", ") + ")")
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

// Insert returns the INSERT of the row of t with values [k0.., x, y, z].
func (t Table) Insert(row []Value) string {
	cols := make([]string, len(row))
	vs := make([]string, len(row))
	for i, v := range row {
		cols[i] = t.Column(i)
		vs[i] = v.SQL()
	}
	return "INSERT INTO " + t.Name + " (" + strings.Join(cols, ", ") + ", v) VALUES (" + strings.Join(vs, ", ") + ", 0)"
}

// Update returns the UPDATE of the row of t with primary key key, setting
// v = v + 1 and x, y, z to vals[0..2].
func (t Table) Update(key, vals []Value) string {
	conds := make([]string, len(key))
	for i, v := range key {
		conds[i] = t.Column(i) + " = " + v.SQL()
	}
	sets := make([]string, 0, ExtraCols+1)
	sets = append(sets, "v = v + 1")
	for j := range ExtraCols {
		sets = append(sets, t.Column(len(t.Key)+j)+" = "+vals[j].SQL())
	}
	return "UPDATE " + t.Name + " SET " + strings.Join(sets, ", ") + " WHERE " + strings.Join(conds, " AND ")
}

// SelectRows returns the SELECT of the rows of t: [k0.., x, y, z, v].
func (t Table) SelectRows() string {
	names := make([]string, 0, len(t.Key)+ExtraCols+1)
	for i := range len(t.Key) + ExtraCols + 1 {
		names = append(names, t.Column(i))
	}
	return "SELECT " + strings.Join(names, ", ") + " FROM " + t.Name
}

// Keys returns every primary key that a row of t can have.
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

// Tables returns one multi-index table for each scalar kind (g0, g1, g2). Each
// table has a 1-to-3-column primary key, single-column inline indexes on
// nullable scalar columns x, y, and z and on Array(STRING) column tags (plus
// an optional inline index on k1 for composite primary keys), and an optional
// UNIQUE constraint u0 on (x, k0...).
func (g *Gen) Tables() []Table {
	ts := make([]Table, scalarKinds)
	for i := range ts {
		extra := [ExtraCols]Kind{
			Kind(g.r.IntN(scalarKinds)),
			Kind(g.r.IntN(scalarKinds)),
			Kind(g.r.IntN(scalarKinds)),
			StringArray,
		}
		ts[i] = Table{Name: "g" + strconv.Itoa(i), Key: []Kind{Kind(i)}, Extra: extra}
		for range g.r.IntN(3) {
			ts[i].Key = append(ts[i].Key, Kind(g.r.IntN(scalarKinds)))
		}
		for j := range ExtraCols {
			col := len(ts[i].Key) + j
			ts[i].Indexes = append(ts[i].Indexes, Index{
				Name:    ts[i].Column(col),
				Columns: []int{col},
			})
		}
		if len(ts[i].Key) >= 2 && g.r.IntN(2) == 0 {
			ts[i].Indexes = append(ts[i].Indexes, Index{
				Name:    "k1",
				Columns: []int{1},
			})
		}
		if g.r.IntN(2) == 0 {
			u := Index{Name: "u0", Columns: []int{len(ts[i].Key)}}
			for c := range ts[i].Key {
				u.Columns = append(u.Columns, c)
			}
			ts[i].Uniques = append(ts[i].Uniques, u)
		}
	}
	return ts
}

// Rows returns some of the keys of t, each with values for x, y, and z.
func (g *Gen) Rows(t Table) [][]Value {
	var rows [][]Value
	for _, key := range t.Keys() {
		if g.r.IntN(3) == 0 {
			row := append(key[:len(key):len(key)], g.Extra(t, nil, -1)...)
			rows = append(rows, row)
		}
	}
	return rows
}

// Extra returns values [x, y, z, tags] for a row of t. When old is non-nil:
//   - changeIdx in 0..ExtraCols-1 changes only that extra column (keeping the others equal to old)
//   - changeIdx < 0 changes all extra columns to values distinct from old.
func (g *Gen) Extra(t Table, old []Value, changeIdx int) []Value {
	vals := make([]Value, ExtraCols)
	for j := range ExtraCols {
		kind := t.Extra[j]
		if old != nil && changeIdx >= 0 && changeIdx != j {
			vals[j] = old[len(t.Key)+j]
			continue
		}
		if kind == StringArray {
			for {
				v := g.randomTagArray(tagDomain)
				if old == nil || !slices.Equal(distinctElems(v), distinctElems(old[len(t.Key)+j])) {
					vals[j] = v
					break
				}
			}
			continue
		}
		for {
			v := Value{Kind: kind, Null: true}
			if g.r.IntN(4) != 0 {
				v = g.pick(domains[kind])
			}
			if old == nil || !valuesEqual(v, old[len(t.Key)+j]) {
				vals[j] = v
				break
			}
		}
	}
	return vals
}

func (g *Gen) randomTagArray(alphabet []string) Value {
	if g.r.IntN(4) == 0 {
		return Value{Kind: StringArray}
	}
	n := 1 + g.r.IntN(3)
	elems := make([]string, n)
	for i := range n {
		elems[i] = alphabet[g.r.IntN(len(alphabet))]
	}
	return Value{Kind: StringArray, Elems: elems}
}

// ExplainedRead is one EXPLAIN row for a table read.
type ExplainedRead struct {
	KeyType      string
	KeyName      string
	RangeColumns []string
}

// ConflictKey identifies the keyType and keyName reported by TX_CONFLICT.
type ConflictKey struct {
	KeyType string
	KeyName string
}

// inSubquery describes an uncorrelated a.<aCol> IN (SELECT b.<bCol> FROM b ...).
type inSubquery struct {
	aCol int
	bCol int
}

// dynamicIn holds the evaluated result set of an uncorrelated IN subquery for
// one Conflicts call.
type dynamicIn struct {
	vals    []Value
	hasNull bool
}

// Statement is a generated statement on the tables, with the structured meaning
// of its outer and subquery WHERE predicates.
type Statement struct {
	SQL      string
	Params   []Value
	Tables   []Table
	HasLimit bool
	IsSelect bool
	// orderBy is the column of ORDER BY of the statement, or empty.
	orderBy string
	outer   *exprNode
	sub     *exprNode
	inSub   *inSubquery
}

// truth is a value of 3-valued SQL logic: FALSE < UNKNOWN < TRUE, so AND is
// min and OR is max.
type truth int

const (
	isFalse truth = iota
	isUnknown
	isTrue
)

func not(t truth) truth { return isTrue - t }

func compared(a, b Value, holds func(int) bool) truth {
	switch {
	case a.Null || b.Null:
		return isUnknown
	case holds(compare(a, b)):
		return isTrue
	}
	return isFalse
}

type exprKind int

const (
	exprAnd exprKind = iota
	exprOr
	exprNot
	exprLeaf
)

type leafKind int

const (
	leafEq leafKind = iota
	leafIn
	leafInQuery
	leafRange
	leafBetween
	leafIsNull
	leafHas
	leafHasAny
	leafHasAll
	leafOther
)

type rangeBound struct {
	op        operand
	lower     bool
	inclusive bool
}

type exprNode struct {
	kind     exprKind
	children []*exprNode

	// Leaf fields:
	leaf      leafKind
	col       int
	narrow    bool
	evalFn    func(row, first []Value) truth
	evalDynFn func(row []Value, dyn *dynamicIn) truth
	touchFn   func(old, next, first []Value, inNot bool, dyn *dynamicIn) bool
	posSpanFn func(row, first []Value) bool
	compAllFn func(first []Value) bool
	bounds    []rangeBound // populated for leafRange and leafBetween
}

func (e *exprNode) eval(row, first []Value, dyn *dynamicIn) truth {
	if e == nil {
		return isTrue
	}
	switch e.kind {
	case exprAnd:
		res := isTrue
		for _, ch := range e.children {
			res = min(res, ch.eval(row, first, dyn))
		}
		return res
	case exprOr:
		res := isFalse
		for _, ch := range e.children {
			res = max(res, ch.eval(row, first, dyn))
		}
		return res
	case exprNot:
		return not(e.children[0].eval(row, first, dyn))
	case exprLeaf:
		if e.evalDynFn != nil {
			return e.evalDynFn(row, dyn)
		}
		return e.evalFn(row, first)
	}
	return isFalse
}

// topLevelLeaves flattens outermost AND children into a slice of nodes.
func topLevelLeaves(e *exprNode) []*exprNode {
	if e == nil {
		return nil
	}
	if e.kind == exprAnd {
		var out []*exprNode
		for _, ch := range e.children {
			out = append(out, topLevelLeaves(ch)...)
		}
		return out
	}
	return []*exprNode{e}
}

// narrowedPKOrUnique reports whether row satisfies every outermost narrowing
// leaf on cols.
func narrowedPKOrUnique(where *exprNode, t Table, cols []string, row, first []Value, dyn *dynamicIn) bool {
	for _, n := range topLevelLeaves(where) {
		if n.kind != exprLeaf || !n.narrow || !slices.Contains(cols, t.Column(n.col)) {
			continue
		}
		if n.eval(row, first, dyn) != isTrue {
			return false
		}
	}
	return true
}

// bmPlanNode mirrors the planner's extraction of a 3-valued bitmap predicate
// tree from exprNode, keeping only leaves on columns present in indexedCols.
type bmPlanNode struct {
	kind     exprKind
	children []*bmPlanNode
	leaf     *exprNode
	// mergedCol >= 0 when this node represents merged sibling range bounds on
	// mergedCol inside a non-negated AND.
	mergedCol    int
	mergedBounds []rangeBound
}

func extractBM(e *exprNode, indexed map[int]bool, exact bool) *bmPlanNode {
	if e == nil {
		return nil
	}
	switch e.kind {
	case exprAnd:
		var chs []*bmPlanNode
		for _, c := range e.children {
			b := extractBM(c, indexed, exact)
			if b == nil {
				if exact {
					return nil
				}
				continue
			}
			chs = append(chs, b)
		}
		if len(chs) == 0 {
			return nil
		}
		if !exact {
			chs = mergeSiblingRanges(chs)
		}
		if len(chs) == 1 {
			return chs[0]
		}
		return &bmPlanNode{kind: exprAnd, children: chs, mergedCol: -1}

	case exprOr:
		chs := make([]*bmPlanNode, 0, len(e.children))
		for _, c := range e.children {
			b := extractBM(c, indexed, exact)
			if b == nil {
				return nil
			}
			chs = append(chs, b)
		}
		if len(chs) == 1 {
			return chs[0]
		}
		return &bmPlanNode{kind: exprOr, children: chs, mergedCol: -1}

	case exprNot:
		b := extractBM(e.children[0], indexed, true)
		if b == nil {
			return nil
		}
		return &bmPlanNode{kind: exprNot, children: []*bmPlanNode{b}, mergedCol: -1}

	case exprLeaf:
		if !e.narrow || !indexed[e.col] {
			return nil
		}
		if e.leaf == leafBetween && exact {
			lo := &exprNode{
				kind:      exprLeaf,
				leaf:      leafRange,
				col:       e.col,
				narrow:    true,
				bounds:    e.bounds[:1],
				evalFn:    func(row, first []Value) truth { return evalBound(row[e.col], e.bounds[0], first) },
				posSpanFn: func(row, first []Value) bool { return evalBound(row[e.col], e.bounds[0], first) == isTrue },
				compAllFn: func(first []Value) bool { return !e.bounds[0].op.value(first).Null },
			}
			hi := &exprNode{
				kind:      exprLeaf,
				leaf:      leafRange,
				col:       e.col,
				narrow:    true,
				bounds:    e.bounds[1:2],
				evalFn:    func(row, first []Value) truth { return evalBound(row[e.col], e.bounds[1], first) },
				posSpanFn: func(row, first []Value) bool { return evalBound(row[e.col], e.bounds[1], first) == isTrue },
				compAllFn: func(first []Value) bool { return !e.bounds[1].op.value(first).Null },
			}
			return &bmPlanNode{
				kind: exprAnd,
				children: []*bmPlanNode{
					{kind: exprLeaf, leaf: lo, mergedCol: -1},
					{kind: exprLeaf, leaf: hi, mergedCol: -1},
				},
				mergedCol: -1,
			}
		}
		return &bmPlanNode{kind: exprLeaf, leaf: e, mergedCol: -1}
	}
	return nil
}

func mergeSiblingRanges(chs []*bmPlanNode) []*bmPlanNode {
	var out []*bmPlanNode
	byCol := map[int]*bmPlanNode{}
	for _, ch := range chs {
		if ch.kind != exprLeaf || ch.leaf == nil || (ch.leaf.leaf != leafRange && ch.leaf.leaf != leafBetween) {
			out = append(out, ch)
			continue
		}
		col := ch.leaf.col
		if prev, ok := byCol[col]; ok {
			prev.mergedBounds = append(prev.mergedBounds, ch.leaf.bounds...)
			continue
		}
		m := &bmPlanNode{
			kind:         exprLeaf,
			mergedCol:    col,
			mergedBounds: slices.Clone(ch.leaf.bounds),
		}
		byCol[col] = m
		out = append(out, m)
	}
	return out
}

func evalBound(v Value, b rangeBound, first []Value) truth {
	bv := b.op.value(first)
	if v.Null || bv.Null {
		return isUnknown
	}
	c := compare(v, bv)
	var ok bool
	switch {
	case b.lower && b.inclusive:
		ok = c >= 0
	case b.lower:
		ok = c > 0
	case b.inclusive:
		ok = c <= 0
	default:
		ok = c < 0
	}
	if ok {
		return isTrue
	}
	return isFalse
}

func (n *bmPlanNode) eval(row, first []Value, dyn *dynamicIn) truth {
	if n == nil {
		return isTrue
	}
	switch n.kind {
	case exprAnd:
		res := isTrue
		for _, ch := range n.children {
			res = min(res, ch.eval(row, first, dyn))
		}
		return res
	case exprOr:
		res := isFalse
		for _, ch := range n.children {
			res = max(res, ch.eval(row, first, dyn))
		}
		return res
	case exprNot:
		return not(n.children[0].eval(row, first, dyn))
	case exprLeaf:
		if n.mergedCol >= 0 {
			res := isTrue
			for _, b := range n.mergedBounds {
				res = min(res, evalBound(row[n.mergedCol], b, first))
			}
			return res
		}
		return n.leaf.eval(row, first, dyn)
	}
	return isFalse
}

// collectBitmapTouches records every indexed column whose scanned 0x00 (or
// row_id_map under NOT) span is touched by the write (old -> next).
func collectBitmapTouches(n *bmPlanNode, t Table, old, next, first []Value, inNot bool, dyn *dynamicIn, touched map[string]bool) {
	if n == nil {
		return
	}
	switch n.kind {
	case exprAnd, exprOr:
		for _, ch := range n.children {
			collectBitmapTouches(ch, t, old, next, first, inNot, dyn, touched)
		}
	case exprNot:
		collectBitmapTouches(n.children[0], t, old, next, first, !inNot, dyn, touched)
	case exprLeaf:
		var col int
		if n.mergedCol >= 0 {
			col = n.mergedCol
		} else {
			col = n.leaf.col
		}
		colName := t.Column(col)
		if n.mergedCol < 0 && n.leaf.touchFn != nil {
			if n.leaf.touchFn(old, next, first, inNot, dyn) {
				touched[colName] = true
			}
			return
		}
		// On same-PK UPDATE, 0x00 is written only when col's value changed.
		// On INSERT (old == nil), 0x00 and row_id_map are always written.
		writesCol := old == nil || !valuesEqual(old[col], next[col])
		if !writesCol {
			return
		}
		if n.mergedCol >= 0 {
			// Merged sibling ranges exist only when !inNot.
			if mergedRangeMatches(n.mergedBounds, next[col], first) || (old != nil && mergedRangeMatches(n.mergedBounds, old[col], first)) {
				touched[colName] = true
			}
			return
		}
		if inNot {
			if n.leaf.compAllFn(first) {
				touched[colName] = true
			}
			return
		}
		if n.leaf.posSpanFn(next, first) || (old != nil && n.leaf.posSpanFn(old, first)) {
			touched[colName] = true
		}
	}
}

func mergedRangeMatches(bs []rangeBound, v Value, first []Value) bool {
	if v.Null {
		return false
	}
	for _, b := range bs {
		if b.op.value(first).Null {
			return false
		}
		if evalBound(v, b, first) != isTrue {
			return false
		}
	}
	return true
}

// Conflicts reports whether a write changing row old into next on table
// conflicts with a transaction that ran s, given the EXPLAIN rows per table
// read (explained[item]) and the pre-write table rows. old is nil for INSERT.
// When conflict is true, wantKeys holds the (KeyType, KeyName) entries from
// EXPLAIN that can attribute the TX_CONFLICT.
func (s *Statement) Conflicts(table string, old, next []Value, explained [][]ExplainedRead, rows map[string][][]Value) (conflict, certain bool, wantKeys []ConflictKey) {
	addKey := func(keys *[]ConflictKey, k ConflictKey) {
		if !slices.Contains(*keys, k) {
			*keys = append(*keys, k)
		}
	}
	var dyn *dynamicIn
	if s.inSub != nil {
		d := &dynamicIn{}
		for _, brow := range rows[s.Tables[1].Name] {
			if s.sub.eval(brow, nil, nil) == isTrue {
				v := brow[s.inSub.bCol]
				if v.Null {
					d.hasNull = true
				} else {
					d.vals = append(d.vals, v)
				}
			}
		}
		dyn = d
	}
	// itemOutcome computes (hit, uncertain, keys) for reading item with first.
	itemOutcome := func(item int, first []Value) (hit, uncertain bool, keys []ConflictKey) {
		reads := explained[item]
		t := s.Tables[item]
		where := s.outer
		itemDyn := dyn
		if item == 1 {
			where = s.sub
			itemDyn = nil
		}
		if len(reads) == 1 && reads[0].KeyType != "INDEX" {
			// PRIMARY KEY or UNIQUE scan.
			r := reads[0]
			inOld := old != nil && narrowedPKOrUnique(where, t, r.RangeColumns, old, first, itemDyn)
			inNext := narrowedPKOrUnique(where, t, r.RangeColumns, next, first, itemDyn)
			if !inOld && !inNext {
				return false, false, nil
			}
			// The subquery may be covered by a UNIQUE index without reading
			// table_row. An update that keeps the entry of the row writes into
			// no range of the read of its unique constraint, and whether the
			// read conflicts with it is not a promise.
			if item == 1 && r.KeyType == "UNIQUE" && old != nil && t.sameEntry(r.KeyName, old, next) {
				return false, true, []ConflictKey{{KeyType: r.KeyType, KeyName: r.KeyName}}
			}
			return true, false, []ConflictKey{{KeyType: r.KeyType, KeyName: r.KeyName}}
		}
		if len(reads) == 1 && reads[0].KeyType == "INDEX" && len(reads[0].RangeColumns) == 0 {
			// Priority 3b: ORDER BY-only bitmap scan over 0x00 of reads[0].KeyName.
			if s.HasLimit && item == 0 {
				return false, true, []ConflictKey{{KeyType: "INDEX", KeyName: reads[0].KeyName}}
			}
			return true, false, []ConflictKey{{KeyType: "INDEX", KeyName: reads[0].KeyName}}
		}
		// Priority 2: single-column bitmap combination (plus optional ORDER BY
		// index(es) with empty RangeColumns).
		bmCols := map[int]bool{}
		for _, r := range reads {
			if r.KeyType == "INDEX" && len(r.RangeColumns) == 1 {
				if idx := t.ColIndex(r.KeyName); idx >= 0 {
					bmCols[idx] = true
				}
			}
		}
		bm := extractBM(where, bmCols, false)
		touched := map[string]bool{}
		collectBitmapTouches(bm, t, old, next, first, false, itemDyn, touched)
		for _, r := range reads {
			if touched[r.KeyName] {
				addKey(&keys, ConflictKey{KeyType: r.KeyType, KeyName: r.KeyName})
			}
		}
		if len(keys) > 0 {
			hit = true
		}
		// An UPDATE of an existing row that matched the bitmap WHERE changes
		// a row that the statement of item 0 returns or writes whole, so it
		// conflicts. The read of the row is attributed to reads[0], and the
		// read of the 0x01 reverse entry of the index of the column of ORDER
		// BY, when the column changed, to that index: the sort reads the
		// entry of each candidate row, also when the index narrows the
		// candidates. A subquery may be covered without reading table_row, so
		// whether it conflicts with an update that writes into none of its
		// ranges is not a promise.
		if old != nil && bm != nil && bm.eval(old, first, itemDyn) == isTrue {
			if !hit && (item == 1 || s.HasLimit) {
				// LIMIT or a covered subquery may stop before it reads the row
				// of old when no 0x00 span was touched; if it does read the
				// row, the conflict is attributed to reads[0].
				uncertain = true
				addKey(&keys, ConflictKey{KeyType: reads[0].KeyType, KeyName: reads[0].KeyName})
			} else {
				hit = true
				addKey(&keys, ConflictKey{KeyType: reads[0].KeyType, KeyName: reads[0].KeyName})
				for _, r := range reads {
					if item == 0 && r.KeyType == "INDEX" && r.KeyName == s.orderBy {
						col := t.ColIndex(r.KeyName)
						if col >= 0 && !valuesEqual(old[col], next[col]) {
							addKey(&keys, ConflictKey{KeyType: r.KeyType, KeyName: r.KeyName})
						}
					}
				}
			}
		}
		return hit, uncertain, keys
	}

	// outerReaches reports whether the outer scan (item 0) can reach row first.
	outerReaches := func(first []Value) bool {
		reads := explained[0]
		t := s.Tables[0]
		if len(reads) == 1 && reads[0].KeyType != "INDEX" {
			return narrowedPKOrUnique(s.outer, t, reads[0].RangeColumns, first, nil, dyn)
		}
		if len(reads) == 1 && reads[0].KeyType == "INDEX" && len(reads[0].RangeColumns) == 0 {
			return true
		}
		bmCols := map[int]bool{}
		for _, r := range reads {
			if r.KeyType == "INDEX" && len(r.RangeColumns) == 1 {
				if idx := t.ColIndex(r.KeyName); idx >= 0 {
					bmCols[idx] = true
				}
			}
		}
		bm := extractBM(s.outer, bmCols, false)
		return bm == nil || bm.eval(first, nil, dyn) == isTrue
	}

	// mayKeys holds the keys of the reads of the subquery that hit the write
	// for an outer row whose WHERE is not TRUE: AND evaluates its terms
	// until one is FALSE, so the subquery can run for the row. When the
	// statement conflicts, the conflict can name such a read.
	maybe := false
	var mayKeys []ConflictKey
	for i, t := range s.Tables {
		if t.Name != table {
			continue
		}
		if i == 0 {
			hit, unc, keys := itemOutcome(0, nil)
			if hit {
				for _, k := range keys {
					addKey(&wantKeys, k)
				}
				conflict = true
			}
			if unc {
				maybe = true
				for _, k := range keys {
					addKey(&mayKeys, k)
				}
			}
			continue
		}
		if i != 1 {
			continue
		}
		if s.inSub != nil {
			hit, unc, keys := itemOutcome(1, nil)
			if hit {
				for _, k := range keys {
					addKey(&wantKeys, k)
				}
				conflict = true
			}
			if unc {
				maybe = true
				for _, k := range keys {
					addKey(&mayKeys, k)
				}
			}
			continue
		}
		for _, first := range rows[s.Tables[0].Name] {
			if !outerReaches(first) {
				continue
			}
			hit, unc, keys := itemOutcome(1, first)
			if unc {
				maybe = true
				for _, k := range keys {
					addKey(&mayKeys, k)
				}
				continue
			}
			if !hit {
				continue
			}
			if s.outer.eval(first, nil, dyn) == isTrue {
				for _, k := range keys {
					addKey(&wantKeys, k)
				}
				conflict = true
			} else {
				maybe = true
				for _, k := range keys {
					addKey(&mayKeys, k)
				}
			}
		}
	}
	if conflict {
		for _, k := range mayKeys {
			addKey(&wantKeys, k)
		}
		return true, true, wantKeys
	}
	return false, !maybe, nil
}

// Statement returns a generated statement on the tables ts: SELECT, UPDATE, or
// DELETE of one table (including multi-condition AND/OR/NOT, Array bitmap
// has/has_any/has_all, and ORDER BY on a separate indexed column), SELECT with
// an uncorrelated col IN (SELECT ...) dynamic bitmap subquery, or SELECT with
// a correlated subquery reading a second table.
func (g *Gen) Statement(ts []Table) *Statement {
	s := &Statement{}
	switch g.r.IntN(6) {
	case 0, 1, 2, 3:
		t := ts[g.r.IntN(len(ts))]
		s.Tables = []Table{t}
		var whereSQL string
		if g.r.IntN(7) > 0 {
			whereSQL, s.outer = g.where(s, 0, false)
		}
		switch g.r.IntN(5) {
		case 0:
			s.SQL = "UPDATE " + t.Name + " SET v = v + 1" + whereSQL
		case 1:
			s.SQL = "DELETE FROM " + t.Name + whereSQL
		default:
			s.IsSelect = true
			s.SQL = "SELECT * FROM " + t.Name + whereSQL
			switch g.r.IntN(5) {
			case 0:
				s.orderBy = t.Column(0)
				s.SQL += " ORDER BY " + s.orderBy
			case 1, 2:
				// ORDER BY on a separate scalar indexed column (prefer z or y) with ASC/DESC and NULLS FIRST/LAST.
				ordCol := len(t.Key) + 2 // z
				if g.r.IntN(3) == 0 {
					ordCol = len(t.Key) + g.r.IntN(scalarExtraCols)
				}
				dir := []string{"", " ASC", " DESC"}[g.r.IntN(3)]
				nulls := []string{"", " NULLS FIRST", " NULLS LAST"}[g.r.IntN(3)]
				s.orderBy = t.Column(ordCol)
				s.SQL += " ORDER BY " + s.orderBy + dir + nulls
			}
			if whereSQL != "" && g.r.IntN(3) == 0 {
				s.SQL += " LIMIT " + strconv.Itoa(1+g.r.IntN(2))
				s.HasLimit = true
			}
		}
		return s

	case 4:
		// Uncorrelated a.<aCol> IN (SELECT b.<bCol> FROM b AS b WHERE <sub>)
		// dynamically narrowing a secondary scalar bitmap index on a.
		a, b := ts[g.r.IntN(len(ts))], ts[g.r.IntN(len(ts))]
		type pair struct{ aCol, bCol int }
		var pairs []pair
		for aj := range scalarExtraCols {
			ac := len(a.Key) + aj
			for bc := range len(b.Key) + scalarExtraCols {
				if a.kind(ac) == b.kind(bc) {
					pairs = append(pairs, pair{ac, bc})
				}
			}
		}
		if len(pairs) == 0 {
			b = a
			pairs = []pair{{len(a.Key), len(a.Key)}}
		}
		picked := pairs[g.r.IntN(len(pairs))]
		s.Tables = []Table{a, b}
		s.IsSelect = true
		s.inSub = &inSubquery{aCol: picked.aCol, bCol: picked.bCol}
		subSQL, sub := g.where(s, 1, true)
		s.sub = sub
		aCol := picked.aCol
		inSQL := "a." + a.Column(aCol) + " IN (SELECT b." + b.Column(picked.bCol) + " FROM " + b.Name + " AS b" + subSQL + ")"
		inNode := &exprNode{
			kind:   exprLeaf,
			leaf:   leafInQuery,
			col:    aCol,
			narrow: true,
			evalDynFn: func(row []Value, dyn *dynamicIn) truth {
				if dyn == nil || (len(dyn.vals) == 0 && !dyn.hasNull) {
					return isFalse
				}
				if row[aCol].Null {
					return isUnknown
				}
				for _, v := range dyn.vals {
					if compare(row[aCol], v) == 0 {
						return isTrue
					}
				}
				if dyn.hasNull {
					return isUnknown
				}
				return isFalse
			},
			touchFn: func(old, next, _ []Value, inNot bool, dyn *dynamicIn) bool {
				if dyn == nil {
					return false
				}
				if inNot {
					if dyn.hasNull {
						return false
					}
					if len(dyn.vals) == 0 {
						return old == nil
					}
					return old == nil || !valuesEqual(old[aCol], next[aCol])
				}
				if len(dyn.vals) == 0 {
					return false
				}
				if old != nil && valuesEqual(old[aCol], next[aCol]) {
					return false
				}
				matches := func(v Value) bool {
					if v.Null {
						return false
					}
					for _, dv := range dyn.vals {
						if compare(v, dv) == 0 {
							return true
						}
					}
					return false
				}
				return matches(next[aCol]) || (old != nil && matches(old[aCol]))
			},
		}
		outerSQL := inSQL
		s.outer = inNode
		if g.r.IntN(4) == 0 {
			outerSQL = "NOT (" + outerSQL + ")"
			s.outer = &exprNode{kind: exprNot, children: []*exprNode{inNode}}
		}
		if g.r.IntN(2) == 0 {
			// Combine with an indexed tags leaf so multi-index AND is exercised
			// without triggering Priority 1 PK/UNIQUE bypass.
			tagSQL, tagNode := g.arrayLeafExpr(s, 0, true)
			outerSQL = outerSQL + " AND " + tagSQL
			s.outer = chain(exprAnd, s.outer, tagNode)
		}
		s.SQL = "SELECT * FROM " + a.Name + " AS a WHERE " + outerSQL
		if g.r.IntN(3) == 0 {
			ordCol := len(a.Key) + 2 // z
			s.orderBy = a.Column(ordCol)
			s.SQL += " ORDER BY a." + s.orderBy
		}
		return s

	default:
		a, b := ts[g.r.IntN(len(ts))], ts[g.r.IntN(len(ts))]
		s.Tables = []Table{a, b}
		s.IsSelect = true
		whereSQL, outer := g.where(s, 0, true)
		s.outer = outer
		subSQL, sub := g.where(s, 1, true)
		s.sub = sub
		if whereSQL == "" {
			whereSQL = " WHERE "
		} else {
			whereSQL += " AND "
		}
		s.SQL = "SELECT * FROM " + a.Name + " AS a" + whereSQL + "(SELECT count(*) FROM " + b.Name + " AS b" + subSQL + ") >= 0"
		return s
	}
}

func (g *Gen) where(s *Statement, item int, aliased bool) (string, *exprNode) {
	n := 1 + g.r.IntN(3)
	if g.r.IntN(6) == 0 {
		sql, node := g.boolExpr(s, item, aliased, 2)
		return " WHERE " + sql, node
	}
	sqls := make([]string, n)
	nodes := make([]*exprNode, n)
	for i := range n {
		sqls[i], nodes[i] = g.boolExpr(s, item, aliased, 1)
	}
	if n == 1 {
		return " WHERE " + sqls[0], nodes[0]
	}
	return " WHERE " + strings.Join(sqls, " AND "), chain(exprAnd, nodes...)
}

// chain returns the node of AND or OR (kind) of the terms ts. A term of the
// same kind gives its terms in its place, as the server does: a AND (b AND c)
// has the terms a, b, and c, so the sibling ranges of all three merge.
func chain(kind exprKind, ts ...*exprNode) *exprNode {
	n := &exprNode{kind: kind}
	for _, t := range ts {
		if t.kind == kind {
			n.children = append(n.children, t.children...)
		} else {
			n.children = append(n.children, t)
		}
	}
	return n
}

func (g *Gen) boolExpr(s *Statement, item int, aliased bool, depth int) (string, *exprNode) {
	if depth > 0 {
		switch n := g.r.IntN(16); {
		case n < 3:
			subSQL, subNode := g.boolExpr(s, item, aliased, depth-1)
			return "NOT (" + subSQL + ")", &exprNode{kind: exprNot, children: []*exprNode{subNode}}
		case n < 6:
			lSQL, lNode := g.boolExpr(s, item, aliased, depth-1)
			rSQL, rNode := g.boolExpr(s, item, aliased, depth-1)
			return "(" + lSQL + " OR " + rSQL + ")", chain(exprOr, lNode, rNode)
		case n < 8:
			lSQL, lNode := g.boolExpr(s, item, aliased, depth-1)
			rSQL, rNode := g.boolExpr(s, item, aliased, depth-1)
			return "(" + lSQL + " AND " + rSQL + ")", chain(exprAnd, lNode, rNode)
		}
	}
	return g.leafExpr(s, item, aliased)
}

type operand struct {
	sql   string
	value func(first []Value) Value
}

func (g *Gen) leafExpr(s *Statement, item int, aliased bool) (string, *exprNode) {
	t := s.Tables[item]
	name := func(col string) string {
		if aliased {
			return string(rune('a'+item)) + "." + col
		}
		return col
	}
	if g.r.IntN(8) == 0 {
		// Condition on unindexed column v narrows nothing.
		v := len(t.Key) + ExtraCols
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
		return name("v") + op.sql, &exprNode{
			kind:   exprLeaf,
			leaf:   leafOther,
			col:    v,
			narrow: false,
			evalFn: func(row, _ []Value) truth { return op.value(row) },
		}
	}
	// Favor indexed columns x, y, and tags (leaving z mostly for ORDER BY on a
	// separate indexed column) plus k0 and occasional other key/extra columns.
	var col int
	switch g.r.IntN(12) {
	case 0, 1, 2:
		col = len(t.Key) // x
	case 3, 4, 5:
		col = len(t.Key) + 1 // y
	case 6:
		col = len(t.Key) + 2 // z
	case 7, 8:
		return g.arrayLeafExpr(s, item, aliased)
	case 9, 10:
		col = 0 // k0
	default:
		col = g.r.IntN(len(t.Key) + scalarExtraCols)
	}
	kind := t.kind(col)
	c := name(t.Column(col))
	x := func() operand { return g.operand(s, item, kind) }

	cmp := func(o operand, holds func(int) bool) func(row, first []Value) truth {
		return func(row, first []Value) truth { return compared(row[col], o.value(first), holds) }
	}
	eq := func(c int) bool { return c == 0 }
	inEval := func(list []operand) func(row, first []Value) truth {
		return func(row, first []Value) truth {
			res := isFalse
			for _, o := range list {
				res = max(res, cmp(o, eq)(row, first))
			}
			return res
		}
	}
	betweenEval := func(lo, hi operand) func(row, first []Value) truth {
		return func(row, first []Value) truth {
			if row[col].Null || lo.value(first).Null || hi.value(first).Null {
				return isUnknown
			}
			return min(cmp(lo, func(c int) bool { return c >= 0 })(row, first), cmp(hi, func(c int) bool { return c <= 0 })(row, first))
		}
	}

	node := &exprNode{kind: exprLeaf, col: col, narrow: true}
	var sql string
	switch g.r.IntN(15) {
	case 0, 1, 2, 3:
		v := x()
		if g.r.IntN(2) == 0 {
			sql = c + " = " + v.sql
		} else {
			sql = v.sql + " = " + c
		}
		node.leaf = leafEq
		node.evalFn = cmp(v, eq)
		node.posSpanFn = func(row, first []Value) bool { return cmp(v, eq)(row, first) == isTrue }
		node.compAllFn = func(first []Value) bool { return !v.value(first).Null }

	case 4, 5, 6:
		list := make([]operand, 1+g.r.IntN(3))
		texts := make([]string, len(list))
		for i := range list {
			list[i] = x()
			texts[i] = list[i].sql
		}
		sql = c + " IN (" + strings.Join(texts, ", ") + ")"
		node.leaf = leafIn
		node.evalFn = inEval(list)
		node.posSpanFn = func(row, first []Value) bool {
			if row[col].Null {
				return false
			}
			for _, o := range list {
				ov := o.value(first)
				if !ov.Null && compare(row[col], ov) == 0 {
					return true
				}
			}
			return false
		}
		node.compAllFn = func(first []Value) bool {
			for _, o := range list {
				if o.value(first).Null {
					return false
				}
			}
			return true
		}

	case 7, 8, 9:
		ops := []struct {
			sym       string
			lower     bool
			inclusive bool
			holds     func(int) bool
		}{
			{"<", false, false, func(c int) bool { return c < 0 }},
			{"<=", false, true, func(c int) bool { return c <= 0 }},
			{">", true, false, func(c int) bool { return c > 0 }},
			{">=", true, true, func(c int) bool { return c >= 0 }},
		}
		chosen := ops[g.r.IntN(len(ops))]
		v := x()
		if g.r.IntN(2) == 0 {
			sql = c + " " + chosen.sym + " " + v.sql
		} else {
			sql = v.sql + " " + flipped[chosen.sym] + " " + c
		}
		b := rangeBound{op: v, lower: chosen.lower, inclusive: chosen.inclusive}
		node.leaf = leafRange
		node.bounds = []rangeBound{b}
		node.evalFn = cmp(v, chosen.holds)
		node.posSpanFn = func(row, first []Value) bool { return cmp(v, chosen.holds)(row, first) == isTrue }
		node.compAllFn = func(first []Value) bool { return !v.value(first).Null }

	case 10:
		lo, hi := x(), x()
		sql = c + " BETWEEN " + lo.sql + " AND " + hi.sql
		node.leaf = leafBetween
		node.bounds = []rangeBound{
			{op: lo, lower: true, inclusive: true},
			{op: hi, lower: false, inclusive: true},
		}
		node.evalFn = betweenEval(lo, hi)
		node.posSpanFn = func(row, first []Value) bool { return betweenEval(lo, hi)(row, first) == isTrue }
		node.compAllFn = func(first []Value) bool { return !lo.value(first).Null || !hi.value(first).Null }

	case 11:
		sql = c + " IS NULL"
		node.leaf = leafIsNull
		node.evalFn = func(row, _ []Value) truth {
			if row[col].Null {
				return isTrue
			}
			return isFalse
		}
		node.posSpanFn = func(row, _ []Value) bool { return row[col].Null }
		node.compAllFn = func([]Value) bool { return true }

	default:
		node.narrow = false
		node.leaf = leafOther
		switch g.r.IntN(4) {
		case 0:
			v := x()
			sql = c + " != " + v.sql
			node.evalFn = cmp(v, func(c int) bool { return c != 0 })
		case 1:
			v, w := x(), x()
			sql = c + " NOT IN (" + v.sql + ", " + w.sql + ")"
			f := inEval([]operand{v, w})
			node.evalFn = func(row, first []Value) truth { return not(f(row, first)) }
		case 2:
			sql = c + " IS NOT NULL"
			node.evalFn = func(row, _ []Value) truth {
				if row[col].Null {
					return isFalse
				}
				return isTrue
			}
		default:
			v, w := x(), x()
			sql = c + " NOT BETWEEN " + v.sql + " AND " + w.sql
			f := betweenEval(v, w)
			node.evalFn = func(row, first []Value) truth { return not(f(row, first)) }
		}
	}
	return sql, node
}

func (g *Gen) arrayLeafExpr(s *Statement, item int, aliased bool) (string, *exprNode) {
	t := s.Tables[item]
	col := len(t.Key) + 3 // tags
	c := "tags"
	if aliased {
		c = string(rune('a'+item)) + ".tags"
	}
	changedOf := func(old, next []Value) []string {
		if old == nil {
			return distinctElems(next[col])
		}
		return changedArrayElems(old[col], next[col])
	}
	pickTagElem := func() operand {
		switch g.r.IntN(10) {
		case 0:
			return fixed("NULL", Value{Kind: String, Null: true})
		case 1, 2:
			v := Value{Kind: String, Str: tagConstants[g.r.IntN(len(tagConstants))]}
			s.Params = append(s.Params, v)
			return fixed("?", v)
		default:
			v := Value{Kind: String, Str: tagConstants[g.r.IntN(len(tagConstants))]}
			return fixed(v.SQL(), v)
		}
	}
	pickTagArr := func() operand {
		var v Value
		switch g.r.IntN(5) {
		case 0:
			v = Value{Kind: StringArray}
		case 1, 2:
			v = Value{Kind: StringArray, Elems: []string{tagConstants[g.r.IntN(len(tagConstants))]}}
		default:
			v = Value{Kind: StringArray, Elems: []string{
				tagConstants[g.r.IntN(len(tagConstants))],
				tagConstants[g.r.IntN(len(tagConstants))],
			}}
		}
		if g.r.IntN(4) == 0 {
			s.Params = append(s.Params, v)
			return fixed("?", v)
		}
		return fixed(v.SQL(), v)
	}

	node := &exprNode{kind: exprLeaf, col: col, narrow: true}
	switch g.r.IntN(8) {
	case 0, 1, 2:
		elem := pickTagElem()
		sql := "has(" + c + ", " + elem.sql + ")"
		node.leaf = leafHas
		node.evalFn = func(row, first []Value) truth {
			ev := elem.value(first)
			if ev.Null {
				return isUnknown
			}
			if slices.Contains(row[col].Elems, ev.Str) {
				return isTrue
			}
			return isFalse
		}
		node.touchFn = func(old, next, first []Value, inNot bool, _ *dynamicIn) bool {
			ev := elem.value(first)
			if ev.Null {
				return false
			}
			if inNot {
				return old == nil || len(changedArrayElems(old[col], next[col])) > 0
			}
			return slices.Contains(changedOf(old, next), ev.Str)
		}
		return sql, node

	case 3, 4:
		arr := pickTagArr()
		sql := "has_any(" + c + ", " + arr.sql + ")"
		if g.r.IntN(2) == 0 {
			sql = "has_any(" + arr.sql + ", " + c + ")"
		}
		node.leaf = leafHasAny
		node.evalFn = func(row, first []Value) truth {
			av := arr.value(first)
			for _, e := range av.Elems {
				if slices.Contains(row[col].Elems, e) {
					return isTrue
				}
			}
			return isFalse
		}
		node.touchFn = func(old, next, first []Value, inNot bool, _ *dynamicIn) bool {
			av := arr.value(first)
			if inNot {
				return old == nil || len(changedArrayElems(old[col], next[col])) > 0
			}
			if len(av.Elems) == 0 {
				return false
			}
			changed := changedOf(old, next)
			for _, e := range av.Elems {
				if slices.Contains(changed, e) {
					return true
				}
			}
			return false
		}
		return sql, node

	case 5, 6:
		arr := pickTagArr()
		sql := "has_all(" + c + ", " + arr.sql + ")"
		node.leaf = leafHasAll
		node.evalFn = func(row, first []Value) truth {
			av := arr.value(first)
			for _, e := range av.Elems {
				if !slices.Contains(row[col].Elems, e) {
					return isFalse
				}
			}
			return isTrue
		}
		node.touchFn = func(old, next, first []Value, inNot bool, _ *dynamicIn) bool {
			av := arr.value(first)
			if inNot {
				if len(av.Elems) == 0 {
					return false
				}
				return old == nil || len(changedArrayElems(old[col], next[col])) > 0
			}
			if len(av.Elems) == 0 {
				return old == nil
			}
			changed := changedOf(old, next)
			for _, e := range av.Elems {
				if slices.Contains(changed, e) {
					return true
				}
			}
			return false
		}
		return sql, node

	default:
		// Non-narrowing equality on Array(STRING).
		arr := pickTagArr()
		node.narrow = false
		node.leaf = leafOther
		node.evalFn = func(row, first []Value) truth {
			if slices.Equal(row[col].Elems, arr.value(first).Elems) {
				return isTrue
			}
			return isFalse
		}
		return c + " = " + arr.sql, node
	}
}

var flipped = map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}

func (g *Gen) operand(s *Statement, item int, kind Kind) operand {
	if item == 1 && s.inSub == nil {
		first := s.Tables[0]
		var cols []int
		for i := range len(first.Key) + scalarExtraCols {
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

func fixed(sql string, v Value) operand {
	return operand{sql: sql, value: func([]Value) Value { return v }}
}

func (g *Gen) pick(vs []Value) Value { return vs[g.r.IntN(len(vs))] }
