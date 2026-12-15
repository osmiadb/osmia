package harness

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The checks run each query of the load on a state with the functions of
// this file: a SELECT, the query of INSERT ... SELECT, and the subqueries
// of the expressions. They run the forms that the load sends:
//
//   - WITH, whose queries the parts after them read by their names;
//   - SELECT parts joined by UNION and UNION ALL;
//   - in a SELECT part: FROM with one table or query of WITH, with or
//     without AS; WHERE; GROUP
//     BY, HAVING, and the aggregate functions (groupmodel.go); the items
//     '*', <name>.*, and expressions with or without AS; and DISTINCT;
//   - ORDER BY of the names of the columns of the result, and LIMIT;
//   - EXISTS, a subquery that gives one value, and IN with a subquery, in
//     the expressions. A subquery can read the rows of the levels around
//     it.
//
// A level of a query passes the rows of its FROM item as a read of one
// table does (pick): a row outside a range of the key that a term of WHERE
// gives does not pass, and the errors of the expressions on it can happen
// or not.
//
// LIMIT without ORDER BY gives any rows of the query, as many as LIMIT
// says. The checks compare the rows of such a query with all the rows of
// the query, as a part of them. ORDER BY with LIMIT sorts by
// values that the load keeps unique where the cut falls, so the rows of the
// cut are known.
//
// Two shortcuts save time, and change no result. A subquery that reads no
// row of a level around it gives the same rows at each evaluation in one
// statement, so the checks compute it once. And the checks take the rows of
// a FROM item at one value of its column k when a term <item>.k = <value>
// of its ON, or of WHERE for the first item, gives that value from the
// items before it: the term passes no other row.

// errReadsOuter says that a subquery read a row of a level around it, in
// an evaluation that gives it none, to find whether its rows depend on
// that row.
var errReadsOuter = errors.New("the subquery reads a row of a level around it")

// readSpec is a query of the load, with what the checks need to compare
// the rows that it returned.
type readSpec struct {
	q *syntax.Query
	// tables are the names of the tables that the query reads, each once:
	// the names of its FROM items and of those of its subqueries that are
	// not queries of WITH.
	tables []string
	// whole is the table of the query SELECT * FROM <table>, which returns
	// every row of the table as it is, or "".
	whole string
	// order holds the columns of ORDER BY, which name columns of the
	// result, in their order, or nil for a query without ORDER BY.
	order []sortColumn
}

// sortColumn is a column of ORDER BY: the name of a column of the result,
// its column/path expression, whether it sorts in the descending order, and
// whether NULL comes first.
type sortColumn struct {
	name       string
	ref        *syntax.ColumnRef
	desc       bool
	nullsFirst bool
}

// readOf returns the query q of the load. It returns an error that wraps
// errNotRun for a query of a form that the checks do not run.
func readOf(q *syntax.Query) (readSpec, error) {
	spec := readSpec{q: q}
	seen := map[string]bool{}
	if err := queryTables(q, nil, func(name string) {
		if !seen[name] {
			seen[name] = true
			spec.tables = append(spec.tables, name)
		}
	}); err != nil {
		return readSpec{}, err
	}
	for _, o := range q.OrderBy {
		ref, ok := o.Expr.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) == 0 {
			return readSpec{}, notRunForm("an item of ORDER BY that is not the name of a column or path of the result")
		}
		nullsFirst := o.Desc
		switch o.Nulls {
		case syntax.NullsFirst:
			nullsFirst = true
		case syntax.NullsLast:
			nullsFirst = false
		}
		spec.order = append(spec.order, sortColumn{
			name:       ref.Parts[len(ref.Parts)-1].Name,
			ref:        ref,
			desc:       o.Desc,
			nullsFirst: nullsFirst,
		})
	}
	s := q.Selects[0]
	if len(q.Selects) == 1 && len(q.With) == 0 && q.Limit == nil && s.From != nil && s.From.Unnest == nil &&
		len(spec.tables) == 1 && s.Where == nil && !s.Distinct && len(s.GroupBy) == 0 && s.Having == nil && len(s.Items) == 1 && s.Items[0].Star && s.Items[0].Table == nil {
		if _, ok := s.From.First.(*syntax.TableName); ok {
			spec.whole = spec.tables[0]
		}
	}
	return spec, nil
}

// fromless reports whether the query reads no table: a SELECT of
// expressions without FROM.
func (spec readSpec) fromless() bool { return len(spec.tables) == 0 }

// rowsOf returns the table of a query whose rows are rows of one table, with
// each of its columns: SELECT * of one SELECT part without WITH, whose one
// FROM item is that table. It returns "" for another query.
func (spec readSpec) rowsOf() string {
	q := spec.q
	if len(q.With) > 0 || len(q.Selects) != 1 {
		return ""
	}
	s := q.Selects[0]
	if s.From == nil || s.From.Unnest != nil || len(s.Items) != 1 || !s.Items[0].Star || s.Items[0].Table != nil {
		return ""
	}
	name, _, err := fromName(s.From.First)
	if err != nil {
		return ""
	}
	return name
}

// run returns the rows that the query gives on the state of qr. It returns
// an error that wraps errNoTable when the state has no table of a name of
// the query, as the server fails before it reads a row.
func (spec readSpec) run(qr *queryRun) (relation, error) {
	for _, name := range spec.tables {
		if _, err := qr.table(name); err != nil {
			return relation{}, err
		}
	}
	return qr.query(spec.q, nil, nil)
}

// queryTables calls add with the name of each table that the query q reads,
// in the order of the text: of its FROM items, and of those of its
// subqueries and of its queries of WITH, but the names of the queries of
// WITH. with holds the names of the queries of WITH that q can read. It
// returns an error that wraps errNotRun for a form that the checks do not
// run.
func queryTables(q *syntax.Query, with []string, add func(string)) error {
	for _, c := range q.With {
		if err := queryTables(c.Query, with, add); err != nil {
			return err
		}
		with = append(slices.Clip(with), c.Name.Name)
	}
	var exprs []syntax.Expr
	for _, s := range q.Selects {
		if s.From != nil {
			if s.From.Unnest != nil {
				return notRunForm("unnest after a comma in FROM")
			}
			if tf, ok := s.From.First.(*syntax.TableFunc); ok {
				if !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 {
					return notRunForm("the FROM table function %s", tf.Name.Name)
				}
				exprs = append(exprs, tf.Args[0])
			} else {
				name, _, err := fromName(s.From.First)
				if err != nil {
					return err
				}
				if !slices.Contains(with, name) {
					add(name)
				}
			}
		}
		for _, it := range s.Items {
			exprs = append(exprs, it.Expr)
		}
		exprs = append(append(exprs, s.Where, s.Having), s.GroupBy...)
	}
	for _, o := range q.OrderBy {
		exprs = append(exprs, o.Expr)
	}
	exprs = append(exprs, q.Limit)
	for _, e := range exprs {
		if err := exprQueries(e, func(sub *syntax.Query) error { return queryTables(sub, with, add) }); err != nil {
			return err
		}
	}
	return nil
}

// fromName returns the name of the FROM item ref, a table or a query of
// WITH, and the name by which the statement names it: its alias, or its
// name.
func fromName(ref syntax.TableRef) (name, as string, err error) {
	t, ok := ref.(*syntax.TableName)
	if !ok || t.Name.Schema != nil {
		return "", "", notRunForm("the FROM item %T", ref)
	}
	name, as = t.Name.Name.Name, t.Name.Name.Name
	if t.Alias != nil {
		as = t.Alias.Name
	}
	return name, as, nil
}

// exprQueries calls fn with the query of each subquery in the expression e,
// which can be nil, and goes no deeper into the subquery. It returns an
// error that wraps errNotRun for an expression of another form.
func exprQueries(e syntax.Expr, fn func(*syntax.Query) error) error {
	return walkExpr(e, func(x syntax.Expr) error {
		switch x := x.(type) {
		case *syntax.In:
			if x.Query != nil {
				return fn(x.Query)
			}
		case *syntax.Exists:
			return fn(x.Query)
		case *syntax.Subquery:
			return fn(x.Query)
		case *syntax.ArrayQuery:
			return fn(x.Query)
		}
		return nil
	})
}

// walkExpr calls visit with e, which can be nil, and with each expression
// under it, but the expressions of the queries of its subqueries. It
// returns the first error of visit, and an error that wraps errNotRun for
// an expression of a form that it does not know.
func walkExpr(e syntax.Expr, visit func(syntax.Expr) error) error {
	if e == nil {
		return nil
	}
	if err := visit(e); err != nil {
		return err
	}
	var kids []syntax.Expr
	switch e := e.(type) {
	case *syntax.Param, *syntax.Literal, *syntax.TypedLiteral, *syntax.ColumnRef, *syntax.Exists, *syntax.Subquery, *syntax.ArrayQuery:
	case *syntax.Unary:
		kids = []syntax.Expr{e.X}
	case *syntax.Optional:
		kids = []syntax.Expr{e.Cond}
	case *syntax.Binary:
		kids = []syntax.Expr{e.L, e.R}
	case *syntax.Chain:
		kids = e.Terms
	case *syntax.Fold:
		kids = []syntax.Expr{e.First}
		for _, s := range e.Steps {
			kids = append(kids, s.Y)
		}
	case *syntax.IsNull:
		kids = []syntax.Expr{e.X}
	case *syntax.Between:
		kids = []syntax.Expr{e.X, e.Low, e.High}
	case *syntax.In:
		kids = append([]syntax.Expr{e.X}, e.List...)
	case *syntax.Like:
		kids = []syntax.Expr{e.X, e.Pattern, e.Escape}
	case *syntax.Case:
		kids = []syntax.Expr{e.Operand, e.Else}
		for _, w := range e.Whens {
			kids = append(kids, w.Cond, w.Then)
		}
	case *syntax.Cast:
		kids = []syntax.Expr{e.X}
	case *syntax.Call:
		kids = e.Args
	case *syntax.ArrayLit:
		kids = e.Elems
	case *syntax.StructLit:
		for _, f := range e.Fields {
			kids = append(kids, f.X)
		}
	case *syntax.MapLit:
		kids = append(slices.Clone(e.Keys), e.Values...)
	default:
		return notRunForm("the expression %T", e)
	}
	for _, k := range kids {
		if err := walkExpr(k, visit); err != nil {
			return err
		}
	}
	return nil
}

// source gives the tables of a state to a statement: the table of the
// name, and its rows that the statement sees, in the order of the texts of
// their keys. It returns an error that wraps errNoTable when the state has
// no table of the name.
type source func(name string) (*catalog.Table, []keyedRow, error)

// relation is the rows that a query gives: the names and the types of its
// columns, and the values of each row. ok is false when the query fails,
// with an error of a reason of fails. When ok, fails holds the reasons of
// the errors that the query can end with instead.
type relation struct {
	cols  []catalog.Column
	rows  [][]Value
	ok    bool
	fails failures
	// limit is the number of the rows of a query with LIMIT and without
	// ORDER BY, which returns that many of rows, or all of them when they
	// are fewer. It is -1 for a query that returns rows.
	limit int
}

// newRelation returns a relation of no row and no error.
func newRelation() relation { return relation{ok: true, limit: -1} }

// gives reports whether rows, the texts of the rows that a query returned,
// as resultSet gives them, are rows that r can return.
func (r relation) gives(rows []string) bool {
	want := rowSet(r.rows)
	if r.limit < 0 {
		return slices.Equal(want, rows)
	}
	if len(rows) != min(r.limit, len(want)) {
		return false
	}
	// Both lists are sorted: each row of rows takes one equal row of want.
	j := 0
	for _, row := range rows {
		for j < len(want) && want[j] < row {
			j++
		}
		if j == len(want) || want[j] != row {
			return false
		}
		j++
	}
	return true
}

// shown returns the number of the rows that a query of r returns.
func (r relation) shown() int {
	if r.limit < 0 {
		return len(r.rows)
	}
	return min(r.limit, len(r.rows))
}

// resultSet returns the rows that a server returned for a query, as rowSet
// gives them, with resultValue for each value.
func resultSet(rows [][]Value) []string {
	out := make([][]Value, len(rows))
	for i, row := range rows {
		out[i] = make([]Value, len(row))
		for j, v := range row {
			out[i][j] = resultValue(v)
		}
	}
	return rowSet(out)
}

// frame is the rows that an expression reads: the row of each FROM item of
// its query level before it, and the frame of the level around it, or nil.
type frame struct {
	items []rowScope
	outer *frame
	// with holds the queries of WITH that the level can read.
	with *withScope
	// wall says that the frame stands for the levels around a subquery in
	// an evaluation that gives it none: a column that the subquery finds
	// here ends the evaluation with errReadsOuter.
	wall bool
}

// one returns the frame of a level with one FROM item: the table t, which
// the statement names name, at the row row. The level is the level of f,
// whose frame around it and queries of WITH it keeps. f can be nil.
func (f *frame) one(t *catalog.Table, name string, row []Value) *frame {
	out := &frame{items: []rowScope{{t: t, name: name, row: row}}}
	if f != nil {
		out.outer, out.with = f.outer, f.with
	}
	return out
}

// lookup returns the row of the FROM item of the innermost level that has a
// column or link that the column reference e names, the position of the column
// (or -1 when matching a link), the matched link if any, and the names after it:
// the fields of a Struct, or the steps of a path.
func (f *frame) lookup(e *syntax.ColumnRef) (*rowScope, int, *catalog.Link, []string, error) {
	for l := f; l != nil; l = l.outer {
		if l.wall {
			return nil, 0, nil, nil, errReadsOuter
		}
		var found *rowScope
		var pos int
		var lnk *catalog.Link
		var fields []string
		for k := range l.items {
			i, lk, rest, ok, err := l.items[k].match(e)
			if err != nil {
				return nil, 0, nil, nil, err
			}
			if !ok {
				continue
			}
			if found != nil {
				return nil, 0, nil, nil, notRunForm("the column reference %s, which names a column of two FROM items", refText(e))
			}
			found, pos, lnk, fields = &l.items[k], i, lk, rest
		}
		if found != nil {
			return found, pos, lnk, fields, nil
		}
	}
	return nil, 0, nil, nil, fmt.Errorf("%w %s", errNoColumn, refText(e))
}

// refText returns the text of the column reference e.
func refText(e *syntax.ColumnRef) string {
	names := make([]string, len(e.Parts))
	for i, p := range e.Parts {
		names[i] = p.Name
	}
	return strings.Join(names, ".")
}

// withScope is a query of WITH that a level can read, and the queries of
// WITH before it.
type withScope struct {
	name string
	data *tableData
	// ok and fails are those of the rows of the query.
	ok    bool
	fails failures
	next  *withScope
}

// find returns the query of WITH of the name, or nil.
func (w *withScope) find(name string) *withScope {
	for ; w != nil; w = w.next {
		if w.name == name {
			return w
		}
	}
	return nil
}

// tableData is a table that a statement reads, or the rows of a query of
// WITH as a table with the columns of the query, with its rows.
type tableData struct {
	t    *catalog.Table
	rows []keyedRow
	// key is the position of the column k of the type INT64, or -1 when
	// the table has none, and byKey holds the rows at each value of that
	// column, which at fills when it first needs it.
	key   int
	byKey map[int64][]keyedRow
	// keyed holds the rows by the texts of their keys, which rowOf fills
	// when it first needs it.
	keyed map[string][]Value
}

func newTableData(t *catalog.Table, rows []keyedRow) *tableData {
	d := &tableData{t: t, rows: rows, key: -1}
	if i, ok := t.ColumnIndexByName("k"); ok && t.Columns[i].Type.Kind() == types.Int64 {
		d.key = i
	}
	return d
}

// rowOf returns the row whose text of its key, which rowKey returns, is
// key.
func (d *tableData) rowOf(key string) ([]Value, bool) {
	if d.keyed == nil {
		d.keyed = make(map[string][]Value, len(d.rows))
		for _, r := range d.rows {
			d.keyed[r.key] = r.row
		}
	}
	row, ok := d.keyed[key]
	return row, ok
}

// at returns the rows whose column k has the value k.
func (d *tableData) at(k int64) []keyedRow {
	if d.byKey == nil {
		d.byKey = map[int64][]keyedRow{}
		for _, r := range d.rows {
			if v := r.row[d.key].Int64; v != nil {
				d.byKey[*v] = append(d.byKey[*v], r)
			}
		}
	}
	return d.byKey[k]
}

// queryRun runs the queries of one statement on the state of src, with the
// parameters and the values of NOW() and uuidv7() of ev.
type queryRun struct {
	src source
	ev  evaluator
	// resolveType optionally resolves nominal type names in FROM unnest(...) AS u(...).
	resolveType typeResolver
	// unnestTypes optionally holds the target column types of an enclosing
	// INSERT ... SELECT ... FROM unnest(?) AS u(...) when column types are omitted.
	unnestTypes []types.Type
	// tables holds the tables that the statement read, by their names.
	tables map[string]*tableData
	// kept holds the rows of each subquery that reads no row of a level
	// around it, and correlated the subqueries that read one.
	kept       map[*syntax.Query]relation
	correlated map[*syntax.Query]bool
}

// newQueryRun returns the evaluator of the expressions of a statement on
// the state of src, with the parameters and the values of NOW() and
// uuidv7() of ev, which runs the queries of the statement.
func newQueryRun(src source, ev evaluator) *queryRun {
	qr := &queryRun{src: src, ev: ev, tables: map[string]*tableData{}, kept: map[*syntax.Query]relation{}, correlated: map[*syntax.Query]bool{}}
	qr.ev.queries = qr
	return qr
}

// evaluator returns the evaluator of the expressions of the statement in
// the frame f.
func (qr *queryRun) evaluator(f *frame) evaluator {
	ev := qr.ev
	ev.frame = f
	return ev
}

// table returns the table of the name on the state, with its rows.
func (qr *queryRun) table(name string) (*tableData, error) {
	if d, ok := qr.tables[name]; ok {
		return d, nil
	}
	t, rows, err := qr.src(name)
	if err != nil {
		return nil, err
	}
	d := newTableData(t, rows)
	qr.tables[name] = d
	return d, nil
}

// subquery returns the rows of the query q of a subquery in the frame f.
// It computes the rows of a subquery that reads no row of a level around
// it once.
func (qr *queryRun) subquery(q *syntax.Query, f *frame) (relation, error) {
	if r, ok := qr.kept[q]; ok {
		return r, nil
	}
	var with *withScope
	if f != nil {
		with = f.with
	}
	if !qr.correlated[q] {
		r, err := qr.query(q, &frame{wall: true}, with)
		switch {
		case errors.Is(err, errReadsOuter):
			qr.correlated[q] = true
		case err != nil:
			return relation{}, err
		default:
			qr.kept[q] = r
			return r, nil
		}
	}
	return qr.query(q, f, with)
}

// query returns the rows of the query q in the frame outer of the level
// around it, which is nil for the query of a statement. with holds the
// queries of WITH that q can read.
func (qr *queryRun) query(q *syntax.Query, outer *frame, with *withScope) (relation, error) {
	for _, c := range q.With {
		r, err := qr.query(c.Query, outer, with)
		if err != nil {
			return relation{}, err
		}
		if r.limit >= 0 {
			return relation{}, notRunForm("a query of WITH with LIMIT and without ORDER BY")
		}
		rows := make([]keyedRow, len(r.rows))
		for i, row := range r.rows {
			rows[i] = keyedRow{row: row}
		}
		with = &withScope{name: c.Name.Name, data: newTableData(&catalog.Table{Columns: r.cols}, rows), ok: r.ok, fails: r.fails, next: with}
	}
	out, err := qr.selectPart(q.Selects[0], outer, with)
	if err != nil {
		return relation{}, err
	}
	for i, u := range q.Unions {
		part, err := qr.selectPart(q.Selects[i+1], outer, with)
		if err != nil {
			return relation{}, err
		}
		if len(part.cols) != len(out.cols) {
			return relation{}, notRunForm("UNION of parts with %d and %d columns", len(out.cols), len(part.cols))
		}
		out.rows = append(out.rows, part.rows...)
		out.ok, out.fails = out.ok && part.ok, out.fails|part.fails
		if !u.All {
			out.rows = distinctRows(out.rows)
		}
	}
	return qr.cut(q, out)
}

// distinctRows returns the first of each set of equal rows of rows, in
// their order. Two rows are equal when their values are, NULL included, as
// distinctText tells them apart.
func distinctRows(rows [][]Value) [][]Value {
	seen := map[string]bool{}
	out := rows[:0:0]
	for _, row := range rows {
		if text := distinctText(row); !seen[text] {
			seen[text] = true
			out = append(out, row)
		}
	}
	return out
}

// selectPart returns the rows of the SELECT part s in the frame outer of the
// level around it, with the queries of WITH with.
func (qr *queryRun) selectPart(s *syntax.Select, outer *frame, with *withScope) (relation, error) {
	out := newRelation()
	base := &frame{outer: outer, with: with}
	var items []fromItem
	if s.From != nil {
		var err error
		if items, err = qr.fromItems(s.From, with, &out); err != nil {
			return relation{}, err
		}
	}
	out.cols = columnNames(s.Items, items)
	grouped, err := isGrouped(s)
	switch {
	case err != nil:
	case grouped:
		err = qr.groups(s, items, base, &out)
	case s.From == nil:
		err = qr.project(s.Items, qr.evaluator(base), &out)
	default:
		err = qr.join(items, s.Where, base, &out, func(f *frame) error { return qr.project(s.Items, qr.evaluator(f), &out) })
		if err == nil && len(out.rows) == 0 {
			err = qr.typeColumns(s.Items, items[0], base, &out)
		}
	}
	if err != nil {
		return relation{}, err
	}
	if s.Distinct {
		out.rows = distinctRows(out.rows)
	}
	return out, nil
}

// fromItem is the FROM item of a SELECT part: the name by which the
// statement names it, and its rows.
type fromItem struct {
	name string
	data *tableData
}

// fromItems returns the FROM items of from, with the queries of WITH with:
// one item, as the load sends no unnest after a comma. It adds to out the
// errors of the queries of WITH that they read.
func (qr *queryRun) fromItems(from *syntax.From, with *withScope, out *relation) ([]fromItem, error) {
	if from.Unnest != nil {
		return nil, notRunForm("unnest after a comma in FROM")
	}
	if tf, ok := from.First.(*syntax.TableFunc); ok {
		return qr.unnestItem(tf, out)
	}
	name, as, err := fromName(from.First)
	if err != nil {
		return nil, err
	}
	it := fromItem{name: as}
	if w := with.find(name); w != nil {
		it.data = w.data
		out.ok, out.fails = out.ok && w.ok, out.fails|w.fails
		return []fromItem{it}, nil
	}
	it.data, err = qr.table(name)
	return []fromItem{it}, err
}

// unnestItem evaluates a standalone FROM unnest(arg) AS alias(cols...) item.
func (qr *queryRun) unnestItem(tf *syntax.TableFunc, out *relation) ([]fromItem, error) {
	if !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 || tf.Alias == nil || len(tf.Columns) == 0 {
		return nil, notRunForm("the FROM table function %s", tf.Name.Name)
	}
	cols := make([]catalog.Column, len(tf.Columns))
	for i, c := range tf.Columns {
		var tp types.Type
		if c.Type != nil {
			var err error
			if tp, err = typeOfWith(c.Type, qr.resolveType); err != nil {
				return nil, err
			}
		} else if i < len(qr.unnestTypes) {
			tp = qr.unnestTypes[i]
		}
		cols[i] = catalog.Column{ID: catalog.ColumnID(i + 1), Name: c.Name.Name, Type: tp}
	}
	ev := qr.evaluator(nil)
	arr, err := ev.eval(tf.Args[0], types.Type{})
	if err != nil {
		return nil, err
	}
	out.fails |= arr.fails
	if !arr.ok {
		out.ok = false
		return []fromItem{{name: tf.Alias.Name, data: newTableData(&catalog.Table{Columns: cols}, nil)}}, nil
	}
	if arr.v.isNull() || arr.v.Array == nil {
		out.ok = false
		out.fails |= failType
		return []fromItem{{name: tf.Alias.Name, data: newTableData(&catalog.Table{Columns: cols}, nil)}}, nil
	}
	rows := make([]keyedRow, 0, len(*arr.v.Array))
	for _, el := range *arr.v.Array {
		var vals []Value
		switch {
		case el.Struct != nil && len(*el.Struct) == len(cols):
			vals = slices.Clone(*el.Struct)
		case len(cols) == 1 && el.Struct == nil:
			vals = []Value{el}
		default:
			return nil, notRunForm("unnest element does not match %d columns", len(cols))
		}
		for i := range cols {
			if cols[i].Type.Kind() != 0 {
				sv, serr := storeValue(vals[i], cols[i].Type)
				if serr != nil {
					var se *storeError
					if errors.As(serr, &se) {
						out.ok = false
						out.fails |= se.fail
						continue
					}
					return nil, serr
				}
				vals[i] = sv
			} else if !vals[i].isNull() {
				cols[i].Type = typeOfValue(vals[i])
			}
		}
		rows = append(rows, keyedRow{row: vals})
	}
	return []fromItem{{name: tf.Alias.Name, data: newTableData(&catalog.Table{Columns: cols}, rows)}}, nil
}

// columnNames returns the columns of the result of the items of a SELECT
// part with the FROM items items: the columns of the items of '*' and
// <name>.*, with their types, and for an expression its alias, or the last
// name of a column reference, or "". The types of the expressions come from
// the first row that the part gives, or from typeColumns for a part without
// a row.
func columnNames(list []*syntax.SelectItem, items []fromItem) []catalog.Column {
	var cols []catalog.Column
	for _, it := range list {
		switch {
		case it.Star:
			for _, f := range items {
				if it.Table == nil || it.Table.Schema == nil && it.Table.Name.Name == f.name {
					cols = append(cols, f.data.t.Columns...)
				}
			}
		case it.Alias != nil:
			cols = append(cols, catalog.Column{Name: it.Alias.Name})
		default:
			name := ""
			switch ex := it.Expr.(type) {
			case *syntax.ColumnRef:
				name = ex.Parts[len(ex.Parts)-1].Name
			case *syntax.Fold:
				if len(ex.Steps) > 0 && ex.Steps[len(ex.Steps)-1].Op == syntax.OpProject {
					if len(ex.Steps) == 1 {
						if ref, ok := ex.First.(*syntax.ColumnRef); ok {
							name = ref.Parts[len(ref.Parts)-1].Name
						}
					} else if prev := ex.Steps[len(ex.Steps)-2]; prev.Op == syntax.OpField && prev.Name != nil {
						name = prev.Name.Name
					}
				}
			}
			cols = append(cols, catalog.Column{Name: name})
		}
	}
	return slices.Clip(cols)
}

// project adds to out the row of the items list of a SELECT part, which ev
// evaluates in its frame. The first row gives the types of the columns of
// the expressions.
func (qr *queryRun) project(list []*syntax.SelectItem, ev evaluator, out *relation) error {
	row := make([]Value, 0, len(out.cols))
	for _, it := range list {
		if it.Star {
			if ev.frame == nil {
				return notRunForm("'*' without FROM")
			}
			for _, r := range ev.frame.items {
				if it.Table == nil || it.Table.Schema == nil && it.Table.Name.Name == r.name {
					for pos := range r.row {
						row = append(row, resultValue(r.value(pos, ev.everyTenant)))
					}
				}
			}
			continue
		}
		o, err := ev.eval(it.Expr, types.Type{})
		if err != nil {
			return err
		}
		out.fails |= o.fails
		out.ok = out.ok && o.ok
		if len(out.rows) == 0 && len(row) < len(out.cols) {
			out.cols[len(row)].Type = o.t
		}
		row = append(row, resultValue(o.v))
	}
	if len(row) != len(out.cols) {
		return notRunForm("a SELECT whose '*' names no FROM item")
	}
	out.rows = append(out.rows, row)
	return nil
}

// typeColumns gives the columns of out of the expressions of the items
// list, when the part gives no row, the types of the expressions on a row
// of NULL of the FROM item it, so that a subquery without a row is NULL of
// the type of its column. An expression that the checks do not run on that
// row keeps a column without a type, which takes the type of the other
// operand where an operator allows it.
func (qr *queryRun) typeColumns(list []*syntax.SelectItem, it fromItem, base *frame, out *relation) error {
	nulls := make([]Value, len(it.data.t.Columns))
	for i := range nulls {
		nulls[i] = NullValue()
	}
	ev := qr.evaluator(base.one(it.data.t, it.name, nulls))
	col := 0
	for _, item := range list {
		if item.Star {
			if item.Table == nil || item.Table.Schema == nil && item.Table.Name.Name == it.name {
				col += len(it.data.t.Columns)
			}
			continue
		}
		if col < len(out.cols) && out.cols[col].Type.Kind() == 0 {
			t, err := ev.typeOf(item.Expr, types.Type{})
			switch {
			case errors.Is(err, errNotRun):
			case err != nil:
				return err
			default:
				out.cols[col].Type = t
			}
		}
		col++
	}
	return nil
}

// join calls emit with each row of the FROM item of items that WHERE
// passes, as a frame of the level of base, as pick passes them.
func (qr *queryRun) join(items []fromItem, where syntax.Expr, base *frame, out *relation, emit func(*frame) error) error {
	it := items[0]
	rows, err := qr.candidates(it, nil, items, andTerms(where), base)
	if err != nil {
		return err
	}
	pass, fails, failed, err := qr.evaluator(base).pick(it.data.t, it.name, where, rows)
	if err != nil {
		return err
	}
	out.fails |= fails
	out.ok = out.ok && !failed
	for _, r := range pass {
		if err := emit(base.one(it.data.t, it.name, r.row)); err != nil {
			return err
		}
	}
	return nil
}

// andTerms returns the terms of the top AND of the condition c, or c alone,
// or none for a nil condition. An AND among the terms gives its terms in its
// place, as the server reads a AND (b AND c) as a AND b AND c, and narrows
// the rows that it reads by each of them: parentheses do not change the
// rows that a statement reads.
func andTerms(c syntax.Expr) []syntax.Expr {
	ch, ok := c.(*syntax.Chain)
	switch {
	case c == nil:
		return nil
	case !ok || ch.Op != syntax.OpAnd:
		return []syntax.Expr{c}
	}
	var terms []syntax.Expr
	for _, term := range ch.Terms {
		terms = append(terms, andTerms(term)...)
	}
	return terms
}

// candidates returns the rows of the FROM item it that the conditions with
// the terms terms can pass: the rows at the value of its column k that a
// term <it.name>.k = <value> gives from the frame f of the items before
// it, or else every row. before holds the names of those items, and level
// every FROM item of the level.
func (qr *queryRun) candidates(it fromItem, before []string, level []fromItem, terms []syntax.Expr, f *frame) ([]keyedRow, error) {
	if it.data.key < 0 {
		return it.data.rows, nil
	}
	for _, term := range terms {
		b, ok := term.(*syntax.Binary)
		if !ok || b.Op != syntax.OpEq {
			continue
		}
		for _, sides := range [][2]syntax.Expr{{b.L, b.R}, {b.R, b.L}} {
			if !isKeyOf(sides[0], it.name) || !givenBefore(sides[1], before, level) {
				continue
			}
			ev := qr.evaluator(f)
			o, err := ev.eval(sides[1], int64Type)
			if err != nil {
				return nil, err
			}
			switch {
			case !o.ok || o.v.kind() != types.Int64 && !o.v.isNull():
			case o.v.isNull():
				return nil, nil
			default:
				return it.data.at(*o.v.Int64), nil
			}
		}
	}
	return it.data.rows, nil
}

// isKeyOf reports whether e is <name>.k.
func isKeyOf(e syntax.Expr, name string) bool {
	ref, ok := e.(*syntax.ColumnRef)
	return ok && len(ref.Parts) == 2 && ref.Parts[0].Name == name && ref.Parts[1].Name == "k"
}

// givenBefore reports whether the value of e is known before a FROM item
// is read: e is a parameter, a literal, or a column of an item of before,
// or of a level around the level whose items are level. A reference whose
// first name is a column of an item of level, such as st.x for the field x
// of the Struct column st, reads that item, so it is not known before.
func givenBefore(e syntax.Expr, before []string, level []fromItem) bool {
	switch e := e.(type) {
	case *syntax.Param, *syntax.Literal:
		return true
	case *syntax.ColumnRef:
		if len(e.Parts) < 2 {
			return false
		}
		first := e.Parts[0].Name
		named := false
		for _, it := range level {
			if _, isColumn := it.data.t.ColumnIndexByName(first); isColumn {
				return false
			}
			named = named || it.name == first
		}
		return slices.Contains(before, first) || !named
	}
	return false
}

// cut returns the rows of the query q after its ORDER BY and LIMIT, from
// the rows rel. Without ORDER BY, LIMIT marks the rows as any of them, and
// ORDER BY without LIMIT changes no row.
func (qr *queryRun) cut(q *syntax.Query, rel relation) (relation, error) {
	if q.Limit == nil {
		return rel, nil
	}
	n, err := qr.count(q.Limit, len(rel.rows))
	if err != nil {
		return relation{}, err
	}
	if len(q.OrderBy) == 0 {
		rel.limit = n
		return rel, nil
	}
	rows, order, err := sorted(q, rel)
	if err != nil {
		return relation{}, err
	}
	to := min(n, len(rows))
	if to > 0 && to < len(rows) && order(rows[to-1], rows[to]) == 0 {
		return relation{}, notRunForm("ORDER BY with equal values at the cut of LIMIT")
	}
	rel.rows = rows[:to]
	return rel, nil
}

// sorted returns the rows of rel, the rows of the query q, in the order of
// ORDER BY of q, and the order of two rows by ORDER BY.
func sorted(q *syntax.Query, rel relation) ([][]Value, func(a, b []Value) int, error) {
	type key struct {
		pos        int
		desc       bool
		nullsFirst bool
	}
	keys := make([]key, len(q.OrderBy))
	for k, o := range q.OrderBy {
		ref, ok := o.Expr.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) == 0 {
			return nil, nil, notRunForm("an item of ORDER BY that is not the name of a column or path of the result")
		}
		targetName := ref.Parts[len(ref.Parts)-1].Name
		pos := -1
		for i, c := range rel.cols {
			if c.Name != targetName {
				continue
			}
			if pos >= 0 {
				return nil, nil, notRunForm("ORDER BY of the name %s of two columns", c.Name)
			}
			pos = i
		}
		if pos < 0 {
			return nil, nil, notRunForm("ORDER BY of %s, which is no column of the result", targetName)
		}
		nullsFirst := o.Desc
		switch o.Nulls {
		case syntax.NullsFirst:
			nullsFirst = true
		case syntax.NullsLast:
			nullsFirst = false
		}
		keys[k] = key{pos: pos, desc: o.Desc, nullsFirst: nullsFirst}
	}
	var cerr error
	order := func(a, b []Value) int {
		for _, k := range keys {
			c, err := sortOrderWithNulls(a[k.pos], b[k.pos], k.desc, k.nullsFirst)
			if err != nil {
				cerr = err
			}
			if c != 0 {
				return c
			}
		}
		return 0
	}
	rows := slices.Clone(rel.rows)
	slices.SortStableFunc(rows, order)
	if cerr != nil {
		return nil, nil, notRunForm("ORDER BY of values without an order: %v", cerr)
	}
	return rows, order, nil
}

// sortOrderWithNulls returns the order of the values a and b of one column of
// ORDER BY with explicit NULL placement.
func sortOrderWithNulls(a, b Value, desc, nullsFirst bool) (int, error) {
	switch {
	case a.isNull() && b.isNull():
		return 0, nil
	case a.isNull():
		if nullsFirst {
			return -1, nil
		}
		return 1, nil
	case b.isNull():
		if nullsFirst {
			return 1, nil
		}
		return -1, nil
	}
	c, err := compareValues(a, b)
	if err != nil {
		return 0, err
	}
	if desc {
		c = -c
	}
	return c, nil
}

// count returns the value of LIMIT e, or none when e is nil.
func (qr *queryRun) count(e syntax.Expr, none int) (int, error) {
	if e == nil {
		return none, nil
	}
	ev := qr.evaluator(nil)
	o, err := ev.eval(e, int64Type)
	if err != nil {
		return 0, err
	}
	if !o.ok || o.v.Int64 == nil || *o.v.Int64 < 0 {
		return 0, notRunForm("LIMIT that is not an INT64 from 0")
	}
	n := *o.v.Int64
	if n > math.MaxInt32 {
		return math.MaxInt32, nil
	}
	return int(n), nil
}

// returning returns the rows of RETURNING with the items list of a
// statement that writes the rows rows of the table t, which it names name:
// the rows after an INSERT or an UPDATE, and before a DELETE.
func (qr *queryRun) returning(list []*syntax.SelectItem, t *catalog.Table, name string, rows [][]Value) (*relation, error) {
	items := []fromItem{{name: name, data: &tableData{t: t, key: -1}}}
	out := newRelation()
	out.cols = columnNames(list, items)
	for _, row := range rows {
		if err := qr.project(list, qr.evaluator((*frame)(nil).one(t, name, row)), &out); err != nil {
			return nil, err
		}
	}
	return &out, nil
}

// subqueryOf returns the rows of the query q of a subquery of an
// expression that ev evaluates.
func (ev *evaluator) subqueryOf(q *syntax.Query) (relation, error) {
	if ev.queries == nil {
		return relation{}, notRunForm("a subquery outside a statement on a state")
	}
	return ev.queries.subquery(q, ev.frame)
}

// exists returns the outcome of EXISTS with the query q: whether it returns
// a row.
func (ev *evaluator) exists(q *syntax.Query) (outcome, error) {
	r, err := ev.subqueryOf(q)
	if err != nil {
		return outcome{}, err
	}
	return outcome{v: BoolValue(r.shown() > 0), t: boolType, ok: r.ok, fails: r.fails}, nil
}

// scalar returns the outcome of the subquery q that gives one value: the
// value of its one row (or a Struct of its columns when len(r.cols) >= 2),
// nothing of its type when it has no row, and an error with VALUE_OUT_OF_RANGE
// when it has more than one.
func (ev *evaluator) scalar(q *syntax.Query) (outcome, error) {
	r, err := ev.subqueryOf(q)
	if err != nil {
		return outcome{}, err
	}
	if len(r.cols) == 0 || r.limit >= 0 {
		return outcome{}, notRunForm("a subquery of one value with %d columns, or with LIMIT and without ORDER BY", len(r.cols))
	}
	if len(r.cols) == 1 {
		t := orNull(r.cols[0].Type)
		out := outcome{t: t, fails: r.fails}
		switch {
		case !r.ok:
		case len(r.rows) == 0:
			out.v, out.ok = NullValue(), true
		case len(r.rows) == 1:
			out.v, out.ok = r.rows[0][0], true
		default:
			out.fails |= failRange
		}
		return out, nil
	}
	var t types.Type
	allTyped := true
	fields := make([]types.Field, len(r.cols))
	for i, c := range r.cols {
		if c.Type.Kind() == 0 {
			allTyped = false
			break
		}
		fields[i] = types.Field{Name: c.Name, Type: c.Type}
	}
	if allTyped {
		st, err := types.StructOf(fields)
		if err != nil {
			return outcome{}, notRunForm("a multi-column scalar subquery struct: %v", err)
		}
		t = orNull(st)
	}
	out := outcome{t: t, fails: r.fails}
	switch {
	case !r.ok:
	case len(r.rows) == 0:
		out.v, out.ok = NullValue(), true
	case len(r.rows) == 1:
		out.v, out.ok = StructValue(r.rows[0]...), true
	default:
		out.fails |= failRange
	}
	return out, nil
}

// arrayQuery returns the outcome of ARRAY(<query>) with the query q: the
// array of the rows of q, in the order of its ORDER BY. A query of one
// column gives the array of its values, and a query of more columns the
// array of Structs of the values of each row. The checks run only an ORDER
// BY that decides the order of every row, because without it the order of
// the elements is not decided.
func (ev *evaluator) arrayQuery(q *syntax.Query) (outcome, error) {
	r, err := ev.subqueryOf(q)
	if err != nil {
		return outcome{}, err
	}
	if r.limit >= 0 || len(q.OrderBy) == 0 {
		return outcome{}, notRunForm("ARRAY(<query>) without ORDER BY, whose elements have no order")
	}
	out := outcome{fails: r.fails}
	if !r.ok {
		return out, nil
	}
	rows, order, err := sorted(q, r)
	if err != nil {
		return outcome{}, err
	}
	elems := make([]Value, len(rows))
	for i, row := range rows {
		if i > 0 && order(rows[i-1], row) == 0 {
			return outcome{}, notRunForm("ARRAY(<query>) whose ORDER BY gives two rows one place")
		}
		if len(row) == 1 {
			elems[i] = row[0]
			continue
		}
		elems[i] = StructValue(row...)
	}
	out.v, out.ok = ArrayValue(elems...), true
	return out, nil
}

// inQuery returns the outcome of [NOT] IN with a subquery, by the 3-valued
// logic of '=': FALSE when the subquery returns no row, TRUE when a value
// is equal, NULL when the value is NULL or no value is equal and one is
// NULL, and FALSE otherwise.
func (ev *evaluator) inQuery(e *syntax.In) (outcome, error) {
	x, err := ev.eval(e.X, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	out := outcome{t: boolType, fails: x.fails}
	if !x.ok {
		return out, nil
	}
	r, err := ev.subqueryOf(e.Query)
	if err != nil {
		return outcome{}, err
	}
	if len(r.cols) != 1 || r.limit >= 0 {
		return outcome{}, notRunForm("IN with a subquery of %d columns, or with LIMIT and without ORDER BY", len(r.cols))
	}
	out.fails |= r.fails
	if !r.ok {
		return out, nil
	}
	if err := comparable(syntax.OpEq, x.t, r.cols[0].Type); err != nil {
		return outcome{}, err
	}
	found, unknown := false, false
	for _, row := range r.rows {
		v := row[0]
		if x.v.isNull() || v.isNull() {
			unknown = true
			continue
		}
		c, err := compareValues(x.v, v)
		if err != nil {
			return outcome{}, err
		}
		if c == 0 && sameTenant(x.v, v) {
			found = true
			break
		}
	}
	switch {
	case found:
		out.v = BoolValue(!e.Not)
	case unknown:
		out.v = NullValue()
	default:
		out.v = BoolValue(e.Not)
	}
	out.ok = true
	return out, nil
}

// match returns the position in the row r of the column that e names (or -1
// and the link when e starts with a table-level LINK), and the names of the
// fields or path steps after it. ok is false when e names no column or link of
// r. The first name is the column or link when the table has one of that name.
// Otherwise it is the table, by the name by which the statement names it,
// or the namespace public before that name.
func (r *rowScope) match(e *syntax.ColumnRef) (pos int, lnk *catalog.Link, fields []string, ok bool, err error) {
	names := make([]string, len(e.Parts))
	for i, p := range e.Parts {
		names[i] = p.Name
	}
	_, isColumn := r.t.ColumnIndexByName(names[0])
	_, isLink := r.t.LinkByName(names[0])
	isMember := isColumn || isLink
	switch {
	case isMember && len(names) > 1 && names[0] == r.name:
		return 0, nil, nil, false, notRunForm("the name %s, which names the table and a column", names[0])
	case isMember:
	case len(names) > 1 && names[0] == r.name:
		names = names[1:]
	case len(names) > 2 && names[0] == catalog.PublicName && names[1] == r.name:
		names = names[2:]
	default:
		return 0, nil, nil, false, nil
	}
	if i, found := r.t.ColumnIndexByName(names[0]); found {
		return i, nil, names[1:], true, nil
	}
	if l, found := r.t.LinkByName(names[0]); found {
		return -1, &l, names[1:], true, nil
	}
	return 0, nil, nil, false, fmt.Errorf("%w: the table %s has no column %s", errNoColumn, r.name, names[0])
}
