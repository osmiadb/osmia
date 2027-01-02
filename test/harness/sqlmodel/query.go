package sqlmodel

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model runs each query on a state with the functions of this file: a
// SELECT, the query of INSERT ... SELECT, and the subqueries of the
// expressions. It runs the forms that the load sends:
//
//   - WITH, whose queries the parts after them read by their names;
//   - SELECT parts joined by UNION and UNION ALL;
//   - in a SELECT part: FROM with one table or query of WITH, with or
//     without AS, or a standalone unnest of an Array; WHERE; GROUP BY,
//     HAVING, and the aggregate functions (group.go); the items '*',
//     <name>.*, and expressions with or without AS; and DISTINCT;
//   - ORDER BY, and LIMIT. In a query of one SELECT part, an item of ORDER
//     BY can be an expression of the level of the items of the SELECT that
//     is no column of the result: each row carries its value after the
//     columns of the result until the query sorts them. In a UNION, an item
//     names a column of the result;
//   - EXISTS, a subquery that gives one value, and IN with a subquery, in
//     the expressions. A subquery can read the rows of the levels around
//     it.
//
// The query reads the tables of its binding (Bind) by their object IDs, and
// the rows of a table of the state in the layout of the definition of the
// binding (ProjectRow): a column that the state no longer has fails the
// query before it reads a row.
//
// A level of a query passes the rows of its FROM item as a read of one
// table does (pick): a row outside a range of the key that a term of WHERE
// gives does not pass, and the errors of the expressions on it can happen
// or not.
//
// LIMIT without ORDER BY gives any rows of the query, as many as LIMIT
// says. A check compares the rows of such a query with all the rows of
// the query, as a part of them. ORDER BY with LIMIT sorts by values that the
// load keeps unique where the cut falls, so the rows of the cut are known.
//
// Two shortcuts save time, and change no result. A subquery that reads no
// row of a level around it gives the same rows at each evaluation in one
// statement, so the model computes it once. And the model takes the rows of
// a FROM item at one value of an INT64 column when a term <column> = <value>
// of WHERE gives that value from the levels around it: the term passes no
// other row.
//
// A query with ORDER BY gives its rows in that order. A query without LIMIT
// gives the same rows in any order, and the checks compare them as a set.

// errReadsOuter says that a subquery read a row of a level around it, in
// an evaluation that gives it none, to find whether its rows depend on
// that row.
var errReadsOuter = errors.New("the subquery reads a row of a level around it")

// QueryNames returns the names of the tables that the query q reads, each
// once, in the order of the text: the names of its FROM items, and of those
// of its subqueries and of its queries of WITH, but the names of the
// queries of WITH. It reads the text alone, against no catalog. It returns
// an error that wraps errNotRun for a form that the model does not run.
func QueryNames(q *syntax.Query) ([]string, error) {
	var names []string
	err := queryNames(q, nil, func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	})
	return names, err
}

// queryNames calls add with the name of each table that the query q reads,
// as QueryNames says. with holds the names of the queries of WITH that q
// can read.
func queryNames(q *syntax.Query, with []string, add func(string)) error {
	for _, c := range q.With {
		if err := queryNames(c.Query, with, add); err != nil {
			return err
		}
		with = append(slices.Clip(with), c.Name.Name)
	}
	var exprs []syntax.Expr
	for _, s := range q.Selects {
		if s.From != nil {
			if s.From.Unnest != nil {
				return NotRunForm("unnest after a comma in FROM")
			}
			switch f := s.From.First.(type) {
			case *syntax.TableFunc:
				if !strings.EqualFold(f.Name.Name, "unnest") || len(f.Args) != 1 {
					return NotRunForm("the FROM table function %s", f.Name.Name)
				}
				exprs = append(exprs, f.Args...)
			case *syntax.TableName:
				if f.Name.Schema != nil {
					return NotRunForm("a FROM item of another namespace")
				}
				if name := f.Name.Name.Name; !slices.Contains(with, name) {
					add(name)
				}
			default:
				return NotRunForm("the FROM item %T", f)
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
		err := WalkExpr(e, func(x syntax.Expr) error {
			var sub *syntax.Query
			switch x := x.(type) {
			case *syntax.In:
				sub = x.Query
			case *syntax.Exists:
				sub = x.Query
			case *syntax.Subquery:
				sub = x.Query
			case *syntax.ArrayQuery:
				sub = x.Query
			}
			if sub == nil {
				return nil
			}
			return queryNames(sub, with, add)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// WalkExpr calls visit with e, which can be nil, and with each expression
// under it, but the expressions of the queries of its subqueries. It
// returns the first error of visit, and an error that wraps errNotRun for
// an expression of a form that it does not know.
func WalkExpr(e syntax.Expr, visit func(syntax.Expr) error) error {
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
	case *syntax.Tuple:
		kids = e.Elems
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
		return NotRunForm("the expression %T", e)
	}
	for _, k := range kids {
		if err := WalkExpr(k, visit); err != nil {
			return err
		}
	}
	return nil
}

// relation is the rows that a query gives: the names and the types of its
// columns, and the values of each row. ok is false when the query fails,
// with an error of a reason of fails. When ok, fails holds the reasons of
// the errors that the query can end with instead.
type relation struct {
	cols  []catalog.Column
	rows  [][]Value
	ok    bool
	fails Failures
	// limit is the number of the rows of a query with LIMIT and without
	// ORDER BY, which returns that many of rows, or all of them when they
	// are fewer. It is -1 for a query that returns rows.
	limit int
	// tied says that ORDER BY of the query gives two of its rows one place.
	tied bool
}

// newRelation returns a relation of no row and no error with the columns
// cols.
func newRelation(cols []catalog.Column) relation {
	return relation{cols: slices.Clone(cols), ok: true, limit: -1}
}

// gives reports whether rows, the texts of the rows that a query returned,
// as resultSet gives them, are rows that r can return.
func (r relation) gives(rows []string) bool {
	want := history.RowSet(r.rows)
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

// ResultSet returns the rows that a server returned for a query, as
// history.RowSet gives them, with ResultValue for each value.
func ResultSet(rows [][]Value) []string {
	out := make([][]Value, len(rows))
	for i, row := range rows {
		out[i] = make([]Value, len(row))
		for j, v := range row {
			out[i][j] = ResultValue(v)
		}
	}
	return history.RowSet(out)
}

// ResultValue returns v, a value of an expression that a read returns, as
// the checks compare it: a FLOAT64 of -0 is 0. The rules keep -0 out of the
// values that a column holds, and do not say whether an expression gives -0
// or 0.
func ResultValue(v Value) Value {
	if v.Float64 != nil && *v.Float64 == 0 {
		return history.Float64Value(0)
	}
	return v
}

// frame is the rows that an expression reads: the row of each FROM item of
// its query level, and the frame of the level around it, or nil.
type frame struct {
	items []rowScope
	outer *frame
	// with holds the queries of WITH that the level can read.
	with *withScope
	// wall says that the frame stands for the levels around a subquery in
	// an evaluation that gives it none: a column that the subquery reads
	// there ends the evaluation with errReadsOuter.
	wall bool
}

// one returns the frame of a level with one FROM item: the table t at the
// row row. The level is the level of f, whose frame around it and queries
// of WITH it keeps. f can be nil.
func (f *frame) one(t *catalog.Table, row []Value) *frame {
	out := &frame{items: []rowScope{{t: t, row: row}}}
	if f != nil {
		out.outer, out.with = f.outer, f.with
	}
	return out
}

// at returns the row of the FROM item item of the level up levels out from
// f, which a binding names.
func (f *frame) at(up, item int) (*rowScope, error) {
	l := f
	for range up {
		if l == nil {
			break
		}
		l = l.outer
		if l != nil && l.wall {
			return nil, errReadsOuter
		}
	}
	if l == nil || l.wall || item >= len(l.items) {
		return nil, NotRunForm("a column reference of a level that the evaluation does not have")
	}
	return &l.items[item], nil
}

// withScope is a query of WITH that a level can read, with its rows, and
// the queries of WITH before it.
type withScope struct {
	cte  *syntax.CTE
	data *tableData
	// ok and fails are those of the rows of the query.
	ok    bool
	fails Failures
	next  *withScope
}

// find returns the query of WITH c, or nil.
func (w *withScope) find(c *syntax.CTE) *withScope {
	for ; w != nil; w = w.next {
		if w.cte == c {
			return w
		}
	}
	return nil
}

// tableData is a table that a statement reads, or the rows of a query of
// WITH or of unnest as a table with the columns of the query, with its rows
// in the layout of t.
type tableData struct {
	layout TenantLayout
	t      *catalog.Table
	rows   []Row
	// byCol holds the rows at each value of an INT64 column, by the position
	// of the column, which at fills when it first needs it.
	byCol map[int]map[int64][]Row
	// keyed holds the rows by the texts of their keys, which rowOf fills
	// when it first needs it.
	keyed map[string][]Value
}

// rowOf returns the row whose text of its key, which RowKey returns, is
// key.
func (d *tableData) rowOf(key string) ([]Value, bool) {
	if d.keyed == nil {
		d.keyed = make(map[string][]Value, len(d.rows))
		for _, r := range d.rows {
			d.keyed[r.Key] = r.Values
		}
	}
	row, ok := d.keyed[key]
	return row, ok
}

// at returns the rows whose INT64 column at pos has the value k.
func (d *tableData) at(pos int, k int64) []Row {
	if d.byCol == nil {
		d.byCol = map[int]map[int64][]Row{}
	}
	idx, ok := d.byCol[pos]
	if !ok {
		idx = map[int64][]Row{}
		for _, r := range d.rows {
			if v := r.Values[pos].Int64; v != nil {
				idx[*v] = append(idx[*v], r)
			}
		}
		d.byCol[pos] = idx
	}
	return idx[k]
}

// queryRun runs the queries of one statement with its bindings on the
// state of src, with the parameters and the values of NOW() and uuidv7() of
// ev, for the tenant tenant, or for every tenant when it is "". A queryRun
// of typing reads no state: a subquery gives the columns of its binding and
// no row.
type queryRun struct {
	b      *Bound
	src    Tables
	tenant string
	ev     evaluator
	typing bool
	// tables holds the tables that the statement read, by their IDs.
	tables map[catalog.ObjectID]*tableData
	// kept holds the rows of each subquery that reads no row of a level
	// around it, and correlated the subqueries that read one.
	kept       map[*syntax.Query]relation
	correlated map[*syntax.Query]bool
}

// newQueryRun returns the runner of the queries of the bound statement b on
// the state src for the tenant tn, with the parameters and the values of
// NOW() and uuidv7() of ev.
func newQueryRun(b *Bound, src Tables, tn string, ev evaluator) *queryRun {
	qr := &queryRun{b: b, src: src, tenant: tn, ev: ev, tables: map[catalog.ObjectID]*tableData{}, kept: map[*syntax.Query]relation{}, correlated: map[*syntax.Query]bool{}}
	qr.ev.b = b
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

// table returns the table id of the state, with its rows that the tenant of
// qr sees in the layout of the definition of the binding. It fails with
// ErrNoTable when the state has no table id, and with ErrNoColumn when the
// state no longer has a column, a field of a Struct, or a link that the
// statement names.
func (qr *queryRun) table(id catalog.ObjectID) (*tableData, error) {
	if d, ok := qr.tables[id]; ok {
		return d, nil
	}
	def, _, ok := qr.b.cat.TableByID(id)
	if !ok {
		return nil, fmt.Errorf("the catalog of the binding has no table %d", id)
	}
	if qr.typing {
		return &tableData{layout: qr.b.cat.Layout(), t: def}, nil
	}
	at, ok := qr.src.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: the state has no table %d", ErrNoTable, id)
	}
	for _, c := range def.Columns {
		if _, ok := at.ColumnIndex(c.ID); !ok && qr.b.named[id][c.ID] {
			return nil, fmt.Errorf("%w %s: the state has no column %d of the table %d", ErrNoColumn, c.Name, c.ID, id)
		}
	}
	for _, f := range qr.b.fields[id] {
		if i, ok := at.ColumnIndex(f.col); ok && !hasFields(at.Columns[i].Type, f.ids) {
			return nil, fmt.Errorf("%w: the state has no field %v of the column %d of the table %d", ErrNoColumn, f.ids, f.col, id)
		}
	}
	for _, l := range qr.b.links[id] {
		if _, ok := at.LinkByID(l); !ok {
			return nil, fmt.Errorf("%w: the state has no link %d of the table %d", ErrNoColumn, l, id)
		}
	}
	rows, err := qr.src.Rows(id, qr.tenant)
	if err != nil {
		return nil, err
	}
	d := &tableData{layout: qr.b.cat.Layout(), t: def, rows: make([]Row, len(rows))}
	for i, r := range rows {
		d.rows[i] = Row{Key: r.Key, Values: ProjectRow(r.Values, at, def)}
	}
	qr.tables[id] = d
	return d, nil
}

// hasFields reports whether a value of the type t has the fields ids, each
// in the value of the field before it, through the elements of Arrays and
// the values of Maps.
func hasFields(t types.Type, ids []types.FieldID) bool {
	for _, id := range ids {
		t = t.ValueType().NonNull()
		for t.Kind() == types.Array || t.Kind() == types.Map {
			if t.Kind() == types.Array {
				t = t.Elem().ValueType().NonNull()
			} else {
				t = t.Value().ValueType().NonNull()
			}
		}
		if t.Kind() != types.Struct {
			return false
		}
		k := slices.IndexFunc(t.Fields(), func(f types.Field) bool { return f.ID == id })
		if k < 0 {
			return false
		}
		t = t.Fields()[k].Type
	}
	return true
}

// readTables reads each table of the binding, so that a query fails when
// the state lacks one, as the server fails before it reads a row.
func (qr *queryRun) readTables() error {
	for _, id := range qr.b.tables {
		if _, err := qr.table(id); err != nil {
			return err
		}
	}
	return nil
}

// subquery returns the rows of the query q of a subquery in the frame f.
// It computes the rows of a subquery that reads no row of a level around
// it once.
func (qr *queryRun) subquery(q *syntax.Query, f *frame) (relation, error) {
	if qr.typing {
		return newRelation(qr.b.queries[q].cols), nil
	}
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
			return relation{}, NotRunForm("a query of WITH with LIMIT and without ORDER BY")
		}
		rows := make([]Row, len(r.rows))
		for i, row := range r.rows {
			rows[i] = Row{Values: row}
		}
		with = &withScope{cte: c, data: &tableData{t: qr.b.ctes[c], rows: rows}, ok: r.ok, fails: r.fails, next: with}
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
	sb := qr.b.selects[s]
	out := newRelation(sb.cols)
	base := &frame{outer: outer, with: with}
	var it *tableData
	if sb.from != nil {
		var err error
		if it, err = qr.fromItem(sb.from, with, &out); err != nil {
			return relation{}, err
		}
	}
	var err error
	switch {
	case sb.grouped:
		err = qr.groups(s, sb, it, base, &out)
	case sb.from == nil:
		err = qr.project(s, sb, qr.evaluator(base), &out)
	default:
		err = qr.join(it, s.Where, base, &out, func(f *frame) error { return qr.project(s, sb, qr.evaluator(f), &out) })
	}
	if err != nil {
		return relation{}, err
	}
	if s.Distinct {
		out.rows = distinctRows(out.rows)
	}
	return out, nil
}

// fromItem returns the rows of the FROM item fb, with the queries of WITH
// with. It adds to out the errors of the query of WITH or of the Array of
// unnest that it reads.
func (qr *queryRun) fromItem(fb *fromBind, with *withScope, out *relation) (*tableData, error) {
	switch {
	case fb.cte != nil:
		w := with.find(fb.cte)
		if w == nil {
			return nil, fmt.Errorf("the query of WITH %s is not in the frame", fb.cte.Name.Name)
		}
		out.ok, out.fails = out.ok && w.ok, out.fails|w.fails
		return w.data, nil
	case fb.unnest != nil:
		return qr.unnestItem(fb, out)
	case fb.events != nil:
		return nil, NotRunForm("a read of the events of a Stream or a Queue")
	}
	return qr.table(fb.table)
}

// unnestItem returns the rows of a standalone FROM unnest(arg) AS
// alias(cols...): a row for each element of the Array, of the fields of a
// Struct element, or of the element for one column. A column without a type
// takes the type of its values.
func (qr *queryRun) unnestItem(fb *fromBind, out *relation) (*tableData, error) {
	def := &catalog.Table{ColumnSchema: catalog.ColumnSchema{Columns: slices.Clone(fb.def.Columns)}}
	cols := def.Columns
	ev := qr.evaluator(nil)
	arr, err := ev.eval(fb.unnest.Args[0], types.Type{})
	if err != nil {
		return nil, err
	}
	out.fails |= arr.fails
	if !arr.ok {
		out.ok = false
		return &tableData{t: def}, nil
	}
	if arr.v.IsNull() || arr.v.Array == nil {
		out.ok = false
		out.fails |= FailType
		return &tableData{t: def}, nil
	}
	rows := make([]Row, 0, len(*arr.v.Array))
	for _, el := range *arr.v.Array {
		var vals []Value
		switch {
		case el.Struct != nil && len(*el.Struct) == len(cols):
			vals = slices.Clone(*el.Struct)
		case len(cols) == 1 && el.Struct == nil:
			vals = []Value{el}
		default:
			return nil, NotRunForm("unnest element does not match %d columns", len(cols))
		}
		for i := range cols {
			if cols[i].Type.Kind() != 0 {
				sv, serr := StoreValue(vals[i], cols[i].Type)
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
			} else if !vals[i].IsNull() {
				cols[i].Type = typeOfValue(vals[i])
			}
		}
		rows = append(rows, Row{Values: vals})
	}
	return &tableData{t: def, rows: rows}, nil
}

// project adds to out the row of the items of the SELECT part s, which ev
// evaluates in its frame, and after them the values of the expressions of
// ORDER BY that are no column of the result. A column of the result whose
// binding gives no type takes the type of its first row.
func (qr *queryRun) project(s *syntax.Select, sb *selectBind, ev evaluator, out *relation) error {
	row := make([]Value, 0, len(out.cols))
	for i, it := range s.Items {
		if it.Star {
			if !sb.stars[i] || ev.frame == nil || len(ev.frame.items) == 0 {
				return NotRunForm("a SELECT whose '*' names no FROM item")
			}
			for _, v := range ev.frame.items[0].row {
				row = append(row, ResultValue(v))
			}
			continue
		}
		o, err := ev.eval(it.Expr, types.Type{})
		if err != nil {
			return err
		}
		out.fails |= o.fails
		out.ok = out.ok && o.ok
		if len(row) < len(out.cols) && out.cols[len(row)].Type.Kind() == 0 {
			out.cols[len(row)].Type = o.t
		}
		row = append(row, ResultValue(o.v))
	}
	if len(row) != len(out.cols) {
		return NotRunForm("a SELECT of %d values with %d columns", len(row), len(out.cols))
	}
	for _, x := range sb.sorts {
		o, err := ev.eval(x, types.Type{})
		if err != nil {
			return err
		}
		out.fails |= o.fails
		out.ok = out.ok && o.ok
		row = append(row, o.v)
	}
	out.rows = append(out.rows, row)
	return nil
}

// join calls emit with each row of the FROM item it that WHERE passes, as a
// frame of the level of base, as pick passes them.
func (qr *queryRun) join(it *tableData, where syntax.Expr, base *frame, out *relation, emit func(*frame) error) error {
	rows, err := qr.candidates(it, andTerms(where), base)
	if err != nil {
		return err
	}
	pass, fails, failed, err := qr.evaluator(base).pick(it.t, where, rows, qr.tenant == "")
	if err != nil {
		return err
	}
	out.fails |= fails
	out.ok = out.ok && !failed
	for _, r := range pass {
		if err := emit(base.one(it.t, r.Values)); err != nil {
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
// the terms terms can pass: the rows at the value of an INT64 column of it
// that a term <column> = <value> gives from the frame f of the levels
// around it, or else every row.
func (qr *queryRun) candidates(it *tableData, terms []syntax.Expr, f *frame) ([]Row, error) {
	for _, term := range terms {
		b, ok := term.(*syntax.Binary)
		if !ok || b.Op != syntax.OpEq {
			continue
		}
		for _, sides := range [][2]syntax.Expr{{b.L, b.R}, {b.R, b.L}} {
			pos, ok := qr.itemColumn(sides[0], it)
			if !ok || !qr.givenBefore(sides[1]) {
				continue
			}
			ev := qr.evaluator(f)
			o, err := ev.eval(sides[1], int64Type)
			if err != nil {
				return nil, err
			}
			switch {
			case !o.ok || KindOf(o.v) != types.Int64 && !o.v.IsNull():
			case o.v.IsNull():
				return nil, nil
			default:
				return it.at(pos, *o.v.Int64), nil
			}
		}
	}
	return it.rows, nil
}

// itemColumn returns the position of the INT64 column of the FROM item it
// of the level that the bound expression e reads as a whole.
func (qr *queryRun) itemColumn(e syntax.Expr, it *tableData) (int, bool) {
	ref, ok := e.(*syntax.ColumnRef)
	if !ok {
		return 0, false
	}
	cr := qr.b.refs[ref]
	if cr == nil || cr.up != 0 || cr.item != 0 || len(cr.path.hops) > 0 || len(cr.path.fields) > 0 || cr.path.proj != nil {
		return 0, false
	}
	return cr.path.col, it.t.Columns[cr.path.col].Type.Kind() == types.Int64
}

// givenBefore reports whether the value of the bound expression e is known
// before the FROM item of its level is read: e is a parameter, a literal,
// or a column of a level around it.
func (qr *queryRun) givenBefore(e syntax.Expr) bool {
	switch e := e.(type) {
	case *syntax.Param, *syntax.Literal:
		return true
	case *syntax.ColumnRef:
		cr := qr.b.refs[e]
		return cr != nil && cr.up > 0
	}
	return false
}

// cut returns the rows of the query q after its ORDER BY and LIMIT, from
// the rows rel: sorted, without the values of ORDER BY after the columns of
// the result. Without ORDER BY, LIMIT marks the rows as any of them. A
// UNION whose ORDER BY names no column of the result fails only with LIMIT.
// The rows of a query that fails are not sorted: a value that failed has
// no order.
func (qr *queryRun) cut(q *syntax.Query, rel relation) (relation, error) {
	n := -1
	if q.Limit != nil {
		var err error
		if n, err = qr.count(q.Limit, len(rel.rows)); err != nil {
			return relation{}, err
		}
		if len(q.OrderBy) == 0 {
			rel.limit = n
			return rel, nil
		}
	}
	qb := qr.b.queries[q]
	switch {
	case len(q.OrderBy) == 0, qb.orderErr != nil && n < 0:
		return rel, nil
	case qb.orderErr != nil:
		return relation{}, qb.orderErr
	case !rel.ok:
		rel.rows = columnsOf(rel.rows, len(rel.cols))
		return rel, nil
	}
	rows, order, err := sortRelation(qb.order, rel.rows)
	if err != nil {
		return relation{}, err
	}
	if n >= 0 {
		to := min(n, len(rows))
		if to > 0 && to < len(rows) && order(rows[to-1], rows[to]) == 0 {
			return relation{}, NotRunForm("ORDER BY with equal values at the cut of LIMIT")
		}
		rows = rows[:to]
	}
	for i := 1; i < len(rows); i++ {
		rel.tied = rel.tied || order(rows[i-1], rows[i]) == 0
	}
	rel.rows = columnsOf(rows, len(rel.cols))
	return rel, nil
}

// columnsOf returns the rows without the values of ORDER BY after their
// first w values, the columns of the result.
func columnsOf(rows [][]Value, w int) [][]Value {
	out := make([][]Value, len(rows))
	for i, row := range rows {
		out[i] = row[:w:w]
	}
	return out
}

// sortRelation returns the rows in the order of the keys, and the order of
// two rows by the keys.
func sortRelation(keys []sortKey, in [][]Value) ([][]Value, func(a, b []Value) int, error) {
	var cerr error
	order := func(a, b []Value) int {
		for _, k := range keys {
			c, err := SortOrder(a[k.pos], b[k.pos], k.desc, k.nullsFirst)
			if err != nil {
				cerr = err
			}
			if c != 0 {
				return c
			}
		}
		return 0
	}
	rows := slices.Clone(in)
	slices.SortStableFunc(rows, order)
	if cerr != nil {
		return nil, nil, NotRunForm("ORDER BY of values without an order: %v", cerr)
	}
	return rows, order, nil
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
		return 0, NotRunForm("LIMIT that is not an INT64 from 0")
	}
	n := *o.v.Int64
	if n > math.MaxInt32 {
		return math.MaxInt32, nil
	}
	return int(n), nil
}

// subqueryOf returns the rows of the query q of a subquery of an
// expression that ev evaluates.
func (ev *evaluator) subqueryOf(q *syntax.Query) (relation, error) {
	if ev.queries == nil {
		return relation{}, NotRunForm("a subquery outside a statement on a state")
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
	return outcome{v: history.BoolValue(r.shown() > 0), t: boolType, ok: r.ok, fails: r.fails}, nil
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
		return outcome{}, NotRunForm("a subquery of one value with %d columns, or with LIMIT and without ORDER BY", len(r.cols))
	}
	if len(r.cols) == 1 {
		t := orNull(r.cols[0].Type)
		out := outcome{t: t, fails: r.fails}
		switch {
		case !r.ok:
		case len(r.rows) == 0:
			out.v, out.ok = history.NullValue(), true
		case len(r.rows) == 1:
			out.v, out.ok = r.rows[0][0], true
		default:
			out.fails |= FailRange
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
			return outcome{}, NotRunForm("a multi-column scalar subquery struct: %v", err)
		}
		t = orNull(st)
	}
	out := outcome{t: t, fails: r.fails}
	switch {
	case !r.ok:
	case len(r.rows) == 0:
		out.v, out.ok = history.NullValue(), true
	case len(r.rows) == 1:
		out.v, out.ok = history.StructValue(r.rows[0]...), true
	default:
		out.fails |= FailRange
	}
	return out, nil
}

// arrayQuery returns the outcome of ARRAY(<query>) with the query q: the
// array of the rows of q, in the order of its ORDER BY. A query of one
// column gives the array of its values, and a query of more columns the
// array of Structs of the values of each row. The model runs only an ORDER
// BY that decides the order of every row, because without it the order of
// the elements is not decided.
func (ev *evaluator) arrayQuery(q *syntax.Query) (outcome, error) {
	r, err := ev.subqueryOf(q)
	if err != nil {
		return outcome{}, err
	}
	if r.limit >= 0 || len(q.OrderBy) == 0 {
		return outcome{}, NotRunForm("ARRAY(<query>) without ORDER BY, whose elements have no order")
	}
	if qb := ev.queries.b.queries[q]; qb.orderErr != nil {
		return outcome{}, qb.orderErr
	}
	out := outcome{fails: r.fails}
	if !r.ok {
		return out, nil
	}
	if r.tied {
		return outcome{}, NotRunForm("ARRAY(<query>) whose ORDER BY gives two rows one place")
	}
	elems := make([]Value, len(r.rows))
	for i, row := range r.rows {
		if len(row) == 1 {
			elems[i] = row[0]
			continue
		}
		elems[i] = history.StructValue(row...)
	}
	out.v, out.ok = history.ArrayValue(elems...), true
	return out, nil
}

// inQuery returns the outcome of [NOT] IN with a subquery, by the 3-valued
// logic of '=': FALSE when the subquery returns no row, TRUE when a value
// is equal, NULL when the value is NULL or no value is equal and one is
// NULL, and FALSE otherwise.
func (ev *evaluator) inQuery(e *syntax.In) (outcome, error) {
	if left, ok := e.X.(*syntax.Tuple); ok {
		return ev.tupleInQuery(e, left)
	}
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
		return outcome{}, NotRunForm("IN with a subquery of %d columns, or with LIMIT and without ORDER BY", len(r.cols))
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
		if x.v.IsNull() || v.IsNull() {
			unknown = true
			continue
		}
		c, err := CompareValues(x.v, v)
		if err != nil {
			return outcome{}, err
		}
		if c == 0 {
			found = true
			break
		}
	}
	switch {
	case found:
		out.v = history.BoolValue(!e.Not)
	case unknown:
		out.v = history.NullValue()
	default:
		out.v = history.BoolValue(e.Not)
	}
	out.ok = true
	return out, nil
}

// RowInputs returns the number of the input rows of the statement s with
// the parameters params, and true when its input rows have positions: an
// INSERT, into a table or into dead_letters(), with VALUES or with a query
// that reads a standalone unnest of a parameter, and an EMIT with VALUES and
// no FROM, or whose FROM is a standalone unnest of a parameter, without
// WHERE and ORDER BY. The load sends no aggregate function in such a query.
func RowInputs(s syntax.Statement, params []Value) (int, bool) {
	unnestOf := func(from *syntax.From) (int, bool) {
		if from == nil || from.Unnest != nil {
			return 0, false
		}
		tf, ok := from.First.(*syntax.TableFunc)
		if !ok || !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 {
			return 0, false
		}
		p, ok := tf.Args[0].(*syntax.Param)
		if !ok {
			return 0, false
		}
		v, ok := ParamOf(params, p)
		if !ok || v.Array == nil {
			return 0, false
		}
		return len(*v.Array), true
	}
	switch s := s.(type) {
	case *syntax.Insert:
		if s.Query == nil {
			return len(s.Values), len(s.Values) > 0
		}
		q := s.Query
		if len(q.With) > 0 || len(q.Selects) != 1 || len(q.OrderBy) > 0 || q.OrderSwitch != nil || q.Limit != nil {
			return 0, false
		}
		sel := q.Selects[0]
		if sel.Distinct || sel.Where != nil || len(sel.GroupBy) > 0 || sel.Having != nil {
			return 0, false
		}
		return unnestOf(sel.From)
	case *syntax.Emit:
		if s.Query != nil {
			return 0, false
		}
		if s.From == nil {
			return len(s.Values), len(s.Values) > 0
		}
		if s.Where != nil || len(s.OrderBy) > 0 || s.OrderSwitch != nil {
			return 0, false
		}
		return unnestOf(s.From)
	}
	return 0, false
}
