package sqlmodel

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Bound is a statement whose names Bind resolved against one catalog, before
// the model reads a row: each table to its object ID and its definition at
// that catalog, each column to its position in that definition (and so to
// its column ID), each field of a Struct to its position, each link to the
// object ID of its target, each '*' to the columns that it gives, the names
// and the types of the columns of the result, and the target of a write with
// its rules. The evaluation (Tx) reads only these bindings.
type Bound struct {
	stmt   syntax.Statement
	cat    *Catalog
	params []Value
	// columns are the columns of the result: of a query, or of RETURNING.
	columns []catalog.Column
	// tables are the tables that the statement reads or writes, each once,
	// in the order in which the binding met them, and named the columns of
	// each that it names.
	tables []catalog.ObjectID
	named  map[catalog.ObjectID]map[catalog.ColumnID]bool
	// refs holds the binding of each column reference, steps the binding of
	// each step .name and .(...) of a Fold that does not start a path, and
	// keys the key of GROUP BY that each expression of a grouped SELECT
	// part reads.
	refs  map[*syntax.ColumnRef]*colRef
	steps map[*syntax.Step]*stepBind
	keys  map[syntax.Expr]int
	// selects, queries, and ctes hold the bindings of the SELECT parts, of
	// the queries, and the definitions of the queries of WITH.
	selects map[*syntax.Select]*selectBind
	queries map[*syntax.Query]*queryBind
	ctes    map[*syntax.CTE]*catalog.Table
	// inserted holds the column of each call of last_insert_value.
	inserted map[*syntax.Call]insertedRef
	// write is the binding of an INSERT, an UPDATE, or a DELETE, or nil.
	write *writeBind
	// rules holds the rules of each table that the statement writes, by its
	// definition at the catalog.
	rules map[*catalog.Table]*tableRules
	// text is the binding of the statement as its text writes it, with its
	// OPTIONAL parts and ORDER BY SWITCH, which Unparse prints.
	text *Bound
}

// colRef is the binding of a column reference: the FROM item item of the
// level up levels out from the level of the reference, and the path from
// its row.
type colRef struct {
	up, item int
	// qual is the number of the names before the path: of the table, and of
	// the namespace public before it.
	qual int
	path *path
}

// stepBind is the binding of a step of a Fold: the position of the field of
// .name, or the projection of .(...).
type stepBind struct {
	field int
	proj  *projection
}

// insertedRef is the binding of last_insert_value(<table>.<column>): the
// table and the position of the column in its definition.
type insertedRef struct {
	table *catalog.Table
	pos   int
}

// queryBind is the binding of a query: the columns of its result, the
// positions of the columns of ORDER BY in them, or orderErr when an item of
// ORDER BY names no single column of the result.
type queryBind struct {
	cols     []catalog.Column
	order    []sortKey
	orderErr error
}

// sortKey is an item of ORDER BY: the position of its column in the result,
// whether it sorts in the descending order, and whether NULL comes first.
type sortKey struct {
	pos              int
	desc, nullsFirst bool
}

// selectBind is the binding of a SELECT part: its FROM item, the columns of
// its result, which FROM items each '*' of its items gives, whether it is
// grouped, and its keys of GROUP BY.
type selectBind struct {
	from    *fromBind
	cols    []catalog.Column
	stars   map[int]bool
	grouped bool
	keys    []syntax.Expr
	// aliases holds the name of the item of the SELECT that each key of
	// GROUP BY is, or "".
	aliases []string
}

// fromBind is the FROM item of a SELECT part: a table, a query of WITH, or
// unnest of an Array, with its definition at the catalog of the binding.
type fromBind struct {
	def    *catalog.Table
	table  catalog.ObjectID
	cte    *syntax.CTE
	unnest *syntax.TableFunc
}

// Statement returns the statement that b binds, after the OPTIONAL parts and
// ORDER BY SWITCH of its parameters. The caller does not change it.
func (b *Bound) Statement() syntax.Statement { return b.stmt }

// Catalog returns the catalog that b binds against.
func (b *Bound) Catalog() *Catalog { return b.cat }

// Params returns the parameters of b.
func (b *Bound) Params() []Value { return b.params }

// Columns returns the names and the types of the columns of the result of
// a query, or of RETURNING, as the catalog of the binding gives them: the
// names of the result of the snapshot of the statement. A type of the kind
// 0 is one that only a row of the result gives.
func (b *Bound) Columns() []catalog.Column { return slices.Clone(b.columns) }

// Tables returns the object IDs of the tables that the statement reads or
// writes.
func (b *Bound) Tables() []catalog.ObjectID { return slices.Clone(b.tables) }

// Order returns the positions of the columns of ORDER BY of a query in its
// result, with their directions, or an error when an item names no single
// column of the result.
func (b *Bound) Order() ([]SortKey, error) {
	q, ok := b.stmt.(*syntax.Query)
	if !ok {
		return nil, nil
	}
	qb := b.queries[q]
	if qb.orderErr != nil {
		return nil, qb.orderErr
	}
	out := make([]SortKey, len(qb.order))
	for i, k := range qb.order {
		out[i] = SortKey{Pos: k.pos, Desc: k.desc, NullsFirst: k.nullsFirst}
	}
	return out, nil
}

// SortKey is an item of ORDER BY of a query: the position of its column in
// the result, whether it sorts in the descending order, and whether NULL
// comes first.
type SortKey struct {
	Pos              int
	Desc, NullsFirst bool
}

// Whole returns the table of a query SELECT * FROM <table> that returns
// every row of the table as it is, and false for another statement.
func (b *Bound) Whole() (catalog.ObjectID, bool) {
	q, ok := b.stmt.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || len(q.With) != 0 || q.Limit != nil {
		return 0, false
	}
	s := q.Selects[0]
	sb := b.selects[s]
	if sb.from == nil || sb.from.table == 0 || s.Where != nil || s.Distinct || sb.grouped || len(s.Items) != 1 || !s.Items[0].Star || s.Items[0].Table != nil {
		return 0, false
	}
	return sb.from.table, true
}

// Bind binds the statement s with the parameters params against the
// catalog cat. It binds a query, and an INSERT, an UPDATE, or a DELETE of a
// table. It first resolves the OPTIONAL parts and ORDER BY SWITCH of the
// parameters, as the server does, on a copy of s.
//
// It returns an error that wraps errNoTable or errNoColumn (MissingName)
// for a name that cat does not have, before any row is read; an error of
// the type *Refusal for parameters that the server refuses; and an error
// that wraps errNotRun for a form that the model does not run.
func Bind(cat *Catalog, s syntax.Statement, params []Value) (*Bound, error) {
	orig := cloneStatement(s)
	s = cloneStatement(s)
	if err := resolveDynamic(s, params); err != nil {
		return nil, err
	}
	b, err := bind(cat, s, params)
	if err != nil {
		return nil, err
	}
	if b.text, err = bind(cat, orig, params); err != nil {
		return nil, fmt.Errorf("the statement before its OPTIONAL parts and ORDER BY SWITCH: %w", err)
	}
	return b, nil
}

// bind binds the statement s with the parameters params against cat.
func bind(cat *Catalog, s syntax.Statement, params []Value) (*Bound, error) {
	bd := &binder{cat: cat, seen: map[catalog.ObjectID]bool{}}
	bd.b = &Bound{
		stmt: s, cat: cat, params: params,
		refs: map[*syntax.ColumnRef]*colRef{}, steps: map[*syntax.Step]*stepBind{}, keys: map[syntax.Expr]int{},
		selects: map[*syntax.Select]*selectBind{}, queries: map[*syntax.Query]*queryBind{}, ctes: map[*syntax.CTE]*catalog.Table{},
		inserted: map[*syntax.Call]insertedRef{}, rules: map[*catalog.Table]*tableRules{},
		named: map[catalog.ObjectID]map[catalog.ColumnID]bool{},
	}
	switch s := s.(type) {
	case *syntax.Query:
		qb, err := bd.bindQuery(s, nil, nil)
		if err != nil {
			return nil, err
		}
		if qb.orderErr != nil {
			return nil, qb.orderErr
		}
		bd.b.columns = qb.cols
	case *syntax.Insert, *syntax.Update, *syntax.Delete:
		if err := bd.bindWrite(s); err != nil {
			return nil, err
		}
	default:
		return nil, notRunForm("the statement %T, which Bind does not bind", s)
	}
	return bd.b, nil
}

// binder binds one statement.
type binder struct {
	cat  *Catalog
	b    *Bound
	seen map[catalog.ObjectID]bool
	// unnestTypes are the types of the columns of an INSERT ... SELECT whose
	// unnest in FROM gives its columns no types.
	unnestTypes []types.Type
}

// read notes that the statement reads the table id.
func (bd *binder) read(id catalog.ObjectID) {
	if !bd.seen[id] {
		bd.seen[id] = true
		bd.b.tables = append(bd.b.tables, id)
	}
}

// name notes that the statement names the column at pos of the table t.
func (bd *binder) name(t *catalog.Table, pos int) {
	if t.ID == 0 {
		return
	}
	if bd.b.named[t.ID] == nil {
		bd.b.named[t.ID] = map[catalog.ColumnID]bool{}
	}
	bd.b.named[t.ID][t.Columns[pos].ID] = true
}

// scope is a level of a statement that a name can read: the FROM items of
// the level, the level around it, and the queries of WITH that it reads.
// grouping says that its expressions are those of a grouped SELECT part,
// outside the arguments of its aggregate functions, which read the keys of
// GROUP BY.
type scope struct {
	items    []scopeItem
	outer    *scope
	ctes     *cteScope
	keys     []groupKeyBind
	grouping bool
}

// scopeItem is a FROM item: the name by which the statement names it, its
// alias or its name, and its definition.
type scopeItem struct {
	name string
	def  *catalog.Table
}

// cteScope is a query of WITH that a level can read, and the queries of
// WITH before it.
type cteScope struct {
	cte  *syntax.CTE
	next *cteScope
}

// groupKeyBind is a key of GROUP BY: its expression, and the name of the
// item of the SELECT that it is, or "".
type groupKeyBind struct {
	expr  syntax.Expr
	alias string
}

// find returns the query of WITH of the name, or nil.
func (c *cteScope) find(name string) *syntax.CTE {
	for ; c != nil; c = c.next {
		if c.cte.Name.Name == name {
			return c.cte
		}
	}
	return nil
}

// bindQuery binds the query q in the level outer around it, which is nil
// for the query of a statement, with the queries of WITH ctes.
func (bd *binder) bindQuery(q *syntax.Query, outer *scope, ctes *cteScope) (*queryBind, error) {
	for _, c := range q.With {
		qb, err := bd.bindQuery(c.Query, outer, ctes)
		if err != nil {
			return nil, err
		}
		def := &catalog.Table{Columns: slices.Clone(qb.cols)}
		for i := range def.Columns {
			def.Columns[i].ID = catalog.ColumnID(i + 1)
		}
		bd.b.ctes[c] = def
		ctes = &cteScope{cte: c, next: ctes}
	}
	first, err := bd.bindSelect(q.Selects[0], outer, ctes)
	if err != nil {
		return nil, err
	}
	for _, s := range q.Selects[1:] {
		part, err := bd.bindSelect(s, outer, ctes)
		if err != nil {
			return nil, err
		}
		if len(part.cols) != len(first.cols) {
			return nil, notRunForm("UNION of parts with %d and %d columns", len(first.cols), len(part.cols))
		}
	}
	qb := &queryBind{cols: slices.Clone(first.cols)}
	for _, o := range q.OrderBy {
		k, err := sortKeyOf(o, qb.cols)
		if err != nil {
			qb.orderErr = err
			break
		}
		qb.order = append(qb.order, k)
	}
	if err := bd.bindExpr(q.Limit, nil); err != nil {
		return nil, err
	}
	bd.b.queries[q] = qb
	return qb, nil
}

// sortKeyOf returns the key of the item o of ORDER BY, which names a column
// of the result cols by its last name.
func sortKeyOf(o *syntax.OrderItem, cols []catalog.Column) (sortKey, error) {
	ref, ok := o.Expr.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) == 0 {
		return sortKey{}, notRunForm("an item of ORDER BY that is not the name of a column or path of the result")
	}
	name := ref.Parts[len(ref.Parts)-1].Name
	pos := -1
	for i, c := range cols {
		if c.Name != name {
			continue
		}
		if pos >= 0 {
			return sortKey{}, notRunForm("ORDER BY of the name %s of two columns", name)
		}
		pos = i
	}
	if pos < 0 {
		return sortKey{}, notRunForm("ORDER BY of %s, which is no column of the result", name)
	}
	nullsFirst := o.Desc
	switch o.Nulls {
	case syntax.NullsFirst:
		nullsFirst = true
	case syntax.NullsLast:
		nullsFirst = false
	}
	return sortKey{pos: pos, desc: o.Desc, nullsFirst: nullsFirst}, nil
}

// bindSelect binds the SELECT part s in the level outer around it, with the
// queries of WITH ctes.
func (bd *binder) bindSelect(s *syntax.Select, outer *scope, ctes *cteScope) (*selectBind, error) {
	sb := &selectBind{stars: map[int]bool{}}
	sc := &scope{outer: outer, ctes: ctes}
	if s.From != nil {
		fb, name, err := bd.bindFrom(s.From, ctes)
		if err != nil {
			return nil, err
		}
		sb.from = fb
		sc.items = []scopeItem{{name: name, def: fb.def}}
	}
	if err := bd.bindExpr(s.Where, sc); err != nil {
		return nil, err
	}
	grouped, err := isGrouped(s)
	if err != nil {
		return nil, err
	}
	sb.grouped = grouped
	items := sc
	if grouped {
		keys, err := bd.groupKeys(s, sc)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			sb.keys = append(sb.keys, k.expr)
			sb.aliases = append(sb.aliases, k.alias)
		}
		if f := s.Fill; f != nil {
			base := &scope{outer: outer, ctes: ctes}
			for _, e := range []syntax.Expr{f.From, f.To, f.Step, f.TimeZone} {
				if err := bd.bindExpr(e, base); err != nil {
					return nil, err
				}
			}
		}
		items = &scope{items: sc.items, outer: outer, ctes: ctes, keys: keys, grouping: true}
	}
	for _, it := range s.Items {
		if !it.Star {
			if err := bd.bindExpr(it.Expr, items); err != nil {
				return nil, err
			}
		}
	}
	if err := bd.bindExpr(s.Having, items); err != nil {
		return nil, err
	}
	cols, err := bd.selectColumns(s, sb, items)
	if err != nil {
		return nil, err
	}
	sb.cols = cols
	bd.b.selects[s] = sb
	return sb, nil
}

// bindFrom binds the FROM item of from, with the queries of WITH ctes, and
// returns the name by which the statement names it. The load sends no
// unnest after a comma.
func (bd *binder) bindFrom(from *syntax.From, ctes *cteScope) (*fromBind, string, error) {
	if from.Unnest != nil {
		return nil, "", notRunForm("unnest after a comma in FROM")
	}
	if tf, ok := from.First.(*syntax.TableFunc); ok {
		return bd.bindUnnest(tf)
	}
	t, ok := from.First.(*syntax.TableName)
	if !ok || t.Name.Schema != nil {
		return nil, "", notRunForm("the FROM item %T", from.First)
	}
	name, as := t.Name.Name.Name, t.Name.Name.Name
	if t.Alias != nil {
		as = t.Alias.Name
	}
	if c := ctes.find(name); c != nil {
		return &fromBind{def: bd.b.ctes[c], cte: c}, as, nil
	}
	def, ok := bd.cat.Table(name)
	if !ok {
		return nil, "", fmt.Errorf("%w %s", errNoTable, name)
	}
	bd.read(def.ID)
	return &fromBind{def: def, table: def.ID}, as, nil
}

// bindUnnest binds unnest(<array>) AS <alias>(<column> [<type>], ...) in
// FROM. A column without a type takes the type of the column of an INSERT
// ... SELECT, or the type of its values.
func (bd *binder) bindUnnest(tf *syntax.TableFunc) (*fromBind, string, error) {
	if !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 || tf.Alias == nil || len(tf.Columns) == 0 {
		return nil, "", notRunForm("the FROM table function %s", tf.Name.Name)
	}
	def := &catalog.Table{Columns: make([]catalog.Column, len(tf.Columns))}
	for i, c := range tf.Columns {
		var tp types.Type
		if c.Type != nil {
			var err error
			if tp, err = TypeOfWith(c.Type, bd.cat.Type); err != nil {
				return nil, "", err
			}
		} else if i < len(bd.unnestTypes) {
			tp = bd.unnestTypes[i]
		}
		def.Columns[i] = catalog.Column{ID: catalog.ColumnID(i + 1), Name: c.Name.Name, Type: tp}
	}
	if err := bd.bindExpr(tf.Args[0], nil); err != nil {
		return nil, "", err
	}
	return &fromBind{def: def, unnest: tf}, tf.Alias.Name, nil
}

// groupKeys binds the keys of GROUP BY of s, whose FROM items are those of
// sc. A key that is a name alone, which names no column of FROM or of the
// levels around it, is the item of the SELECT with that name after AS.
func (bd *binder) groupKeys(s *syntax.Select, sc *scope) ([]groupKeyBind, error) {
	keys := make([]groupKeyBind, len(s.GroupBy))
	for i, e := range s.GroupBy {
		keys[i].expr = e
		if ref, ok := e.(*syntax.ColumnRef); ok && len(ref.Parts) == 1 {
			if _, _, _, err := bd.lookup(ref, sc); errors.Is(err, errNoColumn) {
				for _, it := range s.Items {
					if it.Alias != nil && it.Alias.Name == ref.Parts[0].Name {
						keys[i] = groupKeyBind{expr: it.Expr, alias: it.Alias.Name}
					}
				}
			}
		}
		if err := bd.bindExpr(keys[i].expr, sc); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

// isGrouped reports whether the SELECT part s is grouped: it has GROUP BY
// or HAVING, or an item calls an aggregate function.
func isGrouped(s *syntax.Select) (bool, error) {
	if len(s.GroupBy) > 0 || s.Having != nil {
		return true, nil
	}
	found := false
	for _, it := range s.Items {
		if err := walkExpr(it.Expr, func(x syntax.Expr) error {
			if c, ok := x.(*syntax.Call); ok && aggregateFuncs[strings.ToLower(c.Name.Name)] {
				found = true
			}
			return nil
		}); err != nil {
			return false, err
		}
	}
	return found, nil
}

// selectColumns returns the columns of the result of the SELECT part s with
// the binding sb, whose items read the level sc: the columns of the FROM
// item of each '*' and <name>.*, and for an expression its alias, or the
// last name of a column reference or of a projection, or "", with its type.
func (bd *binder) selectColumns(s *syntax.Select, sb *selectBind, sc *scope) ([]catalog.Column, error) {
	var cols []catalog.Column
	for i, it := range s.Items {
		if it.Star {
			if sb.from == nil {
				return nil, notRunForm("'*' without FROM")
			}
			if it.Table == nil || it.Table.Schema == nil && it.Table.Name.Name == sc.items[0].name {
				sb.stars[i] = true
				cols = append(cols, sb.from.def.Columns...)
				for pos := range sb.from.def.Columns {
					bd.name(sb.from.def, pos)
				}
				continue
			}
			return nil, notRunForm("a SELECT whose '*' names no FROM item")
		}
		c := catalog.Column{Name: itemName(it)}
		t, err := bd.typeOf(it.Expr, sc)
		switch {
		case errors.Is(err, errNotRun):
		case err != nil:
			return nil, err
		default:
			c.Type = t
		}
		cols = append(cols, c)
	}
	return slices.Clip(cols), nil
}

// itemName returns the name of the column of the result of the item it of
// a SELECT or of RETURNING that is no '*': its alias, or the last name of a
// column reference or of a projection, or "".
func itemName(it *syntax.SelectItem) string {
	if it.Alias != nil {
		return it.Alias.Name
	}
	switch ex := it.Expr.(type) {
	case *syntax.ColumnRef:
		return ex.Parts[len(ex.Parts)-1].Name
	case *syntax.Fold:
		if len(ex.Steps) > 0 && ex.Steps[len(ex.Steps)-1].Op == syntax.OpProject {
			if len(ex.Steps) == 1 {
				if ref, ok := ex.First.(*syntax.ColumnRef); ok {
					return ref.Parts[len(ref.Parts)-1].Name
				}
			} else if prev := ex.Steps[len(ex.Steps)-2]; prev.Op == syntax.OpField && prev.Name != nil {
				return prev.Name.Name
			}
		}
	}
	return ""
}

// typeOf returns the type of the bound expression e in the level sc: the
// type of its outcome on a row of NULL of each FROM item of sc and of the
// levels around it. It reads no row of a state, and the subqueries of e
// give the types of their bound columns.
func (bd *binder) typeOf(e syntax.Expr, sc *scope) (types.Type, error) {
	ev := evaluator{b: bd.b, params: bd.b.params, ids: anyVolatile{}, typing: true}
	ev.queries = &queryRun{b: bd.b, ev: ev, typing: true}
	ev.queries.ev.queries = ev.queries
	ev.frame = nullFrame(sc)
	if sc != nil && sc.grouping {
		g := &rowGroup{}
		for _, k := range sc.keys {
			t, err := bd.typeOf(k.expr, &scope{items: sc.items, outer: sc.outer, ctes: sc.ctes})
			if err != nil && !errors.Is(err, errNotRun) {
				return types.Type{}, err
			}
			g.keys = append(g.keys, give(history.NullValue(), t))
		}
		ev.group = g
	}
	o, err := ev.eval(e, types.Type{})
	return o.t, err
}

// nullFrame returns the frame of the level sc, whose FROM items each have
// a row of NULL.
func nullFrame(sc *scope) *frame {
	if sc == nil {
		return nil
	}
	f := &frame{outer: nullFrame(sc.outer)}
	for _, it := range sc.items {
		row := make([]Value, len(it.def.Columns))
		for i := range row {
			row[i] = history.NullValue()
		}
		f.items = append(f.items, rowScope{t: it.def, row: row})
	}
	return f
}

// bindExpr binds the expression e, which can be nil, in the level sc, which
// is nil for an expression that reads no row.
func (bd *binder) bindExpr(e syntax.Expr, sc *scope) error {
	if e == nil {
		return nil
	}
	if sc != nil && sc.grouping {
		for k, key := range sc.keys {
			ref, isRef := e.(*syntax.ColumnRef)
			if sameSyntax(key.expr, e) || isRef && key.alias != "" && len(ref.Parts) == 1 && ref.Parts[0].Name == key.alias {
				bd.b.keys[e] = k
				return nil
			}
		}
	}
	var kids []syntax.Expr
	switch e := e.(type) {
	case *syntax.Param, *syntax.Literal, *syntax.TypedLiteral:
	case *syntax.ColumnRef:
		_, err := bd.bindColumnRef(e, sc, nil)
		return err
	case *syntax.Unary:
		kids = []syntax.Expr{e.X}
	case *syntax.Optional:
		kids = []syntax.Expr{e.Cond}
	case *syntax.Binary:
		kids = []syntax.Expr{e.L, e.R}
	case *syntax.Chain:
		kids = e.Terms
	case *syntax.Fold:
		return bd.bindFold(e, sc)
	case *syntax.IsNull:
		kids = []syntax.Expr{e.X}
	case *syntax.Between:
		kids = []syntax.Expr{e.X, e.Low, e.High}
	case *syntax.In:
		kids = append([]syntax.Expr{e.X}, e.List...)
		if e.Query != nil {
			if _, err := bd.bindQuery(e.Query, sc, ctesOf(sc)); err != nil {
				return err
			}
		}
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
		return bd.bindCall(e, sc)
	case *syntax.ArrayLit:
		kids = e.Elems
	case *syntax.StructLit:
		for _, f := range e.Fields {
			kids = append(kids, f.X)
		}
	case *syntax.MapLit:
		kids = append(slices.Clone(e.Keys), e.Values...)
	case *syntax.Exists:
		_, err := bd.bindQuery(e.Query, sc, ctesOf(sc))
		return err
	case *syntax.Subquery:
		_, err := bd.bindQuery(e.Query, sc, ctesOf(sc))
		return err
	case *syntax.ArrayQuery:
		_, err := bd.bindQuery(e.Query, sc, ctesOf(sc))
		return err
	default:
		return notRunForm("the expression %T", e)
	}
	for _, k := range kids {
		if err := bd.bindExpr(k, sc); err != nil {
			return err
		}
	}
	return nil
}

// ctesOf returns the queries of WITH that the level sc reads.
func ctesOf(sc *scope) *cteScope {
	if sc == nil {
		return nil
	}
	return sc.ctes
}

// bindCall binds the call e: the arguments of an aggregate function read
// the rows of the group, and not its keys, and last_insert_value names a
// table and its column.
func (bd *binder) bindCall(e *syntax.Call, sc *scope) error {
	name := strings.ToLower(e.Name.Name)
	if name == "last_insert_value" {
		if len(e.Args) != 1 {
			return notRunForm("a call of last_insert_value with %d arguments", len(e.Args))
		}
		ref, ok := e.Args[0].(*syntax.ColumnRef)
		if !ok || len(ref.Parts) != 2 {
			return notRunForm("last_insert_value of another argument than <table>.<column>")
		}
		t, ok := bd.cat.Table(ref.Parts[0].Name)
		if !ok {
			return fmt.Errorf("%w %s", errNoTable, ref.Parts[0].Name)
		}
		pos, ok := t.ColumnIndexByName(ref.Parts[1].Name)
		if !ok {
			return fmt.Errorf("%w %s", errNoColumn, ref.Parts[1].Name)
		}
		bd.read(t.ID)
		bd.name(t, pos)
		bd.b.inserted[e] = insertedRef{table: t, pos: pos}
		return nil
	}
	in := sc
	if sc != nil && sc.grouping && aggregateFuncs[name] {
		in = &scope{items: sc.items, outer: sc.outer, ctes: sc.ctes}
	}
	for _, a := range e.Args {
		if err := bd.bindExpr(a, in); err != nil {
			return err
		}
	}
	return bd.bindExpr(e.Filter, in)
}

// lookup returns the level, counted out from sc, and the FROM item of the
// level, whose column or link the column reference e names, and the names
// of the path after the table. It returns an error that wraps errNoColumn
// when no level names it.
func (bd *binder) lookup(e *syntax.ColumnRef, sc *scope) (up, item int, names []string, err error) {
	for l := sc; l != nil; l, up = l.outer, up+1 {
		found := -1
		for k, it := range l.items {
			rest, ok, err := match(it, e)
			if err != nil {
				return 0, 0, nil, err
			}
			if !ok {
				continue
			}
			if found >= 0 {
				return 0, 0, nil, notRunForm("the column reference %s, which names a column of two FROM items", refText(e))
			}
			found, names = k, rest
		}
		if found >= 0 {
			return up, found, names, nil
		}
	}
	return 0, 0, nil, fmt.Errorf("%w %s", errNoColumn, refText(e))
}

// match returns the names of the path that the column reference e reads
// from the FROM item it: from the column or the link of its table. ok is
// false when e names no column or link of it. The first name is the column
// or link when the table has one of that name. Otherwise it is the table,
// by the name by which the statement names it, or the namespace public
// before that name.
func match(it scopeItem, e *syntax.ColumnRef) (names []string, ok bool, err error) {
	names = make([]string, len(e.Parts))
	for i, p := range e.Parts {
		names[i] = p.Name
	}
	_, isColumn := it.def.ColumnIndexByName(names[0])
	_, isLink := it.def.LinkByName(names[0])
	isMember := isColumn || isLink
	switch {
	case isMember && len(names) > 1 && names[0] == it.name:
		return nil, false, notRunForm("the name %s, which names the table and a column", names[0])
	case isMember:
	case len(names) > 1 && names[0] == it.name:
		names = names[1:]
	case len(names) > 2 && names[0] == catalog.PublicName && names[1] == it.name:
		names = names[2:]
	default:
		return nil, false, nil
	}
	_, isColumn = it.def.ColumnIndexByName(names[0])
	_, isLink = it.def.LinkByName(names[0])
	if !isColumn && !isLink {
		return nil, false, fmt.Errorf("%w: the table %s has no column %s", errNoColumn, it.name, names[0])
	}
	return names, true, nil
}

// refText returns the text of the column reference e.
func refText(e *syntax.ColumnRef) string {
	names := make([]string, len(e.Parts))
	for i, p := range e.Parts {
		names[i] = p.Name
	}
	return strings.Join(names, ".")
}

// bindColumnRef binds the column reference e in the level sc, with the
// projection items after it, or nil for none, and returns its type.
func (bd *binder) bindColumnRef(e *syntax.ColumnRef, sc *scope, items []*syntax.ProjectItem) (types.Type, error) {
	up, item, names, err := bd.lookup(e, sc)
	if err != nil {
		return types.Type{}, err
	}
	l := sc
	for range up {
		l = l.outer
	}
	p, err := bd.bindPath(l.items[item].def, names, items)
	if err != nil {
		return types.Type{}, err
	}
	bd.b.refs[e] = &colRef{up: up, item: item, qual: len(e.Parts) - len(names), path: p}
	return p.t, nil
}

// bindFold binds the Fold e in the level sc. A projection right after a
// column reference ends the path of the reference. A step .name or .(...)
// after another operand reads the fields of the static type of the
// operand so far.
func (bd *binder) bindFold(e *syntax.Fold, sc *scope) error {
	steps := e.Steps
	var cur types.Type
	known := false
	if ref, ok := e.First.(*syntax.ColumnRef); ok && len(steps) > 0 && steps[0].Op == syntax.OpProject {
		t, err := bd.bindColumnRef(ref, sc, steps[0].Project)
		if err != nil {
			return err
		}
		cur, known, steps = t, true, steps[1:]
	} else if err := bd.bindExpr(e.First, sc); err != nil {
		return err
	}
	for k, s := range steps {
		// The operators of arithmetic take the default.
		//exhaustive:ignore
		switch s.Op {
		case syntax.OpField, syntax.OpProject:
			if !known {
				t, err := bd.foldType(e, len(e.Steps)-len(steps)+k, sc)
				if err != nil {
					return err
				}
				cur, known = t, true
			}
			if s.Op == syntax.OpField {
				t, at, _, err := fieldsOf(cur, []string{s.Name.Name})
				if err != nil {
					return err
				}
				bd.b.steps[&e.Steps[len(e.Steps)-len(steps)+k]] = &stepBind{field: at[0]}
				cur = t
				continue
			}
			proj, t, err := bd.bindStructProjection(cur, s.Project)
			if err != nil {
				return err
			}
			bd.b.steps[&e.Steps[len(e.Steps)-len(steps)+k]] = &stepBind{proj: proj}
			cur = t
		case syntax.OpIndex:
			if err := bd.bindExpr(s.Y, sc); err != nil {
				return err
			}
			switch {
			case known && cur.Kind() == types.Array:
				cur = orNull(cur.Elem())
			case known && cur.Kind() == types.Map:
				cur = orNull(cur.Value())
			default:
				known = false
			}
		case syntax.OpJSON:
			cur, known = orNull(types.Of(types.JSON)), true
		case syntax.OpJSONText:
			cur, known = orNull(types.Of(types.String)), true
		default:
			if err := bd.bindExpr(s.Y, sc); err != nil {
				return err
			}
			known = false
		}
	}
	return nil
}

// foldType returns the static type of the Fold e up to its step n: the type
// of the outcome of the Fold of its first n steps on a row of NULL.
func (bd *binder) foldType(e *syntax.Fold, n int, sc *scope) (types.Type, error) {
	if n == 0 {
		return bd.typeOf(e.First, sc)
	}
	// The steps of part are those of e, at the same places, so that it reads
	// their bindings.
	return bd.typeOf(&syntax.Fold{First: e.First, Steps: e.Steps[:n], Depth: e.Depth}, sc)
}

// paramOf returns the value of the parameter p in params, and false when
// the request leaves it out.
func paramOf(params []Value, p *syntax.Param) (Value, bool) {
	n, ok := paramIndex(p.Name, len(params))
	if !ok || params[n].IsOmitted() {
		return Value{}, false
	}
	return params[n], true
}

// paramIndex returns the position in the values of the parameters, of
// which there are n, of the parameter of the name $p1, $p2, and so on.
func paramIndex(name string, n int) (int, bool) {
	i, err := strconv.Atoi(strings.TrimPrefix(name, "p"))
	if err != nil || !strings.HasPrefix(name, "p") || i < 1 || i > n {
		return 0, false
	}
	return i - 1, true
}

// Refusal says that the server refuses a statement for its parameters,
// with the reason Reason, before it reads a row.
type Refusal struct {
	Reason reasons.Error
	Msg    string
}

func (e *Refusal) Error() string {
	return fmt.Sprintf("the server refuses the statement for its parameters with %s: %s", e.Reason.Reason(), e.Msg)
}

// refused returns a Refusal of the reason r.
func refused(r reasons.Error, format string, args ...any) error {
	return &Refusal{Reason: r, Msg: fmt.Sprintf(format, args...)}
}
