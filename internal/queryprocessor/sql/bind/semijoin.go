package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A positive X IN (<query>) whose query reads no row outside itself, and an
// EXISTS (<query>) whose query reads the row of its level only through
// conditions <column> = <column of that level>, are semi-joins: each holds
// for a row of its level when the rows of one table, the inner rows, have a
// key that the row gives. The key of IN is X, and the inner key the columns
// of the query. The key of EXISTS is the columns of the level that its
// conditions name, and the inner key the columns of the table that they
// compare with them.
//
// A semi-join has two ways to read its inner rows. Pull is a query that
// reads the keys of every inner row once, and that the statement keeps, so
// that the scan of the level can read only the rows of those keys. Probe is
// a query that reads the inner rows of one key, so that each row reads only
// its own, and narrows its read by the key alone. The statement chooses the
// way when a scan of the level first needs it, and keeps it; the expression
// of the semi-join follows its choice (SemiMode). With no choice, IN keeps
// the set of Pull, and EXISTS runs Probe for each row, as any other IN and
// EXISTS do.
//
// A semi-join is a term of the top-level AND of the WHERE of a SELECT part,
// an UPDATE, or a DELETE, outside OPTIONAL, whose key reads the columns of
// one table of the FROM of its level, so that the scan of that table
// chooses for it. Its query reads one table, of the tenant of the
// statement, without GROUP BY, aggregates, UNION, LIMIT, ORDER BY SWITCH, a
// subquery or a path in its conditions and items, or a Volatile expression;
// and a column of its inner key has a single-column index, or is the first
// column of the primary key or of a UNIQUE constraint, so that Probe reads
// a range of a key. The conditions of the query of IN, and the other
// conditions of the query of EXISTS, compare columns of its table with
// constants and parameters alone, as Pull evaluates them on inner rows that
// no row of the level names, where such a comparison cannot fail. For the
// same reason, each item of its
// ORDER BY, and each item of the query of EXISTS, is a column of its table,
// a constant, or a parameter: Pull and Probe evaluate them on different
// rows, or not at all. A CROSS TENANT query has no semi-join.
//
// The binder checks a term of WHERE before it knows that the term is in
// the top-level AND, so IN and EXISTS keep the way to make their semi-join
// (Expr.semiMake), and the check of WHERE makes it for its top-level terms
// (semiTerms).

// SemiJoin is a semi-join of an expression of the form FormInQuery,
// FormTupleInQuery, or FormExists.
type SemiJoin struct {
	// Outer holds the expressions of the key of a row of the level of the
	// semi-join. They read no subquery and no path, and are not Volatile.
	Outer []*Expr
	// In is the condition Outer IN (Pull), of the form FormInQuery for one
	// expression of Outer and FormTupleInQuery for more: the expression of
	// IN itself, and for EXISTS a condition that the statement does not
	// evaluate, by which the planner narrows the scan of the level as it
	// narrows a scan by IN.
	In *Expr
	// Pull is a Fixed subquery that gives a row of the inner key of each
	// inner row, its columns in the order of Outer.
	Pull *Subquery
	// Probe is the subquery that gives the inner rows of one key. It runs
	// with ProbeFrame as the row of the level around it.
	Probe *Subquery
	// keyFrame is true when Probe reads the values of the key as the row of
	// the level around it, and false when it reads the row of the level of
	// the semi-join.
	keyFrame bool
}

// SemiMode is the way that the scan of the level of a semi-join reads its
// inner rows in a run of a statement.
type SemiMode uint8

const (
	// SemiUnchosen is the mode of a semi-join that no scan chose a way for.
	SemiUnchosen SemiMode = iota
	// SemiPullback reads the keys of Pull once.
	SemiPullback
	// SemiLazy runs Probe for the key of each row that the statement
	// evaluates the semi-join on.
	SemiLazy
)

// ProbeFrame returns the row of the level around Probe for the key key of
// the row row of the level of s.
func (s *SemiJoin) ProbeFrame(key, row []types.Value) []types.Value {
	if s.keyFrame {
		return key
	}
	return row
}

// RowKey returns the key of a row r of Pull as a value: the value of its
// column, or the tuple of its values.
func (s *SemiJoin) RowKey(r []types.Value) types.Value { return s.Pull.rowValue(r) }

// key returns the values of Outer for the row row in env, and whether one of
// them holds NULL: such a key equals no inner key.
func (s *SemiJoin) key(row []types.Value, env *Env) (key []types.Value, null bool, err error) {
	key = make([]types.Value, len(s.Outer))
	for i, x := range s.Outer {
		if key[i], err = x.eval(row, env); err != nil {
			return nil, false, err
		}
		null = null || holdsNullValue(key[i])
	}
	return key, null, nil
}

// keyValue returns the key key as a value of the set of Pull.
func (s *SemiJoin) keyValue(key []types.Value) types.Value {
	if len(key) == 1 {
		return key[0]
	}
	return tupleValue(key)
}

// pulled reports whether the kept keys of Pull have the key key.
func (s *SemiJoin) pulled(key []types.Value, env *Env) (bool, error) {
	t, err := s.Pull.in(s.keyValue(key), nil, env)
	return t == types.True, err
}

// semiInner returns the table of the query q when a semi-join can read its
// rows: q reads one table of the tenant of the statement, in one SELECT
// part, without GROUP BY, aggregates, UNION, LIMIT, or ORDER BY SWITCH, its
// items read no subquery and no path, and are not Volatile, and each item
// of its ORDER BY is a column of the table, a constant, or a parameter. Pull
// and Probe sort different rows, so an item of ORDER BY whose evaluation
// can fail would fail in one way of the semi-join and not in the other.
func semiInner(q *Query) (*Table, bool) {
	if len(q.From) != 1 || q.Grouped() || len(q.Parts) > 0 || q.Limit != nil || q.Switch != nil {
		return nil, false
	}
	if len(q.Order) > 0 && q.OrderByResult || slices.ContainsFunc(q.Order, func(k SortKey) bool { return !safeOperand(k.Value) }) {
		return nil, false
	}
	t, ok := q.From[0].Source.(*Table)
	if !ok || t.EveryTenant() || slices.ContainsFunc(q.Items, func(x *Expr) bool { return x.Queries || x.Volatile }) {
		return nil, false
	}
	return t, true
}

// semiCovered reports whether a column of t at a position of cols has a
// single-column index, or is the first column of the primary key or of a
// UNIQUE constraint of t.
func semiCovered(t *Table, cols []int) bool {
	for _, pos := range cols {
		id := t.Def.Columns[pos].ID
		if _, ok := t.Def.IndexOf(id); ok {
			return true
		}
		if pk := t.Def.PrimaryKey.Columns; len(pk) > 0 && pk[0] == id {
			return true
		}
		for _, u := range t.Def.Uniques {
			if len(u.Columns) > 0 && u.Columns[0] == id {
				return true
			}
		}
	}
	return false
}

// innerColumn returns the position in the table of the one item of FROM of
// a query of the column that x reads, when x is a column of that table.
func innerColumn(x *Expr) (int, bool) {
	return x.Slot, x.Slot >= 0 && x.Deps == Deps{Items: 1}
}

// andTerms returns the terms of the top-level AND of the condition x, which
// can be nil.
func andTerms(x *Expr) []*Expr {
	switch {
	case x == nil:
		return nil
	case x.Form == FormAnd:
		return x.Args
	}
	return []*Expr{x}
}

// andOf returns the AND of the conditions terms, which it evaluates from the
// left, as AND does, or nil for no term.
func andOf(terms []*Expr) *Expr {
	switch len(terms) {
	case 0:
		return nil
	case 1:
		return terms[0]
	}
	nullable := slices.ContainsFunc(terms, func(x *Expr) bool { return isNullable(x.typ) })
	x := newExpr(scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		unknown := false
		for _, x := range terms {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				unknown = true
				continue
			}
			if !v.AsBool() {
				return v, nil
			}
		}
		if unknown {
			return types.Null(), nil
		}
		return types.BoolValue(true), nil
	}, terms...)
	x.Form, x.Args = FormAnd, terms
	return x
}

// equalOf returns the condition l = r, of the form FormCompare.
func equalOf(l, r *Expr) *Expr {
	x := newExpr(scalar(types.Bool, holdsNull(l.typ) || holdsNull(r.typ)), func(row []types.Value, env *Env) (types.Value, error) {
		a, err := l.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		b, err := r.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		if err := env.Step(a.Len() + b.Len()); err != nil {
			return types.Value{}, err
		}
		return truthValue(types.Eq(a, b)), nil
	}, l, r)
	x.Form, x.Op, x.Args = FormCompare, syntax.OpEq, []*Expr{l, r}
	return x
}

// residual returns the condition x, which the planner does not look into:
// a scan of its table evaluates it on each row, and narrows no read by it.
// A Probe narrows its read by the key of the semi-join alone, so that a
// Lazy-probe reads the inner rows of the probed keys, and no range of
// another condition.
func residual(x *Expr) *Expr { return newExpr(x.typ, x.eval, x) }

// addSubquery adds a subquery of the query query to the subqueries of the
// statement, at the places of q, which reads what deps says outside
// itself.
func (b *binder) addSubquery(q *Subquery, query *Query, deps Deps) *Subquery {
	sq := &Subquery{Index: len(b.subqueries), Query: query, Deps: deps, gates: q.gates}
	b.subqueries = append(b.subqueries, sq)
	return sq
}

// semiIn returns the semi-join of the positive IN of the expressions xs and
// the subquery q, or nil when it is none.
func (b *binder) semiIn(xs []*Expr, q *Subquery, sc *scope) *SemiJoin {
	if b.cross || !q.Fixed() || !scanned(xs, sc) {
		return nil
	}
	// Pull evaluates the conditions of the query on every inner row, and
	// Probe on the inner rows of the probed keys alone, so each is one
	// whose evaluation cannot fail.
	t, ok := semiInner(q.Query)
	if !ok || slices.ContainsFunc(andTerms(q.Query.Where), func(x *Expr) bool { return !safeTerm(x) }) {
		return nil
	}
	cols := make([]int, len(q.Query.Items))
	var terms []*Expr
	for j, y := range q.Query.Items {
		if cols[j], ok = innerColumn(y); !ok {
			return nil
		}
		terms = append(terms, equalOf(y, outerColumn(1, j, "", xs[j].typ)))
	}
	for _, x := range andTerms(q.Query.Where) {
		terms = append(terms, residual(x))
	}
	if !semiCovered(t, cols) {
		return nil
	}
	probe := *q.Query
	probe.Where = andOf(terms)
	return &SemiJoin{
		Outer:    xs,
		Pull:     q,
		Probe:    b.addSubquery(q, &probe, Deps{Outer: true}),
		keyFrame: true,
	}
}

// semiExists returns the semi-join of EXISTS with the subquery q in the
// scope sc, or nil when it is none.
func (b *binder) semiExists(q *Subquery, sc *scope) *SemiJoin {
	if b.cross || q.Fixed() || q.Volatile || q.Opaque {
		return nil
	}
	t, ok := semiInner(q.Query)
	if !ok {
		return nil
	}
	var outer, inner, rest, probe []*Expr
	var cols []int
	for _, x := range andTerms(q.Query.Where) {
		if x.Form == FormCompare && x.Op == syntax.OpEq {
			l, r := x.Args[0], x.Args[1]
			if _, ok := innerColumn(l); !ok {
				l, r = r, l
			}
			pos, isInner := innerColumn(l)
			if o := outerOf(r, sc); isInner && o != nil {
				outer, inner, cols = append(outer, o), append(inner, l), append(cols, pos)
				probe = append(probe, x)
				continue
			}
		}
		if !safeTerm(x) {
			return nil
		}
		rest = append(rest, x)
	}
	// Pull reads the inner keys in place of the items, and Probe evaluates
	// the items on the rows that it finds, so each item is one whose
	// evaluation cannot fail.
	if len(outer) == 0 || !scanned(outer, sc) || !semiCovered(t, cols) || slices.ContainsFunc(q.Query.Items, func(x *Expr) bool { return !safeOperand(x) }) {
		return nil
	}
	pull := *q.Query
	pull.Where, pull.Items, pull.Order, pull.Distinct, pull.OrderByResult = andOf(rest), inner, nil, false, false
	pull.Columns = make([]Column, len(inner))
	for i, x := range inner {
		pull.Columns[i] = Column{Name: x.name, Type: x.typ}
	}
	for _, x := range rest {
		probe = append(probe, residual(x))
	}
	q.Query.Where = andOf(probe)
	s := &SemiJoin{Outer: outer, Pull: b.addSubquery(q, &pull, Deps{}), Probe: q}
	s.In = s.Pull.expr(scalar(types.Bool, true), func(row []types.Value, env *Env) (types.Value, error) {
		key, null, err := s.key(row, env)
		if err != nil || null {
			return types.BoolValue(false), err
		}
		found, err := s.pulled(key, env)
		return types.BoolValue(found), err
	}, outer...)
	s.In.Form, s.In.Args, s.In.Query, s.In.Semi = FormInQuery, outer, s.Pull, s
	if len(outer) > 1 {
		s.In.Form = FormTupleInQuery
	}
	return s
}

// scanned reports whether the expressions xs of the level of the scope sc
// read the columns of a table of its FROM, and of no item after it: the
// scan of that table chooses for the semi-join of their key. They read no
// subquery and no path, and are not Volatile.
func scanned(xs []*Expr, sc *scope) bool {
	items := 0
	for _, x := range xs {
		if x.Deps.Outer || x.Queries || x.Volatile {
			return false
		}
		items = max(items, x.Deps.Items)
	}
	for _, rel := range sc.relations {
		if rel.item == items-1 {
			return rel.table != nil && rel.events == nil && rel.tenant == 0
		}
	}
	return false
}

// safeTerm reports whether the evaluation of the condition x on any row of
// the table of its query cannot fail: a comparison, [NOT] IN with a list,
// [NOT] BETWEEN, IS [NOT] NULL, has, has_any, has_all, or IN of a tuple with
// a list of tuples, of columns of the table, constants, and parameters, and
// AND, OR, and NOT of such conditions.
func safeTerm(x *Expr) bool {
	form, args := x.Form, x.Args
	if f, as, ok := x.Negates(); ok {
		form, args = f, as
	}
	switch form {
	case FormCompare, FormIn, FormBetween, FormIsNull, FormHas, FormHasAny, FormHasAll:
		return allOf(args, safeOperand)
	case FormTupleIn:
		return allOf(args, safeOperand) && !slices.ContainsFunc(x.Tuples, func(t []*Expr) bool { return !allOf(t, safeOperand) })
	case FormAnd, FormOr, FormNot:
		return allOf(args, safeTerm)
	case FormOther, FormInQuery, FormOptional, FormTupleInQuery, FormExists:
	}
	return false
}

// allOf reports whether ok is true for each expression of xs.
func allOf(xs []*Expr, ok func(*Expr) bool) bool {
	return !slices.ContainsFunc(xs, func(y *Expr) bool { return !ok(y) })
}

// safeOperand reports whether x is a column of the table of its query, a
// constant, or a parameter, whose evaluation on any row of that table
// cannot fail. Another expression, also one that reads no operand, such
// as last_insert_value(), can fail.
func safeOperand(x *Expr) bool {
	_, col := innerColumn(x)
	return col || x.constant != nil || x.param
}

// of returns s with the condition In, the expression in of IN, or nil for
// a nil s.
func (s *SemiJoin) of(in *Expr) *SemiJoin {
	if s != nil {
		s.In = in
	}
	return s
}

// lazySemi reports whether x is a semi-join that the statement probes
// lazily in env.
func (x *Expr) lazySemi(env *Env) (bool, error) {
	if x.Semi == nil {
		return false, nil
	}
	mode, err := env.Queries.SemiMode(x.Semi, env)
	return mode == SemiLazy, err
}

// semiTerms makes the semi-join of each term of the top-level AND of the
// condition where of WHERE that can be one.
func semiTerms(where *Expr) {
	for _, x := range andTerms(where) {
		if x.semiMake != nil && x.Semi == nil {
			x.Semi = x.semiMake()
		}
	}
}

// outerOf returns the expression that reads, in the level of the scope sc,
// the column of that level that x reads from the level around its own, or
// nil when x is not a column of that level alone.
func outerOf(x *Expr, sc *scope) *Expr {
	if x.OuterSlot < 0 || x.Deps != (Deps{Outer: true}) || x.Volatile || sc.group != nil {
		return nil
	}
	for _, rel := range sc.relations {
		if pos := x.OuterSlot - rel.offset; pos >= 0 && pos < len(rel.columns) {
			col := rel.columns[pos]
			return column(x.OuterSlot, rel.item, col.Name, col.Type)
		}
	}
	return nil
}

// semiEval returns the value of the semi-join s for the row row in env, by
// the mode that the scan of its level chose: TRUE when the inner rows have
// the key of the row, and FALSE when they do not or the key holds NULL.
// IN, which is never UNKNOWN in the top-level AND of WHERE, takes it only in
// SemiLazy, and keeps the set of Pull in another mode.
func (s *SemiJoin) eval(row []types.Value, env *Env) (types.Value, error) {
	key, null, err := s.key(row, env)
	if err != nil || null {
		return types.BoolValue(false), err
	}
	mode, err := env.Queries.SemiMode(s, env)
	if err != nil {
		return types.Value{}, err
	}
	var found bool
	if mode == SemiPullback {
		found, err = s.pulled(key, env)
	} else {
		found, err = env.Queries.ProbeSemi(s, key, row, env)
	}
	return types.BoolValue(found), err
}
