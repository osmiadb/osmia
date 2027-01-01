package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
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
// The binder checks a term of WHERE before it knows that the term is in the
// top-level AND, so bindWhereTerm passes a local semiScope that collects pure
// semiMaker closures returned by compileExistsTerm, compileInQueryTerm, and
// compileTupleInQueryTerm; semiTerms materializes them immediately before
// where returns. Non-top-level expression sites never receive semiScope.

// SemiJoinRef identifies a SemiJoin for QueryRunner and sql/exec without
// exposing *Expr or *Query.
type SemiJoinRef struct {
	ID       SemiJoinID
	In       EvalExpr
	Pull     SubqueryRef
	Probe    SubqueryRef
	KeyFrame bool
	OneCol   bool
}

// ProbeFrame returns the row of the level around Probe for the key key of the
// row row of the level of s.
func (s SemiJoinRef) ProbeFrame(key, row []types.Value) []types.Value {
	if s.KeyFrame {
		return key
	}
	return row
}

// RowKey returns the key of a row r of Pull as a value: the value of its
// column, or the tuple of its values.
func (s SemiJoinRef) RowKey(r []types.Value) types.Value {
	if s.OneCol {
		return r[0]
	}
	return tupleValue(slices.Clone(r))
}

// SemiJoin is a semi-join of an InQueryForm, TupleInQueryForm, or ExistsForm.
type SemiJoin struct {
	// ID uniquely identifies this SemiJoin within its bound statement.
	ID SemiJoinID
	// Outer holds the expressions of the key of a row of the level of the
	// semi-join. They read no subquery and no path, and are not Volatile.
	Outer []*Expr
	// In is the condition Outer IN (Pull), of InQueryForm for one expression
	// of Outer and TupleInQueryForm for more: the expression of IN itself,
	// and for EXISTS a condition that the statement does not evaluate, by
	// which the planner narrows the scan of the level as it narrows a scan by
	// IN.
	In *Expr
	// Pull is a Fixed subquery that gives a row of the inner key of each
	// inner row, its columns in the order of Outer.
	Pull *BoundSubquery
	// Probe is the subquery that gives the inner rows of one key. It runs
	// with ProbeFrame as the row of the level around it.
	Probe *BoundSubquery
	// keyFrame is true when Probe reads the values of the key as the row of
	// the level around it, and false when it reads the row of the level of
	// the semi-join.
	keyFrame bool
}

// Ref returns the runtime-safe SemiJoinRef of s.
func (s SemiJoin) Ref() SemiJoinRef {
	return SemiJoinRef{
		ID:       s.ID,
		In:       s.In.AsEval(),
		Pull:     s.Pull.Ref(),
		Probe:    s.Probe.Ref(),
		KeyFrame: s.keyFrame,
		OneCol:   len(s.Pull.Query.Columns) == 1,
	}
}

// semiScope collects pure semi-join candidate closures for the top-level AND
// terms of a single WHERE clause.
type semiScope struct {
	makers map[*Expr]semiMaker
}

// semiMaker computes a candidate semiDraft purely from immutable bound inputs
// without mutating any statement state or capturing a binder.
type semiMaker func() (semiDraft, bool)

//sumtype:decl
type semiDraft interface {
	semiDraft()
	accept(v semiDraftVisitor)
}

//exhaustruct:enforce
type inSemiDraft struct {
	outer []*Expr
	pull  *BoundSubquery
	probe *Query
}

//exhaustruct:enforce
type existsSemiDraft struct {
	outer      []*Expr
	probe      *BoundSubquery
	pull       *Query
	probeWhere *Expr
}

func (inSemiDraft) semiDraft()     {}
func (existsSemiDraft) semiDraft() {}

func (d inSemiDraft) accept(v semiDraftVisitor)     { v.in(d) }
func (d existsSemiDraft) accept(v semiDraftVisitor) { v.exists(d) }

type semiDraftVisitor interface {
	in(inSemiDraft)
	exists(existsSemiDraft)
}

type semiMaterializer struct {
	out  *stmtOutput
	pass *passGates
	sj   SemiJoin
}

func (m *semiMaterializer) in(d inSemiDraft) {
	m.sj = SemiJoin{
		ID:       m.out.nextSemiID(),
		Outer:    d.outer,
		Pull:     d.pull,
		Probe:    m.pass.addSubquery(m.out, d.pull, d.probe, Deps{Outer: true}),
		keyFrame: true,
	}
}

func (m *semiMaterializer) exists(d existsSemiDraft) {
	d.probe.Query.Where = d.probeWhere
	s := SemiJoin{
		ID:    m.out.nextSemiID(),
		Outer: d.outer,
		Pull:  m.pass.addSubquery(m.out, d.probe, d.pull, Deps{}),
		Probe: d.probe,
	}
	in := s.Pull.expr(typerule.Scalar(types.Bool, true), func(row []types.Value, env *Env) (types.Value, error) {
		key, null, err := s.key(row, env)
		if err != nil || null {
			return types.BoolValue(false), err
		}
		found, err := s.pulled(key, env)
		return types.BoolValue(found), err
	}, d.outer...)
	s.In = in
	if len(d.outer) > 1 {
		in.form = TupleInQueryForm{Left: d.outer, Query: s.Pull, Semi: opt.Some(s)}
	} else {
		in.form = InQueryForm{X: d.outer[0], Query: s.Pull, Semi: opt.Some(s)}
	}
	m.sj = s
}

func newSemiScope() *semiScope { return &semiScope{} }

func (ss *semiScope) record(x *Expr, makeSemi semiMaker) {
	if ss.makers == nil {
		ss.makers = map[*Expr]semiMaker{}
	}
	ss.makers[x] = makeSemi
}

func (ss *semiScope) take(x *Expr) (semiMaker, bool) {
	if ss.makers == nil {
		return nil, false
	}
	fn, ok := ss.makers[x]
	if ok {
		delete(ss.makers, x)
	}
	return fn, ok
}

func (o *stmtOutput) nextSemiID() SemiJoinID {
	o.nextSemi++
	return o.nextSemi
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
func (s SemiJoin) ProbeFrame(key, row []types.Value) []types.Value {
	if s.keyFrame {
		return key
	}
	return row
}

// RowKey returns the key of a row r of Pull as a value: the value of its
// column, or the tuple of its values.
func (s SemiJoin) RowKey(r []types.Value) types.Value { return s.Pull.rowValue(r) }

// key returns the values of Outer for the row row in env, and whether one of
// them holds NULL: such a key equals no inner key.
func (s SemiJoin) key(row []types.Value, env *Env) (key []types.Value, null bool, err error) {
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
func (s SemiJoin) keyValue(key []types.Value) types.Value {
	if len(key) == 1 {
		return key[0]
	}
	return tupleValue(key)
}

// pulled reports whether the kept keys of Pull have the key key.
func (s SemiJoin) pulled(key []types.Value, env *Env) (bool, error) {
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
			if u.Stage != catalog.StagePublic {
				continue
			}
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
	slot, ok := x.LocalSlot()
	return slot, ok && x.Deps == Deps{Items: 1}
}

// andTerms returns the terms of the top-level AND of the condition x, which
// can be nil.
func andTerms(x *Expr) []*Expr {
	if x == nil {
		return nil
	}
	return MatchExprForm(x.Form(), ExprFormCases[[]*Expr]{
		And:          func(f AndForm) []*Expr { return f.Terms },
		Other:        func(OtherForm) []*Expr { return []*Expr{x} },
		Compare:      func(CompareForm) []*Expr { return []*Expr{x} },
		Or:           func(OrForm) []*Expr { return []*Expr{x} },
		Not:          func(NotForm) []*Expr { return []*Expr{x} },
		Between:      func(BetweenForm) []*Expr { return []*Expr{x} },
		In:           func(InForm) []*Expr { return []*Expr{x} },
		IsNull:       func(IsNullForm) []*Expr { return []*Expr{x} },
		Negated:      func(NegatedForm) []*Expr { return []*Expr{x} },
		Has:          func(HasForm) []*Expr { return []*Expr{x} },
		Optional:     func(OptionalForm) []*Expr { return []*Expr{x} },
		TupleIn:      func(TupleInForm) []*Expr { return []*Expr{x} },
		InQuery:      func(InQueryForm) []*Expr { return []*Expr{x} },
		TupleInQuery: func(TupleInQueryForm) []*Expr { return []*Expr{x} },
		Exists:       func(ExistsForm) []*Expr { return []*Expr{x} },
		Subquery:     func(SubqueryForm) []*Expr { return []*Expr{x} },
		Const:        func(ConstLeaf) []*Expr { return []*Expr{x} },
		Param:        func(ParamLeaf) []*Expr { return []*Expr{x} },
	})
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
	nullable := slices.ContainsFunc(terms, func(x *Expr) bool { return typerule.IsNullable(x.typ) })
	x := newExpr(typerule.Scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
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
	x.form = AndForm{Terms: terms}
	return x
}

// equalOf returns the condition l = r, of CompareForm.
func equalOf(l, r *Expr) *Expr {
	x := newExpr(typerule.Scalar(types.Bool, typerule.HoldsNull(l.typ) || typerule.HoldsNull(r.typ)), func(row []types.Value, env *Env) (types.Value, error) {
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
		return opkernel.TruthValue(types.Eq(a, b)), nil
	}, l, r)
	x.form = CompareForm{Op: syntax.OpEq, Left: l, Right: r}
	return x
}

// residual returns the condition x, which the planner does not look into:
// a scan of its table evaluates it on each row, and narrows no read by it.
// A Probe narrows its read by the key of the semi-join alone, so that a
// Lazy-probe reads the inner rows of the probed keys, and no range of
// another condition.
func residual(x *Expr) *Expr { return newExpr(x.typ, x.eval, x) }

// addSubquery adds a subquery of the query query to the subqueries of out,
// at the places of q, which reads what deps says outside itself.
func (g *passGates) addSubquery(out *stmtOutput, q *BoundSubquery, query *Query, deps Deps) *BoundSubquery {
	sq := &BoundSubquery{Meta: SubqueryMeta{Index: len(out.subqueries), Deps: deps}, Query: query}
	out.subqueries = append(out.subqueries, sq)
	if gs := g.subqueryGates[q]; len(gs) > 0 {
		if g.subqueryGates == nil {
			g.subqueryGates = map[*BoundSubquery][]gate{}
		}
		g.subqueryGates[sq] = slices.Clone(gs)
	}
	return sq
}

// planSemiIn returns the pure semiDraft of the positive IN of the expressions
// xs and the subquery q, or false when it is none.
func planSemiIn(cross bool, xs []*Expr, q *BoundSubquery, sc *scope) (semiDraft, bool) {
	if cross || !q.Fixed() || !scanned(xs, sc) {
		return nil, false
	}
	// Pull evaluates the conditions of the query on every inner row, and
	// Probe on the inner rows of the probed keys alone, so each is one
	// whose evaluation cannot fail.
	t, ok := semiInner(q.Query)
	if !ok || slices.ContainsFunc(andTerms(q.Query.Where), func(x *Expr) bool { return !safeTerm(x) }) {
		return nil, false
	}
	cols := make([]int, len(q.Query.Items))
	var terms []*Expr
	for j, y := range q.Query.Items {
		if cols[j], ok = innerColumn(y); !ok {
			return nil, false
		}
		terms = append(terms, equalOf(y, outerColumn(1, j, "", dberr.Ident{}, xs[j].typ)))
	}
	for _, x := range andTerms(q.Query.Where) {
		terms = append(terms, residual(x))
	}
	if !semiCovered(t, cols) {
		return nil, false
	}
	probe := *q.Query
	probe.Where = andOf(terms)
	return inSemiDraft{outer: xs, pull: q, probe: &probe}, true
}

// planSemiExists constructs the pure semiDraft for EXISTS over q in sc without
// mutating q.Query, or false when it cannot become a semi-join.
func planSemiExists(cross bool, q *BoundSubquery, sc *scope) (semiDraft, bool) {
	if cross || q.Fixed() || q.Meta.Volatile || q.Meta.Opaque {
		return nil, false
	}
	t, ok := semiInner(q.Query)
	if !ok {
		return nil, false
	}
	var outer, inner, rest, probe []*Expr
	var cols []int
	for _, x := range andTerms(q.Query.Where) {
		type eqPair struct {
			inner, outer *Expr
			pos          int
			ok           bool
		}
		ep := MatchExprForm(x.Form(), ExprFormCases[eqPair]{
			Compare: func(f CompareForm) eqPair {
				if f.Op != syntax.OpEq {
					return eqPair{}
				}
				l, r := f.Left, f.Right
				if _, ok := innerColumn(l); !ok {
					l, r = r, l
				}
				pos, isInner := innerColumn(l)
				if !isInner {
					return eqPair{}
				}
				o := outerOf(r, sc)
				if o == nil {
					return eqPair{}
				}
				return eqPair{inner: l, outer: o, pos: pos, ok: true}
			},
			Other:        func(OtherForm) eqPair { return eqPair{} },
			And:          func(AndForm) eqPair { return eqPair{} },
			Or:           func(OrForm) eqPair { return eqPair{} },
			Not:          func(NotForm) eqPair { return eqPair{} },
			Between:      func(BetweenForm) eqPair { return eqPair{} },
			In:           func(InForm) eqPair { return eqPair{} },
			IsNull:       func(IsNullForm) eqPair { return eqPair{} },
			Negated:      func(NegatedForm) eqPair { return eqPair{} },
			Has:          func(HasForm) eqPair { return eqPair{} },
			Optional:     func(OptionalForm) eqPair { return eqPair{} },
			TupleIn:      func(TupleInForm) eqPair { return eqPair{} },
			InQuery:      func(InQueryForm) eqPair { return eqPair{} },
			TupleInQuery: func(TupleInQueryForm) eqPair { return eqPair{} },
			Exists:       func(ExistsForm) eqPair { return eqPair{} },
			Subquery:     func(SubqueryForm) eqPair { return eqPair{} },
			Const:        func(ConstLeaf) eqPair { return eqPair{} },
			Param:        func(ParamLeaf) eqPair { return eqPair{} },
		})
		if ep.ok {
			outer, inner, cols = append(outer, ep.outer), append(inner, ep.inner), append(cols, ep.pos)
			probe = append(probe, x)
			continue
		}
		if !safeTerm(x) {
			return nil, false
		}
		rest = append(rest, x)
	}
	// Pull reads the inner keys in place of the items, and Probe evaluates
	// the items on the rows that it finds, so each item is one whose
	// evaluation cannot fail.
	if len(outer) == 0 || !scanned(outer, sc) || !semiCovered(t, cols) || slices.ContainsFunc(q.Query.Items, func(x *Expr) bool { return !safeOperand(x) }) {
		return nil, false
	}
	pull := *q.Query
	pull.Where, pull.Items, pull.Order, pull.Distinct, pull.OrderByResult = andOf(rest), inner, nil, false, false
	pull.Columns = make([]Column, len(inner))
	pull.colIDs = make([]dberr.Ident, len(inner))
	for i, x := range inner {
		pull.Columns[i] = Column{Name: x.name, Type: x.typ}
		pull.colIDs[i] = x.nameID
	}
	for _, x := range rest {
		probe = append(probe, residual(x))
	}
	return existsSemiDraft{outer: outer, probe: q, pull: &pull, probeWhere: andOf(probe)}, true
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
	return MatchExprForm(x.Form(), ExprFormCases[bool]{
		Compare: func(f CompareForm) bool { return safeOperand(f.Left) && safeOperand(f.Right) },
		In:      func(f InForm) bool { return safeOperand(f.X) && allOf(f.List, safeOperand) },
		Between: func(f BetweenForm) bool { return safeOperand(f.X) && safeOperand(f.Low) && safeOperand(f.High) },
		IsNull:  func(f IsNullForm) bool { return safeOperand(f.X) },
		Has:     func(f HasForm) bool { return safeOperand(f.Array) && safeOperand(f.Value) },
		Negated: func(f NegatedForm) bool {
			return MatchNegatableKind(f.Of, NegatableKindCases[bool]{
				Between: func() bool { return allOf(f.Args, safeOperand) },
				In:      func() bool { return allOf(f.Args, safeOperand) },
				IsNull:  func() bool { return allOf(f.Args, safeOperand) },
			})
		},
		TupleIn: func(f TupleInForm) bool {
			return allOf(f.Left, safeOperand) && !slices.ContainsFunc(f.Tuples, func(t []*Expr) bool { return !allOf(t, safeOperand) })
		},
		And:          func(f AndForm) bool { return allOf(f.Terms, safeTerm) },
		Or:           func(f OrForm) bool { return allOf(f.Terms, safeTerm) },
		Not:          func(f NotForm) bool { return safeTerm(f.X) },
		Other:        func(OtherForm) bool { return false },
		InQuery:      func(InQueryForm) bool { return false },
		Optional:     func(OptionalForm) bool { return false },
		TupleInQuery: func(TupleInQueryForm) bool { return false },
		Exists:       func(ExistsForm) bool { return false },
		Subquery:     func(SubqueryForm) bool { return false },
		Const:        func(ConstLeaf) bool { return false },
		Param:        func(ParamLeaf) bool { return false },
	})
}

// allOf reports whether ok is true for each expression of xs.
func allOf(xs []*Expr, ok func(*Expr) bool) bool {
	return !slices.ContainsFunc(xs, func(y *Expr) bool { return !ok(y) })
}

// safeOperand reports whether x is a column of the table of its query, a
// constant, or a parameter, whose evaluation on any row of that table
// cannot fail. Another expression, also one that reads no operand, can fail.
func safeOperand(x *Expr) bool {
	if _, col := innerColumn(x); col {
		return true
	}
	return MatchExprForm(x.Form(), ExprFormCases[bool]{
		Const:        func(ConstLeaf) bool { return true },
		Param:        func(ParamLeaf) bool { return true },
		Other:        func(OtherForm) bool { return false },
		Compare:      func(CompareForm) bool { return false },
		And:          func(AndForm) bool { return false },
		Or:           func(OrForm) bool { return false },
		Not:          func(NotForm) bool { return false },
		Between:      func(BetweenForm) bool { return false },
		In:           func(InForm) bool { return false },
		IsNull:       func(IsNullForm) bool { return false },
		Negated:      func(NegatedForm) bool { return false },
		Has:          func(HasForm) bool { return false },
		Optional:     func(OptionalForm) bool { return false },
		TupleIn:      func(TupleInForm) bool { return false },
		InQuery:      func(InQueryForm) bool { return false },
		TupleInQuery: func(TupleInQueryForm) bool { return false },
		Exists:       func(ExistsForm) bool { return false },
		Subquery:     func(SubqueryForm) bool { return false },
	})
}

// lazySemi reports whether x is a semi-join that the statement probes
// lazily in env.
func (x *Expr) lazySemi(env *Env) (bool, error) {
	sj, ok := x.Semi().Get()
	if !ok {
		return false, nil
	}
	mode, err := env.Queries.SemiMode(sj.ID, env)
	return mode == SemiLazy, err
}

// semiTerms makes the semi-join of each term of the top-level AND of the
// condition where of WHERE that can be one, using candidates recorded in
// semis.
func (b binder) semiTerms(where *Expr, semis *semiScope) {
	if len(semis.makers) == 0 {
		return
	}
	for _, x := range andTerms(where) {
		makeSemi, ok := semis.take(x)
		if !ok || x.Semi().IsSome() {
			continue
		}
		draft, ok := makeSemi()
		if !ok {
			continue
		}
		m := &semiMaterializer{out: b.s.out, pass: b.s.pass}
		draft.accept(m)
		sj := m.sj
		x.form = MatchExprForm(x.Form(), ExprFormCases[ExprForm]{
			Exists: func(f ExistsForm) ExprForm {
				f.Semi = opt.Some(sj)
				return f
			},
			InQuery: func(f InQueryForm) ExprForm {
				sj.In = x
				f.Semi = opt.Some(sj)
				return f
			},
			TupleInQuery: func(f TupleInQueryForm) ExprForm {
				sj.In = x
				f.Semi = opt.Some(sj)
				return f
			},
			Other:    func(f OtherForm) ExprForm { return f },
			Compare:  func(f CompareForm) ExprForm { return f },
			And:      func(f AndForm) ExprForm { return f },
			Or:       func(f OrForm) ExprForm { return f },
			Not:      func(f NotForm) ExprForm { return f },
			Between:  func(f BetweenForm) ExprForm { return f },
			In:       func(f InForm) ExprForm { return f },
			IsNull:   func(f IsNullForm) ExprForm { return f },
			Negated:  func(f NegatedForm) ExprForm { return f },
			Has:      func(f HasForm) ExprForm { return f },
			Optional: func(f OptionalForm) ExprForm { return f },
			TupleIn:  func(f TupleInForm) ExprForm { return f },
			Subquery: func(f SubqueryForm) ExprForm { return f },
			Const:    func(f ConstLeaf) ExprForm { return f },
			Param:    func(f ParamLeaf) ExprForm { return f },
		})
	}
}

// outerOf returns the expression that reads, in the level of the scope sc,
// the column of that level that x reads from the level around its own, or
// nil when x is not a column of that level alone.
func outerOf(x *Expr, sc *scope) *Expr {
	outerSlot, ok := x.OuterSlot()
	if !ok || x.Deps != (Deps{Outer: true}) || x.Volatile || sc.group != nil {
		return nil
	}
	for _, rel := range sc.relations {
		if pos := outerSlot - rel.offset; pos >= 0 && pos < len(rel.columns) {
			col := rel.columns[pos]
			return column(outerSlot, rel.item, col.Name, rel.colIdent(pos), col.Type)
		}
	}
	return nil
}

// eval returns the value of the semi-join s for the row row in env, by
// the mode that the scan of its level chose: TRUE when the inner rows have
// the key of the row, and FALSE when they do not or the key holds NULL.
// IN, which is never UNKNOWN in the top-level AND of WHERE, takes it only in
// SemiLazy, and keeps the set of Pull in another mode.
func (s SemiJoin) eval(row []types.Value, env *Env) (types.Value, error) {
	key, null, err := s.key(row, env)
	if err != nil || null {
		return types.BoolValue(false), err
	}
	mode, err := env.Queries.SemiMode(s.ID, env)
	if err != nil {
		return types.Value{}, err
	}
	var found bool
	if mode == SemiPullback {
		found, err = s.pulled(key, env)
	} else {
		found, err = env.Queries.ProbeSemi(s.Ref(), key, row, env)
	}
	return types.BoolValue(found), err
}
