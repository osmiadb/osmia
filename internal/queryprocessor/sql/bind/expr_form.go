package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// OptionalID is the 0-based index of an OPTIONAL item in Bound.Optionals.
// An absent optional item is opt.None[OptionalID]().
type OptionalID int

// SemiJoinID identifies a SemiJoin uniquely within one bound statement.
type SemiJoinID uint64

type columnOriginKind uint8

const (
	columnOriginLocal columnOriginKind = iota + 1
	columnOriginOuter
	columnOriginLink
)

// ColumnOrigin identifies where an expression reads a column from: a slot of
// its own query level, a slot of the immediately enclosing query level, or a
// target column reached through LINK hops. Only the constructors produce a
// valid ColumnOrigin; an absent origin is opt.None[ColumnOrigin]().
type ColumnOrigin struct {
	kind columnOriginKind
	slot int
	link *LinkColumn
}

// LocalColumn returns the origin of a column at slot in its own query level.
func LocalColumn(slot int) ColumnOrigin {
	return ColumnOrigin{kind: columnOriginLocal, slot: slot}
}

// OuterColumn returns the origin of a column at slot in the immediately
// enclosing query level (level == 1).
func OuterColumn(slot int) ColumnOrigin {
	return ColumnOrigin{kind: columnOriginOuter, slot: slot}
}

// LinkColumnRef returns the origin of a column reached via col.
func LinkColumnRef(col LinkColumn) ColumnOrigin {
	return ColumnOrigin{kind: columnOriginLink, link: new(col)}
}

// ColumnOriginCases holds one handler for each ColumnOrigin variant.
//
//exhaustruct:enforce
type ColumnOriginCases[R any] struct {
	Local func(slot int) R
	Outer func(slot int) R
	Link  func(col LinkColumn) R
}

// MatchColumnOrigin runs the handler in c matching the variant of o.
func MatchColumnOrigin[R any](o ColumnOrigin, c ColumnOriginCases[R]) R {
	switch o.kind {
	case columnOriginLocal:
		return c.Local(o.slot)
	case columnOriginOuter:
		return c.Outer(o.slot)
	case columnOriginLink:
		return c.Link(*o.link)
	}
	panic(fmt.Sprintf("bind: invalid ColumnOrigin kind %d", o.kind)) // unreachable: only LocalColumn, OuterColumn, and LinkColumnRef construct ColumnOrigin
}

// NegatableKind identifies the positive condition that a NegatedForm negates.
type NegatableKind uint8

const (
	// NegatedBetween is NOT BETWEEN: Args holds [x, low, high].
	NegatedBetween NegatableKind = iota + 1
	// NegatedIn is NOT IN with a list: Args holds [x, v1, ...].
	NegatedIn
	// NegatedIsNull is IS NOT NULL: Args holds [x].
	NegatedIsNull
)

// NegatableKindCases holds one handler for each NegatableKind variant.
//
//exhaustruct:enforce
type NegatableKindCases[R any] struct {
	Between func() R
	In      func() R
	IsNull  func() R
}

// MatchNegatableKind runs the handler in c matching k.
func MatchNegatableKind[R any](k NegatableKind, c NegatableKindCases[R]) R {
	switch k {
	case NegatedBetween:
		return c.Between()
	case NegatedIn:
		return c.In()
	case NegatedIsNull:
		return c.IsNull()
	}
	panic(fmt.Sprintf("bind: invalid NegatableKind %d", k)) // unreachable: exhaustive switch covers all NegatableKind values
}

// HasKind identifies the array membership predicate of a HasForm.
type HasKind uint8

const (
	// HasElem is has(Array, Value).
	HasElem HasKind = iota + 1
	// HasAny is has_any(Array, Value).
	HasAny
	// HasAll is has_all(Array, Value).
	HasAll
)

// HasKindCases holds one handler for each HasKind variant.
//
//exhaustruct:enforce
type HasKindCases[R any] struct {
	Elem func() R
	Any  func() R
	All  func() R
}

// MatchHasKind runs the handler in c matching k.
func MatchHasKind[R any](k HasKind, c HasKindCases[R]) R {
	switch k {
	case HasElem:
		return c.Elem()
	case HasAny:
		return c.Any()
	case HasAll:
		return c.All()
	}
	panic(fmt.Sprintf("bind: invalid HasKind %d", k)) // unreachable: exhaustive switch covers all HasKind values
}

// ExprForm is the sealed set of mutually exclusive expression shapes that the
// binder exposes to the planner and executor.
//
//sumtype:decl
type ExprForm interface {
	exprForm()
	accept(v exprFormVisitor)
}

// OtherForm is every expression shape not represented by another ExprForm.
type OtherForm struct{}

// CompareForm is a binary comparison: Left Op Right.
type CompareForm struct {
	Op          syntax.BinaryOp
	Left, Right *Expr
}

// AndForm is AND of Terms.
type AndForm struct {
	Terms []*Expr
}

// OrForm is OR of Terms.
type OrForm struct {
	Terms []*Expr
}

// NotForm is NOT of X.
type NotForm struct {
	X *Expr
}

// BetweenForm is X BETWEEN Low AND High, without NOT.
type BetweenForm struct {
	X, Low, High *Expr
}

// InForm is X IN (List...), without NOT.
type InForm struct {
	X    *Expr
	List []*Expr
}

// IsNullForm is X IS NULL, without NOT.
type IsNullForm struct {
	X *Expr
}

// NegatedForm is NOT BETWEEN, NOT IN (list), or IS NOT NULL.
type NegatedForm struct {
	Of   NegatableKind
	Args []*Expr
}

// HasForm is has(Array, Value), has_any(Array, Value), or has_all(Array, Value).
type HasForm struct {
	Kind  HasKind
	Array *Expr
	Value *Expr
}

// OptionalForm is OPTIONAL (Cond) belonging to the 0-based OPTIONAL item Item.
type OptionalForm struct {
	Item OptionalID
	Cond *Expr
}

// TupleInForm is (Left...) IN (Tuples...), without NOT.
type TupleInForm struct {
	Left   []*Expr
	Tuples [][]*Expr
}

// InQueryForm is X IN (Query), without NOT.
type InQueryForm struct {
	X     *Expr
	Query *BoundSubquery
	Semi  opt.Val[SemiJoin]
}

// TupleInQueryForm is (Left...) IN (Query), without NOT.
type TupleInQueryForm struct {
	Left  []*Expr
	Query *BoundSubquery
	Semi  opt.Val[SemiJoin]
}

// ExistsForm is EXISTS (<query>), without NOT.
type ExistsForm struct {
	Semi opt.Val[SemiJoin]
}

// SubqueryForm is a scalar subquery or ARRAY(<query>).
type SubqueryForm struct {
	Query *BoundSubquery
}

// ConstLeaf is a constant expression whose value is fixed by the statement text.
type ConstLeaf struct {
	Value types.Value
}

// ParamLeaf is a parameter placeholder expression.
type ParamLeaf struct{}

func (OtherForm) exprForm()        {}
func (CompareForm) exprForm()      {}
func (AndForm) exprForm()          {}
func (OrForm) exprForm()           {}
func (NotForm) exprForm()          {}
func (BetweenForm) exprForm()      {}
func (InForm) exprForm()           {}
func (IsNullForm) exprForm()       {}
func (NegatedForm) exprForm()      {}
func (HasForm) exprForm()          {}
func (OptionalForm) exprForm()     {}
func (TupleInForm) exprForm()      {}
func (InQueryForm) exprForm()      {}
func (TupleInQueryForm) exprForm() {}
func (ExistsForm) exprForm()       {}
func (SubqueryForm) exprForm()     {}
func (ConstLeaf) exprForm()        {}
func (ParamLeaf) exprForm()        {}

func (f OtherForm) accept(v exprFormVisitor)        { v.other(f) }
func (f CompareForm) accept(v exprFormVisitor)      { v.compare(f) }
func (f AndForm) accept(v exprFormVisitor)          { v.and(f) }
func (f OrForm) accept(v exprFormVisitor)           { v.or(f) }
func (f NotForm) accept(v exprFormVisitor)          { v.not(f) }
func (f BetweenForm) accept(v exprFormVisitor)      { v.between(f) }
func (f InForm) accept(v exprFormVisitor)           { v.in(f) }
func (f IsNullForm) accept(v exprFormVisitor)       { v.isNull(f) }
func (f NegatedForm) accept(v exprFormVisitor)      { v.negated(f) }
func (f HasForm) accept(v exprFormVisitor)          { v.has(f) }
func (f OptionalForm) accept(v exprFormVisitor)     { v.optional(f) }
func (f TupleInForm) accept(v exprFormVisitor)      { v.tupleIn(f) }
func (f InQueryForm) accept(v exprFormVisitor)      { v.inQuery(f) }
func (f TupleInQueryForm) accept(v exprFormVisitor) { v.tupleInQuery(f) }
func (f ExistsForm) accept(v exprFormVisitor)       { v.exists(f) }
func (f SubqueryForm) accept(v exprFormVisitor)     { v.subquery(f) }
func (f ConstLeaf) accept(v exprFormVisitor)        { v.constLeaf(f) }
func (f ParamLeaf) accept(v exprFormVisitor)        { v.paramLeaf(f) }

// ExprFormCases holds one handler for each ExprForm variant.
//
//exhaustruct:enforce
type ExprFormCases[R any] struct {
	Other        func(OtherForm) R
	Compare      func(CompareForm) R
	And          func(AndForm) R
	Or           func(OrForm) R
	Not          func(NotForm) R
	Between      func(BetweenForm) R
	In           func(InForm) R
	IsNull       func(IsNullForm) R
	Negated      func(NegatedForm) R
	Has          func(HasForm) R
	Optional     func(OptionalForm) R
	TupleIn      func(TupleInForm) R
	InQuery      func(InQueryForm) R
	TupleInQuery func(TupleInQueryForm) R
	Exists       func(ExistsForm) R
	Subquery     func(SubqueryForm) R
	Const        func(ConstLeaf) R
	Param        func(ParamLeaf) R
}

// MatchExprForm runs the handler in c matching the concrete ExprForm variant of f.
func MatchExprForm[R any](f ExprForm, c ExprFormCases[R]) R {
	m := &exprFormMatcher[R]{cases: c}
	f.accept(m)
	return m.out
}

type exprFormVisitor interface {
	other(OtherForm)
	compare(CompareForm)
	and(AndForm)
	or(OrForm)
	not(NotForm)
	between(BetweenForm)
	in(InForm)
	isNull(IsNullForm)
	negated(NegatedForm)
	has(HasForm)
	optional(OptionalForm)
	tupleIn(TupleInForm)
	inQuery(InQueryForm)
	tupleInQuery(TupleInQueryForm)
	exists(ExistsForm)
	subquery(SubqueryForm)
	constLeaf(ConstLeaf)
	paramLeaf(ParamLeaf)
}

type exprFormMatcher[R any] struct {
	cases ExprFormCases[R]
	out   R
}

func (m *exprFormMatcher[R]) other(f OtherForm)               { m.out = m.cases.Other(f) }
func (m *exprFormMatcher[R]) compare(f CompareForm)           { m.out = m.cases.Compare(f) }
func (m *exprFormMatcher[R]) and(f AndForm)                   { m.out = m.cases.And(f) }
func (m *exprFormMatcher[R]) or(f OrForm)                     { m.out = m.cases.Or(f) }
func (m *exprFormMatcher[R]) not(f NotForm)                   { m.out = m.cases.Not(f) }
func (m *exprFormMatcher[R]) between(f BetweenForm)           { m.out = m.cases.Between(f) }
func (m *exprFormMatcher[R]) in(f InForm)                     { m.out = m.cases.In(f) }
func (m *exprFormMatcher[R]) isNull(f IsNullForm)             { m.out = m.cases.IsNull(f) }
func (m *exprFormMatcher[R]) negated(f NegatedForm)           { m.out = m.cases.Negated(f) }
func (m *exprFormMatcher[R]) has(f HasForm)                   { m.out = m.cases.Has(f) }
func (m *exprFormMatcher[R]) optional(f OptionalForm)         { m.out = m.cases.Optional(f) }
func (m *exprFormMatcher[R]) tupleIn(f TupleInForm)           { m.out = m.cases.TupleIn(f) }
func (m *exprFormMatcher[R]) inQuery(f InQueryForm)           { m.out = m.cases.InQuery(f) }
func (m *exprFormMatcher[R]) tupleInQuery(f TupleInQueryForm) { m.out = m.cases.TupleInQuery(f) }
func (m *exprFormMatcher[R]) exists(f ExistsForm)             { m.out = m.cases.Exists(f) }
func (m *exprFormMatcher[R]) subquery(f SubqueryForm)         { m.out = m.cases.Subquery(f) }
func (m *exprFormMatcher[R]) constLeaf(f ConstLeaf)           { m.out = m.cases.Const(f) }
func (m *exprFormMatcher[R]) paramLeaf(f ParamLeaf)           { m.out = m.cases.Param(f) }

// Form returns the mutually exclusive shape of x.
func (x *Expr) Form() ExprForm {
	if x == nil || x.form == nil {
		return OtherForm{}
	}
	return x.form
}

// LocalSlot returns the slot of the row of its query level when x reads a
// local column directly.
func (x *Expr) LocalSlot() (int, bool) {
	o, ok := x.Origin.Get()
	if !ok {
		return 0, false
	}
	type res struct {
		slot int
		ok   bool
	}
	r := MatchColumnOrigin(o, ColumnOriginCases[res]{
		Local: func(slot int) res { return res{slot: slot, ok: true} },
		Outer: func(int) res { return res{} },
		Link:  func(LinkColumn) res { return res{} },
	})
	return r.slot, r.ok
}

// OuterSlot returns the slot of the immediately enclosing query level when x
// reads an outer column at level 1 directly.
func (x *Expr) OuterSlot() (int, bool) {
	o, ok := x.Origin.Get()
	if !ok {
		return 0, false
	}
	type res struct {
		slot int
		ok   bool
	}
	r := MatchColumnOrigin(o, ColumnOriginCases[res]{
		Local: func(int) res { return res{} },
		Outer: func(slot int) res { return res{slot: slot, ok: true} },
		Link:  func(LinkColumn) res { return res{} },
	})
	return r.slot, r.ok
}

// LinkColumn returns the LINK column metadata when x reads a target column via
// LINK hops.
func (x *Expr) LinkColumn() (LinkColumn, bool) {
	o, ok := x.Origin.Get()
	if !ok {
		return LinkColumn{}, false
	}
	type res struct {
		col LinkColumn
		ok  bool
	}
	r := MatchColumnOrigin(o, ColumnOriginCases[res]{
		Local: func(int) res { return res{} },
		Outer: func(int) res { return res{} },
		Link:  func(col LinkColumn) res { return res{col: col, ok: true} },
	})
	return r.col, r.ok
}

// Semi returns the SemiJoin attached to an InQueryForm, TupleInQueryForm, or
// ExistsForm expression, or opt.None[SemiJoin]() otherwise.
func (x *Expr) Semi() opt.Val[SemiJoin] {
	return MatchExprForm(x.Form(), ExprFormCases[opt.Val[SemiJoin]]{
		Other:        func(OtherForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Compare:      func(CompareForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		And:          func(AndForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Or:           func(OrForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Not:          func(NotForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Between:      func(BetweenForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		In:           func(InForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		IsNull:       func(IsNullForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Negated:      func(NegatedForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Has:          func(HasForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Optional:     func(OptionalForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		TupleIn:      func(TupleInForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		InQuery:      func(f InQueryForm) opt.Val[SemiJoin] { return f.Semi },
		TupleInQuery: func(f TupleInQueryForm) opt.Val[SemiJoin] { return f.Semi },
		Exists:       func(f ExistsForm) opt.Val[SemiJoin] { return f.Semi },
		Subquery:     func(SubqueryForm) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Const:        func(ConstLeaf) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
		Param:        func(ParamLeaf) opt.Val[SemiJoin] { return opt.None[SemiJoin]() },
	})
}
