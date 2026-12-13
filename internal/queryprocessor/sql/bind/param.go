package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ParamSpec describes the statically inferred type of a parameter of a bound
// statement: of one '?', or of one occurrence of a '$<name>', or of all the
// occurrences of a '$<name>' together.
type ParamSpec struct {
	// Type is the complete static type inferred for the parameter. In
	// expression contexts of base type T, Type is Nullable(T) when Nullable
	// can wrap T, or T itself for Array and Map. In CAST(? AS <type>), Type
	// is <type> directly and Exact is true.
	Type types.Type
	// Exact is true when the parameter's type was fixed directly by
	// CAST(? AS <type>), so NULL is rejected with TYPE_MISMATCH unless Type
	// is Nullable(...) and the wire Value must match Type directly.
	Exact bool
	// Pos is the UTF-8 byte offset of the '?' placeholder in the SQL text.
	Pos int
	// anyDecimal is true when '?' was inferred from a comparison context
	// (such as d > ? or d IN (?)) where DECIMAL precision and scale are not
	// constrained at runtime.
	anyDecimal bool
	// baseArg is true when the parameter is an argument of a scalar function
	// that takes its base type, or a nominal type over that base type.
	baseArg bool
	// RowIndexed is true when the parameter is the array of a standalone
	// FROM unnest(<parameter>) of an INSERT or an EMIT whose query gives
	// one row for each element: an error of an element of the value names
	// the element by rowIndex.
	RowIndexed bool
	// ValueRow is the row of a multi-row VALUES of an INSERT that holds
	// every occurrence of the parameter, counted from 1, and 0 when the
	// parameter is in no such row or in two rows: an error of its value
	// names the row by rowIndex.
	ValueRow int
}

// AnyDecimal reports whether DECIMAL precision and scale are unconstrained at
// runtime for this parameter (e.g. comparison operands such as col > ?).
func (p ParamSpec) AnyDecimal() bool { return p.anyDecimal }

// ParamState is the state of a named parameter in a request: omitted, NULL,
// or a value.
type ParamState uint8

// The states of a named parameter.
const (
	// ParamOmitted is a parameter that the request does not send.
	ParamOmitted ParamState = iota
	// ParamNull is a parameter that the request sends as NULL.
	ParamNull
	// ParamValue is a parameter that the request sends with a value.
	ParamValue
)

// ParamSlot is the state of a named parameter of a request, and its value
// when the state is ParamValue.
type ParamSlot struct {
	State ParamState
	Value types.Value
}

// ParamEntry is one named parameter '$<name>' of a statement: its name, the
// type that unifies all its occurrences, and whether the request must send
// it.
type ParamEntry struct {
	Name string
	ParamSpec
	Required bool
}

// ParamTable holds the distinct named parameters of a statement, in the
// order of their first occurrences in the text. The index of an entry is the
// ParamID of the parameter: the index of its value in Env.Params.
type ParamTable []ParamEntry

// Bound is the result of binding one statement: the bound statement and the
// statically inferred parameter specifications. A statement with '?'
// parameters has Params, one for each '?' in the order of the text, and a
// statement with '$<name>' parameters has Named. A statement without
// parameters has neither.
type Bound struct {
	Statement Statement
	Params    []ParamSpec
	Named     ParamTable
}

// deferredParam records a bare '?' in a SELECT item whose type may be inferred
// from another SELECT part of a UNION.
type deferredParam struct {
	col   int
	param *syntax.Param
}

// compileParam checks the parameter placeholder e where its place expects
// want. It rejects any '?' whose complete type is not uniquely fixed from
// static context with TYPE_MISMATCH at e.Pos().
func (b *binder) compileParam(e *syntax.Param, want expect) (*Expr, error) {
	if err := b.rule.param(e.Pos()); err != nil {
		return nil, err
	}
	t := want.t.NonNull()
	if !t.Complete() {
		return nil, mismatch(e.Pos(), "the parameter ? has no type from its static context; write CAST(? AS <type>)")
	}
	if t.Kind() == types.Timestamp {
		t = types.Of(types.Timestamp)
	}
	typ := orNone(t)
	return b.bindParam(e, ParamSpec{Type: typ, anyDecimal: want.compare, baseArg: want.baseArg})
}

// compileExactParam binds '?' directly inside CAST(? AS <type>) to to with
// Exact: true, preserving nullability, DECIMAL digits, and TIMESTAMP zone.
func (b *binder) compileExactParam(p *syntax.Param, to types.Type) (*Expr, error) {
	if err := b.rule.param(p.Pos()); err != nil {
		return nil, err
	}
	return b.bindParam(p, ParamSpec{Type: to, Exact: true})
}

// bindParam records spec for the occurrence p of a parameter and returns its
// bound expression, which reads the value of the parameter by its ParamID:
// the index of the '?', or the index of the '$<name>' in the order of the
// first occurrences of the names in the text, which the binder knows after
// it met every occurrence. An occurrence that the binder checks again
// replaces its spec.
func (b *binder) bindParam(p *syntax.Param, spec ParamSpec) (*Expr, error) {
	if p.Index < 0 || p.Index >= len(b.params) {
		return nil, fmt.Errorf("bind: parameter index %d out of range (%d)", p.Index, len(b.params))
	}
	if p.Name == "" && b.named {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement has the parameter ? at the offset %d and a $<name> parameter; write all its parameters as $<name>", p.Pos()))
	}
	spec.Pos = p.Pos()
	spec.ValueRow = b.valueRow
	b.params[p.Index] = spec
	if p.Name != "" {
		if err := b.paramOccurrence(p); err != nil {
			return nil, err
		}
	}
	ids, i := b.ids, p.Index
	return newExpr(spec.Type, func(_ []types.Value, env *Env) (types.Value, error) {
		return env.Params[ids[i]], nil
	}), nil
}

// paramOccurrence records the occurrence p of a named parameter. The name
// follows the rule of the names of objects, or the statement fails with
// INVALID_VALUE.
func (b *binder) paramOccurrence(p *syntax.Param) error {
	if id, ok := b.paramIDs[p.Name]; ok {
		b.occurrences[id] = append(b.occurrences[id], p.Index)
		return nil
	}
	if err := types.CheckName("parameter", p.Name); err != nil {
		return err
	}
	if b.paramIDs == nil {
		b.paramIDs = map[string]int{}
	}
	id := len(b.paramNames)
	b.paramIDs[p.Name] = id
	b.paramNames = append(b.paramNames, p.Name)
	b.occurrences = append(b.occurrences, []int{p.Index})
	return nil
}

// paramTable returns the named parameters of the statement: for each name,
// the unification of the specs of its occurrences, in the order of the
// first occurrences of the names in the text. It gives each occurrence the
// ParamID of its name, its index in the table. Each parameter is required:
// the request sends it.
func (b *binder) paramTable() (ParamTable, error) {
	occs := make([][]int, len(b.paramNames))
	for n := range b.paramNames {
		occ := slices.Clone(b.occurrences[n])
		slices.Sort(occ)
		occs[n] = slices.Compact(occ)
	}
	order := make([]int, len(b.paramNames))
	for n := range order {
		order[n] = n
	}
	slices.SortFunc(order, func(x, y int) int { return occs[x][0] - occs[y][0] })
	t := make(ParamTable, len(order))
	for id, n := range order {
		spec, err := b.unified(n, occs[n])
		if err != nil {
			return nil, err
		}
		for _, i := range occs[n] {
			b.ids[i] = id
		}
		t[id] = ParamEntry{Name: b.paramNames[n], ParamSpec: spec, Required: true}
	}
	return t, nil
}

// unified returns the unification of the specs of the occurrences occ, in
// the order of the text, of the named parameter of the number n.
func (b *binder) unified(n int, occ []int) (ParamSpec, error) {
	spec := b.params[occ[0]]
	for _, i := range occ[1:] {
		var err error
		if spec, err = unifyParam(b.paramNames[n], spec, b.params[i]); err != nil {
			return ParamSpec{}, err
		}
	}
	return spec, nil
}

// knownParam returns the unification of the specs of the occurrences of
// the named parameter p that the binder met so far, and false when it met
// none.
func (b *binder) knownParam(p *syntax.Param) (ParamSpec, bool, error) {
	n, ok := b.paramIDs[p.Name]
	if p.Name == "" || !ok {
		return ParamSpec{}, false, nil
	}
	occ := slices.Clone(b.occurrences[n])
	slices.Sort(occ)
	spec, err := b.unified(n, slices.Compact(occ))
	return spec, err == nil, err
}

// unifyParam returns the spec of the parameter $name that both the spec a of
// its earlier occurrences and the spec b of a later occurrence take, or
// TYPE_MISMATCH at the later occurrence. The types unify on two axes. A
// DECIMAL of any digits, of a comparison, takes the fixed DECIMAL(p, s) of
// the other. An argument of a scalar function that takes the base type B
// takes the nominal type M over B of the other. Every other pair of types
// unifies only when the types are the same. A type that CAST fixes keeps its
// Nullable: a NULL of the parameter breaks it unless it is Nullable. The
// TYPE_MISMATCH of a later occurrence in a row of a multi-row VALUES names
// the row by rowIndex.
func unifyParam(name string, a, b ParamSpec) (ParamSpec, error) {
	out, err := unifySpecs(name, a, b)
	if err != nil && b.ValueRow > 0 {
		return ParamSpec{}, AtRow(err, b.ValueRow-1)
	}
	return out, err
}

// unifySpecs returns the spec that unifyParam returns, or its error without
// rowIndex.
func unifySpecs(name string, a, b ParamSpec) (ParamSpec, error) {
	at, bt := a.Type.NonNull(), b.Type.NonNull()
	out := a
	switch {
	case at.Equal(bt):
		out.anyDecimal = a.anyDecimal && b.anyDecimal
		out.baseArg = a.baseArg && b.baseArg
	case at.Kind() == types.Decimal && bt.Kind() == types.Decimal && a.anyDecimal && !b.anyDecimal:
		out.Type, out.anyDecimal, out.baseArg = b.Type, false, b.baseArg
	case at.Kind() == types.Decimal && bt.Kind() == types.Decimal && b.anyDecimal:
	case a.baseArg && overBase(bt, at):
		out.Type, out.anyDecimal, out.baseArg = b.Type, b.anyDecimal, false
	case b.baseArg && overBase(at, bt):
		out.baseArg = false
	default:
		return ParamSpec{}, mismatch(b.Pos, fmt.Sprintf("the parameter $%s has the type %s here, and the type %s at an earlier place; one parameter has one type", name, b.Type, a.Type))
	}
	switch {
	case a.Exact && b.Exact && a.Type.Nullable() != b.Type.Nullable():
		return ParamSpec{}, mismatch(b.Pos, fmt.Sprintf("the parameter $%s has the type %s here, and the type %s at an earlier place; one parameter has one type", name, b.Type, a.Type))
	case b.Exact:
		out.Type, out.Exact = withNull(out.Type, b.Type.Nullable()), true
	case a.Exact:
		out.Type = withNull(out.Type, a.Type.Nullable())
	}
	out.RowIndexed = a.RowIndexed || b.RowIndexed
	if a.ValueRow != b.ValueRow {
		out.ValueRow = 0
	}
	return out, nil
}

// overBase reports whether m is a nominal type over the base type base.
func overBase(m, base types.Type) bool {
	if m.Kind() != types.Nominal {
		return false
	}
	b, ok := m.BaseType()
	return ok && b.Equal(base.NonNull())
}

// withNull returns t, Nullable when null is true and Nullable can wrap t.
func withNull(t types.Type, null bool) types.Type {
	if !null {
		return t.NonNull()
	}
	if n, err := types.NullableOf(t.NonNull()); err == nil {
		return n
	}
	return t
}

// compileForParam checks e in sc, providing expect{t: typ} only when e is a
// parameter placeholder so literal typing rules for the clause are unchanged.
func (b *binder) compileForParam(e syntax.Expr, sc *scope, typ types.Type) (*Expr, error) {
	if rank(e) == paramOnly {
		return b.compileAs(e, sc, expect{t: typ})
	}
	return b.compile(e, sc)
}
