package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// ParamSpec describes the statically inferred type of a parameter of a bound
// statement: of one occurrence of a '$<name>', or of all the occurrences of
// a '$<name>' together.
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
	// sortSwitch is true for the parameter of ORDER BY SWITCH.
	sortSwitch bool
}

// AnyDecimal reports whether DECIMAL precision and scale are unconstrained at
// runtime for this parameter (e.g. comparison operands such as col > ?).
func (p ParamSpec) AnyDecimal() bool { return p.anyDecimal }

// AcceptsType reports whether a value of static type src is compatible with p.
// It checks non-null type equality (including Nominal identity, Struct field
// names, order, and types, and TIMESTAMP instant equality), allows any DECIMAL
// when p.AnyDecimal() is true (requiring both types to be DECIMAL), allows a
// Nominal source over p's base type strictly when p.baseArg is true, and
// widens non-null sources into Nullable parameters while rejecting Nullable
// sources when p.Type is not Nullable.
func (p ParamSpec) AcceptsType(src types.Type) bool {
	return compatibleNonNull(p.Type.NonNull(), src.NonNull(), p.anyDecimal, p.baseArg) &&
		(!src.Nullable() || p.Type.Nullable())
}

// compatibleNonNull reports whether non-null type src is accepted by non-null
// destination dst under anyDecimal and baseArg rules.
func compatibleNonNull(dst, src types.Type, anyDecimal, baseArg bool) bool {
	switch {
	case dst.Equal(src):
		return true
	case anyDecimal && dst.Kind() == types.Decimal && src.Kind() == types.Decimal:
		return true
	case baseArg && typerule.OverBase(src, dst):
		return true
	default:
		return false
	}
}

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
	Name  string
	Ident dberr.Ident
	ParamSpec
	Required bool
}

// ParamTable holds the distinct named parameters of a statement, in the
// order of their first occurrences in the text. The index of an entry is the
// ParamID of the parameter: the index of its value in Env.Params.
type ParamTable []ParamEntry

// Bound is the result of binding one statement: the bound statement and its
// named parameters, with their statically inferred types.
type Bound struct {
	Statement Statement
	Params    ParamTable
	// Optionals holds the OPTIONAL items of the statement, by their indexes.
	Optionals []OptionalItem
	// Privileges holds the deduplicated required privileges in canonical order.
	Privileges []authz.RequiredPrivilege
	// Sysviews holds the deduplicated system view requirements in canonical order.
	Sysviews []SysviewReq
	// RequiresAdmin is true for statements that require the admin role.
	RequiresAdmin bool
	// DiskFullClass is the DISK_FULL admission classification of Statement.
	DiskFullClass DiskFullClass
	// Watchability reports whether the bound statement satisfies Watch static
	// determinism rules.
	Watchability Watchability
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
func (b exprBinder) compileParam(e *syntax.Param, want typerule.Expect) (*Expr, error) {
	if err := b.s.ec.rule.param(e.Pos()); err != nil {
		return nil, err
	}
	t := want.T.NonNull()
	if !t.Complete() {
		return nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("the parameter $%s has no type from its static context; write CAST($%s AS <type>)", dberr.IdentOf(e), dberr.IdentOf(e)))
	}
	if t.Kind() == types.Timestamp {
		t = types.Of(types.Timestamp)
	}
	typ := typerule.OrNone(t)
	return b.bindParam(e, ParamSpec{Type: typ, anyDecimal: want.Compare, baseArg: want.BaseArg})
}

// compileExactParam binds '?' directly inside CAST(? AS <type>) to to with
// Exact: true, preserving nullability, DECIMAL digits, and TIMESTAMP zone.
func (b exprBinder) compileExactParam(p *syntax.Param, to types.Type) (*Expr, error) {
	if err := b.s.ec.rule.param(p.Pos()); err != nil {
		return nil, err
	}
	return b.bindParam(p, ParamSpec{Type: to, Exact: true})
}

// bindParam records spec for the occurrence p of a parameter and returns its
// bound expression, which reads the value of the parameter by its ParamID:
// the index of its name in the order of the first occurrences of the names
// in the text. An occurrence that binding visits again replaces its spec.
func (b exprBinder) bindParam(p *syntax.Param, spec ParamSpec) (*Expr, error) {
	if p.Index < 0 || p.Index >= len(b.s.out.params) {
		return nil, fmt.Errorf("bind: parameter index %d out of range (%d)", p.Index, len(b.s.out.params))
	}
	spec.Pos = p.Pos()
	spec.ValueRow = b.s.ec.valueRow
	b.s.out.params[p.Index] = spec
	id, err := b.s.out.paramOccurrence(p, b.s.ec.optional)
	if err != nil {
		return nil, err
	}
	x := newExpr(spec.Type, func(_ []types.Value, env *Env) (types.Value, error) {
		return env.Params[id], nil
	})
	x.form = ParamLeaf{}
	return x, nil
}

// paramOccurrence records the occurrence p of a named parameter, and
// returns its ParamID. The name follows the rule of the names of objects,
// or the statement fails with INVALID_VALUE.
func (o *stmtOutput) paramOccurrence(p *syntax.Param, optional opt.Val[OptionalID]) (int, error) {
	id, ok := o.paramIDs[p.Name]
	if !ok {
		return 0, fmt.Errorf("bind: the parameter at the offset %d has a name that the parser did not record", p.Pos())
	}
	if len(o.occurrences[id]) == 0 {
		if err := types.CheckName("parameter", p.Name); err != nil {
			return 0, err
		}
	}
	o.itemOf[p.Index] = optional
	if !o.met[p.Index] {
		o.met[p.Index] = true
		o.occurrences[id] = append(o.occurrences[id], p.Index)
	}
	return id, nil
}

// paramTable returns the named parameters of the statement: for each name,
// by its ParamID, the unification of the specs of its occurrences in the
// order of the text. A parameter with an occurrence outside every OPTIONAL
// item is required: the request sends it.
func (o *stmtOutput) paramTable() (ParamTable, error) {
	t := make(ParamTable, len(o.paramNames))
	for id, name := range o.paramNames {
		occ := o.sortedOccurrences(id)
		if len(occ) == 0 {
			return nil, fmt.Errorf("bind: the binder met no occurrence of the parameter %d", id)
		}
		spec, err := o.unified(id, occ)
		if err != nil {
			return nil, err
		}
		required := slices.ContainsFunc(occ, func(i int) bool { return !o.itemOf[i].IsSome() })
		t[id] = ParamEntry{Name: name, Ident: nameIdent("parameter", name), ParamSpec: spec, Required: required}
	}
	return t, nil
}

// sortedOccurrences returns the indexes of the occurrences of the
// parameter of the ParamID id met so far, in the order of the text.
func (o *stmtOutput) sortedOccurrences(id int) []int {
	return slices.Sorted(slices.Values(o.occurrences[id]))
}

// optionalItems returns the OPTIONAL items of the statement, with the
// parameters of the table t that control each, and the item of the
// parameter of an ORDER BY SWITCH with DEFAULT. An OPTIONAL item whose
// parameters are all required, or that has no parameter, can never be
// omitted, and fails with INVALID_REQUEST. The item of ORDER BY SWITCH has
// no control when the statement also requires its parameter: a request then
// never omits it.
func (o *stmtOutput) optionalItems(t ParamTable) ([]OptionalItem, error) {
	if len(o.optionals) == 0 {
		return nil, nil
	}
	items := make([]OptionalItem, len(o.optionals))
	for i, pos := range o.optionals {
		items[i].Pos = pos
	}
	for id, occ := range o.occurrences {
		for _, i := range occ {
			item, ok := o.itemOf[i].Get()
			if !ok {
				continue
			}
			it := &items[item]
			if o.params[i].sortSwitch {
				it.Switch = true
			}
			if !t[id].Required && !slices.Contains(it.Controls, id) {
				it.Controls = append(it.Controls, id)
			}
		}
	}
	for _, it := range items {
		if len(it.Controls) == 0 && !it.Switch {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the OPTIONAL item at offset %d has no parameter that only OPTIONAL items have, so a request can never omit it; give it such a parameter, or remove OPTIONAL", it.Pos))
		}
		slices.Sort(it.Controls)
	}
	return items, nil
}

// unified returns the unification of the specs of the occurrences occ, in
// the order of the text, of the named parameter of the ParamID id.
func (o *stmtOutput) unified(id int, occ []int) (ParamSpec, error) {
	spec := o.params[occ[0]]
	for _, i := range occ[1:] {
		var err error
		if spec, err = unifyParam(o.paramNames[id], spec, o.params[i]); err != nil {
			return ParamSpec{}, err
		}
	}
	return spec, nil
}

// knownParam returns the unification of the specs of the occurrences of the
// named parameter p that the binder met so far, or opt.None[ParamSpec]() when
// it met none.
func (o *stmtOutput) knownParam(p *syntax.Param) (opt.Val[ParamSpec], error) {
	id, ok := o.paramIDs[p.Name]
	if !ok || len(o.occurrences[id]) == 0 {
		return opt.None[ParamSpec](), nil
	}
	spec, err := o.unified(id, o.sortedOccurrences(id))
	if err != nil {
		return opt.None[ParamSpec](), err
	}
	return opt.Some(spec), nil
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
	case a.anyDecimal && !b.anyDecimal && compatibleNonNull(at, bt, true, false):
		out.Type, out.anyDecimal, out.baseArg = b.Type, false, b.baseArg
	case b.anyDecimal && compatibleNonNull(bt, at, true, false):
	case compatibleNonNull(at, bt, false, a.baseArg):
		out.Type, out.anyDecimal, out.baseArg = b.Type, b.anyDecimal, false
	case compatibleNonNull(bt, at, false, b.baseArg):
		out.baseArg = false
	default:
		return ParamSpec{}, typerule.Mismatch(b.Pos, dberr.Sprintf("the parameter $%s has the type %s here, and the type %s at an earlier place; one parameter has one type", nameIdent("parameter", name), dberr.IdentOf(b.Type), dberr.IdentOf(a.Type)))
	}
	switch {
	case a.Exact && b.Exact && a.Type.Nullable() != b.Type.Nullable():
		return ParamSpec{}, typerule.Mismatch(b.Pos, dberr.Sprintf("the parameter $%s has the type %s here, and the type %s at an earlier place; one parameter has one type", nameIdent("parameter", name), dberr.IdentOf(b.Type), dberr.IdentOf(a.Type)))
	case b.Exact:
		out.Type, out.Exact = typerule.WithNull(out.Type, b.Type.Nullable()), true
	case a.Exact:
		out.Type = typerule.WithNull(out.Type, a.Type.Nullable())
	}
	out.RowIndexed = a.RowIndexed || b.RowIndexed
	if a.ValueRow != b.ValueRow {
		out.ValueRow = 0
	}
	return out, nil
}

// compileForParam checks e in sc, providing Expect{T: typ} only when e is a
// parameter placeholder so literal typing rules for the clause are unchanged.
func (b exprBinder) compileForParam(e syntax.Expr, sc *scope, typ types.Type) (*Expr, error) {
	if typerule.RankOf(e) == typerule.ParamOnly {
		return b.compileAs(e, sc, typerule.Expect{T: typ})
	}
	return b.compile(e, sc)
}

// OptionalItem is one item of a statement that a request omits by omitting
// its parameters: a condition OPTIONAL (<condition>) of WHERE or HAVING, an
// assignment OPTIONAL <column> = <expression> of SET, or the parameter of
// ORDER BY SWITCH with DEFAULT, for which Switch is true. Pos is the offset
// of OPTIONAL or of SWITCH in the text. Controls holds the ParamIDs of the
// parameters that the item has and that no part of the statement outside
// every item has, in ascending order. It is empty only for the item of
// ORDER BY SWITCH whose parameter the statement also requires.
type OptionalItem struct {
	Pos      int
	Controls []int
	Switch   bool
}

// OptionalMask holds one bit for each OPTIONAL item of a statement, by the
// index of the item: the bit is set when the request omits the item. The
// zero OptionalMask omits no item.
type OptionalMask []uint64

// Omitted reports whether the mask omits the OPTIONAL item id.
func (m OptionalMask) Omitted(id OptionalID) bool {
	i := int(id)
	w := i / 64
	return w < len(m) && m[w]&(1<<(i%64)) != 0
}

// ParamValues holds what a run of a statement reads of its parameters: the
// value of each parameter by its ParamID, and the OPTIONAL items that the
// request omits. The value of an omitted parameter is NULL, and no
// expression that the run evaluates reads it.
type ParamValues struct {
	Values  []types.Value
	Omitted OptionalMask
}

// Values returns the ParamValues of the values vs, which omit no OPTIONAL
// item.
func Values(vs ...types.Value) *ParamValues { return &ParamValues{Values: vs} }

// MaskOf returns the OptionalMask of the OPTIONAL items items for a request
// that omits the parameter of the ParamID id when omitted(id) is true. An
// item is omitted when the request omits each parameter of its Controls,
// and is used when the request sends each of them, as a value or as NULL.
// A request that sends some of them and omits the others fails with
// INVALID_REQUEST, before the statement reads or writes anything. The
// error names the first such item in the text.
func MaskOf(items []OptionalItem, t ParamTable, omitted func(id int) bool) (OptionalMask, error) {
	var m OptionalMask
	for i, it := range items {
		sent, left := -1, -1
		for _, id := range it.Controls {
			if omitted(id) {
				left = id
			} else {
				sent = id
			}
		}
		switch {
		case sent >= 0 && left >= 0:
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request sends the parameter %s and omits the parameter %s, which both control the OPTIONAL item at offset %d; send all of them or none", nameIdent("parameter", t[sent].Name), nameIdent("parameter", t[left].Name), it.Pos))
		case left >= 0:
			for len(m) <= i/64 {
				m = append(m, 0)
			}
			m[i/64] |= 1 << (i % 64)
		}
	}
	return m, nil
}
