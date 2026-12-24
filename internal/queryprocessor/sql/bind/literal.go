package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
)

// A literal has a type by its form: a number INT64, DECIMAL, or FLOAT64 by
// its point and its exponent, a string STRING, X'...' BYTES, and a typed
// literal its type. Where the place of a literal expects a type, the literal
// takes that type instead when the type holds its value:
//
//   - A number takes INT64, UINT64, and DECIMAL(p, s) when the type holds it
//     exactly, and fails with VALUE_OUT_OF_RANGE when it does not. It takes
//     the FLOAT64 nearest to it.
//   - A string takes UUID, TIMESTAMP, DATE, INTERVAL, and JSON, and fails
//     with INVALID_VALUE when it is not in the form of the type.
//   - ARRAY[...], STRUCT(...), and MAP[...] take the type, and their parts
//     expect its parts. ARRAY[] and MAP[] have no other type, and STRUCT(...)
//     without names takes the names of the fields from it.
//
// The value that a statement writes to a column expects the type of the
// column, LIMIT expects INT64, and CAST expects its type for ARRAY[...],
// STRUCT(...), and MAP[...]. NULL alone takes the type of its place, also in
// CAST. An operand of a comparison expects the type of the other operand,
// when that operand is not a literal that takes its type from its place too.
// There a number for a DECIMAL keeps its own digits, as a comparison of
// DECIMAL values does not depend on the arguments of their types. An operand
// of an arithmetic operator expects a type as typerule.ArithExpect says, and
// a number for a DECIMAL keeps its own digits there too, as the result type
// of the arithmetic comes from the digits of both operands. No other
// expression converts to the type that its place expects.

// constantOf returns the expression whose value is v, of the type t.
func constantOf(v types.Value, t types.Type) *Expr {
	x := newExpr(t, func([]types.Value, *Env) (types.Value, error) { return v, nil })
	x.form = ConstLeaf{Value: v}
	return x
}

// Constant returns the value of x when x is a constant, such as a literal,
// whose value the text of the statement gives: no parameter and no column.
func (x *Expr) Constant() (types.Value, bool) {
	type res struct {
		v  types.Value
		ok bool
	}
	r := MatchExprForm(x.Form(), ExprFormCases[res]{
		Const:        func(f ConstLeaf) res { return res{v: f.Value, ok: true} },
		Other:        func(OtherForm) res { return res{} },
		Compare:      func(CompareForm) res { return res{} },
		And:          func(AndForm) res { return res{} },
		Or:           func(OrForm) res { return res{} },
		Not:          func(NotForm) res { return res{} },
		Between:      func(BetweenForm) res { return res{} },
		In:           func(InForm) res { return res{} },
		IsNull:       func(IsNullForm) res { return res{} },
		Negated:      func(NegatedForm) res { return res{} },
		Has:          func(HasForm) res { return res{} },
		Optional:     func(OptionalForm) res { return res{} },
		TupleIn:      func(TupleInForm) res { return res{} },
		InQuery:      func(InQueryForm) res { return res{} },
		TupleInQuery: func(TupleInQueryForm) res { return res{} },
		Exists:       func(ExistsForm) res { return res{} },
		Subquery:     func(SubqueryForm) res { return res{} },
		Param:        func(ParamLeaf) res { return res{} },
	})
	return r.v, r.ok
}

// failing returns err, the failure of the value of a literal of the type typ,
// with the expression of the type typ whose evaluation fails with err.
func failing(typ types.Type, err error) (*Expr, error) {
	return newExpr(typ, func([]types.Value, *Env) (types.Value, error) { return types.Value{}, err }), err
}

// literalExpr turns the parsed literal result res into an expression and an
// optional error.
//
// For typerule.LiteralOK it returns the constant expression and a nil error.
// When the literal has a type and no value of it (typerule.LiteralValueErr),
// such as '2024-13-01' where the place expects a DATE, or -1 where it expects
// a UINT64, literalExpr returns the error and also the expression of that type
// whose evaluation fails with the error, as failing says. A number where the
// place expects no numeric type, and another failure
// (typerule.LiteralFatalErr), return no expression.
func literalExpr(res typerule.LiteralResult) (*Expr, error) {
	type out struct {
		x   *Expr
		err error
	}
	o := typerule.MatchLiteralResult(res, typerule.LiteralResultCases[out]{
		OK:       func(r typerule.LiteralOK) out { return out{x: constantOf(r.Value, r.Type)} },
		ValueErr: func(r typerule.LiteralValueErr) out { x, err := failing(r.Type, r.Err); return out{x: x, err: err} },
		FatalErr: func(r typerule.LiteralFatalErr) out { return out{err: r.Err} },
	})
	return o.x, o.err
}

// rowLiteral returns x, the expression of a literal, and err, its failure, as
// the binder checks them. While the binder checks the expressions of an input
// row of a statement with ON ROW ERROR SKIP, the failure of the value of a
// literal of a known type is an error of the row: it returns the expression
// that fails with it, and the statement skips the row when it evaluates the
// expression. Another failure fails the statement.
func (b exprBinder) rowLiteral(x *Expr, err error) (*Expr, error) {
	if err == nil {
		return x, nil
	}
	if x != nil && b.s.ec.deferRowLiteral && typerule.RowValueError(err) {
		return x, nil
	}
	return nil, err
}

// compileArray checks ARRAY[...], where its place expects want.
func (b exprBinder) compileArray(e *syntax.ArrayLit, sc *scope, want typerule.Expect) (*Expr, error) {
	w := want.T.NonNull()
	var elems []*Expr
	var err error
	if w.Kind() == types.Array && w.Complete() {
		elemWant := typerule.Expect{T: w.Elem(), Compare: want.Compare}
		elems = make([]*Expr, len(e.Elems))
		for i, el := range e.Elems {
			x, err := b.compileAs(el, sc, elemWant)
			if err != nil {
				return nil, err
			}
			elems[i] = x
		}
	} else {
		elems, err = b.compileRanked(e.Elems, sc, want.Compare)
		if err != nil {
			return nil, err
		}
	}
	typ, check, err := literalType(w, types.Array, want, func(w types.Type) bool {
		for _, x := range elems {
			if !w.Elem().Accepts(x.typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		elemType, err := unifyAll(elems, e.Elems, "the elements of ARRAY[...] have the types %s and %s; an Array has elements of one type")
		if err != nil {
			return types.Type{}, err
		}
		if !elemType.Complete() {
			return types.Type{}, typerule.Mismatch(e.At, dberr.Sprintf("ARRAY[...] has no type of its elements at this place; write CAST(ARRAY[] AS Array(<type>))"))
		}
		if err := types.CheckElement(elemType); err != nil {
			return types.Type{}, typerule.Mismatch(e.At, dberr.Sprintf("ARRAY[...] has elements of the type %s, and an Array does not hold Nullable, Array, or JSON elements", dberr.IdentOf(elemType)))
		}
		return types.ArrayOf(elemType)
	})
	if err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		vs := make([]types.Value, len(elems))
		for i, x := range elems {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the element %d of the ARRAY[...] at the offset %d is NULL; an Array has no NULL element", i+1, e.At))
			}
			vs[i] = v
		}
		return checked(env, types.ArrayValue(vs), typ, check, "ARRAY[...]", e.At)
	}, elems...), nil
}

// compileMap checks MAP[...], where its place expects want.
func (b exprBinder) compileMap(e *syntax.MapLit, sc *scope, want typerule.Expect) (*Expr, error) {
	w := want.T.NonNull()
	var keys, values []*Expr
	var err error
	if w.Kind() == types.Map && w.Complete() {
		keyWant := typerule.Expect{T: w.Key(), Compare: want.Compare}
		valueWant := typerule.Expect{T: w.Value(), Compare: want.Compare}
		keys, values = make([]*Expr, len(e.Keys)), make([]*Expr, len(e.Values))
		for i := range e.Keys {
			k, err := b.compileAs(e.Keys[i], sc, keyWant)
			if err != nil {
				return nil, err
			}
			v, err := b.compileAs(e.Values[i], sc, valueWant)
			if err != nil {
				return nil, err
			}
			keys[i], values[i] = k, v
		}
	} else {
		keys, err = b.compileRanked(e.Keys, sc, want.Compare)
		if err != nil {
			return nil, err
		}
		values, err = b.compileRanked(e.Values, sc, want.Compare)
		if err != nil {
			return nil, err
		}
	}
	typ, check, err := literalType(w, types.Map, want, func(w types.Type) bool {
		for i := range keys {
			if !w.Key().Accepts(keys[i].typ) || !w.Value().Accepts(values[i].typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		keyType, err := unifyAll(keys, e.Keys, "the keys of MAP[...] have the types %s and %s; a Map has keys of one type")
		if err != nil {
			return types.Type{}, err
		}
		valueType, err := unifyAll(values, e.Values, "the values of MAP[...] have the types %s and %s; a Map has values of one type")
		if err != nil {
			return types.Type{}, err
		}
		switch {
		case !keyType.Complete() || !valueType.Complete():
			return types.Type{}, typerule.Mismatch(e.At, dberr.Sprintf("MAP[...] has no type of its keys or its values at this place; write CAST(MAP[] AS Map(<type>, <type>))"))
		case !keyType.Kind().Ordered():
			return types.Type{}, typerule.Mismatch(e.At, dberr.Sprintf("MAP[...] has keys of the type %s; the keys of a Map have a type with an order", dberr.IdentOf(keyType)))
		}
		return types.MapOf(keyType, valueType)
	})
	if err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		ks, vs := make([]types.Value, len(keys)), make([]types.Value, len(values))
		for i := range keys {
			var err error
			if ks[i], err = keys[i].eval(row, env); err != nil {
				return types.Value{}, err
			}
			if vs[i], err = values[i].eval(row, env); err != nil {
				return types.Value{}, err
			}
		}
		m, err := types.MapValue(ks, vs)
		if err != nil {
			return types.Value{}, typerule.InLiteral(err, "MAP[...]", e.At)
		}
		return checked(env, m, typ, check, "MAP[...]", e.At)
	}, slices.Concat(keys, values)...), nil
}

// compileStruct checks STRUCT(...), where its place expects want. A
// STRUCT(...) without names takes the names from the Struct that its place
// expects, which has as many fields.
func (b exprBinder) compileStruct(e *syntax.StructLit, sc *scope, want typerule.Expect) (*Expr, error) {
	w := want.T.NonNull()
	named := e.Fields[0].Name != nil
	usable := w.Kind() == types.Struct && w.Complete() && len(w.Fields()) == len(e.Fields)
	for i, f := range e.Fields {
		if usable && named && w.Fields()[i].Name != f.Name.Name {
			usable = false
		}
	}
	if !named && !usable {
		return nil, typerule.Mismatch(e.At, dberr.Sprintf("STRUCT(...) without the names of its fields needs the type of a Struct with as many fields from its place, such as a column; write <expression> AS <name>"))
	}
	fields := make([]*Expr, len(e.Fields))
	for i, f := range e.Fields {
		var fw typerule.Expect
		if usable {
			fw = typerule.Expect{T: w.Fields()[i].Type, Compare: want.Compare}
		}
		x, err := b.compileAs(f.X, sc, fw)
		if err != nil {
			return nil, err
		}
		fields[i] = x
	}
	typ, check, err := literalType(w, types.Struct, want, func(w types.Type) bool {
		if !usable {
			return false
		}
		for i, x := range fields {
			if !w.Fields()[i].Type.Accepts(x.typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		if !named {
			return types.Type{}, typerule.Mismatch(e.At, dberr.Sprintf("STRUCT(...) has fields whose types are not the types of the fields of %s", dberr.IdentOf(w)))
		}
		fs := make([]types.Field, len(fields))
		for i, x := range fields {
			if !x.typ.Complete() {
				return types.Type{}, typerule.Mismatch(e.Fields[i].X.Pos(), dberr.Sprintf("the field %s of STRUCT(...) has no type at this place; write CAST(NULL AS <type>)", dberr.IdentOf(e.Fields[i].Name)))
			}
			fs[i] = types.Field{Name: e.Fields[i].Name.Name, Type: x.typ}
		}
		return types.StructOf(fs)
	})
	if err != nil {
		return nil, err
	}
	fieldIDs := make([]dberr.Ident, len(typ.Fields()))
	for i, tf := range typ.Fields() {
		if e.Fields[i].Name != nil {
			fieldIDs[i] = dberr.IdentOf(e.Fields[i].Name)
		} else {
			fieldIDs[i] = nameIdent("field", tf.Name)
		}
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		vs := make([]types.Value, len(fields))
		for i, x := range fields {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if f := typ.Fields()[i]; v.IsNull() && !f.Type.Nullable() {
				return types.Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field %s of the STRUCT(...) at the offset %d is NULL, and its type %s does not allow NULL", fieldIDs[i], e.At, dberr.IdentOf(f.Type)))
			}
			vs[i] = v
		}
		return checked(env, types.StructValue(vs), typ, check, "STRUCT(...)", e.At)
	}, fields...), nil
}

// literalType returns the type of ARRAY[...], STRUCT(...), or MAP[...], of
// the kind kind, where its place expects want, whose type without Nullable is
// w. The literal takes w when w is a whole type of the kind, and fits reports
// that w takes the types of the parts of the literal. Otherwise own returns
// the type from the types of its parts. check is true when the value of the
// literal needs a check against w: a part can have more digits of a DECIMAL
// than w holds, or NULL where w has none, and the literal is not an operand
// of a comparison.
func literalType(w types.Type, kind types.Kind, want typerule.Expect, fits func(types.Type) bool, own func() (types.Type, error)) (typ types.Type, check bool, err error) {
	if w.Kind() == kind && w.Complete() && fits(w) {
		return w, !want.Compare, nil
	}
	typ, err = own()
	if err != nil {
		return types.Type{}, false, err
	}
	return typ, false, nil
}

// checked returns v, the value of the literal what at the offset at, of the
// type typ. When check is true, it checks v against typ first. It also
// enforces the computed-value size limit on the constructed composite value.
func checked(env *Env, v types.Value, typ types.Type, check bool, what dberr.ConstMsg, at int) (types.Value, error) {
	if check {
		if err := typ.Check(v); err != nil {
			return types.Value{}, typerule.InLiteral(err, what, at)
		}
	}
	if err := opkernel.CheckComputed(env.recorder(), account.ValueMemorySize(v), dberr.Const(what), at); err != nil {
		return types.Value{}, err
	}
	return v, nil
}

// compileRanked compiles es in rank order (OwnType, ZoneOnly, TakesAll,
// ParamOnly), propagating the unified non-null type to lower-priority ranks.
// Non-parameter literals keep Compare: true so DECIMAL literals retain their
// own digits for unification, while '?' uses paramCompare.
func (b exprBinder) compileRanked(es []syntax.Expr, sc *scope, paramCompare bool) ([]*Expr, error) {
	xs := make([]*Expr, len(es))
	var want types.Type
	for _, r := range []typerule.OperandRank{typerule.OwnType, typerule.ZoneOnly, typerule.TakesAll, typerule.ParamOnly} {
		cmp := true
		if r == typerule.ParamOnly {
			cmp = paramCompare
		}
		for i, e := range es {
			if typerule.RankOf(e) != r {
				continue
			}
			x, err := b.compileAs(e, sc, typerule.Expect{T: want, Compare: cmp})
			if err != nil {
				return nil, err
			}
			xs[i] = x
		}
		for _, x := range xs {
			if x == nil {
				continue
			}
			if u, ok := typerule.Unify(want, x.typ.NonNull()); ok {
				want = u
			}
		}
	}
	return xs, nil
}

// unifyAll returns the type of the values of the expressions xs together,
// without Nullable: the parts of an ARRAY[...] or a MAP[...], which es write.
// It fails with TYPE_MISMATCH, whose message is the format msg with two
// types, when no type holds the values of all.
func unifyAll(xs []*Expr, es []syntax.Expr, msg dberr.ConstMsg) (types.Type, error) {
	var t types.Type
	for i, x := range xs {
		u, ok := typerule.Unify(t, x.typ.NonNull())
		if !ok {
			return types.Type{}, typerule.Mismatch(es[i].Pos(), dberr.Sprintf(msg, dberr.IdentOf(t), dberr.IdentOf(x.typ)))
		}
		t = u
	}
	return t, nil
}

// compileCast checks CAST(<expression> AS <type>). The expression expects the
// type when it is ARRAY[...], STRUCT(...), or MAP[...], so that CAST gives
// them a type. Any other expression keeps its type, and CAST converts its
// value: a CAST between two types that CAST does not convert fails with
// TYPE_MISMATCH. The result has the type that cast.Compile gives.
func (b exprBinder) compileCast(e *syntax.Cast, sc *scope) (*Expr, error) {
	to, err := typerule.BindType(e.Type, b.s.out.nominalType(b.s.cfg.catalog.Uses))
	if err != nil {
		return nil, err
	}
	if p, ok := e.X.(*syntax.Param); ok {
		return b.compileExactParam(p, to)
	}
	var want typerule.Expect
	switch e.X.(type) {
	case *syntax.ArrayLit, *syntax.StructLit, *syntax.MapLit:
		want = typerule.Expect{T: to}
	}
	x, err := b.compileAs(e.X, sc, want)
	if err != nil {
		return nil, err
	}
	conv, typ, err := cast.Compile(x.typ, to)
	if err != nil {
		return nil, typerule.At(err, e.At)
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		if err := env.Step(v.Len()); err != nil {
			return types.Value{}, err
		}
		if v, err = conv(v); err != nil {
			return types.Value{}, typerule.InLiteral(err, "CAST", e.At)
		}
		if !v.IsNull() {
			if err := opkernel.CheckComputed(env.recorder(), account.ValueMemorySize(v), dberr.Sprintf("CAST"), e.At); err != nil {
				return types.Value{}, err
			}
		}
		return v, nil
	}, x), nil
}
