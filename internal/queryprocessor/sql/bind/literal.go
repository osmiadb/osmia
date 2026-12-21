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

// constantOf returns the expression whose value is v, of the type t.
func constantOf(v types.Value, t types.Type) *Expr {
	x := newExpr(t, func([]types.Value, *Env) (types.Value, error) { return v, nil })
	x.form = ConstLeaf{Value: v}
	return x
}

// Constant returns the value of x when x is a constant leaf.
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

// failing returns err with an expression of type typ whose evaluation fails
// with err.
func failing(typ types.Type, err error) (*Expr, error) {
	return newExpr(typ, func([]types.Value, *Env) (types.Value, error) { return types.Value{}, err }), err
}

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

// rowLiteral defers a typed literal value failure while binding an input row
// of a statement with ON ROW ERROR SKIP.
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
		return checked(types.ArrayValue(vs), typ, check, "ARRAY[...]", e.At)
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
		return checked(m, typ, check, "MAP[...]", e.At)
	}, slices.Concat(keys, values)...), nil
}

// compileStruct checks STRUCT(...), where its place expects want.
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
		return checked(types.StructValue(vs), typ, check, "STRUCT(...)", e.At)
	}, fields...), nil
}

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

func checked(v types.Value, typ types.Type, check bool, what dberr.ConstMsg, at int) (types.Value, error) {
	if check {
		if err := typ.Check(v); err != nil {
			return types.Value{}, typerule.InLiteral(err, what, at)
		}
	}
	if err := opkernel.CheckComputed(account.ValueMemorySize(v), dberr.Const(what), at); err != nil {
		return types.Value{}, err
	}
	return v, nil
}

func (b exprBinder) compileRanked(es []syntax.Expr, sc *scope, paramCompare bool) ([]*Expr, error) {
	xs := make([]*Expr, len(es))
	var want types.Type
	for _, r := range []int{typerule.OwnType, typerule.ZoneOnly, typerule.TakesAll, typerule.ParamOnly} {
		cmp := true
		if r == typerule.ParamOnly {
			cmp = paramCompare
		}
		for i, e := range es {
			if typerule.Rank(e) != r {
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

func (b exprBinder) compileCast(e *syntax.Cast, sc *scope) (*Expr, error) {
	to, err := typerule.BindType(e.Type, ddlBinder(b).nominalType(b.s.cfg.catalog.Uses))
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
			if err := opkernel.CheckComputed(account.ValueMemorySize(v), dberr.Sprintf("CAST"), e.At); err != nil {
				return types.Value{}, err
			}
		}
		return v, nil
	}, x), nil
}
