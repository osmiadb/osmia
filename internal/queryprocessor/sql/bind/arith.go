package bind

import (
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// arithParamExpect returns what the parameter p, an operand of op, expects
// when the sibling operand has type known (before p when knownFirst is true).
func (b exprBinder) arithParamExpect(p syntax.Expr, op syntax.BinaryOp, known types.Type, knownFirst bool) (typerule.Expect, error) {
	fixed, cands, ok := typerule.ArithParamCandidates(op, known, knownFirst)
	if ok || len(cands) == 0 {
		return fixed, nil
	}
	param, isParam := p.(*syntax.Param)
	if !isParam {
		return typerule.Expect{}, nil
	}
	spec, found, err := b.s.out.knownParam(param)
	if err != nil || !found {
		return typerule.Expect{}, err
	}
	m := spec.Type.NonNull()
	for _, c := range cands {
		if ct := typerule.TypeOf(c); m.Equal(ct) || typerule.OverBase(m, ct) {
			return typerule.Expect{T: m, BaseArg: spec.baseArg}, nil
		}
	}
	return typerule.Expect{}, nil
}

// compileArith checks a chain of arithmetic operators of one precedence level.
func (b exprBinder) compileArith(e *syntax.Fold, sc *scope) (*Expr, error) {
	first, y0, err := b.arithFirst(e, sc)
	if err != nil {
		return nil, err
	}
	typ := first.typ
	steps := make([]foldStep, len(e.Steps))
	for i, s := range e.Steps {
		y := y0
		if i > 0 || y == nil {
			var want typerule.Expect
			if typerule.Rank(s.Y) == typerule.ParamOnly {
				if want, err = b.arithParamExpect(s.Y, s.Op, typ, true); err != nil {
					return nil, err
				}
			} else {
				want = typerule.ArithExpect(s.Op, typ, true)
				if i == 0 && typerule.Rank(e.First) == typerule.TakesAll {
					want = typerule.Expect{}
				}
			}
			if y, err = b.compileAs(s.Y, sc, want); err != nil {
				return nil, err
			}
		}
		if steps[i], typ, err = arithStep(s, typ, y); err != nil {
			return nil, err
		}
	}
	return folded(typ, first, steps), nil
}

// arithFirst checks the first operand of e, checking the second operand first
// when the first is a literal or parameter of higher rank.
func (b exprBinder) arithFirst(e *syntax.Fold, sc *scope) (first, y *Expr, err error) {
	s := e.Steps[0]
	r0, r1 := typerule.Rank(e.First), typerule.Rank(s.Y)
	switch {
	case r0 == typerule.ParamOnly && r1 < typerule.ParamOnly:
		if y, err = b.compile(s.Y, sc); err != nil {
			return nil, nil, err
		}
		var want typerule.Expect
		if want, err = b.arithParamExpect(e.First, s.Op, y.typ, false); err != nil {
			return nil, nil, err
		}
		first, err = b.compileAs(e.First, sc, want)
		return first, y, err
	case r0 == typerule.TakesAll && r1 < typerule.TakesAll:
		if y, err = b.compile(s.Y, sc); err != nil {
			return nil, nil, err
		}
		first, err = b.compileAs(e.First, sc, typerule.ArithExpect(s.Op, y.typ, false))
		return first, y, err
	default:
		first, err = b.compile(e.First, sc)
		return first, nil, err
	}
}

// arithStep checks one step of an arithmetic chain.
func arithStep(s syntax.Step, x types.Type, y *Expr) (foldStep, types.Type, error) {
	op := typerule.ArithOperators[s.Op]
	if typerule.IsNull(x) && typerule.IsNull(y.typ) {
		return foldStep{y: y, op: s.Op, apply: func(types.Value, types.Value, *Env) (types.Value, error) { return types.Null(), nil }}, types.Type{}, nil
	}
	nullable := typerule.IsNull(x) || typerule.IsNull(y.typ) || x.Nullable() || y.typ.Nullable()
	bx, by, err := typerule.NominalOperands(s, x, y.typ)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	xt, yt, err := typerule.OperandTypes(s, op, bx, by)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	form, ok := opkernel.FormOf(op, xt, yt)
	if !ok {
		if _, other := opkernel.FormOf(op, yt, xt); other {
			return foldStep{}, types.Type{}, typerule.Mismatch(s.At, dberr.Sprintf("the operator %s does not take the types %s and %s in this order; write the operand of the type %s first", typerule.ArithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y.typ), dberr.IdentOf(y.typ)))
		}
		return foldStep{}, types.Type{}, typerule.Mismatch(s.At, dberr.Sprintf("the operator %s does not take operands of the types %s and %s", typerule.ArithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y.typ)))
	}
	if !typerule.IsNull(x) {
		xt = x
	}
	t, err := typerule.ResultType(form.Result(), []types.Type{xt.NonNull(), yt.NonNull()}, nil)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	where := opkernel.Site{What: dberr.Sprintf("the operator %s", typerule.ArithOpMsg(s.Op)), At: s.At, Typ: t}
	if nullable {
		t, _ = types.NullableOf(t)
	}
	kernel := opkernel.FormKernels.Of(form)
	return foldStep{y: y, op: s.Op, apply: func(v, w types.Value, _ *Env) (types.Value, error) {
		if v.IsNull() || w.IsNull() {
			return types.Null(), nil
		}
		r, f := kernel(v, w, where.Typ)
		if f != opkernel.NoFault {
			return types.Value{}, where.Err(f)
		}
		return r, nil
	}}, t, nil
}

// compileNeg checks unary '-' on a non-literal expression.
func (b exprBinder) compileNeg(e *syntax.Unary, sc *scope, want typerule.Expect) (*Expr, error) {
	var argWant typerule.Expect
	if typerule.Rank(e.X) == typerule.ParamOnly {
		if w := want.T.NonNull(); w.Kind() == types.Int64 || w.Kind() == types.Float64 || w.Kind() == types.Interval {
			argWant = typerule.Expect{T: w}
		}
	}
	x, err := b.compileAs(e.X, sc, argWant)
	if err != nil {
		return nil, err
	}
	typ := x.typ
	var kernel opkernel.Kernel
	var where opkernel.Site
	if !typerule.IsNull(x.typ) {
		form, ok := opkernel.FormOf(operators.Negate, x.typ)
		if !ok {
			takes := make([]dberr.Msg, 0, len(operators.Negate.Forms()))
			for _, f := range operators.Negate.Forms() {
				takes = append(takes, dberr.Sprintf("%s", dberr.IdentOf(f.Operands()[0])))
			}
			return nil, typerule.Mismatch(e.At, dberr.Sprintf("the operator - takes %s, and its operand has the type %s", typerule.OrMsgList(takes), dberr.IdentOf(x.typ)))
		}
		t, err := typerule.ResultType(form.Result(), []types.Type{x.typ.NonNull()}, nil)
		if err != nil {
			return nil, err
		}
		typ, kernel, where = t, opkernel.FormKernels.Of(form), opkernel.Site{What: dberr.Sprintf("the operator -"), At: e.At, Typ: t}
		if x.typ.Nullable() {
			typ, _ = types.NullableOf(t)
		}
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil || v.IsNull() {
			return v, err
		}
		r, f := kernel(v, types.Value{}, where.Typ)
		if f != opkernel.NoFault {
			return types.Value{}, where.Err(f)
		}
		return r, nil
	}, x), nil
}

func numericKernel(f func(v types.Value, t types.Type) (types.Value, opkernel.Fault)) scalarKernel {
	return func(c *call) (*Expr, error) {
		where := opkernel.Site{What: dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), At: c.at, Typ: c.typ}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			r, ft := f(vs[0], where.Typ)
			if ft != opkernel.NoFault {
				return types.Value{}, where.Err(ft)
			}
			return r, nil
		})
	}
}

func (scalars) AbsInt64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, opkernel.Fault) {
		x := v.AsInt64()
		if x == math.MinInt64 {
			return types.Value{}, opkernel.Outside
		}
		return types.Int64Value(max(x, -x)), opkernel.NoFault
	})
}

func (scalars) AbsUint64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, opkernel.Fault) { return v, opkernel.NoFault })
}

func (scalars) AbsDecimal(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, opkernel.Fault) {
		return types.DecimalValue(v.AsDecimal().Abs()), opkernel.NoFault
	})
}

func (scalars) AbsFloat64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, opkernel.Fault) {
		return types.Float64Value(math.Abs(v.AsFloat64())), opkernel.NoFault
	})
}

func (scalars) RoundDecimalIntegerLiteral(functions.Signature) scalarKernel {
	return rounding(decimal.Decimal.Round)
}

func (scalars) RoundHalfEvenDecimalIntegerLiteral(functions.Signature) scalarKernel {
	return rounding(decimal.Decimal.RoundHalfEven)
}

func (scalars) RoundFloat64IntegerLiteral(functions.Signature) scalarKernel {
	return floatRounding(false)
}

func (scalars) RoundHalfEvenFloat64IntegerLiteral(functions.Signature) scalarKernel {
	return floatRounding(true)
}

func rounding(round func(d decimal.Decimal, s int) decimal.Decimal) scalarKernel {
	return numericKernel(func(v types.Value, t types.Type) (types.Value, opkernel.Fault) {
		r := round(v.AsDecimal(), t.Scale())
		if !r.FitsIn(decimal.MaxDigits, t.Scale()) {
			return types.Value{}, opkernel.Outside
		}
		return types.DecimalValue(r), opkernel.NoFault
	})
}

func floatRounding(halfEven bool) scalarKernel {
	return func(c *call) (*Expr, error) {
		s, err := roundScale(c)
		if err != nil {
			return nil, err
		}
		return numericKernel(func(v types.Value, _ types.Type) (types.Value, opkernel.Fault) {
			return types.Float64Value(opkernel.RoundFloat(v.AsFloat64(), s, halfEven)), opkernel.NoFault
		})(c)
	}
}

func roundScale(c *call) (int, error) {
	v, _ := c.args[1].eval(nil, nil)
	if s := v.AsInt64(); s < 0 || s > decimal.MaxDigits {
		return 0, dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the scale of the function %s at the offset %d is out of the range 0 to %d", dberr.IdentOf(c.fn), c.written[1].Pos(), decimal.MaxDigits))
	}
	return int(v.AsInt64()), nil
}
