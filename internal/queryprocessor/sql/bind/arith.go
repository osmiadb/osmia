package bind

import (
	"fmt"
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

// The arithmetic: the unary '-', the operators +, -, *, /, and %, and the
// numeric functions abs, round, and round_half_even.
//
// An operator takes the forms of the list of the operators: a form is the
// types of the operands, in their order, with the type of the result, and its
// kernel computes the value. A pair of types that has no form fails with
// TYPE_MISMATCH, also the operands of a form in the other order, such as
// INTERVAL + TIMESTAMP. An operation never converts a value to another type.
//
// An operator gives NULL when an operand is NULL. NULL alone takes the type
// of the other operand, where the operator takes two operands of that type,
// and otherwise the type that the form of the other operand takes: in
// TIMESTAMP + NULL, NULL is an INTERVAL. NULL op NULL is NULL alone.
//
// A numeric literal next to an operand of a numeric type takes its type, as
// typerule.ArithExpect says, also when the literal is the first operand, as
// in 2 * qty. Two literals keep the types of their forms. A string literal
// takes no type there: the times take typed literals.
//
// The value of a step that the type of its result does not hold fails with
// VALUE_OUT_OF_RANGE: an integer out of its range, a FLOAT64 that would be
// infinite, a time out of its range, and a DECIMAL with more digits than its
// type. A division or % by 0 fails with DIVISION_BY_ZERO.

// arithParamExpect returns what the parameter p, an operand of op, expects
// when the other operand has the type known (before p when knownFirst is
// true). It returns a type when the operator determines the complete type of
// p: the one type of p that a form takes, or else the type that the earlier
// places of p fix, when a form takes it. Before a nominal TIMESTAMP or DATE
// M, a difference takes M alone. DECIMAL arithmetic (whose result scale
// depends on the unknown scale of p) and other operators with several forms
// (such as TIMESTAMP - p or INT64 * p) return an empty expect, so bind
// rejects p with TYPE_MISMATCH.
func (b exprBinder) arithParamExpect(p syntax.Expr, op syntax.BinaryOp, known types.Type, knownFirst bool) (typerule.Expect, error) {
	type outcome struct {
		want typerule.Expect
		err  error
	}
	res := typerule.MatchArithParamResult(
		typerule.ArithParamCandidates(op, known, knownFirst),
		typerule.ArithParamResultCases[outcome]{
			Fixed: func(r typerule.ArithParamFixed) outcome {
				return outcome{want: r.Expect}
			},
			None: func(typerule.ArithParamNone) outcome {
				return outcome{}
			},
			Ambiguous: func(r typerule.ArithParamAmbiguous) outcome {
				param, isParam := p.(*syntax.Param)
				if !isParam {
					return outcome{}
				}
				knownSpec, err := b.s.out.knownParam(param)
				if err != nil {
					return outcome{err: err}
				}
				spec, found := knownSpec.Get()
				if !found {
					return outcome{}
				}
				m := spec.Type.NonNull()
				for _, c := range r.Candidates {
					if ct := typerule.TypeOf(c); m.Equal(ct) || typerule.OverBase(m, ct) {
						return outcome{want: typerule.Expect{T: m, BaseArg: spec.baseArg}}
					}
				}
				return outcome{}
			},
		},
	)
	return res.want, res.err
}

// compileArith checks a chain of the arithmetic operators of one level, such
// as a + b - c.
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
			if typerule.RankOf(s.Y) == typerule.ParamOnly {
				if want, err = b.arithParamExpect(s.Y, s.Op, typ, true); err != nil {
					return nil, err
				}
			} else {
				want = typerule.ArithExpect(s.Op, typ, true)
				if i == 0 && typerule.RankOf(e.First) == typerule.TakesAll {
					// Two literals keep the types of their forms, as the
					// operands of a comparison do.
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

// arithFirst checks the first operand of the chain e. When it is a literal or
// '?' and the operand of the first step has a lower rank (as in 2 * qty or
// ? + 1), it checks that operand first, returns it as y, and the first
// operand expects its inferred type.
func (b exprBinder) arithFirst(e *syntax.Fold, sc *scope) (first, y *Expr, err error) {
	s := e.Steps[0]
	r0, r1 := typerule.RankOf(e.First), typerule.RankOf(s.Y)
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

// arithStep checks the step s of a chain, whose operand is y, where the value
// so far has the type x. It returns the step and the type of its result.
func arithStep(s syntax.Step, x types.Type, y *Expr) (foldStep, types.Type, error) {
	op, ok := typerule.ArithOperator(s.Op)
	if !ok {
		return foldStep{}, types.Type{}, fmt.Errorf("bind: the operator %d at the offset %d is not an arithmetic operator", s.Op, s.At)
	}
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
		// The rule of the argument gives the nominal type of x.
		xt = x
	}
	t, err := typerule.ResultType(form.Result(), []types.Type{xt.NonNull(), yt.NonNull()}, nil)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	where := opkernel.Site{What: dberr.Sprintf("the operator %s", typerule.ArithOpMsg(s.Op)), At: s.At, Typ: t}
	if nullable {
		// The result types of the forms can be Nullable.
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

// compileNeg checks the unary '-' of an expression other than a numeric
// literal. It takes the operands of the forms of the operator, and is NULL
// for NULL.
func (b exprBinder) compileNeg(e *syntax.Unary, sc *scope, want typerule.Expect) (*Expr, error) {
	var argWant typerule.Expect
	if typerule.RankOf(e.X) == typerule.ParamOnly {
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

// numericKernel returns the kernel of a signature of a function of one
// numeric argument whose value f computes, with the fault of the value.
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

// abs returns the absolute value of its argument, of the type of the
// argument.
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

// round and round_half_even round their argument to the scale that their
// integer literal gives: a DECIMAL to the scale of the type of its result,
// and a FLOAT64 as opkernel.RoundFloat does.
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

// rounding returns the kernel of a function that rounds a DECIMAL with round
// to the scale of the type of its result.
func rounding(round func(d decimal.Decimal, s int) decimal.Decimal) scalarKernel {
	return numericKernel(func(v types.Value, t types.Type) (types.Value, opkernel.Fault) {
		r := round(v.AsDecimal(), t.Scale())
		if !r.FitsIn(decimal.MaxDigits, t.Scale()) {
			return types.Value{}, opkernel.Outside
		}
		return types.DecimalValue(r), opkernel.NoFault
	})
}

// floatRounding returns the kernel of a function that rounds a FLOAT64 to the
// scale of its integer literal, half to even when halfEven is true, and
// otherwise half away from 0.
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

// roundScale returns the scale of the call c of round or round_half_even: the
// value of its integer literal, a constant. A scale out of the range 0 to 38
// fails with VALUE_OUT_OF_RANGE.
func roundScale(c *call) (int, error) {
	v, _ := c.args[1].eval(nil, nil)
	if s := v.AsInt64(); s < 0 || s > decimal.MaxDigits {
		return 0, dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the scale of the function %s at the offset %d is out of the range 0 to %d", dberr.IdentOf(c.fn), c.written[1].Pos(), decimal.MaxDigits))
	}
	return int(v.AsInt64()), nil
}
