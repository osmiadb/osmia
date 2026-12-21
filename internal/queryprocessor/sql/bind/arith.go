package bind

import (
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The arithmetic: the unary '-', the operators +, -, *, /, and %, and the
// numeric functions abs, round, and round_half_even.
//
// An operator takes the forms of the list of the operators: a form is the
// types of the operands, in their order, with the type of the result, and
// its kernel computes the value. A pair of types that has no form fails with
// TYPE_MISMATCH, also the operands of a form in the other order, such as
// INTERVAL + TIMESTAMP. An operation never converts a value to another type.
//
// An operator gives NULL when an operand is NULL. NULL alone takes the type
// of the other operand, where the operator takes two operands of that type,
// and otherwise the type that the form of the other operand takes: in
// TIMESTAMP + NULL, NULL is an INTERVAL. NULL op NULL is NULL alone.
//
// A numeric literal next to an operand of a numeric type takes its type, as
// arithExpect says, also when the literal is the first operand, as in
// 2 * qty. Two literals keep the types of their forms. A string literal
// takes no type there: the times take typed literals.
//
// The value of a step that the type of its result does not hold fails with
// VALUE_OUT_OF_RANGE: an integer out of its range, a FLOAT64 that would be
// infinite, a time out of its range, and a DECIMAL with more digits than its
// type. A division or % by 0 fails with DIVISION_BY_ZERO.

// arithOperators holds the operator of the list of the operators of each
// binary arithmetic operator of the syntax.
var arithOperators = map[syntax.BinaryOp]operators.Operator{
	syntax.OpAdd: operators.Add,
	syntax.OpSub: operators.Subtract,
	syntax.OpMul: operators.Multiply,
	syntax.OpDiv: operators.Divide,
	syntax.OpMod: operators.Modulo,
}

// opKernel is the kernel of a form of an operator: it computes the operator
// from the values v and w of its operands, neither of them NULL, as a value
// of the type t of the result. w is the zero Value for an operator with one
// operand.
type opKernel func(v, w types.Value, t types.Type) (types.Value, fault)

// opForms holds the kernels of the forms of the operators.
type opForms struct{}

// formKernels holds the kernel of each form of the operators.
var formKernels = operators.FormKernels[opKernel](opForms{})

// fault is a failure of the value of an operation, which the expression
// returns as the error of the operator or the function.
type fault uint8

const (
	noFault fault = iota
	// outside is a result that the type of the result does not hold.
	outside
	// byZero is a division by 0.
	byZero
	// partDay is an INTERVAL that DATE + or - takes, and that is not a whole
	// number of days.
	partDay
)

// site is an operator or a function of arithmetic in the text of a
// statement, for the errors of its values: what it is, its offset, and the
// type of its result.
type site struct {
	what dberr.Msg
	at   int
	typ  types.Type
}

// err returns the error of the fault f at s.
func (s site) err(f fault) error {
	switch f {
	case byZero:
		return dberr.NewMsg(reasons.DivisionByZero, dberr.Sprintf("%s at the offset %d divides by 0", s.what, s.at))
	case partDay:
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s at the offset %d takes an INTERVAL that is not a whole number of days; a DATE moves by whole days", s.what, s.at))
	case noFault, outside:
	}
	return dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the result of %s at the offset %d is out of the range of %s", s.what, s.at, dberr.IdentOf(s.typ)))
}

// int64Op returns the kernel of a form of INT64 that f computes.
func int64Op(f func(x, y int64) (int64, fault)) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		r, ft := f(v.AsInt64(), w.AsInt64())
		return types.Int64Value(r), ft
	}
}

// uint64Op returns the kernel of a form of UINT64 that f computes.
func uint64Op(f func(x, y uint64) (uint64, fault)) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		r, ft := f(v.AsUint64(), w.AsUint64())
		return types.Uint64Value(r), ft
	}
}

// float64Op returns the kernel of a form of FLOAT64 that f computes. The
// operands are finite, so the result is NaN or infinite only when it
// overflows.
func float64Op(f func(x, y float64) float64) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		r := f(v.AsFloat64(), w.AsFloat64())
		if math.IsInf(r, 0) || math.IsNaN(r) {
			return types.Value{}, outside
		}
		return types.Float64Value(r), noFault
	}
}

// exactDecimal returns the kernel of a form of DECIMAL whose result is
// exact: the result of op, which the type of the result holds.
func exactDecimal(op func(d, e decimal.Decimal) (decimal.Decimal, bool)) opKernel {
	return func(v, w types.Value, t types.Type) (types.Value, fault) {
		r, ok := op(v.AsDecimal(), w.AsDecimal())
		if !ok || !r.FitsIn(t.Precision(), t.Scale()) {
			return types.Value{}, outside
		}
		return types.DecimalValue(r), noFault
	}
}

// intervalResult returns the INTERVAL i, or outside when ok is false.
func intervalResult(i timeval.Interval, ok bool) (types.Value, fault) {
	if !ok {
		return types.Value{}, outside
	}
	return types.IntervalValue(i), noFault
}

func (opForms) AddInt64Int64(operators.Form) opKernel      { return int64Op(addInt64) }
func (opForms) SubtractInt64Int64(operators.Form) opKernel { return int64Op(subInt64) }
func (opForms) MultiplyInt64Int64(operators.Form) opKernel { return int64Op(mulInt64) }
func (opForms) DivideInt64Int64(operators.Form) opKernel   { return int64Op(divInt64) }
func (opForms) ModuloInt64Int64(operators.Form) opKernel   { return int64Op(modInt64) }

func (opForms) AddUint64Uint64(operators.Form) opKernel      { return uint64Op(addUint64) }
func (opForms) SubtractUint64Uint64(operators.Form) opKernel { return uint64Op(subUint64) }
func (opForms) MultiplyUint64Uint64(operators.Form) opKernel { return uint64Op(mulUint64) }
func (opForms) DivideUint64Uint64(operators.Form) opKernel   { return uint64Op(divUint64) }
func (opForms) ModuloUint64Uint64(operators.Form) opKernel   { return uint64Op(modUint64) }

func (opForms) AddFloat64Float64(operators.Form) opKernel {
	return float64Op(func(x, y float64) float64 { return x + y })
}

func (opForms) SubtractFloat64Float64(operators.Form) opKernel {
	return float64Op(func(x, y float64) float64 { return x - y })
}

func (opForms) MultiplyFloat64Float64(operators.Form) opKernel {
	return float64Op(func(x, y float64) float64 { return x * y })
}

func (opForms) DivideFloat64Float64(operators.Form) opKernel {
	quotient := float64Op(func(x, y float64) float64 { return x / y })
	return func(v, w types.Value, t types.Type) (types.Value, fault) {
		if w.AsFloat64() == 0 {
			return types.Value{}, byZero
		}
		return quotient(v, w, t)
	}
}

func (opForms) AddDecimalDecimal(operators.Form) opKernel { return exactDecimal(decimal.Decimal.Add) }

func (opForms) SubtractDecimalDecimal(operators.Form) opKernel {
	return exactDecimal(decimal.Decimal.Sub)
}

func (opForms) MultiplyDecimalDecimal(operators.Form) opKernel {
	return exactDecimal(decimal.Decimal.Mul)
}

func (opForms) DivideDecimalDecimal(operators.Form) opKernel {
	return func(v, w types.Value, t types.Type) (types.Value, fault) {
		if w.AsDecimal().Sign() == 0 {
			return types.Value{}, byZero
		}
		q, ok := v.AsDecimal().Div(w.AsDecimal(), t.Scale())
		if !ok {
			return types.Value{}, outside
		}
		return types.DecimalValue(q), noFault
	}
}

func (opForms) NegateInt64(operators.Form) opKernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, fault) {
		if v.AsInt64() == math.MinInt64 {
			return types.Value{}, outside
		}
		return types.Int64Value(-v.AsInt64()), noFault
	}
}

func (opForms) NegateDecimal(operators.Form) opKernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, fault) {
		return types.DecimalValue(v.AsDecimal().Neg()), noFault
	}
}

func (opForms) NegateFloat64(operators.Form) opKernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, fault) {
		return types.Float64Value(-v.AsFloat64()), noFault
	}
}

// The times.

// moveTimestamp returns the kernel of TIMESTAMP + INTERVAL, or of
// TIMESTAMP - INTERVAL when sign is negative.
func moveTimestamp(sign int64) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		i := w.AsInterval()
		if sign < 0 {
			i = i.Neg()
		}
		ts, ok := v.AsTimestamp().Add(i)
		if !ok {
			return types.Value{}, outside
		}
		return types.TimestampValue(ts), noFault
	}
}

// moveDate returns the kernel of DATE + INTERVAL, or of DATE - INTERVAL when
// sign is negative.
func moveDate(sign int64) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		days, whole := w.AsInterval().Days()
		if !whole {
			return types.Value{}, partDay
		}
		d, ok := v.AsDate().AddDays(sign * days)
		if !ok {
			return types.Value{}, outside
		}
		return types.DateValue(d), noFault
	}
}

// addInterval returns the kernel of INTERVAL + INTERVAL, or of
// INTERVAL - INTERVAL when sign is negative.
func addInterval(sign int64) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		j := w.AsInterval()
		if sign < 0 {
			j = j.Neg()
		}
		return intervalResult(v.AsInterval().Add(j))
	}
}

func (opForms) AddTimestampInterval(operators.Form) opKernel      { return moveTimestamp(1) }
func (opForms) SubtractTimestampInterval(operators.Form) opKernel { return moveTimestamp(-1) }
func (opForms) AddDateInterval(operators.Form) opKernel           { return moveDate(1) }
func (opForms) SubtractDateInterval(operators.Form) opKernel      { return moveDate(-1) }
func (opForms) AddIntervalInterval(operators.Form) opKernel       { return addInterval(1) }
func (opForms) SubtractIntervalInterval(operators.Form) opKernel  { return addInterval(-1) }

func (opForms) SubtractTimestampTimestamp(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		return types.IntervalValue(v.AsTimestamp().Sub(w.AsTimestamp())), noFault
	}
}

func (opForms) SubtractDateDate(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		return types.Int64Value(v.AsDate().Sub(w.AsDate())), noFault
	}
}

func (opForms) MultiplyIntervalInt64(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		return intervalResult(v.AsInterval().Mul(w.AsInt64()))
	}
}

func (opForms) MultiplyInt64Interval(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		return intervalResult(w.AsInterval().Mul(v.AsInt64()))
	}
}

func (opForms) DivideIntervalInt64(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		if w.AsInt64() == 0 {
			return types.Value{}, byZero
		}
		return types.IntervalValue(v.AsInterval().Div(w.AsInt64())), noFault
	}
}

// DivideIntervalInterval is the number of times that the second INTERVAL
// fits in the first, cut toward 0. Both lie in a range far inside INT64, so
// the quotient does too.
func (opForms) DivideIntervalInterval(operators.Form) opKernel {
	return func(v, w types.Value, _ types.Type) (types.Value, fault) {
		d := w.AsInterval().Micros()
		if d == 0 {
			return types.Value{}, byZero
		}
		return types.Int64Value(v.AsInterval().Micros() / d), noFault
	}
}

func (opForms) NegateInterval(operators.Form) opKernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, fault) {
		return types.IntervalValue(v.AsInterval().Neg()), noFault
	}
}

// AND, OR, NOT, ||, and LIKE check their operands, and compute their values,
// in their own code: the logic of three values that stops at the operand that
// decides it, a chain of || that joins its operands in one pass, and the
// ESCAPE of LIKE. Their forms have no kernel.

func (opForms) AndBoolBool(operators.Form) opKernel        { return nil }
func (opForms) OrBoolBool(operators.Form) opKernel         { return nil }
func (opForms) NotBool(operators.Form) opKernel            { return nil }
func (opForms) ConcatStringString(operators.Form) opKernel { return nil }
func (opForms) ConcatBytesBytes(operators.Form) opKernel   { return nil }
func (opForms) LikeStringString(operators.Form) opKernel   { return nil }

// The operations on INT64 and UINT64. Each returns outside for a result out
// of the range of its type, and byZero for a division or % by 0. Go's / and %
// round toward 0, and % has the sign of x.

func addInt64(x, y int64) (int64, fault) {
	r := x + y
	if (x^r)&(y^r) < 0 {
		return 0, outside
	}
	return r, noFault
}

func subInt64(x, y int64) (int64, fault) {
	r := x - y
	if (x^y)&(x^r) < 0 {
		return 0, outside
	}
	return r, noFault
}

func mulInt64(x, y int64) (int64, fault) {
	r := x * y
	if x != 0 && (r/x != y || x == -1 && y == math.MinInt64) {
		return 0, outside
	}
	return r, noFault
}

func divInt64(x, y int64) (int64, fault) {
	switch {
	case y == 0:
		return 0, byZero
	case x == math.MinInt64 && y == -1:
		return 0, outside
	}
	return x / y, noFault
}

func modInt64(x, y int64) (int64, fault) {
	if y == 0 {
		return 0, byZero
	}
	// math.MinInt64 % -1 is 0 in Go.
	return x % y, noFault
}

func addUint64(x, y uint64) (uint64, fault) {
	r, carry := bits.Add64(x, y, 0)
	if carry != 0 {
		return 0, outside
	}
	return r, noFault
}

func subUint64(x, y uint64) (uint64, fault) {
	r, borrow := bits.Sub64(x, y, 0)
	if borrow != 0 {
		return 0, outside
	}
	return r, noFault
}

func mulUint64(x, y uint64) (uint64, fault) {
	hi, lo := bits.Mul64(x, y)
	if hi != 0 {
		return 0, outside
	}
	return lo, noFault
}

func divUint64(x, y uint64) (uint64, fault) {
	if y == 0 {
		return 0, byZero
	}
	return x / y, noFault
}

func modUint64(x, y uint64) (uint64, fault) {
	if y == 0 {
		return 0, byZero
	}
	return x % y, noFault
}

// arithExpect returns what a literal operand of the operator op expects,
// where the other operand has the type known, before the literal when
// knownFirst is true. A numeric type expects itself: a DECIMAL expects a
// number with its own digits, as the result type of DECIMAL comes from the
// scales of both operands. An INTERVAL next to * and before / expects an
// INT64.
// Other types expect nothing, so that a literal keeps the type of its form.
func arithExpect(op syntax.BinaryOp, known types.Type, knownFirst bool) expect {
	t := known.NonNull()
	// The other kinds take no literal of another form.
	switch t.Kind() {
	case types.Int64, types.Uint64, types.Float64:
		return expect{t: t}
	case types.Decimal:
		return expect{t: t, compare: true}
	case types.Interval:
		if op == syntax.OpMul || knownFirst && op == syntax.OpDiv {
			return expect{t: types.Of(types.Int64)}
		}
	case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
		types.Date, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return expect{}
}

// arithParamExpect returns what the parameter p, an operand of op, expects
// when the other operand has the type known (before p when knownFirst is
// true). It returns a type when the operator determines the complete type
// of p: the one type of p that a form takes, or else the type that the
// earlier places of p fix, when a form takes it. Before a nominal TIMESTAMP
// or DATE M, a difference takes M alone. DECIMAL arithmetic (whose result
// scale depends on the unknown scale of p) and other operators with several
// forms (such as TIMESTAMP - p or INT64 * p) return an empty expect, so bind
// rejects p with TYPE_MISMATCH.
func (b binder) arithParamExpect(p syntax.Expr, op syntax.BinaryOp, known types.Type, knownFirst bool) (expect, error) {
	t := known.NonNull()
	if t.Kind() == 0 || t.Kind() == types.Decimal {
		return expect{}, nil
	}
	if t.Kind() == types.Nominal {
		// Only a TIMESTAMP or a DATE of a nominal type takes the other
		// operand, as nominalOperands says.
		base, ok := t.BaseType()
		if !ok || base.Kind() != types.Timestamp && base.Kind() != types.Date {
			return expect{}, nil
		}
		if !knownFirst {
			if op != syntax.OpSub {
				return expect{}, nil
			}
			return expect{t: t}, nil
		}
		t = base
	}
	k, ok := t.Kind().SQLType()
	if !ok {
		return expect{}, nil
	}
	var cands []sqltypes.Type
	for _, f := range arithOperators[op].Forms() {
		ts := f.Operands()
		switch {
		case knownFirst && ts[0] == k:
			cands = append(cands, ts[1])
		case !knownFirst && ts[1] == k:
			cands = append(cands, ts[0])
		}
	}
	cands = slices.Compact(cands)
	if len(cands) == 1 {
		return expect{t: typeOf(cands[0])}, nil
	}
	param, ok := p.(*syntax.Param)
	if !ok {
		return expect{}, nil
	}
	spec, ok, err := b.knownParam(param)
	if err != nil || !ok {
		return expect{}, err
	}
	m := spec.Type.NonNull()
	for _, c := range cands {
		if c := typeOf(c); m.Equal(c) || overBase(m, c) {
			return expect{t: m, baseArg: spec.baseArg}, nil
		}
	}
	return expect{}, nil
}

// compileArith checks a chain of the arithmetic operators of one level,
// such as a + b - c.
func (b binder) compileArith(e *syntax.Fold, sc *scope) (*Expr, error) {
	first, y0, err := b.arithFirst(e, sc)
	if err != nil {
		return nil, err
	}
	typ := first.typ
	steps := make([]foldStep, len(e.Steps))
	for i, s := range e.Steps {
		y := y0
		if i > 0 || y == nil {
			var want expect
			if rank(s.Y) == paramOnly {
				if want, err = b.arithParamExpect(s.Y, s.Op, typ, true); err != nil {
					return nil, err
				}
			} else {
				want = arithExpect(s.Op, typ, true)
				if i == 0 && rank(e.First) == takesAll {
					// Two literals keep the types of their forms, as the
					// operands of a comparison do.
					want = expect{}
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

// arithFirst checks the first operand of the chain e. When it is a literal
// or '?' and the operand of the first step has a lower rank (as in 2 * qty
// or ? + 1), it checks that operand first, returns it as y, and the first
// operand expects its inferred type.
func (b binder) arithFirst(e *syntax.Fold, sc *scope) (first, y *Expr, err error) {
	s := e.Steps[0]
	r0, r1 := rank(e.First), rank(s.Y)
	switch {
	case r0 == paramOnly && r1 < paramOnly:
		if y, err = b.compile(s.Y, sc); err != nil {
			return nil, nil, err
		}
		var want expect
		if want, err = b.arithParamExpect(e.First, s.Op, y.typ, false); err != nil {
			return nil, nil, err
		}
		first, err = b.compileAs(e.First, sc, want)
		return first, y, err
	case r0 == takesAll && r1 < takesAll:
		if y, err = b.compile(s.Y, sc); err != nil {
			return nil, nil, err
		}
		first, err = b.compileAs(e.First, sc, arithExpect(s.Op, y.typ, false))
		return first, y, err
	default:
		first, err = b.compile(e.First, sc)
		return first, nil, err
	}
}

// arithStep checks the step s of a chain, whose operand is y, where the
// value so far has the type x. It returns the step and the type of its
// result.
func arithStep(s syntax.Step, x types.Type, y *Expr) (foldStep, types.Type, error) {
	op := arithOperators[s.Op]
	name := op.Syntax()[0]
	if isNull(x) && isNull(y.typ) {
		return foldStep{y: y, op: s.Op, apply: func(types.Value, types.Value, *Env) (types.Value, error) { return types.Null(), nil }}, types.Type{}, nil
	}
	nullable := isNull(x) || isNull(y.typ) || x.Nullable() || y.typ.Nullable()
	bx, by, err := nominalOperands(s, name, x, y.typ)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	xt, yt, err := operandTypes(s, op, name, bx, by)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	form, ok := formOf(op, xt, yt)
	if !ok {
		if _, other := formOf(op, yt, xt); other {
			return foldStep{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator %s does not take the types %s and %s in this order; write the operand of the type %s first", arithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y.typ), dberr.IdentOf(y.typ)))
		}
		return foldStep{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator %s does not take operands of the types %s and %s", arithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y.typ)))
	}
	// The rule of the argument gives the nominal type of x.
	if !isNull(x) {
		xt = x
	}
	t, err := resultType(form.Result(), []types.Type{xt.NonNull(), yt.NonNull()}, nil)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	where := site{what: dberr.Sprintf("the operator %s", arithOpMsg(s.Op)), at: s.At, typ: t}
	if nullable {
		// The result types of the forms can be Nullable.
		t, _ = types.NullableOf(t)
	}
	kernel := formKernels.Of(form)
	return foldStep{y: y, op: s.Op, apply: func(v, w types.Value, _ *Env) (types.Value, error) {
		if v.IsNull() || w.IsNull() {
			return types.Null(), nil
		}
		r, f := kernel(v, w, where.typ)
		if f != noFault {
			return types.Value{}, where.err(f)
		}
		return r, nil
	}}, t, nil
}

// nominalOperands returns the types x and y of the operands of the step s,
// whose operator has the name name, with each nominal type replaced by its
// base type, where the operator takes it. A nominal type M over TIMESTAMP
// or DATE is an operand of three forms: M + INTERVAL and M - INTERVAL,
// whose result has the type M, and M - M, whose result has the type of the
// difference of the base type. The INTERVAL of the first two can have a
// nominal type over INTERVAL, also next to a TIMESTAMP or a DATE. Any other
// operand of a nominal type fails with TYPE_MISMATCH, as do two different
// nominal types and a nominal type and its base type.
func nominalOperands(s syntax.Step, name string, x, y types.Type) (types.Type, types.Type, error) {
	nx, ny := x.Kind() == types.Nominal, y.Kind() == types.Nominal
	if !nx && !ny {
		return x, y, nil
	}
	bx, by := x.ValueType(), y.ValueType()
	timeX := bx.Kind() == types.Timestamp || bx.Kind() == types.Date
	additive := s.Op == syntax.OpAdd || s.Op == syntax.OpSub
	switch {
	case nx && ny && s.Op == syntax.OpSub && timeX && x.NonNull().Equal(y.NonNull()):
		return bx, by, nil
	case additive && timeX && (isNull(y) || by.Kind() == types.Interval):
		return bx, by, nil
	}
	return types.Type{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator %s does not take operands of the types %s and %s", arithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y)))
}

// formOf returns the form of the operator op that takes operands of the
// types ts. The second result is false when op has no such form, as for an
// operand of a kind that the list of the types does not have, such as
// Nominal.
func formOf(op operators.Operator, ts ...types.Type) (operators.Form, bool) {
	operands := make([]sqltypes.Type, len(ts))
	for i, t := range ts {
		st, ok := t.Kind().SQLType()
		if !ok {
			return operators.Form{}, false
		}
		operands[i] = st
	}
	return op.Form(operands...)
}

// operandTypes returns the types x and y of the operands of the step s,
// whose operator op has the name name, with a type for NULL alone: the type
// of the other operand, where the operator takes two operands of that type,
// and otherwise the type that the first form of the other operand takes.
// One of x and y is not NULL alone.
func operandTypes(s syntax.Step, op operators.Operator, name string, x, y types.Type) (types.Type, types.Type, error) {
	known, knownFirst := x, true
	switch {
	case isNull(x):
		known, knownFirst = y, false
	case !isNull(y):
		return x, y, nil
	}
	k, listed := known.Kind().SQLType()
	t, ok := known.NonNull(), false
	if _, ok = formOf(op, known, known); !ok && listed {
		for _, f := range op.Forms() {
			ts := f.Operands()
			switch {
			case knownFirst && ts[0] == k:
				t, ok = typeOf(ts[1]), true
			case !knownFirst && ts[1] == k:
				t, ok = typeOf(ts[0]), true
			}
			if ok {
				break
			}
		}
	}
	switch {
	case !ok && knownFirst:
		return types.Type{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator %s does not take a %s as its first operand", arithOpMsg(s.Op), dberr.IdentOf(x)))
	case !ok:
		return types.Type{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator %s does not take a %s as its second operand", arithOpMsg(s.Op), dberr.IdentOf(y)))
	case knownFirst:
		return x, t, nil
	}
	return t, y, nil
}

// compileNeg checks the unary '-' of an expression other than a numeric
// literal. It takes the operands of the forms of the operator, and is NULL
// for NULL.
func (b binder) compileNeg(e *syntax.Unary, sc *scope, want expect) (*Expr, error) {
	var argWant expect
	if rank(e.X) == paramOnly {
		if w := want.t.NonNull(); w.Kind() == types.Int64 || w.Kind() == types.Float64 || w.Kind() == types.Interval {
			argWant = expect{t: w}
		}
	}
	x, err := b.compileAs(e.X, sc, argWant)
	if err != nil {
		return nil, err
	}
	typ := x.typ
	var kernel opKernel
	var where site
	if !isNull(x.typ) {
		form, ok := formOf(operators.Negate, x.typ)
		if !ok {
			takes := make([]dberr.Msg, 0, len(operators.Negate.Forms()))
			for _, f := range operators.Negate.Forms() {
				takes = append(takes, dberr.Sprintf("%s", dberr.IdentOf(f.Operands()[0])))
			}
			return nil, mismatch(e.At, dberr.Sprintf("the operator - takes %s, and its operand has the type %s", orMsgList(takes), dberr.IdentOf(x.typ)))
		}
		t, err := resultType(form.Result(), []types.Type{x.typ.NonNull()}, nil)
		if err != nil {
			return nil, err
		}
		typ, kernel, where = t, formKernels.Of(form), site{what: dberr.Sprintf("the operator -"), at: e.At, typ: t}
		if x.typ.Nullable() {
			typ, _ = types.NullableOf(t)
		}
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil || v.IsNull() {
			return v, err
		}
		r, f := kernel(v, types.Value{}, where.typ)
		if f != noFault {
			return types.Value{}, where.err(f)
		}
		return r, nil
	}, x), nil
}

// numericKernel returns the kernel of a signature of a function of one
// numeric argument whose value f computes, with the fault of the value.
func numericKernel(f func(v types.Value, t types.Type) (types.Value, fault)) scalarKernel {
	return func(c *call) (*Expr, error) {
		where := site{what: dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), at: c.at, typ: c.typ}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			r, ft := f(vs[0], where.typ)
			if ft != noFault {
				return types.Value{}, where.err(ft)
			}
			return r, nil
		})
	}
}

// abs returns the absolute value of its argument, of the type of the
// argument.

func (scalars) AbsInt64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, fault) {
		x := v.AsInt64()
		if x == math.MinInt64 {
			return types.Value{}, outside
		}
		return types.Int64Value(max(x, -x)), noFault
	})
}

func (scalars) AbsUint64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, fault) { return v, noFault })
}

func (scalars) AbsDecimal(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, fault) {
		return types.DecimalValue(v.AsDecimal().Abs()), noFault
	})
}

func (scalars) AbsFloat64(functions.Signature) scalarKernel {
	return numericKernel(func(v types.Value, _ types.Type) (types.Value, fault) {
		return types.Float64Value(math.Abs(v.AsFloat64())), noFault
	})
}

// round and round_half_even round their argument to the scale that their
// integer literal gives: a DECIMAL to the scale of the type of its result,
// and a FLOAT64 as roundFloat does.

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

// rounding returns the kernel of a function that rounds a DECIMAL with
// round to the scale of the type of its result.
func rounding(round func(d decimal.Decimal, s int) decimal.Decimal) scalarKernel {
	return numericKernel(func(v types.Value, t types.Type) (types.Value, fault) {
		r := round(v.AsDecimal(), t.Scale())
		if !r.FitsIn(decimal.MaxDigits, t.Scale()) {
			return types.Value{}, outside
		}
		return types.DecimalValue(r), noFault
	})
}

// floatRounding returns the kernel of a function that rounds a FLOAT64 to
// the scale of its integer literal, half to even when halfEven is true, and
// otherwise half away from 0.
func floatRounding(halfEven bool) scalarKernel {
	return func(c *call) (*Expr, error) {
		s, err := roundScale(c)
		if err != nil {
			return nil, err
		}
		return numericKernel(func(v types.Value, _ types.Type) (types.Value, fault) {
			return types.Float64Value(roundFloat(v.AsFloat64(), s, halfEven)), noFault
		})(c)
	}
}

// roundScale returns the scale of the call c of round or round_half_even:
// the value of its integer literal, a constant. A scale out of the range 0
// to 38 fails with VALUE_OUT_OF_RANGE.
func roundScale(c *call) (int, error) {
	v, _ := c.args[1].eval(nil, nil)
	if s := v.AsInt64(); s < 0 || s > decimal.MaxDigits {
		return 0, dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the scale of the function %s at the offset %d is out of the range 0 to %d", dberr.IdentOf(c.fn), c.written[1].Pos(), decimal.MaxDigits))
	}
	return int(v.AsInt64()), nil
}

// roundFloat returns x rounded to s digits after the point. It rounds the
// shortest decimal number that gives x back, the text form of FLOAT64, so
// that 2.675 rounds to 2.68 although the binary value of 2.675 is a little
// less. The result is the nearest FLOAT64 to the rounded number. A finite x
// gives a finite result: s is not negative, so a number large enough to
// carry into a new digit has no digits after the point to round.
func roundFloat(x float64, s int, halfEven bool) float64 {
	if x == 0 {
		return 0
	}
	// The digits d1 d2 ... dn of 0.d1d2...dn × 10^point, without a sign.
	text := strconv.FormatFloat(math.Abs(x), 'e', -1, 64)
	mantissa, exp, _ := strings.Cut(text, "e")
	digits := []byte(strings.Replace(mantissa, ".", "", 1))
	e, _ := strconv.Atoi(exp)
	point := e + 1
	keep := point + s
	if keep >= len(digits) {
		return x
	}
	up := false
	switch {
	case keep < 0:
	case digits[keep] > '5':
		up = true
	case digits[keep] == '5':
		rest := strings.TrimRight(string(digits[keep+1:]), "0") != ""
		odd := keep > 0 && (digits[keep-1]-'0')%2 == 1
		up = !halfEven || rest || odd
	}
	digits = digits[:max(keep, 0)]
	if up {
		i := len(digits) - 1
		for ; i >= 0 && digits[i] == '9'; i-- {
			digits[i] = '0'
		}
		if i >= 0 {
			digits[i]++
		} else {
			digits = append([]byte{'1'}, digits...)
			point++
		}
	}
	if len(digits) == 0 {
		return 0
	}
	r, err := strconv.ParseFloat("0."+string(digits)+"e"+strconv.Itoa(point), 64)
	if err != nil {
		panic("bind: the rounded digits of a FLOAT64 are no number: " + err.Error()) // unreachable: finite x with s >= 0 carries at most point <= 17
	}
	return math.Copysign(r, x)
}
