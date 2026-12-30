package sqlmodel

import (
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The arithmetic of the model, from the rules of the types: integers and
// DECIMAL compute with math/big, and fail outside the range of their types;
// FLOAT64 fails on NaN and infinities; a division by 0 fails; DECIMAL gives
// the result types of its operators, and rounds a quotient half away from 0;
// TIMESTAMP, DATE, and INTERVAL compute in microseconds and days.

// The ranges of the integers, of INTERVAL in microseconds, and of TIMESTAMP
// in microseconds of the Unix time.
var (
	minInt64Big  = big.NewInt(math.MinInt64)
	maxInt64Big  = big.NewInt(math.MaxInt64)
	maxUint64Big = new(big.Int).SetUint64(math.MaxUint64)
)

// MaxIntervalMicros is the most microseconds of an INTERVAL, and
// MicrosPerDay the microseconds of a day.
const (
	MaxIntervalMicros = 315_576_000_000 * MicrosPerSecond
	MicrosPerDay      = 86_400 * MicrosPerSecond
)

var (
	minTimestampMicros = minTimestamp.UnixMicro()
	maxTimestampMicros = maxTimestamp.UnixMicro()
)

// intValue returns the integer r as a value of the kind k, INT64 or UINT64.
// ok is false when r is not an integer of the range of k.
func intValue(r *big.Rat, k types.Kind) (Value, bool) {
	if !r.IsInt() {
		return Value{}, false
	}
	n := r.Num()
	if k == types.Uint64 {
		if n.Sign() < 0 || n.Cmp(maxUint64Big) > 0 {
			return Value{}, false
		}
		return history.Uint64Value(n.Uint64()), true
	}
	if n.Cmp(minInt64Big) < 0 || n.Cmp(maxInt64Big) > 0 {
		return Value{}, false
	}
	return history.Int64Value(n.Int64()), true
}

// intOf returns the integer of v, an INT64 or a UINT64.
func intOf(v Value) *big.Int {
	if v.Int64 != nil {
		return big.NewInt(*v.Int64)
	}
	return new(big.Int).SetUint64(*v.Uint64)
}

// ratOf returns the number of the text of a DECIMAL value.
func ratOf(text string) *big.Rat {
	r, ok := new(big.Rat).SetString(strings.TrimPrefix(text, "+"))
	if !ok {
		panic("harness: the DECIMAL text " + text + " does not parse")
	}
	return r
}

// pow10 returns 10 to the power n.
func pow10(n int) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

// decimalValue returns r as a value of DECIMAL(38, s), with s digits after
// the point. ok is false when r has more digits after the point, or more
// than 38 - s before it.
func decimalValue(r *big.Rat, s int) (Value, bool) {
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(pow10(s)))
	if !scaled.IsInt() {
		return Value{}, false
	}
	n := scaled.Num()
	if new(big.Int).Abs(n).Cmp(pow10(MaxDecimalDigits)) >= 0 {
		return Value{}, false
	}
	digits := new(big.Int).Abs(n).String()
	if len(digits) <= s {
		digits = strings.Repeat("0", s-len(digits)+1) + digits
	}
	text := digits
	if s > 0 {
		text = digits[:len(digits)-s] + "." + digits[len(digits)-s:]
	}
	if n.Sign() < 0 {
		text = "-" + text
	}
	return history.DecimalValue(text), true
}

// roundRat returns r rounded to s digits after the point: half away from 0,
// or half to even with halfEven.
func roundRat(r *big.Rat, s int, halfEven bool) *big.Rat {
	scale := new(big.Rat).SetInt(pow10(s))
	scaled := new(big.Rat).Mul(r, scale)
	abs := new(big.Rat).Abs(scaled)
	q, m := new(big.Int).QuoRem(abs.Num(), abs.Denom(), new(big.Int))
	// twice the remainder against the divisor: below, at, or past one half.
	half := new(big.Int).Mul(m, big.NewInt(2)).Cmp(abs.Denom())
	if half > 0 || half == 0 && (!halfEven || q.Bit(0) == 1) {
		q.Add(q, big.NewInt(1))
	}
	if scaled.Sign() < 0 {
		q.Neg(q)
	}
	return new(big.Rat).SetFrac(q, pow10(s))
}

// arith returns the outcome of the operator op of arithmetic on x and y.
// NULL takes the type of the other operand when that is a number.
func arith(op operators.Operator, x, y outcome) (outcome, error) {
	a, b := x.t, y.t
	switch ka, kb := a.Kind(), b.Kind(); {
	case ka == 0 && kb == 0:
		return strict(types.Type{}, history.NullValue(), []outcome{x, y}, nullOperands), nil
	case ka == 0 && kb.IsNumeric():
		a = b
	case kb == 0 && ka.IsNumeric():
		b = a
	}
	return applyForm(op, []outcome{x, y}, []types.Type{a, b})
}

// negate returns the outcome of the unary '-' on x, which keeps the type of
// x.
func negate(x outcome) (outcome, error) {
	if x.t.Kind() == 0 {
		return strict(x.t, history.NullValue(), []outcome{x}, nullOperands), nil
	}
	return applyForm(operators.Negate, []outcome{x}, []types.Type{x.t})
}

// applyForm returns the outcome of the form of op on the operands args of
// the types ts, with the kernel of the model of the form. It returns
// errNotRun when op has no form for the types, and when the model has no
// kernel of the form.
func applyForm(op operators.Operator, args []outcome, ts []types.Type) (outcome, error) {
	sts := make([]sqltypes.Type, len(ts))
	for i, t := range ts {
		st, ok := t.Kind().SQLType()
		if !ok {
			return outcome{}, NotRunForm("the operator %s on %v", op.Name(), ts)
		}
		sts[i] = st
	}
	f, ok := op.Form(sts...)
	if !ok {
		return outcome{}, NotRunForm("the operator %s on %v", op.Name(), ts)
	}
	k, ok := formKernels.Of(f).Get()
	if !ok {
		return outcome{}, NotRunForm("the operator %s on %v, which the model does not run", op.Name(), ts)
	}
	t := k.result(ts)
	return strict(t, history.NullValue(), args, func(vs []Value) outcome { return k.value(vs, t) }), nil
}

// nullOperands is the value of an operator whose operands are all of no
// type: strict calls it never, since such an operand is NULL.
func nullOperands([]Value) outcome {
	panic("harness: an operator on values of no type that are not NULL")
}

// formKernel is the model of one form of an operator: the type of its
// result from the types of its operands, and its value of the type t from
// the values of its operands, which are not NULL.
type formKernel struct {
	result func(ts []types.Type) types.Type
	value  func(vs []Value, t types.Type) outcome
}

// formKernels holds the kernel of each form of the operators that the model
// runs with applyForm. A form without one is not run.
var formKernels = operators.FormKernels[opt.Val[formKernel]](modelForms{})

// modelForms gives the kernels of formKernels. The model evaluates AND, OR,
// NOT, '||', and LIKE apart from applyForm, so their forms have no kernel
// here. The load does not write INT64 * INTERVAL, INTERVAL / INTERVAL, and
// the unary - of an INTERVAL, so their forms have no kernel either.
type modelForms struct{}

func (modelForms) AddInt64Int64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Add, false)
}

func (modelForms) AddUint64Uint64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Add, false)
}

func (modelForms) AddDecimalDecimal(operators.Form) opt.Val[formKernel] {
	return decimalKernel(func(s1, s2 int) int { return max(s1, s2) }, ratOp((*big.Rat).Add), false)
}

func (modelForms) AddFloat64Float64(operators.Form) opt.Val[formKernel] {
	return floatKernel(func(x, y float64) float64 { return x + y }, false)
}

func (modelForms) SubtractInt64Int64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Sub, false)
}

func (modelForms) SubtractUint64Uint64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Sub, false)
}

func (modelForms) SubtractDecimalDecimal(operators.Form) opt.Val[formKernel] {
	return decimalKernel(func(s1, s2 int) int { return max(s1, s2) }, ratOp((*big.Rat).Sub), false)
}

func (modelForms) SubtractFloat64Float64(operators.Form) opt.Val[formKernel] {
	return floatKernel(func(x, y float64) float64 { return x - y }, false)
}

func (modelForms) MultiplyInt64Int64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Mul, false)
}

func (modelForms) MultiplyUint64Uint64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Mul, false)
}

func (modelForms) MultiplyDecimalDecimal(operators.Form) opt.Val[formKernel] {
	return decimalKernel(func(s1, s2 int) int { return min(s1+s2, MaxDecimalDigits) }, ratOp((*big.Rat).Mul), false)
}

func (modelForms) MultiplyFloat64Float64(operators.Form) opt.Val[formKernel] {
	return floatKernel(func(x, y float64) float64 { return x * y }, false)
}

func (modelForms) DivideInt64Int64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Quo, true)
}

func (modelForms) DivideUint64Uint64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Quo, true)
}

func (modelForms) DivideDecimalDecimal(operators.Form) opt.Val[formKernel] {
	return decimalKernel(func(s1, s2 int) int { return max(s1, s2, 9) }, func(x, y *big.Rat, s int) *big.Rat {
		return roundRat(new(big.Rat).Quo(x, y), s, false)
	}, true)
}

func (modelForms) DivideFloat64Float64(operators.Form) opt.Val[formKernel] {
	return floatKernel(func(x, y float64) float64 { return x / y }, true)
}

func (modelForms) NegateInt64(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: firstType, value: func(vs []Value, t types.Type) outcome {
		if *vs[0].Int64 == math.MinInt64 {
			return fail(t, FailRange)
		}
		return give(history.Int64Value(-*vs[0].Int64), t)
	}})
}

func (modelForms) NegateDecimal(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: firstType, value: func(vs []Value, t types.Type) outcome {
		r, ok := decimalValue(new(big.Rat).Neg(ratOf(*vs[0].Decimal)), t.Scale())
		if !ok {
			return fail(t, FailRange)
		}
		return give(r, t)
	}})
}

func (modelForms) NegateFloat64(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: firstType, value: func(vs []Value, t types.Type) outcome {
		return floatOutcome(-*vs[0].Float64, t)
	}})
}

func (modelForms) ModuloInt64Int64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Rem, true)
}

func (modelForms) ModuloUint64Uint64(operators.Form) opt.Val[formKernel] {
	return intKernel((*big.Int).Rem, true)
}

func (modelForms) AddTimestampInterval(operators.Form) opt.Val[formKernel] {
	return timestampIntervalKernel(1)
}

func (modelForms) SubtractTimestampInterval(operators.Form) opt.Val[formKernel] {
	return timestampIntervalKernel(-1)
}

func (modelForms) SubtractTimestampTimestamp(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: ofKind(types.Interval), value: func(vs []Value, t types.Type) outcome {
		return give(intervalOfMicros(timestampMicros(vs[0])-timestampMicros(vs[1])), t)
	}})
}

func (modelForms) AddDateInterval(operators.Form) opt.Val[formKernel] {
	return dateIntervalKernel(1)
}

func (modelForms) SubtractDateInterval(operators.Form) opt.Val[formKernel] {
	return dateIntervalKernel(-1)
}

func (modelForms) SubtractDateDate(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: ofKind(types.Int64), value: func(vs []Value, t types.Type) outcome {
		return give(history.Int64Value(dateDays(vs[0])-dateDays(vs[1])), t)
	}})
}

func (modelForms) AddIntervalInterval(operators.Form) opt.Val[formKernel] {
	return intervalIntervalKernel(1)
}

func (modelForms) SubtractIntervalInterval(operators.Form) opt.Val[formKernel] {
	return intervalIntervalKernel(-1)
}

func (modelForms) MultiplyIntervalInt64(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: ofKind(types.Interval), value: func(vs []Value, t types.Type) outcome {
		x, n := big.NewInt(intervalMicros(vs[0])), big.NewInt(*vs[1].Int64)
		return intervalOutcome(new(big.Int).Mul(x, n), t)
	}})
}

func (modelForms) MultiplyInt64Interval(operators.Form) opt.Val[formKernel] {
	return opt.None[formKernel]()
}

func (modelForms) DivideIntervalInt64(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: ofKind(types.Interval), value: func(vs []Value, t types.Type) outcome {
		x, n := big.NewInt(intervalMicros(vs[0])), big.NewInt(*vs[1].Int64)
		if n.Sign() == 0 {
			return fail(t, FailZero)
		}
		return intervalOutcome(new(big.Int).Quo(x, n), t)
	}})
}

func (modelForms) DivideIntervalInterval(operators.Form) opt.Val[formKernel] {
	return opt.None[formKernel]()
}

func (modelForms) NegateInterval(operators.Form) opt.Val[formKernel] {
	return opt.Some(formKernel{result: ofKind(types.Interval), value: func(vs []Value, t types.Type) outcome {
		return intervalOutcome(new(big.Int).Neg(big.NewInt(intervalMicros(vs[0]))), t)
	}})
}

func (modelForms) AndBoolBool(operators.Form) opt.Val[formKernel] { return opt.None[formKernel]() }

func (modelForms) OrBoolBool(operators.Form) opt.Val[formKernel] { return opt.None[formKernel]() }

func (modelForms) NotBool(operators.Form) opt.Val[formKernel] { return opt.None[formKernel]() }

func (modelForms) ConcatStringString(operators.Form) opt.Val[formKernel] {
	return opt.None[formKernel]()
}

func (modelForms) ConcatBytesBytes(operators.Form) opt.Val[formKernel] {
	return opt.None[formKernel]()
}

func (modelForms) LikeStringString(operators.Form) opt.Val[formKernel] {
	return opt.None[formKernel]()
}

// firstType is the result type of a form that keeps the type of its first
// operand.
func firstType(ts []types.Type) types.Type { return ts[0] }

// ofKind returns the result type of a form whose result has the kind k.
func ofKind(k types.Kind) func([]types.Type) types.Type {
	return func([]types.Type) types.Type { return types.Of(k) }
}

// intKernel returns the kernel of a form of two INT64 or two UINT64 values,
// which computes op on them with math/big. When divides is true, a right
// operand of 0 fails.
func intKernel(op func(r, x, y *big.Int) *big.Int, divides bool) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: func(ts []types.Type) types.Type { return types.Of(ts[0].Kind()) },
		value: func(vs []Value, t types.Type) outcome {
			x, y := intOf(vs[0]), intOf(vs[1])
			if divides && y.Sign() == 0 {
				return fail(t, FailZero)
			}
			v, ok := intValue(new(big.Rat).SetInt(op(new(big.Int), x, y)), t.Kind())
			if !ok {
				return fail(t, FailRange)
			}
			return give(v, t)
		},
	})
}

// floatKernel returns the kernel of a form of two FLOAT64 values. When
// divides is true, a right operand of 0 fails.
func floatKernel(op func(x, y float64) float64, divides bool) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: ofKind(types.Float64),
		value: func(vs []Value, t types.Type) outcome {
			x, y := *vs[0].Float64, *vs[1].Float64
			if divides && y == 0 {
				return fail(t, FailZero)
			}
			return floatOutcome(op(x, y), t)
		},
	})
}

// ratOp returns op of big.Rat as an operator of decimalKernel, which does
// not round.
func ratOp(op func(r, x, y *big.Rat) *big.Rat) func(x, y *big.Rat, s int) *big.Rat {
	return func(x, y *big.Rat, _ int) *big.Rat { return op(new(big.Rat), x, y) }
}

// decimalKernel returns the kernel of a form of two DECIMAL values: scale
// gives the scale of the result from the scales of the operands, and op
// computes the result to the scale s. When divides is true, a right
// operand of 0 fails.
func decimalKernel(scale func(s1, s2 int) int, op func(x, y *big.Rat, s int) *big.Rat, divides bool) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: func(ts []types.Type) types.Type { return decimalType(scale(ts[0].Scale(), ts[1].Scale())) },
		value: func(vs []Value, t types.Type) outcome {
			x, y := ratOf(*vs[0].Decimal), ratOf(*vs[1].Decimal)
			if divides && y.Sign() == 0 {
				return fail(t, FailZero)
			}
			v, ok := decimalValue(op(x, y, t.Scale()), t.Scale())
			if !ok {
				return fail(t, FailRange)
			}
			return give(v, t)
		},
	})
}

// timestampIntervalKernel returns the kernel of TIMESTAMP + INTERVAL for the
// sign 1, and of TIMESTAMP - INTERVAL for the sign -1.
func timestampIntervalKernel(sign int64) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: func(ts []types.Type) types.Type { return ts[0].NonNull() },
		value: func(vs []Value, t types.Type) outcome {
			return timestampOutcome(timestampMicros(vs[0])+sign*intervalMicros(vs[1]), t)
		},
	})
}

// dateIntervalKernel returns the kernel of DATE + INTERVAL for the sign 1,
// and of DATE - INTERVAL for the sign -1. An INTERVAL that is not a whole
// number of days fails.
func dateIntervalKernel(sign int64) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: ofKind(types.Date),
		value: func(vs []Value, t types.Type) outcome {
			iv := intervalMicros(vs[1])
			if iv%MicrosPerDay != 0 {
				return fail(t, FailInvalid)
			}
			days := dateDays(vs[0]) + sign*iv/MicrosPerDay
			d, ok := timeval.DateFromDays(days)
			if !ok || days < minDateDay || days > maxDateDay {
				return fail(t, FailRange)
			}
			return give(DateValue(d), t)
		},
	})
}

// intervalIntervalKernel returns the kernel of INTERVAL + INTERVAL for the
// sign 1, and of INTERVAL - INTERVAL for the sign -1.
func intervalIntervalKernel(sign int64) opt.Val[formKernel] {
	return opt.Some(formKernel{
		result: ofKind(types.Interval),
		value: func(vs []Value, t types.Type) outcome {
			x, y := intervalMicros(vs[0]), sign*intervalMicros(vs[1])
			return intervalOutcome(new(big.Int).Add(big.NewInt(x), big.NewInt(y)), t)
		},
	})
}

// floatOutcome returns the FLOAT64 f, which fails when it is NaN or an
// infinity, with -0 as 0.
func floatOutcome(f float64, t types.Type) outcome {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fail(t, FailRange)
	}
	return give(history.Float64Value(f+0), t)
}

// timestampMicros returns the microseconds of the Unix time of the
// TIMESTAMP v.
func timestampMicros(v Value) int64 {
	t, err := history.ParseTimestamp(*v.Timestamp)
	if err != nil {
		panic("harness: " + err.Error())
	}
	return t.UnixMicro()
}

// timestampOfMicros returns the TIMESTAMP of micros microseconds of the
// Unix time.
func timestampOfMicros(micros int64) Value {
	t := time.UnixMicro(micros).UTC()
	return history.TimestampValue(t.Unix(), int32(t.Nanosecond()))
}

// timestampOutcome returns the TIMESTAMP of micros microseconds, which fails
// outside the range of TIMESTAMP.
func timestampOutcome(micros int64, t types.Type) outcome {
	if micros < minTimestampMicros || micros > maxTimestampMicros {
		return fail(t, FailRange)
	}
	return give(timestampOfMicros(micros), t)
}

// intervalMicros returns the microseconds of the INTERVAL v.
func intervalMicros(v Value) int64 {
	iv, err := timeval.ParseUnitInterval(*v.Interval)
	if err != nil {
		panic("harness: " + err.Error())
	}
	return iv.Micros()
}

// intervalOfMicros returns the INTERVAL of micros microseconds, which are in
// the range of INTERVAL.
func intervalOfMicros(micros int64) Value {
	iv, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		panic("harness: an INTERVAL outside the range of INTERVAL")
	}
	return IntervalValue(iv)
}

// intervalOutcome returns the INTERVAL of micros microseconds, which fails
// outside the range of INTERVAL.
func intervalOutcome(micros *big.Int, t types.Type) outcome {
	if micros.CmpAbs(big.NewInt(MaxIntervalMicros)) > 0 {
		return fail(t, FailRange)
	}
	return give(intervalOfMicros(micros.Int64()), t)
}

// dateDays returns the days of the DATE v from the Unix epoch.
func dateDays(v Value) int64 {
	d, err := timeval.ParseDate(*v.Date)
	if err != nil {
		panic("harness: " + err.Error())
	}
	return int64(d.Days())
}
