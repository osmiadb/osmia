// Package opkernel holds stateless operator, comparison, string, LIKE, and
// computed-value limit kernels for SQL expression evaluation.
//
// Invariants:
//   - Every kernel is pure over its input values and result type, holding no
//     binder, catalog, scope, or AST state.
//   - FormKernels is an exhaustive table over every generated operators.Form.
package opkernel

import (
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// ComputedMax is the limit of the size of a value that an expression computes,
// in the bytes that account.ValueMemorySize counts for the value.
const ComputedMax = 32 << 20

// CheckComputed returns nil when size, the size of a value that what at the
// offset at of the statement computes, is at most ComputedMax. Otherwise it
// returns SIZE_LIMIT_EXCEEDED with the limit computed_value.
func CheckComputed(size int, what dberr.Msg, at int) error {
	if size <= ComputedMax {
		return nil
	}
	return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("%s at the offset %d computes a value of %d bytes, over the limit of %d bytes of a value that an expression computes", what, at, size, ComputedMax),
		dberr.Field(reasons.MetadataLimit, "computed_value"))
}

// Kernel is the kernel of a form of an operator: it computes the operator from
// the values v and w of its operands, neither of them NULL, as a value of the
// type t of the result. w is the zero Value for an operator with one operand.
type Kernel func(v, w types.Value, t types.Type) (types.Value, Fault)

// opForms holds the kernels of the forms of the operators.
type opForms struct{}

// FormKernels holds the kernel of each form of the operators.
var FormKernels = operators.FormKernels[Kernel](opForms{})

// Fault is a failure of the value of an operation, which the expression
// returns as the error of the operator or the function.
type Fault uint8

const (
	// NoFault reports a successful operation.
	NoFault Fault = iota
	// Outside reports a result that the type of the result does not hold.
	Outside
	// ByZero reports a division or modulo by 0.
	ByZero
	// PartDay reports an INTERVAL that DATE + or - takes and that is not a
	// whole number of days.
	PartDay
)

// Site identifies an operator or function of arithmetic in the text of a
// statement for value errors: what it is, its offset, and its result type.
type Site struct {
	What dberr.Msg
	At   int
	Typ  types.Type
}

// Err returns the error of the fault f at s.
func (s Site) Err(f Fault) error {
	switch f {
	case ByZero:
		return dberr.NewMsg(reasons.DivisionByZero, dberr.Sprintf("%s at the offset %d divides by 0", s.What, s.At))
	case PartDay:
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s at the offset %d takes an INTERVAL that is not a whole number of days; a DATE moves by whole days", s.What, s.At))
	case NoFault, Outside:
	}
	return dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the result of %s at the offset %d is out of the range of %s", s.What, s.At, dberr.IdentOf(s.Typ)))
}

// FormOf returns the form of the operator op that takes operands of the types
// ts. The second result is false when op has no such form, as for an operand
// of a kind that the list of types does not have, such as Nominal.
func FormOf(op operators.Operator, ts ...types.Type) (operators.Form, bool) {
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

func int64Op(f func(x, y int64) (int64, Fault)) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		r, ft := f(v.AsInt64(), w.AsInt64())
		return types.Int64Value(r), ft
	}
}

func uint64Op(f func(x, y uint64) (uint64, Fault)) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		r, ft := f(v.AsUint64(), w.AsUint64())
		return types.Uint64Value(r), ft
	}
}

func float64Op(f func(x, y float64) float64) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		r := f(v.AsFloat64(), w.AsFloat64())
		if math.IsInf(r, 0) || math.IsNaN(r) {
			return types.Value{}, Outside
		}
		return types.Float64Value(r), NoFault
	}
}

func exactDecimal(op func(d, e decimal.Decimal) (decimal.Decimal, bool)) Kernel {
	return func(v, w types.Value, t types.Type) (types.Value, Fault) {
		r, ok := op(v.AsDecimal(), w.AsDecimal())
		if !ok || !r.FitsIn(t.Precision(), t.Scale()) {
			return types.Value{}, Outside
		}
		return types.DecimalValue(r), NoFault
	}
}

func intervalResult(i timeval.Interval, ok bool) (types.Value, Fault) {
	if !ok {
		return types.Value{}, Outside
	}
	return types.IntervalValue(i), NoFault
}

func (opForms) AddInt64Int64(operators.Form) Kernel      { return int64Op(addInt64) }
func (opForms) SubtractInt64Int64(operators.Form) Kernel { return int64Op(subInt64) }
func (opForms) MultiplyInt64Int64(operators.Form) Kernel { return int64Op(mulInt64) }
func (opForms) DivideInt64Int64(operators.Form) Kernel   { return int64Op(divInt64) }
func (opForms) ModuloInt64Int64(operators.Form) Kernel   { return int64Op(modInt64) }

func (opForms) AddUint64Uint64(operators.Form) Kernel      { return uint64Op(addUint64) }
func (opForms) SubtractUint64Uint64(operators.Form) Kernel { return uint64Op(subUint64) }
func (opForms) MultiplyUint64Uint64(operators.Form) Kernel { return uint64Op(mulUint64) }
func (opForms) DivideUint64Uint64(operators.Form) Kernel   { return uint64Op(divUint64) }
func (opForms) ModuloUint64Uint64(operators.Form) Kernel   { return uint64Op(modUint64) }

func (opForms) AddFloat64Float64(operators.Form) Kernel {
	return float64Op(func(x, y float64) float64 { return x + y })
}

func (opForms) SubtractFloat64Float64(operators.Form) Kernel {
	return float64Op(func(x, y float64) float64 { return x - y })
}

func (opForms) MultiplyFloat64Float64(operators.Form) Kernel {
	return float64Op(func(x, y float64) float64 { return x * y })
}

func (opForms) DivideFloat64Float64(operators.Form) Kernel {
	quotient := float64Op(func(x, y float64) float64 { return x / y })
	return func(v, w types.Value, t types.Type) (types.Value, Fault) {
		if w.AsFloat64() == 0 {
			return types.Value{}, ByZero
		}
		return quotient(v, w, t)
	}
}

func (opForms) AddDecimalDecimal(operators.Form) Kernel { return exactDecimal(decimal.Decimal.Add) }

func (opForms) SubtractDecimalDecimal(operators.Form) Kernel {
	return exactDecimal(decimal.Decimal.Sub)
}

func (opForms) MultiplyDecimalDecimal(operators.Form) Kernel {
	return exactDecimal(decimal.Decimal.Mul)
}

func (opForms) DivideDecimalDecimal(operators.Form) Kernel {
	return func(v, w types.Value, t types.Type) (types.Value, Fault) {
		if w.AsDecimal().Sign() == 0 {
			return types.Value{}, ByZero
		}
		q, ok := v.AsDecimal().Div(w.AsDecimal(), t.Scale())
		if !ok {
			return types.Value{}, Outside
		}
		return types.DecimalValue(q), NoFault
	}
}

func (opForms) NegateInt64(operators.Form) Kernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, Fault) {
		if v.AsInt64() == math.MinInt64 {
			return types.Value{}, Outside
		}
		return types.Int64Value(-v.AsInt64()), NoFault
	}
}

func (opForms) NegateDecimal(operators.Form) Kernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, Fault) {
		return types.DecimalValue(v.AsDecimal().Neg()), NoFault
	}
}

func (opForms) NegateFloat64(operators.Form) Kernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, Fault) {
		return types.Float64Value(-v.AsFloat64()), NoFault
	}
}

func moveTimestamp(sign int64) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		i := w.AsInterval()
		if sign < 0 {
			i = i.Neg()
		}
		ts, ok := v.AsTimestamp().Add(i)
		if !ok {
			return types.Value{}, Outside
		}
		return types.TimestampValue(ts), NoFault
	}
}

func moveDate(sign int64) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		days, whole := w.AsInterval().Days()
		if !whole {
			return types.Value{}, PartDay
		}
		d, ok := v.AsDate().AddDays(sign * days)
		if !ok {
			return types.Value{}, Outside
		}
		return types.DateValue(d), NoFault
	}
}

func addInterval(sign int64) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		j := w.AsInterval()
		if sign < 0 {
			j = j.Neg()
		}
		return intervalResult(v.AsInterval().Add(j))
	}
}

func (opForms) AddTimestampInterval(operators.Form) Kernel      { return moveTimestamp(1) }
func (opForms) SubtractTimestampInterval(operators.Form) Kernel { return moveTimestamp(-1) }
func (opForms) AddDateInterval(operators.Form) Kernel           { return moveDate(1) }
func (opForms) SubtractDateInterval(operators.Form) Kernel      { return moveDate(-1) }
func (opForms) AddIntervalInterval(operators.Form) Kernel       { return addInterval(1) }
func (opForms) SubtractIntervalInterval(operators.Form) Kernel  { return addInterval(-1) }

func (opForms) SubtractTimestampTimestamp(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		return types.IntervalValue(v.AsTimestamp().Sub(w.AsTimestamp())), NoFault
	}
}

func (opForms) SubtractDateDate(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		return types.Int64Value(v.AsDate().Sub(w.AsDate())), NoFault
	}
}

func (opForms) MultiplyIntervalInt64(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		return intervalResult(v.AsInterval().Mul(w.AsInt64()))
	}
}

func (opForms) MultiplyInt64Interval(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		return intervalResult(w.AsInterval().Mul(v.AsInt64()))
	}
}

func (opForms) DivideIntervalInt64(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		if w.AsInt64() == 0 {
			return types.Value{}, ByZero
		}
		return types.IntervalValue(v.AsInterval().Div(w.AsInt64())), NoFault
	}
}

func (opForms) DivideIntervalInterval(operators.Form) Kernel {
	return func(v, w types.Value, _ types.Type) (types.Value, Fault) {
		d := w.AsInterval().Micros()
		if d == 0 {
			return types.Value{}, ByZero
		}
		return types.Int64Value(v.AsInterval().Micros() / d), NoFault
	}
}

func (opForms) NegateInterval(operators.Form) Kernel {
	return func(v, _ types.Value, _ types.Type) (types.Value, Fault) {
		return types.IntervalValue(v.AsInterval().Neg()), NoFault
	}
}

// AND, OR, NOT, ||, and LIKE evaluate in their own expression code. Their
// forms have no arithmetic kernel.

func (opForms) AndBoolBool(operators.Form) Kernel        { return nil }
func (opForms) OrBoolBool(operators.Form) Kernel         { return nil }
func (opForms) NotBool(operators.Form) Kernel            { return nil }
func (opForms) ConcatStringString(operators.Form) Kernel { return nil }
func (opForms) ConcatBytesBytes(operators.Form) Kernel   { return nil }
func (opForms) LikeStringString(operators.Form) Kernel   { return nil }

func addInt64(x, y int64) (int64, Fault) {
	r := x + y
	if (x^r)&(y^r) < 0 {
		return 0, Outside
	}
	return r, NoFault
}

func subInt64(x, y int64) (int64, Fault) {
	r := x - y
	if (x^y)&(x^r) < 0 {
		return 0, Outside
	}
	return r, NoFault
}

func mulInt64(x, y int64) (int64, Fault) {
	r := x * y
	if x != 0 && (r/x != y || x == -1 && y == math.MinInt64) {
		return 0, Outside
	}
	return r, NoFault
}

func divInt64(x, y int64) (int64, Fault) {
	switch {
	case y == 0:
		return 0, ByZero
	case x == math.MinInt64 && y == -1:
		return 0, Outside
	}
	return x / y, NoFault
}

func modInt64(x, y int64) (int64, Fault) {
	if y == 0 {
		return 0, ByZero
	}
	return x % y, NoFault
}

func addUint64(x, y uint64) (uint64, Fault) {
	r, carry := bits.Add64(x, y, 0)
	if carry != 0 {
		return 0, Outside
	}
	return r, NoFault
}

func subUint64(x, y uint64) (uint64, Fault) {
	r, borrow := bits.Sub64(x, y, 0)
	if borrow != 0 {
		return 0, Outside
	}
	return r, NoFault
}

func mulUint64(x, y uint64) (uint64, Fault) {
	hi, lo := bits.Mul64(x, y)
	if hi != 0 {
		return 0, Outside
	}
	return lo, NoFault
}

func divUint64(x, y uint64) (uint64, Fault) {
	if y == 0 {
		return 0, ByZero
	}
	return x / y, NoFault
}

func modUint64(x, y uint64) (uint64, Fault) {
	if y == 0 {
		return 0, ByZero
	}
	return x % y, NoFault
}

// RoundFloat returns x rounded to s digits after the point using the shortest
// decimal representation of x. Half rounds to even when halfEven is true, and
// away from zero otherwise.
func RoundFloat(x float64, s int, halfEven bool) float64 {
	if x == 0 {
		return 0
	}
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
		panic("opkernel: the rounded digits of a FLOAT64 are no number: " + err.Error()) // unreachable: finite x with s >= 0 carries at most point <= 17
	}
	return math.Copysign(r, x)
}
