package sqlmodel

import (
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

// arith returns the outcome of the arithmetic operator op on x and y.
func arith(op syntax.BinaryOp, x, y outcome) (outcome, error) {
	t, err := arithType(op, x.t, y.t)
	if err != nil {
		return outcome{}, err
	}
	return strict(t, history.NullValue(), []outcome{x, y}, func(vs []Value) outcome {
		return arithValue(op, vs[0], vs[1], t)
	}), nil
}

// arithType returns the type of the result of op on operands of the types a
// and b, as the rules of the types give it. NULL takes the type of the
// other operand.
func arithType(op syntax.BinaryOp, a, b types.Type) (types.Type, error) {
	ka, kb := a.Kind(), b.Kind()
	numeric := func(k types.Kind) bool {
		return k == types.Int64 || k == types.Uint64 || k == types.Float64 || k == types.Decimal
	}
	switch {
	case ka == 0 && kb == 0:
		return types.Type{}, nil
	case ka == 0 && numeric(kb):
		a, ka = b, kb
	case kb == 0 && numeric(ka):
		b, kb = a, ka
	}
	additive := op == syntax.OpAdd || op == syntax.OpSub
	switch {
	case ka == kb && (ka == types.Int64 || ka == types.Uint64):
		return types.Of(ka), nil
	case ka == kb && ka == types.Float64 && op != syntax.OpMod:
		return types.Of(ka), nil
	case ka == kb && ka == types.Decimal:
		s1, s2 := a.Scale(), b.Scale()
		//exhaustive:ignore
		switch op {
		case syntax.OpAdd, syntax.OpSub:
			return decimalType(max(s1, s2)), nil
		case syntax.OpMul:
			return decimalType(min(s1+s2, MaxDecimalDigits)), nil
		case syntax.OpDiv:
			return decimalType(max(s1, s2, 9)), nil
		}
	case ka == types.Timestamp && kb == types.Interval && additive:
		return a.NonNull(), nil
	case ka == types.Timestamp && kb == types.Timestamp && op == syntax.OpSub:
		return types.Of(types.Interval), nil
	case ka == types.Date && kb == types.Interval && additive:
		return types.Of(types.Date), nil
	case ka == types.Date && kb == types.Date && op == syntax.OpSub:
		return int64Type, nil
	case ka == types.Interval && kb == types.Interval && additive:
		return types.Of(types.Interval), nil
	case ka == types.Interval && kb == types.Int64 && (op == syntax.OpMul || op == syntax.OpDiv):
		return types.Of(types.Interval), nil
	}
	return types.Type{}, NotRunForm("the operator %d on %s and %s", op, a, b)
}

// arithValue returns the outcome of op on a and b, which are not NULL, with
// the result type t.
func arithValue(op syntax.BinaryOp, a, b Value, t types.Type) outcome {
	switch {
	case a.Int64 != nil && b.Int64 != nil, a.Uint64 != nil && b.Uint64 != nil:
		x, y := intOf(a), intOf(b)
		if (op == syntax.OpDiv || op == syntax.OpMod) && y.Sign() == 0 {
			return fail(t, FailZero)
		}
		r := new(big.Int)
		//exhaustive:ignore
		switch op {
		case syntax.OpAdd:
			r.Add(x, y)
		case syntax.OpSub:
			r.Sub(x, y)
		case syntax.OpMul:
			r.Mul(x, y)
		case syntax.OpDiv:
			r.Quo(x, y)
		case syntax.OpMod:
			r.Rem(x, y)
		}
		v, ok := intValue(new(big.Rat).SetInt(r), t.Kind())
		if !ok {
			return fail(t, FailRange)
		}
		return give(v, t)
	case a.Float64 != nil:
		x, y := *a.Float64, *b.Float64
		var r float64
		//exhaustive:ignore
		switch op {
		case syntax.OpAdd:
			r = x + y
		case syntax.OpSub:
			r = x - y
		case syntax.OpMul:
			r = x * y
		case syntax.OpDiv:
			if y == 0 {
				return fail(t, FailZero)
			}
			r = x / y
		}
		return floatOutcome(r, t)
	case a.Decimal != nil:
		x, y := ratOf(*a.Decimal), ratOf(*b.Decimal)
		r := new(big.Rat)
		//exhaustive:ignore
		switch op {
		case syntax.OpAdd:
			r.Add(x, y)
		case syntax.OpSub:
			r.Sub(x, y)
		case syntax.OpMul:
			r.Mul(x, y)
		case syntax.OpDiv:
			if y.Sign() == 0 {
				return fail(t, FailZero)
			}
			r = roundRat(r.Quo(x, y), t.Scale(), false)
		}
		v, ok := decimalValue(r, t.Scale())
		if !ok {
			return fail(t, FailRange)
		}
		return give(v, t)
	case a.Timestamp != nil && b.Interval != nil:
		iv := intervalMicros(b)
		if op == syntax.OpSub {
			iv = -iv
		}
		return timestampOutcome(timestampMicros(a)+iv, t)
	case a.Timestamp != nil:
		return give(intervalOfMicros(timestampMicros(a)-timestampMicros(b)), t)
	case a.Date != nil && b.Interval != nil:
		iv := intervalMicros(b)
		if iv%MicrosPerDay != 0 {
			return fail(t, FailInvalid)
		}
		if op == syntax.OpSub {
			iv = -iv
		}
		days := dateDays(a) + iv/MicrosPerDay
		d, ok := timeval.DateFromDays(days)
		if !ok || days < minDateDay || days > maxDateDay {
			return fail(t, FailRange)
		}
		return give(DateValue(d), t)
	case a.Date != nil:
		return give(history.Int64Value(dateDays(a)-dateDays(b)), t)
	case a.Interval != nil && b.Interval != nil:
		x, y := intervalMicros(a), intervalMicros(b)
		if op == syntax.OpSub {
			y = -y
		}
		return intervalOutcome(new(big.Int).Add(big.NewInt(x), big.NewInt(y)), t)
	case a.Interval != nil:
		x, n := big.NewInt(intervalMicros(a)), big.NewInt(*b.Int64)
		if op == syntax.OpDiv {
			if n.Sign() == 0 {
				return fail(t, FailZero)
			}
			return intervalOutcome(new(big.Int).Quo(x, n), t)
		}
		return intervalOutcome(new(big.Int).Mul(x, n), t)
	}
	panic("harness: an arithmetic of the operands of no rule, which arithType refuses")
}

// floatOutcome returns the FLOAT64 f, which fails when it is NaN or an
// infinity, with -0 as 0.
func floatOutcome(f float64, t types.Type) outcome {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fail(t, FailRange)
	}
	return give(history.Float64Value(f+0), t)
}

// negate returns the outcome of the unary '-' on x, which keeps the type of
// x.
func negate(x outcome) (outcome, error) {
	//exhaustive:ignore
	switch x.t.Kind() {
	case 0, types.Int64, types.Float64, types.Decimal:
	default:
		return outcome{}, NotRunForm("the unary - of %s", x.t)
	}
	return strict(x.t, history.NullValue(), []outcome{x}, func(vs []Value) outcome {
		v := vs[0]
		switch {
		case v.Int64 != nil:
			if *v.Int64 == math.MinInt64 {
				return fail(x.t, FailRange)
			}
			return give(history.Int64Value(-*v.Int64), x.t)
		case v.Float64 != nil:
			return floatOutcome(-*v.Float64, x.t)
		}
		r, ok := decimalValue(new(big.Rat).Neg(ratOf(*v.Decimal)), x.t.Scale())
		if !ok {
			return fail(x.t, FailRange)
		}
		return give(r, x.t)
	}), nil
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
	iv, err := timeval.ParseInterval(*v.Interval)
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
