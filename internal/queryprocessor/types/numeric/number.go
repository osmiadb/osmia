package numeric

import (
	"errors"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// Number is the exact value of a number written in decimal, such as a
// numeric literal or a number of JSON: 42, -0.5, or 1.5e2. Its methods
// convert it to the numeric types. The zero Number is 0.
//
// Number has no String method, so that a value of the data does not reach
// the text of an error or a log line through fmt.
type Number struct {
	neg bool
	// digits are the digits of the number without the zeros at the start
	// and at the end. They are empty for 0.
	digits string
	// exp is the power of 10 of the last digit: the number is digits times
	// 10^exp.
	exp int64
}

// maxExp bounds the exponent that ParseNumber reads. An exponent beyond it
// counts as maxExp: every number with such an exponent and with a digit
// other than 0 is out of the range of each numeric type, or is nearer to
// 0.0 than to any other FLOAT64. With this bound, the sums of exponents and
// lengths of texts do not overflow 64 bits.
const maxExp = 1e17

// ParseNumber reads a number in decimal: an optional sign + or - at the
// start, digits with an optional point, and an optional exponent: e or E,
// an optional sign, and digits. Digits on one side of the point can be
// absent, as in .5 and 5., but not on both sides. Zeros at the start are
// allowed. It fails with INVALID_VALUE for another form, such as a space, a
// separator of digits, NaN, or a hexadecimal number.
func ParseNumber(s string) (Number, error) {
	i := 0
	neg := false
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		neg = s[i] == '-'
		i++
	}
	start := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	intPart, fracPart := s[start:i], ""
	if i < len(s) && s[i] == '.' {
		i++
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		fracPart = s[start:i]
	}
	if intPart == "" && fracPart == "" {
		return Number{}, notNumber(s, i)
	}
	var exp int64
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		expNeg := false
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			expNeg = s[i] == '-'
			i++
		}
		start = i
		for i < len(s) && isDigit(s[i]) {
			if exp < maxExp {
				exp = exp*10 + int64(s[i]-'0')
			}
			i++
		}
		if start == i {
			return Number{}, notNumber(s, i)
		}
		exp = min(exp, maxExp)
		if expNeg {
			exp = -exp
		}
	}
	if i < len(s) {
		return Number{}, notNumber(s, i)
	}
	digits := strings.TrimLeft(intPart+fracPart, "0")
	trimmed := strings.TrimRight(digits, "0")
	if trimmed == "" {
		return Number{}, nil
	}
	exp += int64(len(digits)-len(trimmed)) - int64(len(fracPart))
	return Number{neg: neg, digits: trimmed, exp: exp}, nil
}

// notNumber returns the error for the text s that is not a number at the
// position i.
func notNumber(s string, i int) error {
	if i == len(s) {
		return invalid(dberr.Sprintf("the text ends at the position %d without a digit; a number has digits, an optional point, an optional exponent, and an optional sign at the start", i))
	}
	return invalid(dberr.Sprintf("the text has a byte at the position %d that a number does not have there; a number has digits, an optional point, an optional exponent, and an optional sign at the start", i))
}

// Digits returns the number of the digits of n before the point, without
// the zeros at the start, and after the point, without the zeros at the
// end. The DECIMAL(p, s) with the fewest digits that holds n has s = scale
// and p = max(integer + scale, 1).
func (n Number) Digits() (integer, scale int64) { return n.integerDigits(), n.scale() }

// integerDigits returns the number of digits of the integer part of n.
func (n Number) integerDigits() int64 {
	if n.digits == "" {
		return 0
	}
	return max(int64(len(n.digits))+n.exp, 0)
}

// scale returns the number of digits of n after the point.
func (n Number) scale() int64 { return max(-n.exp, 0) }

// Int64 returns n as an INT64. It fails with VALUE_OUT_OF_RANGE when n is
// not an integer, or is out of the range of INT64. 1.0 and 1e2 are
// integers.
func (n Number) Int64() (int64, error) {
	abs, err := n.integer("INT64", errInt64Range)
	switch {
	case err != nil:
		return 0, err
	case !n.neg && abs <= math.MaxInt64:
		return int64(abs), nil
	case n.neg && abs <= 1<<63:
		// -abs in two's complement, which is -2^63 for 2^63.
		return int64(-abs), nil
	}
	return 0, errInt64Range
}

// Uint64 returns n as a UINT64. It fails with VALUE_OUT_OF_RANGE when n is
// not an integer, or is out of the range of UINT64.
func (n Number) Uint64() (uint64, error) {
	abs, err := n.integer("UINT64", errUint64Range)
	switch {
	case err != nil:
		return 0, err
	case n.neg:
		// A Number less than 0 has a digit other than 0.
		return 0, errUint64Range
	}
	return abs, nil
}

// integer returns the absolute value of n. It fails with VALUE_OUT_OF_RANGE
// when n is not an integer, or its absolute value does not fit in 64 bits:
// typeName names the type of the result, and rangeErr is the failure for
// a value out of its range.
func (n Number) integer(typeName dberr.ConstMsg, rangeErr *Error) (uint64, error) {
	if n.digits == "" {
		return 0, nil
	}
	if n.exp < 0 {
		return 0, outOfRange(dberr.Sprintf("the value has digits after the point, and %s holds only integers", dberr.Const(typeName)))
	}
	// 2^64 has 20 digits.
	if n.integerDigits() > 20 {
		return 0, rangeErr
	}
	abs, err := strconv.ParseUint(n.digits, 10, 64)
	if err != nil {
		return 0, rangeErr
	}
	for range n.exp {
		hi, lo := bits.Mul64(abs, 10)
		if hi != 0 {
			return 0, rangeErr
		}
		abs = lo
	}
	return abs, nil
}

// Decimal returns n as a value of DECIMAL(precision, scale). It fails with
// VALUE_OUT_OF_RANGE when the type does not hold n: when n has more than
// scale digits after the point, or its integer part has more than
// precision - scale digits. It does not round.
func (n Number) Decimal(precision, scale int) (decimal.Decimal, error) {
	if n.digits == "" {
		return decimal.Decimal{}, nil
	}
	if err := checkFit(n.integerDigits(), n.scale(), precision, scale); err != nil {
		return decimal.Decimal{}, err
	}
	// The type holds n, so the digits of n with the zeros that the
	// exponent adds are no more than precision.
	var b strings.Builder
	if n.neg {
		b.WriteByte('-')
	}
	switch point := int64(len(n.digits)) + n.exp; {
	case n.exp >= 0:
		b.WriteString(n.digits)
		b.WriteString(strings.Repeat("0", int(n.exp)))
	case point > 0:
		b.WriteString(n.digits[:point])
		b.WriteByte('.')
		b.WriteString(n.digits[point:])
	default:
		b.WriteString("0.")
		b.WriteString(strings.Repeat("0", int(-point)))
		b.WriteString(n.digits)
	}
	return decimal.Parse(b.String())
}

// checkFit fails with VALUE_OUT_OF_RANGE when DECIMAL(precision, scale)
// does not hold a value with intDigits digits in its integer part and
// valueScale digits after the point.
func checkFit(intDigits, valueScale int64, precision, scale int) error {
	if valueScale > int64(scale) {
		return outOfRange(dberr.Sprintf("the value has %d digits after the point, more than the %d digits of DECIMAL(%d, %d)", valueScale, scale, precision, scale))
	}
	if intDigits > int64(precision-scale) {
		return outOfRange(dberr.Sprintf("the integer part of the value has %d digits, more than the %d digits that DECIMAL(%d, %d) allows", intDigits, precision-scale, precision, scale))
	}
	return nil
}

// Float64 returns the FLOAT64 nearest to n. When n is halfway between two
// FLOAT64 values, it returns the one whose last bit is 0. A number nearer to
// 0.0 than to any other FLOAT64 becomes 0.0. Float64 fails with
// VALUE_OUT_OF_RANGE when n is beyond the largest FLOAT64.
func (n Number) Float64() (float64, error) {
	if n.digits == "" {
		return 0, nil
	}
	text := n.digits + "e" + strconv.FormatInt(n.exp, 10)
	if n.neg {
		text = "-" + text
	}
	f, err := strconv.ParseFloat(text, 64)
	if math.IsInf(f, 0) {
		return 0, outOfRange(dberr.Sprintf("the value is beyond the largest FLOAT64, about 1.8e+308"))
	}
	if err != nil {
		if f == 0 && errors.Is(err, strconv.ErrRange) {
			return 0, nil
		}
		return 0, errors.New("the decimal number could not be parsed as FLOAT64")
	}
	if f == 0 {
		// ParseFloat returns -0.0 for a negative number nearer to 0.0 than
		// to any other FLOAT64.
		return 0, nil
	}
	return f, nil
}

// ExactFloat64 returns n as a FLOAT64 when a FLOAT64 is exactly n. It fails
// with VALUE_OUT_OF_RANGE when no FLOAT64 is n, such as for 0.1, or for a
// number beyond the largest FLOAT64.
func (n Number) ExactFloat64() (float64, error) {
	f, err := n.Float64()
	if err != nil {
		return 0, err
	}
	if !n.is(f) {
		return 0, outOfRange(dberr.Sprintf("no FLOAT64 is exactly the value; the nearest FLOAT64 differs from it"))
	}
	return f, nil
}

// is reports whether n is the FLOAT64 f.
func (n Number) is(f float64) bool {
	if n.digits == "" {
		return f == 0
	}
	// A FLOAT64 is an integer times 2^-1074, less than 2^1024. In decimal,
	// its last digit is at 10^-1074 or above, and it has at most 767 digits
	// from the first digit that is not 0.
	if n.exp < -1074 || n.exp > 308 || len(n.digits) > 767 {
		return false
	}
	num, _ := new(big.Int).SetString(n.digits, 10)
	if n.neg {
		num.Neg(num)
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(max(n.exp, -n.exp)), nil)
	v := new(big.Rat)
	if n.exp >= 0 {
		v.SetInt(num.Mul(num, pow))
	} else {
		v.SetFrac(num, pow)
	}
	return v.Cmp(new(big.Rat).SetFloat64(f)) == 0
}
