// Package decimal holds the values of DECIMAL: decimal numbers of at most 38
// digits.
//
// A Decimal is a number. It has no scale of its own: 1.5 and 1.50 are the
// same Decimal. The scale of a value is the number of its digits after the
// point, without the zeros at the end. A type DECIMAL(p, s) holds the values
// whose scale is s or less, and whose integer part has p - s digits or
// less. The text of a value has the scale of its type: Format writes as many
// digits after the point as the type has.
//
// A Decimal holds the absolute value of the number times 10^scale, the
// coefficient, in an unsigned 128-bit integer. The coefficient is less than
// 10^38, and does not end with the digit 0 when the scale is more than 0. So
// each number has one Decimal, and two Decimals are equal with == when they
// are the same number.
package decimal

import (
	"cmp"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// MaxDigits is the largest number of digits of a DECIMAL: the largest p of
// DECIMAL(p, s). A value has at most MaxDigits digits, counted from the
// first digit of its integer part, or from the point when its integer part
// is 0, to its last digit after the point that is not 0.
const MaxDigits = 38

// Decimal is a value of DECIMAL. The zero Decimal is 0.
//
// Decimal has no String method, so that a value of the data does not reach
// the text of an error or a log line through fmt.
type Decimal struct {
	coef  uint128
	neg   bool
	scale uint8
}

// Error is a failure to read a text as a DECIMAL. Its message holds no
// value: it has positions, numbers of digits, and limits.
type Error struct {
	reason reasons.Error
	msg    dberr.Msg
}

// Error returns the message.
func (e *Error) Error() string { return e.msg.String() }

// Msg returns the message.
func (e *Error) Msg() dberr.Msg { return e.msg }

// Reason returns the error of the list that the failure is: INVALID_VALUE
// or VALUE_OUT_OF_RANGE.
func (e *Error) Reason() reasons.Error { return e.reason }

// Parse reads the text form of a DECIMAL: decimal digits, with an optional
// point and an optional sign + or - at the start. Digits on one side of the
// point can be absent, as in .5 and 5., but not on both sides. Zeros at the
// start and zeros after the point at the end are allowed, and do not count
// as digits of the value.
//
// Parse fails with INVALID_VALUE when s has another form, such as an
// exponent, a space, or a separator of digits. It fails with
// VALUE_OUT_OF_RANGE when the value has more than MaxDigits digits.
func Parse(s string) (Decimal, error) {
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
	if i < len(s) {
		return Decimal{}, &Error{reasons.InvalidValue, dberr.Sprintf("the text has a byte at the position %d that a DECIMAL does not have; a DECIMAL has digits, an optional point, and an optional sign at the start, and no exponent", i)}
	}
	if intPart == "" && fracPart == "" {
		return Decimal{}, &Error{reasons.InvalidValue, dberr.Sprintf("the text has no digit, and a DECIMAL has at least one digit")}
	}
	intPart = strings.TrimLeft(intPart, "0")
	fracPart = strings.TrimRight(fracPart, "0")
	if n := len(intPart) + len(fracPart); n > MaxDigits {
		return Decimal{}, &Error{reasons.ValueOutOfRange, dberr.Sprintf("the value has %d digits, more than the limit of %d digits of DECIMAL", n, MaxDigits)}
	}
	var c uint128
	for _, part := range []string{intPart, fracPart} {
		for i := range len(part) {
			// The value has at most 38 digits, so c stays less than 10^38.
			c, _ = c.mul64(10)
			c = c.add64(uint64(part[i] - '0'))
		}
	}
	return normal(c, neg, len(fracPart)), nil
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// normal returns the Decimal of the number (-1)^neg * c / 10^scale. c is
// less than 10^38, and scale is from 0 to MaxDigits.
func normal(c uint128, neg bool, scale int) Decimal {
	for scale > 0 {
		q, r := c.divmod64(10)
		if r != 0 {
			break
		}
		c, scale = q, scale-1
	}
	if c.isZero() {
		return Decimal{}
	}
	return Decimal{coef: c, neg: neg, scale: uint8(scale)}
}

// Format returns the text form of d in a DECIMAL with scale digits after
// the point. The text has exactly scale digits after the point, and no point
// when scale is 0. It has at least one digit before the point, a sign - when
// d is less than 0, and no exponent.
//
// Format panics when scale is less than the scale of d, or more than
// MaxDigits: no DECIMAL of that scale holds d.
func (d Decimal) Format(scale int) string {
	if scale < int(d.scale) || scale > MaxDigits {
		// Precondition: callers pass a target DECIMAL scale holding d in [d.scale, MaxDigits].
		panic(fmt.Sprintf("decimal: Format with the scale %d, for a value of the scale %d; the scale is from the scale of the value to %d", scale, d.scale, MaxDigits))
	}
	b := make([]byte, 0, 2*MaxDigits+3)
	if d.neg {
		b = append(b, '-')
	}
	digits := appendDigits(make([]byte, 0, MaxDigits), d.coef)
	// point is the number of digits before the point. It is 0 or less for a
	// value less than 1: such a value has -point zeros after the point.
	point := len(digits) - int(d.scale)
	if point > 0 {
		b = append(b, digits[:point]...)
	} else {
		b = append(b, '0')
	}
	if scale > 0 {
		b = append(b, '.')
		for range -point {
			b = append(b, '0')
		}
		b = append(b, digits[max(point, 0):]...)
		for range scale - int(d.scale) {
			b = append(b, '0')
		}
	}
	return string(b)
}

// Scale returns the number of digits of d after the point, without the
// zeros at the end: 0 for 150.000, and 2 for 1.25.
func (d Decimal) Scale() int { return int(d.scale) }

// IntegerDigits returns the number of digits of the integer part of d: 3
// for 150.25, and 0 for 0.5 and for 0.
func (d Decimal) IntegerDigits() int { return max(numDigits(d.coef)-int(d.scale), 0) }

// FitsIn reports whether DECIMAL(precision, scale) holds d: whether the
// scale of d is scale or less, and its integer part has precision - scale
// digits or less.
func (d Decimal) FitsIn(precision, scale int) bool {
	return int(d.scale) <= scale && d.IntegerDigits() <= precision-scale
}

// Round returns d rounded to scale digits after the point. When d is
// exactly halfway between two such numbers, Round returns the one farther
// from 0: 2.5 becomes 3, and -2.5 becomes -3. Round returns d when its scale
// is scale or less. It panics when scale is less than 0.
func (d Decimal) Round(scale int) Decimal {
	if scale < 0 {
		// Precondition: callers pass a non-negative rounding scale.
		panic(fmt.Sprintf("decimal: Round to the scale %d, less than 0", scale))
	}
	if scale >= int(d.scale) {
		return d
	}
	n := int(d.scale) - scale
	q, r := divPow10(d.coef, n)
	half, _ := pow10[n-1].mul64(5)
	if r.cmp(half) >= 0 {
		// q is less than 10^37, so q+1 has at most 38 digits.
		q = q.add64(1)
	}
	return normal(q, d.neg, scale)
}

// Compare returns -1 when d is less than e, 0 when d equals e, and +1 when
// d is greater than e.
func (d Decimal) Compare(e Decimal) int {
	if c := cmp.Compare(d.Sign(), e.Sign()); c != 0 {
		return c
	}
	c := compareAbs(d, e)
	if d.neg {
		return -c
	}
	return c
}

// compareAbs compares the absolute values of d and e.
func compareAbs(d, e Decimal) int {
	a, b := d.coef, e.coef
	// A product that overflows 128 bits is greater than any coefficient.
	switch {
	case d.scale < e.scale:
		var overflow bool
		if a, overflow = mulPow10(a, int(e.scale-d.scale)); overflow {
			return 1
		}
	case e.scale < d.scale:
		var overflow bool
		if b, overflow = mulPow10(b, int(d.scale-e.scale)); overflow {
			return -1
		}
	}
	return a.cmp(b)
}

// Unscaled returns d times 10^scale as a signed 128-bit integer in two's
// complement: hi has the upper 64 bits, with the sign, and lo the lower 64
// bits. ok is false when the product is not an integer, or does not fit in
// DECIMAL(38, scale): when the scale of d is more than scale, or the integer
// part of d has more than 38 - scale digits.
//
// The integer of a value at a scale is unique, and the order of the
// integers at one scale, compared as signed 128-bit integers, is the order
// of the values.
func (d Decimal) Unscaled(scale int) (hi int64, lo uint64, ok bool) {
	if scale < int(d.scale) || scale > MaxDigits {
		return 0, 0, false
	}
	m, overflow := mulPow10(d.coef, scale-int(d.scale))
	if overflow || m.cmp(pow10[MaxDigits]) >= 0 {
		return 0, 0, false
	}
	if d.neg {
		m = m.negate()
	}
	return int64(m.hi), m.lo, true
}

// FromUnscaled returns the value of the signed 128-bit integer hi, lo
// divided by 10^scale: the inverse of Unscaled. ok is false when scale is
// less than 0 or more than MaxDigits, or the absolute value of the integer
// is 10^38 or more.
func FromUnscaled(hi int64, lo uint64, scale int) (d Decimal, ok bool) {
	if scale < 0 || scale > MaxDigits {
		return Decimal{}, false
	}
	m := uint128{uint64(hi), lo}
	neg := hi < 0
	if neg {
		m = m.negate()
	}
	if m.cmp(pow10[MaxDigits]) >= 0 {
		return Decimal{}, false
	}
	return normal(m, neg, scale), true
}
