package numeric

import (
	"bytes"
	"math"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
)

// FormatBool returns the text form of a BOOL: true or false.
func FormatBool(b bool) string { return strconv.FormatBool(b) }

// ParseBool reads the text form of a BOOL: true or false, with each letter
// in either case. It fails with INVALID_VALUE for any other text.
func ParseBool(s string) (bool, error) {
	switch {
	case equalFoldASCII(s, "true"):
		return true, nil
	case equalFoldASCII(s, "false"):
		return false, nil
	}
	return false, invalid(dberr.Sprintf("the text is not true or false, the text forms of BOOL"))
}

// equalFoldASCII reports whether s is the word lower, of lowercase ASCII
// letters, with each letter of s in either case. Unlike strings.EqualFold,
// it does not take a letter outside ASCII, such as ſ for s, as a letter of
// lower.
func equalFoldASCII(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := range len(s) {
		// The bit 0x20 makes an uppercase ASCII letter lowercase, and makes
		// no other byte a lowercase letter.
		if s[i]|0x20 != lower[i] {
			return false
		}
	}
	return true
}

// FormatInt64 returns the text form of an INT64: decimal digits without
// zeros at the start, and a sign - for a negative integer.
func FormatInt64(i int64) string { return strconv.FormatInt(i, 10) }

// FormatUint64 returns the text form of a UINT64: decimal digits without
// zeros at the start.
func FormatUint64(u uint64) string { return strconv.FormatUint(u, 10) }

// ParseInt64 reads the text form of an INT64: decimal digits, with an
// optional sign + or - at the start. Zeros at the start are allowed. It
// fails with INVALID_VALUE for another form, and with VALUE_OUT_OF_RANGE for
// an integer out of the range of INT64.
func ParseInt64(s string) (int64, error) {
	neg, abs, err := parseInteger(s, "INT64", errInt64Range)
	switch {
	case err != nil:
		return 0, err
	case !neg && abs <= math.MaxInt64:
		return int64(abs), nil
	case neg && abs <= 1<<63:
		// -abs in two's complement, which is -2^63 for 2^63.
		return int64(-abs), nil
	}
	return 0, errInt64Range
}

// ParseUint64 reads the text form of a UINT64: decimal digits, with an
// optional sign + or - at the start. Zeros at the start are allowed, and -0
// is 0. It fails with INVALID_VALUE for another form, and with
// VALUE_OUT_OF_RANGE for an integer out of the range of UINT64.
func ParseUint64(s string) (uint64, error) {
	neg, abs, err := parseInteger(s, "UINT64", errUint64Range)
	switch {
	case err != nil:
		return 0, err
	case neg && abs != 0:
		return 0, errUint64Range
	}
	return abs, nil
}

// parseInteger reads decimal digits with an optional sign at the start: the
// text form of the type typeName. It returns the sign and the absolute
// value. It fails with rangeErr when the absolute value does not fit in 64
// bits.
func parseInteger(s string, typeName dberr.ConstMsg, rangeErr *Error) (neg bool, abs uint64, err error) {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		neg = s[i] == '-'
		i++
	}
	if i == len(s) {
		return false, 0, invalid(dberr.Sprintf("the text has no digit, and the text form of %s has at least one digit", dberr.Const(typeName)))
	}
	for j := i; j < len(s); j++ {
		if !isDigit(s[j]) {
			return false, 0, invalid(dberr.Sprintf("the text has a byte at the position %d that the text form of %s does not have; it has digits and an optional sign at the start", j, dberr.Const(typeName)))
		}
	}
	// The text is digits, so ParseUint fails only for a value of more than
	// 64 bits.
	if abs, err = strconv.ParseUint(s[i:], 10, 64); err != nil {
		return false, 0, rangeErr
	}
	return neg, abs, nil
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// Float64 returns f as a value of FLOAT64: 0.0 for -0.0, and f for any other
// number. It fails with VALUE_OUT_OF_RANGE when f is NaN or infinite, which
// FLOAT64 does not hold.
func Float64(f float64) (float64, error) {
	switch {
	case math.IsNaN(f):
		return 0, outOfRange(dberr.Sprintf("the value is NaN, and FLOAT64 holds no NaN"))
	case math.IsInf(f, 0):
		return 0, outOfRange(dberr.Sprintf("the value is infinite, and FLOAT64 holds no infinity"))
	case f == 0:
		return 0, nil
	}
	return f, nil
}

// ParseFloat64 reads the text form of a FLOAT64: a number in decimal, as
// ParseNumber reads it, such as 1.5, -2, 1e-7, or .5E+3. It returns the
// FLOAT64 nearest to the number, as Number.Float64 does. It fails with
// INVALID_VALUE for another form, such as NaN, Infinity, or a hexadecimal
// number, and with VALUE_OUT_OF_RANGE for a number beyond the largest
// FLOAT64.
func ParseFloat64(s string) (float64, error) {
	n, err := ParseNumber(s)
	if err != nil {
		return 0, err
	}
	return n.Float64()
}

// FormatFloat64 returns the text form of a FLOAT64: the shortest decimal
// number that reads back as f, written as ECMAScript writes a number, which
// is also the way of RFC 8785. A number from 1e-6 up to, but not including,
// 1e21 has no exponent, such as 150, 0.000001, or 123456789012345680000.
// Another number has an exponent with a sign, such as 1e+21 or 1.5e-7. The
// text of 0.0 and -0.0 is 0.
//
// FormatFloat64 panics when f is NaN or infinite, which FLOAT64 does not
// hold.
func FormatFloat64(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		// Precondition: callers pass finite FLOAT64 values (rejected at construction).
		panic("numeric: FormatFloat64 of NaN or an infinity, which FLOAT64 does not hold")
	}
	if f == 0 {
		return "0"
	}
	var buf, digits [32]byte
	// The shortest digits, in the form d.ddde±x.
	e := strconv.AppendFloat(buf[:0], f, 'e', -1, 64)
	b := make([]byte, 0, 32)
	if e[0] == '-' {
		b = append(b, '-')
		e = e[1:]
	}
	mark := bytes.IndexByte(e, 'e')
	d := append(digits[:0], e[0])
	if mark > 1 {
		d = append(d, e[2:mark]...)
	}
	x, err := strconv.Atoi(string(e[mark+1:]))
	if err != nil {
		// Invariant: strconv.AppendFloat(..., 'e', -1, 64) on a finite float64
		// always emits a signed decimal integer exponent that fits in int.
		panic("numeric: strconv.AppendFloat wrote an exponent that strconv.Atoi does not read")
	}
	// The number is 0.d times 10^n, and has k digits.
	n, k := x+1, len(d)
	switch {
	case k <= n && n <= 21:
		b = append(b, d...)
		b = append(b, "000000000000000000000"[:n-k]...)
	case 0 < n && n <= 21:
		b = append(b, d[:n]...)
		b = append(b, '.')
		b = append(b, d[n:]...)
	case -6 < n && n <= 0:
		b = append(b, "0.000000"[:2-n]...)
		b = append(b, d...)
	default:
		b = append(b, d[0])
		if k > 1 {
			b = append(b, '.')
			b = append(b, d[1:]...)
		}
		b = append(b, 'e')
		if n-1 >= 0 {
			b = append(b, '+')
		}
		b = strconv.AppendInt(b, int64(n-1), 10)
	}
	return string(b)
}
