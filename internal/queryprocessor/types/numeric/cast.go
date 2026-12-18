package numeric

import (
	"math"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// Int64ToUint64 converts an INT64 to UINT64. It fails with
// VALUE_OUT_OF_RANGE when i is less than 0.
func Int64ToUint64(i int64) (uint64, error) {
	if i < 0 {
		return 0, errUint64Range
	}
	return uint64(i), nil
}

// Uint64ToInt64 converts a UINT64 to INT64. It fails with VALUE_OUT_OF_RANGE
// when u is more than the largest INT64.
func Uint64ToInt64(u uint64) (int64, error) {
	if u > math.MaxInt64 {
		return 0, errInt64Range
	}
	return int64(u), nil
}

// Int64ToDecimal converts an INT64 to DECIMAL(precision, scale). It fails
// with VALUE_OUT_OF_RANGE when i has more than precision - scale digits.
func Int64ToDecimal(i int64, precision, scale int) (decimal.Decimal, error) {
	// The upper 64 bits of i as a 128-bit integer are copies of its sign
	// bit. An INT64 has fewer than 38 digits, so FromUnscaled takes it.
	d, _ := decimal.FromUnscaled(i>>63, uint64(i), 0)
	return DecimalToDecimal(d, precision, scale)
}

// Uint64ToDecimal converts a UINT64 to DECIMAL(precision, scale). It fails
// with VALUE_OUT_OF_RANGE when u has more than precision - scale digits.
func Uint64ToDecimal(u uint64, precision, scale int) (decimal.Decimal, error) {
	// A UINT64 has fewer than 38 digits, so FromUnscaled takes it.
	d, _ := decimal.FromUnscaled(0, u, 0)
	return DecimalToDecimal(d, precision, scale)
}

// Int64ToFloat64 converts an INT64 to the nearest FLOAT64. When i is halfway
// between two FLOAT64 values, it returns the one whose last bit is 0.
func Int64ToFloat64(i int64) float64 { return float64(i) }

// Uint64ToFloat64 converts a UINT64 to the nearest FLOAT64. When u is
// halfway between two FLOAT64 values, it returns the one whose last bit is
// 0.
func Uint64ToFloat64(u uint64) float64 { return float64(u) }

// DecimalToFloat64 converts a DECIMAL to the nearest FLOAT64. When d is
// halfway between two FLOAT64 values, it returns the one whose last bit is
// 0.
func DecimalToFloat64(d decimal.Decimal) float64 {
	// The text is digits with a point. A DECIMAL is less than 10^38, far
	// below the largest FLOAT64, so ParseFloat does not fail.
	f, _ := strconv.ParseFloat(d.Format(d.Scale()), 64)
	return f
}

// DecimalToDecimal converts a DECIMAL to DECIMAL(precision, scale). It fails
// with VALUE_OUT_OF_RANGE when the type does not hold d: when d has more
// than scale digits after the point, or its integer part has more than
// precision - scale digits. It does not round.
func DecimalToDecimal(d decimal.Decimal, precision, scale int) (decimal.Decimal, error) {
	if d.FitsIn(precision, scale) {
		return d, nil
	}
	return decimal.Decimal{}, checkFit(int64(d.IntegerDigits()), int64(d.Scale()), precision, scale)
}

// DecimalToInt64 converts a DECIMAL to INT64. It fails with
// VALUE_OUT_OF_RANGE when d has digits after the point other than 0, or is
// out of the range of INT64.
func DecimalToInt64(d decimal.Decimal) (int64, error) {
	hi, lo, ok := d.Unscaled(0)
	switch {
	case !ok:
		return 0, outOfRange(dberr.Sprintf("the value has digits after the point, and INT64 holds only integers"))
	case hi != int64(lo)>>63:
		// The upper 64 bits are not copies of the sign bit of the lower
		// 64 bits.
		return 0, errInt64Range
	}
	return int64(lo), nil
}

// DecimalToUint64 converts a DECIMAL to UINT64. It fails with
// VALUE_OUT_OF_RANGE when d has digits after the point other than 0, or is
// out of the range of UINT64.
func DecimalToUint64(d decimal.Decimal) (uint64, error) {
	hi, lo, ok := d.Unscaled(0)
	switch {
	case !ok:
		return 0, outOfRange(dberr.Sprintf("the value has digits after the point, and UINT64 holds only integers"))
	case hi != 0:
		return 0, errUint64Range
	}
	return lo, nil
}

// Float64ToInt64 converts a FLOAT64 to INT64. It drops the fraction: the
// result is the integer next to f on the side of 0. It fails with
// VALUE_OUT_OF_RANGE when that integer is out of the range of INT64.
func Float64ToInt64(f float64) (int64, error) {
	// -2^63 is the smallest INT64, and 2^63 is one more than the largest.
	// Both are FLOAT64 values.
	if t := math.Trunc(f); t >= -(1<<63) && t < 1<<63 {
		return int64(t), nil
	}
	return 0, errInt64Range
}

// Float64ToUint64 converts a FLOAT64 to UINT64. It drops the fraction: the
// result is the integer next to f on the side of 0, so a number between -1
// and 0 becomes 0. It fails with VALUE_OUT_OF_RANGE when that integer is out
// of the range of UINT64.
func Float64ToUint64(f float64) (uint64, error) {
	// 2^64 is one more than the largest UINT64, and a FLOAT64.
	if t := math.Trunc(f); t >= 0 && t < 1<<64 {
		return uint64(t), nil
	}
	return 0, errUint64Range
}

// Float64ToDecimal converts a FLOAT64 to DECIMAL(precision, scale). The
// value is the number of the text form of f: the shortest decimal number
// that reads back as f, such as 0.1 for the FLOAT64 nearest to 0.1. It
// fails with VALUE_OUT_OF_RANGE when the type does not hold that number. It
// does not round.
func Float64ToDecimal(f float64, precision, scale int) (decimal.Decimal, error) {
	n, err := ParseNumber(strconv.FormatFloat(f, 'e', -1, 64))
	if err != nil {
		return decimal.Decimal{}, err
	}
	return n.Decimal(precision, scale)
}
