// Package numeric holds the text forms of BOOL, INT64, UINT64, and FLOAT64,
// the conversions between the numeric types, and the values of numbers
// written in decimal, such as numeric literals. The values of DECIMAL and
// their text form are in package decimal.
//
// A conversion is exact, or fails with VALUE_OUT_OF_RANGE, except where a
// rule of the conversion says how it rounds: to FLOAT64, which takes the
// nearest value, and from FLOAT64 to an integer, which drops the fraction.
//
// FLOAT64 holds no NaN and no infinity, and its zero has no sign. Each
// function of this package that returns a FLOAT64 returns 0.0 for -0.0, and
// fails with VALUE_OUT_OF_RANGE where the result would be infinite.
package numeric

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Error is a failure to read a text as a value, or to convert a value to
// another type. Its message holds no value: it has the names of types,
// positions, numbers of digits, and limits.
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

func invalid(msg dberr.Msg) *Error { return &Error{reasons.InvalidValue, msg} }

func outOfRange(msg dberr.Msg) *Error { return &Error{reasons.ValueOutOfRange, msg} }

// The failures for the values out of the range of the integer types.
var (
	errInt64Range  = outOfRange(dberr.Sprintf("the value is out of the range of INT64, -9223372036854775808 to 9223372036854775807"))
	errUint64Range = outOfRange(dberr.Sprintf("the value is out of the range of UINT64, 0 to 18446744073709551615"))
)
