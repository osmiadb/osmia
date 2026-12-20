package jsonvalue

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"strconv"
	"strings"
)

// Equal reports whether the documents a and b are equal, as the operator =
// of SQL compares them. Two objects are equal when they have the same keys,
// in any order, and equal values for each key. Two arrays are equal when they
// have the same number of elements, and equal elements at each position. Two
// numbers are equal when they are the same number, so 1, 1.0, 1e0, and 10e-1
// are equal, and so are 0 and -0. Two strings are equal when they have the
// same characters. a and b are text forms, as Parse returns them. Equal
// panics when one is not.
func Equal(a, b string) bool {
	if a == b {
		return true
	}
	da, db := textFormDecoder(a), textFormDecoder(b)
	for {
		ta, ea := da.ReadToken()
		tb, eb := db.ReadToken()
		if ea != nil || eb != nil {
			if errors.Is(ea, io.EOF) && errors.Is(eb, io.EOF) {
				return true
			}
			// Precondition: a and b are canonical text forms returned by Parse.
			panic("jsonvalue: Equal reads a text that is not a text form")
		}
		if ta.Kind() != tb.Kind() {
			return false
		}
		switch ta.Kind() {
		case jsontext.KindString:
			if ta.String() != tb.String() {
				return false
			}
		case jsontext.KindNumber:
			if parseNumber(ta.String()) != parseNumber(tb.String()) {
				return false
			}
		case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue,
			jsontext.KindBeginObject, jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray:
		}
	}
}

// textFormDecoder returns a decoder of the text form doc. The keys of a text
// form are already unique, so the decoder does not check them again.
func textFormDecoder(doc string) *jsontext.Decoder {
	return jsontext.NewDecoder(bytes.NewBufferString(doc), jsontext.AllowDuplicateNames(true))
}

// number is the value of a number of JSON: digits × 10^exp, negative when
// neg is true. Two numbers with the same value have the same number: digits
// has no zero at either end, and zero is the zero number.
type number struct {
	neg    bool
	digits string
	exp    exponent
}

// exponent is an integer of any size: its decimal digits, with no leading
// zero, and its sign. Zero has no digits and is not negative.
type exponent struct {
	neg    bool
	digits string
}

// parseNumber returns the value of s, a number of JSON. The work grows with
// the length of s, and not with the value of its exponent.
func parseNumber(s string) number {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	mantissa, exp := s, ""
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mantissa, exp = s[:i], s[i+1:]
	}
	whole, frac, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(whole+frac, "0")
	if digits == "" {
		return number{}
	}
	significant := strings.TrimRight(digits, "0")
	// A text in memory is shorter than 10^18 bytes, so the shift is too.
	shift := int64(len(digits)-len(significant)) - int64(len(frac))
	return number{neg: neg, digits: significant, exp: addExponent(exp, shift)}
}

// addExponent returns the integer that the exponent s of a number of JSON
// writes, such as "+007" or "-12", plus shift. s is empty for a number with
// no exponent. shift is between -10^18 and 10^18.
func addExponent(s string, shift int64) exponent {
	neg := strings.HasPrefix(s, "-")
	digits := strings.TrimLeft(strings.TrimLeft(s, "+-"), "0")
	if len(digits) <= 18 {
		// The exponent is less than 10^18, so the sum fits in an int64.
		var x int64
		for _, c := range []byte(digits) {
			x = x*10 + int64(c-'0')
		}
		if neg {
			x = -x
		}
		x += shift
		if x == 0 {
			return exponent{}
		}
		if x < 0 {
			return exponent{neg: true, digits: strconv.FormatUint(-uint64(x), 10)}
		}
		return exponent{digits: strconv.FormatUint(uint64(x), 10)}
	}
	// The exponent is at least 10^18, larger than shift, so the sum has the
	// sign of the exponent. Add the shift to its digits from the last.
	if neg {
		shift = -shift
	}
	return exponent{neg: neg, digits: addDigits(digits, shift)}
}

// addDigits returns the decimal digits of d + n, where d is the decimal
// digits of an integer with no leading zero, and n is smaller than it. It
// changes the last digits of d and the digits that the carry reaches.
func addDigits(d string, n int64) string {
	b := []byte(d)
	carry := n
	for i := len(b) - 1; i >= 0 && carry != 0; i-- {
		v := int64(b[i]-'0') + carry
		carry = v / 10
		if v%10 < 0 {
			carry--
		}
		b[i] = byte(v-carry*10) + '0'
	}
	// d + n is positive, so the carry left at the first digit is 0 or 1.
	if carry > 0 {
		b = append([]byte{'1'}, b...)
	}
	return strings.TrimLeft(string(b), "0")
}
