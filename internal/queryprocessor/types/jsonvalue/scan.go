package jsonvalue

import (
	"encoding/json/jsontext"
	"iter"
)

// The functions of this file read the parts of a text form by their
// offsets. A text form has no whitespace, so each value begins with the
// byte that names its kind, and a value inside it is a text form too. They
// do not check the text: a text that is not a text form gives a wrong
// answer or panics.

// valueEnd returns the offset after the value that begins at the offset i
// of the text form v.
func valueEnd(v string, i int) int {
	switch v[i] {
	case '"':
		return stringEnd(v, i)
	case '{', '[':
		depth := 0
		for ; ; i++ {
			switch v[i] {
			case '"':
				i = stringEnd(v, i) - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
		}
	}
	for i < len(v) && v[i] != ',' && v[i] != ']' && v[i] != '}' {
		i++
	}
	return i
}

// stringEnd returns the offset after the closing quote of the string that
// begins with the quote at the offset i of v.
func stringEnd(v string, i int) int {
	for i++; ; i++ {
		switch v[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
}

// span is one member of an object in its text form: "key":value. keyStart
// is the offset of the quote of the key, valueStart the offset of the
// value after the colon, and end the offset after the value.
type span struct {
	keyStart, valueStart, end int
}

// memberSpans returns the members of the object o, a text form, in their
// order.
func memberSpans(o string) iter.Seq[span] {
	return func(yield func(span) bool) {
		if o[1] == '}' {
			return
		}
		for i := 1; ; {
			keyEnd := stringEnd(o, i)
			m := span{keyStart: i, valueStart: keyEnd + 1}
			m.end = valueEnd(o, m.valueStart)
			if !yield(m) || o[m.end] != ',' {
				return
			}
			i = m.end + 1
		}
	}
}

// elementSpans returns the offsets of the start and the end of each element
// of the array a, a text form, in their order.
func elementSpans(a string) iter.Seq2[int, int] {
	return func(yield func(int, int) bool) {
		if a[1] == ']' {
			return
		}
		for i := 1; ; {
			end := valueEnd(a, i)
			if !yield(i, end) || a[end] != ',' {
				return
			}
			i = end + 1
		}
	}
}

// quote returns the string s of the text form, as the key of a member.
func quote(s string) string { return string(appendString(nil, s)) }

// unquote returns the characters of the string q of a text form.
func unquote(q string) string {
	s, err := jsontext.AppendUnquote(nil, q)
	if err != nil {
		// Precondition: q is a quoted string key from a canonical text form.
		panic("jsonvalue: a key of a text form is not a string")
	}
	return string(s)
}

// Depth returns the number of the levels of the objects and the arrays of
// the text form v: 0 for a number, a string, true, false, and null.
func Depth(v string) int {
	depth, deepest := 0, 0
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '"':
			i = stringEnd(v, i) - 1
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth--
		}
	}
	return deepest
}
