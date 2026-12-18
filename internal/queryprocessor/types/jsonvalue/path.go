package jsonvalue

import (
	"encoding/json/jsontext"
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A path points to at most one value in a document. It is $ and then
// steps: .key or ."key" for the value of a key of an object, and [n] for the
// element n of an array, counted from 0. A key in quotes escapes as a string
// of JSON does. A bare key has only ASCII letters, digits, and _, and does
// not begin with a digit. n is decimal digits. A path has no whitespace, and
// no other form: no wildcard, no range, no filter, no method, and no mode.
// A path follows the document as it is: a step to a key of a value that is
// not an object, or to an element of a value that is not an array, matches
// nothing. An array is never unwrapped, and a value that is not an array is
// never taken as an array of one element.

// Step is one step of a path.
type Step struct {
	// Key is the key of a step .key or ."key", as it is after the escapes.
	Key string
	// Index is n of a step [n]. A number above math.MaxInt is math.MaxInt,
	// which no array reaches.
	Index int
	// IsIndex is true for a step [n].
	IsIndex bool
}

// Path is the steps of a path after the $.
type Path []Step

// PathError says why a path is not valid, or why Set or Remove cannot
// change a document at a path. Its message holds no part of the path or of
// the document, only offsets, positions of steps, and limits, because the
// path and the document are data.
type PathError struct {
	// problem says what is wrong. It follows the name of the place in the
	// message.
	problem dberr.Msg
}

// Error returns the message.
func (e *PathError) Error() string { return e.Msg().String() }

// Msg returns the message, which names the path "the path".
func (e *PathError) Msg() dberr.Msg { return dberr.Sprintf("the path %s", e.problem) }

// Reason returns INVALID_VALUE.
func (e *PathError) Reason() reasons.Error { return reasons.InvalidValue }

// DBError returns the error INVALID_VALUE, whose message begins with of:
// the name of the place, such as "the path of the function json_value at
// the offset 12". of never holds a value of the data.
func (e *PathError) DBError(of string) *dberr.Error {
	//msgcheck:allow of names a path by its place, and problem has only constants, offsets, and limits
	return dberr.New(reasons.InvalidValue, of+" "+e.problem.String())
}

// pathError returns the PathError whose problem is problem, which holds
// offsets, positions, and limits.
func pathError(problem dberr.Msg) *PathError { return &PathError{problem: problem} }

// ParsePath returns the steps of the path text. It fails when text is not a
// path. The offsets in the error count the bytes of text from 0.
func ParsePath(text string) (Path, *PathError) {
	if text == "" || text[0] != '$' {
		return nil, pathError(dberr.Sprintf("is not valid: it does not begin with $"))
	}
	var p Path
	for i := 1; i < len(text); {
		var s Step
		var err *PathError
		switch text[i] {
		case '.':
			s, i, err = parseKey(text, i+1)
		case '[':
			s, i, err = parseIndex(text, i+1)
		default:
			err = pathError(dberr.Sprintf("is not valid: it has a step that is not .key, .\"key\", or [n] at the byte offset %d", i))
		}
		if err != nil {
			return nil, err
		}
		p = append(p, s)
	}
	return p, nil
}

// parseKey reads the key of a step .key or ."key", which begins at the
// offset i of text, after the dot. It returns the step and the offset after
// it.
func parseKey(text string, i int) (Step, int, *PathError) {
	if i < len(text) && text[i] == '"' {
		end, ok := quotedEnd(text, i)
		if !ok {
			return Step{}, 0, pathError(dberr.Sprintf("is not valid: it has a key in quotes without its closing quote, at the byte offset %d", i))
		}
		key, err := jsontext.AppendUnquote(nil, text[i:end])
		if err != nil {
			return Step{}, 0, pathError(dberr.Sprintf("is not valid: it has a key in quotes that is not a string of JSON, at the byte offset %d", i))
		}
		return Step{Key: string(key)}, end, nil
	}
	start := i
	for i < len(text) && (isLetter(text[i]) || i > start && isDigit(text[i])) {
		i++
	}
	if i == start {
		return Step{}, 0, pathError(dberr.Sprintf("is not valid: it has a key that is not a letter, a digit, or _ or that begins with a digit, at the byte offset %d; write such a key in quotes", start))
	}
	return Step{Key: text[start:i]}, i, nil
}

// quotedEnd returns the offset after the closing quote of the string that
// begins with the quote at the offset i of text, and true. It returns false
// when the string has no closing quote.
func quotedEnd(text string, i int) (int, bool) {
	for i++; i < len(text); i++ {
		switch text[i] {
		case '\\':
			i++
		case '"':
			return i + 1, true
		}
	}
	return 0, false
}

// parseIndex reads n of a step [n], which begins at the offset i of text,
// after the [. It returns the step and the offset after the ].
func parseIndex(text string, i int) (Step, int, *PathError) {
	start := i
	n := 0
	for i < len(text) && isDigit(text[i]) {
		d := int(text[i] - '0')
		if n > (math.MaxInt-d)/10 {
			n = math.MaxInt
		} else {
			n = n*10 + d
		}
		i++
	}
	if i == start || i == len(text) || text[i] != ']' {
		return Step{}, 0, pathError(dberr.Sprintf("is not valid: it has a step [ that is not [n] with n of decimal digits, at the byte offset %d", start-1))
	}
	return Step{Index: n, IsIndex: true}, i + 1, nil
}

func isLetter(c byte) bool { return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '_' }

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// Find returns the value at the path p in the text form doc, as a
// document, and true. It returns false when p matches nothing.
func Find(doc string, p Path) (Doc, bool) {
	v := doc
	for _, s := range p {
		start, end, ok := child(v, s)
		if !ok {
			return Doc{}, false
		}
		v = v[start:end]
	}
	return Doc{text: v}, true
}

// child returns the offsets in the text form v of the value that the step s
// takes from v, and true. It returns false when v has no such value.
func child(v string, s Step) (int, int, bool) {
	if s.IsIndex {
		if v[0] != '[' {
			return 0, 0, false
		}
		n := 0
		for start, end := range elementSpans(v) {
			if n == s.Index {
				return start, end, true
			}
			n++
		}
		return 0, 0, false
	}
	if v[0] != '{' {
		return 0, 0, false
	}
	key := quote(s.Key)
	for m := range memberSpans(v) {
		if v[m.keyStart:m.valueStart-1] == key {
			return m.valueStart, m.end, true
		}
	}
	return 0, 0, false
}

// Scalar returns the text of the scalar text form v as json_value gives it,
// and true: the characters of a string, the number as the document writes
// it, and "true" or "false". It returns false for null, an object, and an
// array.
func Scalar(v string) (string, bool) {
	switch v[0] {
	case 'n', '{', '[':
		return "", false
	case '"':
		s, err := jsontext.AppendUnquote(nil, v)
		if err != nil {
			panic("jsonvalue: Scalar reads a string that is not in a text form")
		}
		return string(s), true
	}
	return v, true
}
