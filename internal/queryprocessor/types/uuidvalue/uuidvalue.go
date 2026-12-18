// Package uuidvalue holds the text of the values of the type UUID.
//
// A UUID has the standard form of RFC 9562, such as
// 0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091. The form has 36 characters: 32
// hexadecimal digits in groups of 8, 4, 4, 4, and 12, with a hyphen between
// two groups. Parse reads this form with lowercase or uppercase digits, and
// no other form. The standard uuid package holds the value, and its String
// method writes the form in lowercase, which is the one text that the server
// gives for a UUID.
package uuidvalue

import (
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// size is the number of characters of the standard form.
const size = 36

// form names the standard form in a message, with an example.
const form = "a UUID in the standard form of 36 characters with hyphens, such as 0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"

// Error says why Parse refuses a text. Its message holds no part of the text,
// only offsets and sizes, because the text is data.
type Error struct {
	// problem says what is wrong with the text. It follows "it" in the
	// message.
	problem dberr.Msg
}

// Error returns the message.
func (e *Error) Error() string { return e.Msg().String() }

// Msg returns the message, which names the text "the text".
func (e *Error) Msg() dberr.Msg { return dberr.Sprintf("the text is not "+form+": it %s", e.problem) }

// Reason returns INVALID_VALUE.
func (e *Error) Reason() reasons.Error { return reasons.InvalidValue }

// DBError returns the error INVALID_VALUE for the text, which of names in
// the message, such as "the parameter 2 of the statement 1". of names the
// text by its place, and never holds a value of the data.
func (e *Error) DBError(of string) *dberr.Error {
	//msgcheck:allow of names a text by its place, and problem has only constants, offsets, and sizes
	return dberr.New(reasons.InvalidValue, of+" is not "+form+": it "+e.problem.String())
}

// Parse returns the UUID that text writes in the standard form, with
// lowercase or uppercase digits. It refuses every other text, such as a UUID
// without hyphens, in braces, after "urn:uuid:", or with whitespace around
// it. The offsets in the error count the bytes of text from 0.
func Parse(text string) (uuid.UUID, *Error) {
	if len(text) != size {
		return uuid.UUID{}, &Error{problem: dberr.Sprintf("has %d bytes, not %d", len(text), size)}
	}
	for i := range size {
		c := text[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return uuid.UUID{}, &Error{problem: dberr.Sprintf("has a byte at the byte offset %d that is not a hyphen", i)}
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return uuid.UUID{}, &Error{problem: dberr.Sprintf("has a byte at the byte offset %d that is not a hexadecimal digit", i)}
			}
		}
	}
	// The standard parser also reads other forms, and the checks above
	// leave only the standard form.
	return uuid.MustParse(text), nil
}
