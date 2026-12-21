// Package jsonvalue holds the values of the type JSON: the check of a
// document, its text form, and the equality of two documents.
//
// Parse takes a document of JSON as RFC 8259 defines it, and refuses four
// more things: a text that is not valid UTF-8, an object that has the same key
// twice, an escaped surrogate (\ud800 to \udfff) that is not part of a
// surrogate pair, and objects and arrays that nest more than MaxDepth levels.
// Whitespace may surround the value.
//
// The text form of a document is the value that the DB keeps, as a Doc. It
// has no whitespace. The members of each object are in the order of the
// UTF-8 bytes of their keys. Each number is as the document writes it. Each
// string escapes only '"', '\', and the control characters U+0000 to
// U+001F: \b, \t, \n, \f, and \r for those five, and \u00XX with lowercase
// hexadecimal digits for the others. So the text form depends only on the
// content of the document.
//
// The functions that read or change a document take its text form, the text
// of a Doc, and trust it. Parse, Find, Set, and Remove return a Doc.
//
// Equal compares two documents as the operator = of SQL does. Elements reads
// the elements of an array. ParsePath reads a path, Find and Scalar read the
// value at a path, Set and Remove change a document at a path, and Contains
// tells whether one document contains another.
package jsonvalue

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// MaxDepth is the limit of the nesting of objects and arrays in a document.
// Each object and each array is one level, so MaxDepth nested arrays are a
// document, and MaxDepth+1 nested arrays are not. A number, a string, true,
// false, and null add no level.
const MaxDepth = 100

// Doc is a document in its text form. Only Parse and the functions of the
// package that build a document from text forms make one, so a Doc is
// always a valid document. The zero Doc is no document: no function returns
// it without an error.
type Doc struct {
	text string
}

// Text returns the text form of the document.
func (d Doc) Text() string { return d.text }

// Error says why Parse refuses a text. Its message holds no part of the text,
// only offsets and limits, because the text is data.
type Error struct {
	// problem says what is wrong with the text. It follows "it" in the
	// message.
	problem dberr.Msg
}

// Error returns the message.
func (e *Error) Error() string { return e.Msg().String() }

// Msg returns the message, which names the text "the text".
func (e *Error) Msg() dberr.Msg {
	return dberr.Sprintf("the text is not a valid JSON document: it %s", e.problem)
}

// Reason returns INVALID_VALUE.
func (e *Error) Reason() reasons.Error { return reasons.InvalidValue }

// DBError returns the error INVALID_VALUE for the text, which of names in
// the message, such as "the parameter 2 of the statement 1". of names the
// text by its place, and never holds a value of the data.
func (e *Error) DBError(of dberr.Msg) *dberr.Error {
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s is not a valid JSON document: it %s", of, e.problem))
}

// textError returns the Error whose problem is problem, which holds
// offsets and limits.
func textError(problem dberr.Msg) *Error { return &Error{problem: problem} }

// Parse checks that text is a document of JSON, and returns it in its text
// form. The offsets in the error count the bytes of text from 0.
func Parse(text string) (Doc, *Error) {
	if at, ok := invalidUTF8(text); ok {
		return Doc{}, textError(dberr.Sprintf("has a byte that is not valid UTF-8 at the byte offset %d", at))
	}
	p := parser{dec: jsontext.NewDecoder(bytes.NewBufferString(text))}
	if err := p.value(0); err != nil {
		return Doc{}, p.problem(text, err)
	}
	end := int(p.dec.InputOffset())
	if rest := strings.TrimLeft(text[end:], " \t\n\r"); rest != "" {
		return Doc{}, textError(dberr.Sprintf("has text after its value, at the byte offset %d", len(text)-len(rest)))
	}
	return Doc{text: string(p.out)}, nil
}

// invalidUTF8 returns the offset of the first byte of s that is not valid
// UTF-8, and true. It returns false when s is valid UTF-8.
func invalidUTF8(s string) (int, bool) {
	if utf8.ValidString(s) {
		return 0, false
	}
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			return i, true
		}
		i += size
	}
	return 0, false
}

// parser reads a document with a decoder, and writes its text form to out.
// The decoder checks the grammar, the UTF-8, the surrogates, and the keys of
// each object. The parser checks the depth and orders the members.
type parser struct {
	dec *jsontext.Decoder
	out []byte
}

// member is one member of an object in the text form: its key, and the
// offsets of `"key":value` in out.
type member struct {
	key        string
	start, end int
}

// value reads one value and writes its text form. depth is the number of
// objects and arrays around the value.
func (p *parser) value(depth int) error {
	tok, err := p.dec.ReadToken()
	if err != nil {
		return err
	}
	switch k := tok.Kind(); k {
	case jsontext.KindBeginObject, jsontext.KindBeginArray:
		if depth == MaxDepth {
			return textError(dberr.Sprintf("nests objects and arrays more than the limit of %d levels, at the byte offset %d", MaxDepth, p.dec.InputOffset()-1))
		}
		if k == jsontext.KindBeginObject {
			return p.object(depth + 1)
		}
		return p.array(depth + 1)
	case jsontext.KindString:
		p.out = appendString(p.out, tok.String())
	case jsontext.KindNumber, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue:
		p.out = append(p.out, tok.String()...)
	case jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
		// Invariant: ReadToken returns an error for invalid or unexpected
		// tokens, and object/array stop before their closing delimiter.
		panic(fmt.Sprintf("jsonvalue: the decoder read the token %v in place of a value", k))
	}
	return nil
}

// object writes the members of an object, whose '{' the decoder has read,
// in the order of their keys.
func (p *parser) object(depth int) error {
	p.out = append(p.out, '{')
	first := len(p.out)
	var members []member
	sorted := true
	for p.dec.PeekKind() != jsontext.KindEndObject {
		tok, err := p.dec.ReadToken()
		if err != nil {
			return err
		}
		key := tok.String()
		if len(members) > 0 {
			p.out = append(p.out, ',')
			sorted = sorted && members[len(members)-1].key < key
		}
		start := len(p.out)
		p.out = append(appendString(p.out, key), ':')
		if err := p.value(depth); err != nil {
			return err
		}
		members = append(members, member{key: key, start: start, end: len(p.out)})
	}
	if _, err := p.dec.ReadToken(); err != nil {
		return err
	}
	if !sorted {
		p.sortMembers(first, members)
	}
	p.out = append(p.out, '}')
	return nil
}

// sortMembers puts the members of an object, which begin at the offset
// first of out, in the order of their keys. The members have no two equal
// keys, because the decoder refuses them.
func (p *parser) sortMembers(first int, members []member) {
	old := slices.Clone(p.out[first:])
	slices.SortFunc(members, func(a, b member) int { return strings.Compare(a.key, b.key) })
	p.out = p.out[:first]
	for i, m := range members {
		if i > 0 {
			p.out = append(p.out, ',')
		}
		p.out = append(p.out, old[m.start-first:m.end-first]...)
	}
}

// array writes the elements of an array, whose '[' the decoder has read.
func (p *parser) array(depth int) error {
	p.out = append(p.out, '[')
	for n := 0; p.dec.PeekKind() != jsontext.KindEndArray; n++ {
		if n > 0 {
			p.out = append(p.out, ',')
		}
		if err := p.value(depth); err != nil {
			return err
		}
	}
	if _, err := p.dec.ReadToken(); err != nil {
		return err
	}
	p.out = append(p.out, ']')
	return nil
}

// appendString appends s as a string of the text form. jsontext writes the
// fewest escapes: those of the text form.
func appendString(b []byte, s string) []byte {
	b, err := jsontext.AppendQuote(b, s)
	if err != nil {
		// Invariant: Parse validates UTF-8 and the decoder refuses invalid
		// UTF-8 strings; AppendQuote fails only on invalid UTF-8.
		panic("jsonvalue: a string that the decoder read is not valid UTF-8: " + err.Error())
	}
	return b
}

// problem returns the Error for err, which stopped the parse of text. An
// error of the decoder has an offset. Its message is not used, because it can
// hold a part of the text.
func (p *parser) problem(text string, err error) *Error {
	if e, ok := errors.AsType[*Error](err); ok {
		return e
	}
	if errors.Is(err, io.EOF) {
		return textError(dberr.Sprintf("has no value"))
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return textError(dberr.Sprintf("ends before its value is complete"))
	}
	at := p.dec.InputOffset()
	if se, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		at = se.ByteOffset
	}
	switch {
	case errors.Is(err, jsontext.ErrDuplicateName):
		return textError(dberr.Sprintf("has the same key twice in one object, at the byte offset %d", at))
	case escapedSurrogate(text[min(int(at), len(text)):]):
		return textError(dberr.Sprintf("has a surrogate that is not part of a surrogate pair, at the byte offset %d", at))
	}
	return textError(dberr.Sprintf("has a syntax error at the byte offset %d", at))
}

// escapedSurrogate reports whether s begins with the escape of a surrogate:
// \ud800 to \udfff, in either case. When the decoder stops at such an escape,
// the escape is not part of a surrogate pair.
func escapedSurrogate(s string) bool {
	if len(s) < 6 || !strings.HasPrefix(s, `\u`) {
		return false
	}
	v, err := strconv.ParseUint(s[2:6], 16, 16)
	return err == nil && 0xd800 <= v && v <= 0xdfff
}
