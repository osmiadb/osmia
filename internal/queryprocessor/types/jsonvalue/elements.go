package jsonvalue

import (
	"encoding/json/jsontext"
	"iter"
	"strings"
)

// Kind is the kind of a value of JSON.
type Kind uint8

// The kinds.
const (
	Null Kind = iota + 1
	Bool
	Number
	String
	Object
	Array
)

// Element is one element of an array.
type Element struct {
	Kind Kind
	// Text is the number as the document writes it for a Number, the
	// characters of a String, and "true" or "false" for a Bool. It is empty
	// for the other kinds.
	Text string
}

// Elements returns the elements of the array that the text form doc holds,
// in their order, and true. It returns false when doc holds a value that is
// not an array. doc is a text form, as Parse returns it. The sequence panics
// when doc is not.
func Elements(doc string) (iter.Seq[Element], bool) {
	if !strings.HasPrefix(doc, "[") {
		return nil, false
	}
	return func(yield func(Element) bool) {
		dec := textFormDecoder(doc)
		mustRead(dec)
		for {
			var e Element
			switch k := dec.PeekKind(); k {
			case jsontext.KindEndArray:
				return
			case jsontext.KindBeginObject, jsontext.KindBeginArray:
				if err := dec.SkipValue(); err != nil {
					// Precondition: doc is a canonical text form returned by Parse.
					panic("jsonvalue: Elements reads a text that is not a text form")
				}
				e.Kind = Object
				if k == jsontext.KindBeginArray {
					e.Kind = Array
				}
			case jsontext.KindNull:
				mustRead(dec)
				e.Kind = Null
			case jsontext.KindFalse, jsontext.KindTrue:
				e = Element{Kind: Bool, Text: mustRead(dec).String()}
			case jsontext.KindNumber:
				e = Element{Kind: Number, Text: mustRead(dec).String()}
			case jsontext.KindString:
				e = Element{Kind: String, Text: mustRead(dec).String()}
			case jsontext.KindInvalid, jsontext.KindEndObject:
				// Precondition: doc is a canonical text form returned by Parse.
				panic("jsonvalue: Elements reads a text that is not a text form")
			}
			if !yield(e) {
				return
			}
		}
	}, true
}

// mustRead reads the next token of a text form. It panics when the text is
// not a text form.
func mustRead(dec *jsontext.Decoder) jsontext.Token {
	tok, err := dec.ReadToken()
	if err != nil {
		// Precondition: doc is a canonical text form returned by Parse.
		panic("jsonvalue: Elements reads a text that is not a text form")
	}
	return tok
}
