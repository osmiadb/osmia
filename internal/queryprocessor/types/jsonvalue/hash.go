package jsonvalue

import (
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"hash/maphash"
	"io"
)

// WriteHash writes the text form doc to h, so that two documents that
// Equal finds equal write the same bytes: a number writes its value, so 1
// and 1.0 write the same bytes. doc is a text form, as Parse returns it.
// WriteHash panics when it is not.
func WriteHash(h *maphash.Hash, doc string) {
	dec := textFormDecoder(doc)
	for {
		tok, err := dec.ReadToken()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			// Precondition: doc is a canonical text form returned by Parse.
			panic("jsonvalue: WriteHash reads a text that is not a text form")
		}
		kind := tok.Kind()
		_ = h.WriteByte(byte(kind))
		switch kind {
		case jsontext.KindString:
			s := tok.String()
			maphash.WriteComparable(h, len(s))
			_, _ = h.WriteString(s)
		case jsontext.KindNumber:
			n := parseNumber(tok.String())
			maphash.WriteComparable(h, [2]bool{n.neg, n.exp.neg})
			maphash.WriteComparable(h, len(n.digits))
			_, _ = h.WriteString(n.digits)
			_, _ = h.WriteString(n.exp.digits)
		case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue,
			jsontext.KindBeginObject, jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray:
		}
	}
}

// AppendCanonical appends to dst bytes of the text form doc that do not
// depend on the text of its numbers, and returns the extended slice: two
// documents that Equal finds equal append the same bytes, and two that it
// finds different append different bytes. Each token appends its kind, a
// string its length and its characters, and a number its sign, its
// significant digits, and its exponent, each with its length. doc is a text
// form, as Parse returns it, whose members are in the order of their keys.
// AppendCanonical panics when it is not.
func AppendCanonical(dst []byte, doc string) []byte {
	dec := textFormDecoder(doc)
	for {
		tok, err := dec.ReadToken()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return dst
			}
			// Precondition: doc is a canonical text form returned by Parse.
			panic("jsonvalue: AppendCanonical reads a text that is not a text form")
		}
		kind := tok.Kind()
		dst = append(dst, byte(kind))
		switch kind {
		case jsontext.KindString:
			dst = appendLengthAndText(dst, tok.String())
		case jsontext.KindNumber:
			n := parseNumber(tok.String())
			var signs byte
			if n.neg {
				signs |= 1
			}
			if n.exp.neg {
				signs |= 2
			}
			dst = append(dst, signs)
			dst = appendLengthAndText(dst, n.digits)
			dst = appendLengthAndText(dst, n.exp.digits)
		case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue,
			jsontext.KindBeginObject, jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray:
		}
	}
}

// appendLengthAndText appends the length of s as a varint, and then s.
func appendLengthAndText(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}
