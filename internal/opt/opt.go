// Package opt holds Val, a value that may be missing.
//
// A Val[T] is a pair {val T, ok bool} with unexported fields. Some makes a
// Val that holds a value, and None, like the zero Val, a Val that holds
// none. A Val that holds none always has the zero T, so two Vals of a
// comparable T are equal under == exactly when both hold none, or both hold
// equal values.
//
// A Val keeps the presence of a value apart from the value. It replaces a
// flag kept beside its value, such as hasX and x, where a write can set one
// and forget the other, and a sentinel, such as 0, -1, "", or a nil slice,
// that is also a valid value.
//
// A value that may be missing is a Val in four places: a struct field, a
// parameter, an element of a collection, and a result beside an error, as
// (Val[T], error). A lookup that cannot fail returns (T, bool) instead.
//
// T is never a pointer, a map, or an interface. Their nil would make
// Some(nil) a second way to hold no value.
//
// A Val marshals to JSON as its value, or as null when it holds none, and
// null unmarshals to a Val that holds none. So a Val of a T whose JSON is
// never null keeps its presence through a round trip of encoding/json/v2.
package opt

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

// Val is a value of T that may be missing. The zero Val holds no value.
type Val[T any] struct {
	val T
	ok  bool
}

// Some returns a Val that holds v.
func Some[T any](v T) Val[T] { return Val[T]{val: v, ok: true} }

// None returns a Val that holds no value.
func None[T any]() Val[T] { return Val[T]{} }

// Get returns the value of v and true, or the zero T and false when v holds
// no value.
func (v Val[T]) Get() (T, bool) { return v.val, v.ok }

// IsSome reports whether v holds a value.
func (v Val[T]) IsSome() bool { return v.ok }

// MarshalJSONTo writes the value of v, or null when v holds none.
func (v Val[T]) MarshalJSONTo(enc *jsontext.Encoder) error {
	if !v.ok {
		return enc.WriteToken(jsontext.Null)
	}
	return json.MarshalEncode(enc, v.val)
}

// UnmarshalJSONFrom reads a value of T into v, or makes v hold no value
// when the JSON is null.
func (v *Val[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() == 'n' {
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		*v = Val[T]{}
		return nil
	}
	var x T
	if err := json.UnmarshalDecode(dec, &x); err != nil {
		return err
	}
	*v = Some(x)
	return nil
}
