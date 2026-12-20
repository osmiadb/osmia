package cast

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
)

// The values of SQL as values of JSON, each way. A value of SQL becomes a
// value of JSON as json_object stores it:
//
//   - NULL is null, BOOL is true or false, and a numeric type is a number
//     in the text form of the type.
//   - STRING is a string, and UUID, TIMESTAMP, DATE, and INTERVAL are
//     strings in the text forms of their types.
//   - BYTES is a string of Base64, with the standard alphabet and the
//     padding = of RFC 4648.
//   - JSON is itself, an Array is an array, and a Struct and a Map with
//     STRING keys are objects whose keys are the names of the fields and the
//     keys of the Map.
//
// A value of JSON becomes a value of SQL the other way: each type takes the
// kind of the value of JSON that it becomes, and refuses the others with
// INVALID_VALUE. A number becomes an INT64, a UINT64, or a DECIMAL only
// when the type holds it exactly, and fails with VALUE_OUT_OF_RANGE
// otherwise; it becomes the nearest FLOAT64. A Struct takes an object
// whose keys are names of its fields: a missing field is NULL when its type
// allows NULL. null becomes the NULL of a type that allows NULL. A type JSON
// takes any value as it is, also null where the type does not allow NULL.

// jsonable fails with TYPE_MISMATCH when the type t, or a part of it, has no
// value of JSON: a Map whose keys are not STRING, or a part without a type.
// from and to name the CAST in the message.
func jsonable(t, from, to types.Type) error {
	// The other kinds have no part, and have a value of JSON.
	switch t.Kind() {
	case 0:
		return mismatch(from, to, "; the value of the parameter does not give its whole type")
	case types.Nominal:
		if _, ok := t.BaseType(); !ok {
			return mismatch(from, to, "; the nominal type has no base type")
		}
	case types.Array:
		return jsonable(t.Elem(), from, to)
	case types.Map:
		if t.Key().ValueType().Kind() != types.String {
			return mismatch(from, to, "; only a Map with STRING keys has a value of JSON, an object")
		}
		return jsonable(t.Value(), from, to)
	case types.Struct:
		for _, f := range t.Fields() {
			if f.Name == "" {
				return mismatch(from, to, "; the fields of the Struct of the parameter have no names, the keys of the object")
			}
			if err := jsonable(f.Type, from, to); err != nil {
				return err
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
	return nil
}

// compositeToJSON is the rule of a CAST of an Array, a Struct, or a Map
// with STRING keys to JSON.
func compositeToJSON(from, to types.Type) (Func, error) {
	if err := jsonable(from, from, to); err != nil {
		return nil, err
	}
	return func(v types.Value) (types.Value, error) {
		doc, err := ToJSON(v, from)
		if err != nil {
			return types.Value{}, err
		}
		return types.JSONValue(doc), nil
	}, nil
}

// jsonNull is the text form of the null of JSON.
const jsonNull = "null"

// jsonToComposite is the rule of a CAST of JSON to an Array, a Struct, or a
// Map with STRING keys. Compile gives NULL for the null of JSON where to
// takes it, and FromJSON refuses it for a Struct that is not Nullable.
func jsonToComposite(from, to types.Type) (Func, error) {
	if err := jsonable(to, from, to); err != nil {
		return nil, err
	}
	return fromJSONRule(to), nil
}

// jsonToScalar is the rule of a CAST of JSON to BOOL, a numeric type, UUID,
// TIMESTAMP, DATE, INTERVAL, or a Nominal type: the value of JSON of the
// type, as an element of an Array of the type takes it. Compile gives NULL
// for the null of JSON.
func jsonToScalar(_, to types.Type) (Func, error) { return fromJSONRule(to), nil }

// fromJSONRule returns the conversion of a JSON to the type to, which is not
// Nullable, as FromJSON reads it.
func fromJSONRule(to types.Type) Func {
	return func(v types.Value) (types.Value, error) { return FromJSON(v.AsJSON(), to) }
}

// ToJSON returns the document of the value of JSON of v, a value of the
// type t, as json_object stores a value. t has a value of JSON: no Map in it
// has keys other than STRING. ToJSON fails with INVALID_VALUE when the
// value nests objects and arrays deeper than the limit of JSON, as a JSON
// in a Struct can.
func ToJSON(v types.Value, t types.Type) (jsonvalue.Doc, error) {
	doc, perr := jsonvalue.Parse(string(AppendJSON(nil, v, t)))
	if perr != nil {
		return jsonvalue.Doc{}, perr.DBError(dberr.Sprintf("the value of JSON of the value"))
	}
	return doc, nil
}

// AppendJSON appends the value of JSON of v, a value of the type t, as
// ToJSON gives it, with two differences. It writes the members of an object
// in the order of the fields of a Struct and of the keys of a Map, where
// ToJSON puts them in the order of the text form of JSON. And t can have a
// Map whose keys are not STRING, which json_object does not take: the
// value of JSON of such a Map is an object whose keys are the strings of the
// values of JSON of the keys of the Map, such as "1" for the INT64 1 and
// the Base64 of a BYTES key.
func AppendJSON(b []byte, v types.Value, t types.Type) []byte {
	if v.IsNull() {
		return append(b, "null"...)
	}
	// The other kinds are numbers in their text forms.
	switch v.Kind() {
	case types.String, types.UUID, types.Timestamp, types.Date, types.Interval:
		return appendString(b, Format(v, t))
	case types.Bytes:
		return appendString(b, base64.StdEncoding.EncodeToString([]byte(v.AsBytes())))
	case types.Array:
		b = append(b, '[')
		for i, e := range v.Elems() {
			if i > 0 {
				b = append(b, ',')
			}
			b = AppendJSON(b, e, t.Elem())
		}
		return append(b, ']')
	case types.Struct:
		b = append(b, '{')
		for i, f := range t.Fields() {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(appendString(b, f.Name), ':')
			b = AppendJSON(b, v.Fields()[i], f.Type)
		}
		return append(b, '}')
	case types.Map:
		b = append(b, '{')
		for i := range v.Entries() {
			if i > 0 {
				b = append(b, ',')
			}
			key, value := v.Entry(i)
			b = append(appendString(b, mapKey(key, t.Key())), ':')
			b = AppendJSON(b, value, t.Value())
		}
		return append(b, '}')
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.JSON, types.Nominal:
	}
	return append(b, Format(v, t)...)
}

// mapKey returns the key of a member of an object for the key k of a Map,
// whose type is t: the content of the string of JSON of k, or the text of
// its number or its true or false.
func mapKey(k types.Value, t types.Type) string {
	// The other kinds are strings in their text forms, numbers, or true and
	// false: Format gives each.
	switch k.Kind() {
	case types.String:
		return k.AsString()
	case types.Bytes:
		return base64.StdEncoding.EncodeToString([]byte(k.AsBytes()))
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON,
		types.Array, types.Struct, types.Map, types.Nominal:
	}
	return Format(k, t)
}

// appendString appends s, which is valid UTF-8, as a string of JSON.
func appendString(b []byte, s string) []byte {
	b, err := jsontext.AppendQuote(b, s)
	if err != nil {
		// Precondition: callers pass valid UTF-8 STRING values and text forms;
		// wirevalue.Decode*, cast.Parse, and Type.Check reject invalid UTF-8.
		// AppendQuote fails only on a string that is not valid UTF-8.
		panic("cast: a string of JSON is not valid UTF-8: " + err.Error())
	}
	return b
}

// FromJSON returns the value of the type t that doc, a JSON document, writes.
// t has a value of JSON: no Map in it has keys other than STRING. It fails with
// TYPE_MISMATCH when t is the zero Type or an unresolved nominal type. It fails
// with INVALID_VALUE when doc is not a valid JSON document, a value of JSON has
// another kind than its type takes, an object has a key that no field of its
// Struct has or lacks a field that does not allow NULL, or a string is not in
// the form of its type. It fails with VALUE_OUT_OF_RANGE when a type does not
// hold the number or the value of a string. The message names the place of the
// value by positions and by the names of the fields.
func FromJSON(doc string, t types.Type) (types.Value, error) {
	dec := jsontext.NewDecoder(bytes.NewBufferString(doc), jsontext.AllowDuplicateNames(true))
	v, err := fromJSON(dec, t)
	if err != nil {
		return types.Value{}, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return types.Value{}, invalidJSONDoc()
	}
	return v, nil
}

// jsonKinds names the kinds of the values of JSON in the messages.
var jsonKinds = map[jsontext.Kind]dberr.Msg{
	jsontext.KindNull:        dberr.Sprintf("null"),
	jsontext.KindFalse:       dberr.Sprintf("a boolean"),
	jsontext.KindTrue:        dberr.Sprintf("a boolean"),
	jsontext.KindString:      dberr.Sprintf("a string"),
	jsontext.KindNumber:      dberr.Sprintf("a number"),
	jsontext.KindBeginObject: dberr.Sprintf("an object"),
	jsontext.KindBeginArray:  dberr.Sprintf("an array"),
}

// fromJSON reads the next value of dec as a value of the type t.
func fromJSON(dec *jsontext.Decoder, t types.Type) (types.Value, error) {
	k := dec.PeekKind()
	switch k {
	case jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
		return types.Value{}, invalidJSONDoc()
	case jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue,
		jsontext.KindString, jsontext.KindNumber,
		jsontext.KindBeginObject, jsontext.KindBeginArray:
	}
	if t.Kind() == 0 {
		return types.Value{}, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the type %s has no value of JSON", dberr.IdentOf(t)))
	}
	switch {
	case t.Kind() == types.JSON && (k != jsontext.KindNull || !t.Nullable()):
		raw, err := dec.ReadValue()
		if err != nil {
			return types.Value{}, invalidJSONDoc()
		}
		doc, perr := jsonvalue.Parse(string(raw))
		if perr != nil {
			return types.Value{}, types.ValueError(perr)
		}
		return types.JSONValue(doc), nil
	case k == jsontext.KindNull:
		if err := dec.SkipValue(); err != nil {
			return types.Value{}, invalidJSONDoc()
		}
		if !t.Nullable() {
			return types.Value{}, notTaken(k, t)
		}
		return types.Null(), nil
	}
	if t.Kind() == types.Nominal {
		vt := t.ValueType()
		if vt.Kind() == 0 {
			return types.Value{}, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the unresolved nominal type %s has no value of JSON", dberr.IdentOf(t)))
		}
		v, err := fromJSON(dec, vt)
		if err != nil {
			return types.Value{}, err
		}
		return v, types.CheckTenantValue(t, v)
	}
	switch t.Kind() {
	case types.Bool:
		if k != jsontext.KindTrue && k != jsontext.KindFalse {
			return types.Value{}, notTaken(k, t)
		}
		if err := dec.SkipValue(); err != nil {
			return types.Value{}, invalidJSONDoc()
		}
		return types.BoolValue(k == jsontext.KindTrue), nil
	case types.Int64, types.Uint64, types.Decimal, types.Float64:
		if k != jsontext.KindNumber {
			return types.Value{}, notTaken(k, t)
		}
		tok, err := dec.ReadToken()
		if err != nil {
			return types.Value{}, invalidJSONDoc()
		}
		return jsonNumber(tok.String(), t)
	case types.String, types.UUID, types.Timestamp, types.Date, types.Interval, types.Bytes:
		if k != jsontext.KindString {
			return types.Value{}, notTaken(k, t)
		}
		tok, err := dec.ReadToken()
		if err != nil {
			return types.Value{}, invalidJSONDoc()
		}
		if t.Kind() == types.Bytes {
			return base64Bytes(tok.String())
		}
		return Parse(tok.String(), t.NonNull())
	case types.Array:
		if k != jsontext.KindBeginArray {
			return types.Value{}, notTaken(k, t)
		}
		return jsonArray(dec, t)
	case types.Struct, types.Map:
		if k != jsontext.KindBeginObject {
			return types.Value{}, notTaken(k, t)
		}
		if t.Kind() == types.Map {
			return jsonMap(dec, t)
		}
		return jsonStruct(dec, t)
	case types.JSON, types.Nominal:
	}
	// Invariant: t.Kind() == 0, types.JSON, and types.Nominal are handled
	// above, and the switch covers every other valid types.Kind.
	panic(fmt.Sprintf("cast: the type %s has no value of JSON", t))
}

// invalidJSONDoc returns INVALID_VALUE without quoting the input bytes.
func invalidJSONDoc() error {
	return dberr.New(reasons.InvalidValue, "the text is not a valid JSON document")
}

// notTaken returns the INVALID_VALUE error of a value of JSON of the kind k,
// which the type t does not take.
func notTaken(k jsontext.Kind, t types.Type) error {
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the value of JSON is %s, which the type %s does not take", jsonKinds[k], dberr.IdentOf(t)))
}

// jsonNumber returns the number text, in the form of JSON, as a value of the
// numeric type t: exactly, or the nearest FLOAT64.
func jsonNumber(text string, t types.Type) (types.Value, error) {
	n, err := numeric.ParseNumber(text)
	if err != nil {
		return types.Value{}, types.ValueError(err)
	}
	switch t.Kind() {
	case types.Int64:
		i, err := n.Int64()
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Int64Value(i), nil
	case types.Uint64:
		u, err := n.Uint64()
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Uint64Value(u), nil
	case types.Decimal:
		d, err := n.Decimal(t.Precision(), t.Scale())
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.DecimalValue(d), nil
	case types.Float64:
		f, err := n.Float64()
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Float64Value(f), nil
	case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
	}
	// Precondition: fromJSON calls jsonNumber only for Int64, Uint64, Decimal,
	// or Float64.
	panic(fmt.Sprintf("cast: the type %s is not numeric", t))
}

// base64Bytes returns the BYTES that s writes in Base64, with the standard
// alphabet and the padding = of RFC 4648.
func base64Bytes(s string) (types.Value, error) {
	// The decoder skips the ends of lines, which the form does not have.
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil || strings.ContainsAny(s, "\r\n") {
		return types.Value{}, dberr.New(reasons.InvalidValue, "the string of JSON is not Base64 with the standard alphabet and the padding =, the form of BYTES")
	}
	return types.BytesValue(string(b)), nil
}

// jsonArray reads an array, whose '[' is next in dec, as a value of the
// Array type t.
func jsonArray(dec *jsontext.Decoder, t types.Type) (types.Value, error) {
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	var elems []types.Value
	for i := 1; dec.PeekKind() != jsontext.KindEndArray; i++ {
		e, err := fromJSON(dec, t.Elem())
		if err != nil {
			return types.Value{}, within(err, dberr.Sprintf("the element %d of the array", i))
		}
		elems = append(elems, e)
	}
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	return types.ArrayValue(elems), nil
}

// jsonMap reads an object, whose '{' is next in dec, as a value of the Map
// type t, whose keys are STRING.
func jsonMap(dec *jsontext.Decoder, t types.Type) (types.Value, error) {
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	var keys, values []types.Value
	for i := 1; dec.PeekKind() != jsontext.KindEndObject; i++ {
		tok, err := dec.ReadToken()
		if err != nil || tok.Kind() != jsontext.KindString {
			return types.Value{}, invalidJSONDoc()
		}
		// The token holds the key only until the next read.
		k := types.StringValue(tok.String())
		if err := types.CheckTenantValue(t.Key(), k); err != nil {
			return types.Value{}, within(err, dberr.Sprintf("the key of the member %d of the object", i))
		}
		v, err := fromJSON(dec, t.Value())
		if err != nil {
			return types.Value{}, within(err, dberr.Sprintf("the value of the member %d of the object", i))
		}
		keys = append(keys, k)
		values = append(values, v)
	}
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	return types.MapValue(keys, values)
}

// jsonStruct reads an object, whose '{' is next in dec, as a value of the
// Struct type t.
func jsonStruct(dec *jsontext.Decoder, t types.Type) (types.Value, error) {
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	fields := t.Fields()
	values := make([]types.Value, len(fields))
	seen := make([]bool, len(fields))
	for i := 1; dec.PeekKind() != jsontext.KindEndObject; i++ {
		tok, err := dec.ReadToken()
		if err != nil || tok.Kind() != jsontext.KindString {
			return types.Value{}, invalidJSONDoc()
		}
		pos := fieldIndex(fields, tok.String())
		if pos < 0 {
			return types.Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the member %d of the object has a key that no field of the type %s has", i, dberr.IdentOf(t)))
		}
		if values[pos], err = fromJSON(dec, fields[pos].Type); err != nil {
			fn, _ := t.FieldName(pos)
			return types.Value{}, within(err, dberr.Sprintf("the field %s", dberr.IdentOf(fn)))
		}
		seen[pos] = true
	}
	if _, err := dec.ReadToken(); err != nil {
		return types.Value{}, invalidJSONDoc()
	}
	for i, f := range fields {
		if !seen[i] && !f.Type.Nullable() {
			fn, _ := t.FieldName(i)
			return types.Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the object has no key of the field %s, which does not allow NULL", dberr.IdentOf(fn)))
		}
	}
	return types.StructValue(values), nil
}

// fieldIndex returns the position of the field with the name name, or -1.
func fieldIndex(fields []types.Field, name string) int {
	for i, f := range fields {
		if f.Name == name {
			return i
		}
	}
	return -1
}

// within returns err, an error of a part of a value, with place, which
// names the part, in front of its message. It keeps the reason and the
// metadata of err.
func within(err error, place dberr.Msg) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return fmt.Errorf("%s: %w", place, err)
	}
	return e.WithinMsg(place)
}
