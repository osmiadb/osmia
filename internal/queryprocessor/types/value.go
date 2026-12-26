package types

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Value is one value of SQL. The zero Value is NULL.
//
// Value has no String method, so that a value of the data does not reach the
// text of an error or a log line through fmt.
type Value struct {
	kind Kind
	// scale is the scale of a DECIMAL.
	scale uint8
	// i holds BOOL (0 or 1), INT64, UINT64, the bits of FLOAT64, the
	// microseconds of TIMESTAMP and INTERVAL, the days of DATE, the lower
	// 64 bits of the coefficient of DECIMAL times its sign, and the first 8
	// bytes of UUID. j holds the upper 64 bits of the DECIMAL, and the last
	// 8 bytes of UUID.
	i, j uint64
	// s holds STRING, BYTES, and the text form of JSON.
	s string
	// elems holds the elements of an Array, the values of the fields of a
	// Struct, and the keys and the values of a Map: the key of each entry,
	// and then its value, with the keys in their order.
	elems []Value
}

// Null returns NULL.
func Null() Value { return Value{} }

// BoolValue returns the BOOL value v.
func BoolValue(v bool) Value {
	if v {
		return Value{kind: Bool, i: 1}
	}
	return Value{kind: Bool}
}

// Int64Value returns the INT64 value v.
func Int64Value(v int64) Value { return Value{kind: Int64, i: uint64(v)} }

// Uint64Value returns the UINT64 value v.
func Uint64Value(v uint64) Value { return Value{kind: Uint64, i: v} }

// Float64Value returns the FLOAT64 value f. -0.0 is 0.0. f is not NaN and
// not an infinity, which FLOAT64 does not have: a caller with a float from
// outside checks it first. Float64Value panics for them.
func Float64Value(f float64) Value {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		// Precondition: callers validate external floats with numeric.Float64 first.
		panic("types: a FLOAT64 value is NaN or an infinity")
	}
	if f == 0 {
		f = 0
	}
	return Value{kind: Float64, i: math.Float64bits(f)}
}

// DecimalValue returns the DECIMAL value d.
func DecimalValue(d decimal.Decimal) Value {
	hi, lo, _ := d.Unscaled(d.Scale())
	return Value{kind: Decimal, scale: uint8(d.Scale()), i: lo, j: uint64(hi)}
}

// StringValue returns the STRING value s. A STRING value is valid UTF-8,
// and StringValue does not check it. The encodings of the keys and the rows
// refuse a value that is not valid UTF-8.
func StringValue(s string) Value { return Value{kind: String, s: s} }

// BytesValue returns the BYTES value b.
func BytesValue(b string) Value { return Value{kind: Bytes, s: b} }

// UUIDValue returns the UUID value u.
func UUIDValue(u uuid.UUID) Value {
	return Value{kind: UUID, i: binary.BigEndian.Uint64(u[:8]), j: binary.BigEndian.Uint64(u[8:])}
}

// TimestampValue returns the TIMESTAMP value ts.
func TimestampValue(ts timeval.Timestamp) Value {
	return Value{kind: Timestamp, i: uint64(ts.Micros())}
}

// DateValue returns the DATE value d.
func DateValue(d timeval.Date) Value { return Value{kind: Date, i: uint64(int64(d.Days()))} }

// IntervalValue returns the INTERVAL value iv.
func IntervalValue(iv timeval.Interval) Value {
	return Value{kind: Interval, i: uint64(iv.Micros())}
}

// JSONValue returns the JSON value of the document d. d is the zero Doc
// only for a caller that ignored the error of the function of jsonvalue
// that made it: JSONValue panics for it, because no JSON value is empty.
func JSONValue(d jsonvalue.Doc) Value {
	if d.Text() == "" {
		// Precondition: callers pass a jsonvalue.Doc returned without error.
		panic("types: a JSON value of the zero jsonvalue.Doc")
	}
	return Value{kind: JSON, s: d.Text()}
}

// ArrayValue returns the Array value with the elements elems, in their
// order. The value keeps elems, so the caller does not change them. An
// element of an Array is not NULL, and the elements have one type: Check
// and TypeOf refuse other values.
func ArrayValue(elems []Value) Value {
	for _, e := range elems {
		e.rejectHole()
	}
	return Value{kind: Array, elems: elems}
}

// StructValue returns the Struct value whose fields have the values fields,
// in the order of the fields. The value keeps fields, so the caller does not
// change them.
func StructValue(fields []Value) Value {
	for _, f := range fields {
		f.rejectHole()
	}
	return Value{kind: Struct, elems: fields}
}

// MapValue returns the Map value with the entries of keys and values: the
// key keys[i] has the value values[i]. The value has the entries in the
// order of their keys, whatever their order in keys is. keys and values
// have the same length.
//
// MapValue fails with INVALID_VALUE when a key or a value is NULL, or two
// entries have the same key, and with TYPE_MISMATCH when a key is of a kind
// that has no order, or two keys have different kinds. The messages name
// the entries by their positions in keys, counted from 1.
func MapValue(keys, values []Value) (Value, error) {
	if len(keys) != len(values) {
		// Precondition: callers pass matching key and value slices.
		panic(fmt.Sprintf("types: MapValue of %d keys and %d values", len(keys), len(values)))
	}
	for i, k := range keys {
		switch {
		case k.IsNull():
			return Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the key of the entry %d of the Map is NULL; a key of a Map is not NULL", i+1))
		case values[i].IsNull():
			return Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the value of the entry %d of the Map is NULL; a value of a Map is not NULL, and a missing key is the value that has nothing", i+1))
		case !k.kind.Ordered():
			return Value{}, dberr.New(reasons.TypeMismatch, fmt.Sprintf("the key of the entry %d of the Map is of the kind %s, which a key of a Map does not have", i+1, k.kind))
		case k.kind != keys[0].kind:
			return Value{}, dberr.New(reasons.TypeMismatch, fmt.Sprintf("the keys of the entries 1 and %d of the Map are of the kinds %s and %s; the keys of a Map have one type", i+1, keys[0].kind, k.kind))
		}
	}
	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return Compare(keys[a], keys[b]) })
	elems := make([]Value, 0, 2*len(keys))
	for n, i := range order {
		if n > 0 && Compare(keys[order[n-1]], keys[i]) == 0 {
			return Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the entries %d and %d of the Map have the same key; a key of a Map has one value", min(order[n-1], i)+1, max(order[n-1], i)+1))
		}
		elems = append(elems, keys[i], values[i])
	}
	return Value{kind: Map, elems: elems}, nil
}

// IsNull reports whether v is NULL.
func (v Value) IsNull() bool {
	v.rejectHole()
	return v.kind == 0
}

// Kind returns the kind of v. It is the zero Kind for NULL.
func (v Value) Kind() Kind {
	v.rejectHole()
	return v.kind
}

// AsBool returns the truth value of v. It panics when v is not a BOOL value,
// and so does each other As method for a value of another kind.
func (v Value) AsBool() bool {
	v.must(Bool)
	return v.i != 0
}

// AsInt64 returns the integer of an INT64 value.
func (v Value) AsInt64() int64 {
	v.must(Int64)
	return int64(v.i)
}

// AsUint64 returns the integer of a UINT64 value.
func (v Value) AsUint64() uint64 {
	v.must(Uint64)
	return v.i
}

// AsFloat64 returns the number of a FLOAT64 value.
func (v Value) AsFloat64() float64 {
	v.must(Float64)
	return math.Float64frombits(v.i)
}

// AsDecimal returns the number of a DECIMAL value.
func (v Value) AsDecimal() decimal.Decimal {
	v.must(Decimal)
	d, _ := decimal.FromUnscaled(int64(v.j), v.i, int(v.scale))
	return d
}

// AsString returns the string of a STRING value.
func (v Value) AsString() string {
	v.must(String)
	return v.s
}

// AsBytes returns the bytes of a BYTES value.
func (v Value) AsBytes() string {
	v.must(Bytes)
	return v.s
}

// AsUUID returns the UUID of a UUID value.
func (v Value) AsUUID() uuid.UUID {
	v.must(UUID)
	var u uuid.UUID
	binary.BigEndian.PutUint64(u[:8], v.i)
	binary.BigEndian.PutUint64(u[8:], v.j)
	return u
}

// AsTimestamp returns the instant of a TIMESTAMP value.
func (v Value) AsTimestamp() timeval.Timestamp {
	v.must(Timestamp)
	ts, _ := timeval.TimestampFromMicros(int64(v.i))
	return ts
}

// AsDate returns the day of a DATE value.
func (v Value) AsDate() timeval.Date {
	v.must(Date)
	d, _ := timeval.DateFromDays(int64(v.i))
	return d
}

// AsInterval returns the length of an INTERVAL value.
func (v Value) AsInterval() timeval.Interval {
	v.must(Interval)
	iv, _ := timeval.IntervalFromMicros(int64(v.i))
	return iv
}

// AsJSON returns the text form of a JSON value.
func (v Value) AsJSON() string {
	v.must(JSON)
	return v.s
}

// Elems returns the elements of an Array value. The caller does not change
// them.
func (v Value) Elems() []Value {
	v.must(Array)
	return v.elems
}

// Fields returns the values of the fields of a Struct value, in the order
// of the fields. The caller does not change them.
func (v Value) Fields() []Value {
	v.must(Struct)
	return v.elems
}

// Entries returns the number of the entries of a Map value.
func (v Value) Entries() int {
	v.must(Map)
	return len(v.elems) / 2
}

// Entry returns the entry i of a Map value, counted from 0 in the order of
// the keys.
func (v Value) Entry(i int) (key, value Value) {
	v.must(Map)
	return v.elems[2*i], v.elems[2*i+1]
}

// Len returns the length of v: the bytes of a STRING or a BYTES, the bytes
// of the text form of a JSON, and the number of the elements of an Array,
// of the fields of a Struct, or of the keys and the values of a Map. It is 0
// for NULL and for the other kinds, whose values have a fixed size.
func (v Value) Len() int {
	v.rejectHole()
	if v.kind.IsComposite() {
		return len(v.elems)
	}
	return len(v.s)
}

// must panics when v does not have the kind k.
func (v Value) must(k Kind) {
	v.rejectHole()
	if v.kind != k {
		// Precondition: callers invoke each accessor only on a Value of kind k.
		panic(fmt.Sprintf("types: a value of the kind %s is used as a value of the kind %s", v.kindName(), k))
	}
}

// kindName returns the name of the kind of v, or "NULL".
func (v Value) kindName() string {
	if v.IsNull() {
		return "NULL"
	}
	return v.kind.String()
}

// Compare returns -1, 0, or +1 when a is less than, equal to, or greater
// than b. a and b are not NULL, have the same kind, and that kind has an
// order: Compare panics otherwise. FALSE is less than TRUE, STRING and BYTES
// values compare as bytes, and UUID values as unsigned 128-bit integers.
// This order is the order of the encodings of the values in a key.
func Compare(a, b Value) int {
	a.rejectHole()
	b.rejectHole()
	if a.kind != b.kind || !a.kind.Ordered() {
		// Precondition: callers compare non-NULL values of the same ordered kind.
		panic(fmt.Sprintf("types: compare a value of the kind %s with a value of the kind %s", a.kindName(), b.kindName()))
	}
	// The check above refuses the kinds without an order.
	switch a.kind {
	case Bool, Uint64:
		return cmp.Compare(a.i, b.i)
	case Int64, Timestamp, Date, Interval:
		return cmp.Compare(int64(a.i), int64(b.i))
	case Float64:
		return cmp.Compare(math.Float64frombits(a.i), math.Float64frombits(b.i))
	case Decimal:
		return a.AsDecimal().Compare(b.AsDecimal())
	case String, Bytes:
		return cmp.Compare(a.s, b.s)
	case UUID:
		if c := cmp.Compare(a.i, b.i); c != 0 {
			return c
		}
		return cmp.Compare(a.j, b.j)
	case JSON, Array, Struct, Map, Nominal:
	}
	// Invariant: a.kind.Ordered() above admits only the 11 scalar kinds handled
	// in the switch.
	panic(fmt.Sprintf("types: compare values of the kind %s", a.kind))
}
