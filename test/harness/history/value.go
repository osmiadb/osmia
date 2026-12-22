package history

import (
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"
)

// Value is a value of a parameter or of a row. Exactly one of its members is
// set. Each member holds the value in a form that a reader of the history
// can check by hand:
//
//   - Null, Bool, Int64, Uint64, Float64, and String hold the value. A
//     Float64 of -0 is a value that the load sends: the server keeps it as
//     0.
//   - Decimal holds a text of DECIMAL, such as "-12.30". A parameter can
//     have any text that the server reads, and a value of a row has as many
//     digits after the point as the scale of its column.
//   - Bytes holds the bytes in lowercase hexadecimal.
//   - UUID holds the lowercase standard form.
//   - Timestamp holds the instant in RFC 3339 in UTC, with a fraction of up to
//     nine digits and without zeros at its end, such as
//     "2026-01-15T09:00:00.5Z". A parameter can have a part of a
//     microsecond, which the server cuts.
//   - Date and Interval hold the text forms of DATE and INTERVAL, such as
//     "2026-01-15" and "1 day 2 hours".
//   - JSON holds the text of a JSON document. A value of a row has the text
//     form of JSON.
//   - Array and Struct hold the elements and the fields in their order, and
//     Map the entries. A value of a row has the entries in the order of the
//     keys.
//   - Omitted says that the request leaves the parameter out: the params
//     of the request have no key of its name. Only a parameter has it.
type Value struct {
	Omitted   bool        `json:"omitted,omitzero"`
	Null      bool        `json:"null,omitzero"`
	Bool      *bool       `json:"bool,omitzero"`
	Int64     *int64      `json:"int64,omitzero"`
	Uint64    *uint64     `json:"uint64,omitzero"`
	Float64   *float64    `json:"float64,omitzero"`
	Decimal   *string     `json:"decimal,omitzero"`
	String    *string     `json:"string,omitzero"`
	Bytes     *string     `json:"bytes,omitzero"`
	UUID      *string     `json:"uuid,omitzero"`
	Timestamp *string     `json:"timestamp,omitzero"`
	Date      *string     `json:"date,omitzero"`
	Interval  *string     `json:"interval,omitzero"`
	JSON      *string     `json:"json,omitzero"`
	Array     *[]Value    `json:"array,omitzero"`
	Struct    *[]Value    `json:"struct,omitzero"`
	Map       *[]MapEntry `json:"map,omitzero"`
}

// MapEntry is an entry of a value of a Map.
type MapEntry struct {
	Key   Value `json:"key"`
	Value Value `json:"value"`
}

// The functions below return values of the kinds of their names.
func NullValue() Value               { return Value{Null: true} }
func OmittedValue() Value            { return Value{Omitted: true} }
func BoolValue(v bool) Value         { return Value{Bool: &v} }
func Int64Value(v int64) Value       { return Value{Int64: &v} }
func Uint64Value(v uint64) Value     { return Value{Uint64: &v} }
func Float64Value(v float64) Value   { return Value{Float64: &v} }
func DecimalValue(text string) Value { return Value{Decimal: &text} }
func StringValue(v string) Value     { return Value{String: &v} }
func BytesValue(v []byte) Value {
	text := hex.EncodeToString(v)
	return Value{Bytes: &text}
}
func UUIDValue(text string) Value { return Value{UUID: &text} }
func JSONValue(text string) Value { return Value{JSON: &text} }
func ArrayValue(elems ...Value) Value {
	if elems == nil {
		elems = []Value{}
	}
	return Value{Array: &elems}
}

func StructValue(fields ...Value) Value {
	if fields == nil {
		fields = []Value{}
	}
	return Value{Struct: &fields}
}

func MapValue(entries ...MapEntry) Value {
	if entries == nil {
		entries = []MapEntry{}
	}
	return Value{Map: &entries}
}

// DateText returns the value of the text form of a DATE, and IntervalText
// the value of the text form of an INTERVAL. The caller gives the text form
// that the types of the DB write.
func DateText(text string) Value     { return Value{Date: &text} }
func IntervalText(text string) Value { return Value{Interval: &text} }

// TimestampValue returns the TIMESTAMP of the instant sec seconds and nsec
// nanoseconds after the Unix epoch.
func TimestampValue(sec int64, nsec int32) Value {
	text := time.Unix(sec, int64(nsec)).UTC().Format(time.RFC3339Nano)
	return Value{Timestamp: &text}
}

// ParseTimestamp returns the instant of the text of Value.Timestamp.
func ParseTimestamp(text string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("a TIMESTAMP is not in RFC 3339: %w", err)
	}
	return t, nil
}

// IsOmitted reports whether v is a parameter that the request leaves out.
func (v Value) IsOmitted() bool { return v.Omitted && v.Members() == 1 }

// IsNull reports whether v is NULL.
func (v Value) IsNull() bool { return v.Null && v.Members() == 1 }

// Members returns the number of the members of v that are set.
func (v Value) Members() int {
	n := 0
	for _, set := range []bool{
		v.Omitted, v.Null, v.Bool != nil, v.Int64 != nil, v.Uint64 != nil, v.Float64 != nil, v.Decimal != nil,
		v.String != nil, v.Bytes != nil, v.UUID != nil, v.Timestamp != nil, v.Date != nil,
		v.Interval != nil, v.JSON != nil, v.Array != nil, v.Struct != nil, v.Map != nil,
	} {
		if set {
			n++
		}
	}
	return n
}

// RowText returns the values of a row as a text: the JSON of the values,
// which the history also has.
func RowText(row []Value) string {
	b, err := json.Marshal(row, json.Deterministic(true))
	if err != nil {
		return fmt.Sprintf("<%v>", err)
	}
	return string(b)
}

// RowSet returns the rows as a sorted list of their texts, so that two
// results with the same rows in any order give equal lists.
func RowSet(rows [][]Value) []string {
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = RowText(row)
	}
	slices.Sort(out)
	return out
}
