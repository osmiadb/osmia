package harness

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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
	// tenant is the tenant ID of the row that a value of a query names, in
	// a statement that reads the rows of every tenant: the value of the
	// primary key of one column, or of a link, of a row of a table with a
	// tenant column. It is no part of the value in a history or in a
	// result, and only the comparisons of the query model read it
	// (sameTenant).
	tenant string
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

// TimestampValue returns the TIMESTAMP of the instant sec seconds and nsec
// nanoseconds after the Unix epoch.
func TimestampValue(sec int64, nsec int32) Value {
	text := timestampText(sec, nsec)
	return Value{Timestamp: &text}
}

// DateValue returns the DATE d.
func DateValue(d timeval.Date) Value {
	text := d.Format()
	return Value{Date: &text}
}

// IntervalValue returns the INTERVAL iv.
func IntervalValue(iv timeval.Interval) Value {
	text := iv.Format()
	return Value{Interval: &text}
}

func JSONValue(text string) Value        { return Value{JSON: &text} }
func ArrayValue(elems ...Value) Value    { return Value{Array: &elems} }
func StructValue(fields ...Value) Value  { return Value{Struct: &fields} }
func MapValue(entries ...MapEntry) Value { return Value{Map: &entries} }

// timestampText returns the text of the instant sec seconds and nsec
// nanoseconds after the Unix epoch, as Value.Timestamp holds it.
func timestampText(sec int64, nsec int32) string {
	return time.Unix(sec, int64(nsec)).UTC().Format(time.RFC3339Nano)
}

// parseTimestamp returns the instant of the text of Value.Timestamp.
func parseTimestamp(text string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("a TIMESTAMP is not in RFC 3339: %w", err)
	}
	return t, nil
}

// kind returns the kind of v, or 0 for NULL and for a value without exactly
// one member.
func (v Value) kind() types.Kind {
	if v.members() != 1 {
		return 0
	}
	switch {
	case v.Bool != nil:
		return types.Bool
	case v.Int64 != nil:
		return types.Int64
	case v.Uint64 != nil:
		return types.Uint64
	case v.Float64 != nil:
		return types.Float64
	case v.Decimal != nil:
		return types.Decimal
	case v.String != nil:
		return types.String
	case v.Bytes != nil:
		return types.Bytes
	case v.UUID != nil:
		return types.UUID
	case v.Timestamp != nil:
		return types.Timestamp
	case v.Date != nil:
		return types.Date
	case v.Interval != nil:
		return types.Interval
	case v.JSON != nil:
		return types.JSON
	case v.Array != nil:
		return types.Array
	case v.Struct != nil:
		return types.Struct
	case v.Map != nil:
		return types.Map
	}
	return 0
}

// isOmitted reports whether v is a parameter that the request leaves out.
func (v Value) isOmitted() bool { return v.Omitted && v.members() == 1 }

// isNull reports whether v is NULL.
func (v Value) isNull() bool { return v.Null && v.members() == 1 }

// members returns the number of the members of v that are set.
func (v Value) members() int {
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

// errValueForm says that a value does not have exactly one member.
var errValueForm = errors.New("a value has exactly one member, and this value has another number of them")

// proto returns v as a value of osmia.v1. It fails when v does not have
// exactly one member, or when a member does not hold a text of its form.
func (v Value) proto() (*osmiav1.Value, error) {
	if v.members() != 1 || v.Omitted {
		return nil, errValueForm
	}
	// A Value holds the value of a key for a REF.
	//exhaustive:ignore
	switch v.kind() {
	case types.Bool:
		return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: *v.Bool}}, nil
	case types.Int64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: *v.Int64}}, nil
	case types.Uint64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: *v.Uint64}}, nil
	case types.Float64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: *v.Float64}}, nil
	case types.Decimal:
		return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: *v.Decimal}}, nil
	case types.String:
		return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: *v.String}}, nil
	case types.Bytes:
		b, err := hex.DecodeString(*v.Bytes)
		if err != nil {
			return nil, fmt.Errorf("a BYTES is not in hexadecimal: %w", err)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: b}}, nil
	case types.UUID:
		return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: *v.UUID}}, nil
	case types.Timestamp:
		t, err := parseTimestamp(*v.Timestamp)
		if err != nil {
			return nil, err
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: t.Unix(), Nanos: int32(t.Nanosecond())}}}, nil
	case types.Date:
		d, err := timeval.ParseDate(*v.Date)
		if err != nil {
			return nil, fmt.Errorf("a DATE is not in its text form: %w", err)
		}
		y, m, day := d.Civil()
		return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: int32(y), Month: int32(m), Day: int32(day)}}}, nil
	case types.Interval:
		iv, err := timeval.ParseInterval(*v.Interval)
		if err != nil {
			return nil, fmt.Errorf("an INTERVAL is not in its text form: %w", err)
		}
		micros := iv.Micros()
		return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Seconds: micros / 1e6, Nanos: int32(micros%1e6) * 1000}}}, nil
	case types.JSON:
		return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: *v.JSON}}, nil
	case types.Array:
		out, err := protoValues(*v.Array)
		if err != nil {
			return nil, err
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: out}}}, nil
	case types.Struct:
		out, err := protoValues(*v.Struct)
		if err != nil {
			return nil, err
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: out}}}, nil
	case types.Map:
		out := make([]*osmiav1.MapEntry, len(*v.Map))
		for i, e := range *v.Map {
			k, err := e.Key.proto()
			if err != nil {
				return nil, err
			}
			x, err := e.Value.proto()
			if err != nil {
				return nil, err
			}
			out[i] = &osmiav1.MapEntry{Key: k, Value: x}
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: out}}}, nil
	}
	return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}, nil
}

// protoValues returns the values vs as values of osmia.v1.
func protoValues(vs []Value) ([]*osmiav1.Value, error) {
	out := make([]*osmiav1.Value, len(vs))
	for i, v := range vs {
		var err error
		if out[i], err = v.proto(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// protoParams returns the values vs of the parameters of a statement as the
// named parameters of a request: the value of $p1, $p2, and so on, in the
// order of vs. An omitted value has no key.
func protoParams(vs []Value) (map[string]*osmiav1.Value, error) {
	if len(vs) == 0 {
		return nil, nil
	}
	out := make(map[string]*osmiav1.Value, len(vs))
	for i, v := range vs {
		if v.isOmitted() {
			continue
		}
		p, err := v.proto()
		if err != nil {
			return nil, err
		}
		out["p"+strconv.Itoa(i+1)] = p
	}
	return out, nil
}

// valueOfProto returns the value v of osmia.v1, as the server sent it. It
// fails on a value without a kind, a DATE that does not exist, and an
// INTERVAL that has a part of a microsecond or that INTERVAL does not hold.
func valueOfProto(v *osmiav1.Value) (Value, error) {
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_Null:
		return NullValue(), nil
	case *osmiav1.Value_BoolValue:
		return BoolValue(k.BoolValue), nil
	case *osmiav1.Value_Int64Value:
		return Int64Value(k.Int64Value), nil
	case *osmiav1.Value_Uint64Value:
		return Uint64Value(k.Uint64Value), nil
	case *osmiav1.Value_Float64Value:
		return Float64Value(k.Float64Value), nil
	case *osmiav1.Value_DecimalValue:
		return DecimalValue(k.DecimalValue), nil
	case *osmiav1.Value_StringValue:
		return StringValue(k.StringValue), nil
	case *osmiav1.Value_BytesValue:
		return BytesValue(k.BytesValue), nil
	case *osmiav1.Value_UuidValue:
		return UUIDValue(k.UuidValue), nil
	case *osmiav1.Value_TimestampValue:
		return TimestampValue(k.TimestampValue.GetSeconds(), k.TimestampValue.GetNanos()), nil
	case *osmiav1.Value_DateValue:
		d, err := timeval.DateFromCivil(int64(k.DateValue.GetYear()), int64(k.DateValue.GetMonth()), int64(k.DateValue.GetDay()))
		if err != nil {
			return Value{}, fmt.Errorf("a DATE of the server: %w", err)
		}
		return DateValue(d), nil
	case *osmiav1.Value_IntervalValue:
		micros, err := durationMicros(k.IntervalValue)
		if err != nil {
			return Value{}, err
		}
		iv, ok := timeval.IntervalFromMicros(micros)
		if !ok {
			return Value{}, errors.New("an INTERVAL of the server is outside the range of INTERVAL")
		}
		return IntervalValue(iv), nil
	case *osmiav1.Value_JsonValue:
		return JSONValue(k.JsonValue), nil
	case *osmiav1.Value_ArrayValue:
		elems, err := valuesOfProto(k.ArrayValue.GetValues())
		if err != nil {
			return Value{}, err
		}
		return ArrayValue(elems...), nil
	case *osmiav1.Value_StructValue:
		fields, err := valuesOfProto(k.StructValue.GetFields())
		if err != nil {
			return Value{}, err
		}
		return StructValue(fields...), nil
	case *osmiav1.Value_MapValue:
		entries := make([]MapEntry, len(k.MapValue.GetEntries()))
		for i, e := range k.MapValue.GetEntries() {
			key, err := valueOfProto(e.GetKey())
			if err != nil {
				return Value{}, err
			}
			value, err := valueOfProto(e.GetValue())
			if err != nil {
				return Value{}, err
			}
			entries[i] = MapEntry{Key: key, Value: value}
		}
		return MapValue(entries...), nil
	}
	return Value{}, fmt.Errorf("a value of the kind %T, which no type has", v.GetKind())
}

// valuesOfProto returns the values vs of osmia.v1.
func valuesOfProto(vs []*osmiav1.Value) ([]Value, error) {
	out := make([]Value, len(vs))
	for i, v := range vs {
		var err error
		if out[i], err = valueOfProto(v); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// microsPerSecond is the number of microseconds in a second.
const microsPerSecond = int64(time.Second / time.Microsecond)

// durationMicros returns the microseconds of the duration d. It fails when
// d has a part of a microsecond, or more microseconds than an INT64 holds.
func durationMicros(d *durationpb.Duration) (int64, error) {
	sec, nanos := d.GetSeconds(), int64(d.GetNanos())
	if nanos%1000 != 0 {
		return 0, errors.New("an INTERVAL of the server has a part of a microsecond")
	}
	if sec > math.MaxInt64/microsPerSecond || sec < math.MinInt64/microsPerSecond {
		return 0, errors.New("an INTERVAL of the server has more microseconds than an INT64 holds")
	}
	micros, extra := sec*microsPerSecond, nanos/1000
	if extra > 0 && micros > math.MaxInt64-extra || extra < 0 && micros < math.MinInt64-extra {
		return 0, errors.New("an INTERVAL of the server has more microseconds than an INT64 holds")
	}
	return micros + extra, nil
}
