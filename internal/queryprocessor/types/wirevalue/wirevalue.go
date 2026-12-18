// Package wirevalue converts the values of SQL to and from the Values of
// osmia.v1, the form in which they cross the API.
//
// Encode writes a value of a type. DecodeUntyped reads a value whose type
// the value gives, as the server reads a parameter of a statement.
// DecodeTyped reads a value of a known type, as a client reads a value of a
// column of a result. Both decoders read each kind in one way, and check each
// value as its type says. They fail with a *dberr.Error, with the reason of
// the check:
//
//   - INVALID_VALUE for a text of a UUID, a DECIMAL, or a JSON that is not
//     in its form, for a date that does not exist, for an INTERVAL whose
//     nanos are not from -999999999 to 999999999 with the sign of its
//     seconds, or that has a part of a microsecond, for a NULL as an element
//     of an Array or as a key or a value of a Map, for a Map with a key
//     twice, and for a value that nests more than types.MaxDepth levels, as
//     no type does.
//   - VALUE_OUT_OF_RANGE for a FLOAT64 that is NaN or an infinity, for a
//     DECIMAL of more than 38 digits, or of more digits than its type, and
//     for a TIMESTAMP, a DATE, or an INTERVAL outside the range of its type.
//   - TYPE_MISMATCH for a Map whose keys have different types or a type
//     without an order, and, in DecodeTyped, for a value of another kind
//     than its type, or a Struct with another number of fields.
//   - INVALID_REQUEST for a value with no kind, and UNIMPLEMENTED for a kind
//     that this version does not know.
//
// The error of a part of a value names the part in front of the message,
// such as "the element 2 of the Array", and keeps the reason and the
// metadata. A TIMESTAMP is cut to whole microseconds. A Map takes its entries
// in any order, and keeps them in the order of the keys.
package wirevalue

import (
	"errors"
	"fmt"
	"math/bits"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// Encode returns v, a value of the type t, as a Value of osmia.v1. A value
// has the kind of the values of its type: a REF has the kind of its key, and
// a value of a Nominal type the kind of its base type. A DECIMAL has the
// digits of the scale of its type, or its own scale when its type is not
// known.
func Encode(v types.Value, t types.Type) *osmiav1.Value {
	t = t.ValueType()
	if v.IsNull() {
		return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
	}
	// A Nominal value has the kind of its base type, which ValueType gave.
	//exhaustive:ignore
	switch v.Kind() {
	case types.Bool:
		return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: v.AsBool()}}
	case types.Int64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: v.AsInt64()}}
	case types.Uint64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: v.AsUint64()}}
	case types.Float64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: v.AsFloat64()}}
	case types.Decimal:
		scale := v.AsDecimal().Scale()
		if t.Kind() == types.Decimal {
			scale = t.Scale()
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: v.AsDecimal().Format(scale)}}
	case types.String:
		return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: v.AsString()}}
	case types.Bytes:
		return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte(v.AsBytes())}}
	case types.UUID:
		return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: v.AsUUID().String()}}
	case types.Timestamp:
		sec, nsec := v.AsTimestamp().Unix()
		return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: sec, Nanos: nsec}}}
	case types.Date:
		y, m, d := v.AsDate().Civil()
		return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: int32(y), Month: int32(m), Day: int32(d)}}}
	case types.Interval:
		micros := v.AsInterval().Micros()
		return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Seconds: micros / 1e6, Nanos: int32(micros%1e6) * 1000}}}
	case types.JSON:
		return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: v.AsJSON()}}
	case types.Array:
		out := make([]*osmiav1.Value, len(v.Elems()))
		for i, e := range v.Elems() {
			out[i] = Encode(e, t.Elem())
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: out}}}
	case types.Struct:
		out := make([]*osmiav1.Value, len(v.Fields()))
		for i, f := range v.Fields() {
			out[i] = Encode(f, t.Fields()[i].Type)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: out}}}
	case types.Map:
		out := make([]*osmiav1.MapEntry, v.Entries())
		for i := range out {
			k, e := v.Entry(i)
			out[i] = &osmiav1.MapEntry{Key: Encode(k, t.Key()), Value: Encode(e, t.Value())}
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: out}}}
	}
	panic(fmt.Sprintf("wirevalue: a value has the kind %s, which has no Value of osmia.v1", v.Kind()))
}

// DecodeUntyped returns v as a Value. The type of the value comes from v: a
// Value with null is NULL, and the type of a part of an Array, a Struct, or
// a Map comes from the part.
func DecodeUntyped(v *osmiav1.Value) (types.Value, error) {
	return decode(v, opt.None[types.Type](), 0)
}

// DecodeTyped returns v as a value of the type t. A Value with null is NULL.
// An unresolved Nominal type, which has no base type, takes a value of any
// kind that has an order.
func DecodeTyped(v *osmiav1.Value, t types.Type) (types.Value, error) {
	return decode(v, opt.Some(t), 0)
}

// decode returns v as a value of the type want, or of the type that v gives
// when want holds none. depth is the number of the Arrays, Structs, and Maps
// that hold v.
func decode(v *osmiav1.Value, want opt.Val[types.Type], depth int) (types.Value, error) {
	kind, err := kindOf(v)
	switch {
	case err != nil:
		return types.Value{}, err
	case kind == 0:
		return types.Null(), nil
	}
	t, typed := want.Get()
	if typed {
		if t, err = resolve(kind, t); err != nil {
			return types.Value{}, err
		}
	}
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_BoolValue:
		return types.BoolValue(k.BoolValue), nil
	case *osmiav1.Value_Int64Value:
		return types.Int64Value(k.Int64Value), nil
	case *osmiav1.Value_Uint64Value:
		return types.Uint64Value(k.Uint64Value), nil
	case *osmiav1.Value_Float64Value:
		f, err := numeric.Float64(k.Float64Value)
		if err != nil {
			return types.Value{}, checkError(err)
		}
		return types.Float64Value(f), nil
	case *osmiav1.Value_DecimalValue:
		d, err := decimal.Parse(k.DecimalValue)
		if err != nil {
			return types.Value{}, checkError(err)
		}
		if typed && t.Kind() == types.Decimal && !d.FitsIn(t.Precision(), t.Scale()) {
			return types.Value{}, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the DECIMAL has more digits than DECIMAL(%d, %d), its type", t.Precision(), t.Scale()))
		}
		return types.DecimalValue(d), nil
	case *osmiav1.Value_StringValue:
		return types.StringValue(k.StringValue), nil
	case *osmiav1.Value_BytesValue:
		return types.BytesValue(string(k.BytesValue)), nil
	case *osmiav1.Value_UuidValue:
		u, err := uuidvalue.Parse(k.UuidValue)
		if err != nil {
			return types.Value{}, checkError(err)
		}
		return types.UUIDValue(u), nil
	case *osmiav1.Value_TimestampValue:
		ts, err := timeval.TimestampFromUnix(k.TimestampValue.GetSeconds(), k.TimestampValue.GetNanos())
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case *osmiav1.Value_DateValue:
		d, err := timeval.DateFromCivil(int64(k.DateValue.GetYear()), int64(k.DateValue.GetMonth()), int64(k.DateValue.GetDay()))
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case *osmiav1.Value_IntervalValue:
		iv, err := interval(k.IntervalValue)
		if err != nil {
			return types.Value{}, err
		}
		return types.IntervalValue(iv), nil
	case *osmiav1.Value_JsonValue:
		text, err := jsonvalue.Parse(k.JsonValue)
		if err != nil {
			return types.Value{}, checkError(err)
		}
		return types.JSONValue(text), nil
	case *osmiav1.Value_ArrayValue:
		if err := nestable(depth); err != nil {
			return types.Value{}, err
		}
		elem := opt.None[types.Type]()
		if typed {
			elem = opt.Some(t.Elem())
		}
		elems := make([]types.Value, len(k.ArrayValue.GetValues()))
		for i, e := range k.ArrayValue.GetValues() {
			x, err := decode(e, elem, depth+1)
			if err == nil && x.IsNull() {
				err = dberr.New(reasons.InvalidValue, "it is NULL; an Array has no NULL element, and an empty Array is the value that has nothing")
			}
			if err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the element %d of the Array", i+1))
			}
			elems[i] = x
		}
		return types.ArrayValue(elems), nil
	case *osmiav1.Value_StructValue:
		if err := nestable(depth); err != nil {
			return types.Value{}, err
		}
		fs := k.StructValue.GetFields()
		if typed && len(fs) != len(t.Fields()) {
			return types.Value{}, dberr.New(reasons.TypeMismatch, fmt.Sprintf("the Struct has %d fields, and its type has %d", len(fs), len(t.Fields())))
		}
		fields := make([]types.Value, len(fs))
		for i, f := range fs {
			field := opt.None[types.Type]()
			if typed {
				field = opt.Some(t.Fields()[i].Type)
			}
			x, err := decode(f, field, depth+1)
			if err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the field %d of the Struct", i+1))
			}
			fields[i] = x
		}
		return types.StructValue(fields), nil
	case *osmiav1.Value_MapValue:
		if err := nestable(depth); err != nil {
			return types.Value{}, err
		}
		key, value := opt.None[types.Type](), opt.None[types.Type]()
		if typed {
			key, value = opt.Some(t.Key()), opt.Some(t.Value())
		}
		entries := k.MapValue.GetEntries()
		keys, values := make([]types.Value, len(entries)), make([]types.Value, len(entries))
		for i, e := range entries {
			var err error
			if keys[i], err = decode(e.GetKey(), key, depth+1); err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the key of the entry %d of the Map", i+1))
			}
			if values[i], err = decode(e.GetValue(), value, depth+1); err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the value of the entry %d of the Map", i+1))
			}
		}
		return types.MapValue(keys, values)
	}
	panic(fmt.Sprintf("wirevalue: kindOf gave the kind %s to a Value that decode does not read", kind))
}

// kindOf returns the kind of the value v, or 0 when v is NULL. It fails
// with INVALID_REQUEST when v has no kind, and with UNIMPLEMENTED when v has
// a kind that this version does not know.
func kindOf(v *osmiav1.Value) (types.Kind, error) {
	switch v.GetKind().(type) {
	case *osmiav1.Value_Null:
		return 0, nil
	case *osmiav1.Value_BoolValue:
		return types.Bool, nil
	case *osmiav1.Value_Int64Value:
		return types.Int64, nil
	case *osmiav1.Value_Uint64Value:
		return types.Uint64, nil
	case *osmiav1.Value_Float64Value:
		return types.Float64, nil
	case *osmiav1.Value_DecimalValue:
		return types.Decimal, nil
	case *osmiav1.Value_StringValue:
		return types.String, nil
	case *osmiav1.Value_BytesValue:
		return types.Bytes, nil
	case *osmiav1.Value_UuidValue:
		return types.UUID, nil
	case *osmiav1.Value_TimestampValue:
		return types.Timestamp, nil
	case *osmiav1.Value_DateValue:
		return types.Date, nil
	case *osmiav1.Value_IntervalValue:
		return types.Interval, nil
	case *osmiav1.Value_JsonValue:
		return types.JSON, nil
	case *osmiav1.Value_ArrayValue:
		return types.Array, nil
	case *osmiav1.Value_StructValue:
		return types.Struct, nil
	case *osmiav1.Value_MapValue:
		return types.Map, nil
	case nil:
		return 0, dberr.New(reasons.InvalidRequest, "it has no value")
	}
	field := v.ProtoReflect().WhichOneof(v.ProtoReflect().Descriptor().Oneofs().ByName("kind")).Name()
	//msgcheck:allow the field is a name of the schema of osmia.v1
	return 0, dberr.New(reasons.Unimplemented, fmt.Sprintf("it is a %s, which this version does not build", field))
}

// resolve returns the type whose values a value of the kind k of the type t
// is: the base type of a Nominal type, and t for the other types. An
// unresolved Nominal type, which has no base type, takes a value of any
// ordered kind, and resolve returns the zero Type for it. It fails with
// TYPE_MISMATCH when the value does not have the kind of the type.
func resolve(k types.Kind, t types.Type) (types.Type, error) {
	if t.Kind() == types.Nominal {
		base, ok := t.BaseType()
		if !ok && k.Ordered() {
			return types.Type{}, nil
		}
		t = base
	}
	if t.Kind() != k {
		return types.Type{}, dberr.New(reasons.TypeMismatch, fmt.Sprintf("it is a value of %s, and its type is not", k))
	}
	return t, nil
}

// nestable fails with INVALID_VALUE when an Array, a Struct, or a Map that
// depth others hold nests more levels than any type: more than
// types.MaxDepth.
func nestable(depth int) error {
	if depth >= types.MaxDepth {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("it nests more than %d levels of Array, Struct, and Map, the limit of the nesting of a type", types.MaxDepth))
	}
	return nil
}

// interval returns the INTERVAL of the duration d. It fails with
// INVALID_VALUE when d is not a duration of Protobuf, with nanos from
// -999999999 to 999999999 and of the sign of seconds, or has a part of a
// microsecond, and with VALUE_OUT_OF_RANGE when d does not fit the range of
// INTERVAL, which is narrower than the range of an INT64 of seconds.
func interval(d *durationpb.Duration) (timeval.Interval, error) {
	sec, nanos := d.GetSeconds(), int64(d.GetNanos())
	switch {
	case nanos <= -1e9 || nanos >= 1e9 || (sec > 0 && nanos < 0) || (sec < 0 && nanos > 0):
		return timeval.Interval{}, dberr.New(reasons.InvalidValue, "the nanos of the INTERVAL are not from -999999999 to 999999999 with the sign of its seconds")
	case nanos%1000 != 0:
		return timeval.Interval{}, dberr.New(reasons.InvalidValue, "the INTERVAL has a part of a microsecond; an INTERVAL has microseconds")
	}
	hi, lo := bits.Mul64(magnitude(sec), 1e6)
	mag, carry := bits.Add64(lo, magnitude(nanos)/1000, 0)
	if hi != 0 || carry != 0 || mag > timeval.MaxIntervalMicros {
		return timeval.Interval{}, intervalOutOfRange()
	}
	micros := int64(mag)
	if sec < 0 || nanos < 0 {
		micros = -micros
	}
	iv, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		return timeval.Interval{}, intervalOutOfRange()
	}
	return iv, nil
}

// intervalOutOfRange returns the VALUE_OUT_OF_RANGE error of an INTERVAL
// outside the range of INTERVAL.
func intervalOutOfRange() error {
	return dberr.New(reasons.ValueOutOfRange, "the INTERVAL is outside the range of INTERVAL, -315576000000 to 315576000000 seconds")
}

// magnitude returns the absolute value of n.
func magnitude(n int64) uint64 {
	if n < 0 {
		return uint64(-(n + 1)) + 1
	}
	return uint64(n)
}

// checkError returns err, the failure of the check of a value by its
// package, as an error of the DB with the reason of the failure.
func checkError(err error) error {
	var r interface{ Reason() reasons.Error }
	if errors.As(err, &r) {
		//msgcheck:allow the packages of the values write messages with positions, numbers of digits, and limits, and no value
		return dberr.New(r.Reason(), err.Error())
	}
	var j *jsonvalue.Error
	if errors.As(err, &j) {
		return j.DBError("it")
	}
	var u *uuidvalue.Error
	if errors.As(err, &u) {
		return u.DBError("it")
	}
	return err
}

// inPlace returns err, an error of a value, with place, which names the
// value, in front of its message. It keeps the reason and the metadata of
// err.
func inPlace(err error, place string) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("%s: %w", place, err)
	}
	//msgcheck:allow place names a value by its position
	return e.Within(place)
}
