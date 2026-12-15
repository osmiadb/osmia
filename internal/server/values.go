package server

import (
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"slices"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// params returns the named parameters vs of a statement, in the order of
// their names, as the leader takes them: a Value with null is NULL, and a
// Value of another kind a value. A name that the map does not have leaves
// its parameter out. where names the statement in the messages, such as
// "the statement 2". A name that breaks the rule of the names of objects
// fails with INVALID_VALUE.
//
// It checks each value as its type says, and fails with the reason of the
// check: INVALID_VALUE for a text of a UUID, a DECIMAL, or a JSON that is
// not in its form, for a date that does not exist, for an INTERVAL with a
// part of a microsecond, for a NULL as an element of an Array or as a key
// or a value of a Map, for a Map with a key twice, and for a value that
// nests more than types.MaxDepth levels, as no type does. It fails with
// VALUE_OUT_OF_RANGE for a FLOAT64 that is NaN or an infinity, for a
// DECIMAL of more than 38 digits, and for a TIMESTAMP, a DATE, or an
// INTERVAL outside the range of its type, with TYPE_MISMATCH for a Map whose
// keys have different types or a type without an order, and with
// INVALID_REQUEST for a value with no kind. A TIMESTAMP is cut to whole
// microseconds. A Map takes its entries in any order, and keeps them in the
// order of the keys.
//
// The type of a parameter comes from its value: types.TypeOf gives it to
// bind, and the column that the parameter takes the place of gives the
// rest. The checks that need the type, such as the digits of a DECIMAL and a
// NULL in a field of a Struct, run when the statement writes the value.
func params(vs map[string]*osmiav1.Value, where string) (queryprocessor.ParamMap, error) {
	if len(vs) == 0 {
		return nil, nil
	}
	out := make(queryprocessor.ParamMap, len(vs))
	for _, name := range slices.Sorted(maps.Keys(vs)) {
		if err := types.CheckName("parameter", name); err != nil {
			return nil, err
		}
		v := vs[name]
		if _, ok := v.GetKind().(*osmiav1.Value_Null); ok {
			out[name] = bind.ParamSlot{State: bind.ParamNull, Value: types.Null()}
			continue
		}
		x, err := fromProto(v, 0)
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			//msgcheck:allow the name of a parameter follows the rule of the names of objects, which the loop checked, and where names the statement by its position
			return nil, e.Within(fmt.Sprintf("the parameter %s of %s", name, where))
		}
		if err != nil {
			return nil, err
		}
		out[name] = bind.ParamSlot{State: bind.ParamValue, Value: x}
	}
	return out, nil
}

// fromProto returns the value v of osmia.v1 as a Value. depth is the number
// of the Arrays, Structs, and Maps that hold v.
func fromProto(v *osmiav1.Value, depth int) (types.Value, error) {
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_Null:
		return types.Null(), nil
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
		elems := make([]types.Value, len(k.ArrayValue.GetValues()))
		for i, e := range k.ArrayValue.GetValues() {
			x, err := fromProto(e, depth+1)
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
		fields := make([]types.Value, len(k.StructValue.GetFields()))
		for i, f := range k.StructValue.GetFields() {
			x, err := fromProto(f, depth+1)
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
		entries := k.MapValue.GetEntries()
		keys, values := make([]types.Value, len(entries)), make([]types.Value, len(entries))
		for i, e := range entries {
			var err error
			if keys[i], err = fromProto(e.GetKey(), depth+1); err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the key of the entry %d of the Map", i+1))
			}
			if values[i], err = fromProto(e.GetValue(), depth+1); err != nil {
				return types.Value{}, inPlace(err, fmt.Sprintf("the value of the entry %d of the Map", i+1))
			}
		}
		return types.MapValue(keys, values)
	case nil:
		return types.Value{}, dberr.New(reasons.InvalidRequest, "it has no value")
	}
	field := v.ProtoReflect().WhichOneof(v.ProtoReflect().Descriptor().Oneofs().ByName("kind")).Name()
	//msgcheck:allow the field is a name of the schema of osmia.v1
	return types.Value{}, dberr.New(reasons.Unimplemented, fmt.Sprintf("it is a %s, which this server does not build", field))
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

// value returns v, a value of the type t, as a Value of osmia.v1. A REF is
// the value of its key.
func value(v types.Value, t types.Type) *osmiav1.Value {
	t = t.ValueType()
	if v.IsNull() {
		return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
	}
	// A value has the kind of the values of its type: a REF has the kind of
	// its key.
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
		scale := t.Scale()
		if t.Kind() == 0 {
			scale = v.AsDecimal().Scale()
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
			out[i] = value(e, t.Elem())
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: out}}}
	case types.Struct:
		out := make([]*osmiav1.Value, len(v.Fields()))
		for i, f := range v.Fields() {
			out[i] = value(f, t.Fields()[i].Type)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: out}}}
	case types.Map:
		out := make([]*osmiav1.MapEntry, v.Entries())
		for i := range out {
			k, e := v.Entry(i)
			out[i] = &osmiav1.MapEntry{Key: value(k, t.Key()), Value: value(e, t.Value())}
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: out}}}
	}
	panic(fmt.Sprintf("server: a value has the kind %s, which has no Value of osmia.v1", v.Kind()))
}

// resultColumns returns the columns of a result as columns of osmia.v1.
func resultColumns(cols []exec.Column) []*osmiav1.Column {
	if cols == nil {
		return nil
	}
	out := make([]*osmiav1.Column, len(cols))
	for i, c := range cols {
		out[i] = &osmiav1.Column{Name: c.Name, Type: c.Type.String()}
	}
	return out
}

// row returns the values of one row, whose columns are cols, as a row of
// osmia.v1.
func row(values []types.Value, cols []exec.Column) *osmiav1.Row {
	r := &osmiav1.Row{Values: make([]*osmiav1.Value, len(values))}
	for i, v := range values {
		r.Values[i] = value(v, cols[i].Type)
	}
	return r
}

// stepResult returns the result of one statement of a batch as a StepResult
// of osmia.v1.
func stepResult(res exec.Result) *osmiav1.StepResult {
	out := &osmiav1.StepResult{
		Count:         res.Count,
		NextPageToken: res.NextPageToken,
		PrevPageToken: res.PrevPageToken,
	}
	if res.Columns != nil {
		out.Rows = &osmiav1.ResultSet{Columns: resultColumns(res.Columns), Rows: make([]*osmiav1.Row, len(res.Rows))}
		for i, r := range res.Rows {
			out.Rows.Rows[i] = row(r, res.Columns)
		}
	}
	if len(res.RowErrors) > 0 {
		out.RowErrors = make([]*osmiav1.RowError, len(res.RowErrors))
		for i, re := range res.RowErrors {
			out.RowErrors[i] = &osmiav1.RowError{RowIndex: re.RowIndex, Reason: re.Reason.Reason(), Message: re.Message, Metadata: re.Metadata}
		}
	}
	out.ReturnedRowIndices = res.ReturnedRowIndices
	return out
}
