package sqlmodel

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Value is a value of a parameter, of a row, or of an expression, as the
// history holds it, and MapEntry an entry of a Map.
type (
	Value    = history.Value
	MapEntry = history.MapEntry
)

// DateValue returns the DATE d.
func DateValue(d timeval.Date) Value { return history.DateText(d.Format()) }

// IntervalValue returns the INTERVAL iv.
func IntervalValue(iv timeval.Interval) Value { return history.IntervalText(iv.Format()) }

// KindOf returns the kind of v, or 0 for NULL and for a value without exactly
// one member.
func KindOf(v Value) types.Kind {
	if v.Members() != 1 {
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

// errValueForm says that a value does not have exactly one member.
var errValueForm = errors.New("a value has exactly one member, and this value has another number of them")

// ProtoValue returns v as a value of osmia.v1. It fails when v does not have
// exactly one member, or when a member does not hold a text of its form.
func ProtoValue(v Value) (*osmiav1.Value, error) {
	if v.Members() != 1 || v.Omitted {
		return nil, errValueForm
	}
	t, ok := KindOf(v).SQLType()
	if !ok {
		return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}, nil
	}
	// A Value holds the value of a key for a REF.
	return t.Match(sqltypes.Cases[func() (*osmiav1.Value, error)]{
		Bool: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: *v.Bool}}, nil
		},
		Int64: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: *v.Int64}}, nil
		},
		Uint64: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: *v.Uint64}}, nil
		},
		Float64: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: *v.Float64}}, nil
		},
		Decimal: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: *v.Decimal}}, nil
		},
		String: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: *v.String}}, nil
		},
		Bytes: func() (*osmiav1.Value, error) {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return nil, fmt.Errorf("a BYTES is not in hexadecimal: %w", err)
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: b}}, nil
		},
		Uuid: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: *v.UUID}}, nil
		},
		Timestamp: func() (*osmiav1.Value, error) {
			t, err := history.ParseTimestamp(*v.Timestamp)
			if err != nil {
				return nil, err
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: t.Unix(), Nanos: int32(t.Nanosecond())}}}, nil
		},
		Date: func() (*osmiav1.Value, error) {
			d, err := timeval.ParseDate(*v.Date)
			if err != nil {
				return nil, fmt.Errorf("a DATE is not in its text form: %w", err)
			}
			y, m, day := d.Civil()
			return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: int32(y), Month: int32(m), Day: int32(day)}}}, nil
		},
		Interval: func() (*osmiav1.Value, error) {
			iv, err := timeval.ParseUnitInterval(*v.Interval)
			if err != nil {
				return nil, fmt.Errorf("an INTERVAL is not in its text form: %w", err)
			}
			micros := iv.Micros()
			return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{Seconds: micros / 1e6, Nanos: int32(micros%1e6) * 1000}}}, nil
		},
		Json: func() (*osmiav1.Value, error) {
			return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: *v.JSON}}, nil
		},
		Array: func() (*osmiav1.Value, error) {
			out, err := protoValues(*v.Array)
			if err != nil {
				return nil, err
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: out}}}, nil
		},
		Struct: func() (*osmiav1.Value, error) {
			out, err := protoValues(*v.Struct)
			if err != nil {
				return nil, err
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: out}}}, nil
		},
		Map: func() (*osmiav1.Value, error) {
			out := make([]*osmiav1.MapEntry, len(*v.Map))
			for i, e := range *v.Map {
				k, err := ProtoValue(e.Key)
				if err != nil {
					return nil, err
				}
				x, err := ProtoValue(e.Value)
				if err != nil {
					return nil, err
				}
				out[i] = &osmiav1.MapEntry{Key: k, Value: x}
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: out}}}, nil
		},
	})()
}

// protoValues returns the values vs as values of osmia.v1.
func protoValues(vs []Value) ([]*osmiav1.Value, error) {
	out := make([]*osmiav1.Value, len(vs))
	for i, v := range vs {
		var err error
		if out[i], err = ProtoValue(v); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ProtoParams returns the values vs of the parameters of a statement as the
// named parameters of a request: the value of $p1, $p2, and so on, in the
// order of vs. An omitted value has no key.
func ProtoParams(vs []Value) (map[string]*osmiav1.Value, error) {
	if len(vs) == 0 {
		return nil, nil
	}
	out := make(map[string]*osmiav1.Value, len(vs))
	for i, v := range vs {
		if v.IsOmitted() {
			continue
		}
		p, err := ProtoValue(v)
		if err != nil {
			return nil, err
		}
		out["p"+strconv.Itoa(i+1)] = p
	}
	return out, nil
}

// ValueOfProto returns the value v of osmia.v1, as the server sent it. It
// fails on a value without a kind, a DATE that does not exist, and an
// INTERVAL that has a part of a microsecond or that INTERVAL does not hold.
func ValueOfProto(v *osmiav1.Value) (Value, error) {
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_Null:
		return history.NullValue(), nil
	case *osmiav1.Value_BoolValue:
		return history.BoolValue(k.BoolValue), nil
	case *osmiav1.Value_Int64Value:
		return history.Int64Value(k.Int64Value), nil
	case *osmiav1.Value_Uint64Value:
		return history.Uint64Value(k.Uint64Value), nil
	case *osmiav1.Value_Float64Value:
		return history.Float64Value(k.Float64Value), nil
	case *osmiav1.Value_DecimalValue:
		return history.DecimalValue(k.DecimalValue), nil
	case *osmiav1.Value_StringValue:
		return history.StringValue(k.StringValue), nil
	case *osmiav1.Value_BytesValue:
		return history.BytesValue(k.BytesValue), nil
	case *osmiav1.Value_UuidValue:
		return history.UUIDValue(k.UuidValue), nil
	case *osmiav1.Value_TimestampValue:
		return history.TimestampValue(k.TimestampValue.GetSeconds(), k.TimestampValue.GetNanos()), nil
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
		return history.JSONValue(k.JsonValue), nil
	case *osmiav1.Value_ArrayValue:
		elems, err := ValuesOfProto(k.ArrayValue.GetValues())
		if err != nil {
			return Value{}, err
		}
		return history.ArrayValue(elems...), nil
	case *osmiav1.Value_StructValue:
		fields, err := ValuesOfProto(k.StructValue.GetFields())
		if err != nil {
			return Value{}, err
		}
		return history.StructValue(fields...), nil
	case *osmiav1.Value_MapValue:
		entries := make([]MapEntry, len(k.MapValue.GetEntries()))
		for i, e := range k.MapValue.GetEntries() {
			key, err := ValueOfProto(e.GetKey())
			if err != nil {
				return Value{}, err
			}
			value, err := ValueOfProto(e.GetValue())
			if err != nil {
				return Value{}, err
			}
			entries[i] = MapEntry{Key: key, Value: value}
		}
		return history.MapValue(entries...), nil
	}
	return Value{}, fmt.Errorf("a value of the kind %T, which no type has", v.GetKind())
}

// ValuesOfProto returns the values vs of osmia.v1.
func ValuesOfProto(vs []*osmiav1.Value) ([]Value, error) {
	out := make([]Value, len(vs))
	for i, v := range vs {
		var err error
		if out[i], err = ValueOfProto(v); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MicrosPerSecond is the number of microseconds in a second.
const MicrosPerSecond = int64(time.Second / time.Microsecond)

// durationMicros returns the microseconds of the duration d. It fails when
// d has a part of a microsecond, or more microseconds than an INT64 holds.
func durationMicros(d *durationpb.Duration) (int64, error) {
	sec, nanos := d.GetSeconds(), int64(d.GetNanos())
	if nanos%1000 != 0 {
		return 0, errors.New("an INTERVAL of the server has a part of a microsecond")
	}
	if sec > math.MaxInt64/MicrosPerSecond || sec < math.MinInt64/MicrosPerSecond {
		return 0, errors.New("an INTERVAL of the server has more microseconds than an INT64 holds")
	}
	micros, extra := sec*MicrosPerSecond, nanos/1000
	if extra > 0 && micros > math.MaxInt64-extra || extra < 0 && micros < math.MinInt64-extra {
		return 0, errors.New("an INTERVAL of the server has more microseconds than an INT64 holds")
	}
	return micros + extra, nil
}
