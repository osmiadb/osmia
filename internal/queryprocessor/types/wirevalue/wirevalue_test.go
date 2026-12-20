package wirevalue_test

import (
	"errors"
	"math"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
)

func pv(k any) *osmiav1.Value {
	switch k := k.(type) {
	case nil:
		return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
	case bool:
		return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: k}}
	case int64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: k}}
	case uint64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: k}}
	case float64:
		return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: k}}
	case string:
		return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: k}}
	case []byte:
		return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: k}}
	case *timestamppb.Timestamp:
		return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: k}}
	case *date.Date:
		return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: k}}
	case *durationpb.Duration:
		return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: k}}
	}
	panic("pv of an unknown kind")
}

func decimalPV(s string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: s}}
}

func uuidPV(s string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: s}}
}

func jsonPV(s string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: s}}
}

func arrayPV(vs ...*osmiav1.Value) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: vs}}}
}

func structPV(vs ...*osmiav1.Value) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: vs}}}
}

func mapPV(kv ...*osmiav1.Value) *osmiav1.Value {
	m := &osmiav1.MapValue{}
	for i := 0; i < len(kv); i += 2 {
		m.Entries = append(m.Entries, &osmiav1.MapEntry{Key: kv[i], Value: kv[i+1]})
	}
	return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: m}}
}

// decoders are the two decoders, each as a function of a value and its type.
var decoders = []struct {
	name   string
	decode func(*osmiav1.Value, types.Type) (types.Value, error)
}{
	{"DecodeUntyped", func(v *osmiav1.Value, _ types.Type) (types.Value, error) { return wirevalue.DecodeUntyped(v) }},
	{"DecodeTyped", wirevalue.DecodeTyped},
}

// A value of each kind of osmia.v1 decodes to a Value with either decoder,
// and encodes back to the value that the server returns: the same value,
// but a TIMESTAMP cut to microseconds, a JSON in its text form, a FLOAT64
// without -0.0, a DECIMAL with the scale of its type, and a Map in the order
// of its keys.
func TestAValueOfEachKindConvertsBothWays(t *testing.T) {
	row := typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: typestest.Nullable(types.Of(types.String))}, {Name: "b", Type: typestest.Must(types.DecimalOf(10, 3))}}))
	for _, c := range []struct {
		name     string
		sent     *osmiav1.Value
		typ      types.Type
		returned *osmiav1.Value
	}{
		{"NULL", pv(nil), types.Of(types.Int64), pv(nil)},
		{"BOOL", pv(true), types.Of(types.Bool), nil},
		{"INT64", pv(int64(math.MinInt64)), types.Of(types.Int64), nil},
		{"UINT64", pv(uint64(math.MaxUint64)), types.Of(types.Uint64), nil},
		{"FLOAT64", pv(-1.5e300), types.Of(types.Float64), nil},
		{"FLOAT64 -0.0", pv(math.Copysign(0, -1)), types.Of(types.Float64), pv(0.0)},
		{"DECIMAL", decimalPV("-1.50"), typestest.Must(types.DecimalOf(10, 3)), decimalPV("-1.500")},
		{"STRING", pv("é\x00"), types.Of(types.String), nil},
		{"BYTES", pv([]byte{0, 0xff}), types.Of(types.Bytes), nil},
		{"UUID", uuidPV("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), types.Of(types.UUID), nil},
		{"TIMESTAMP", pv(&timestamppb.Timestamp{Seconds: -1, Nanos: 999999999}), types.Of(types.Timestamp), pv(&timestamppb.Timestamp{Seconds: -1, Nanos: 999999000})},
		{"DATE", pv(&date.Date{Year: 1, Month: 1, Day: 1}), types.Of(types.Date), nil},
		{"INTERVAL", pv(&durationpb.Duration{Seconds: -90061, Nanos: -500000000}), types.Of(types.Interval), nil},
		{"the smallest INTERVAL", pv(&durationpb.Duration{Seconds: -315576000000}), types.Of(types.Interval), nil},
		{"the largest INTERVAL", pv(&durationpb.Duration{Seconds: 315576000000}), types.Of(types.Interval), nil},
		{"an INTERVAL near the largest", pv(&durationpb.Duration{Seconds: 315575999999, Nanos: 999999000}), types.Of(types.Interval), nil},
		{"JSON", jsonPV(`{ "b": 1.10, "a": [] }`), types.Of(types.JSON), jsonPV(`{"a":[],"b":1.10}`)},
		{"Array", arrayPV(pv(int64(1)), pv(int64(2))), typestest.Must(types.ArrayOf(types.Of(types.Int64))), nil},
		{"Struct", structPV(pv(nil), decimalPV("2")), row, structPV(pv(nil), decimalPV("2.000"))},
		{"Map", mapPV(pv("b"), arrayPV(), pv("a"), arrayPV(pv(int64(1)))), typestest.Must(types.MapOf(types.Of(types.String), typestest.Must(types.ArrayOf(types.Of(types.Int64))))), mapPV(pv("a"), arrayPV(pv(int64(1))), pv("b"), arrayPV())},
		{"Nominal UUID", uuidPV("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "task_id"}, types.Of(types.UUID)), nil},
		{"Nominal DECIMAL", decimalPV("-1.50"), types.NominalOf(types.NominalTarget{ID: 2, Schema: "billing", Name: "amount"}, typestest.Must(types.DecimalOf(10, 3))), decimalPV("-1.500")},
		{"Unresolved Nominal DECIMAL", decimalPV("-1.55"), types.NominalOf(types.NominalTarget{Schema: "billing", Name: "amount"}, types.Type{}), decimalPV("-1.55")},
		{"Nullable Nominal", pv(nil), typestest.Nullable(types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "task_id"}, types.Of(types.UUID))), pv(nil)},
		{"Array of Nominal", arrayPV(pv("a"), pv("b")), typestest.Must(types.ArrayOf(types.NominalOf(types.NominalTarget{ID: 3, Schema: "public", Name: "plan_id"}, types.Of(types.String)))), nil},
	} {
		want := c.returned
		if want == nil {
			want = c.sent
		}
		for _, d := range decoders {
			v, err := d.decode(c.sent, c.typ)
			if err != nil {
				t.Errorf("%s: %s: %v", c.name, d.name, err)
				continue
			}
			if got := wirevalue.Encode(v, c.typ); !proto.Equal(got, want) {
				t.Errorf("%s: %s: the value returns as %v, want %v", c.name, d.name, got, want)
			}
		}
	}
}

// An INTERVAL from Protobuf outside the range of INTERVAL, -315576000000 to
// 315576000000 seconds, fails with VALUE_OUT_OF_RANGE, and one that is not a
// valid duration, with nanos of another sign than its seconds or of a
// second or more, or that has a part of a microsecond, with INVALID_VALUE.
// Both decoders read an INTERVAL in this one way.
func TestAnIntervalOutsideItsRangeOrFormFails(t *testing.T) {
	for _, c := range []struct {
		d    *durationpb.Duration
		want reasons.Error
	}{
		{&durationpb.Duration{Seconds: -315576000000, Nanos: -1000}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: 315576000000, Nanos: 1000}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: 315576000001}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: -9223372036854, Nanos: -775808000}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: 9223372036854, Nanos: 775807000}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: math.MinInt64}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: math.MaxInt64, Nanos: 999999000}, reasons.ValueOutOfRange},
		{&durationpb.Duration{Seconds: 1, Nanos: -1000}, reasons.InvalidValue},
		{&durationpb.Duration{Seconds: -1, Nanos: 500000000}, reasons.InvalidValue},
		{&durationpb.Duration{Seconds: 315576000000, Nanos: -1000}, reasons.InvalidValue},
		{&durationpb.Duration{Nanos: 1000000000}, reasons.InvalidValue},
		{&durationpb.Duration{Nanos: -1000000000}, reasons.InvalidValue},
		{&durationpb.Duration{Nanos: 1}, reasons.InvalidValue},
	} {
		for _, d := range decoders {
			_, err := d.decode(pv(c.d), types.Of(types.Interval))
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.want {
				t.Errorf("%s of the INTERVAL %v: %v, want the reason %v", d.name, c.d, err, c.want)
			}
		}
	}
}

// DecodeTyped fails with TYPE_MISMATCH for a value of another kind than its
// type, also inside an Array, a Struct, or a Map, and for a Struct with
// another number of fields, and with VALUE_OUT_OF_RANGE for a DECIMAL with
// more digits than its type. An unresolved Nominal type takes a value of an
// ordered kind and no other.
func TestDecodeTypedChecksTheTypeOfEachPart(t *testing.T) {
	unresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "n"}, types.Type{})
	ints := typestest.Must(types.ArrayOf(types.Of(types.Int64)))
	pair := typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: types.Of(types.String)}}))
	byName := typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))
	for _, c := range []struct {
		name  string
		v     *osmiav1.Value
		typ   types.Type
		want  reasons.Error
		place string
	}{
		{"an INT64 as a STRING", pv(int64(1)), types.Of(types.String), reasons.TypeMismatch, ""},
		{"a STRING as a Nominal INT64", pv("a"), types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "n"}, types.Of(types.Int64)), reasons.TypeMismatch, ""},
		{"an Array as an unresolved Nominal", arrayPV(), unresolved, reasons.TypeMismatch, ""},
		{"an element of another kind", arrayPV(pv(int64(1)), pv("x")), ints, reasons.TypeMismatch, "the element 2 of the Array: "},
		{"a NULL element", arrayPV(pv(nil)), ints, reasons.InvalidValue, "the element 1 of the Array: "},
		{"a field of another kind", structPV(pv("x"), pv("y")), pair, reasons.TypeMismatch, "the field 1 of the Struct: "},
		{"a Struct with fewer fields", structPV(pv(int64(1))), pair, reasons.TypeMismatch, ""},
		{"a key of another kind", mapPV(pv(int64(1)), pv(int64(1))), byName, reasons.TypeMismatch, "the key of the entry 1 of the Map: "},
		{"a value of another kind", mapPV(pv("a"), pv("b")), byName, reasons.TypeMismatch, "the value of the entry 1 of the Map: "},
		{"a DECIMAL with too many digits", decimalPV("123.4"), typestest.Must(types.DecimalOf(4, 2)), reasons.ValueOutOfRange, ""},
		{"a DECIMAL with too many decimal places", decimalPV("1.234"), typestest.Must(types.DecimalOf(10, 2)), reasons.ValueOutOfRange, ""},
		{"a value with no kind", &osmiav1.Value{}, types.Of(types.Int64), reasons.InvalidRequest, ""},
	} {
		_, err := wirevalue.DecodeTyped(c.v, c.typ)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != c.want {
			t.Errorf("%s: %v, want the reason %v", c.name, err, c.want)
			continue
		}
		if !strings.HasPrefix(e.Error(), c.place) {
			t.Errorf("%s: %q, want the place %q in front", c.name, e.Error(), c.place)
		}
	}
	for _, v := range []*osmiav1.Value{pv(int64(1)), pv("a"), decimalPV("1.5"), uuidPV("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")} {
		if _, err := wirevalue.DecodeTyped(v, unresolved); err != nil {
			t.Errorf("DecodeTyped(%v, an unresolved Nominal): %v", v, err)
		}
	}
}

// Both decoders refuse a NULL element of an Array and a value that nests
// more levels than any type, and DecodeUntyped takes a value whose parts
// have any kinds.
func TestTheDecodersRefuseWhatNoTypeHolds(t *testing.T) {
	deep := pv(int64(1))
	for range types.MaxDepth + 1 {
		deep = arrayPV(deep)
	}
	for _, c := range []struct {
		name string
		v    *osmiav1.Value
		want reasons.Error
	}{
		{"a NULL element", arrayPV(pv(int64(1)), pv(nil)), reasons.InvalidValue},
		{"a NULL key", mapPV(pv(nil), pv(int64(1))), reasons.InvalidValue},
		{"a key twice", mapPV(pv("a"), pv(int64(1)), pv("a"), pv(int64(2))), reasons.InvalidValue},
		{"keys of two types", mapPV(pv("a"), pv(int64(1)), pv(int64(1)), pv(int64(2))), reasons.TypeMismatch},
		{"too deep", deep, reasons.InvalidValue},
		{"no kind", &osmiav1.Value{}, reasons.InvalidRequest},
	} {
		_, err := wirevalue.DecodeUntyped(c.v)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.want {
			t.Errorf("%s: %v, want the reason %v", c.name, err, c.want)
		}
	}
	mixed := structPV(pv(int64(1)), pv("a"), arrayPV(pv(true)))
	v, err := wirevalue.DecodeUntyped(mixed)
	if err != nil {
		t.Fatal(err)
	}
	vt, err := types.TypeOf(v)
	if err != nil {
		t.Fatal(err)
	}
	if got := wirevalue.Encode(v, vt); !proto.Equal(got, mixed) {
		t.Errorf("the Struct returns as %v, want %v", got, mixed)
	}
}

// TestInvalidUTF8StringRejected checks that both decoders refuse invalid UTF-8
// in Value_StringValue (top-level and nested) with INVALID_VALUE and without
// echoing raw bytes.
func TestInvalidUTF8StringRejected(t *testing.T) {
	badUTF8 := []string{"\xff", "a\x80b", "\xed\xa0\x80"}
	strT := types.Of(types.String)
	arrT := typestest.Must(types.ArrayOf(strT))
	stT := typestest.Must(types.StructOf([]types.Field{{Name: "s", Type: strT}}))
	mapT := typestest.Must(types.MapOf(strT, strT))
	for _, s := range badUTF8 {
		for _, tc := range []struct {
			name string
			v    *osmiav1.Value
			typ  types.Type
		}{
			{"scalar", pv(s), strT},
			{"array", arrayPV(pv(s)), arrT},
			{"struct", structPV(pv(s)), stT},
			{"map key", mapPV(pv(s), pv("ok")), mapT},
			{"map value", mapPV(pv("ok"), pv(s)), mapT},
		} {
			for _, d := range decoders {
				_, err := d.decode(tc.v, tc.typ)
				e, ok := errors.AsType[*dberr.Error](err)
				if !ok || e.Reason() != reasons.InvalidValue {
					t.Errorf("%s %s (%q): %v, want INVALID_VALUE", d.name, tc.name, s, err)
					continue
				}
				if strings.Contains(e.Error(), s) {
					t.Errorf("%s %s leaked raw invalid UTF-8 into %q", d.name, tc.name, e.Error())
				}
			}
		}
	}
}
