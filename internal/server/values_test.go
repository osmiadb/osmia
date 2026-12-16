package server

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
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

// A value of each kind of osmia.v1 converts to a Value, and back to the value
// that the server returns: the same value, but a TIMESTAMP cut to
// microseconds, a JSON in its text form, a FLOAT64 without -0.0, a DECIMAL
// with the scale of its type, and a Map in the order of its keys.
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
		vs, err := params(paramsOf(c.sent), "the test")
		if err != nil {
			t.Errorf("%s: params: %v", c.name, err)
			continue
		}
		want := c.returned
		if want == nil {
			want = c.sent
		}
		if got := value(vs["p1"].Value, c.typ); !proto.Equal(got, want) {
			t.Errorf("%s: the value returns as %v, want %v", c.name, got, want)
		}
	}
}

// An INTERVAL from Protobuf outside the range of INTERVAL, -315576000000 to
// 315576000000 seconds, fails with VALUE_OUT_OF_RANGE, and one that is not a
// valid duration, or has a part of a microsecond, with INVALID_VALUE.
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
		{&durationpb.Duration{Nanos: 1000000000}, reasons.InvalidValue},
		{&durationpb.Duration{Nanos: 1}, reasons.InvalidValue},
	} {
		_, err := params(paramsOf(pv(c.d)), "the test")
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.want {
			t.Errorf("the INTERVAL %v: %v, want the reason %v", c.d, err, c.want)
		}
	}
}

// paramsOf returns the named parameters of a request that sends the values
// vs as $p1, $p2, and so on.
func paramsOf(vs ...*osmiav1.Value) map[string]*osmiav1.Value {
	m := make(map[string]*osmiav1.Value, len(vs))
	for i, v := range vs {
		m["p"+strconv.Itoa(i+1)] = v
	}
	return m
}

// stepResult sends the RowErrors of a statement with their row, their
// reason, their message, and their metadata, and the positions of the input
// rows of the returned rows. The fields come back the same from the JSON of
// HTTP. A result without them sends none.
func TestAStepResultCarriesTheRowErrorsAndTheReturnedRows(t *testing.T) {
	res := queryprocessor.Result{
		Count:   2,
		Columns: []queryprocessor.Column{{Name: "id", Type: types.Of(types.Int64)}},
		Rows:    [][]types.Value{{types.Int64Value(10)}, {types.Int64Value(12)}},
		RowErrors: []dberr.RowError{
			{RowIndex: 1, Reason: reasons.CheckViolation, Message: "the row breaks the CHECK constraint c", Metadata: map[string]string{"constraint": "c", "objectName": "app.t"}},
			{RowIndex: 3, Reason: reasons.DivisionByZero, Message: "the division divides by 0"},
		},
		ReturnedRowIndices: []uint32{0, 2},
	}
	got := stepResult(res)
	want := &osmiav1.StepResult{
		Count: 2,
		Rows:  &osmiav1.ResultSet{Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}}, Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{pv(int64(10))}}, {Values: []*osmiav1.Value{pv(int64(12))}}}},
		RowErrors: []*osmiav1.RowError{
			{RowIndex: 1, Reason: "CHECK_VIOLATION", Message: "the row breaks the CHECK constraint c", Metadata: map[string]string{"constraint": "c", "objectName": "app.t"}},
			{RowIndex: 3, Reason: "DIVISION_BY_ZERO", Message: "the division divides by 0"},
		},
		ReturnedRowIndices: []uint32{0, 2},
	}
	if !proto.Equal(got, want) {
		t.Errorf("stepResult = %v, want %v", got, want)
	}
	text, err := protojson.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	back := &osmiav1.StepResult{}
	if err := protojson.Unmarshal(text, back); err != nil || !proto.Equal(back, want) {
		t.Errorf("the JSON %s comes back as %v, %v, want %v", text, back, err, want)
	}
	if plain := stepResult(queryprocessor.Result{Count: 1}); plain.RowErrors != nil || plain.ReturnedRowIndices != nil {
		t.Errorf("stepResult of a result without RowErrors = %v, want no RowError and no returned row", plain)
	}
}

// The RowErrors and the positions of the returned rows count in the size
// of the response, which fails with SIZE_LIMIT_EXCEEDED of the response
// over its limit.
func TestTheRowErrorsCountInTheSizeOfTheResponse(t *testing.T) {
	message := strings.Repeat("m", dberr.MaxBytes-len("constraint")-len("c"))
	response := func(errs, indices int) *osmiav1.ExecuteTxResponse {
		r := &osmiav1.StepResult{RowErrors: make([]*osmiav1.RowError, errs), ReturnedRowIndices: make([]uint32, indices)}
		for i := range r.RowErrors {
			r.RowErrors[i] = &osmiav1.RowError{RowIndex: uint32(i), Reason: "CHECK_VIOLATION", Message: message, Metadata: map[string]string{"constraint": "c"}}
		}
		for i := range r.ReturnedRowIndices {
			r.ReturnedRowIndices[i] = 1 << 28
		}
		return &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{r}}
	}
	if err := fitResponse(response(responseMaxBytes/(4*dberr.MaxBytes), responseMaxBytes/20)); err != nil {
		t.Errorf("a response of half the limit = %v, want no error", err)
	}
	for _, r := range []*osmiav1.ExecuteTxResponse{response(responseMaxBytes/dberr.MaxBytes, 0), response(responseMaxBytes/(2*dberr.MaxBytes), responseMaxBytes/9)} {
		err := fitResponse(r)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded {
			t.Errorf("a response of %d bytes = %v, want SIZE_LIMIT_EXCEEDED", proto.Size(r), err)
		} else if limit, _ := e.Value(reasons.MetadataLimit); limit != "response" {
			t.Errorf("the limit of the error = %q, want response", limit)
		}
	}
}
