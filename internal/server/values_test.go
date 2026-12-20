package server

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
		MatchedCount: opt.Some[uint64](2),
		ChangedCount: opt.Some[uint64](2),
		Columns:      []queryprocessor.Column{{Name: "id", Type: types.Of(types.Int64)}},
		Rows:         [][]types.Value{{types.Int64Value(10)}, {types.Int64Value(12)}},
		RowErrors: []dberr.RowError{
			{RowIndex: 1, Reason: reasons.CheckViolation, Message: "the row breaks the CHECK constraint c", Metadata: map[string]string{"constraint": "c", "objectName": "app.t"}},
			{RowIndex: 3, Reason: reasons.DivisionByZero, Message: "the division divides by 0"},
		},
		ReturnedRowIndices: []uint32{0, 2},
	}
	got := stepResult(res)
	want := &osmiav1.StepResult{
		MatchedCount: 2,
		ChangedCount: 2,
		Rows:         &osmiav1.ResultSet{Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}}, Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{pv(int64(10))}}, {Values: []*osmiav1.Value{pv(int64(12))}}}},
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
	if plain := stepResult(queryprocessor.Result{ChangedCount: opt.Some[uint64](1)}); plain.RowErrors != nil || plain.ReturnedRowIndices != nil {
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
