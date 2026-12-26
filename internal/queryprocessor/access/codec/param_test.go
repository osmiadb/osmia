package codec

import (
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func TestParamValueRoundTripAllKindsAndErrors(t *testing.T) {
	dec, err := decimal.Parse("123.45")
	if err != nil {
		t.Fatal(err)
	}
	doc, jerr := jsonvalue.Parse(`{"k":[1,true,null]}`)
	if jerr != nil {
		t.Fatal(jerr)
	}
	mapVal, err := types.MapValue([]types.Value{types.StringValue("a")}, []types.Value{types.Int64Value(7)})
	if err != nil {
		t.Fatal(err)
	}
	ts, err := timeval.ParseTimestamp("2026-06-01T12:30:00.123000Z")
	if err != nil {
		t.Fatal(err)
	}
	dt, err := timeval.ParseDate("2026-06-01")
	if err != nil {
		t.Fatal(err)
	}
	iv, err := timeval.ParseInterval("1 day")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		val  types.Value
	}{
		{"bool", types.BoolValue(true)},
		{"int64", types.Int64Value(-42)},
		{"uint64", types.Uint64Value(99)},
		{"float64", types.Float64Value(3.5)},
		{"decimal", types.DecimalValue(dec)},
		{"string", types.StringValue("hello")},
		{"bytes", types.BytesValue("\xde\xad")},
		{"uuid", types.UUIDValue(uuid.Max())},
		{"timestamp", types.TimestampValue(ts)},
		{"date", types.DateValue(dt)},
		{"interval", types.IntervalValue(iv)},
		{"json", types.JSONValue(doc)},
		{"array", types.ArrayValue([]types.Value{types.Int64Value(1), types.Null()})},
		{"struct", types.StructValue([]types.Value{types.StringValue("x"), types.Int64Value(2)})},
		{"map", mapVal},
	}
	for _, tc := range cases {
		raw, err := EncodeParamValue(tc.val)
		if err != nil {
			t.Fatalf("EncodeParamValue(%s): %v", tc.name, err)
		}
		isNull, got, err := DecodeParamValue(raw)
		if err != nil || isNull {
			t.Fatalf("DecodeParamValue(%s) = (isNull=%t, err=%v), want value", tc.name, isNull, err)
		}
		raw2, err := EncodeParamValue(got)
		if err != nil || string(raw2) != string(raw) {
			t.Fatalf("re-encode %s mismatch: err=%v", tc.name, err)
		}
	}

	rawNull, err := EncodeParamValue(types.Null())
	if err != nil || len(rawNull) != 1 || rawNull[0] != paramTagNull {
		t.Fatalf("EncodeParamValue(NULL) = (%x, %v)", rawNull, err)
	}
	if isNull, _, err := DecodeParamValue(rawNull); err != nil || !isNull {
		t.Fatalf("DecodeParamValue(NULL) = (isNull=%t, err=%v), want (true, nil)", isNull, err)
	}

	// Reject empty, trailing byte on NULL, and invalid JSON.
	if _, _, err := DecodeParamValue(nil); err == nil {
		t.Error("DecodeParamValue(nil) succeeded")
	}
	if _, _, err := DecodeParamValue([]byte{paramTagNull, 0x00}); err == nil {
		t.Error("DecodeParamValue(NULL + trailing) succeeded")
	}
	badJSON := append([]byte{paramTagJSON, 1}, '{')
	if _, _, err := DecodeParamValue(badJSON); err == nil {
		t.Error("DecodeParamValue(bad JSON) succeeded")
	}
}
