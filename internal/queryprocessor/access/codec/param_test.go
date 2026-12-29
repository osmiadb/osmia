package codec

import (
	"bytes"
	"encoding/binary"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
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
	iv, err := timeval.ParseUnitInterval("1d")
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

	// Reject MAP count exceeding len(rest)/2 (500 entries in 500 bytes).
	craftMap := append(binary.AppendUvarint([]byte{paramTagMap}, 500), bytes.Repeat([]byte{paramTagNull}, 500)...)
	if _, _, err := DecodeParamValue(craftMap); err == nil || !bytes.Contains([]byte(err.Error()), []byte("capacity")) {
		t.Errorf("DecodeParamValue(oversized MAP) = %v, want capacity error", err)
	}
	// Reject ARRAY and STRUCT counts exceeding len(rest).
	craftArr := append(binary.AppendUvarint([]byte{paramTagArray}, 5), bytes.Repeat([]byte{paramTagNull}, 4)...)
	if _, _, err := DecodeParamValue(craftArr); err == nil || !bytes.Contains([]byte(err.Error()), []byte("capacity")) {
		t.Errorf("DecodeParamValue(oversized ARRAY) = %v, want capacity error", err)
	}
	craftStruct := append(binary.AppendUvarint([]byte{paramTagStruct}, 5), bytes.Repeat([]byte{paramTagNull}, 4)...)
	if _, _, err := DecodeParamValue(craftStruct); err == nil || !bytes.Contains([]byte(err.Error()), []byte("capacity")) {
		t.Errorf("DecodeParamValue(oversized STRUCT) = %v, want capacity error", err)
	}
}

func TestDecodeParamValueNestedContainersRespectSharedBudget(t *testing.T) {
	const size = 1 << 20
	nestedArr := make([]byte, 0, size)
	for len(nestedArr) < 15*4 {
		nestedArr = append(nestedArr, paramTagArray)
		nestedArr = binary.AppendUvarint(nestedArr, uint64(size-len(nestedArr)-3))
	}
	tail := make([]byte, size-len(nestedArr))
	for i := range tail {
		tail[i] = 0xff
	}
	nestedArr = append(nestedArr, tail...)
	var decodeErr error
	fuzzcheck.AllocPerByte(t, len(nestedArr), 128, func() {
		_, _, decodeErr = DecodeParamValue(nestedArr)
	})
	if decodeErr == nil || !bytes.Contains([]byte(decodeErr.Error()), []byte("budget")) {
		t.Fatalf("DecodeParamValue(nested 1 MiB ARRAY) err = %v, want budget error", decodeErr)
	}

	nestedStruct := append(binary.AppendUvarint([]byte{paramTagArray}, 6),
		append(binary.AppendUvarint([]byte{paramTagStruct}, 6), bytes.Repeat([]byte{paramTagNull}, 6)...)...)
	if _, _, err := DecodeParamValue(nestedStruct); err == nil || !bytes.Contains([]byte(err.Error()), []byte("budget")) {
		t.Errorf("DecodeParamValue(nested ARRAY/STRUCT) err = %v, want budget error", err)
	}

	nestedMap := append(binary.AppendUvarint([]byte{paramTagMap}, 4),
		append(binary.AppendUvarint([]byte{paramTagMap}, 4), bytes.Repeat([]byte{paramTagNull}, 8)...)...)
	if _, _, err := DecodeParamValue(nestedMap); err == nil || !bytes.Contains([]byte(err.Error()), []byte("budget")) {
		t.Errorf("DecodeParamValue(nested MAP/MAP) err = %v, want budget error", err)
	}
}

func FuzzDecodeParamValue(f *testing.F) {
	f.Add([]byte{paramTagNull})
	f.Add([]byte{paramTagBool, 1})
	f.Add(append(binary.AppendUvarint([]byte{paramTagMap}, 500), bytes.Repeat([]byte{paramTagNull}, 500)...))
	f.Add(append(binary.AppendUvarint([]byte{paramTagArray}, 4), paramTagNull, paramTagNull, paramTagNull, paramTagNull))
	f.Add(append(binary.AppendUvarint([]byte{paramTagString}, 3), 'a', 'b', 'c'))
	f.Add([]byte("\r\r\r\r\r\r\r\r\r\r\r\r\r\r\r\r\r\r0000000000000"))
	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzcheck.AllocPerByte(t, max(len(data), 16), 128, func() {
			_, _, _ = DecodeParamValue(data)
		})
	})
}
