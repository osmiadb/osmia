package access

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// The width that the heap of CandidateTopK charges for a value of a type of
// a fixed width is the most bytes that the encoding of a value of the type
// takes in a bitmap index, so the charge bounds the memory of each value.
func TestTheFixedWidthOfATypeBoundsTheEncodingOfEachValue(t *testing.T) {
	dec := func(s string) types.Value {
		d, err := decimal.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		return types.DecimalValue(d)
	}
	decType, err := types.DecimalOf(38, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind   types.Kind
		typ    types.Type
		values []types.Value
	}{
		{types.Bool, types.Type{}, []types.Value{types.BoolValue(false), types.BoolValue(true)}},
		{types.Int64, types.Type{}, []types.Value{types.Int64Value(math.MinInt64), types.Int64Value(0), types.Int64Value(math.MaxInt64)}},
		{types.Uint64, types.Type{}, []types.Value{types.Uint64Value(0), types.Uint64Value(248), types.Uint64Value(1 << 40), types.Uint64Value(math.MaxUint64)}},
		{types.Float64, types.Type{}, []types.Value{types.Float64Value(-math.MaxFloat64), types.Float64Value(0), types.Float64Value(math.MaxFloat64)}},
		{types.Decimal, decType, []types.Value{dec("-9999999999999999999999999999999999.9999"), dec("0"), dec("1.5"), dec("9999999999999999999999999999999999.9999")}},
	} {
		typ := tc.typ
		if tc.kind != types.Decimal {
			typ = types.Of(tc.kind)
		}
		width, ok := fixedWidth(typ)
		if !ok {
			t.Fatalf("%s has no fixed width", typ)
		}
		for _, v := range tc.values {
			kv, err := codec.KeyValue(typ, v)
			if err != nil {
				t.Fatal(err)
			}
			enc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
			if err != nil {
				t.Fatal(err)
			}
			if len(enc) > width || tc.kind == types.Decimal && len(enc) != width {
				t.Errorf("%s %v takes %d bytes, more than the width %d", typ, v, len(enc), width)
			}
		}
	}
}
