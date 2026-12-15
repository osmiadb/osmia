package access

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The width that the heap of CandidateTopK charges for a value of a type of
// a fixed width is the most bytes that the encoding of a value of the type
// takes in a bitmap index, so the charge bounds the memory of each value.
func TestTheFixedWidthOfATypeBoundsTheEncodingOfEachValue(t *testing.T) {
	for _, tc := range []struct {
		kind   types.Kind
		values []types.Value
	}{
		{types.Bool, []types.Value{types.BoolValue(false), types.BoolValue(true)}},
		{types.Int64, []types.Value{types.Int64Value(math.MinInt64), types.Int64Value(0), types.Int64Value(math.MaxInt64)}},
		{types.Uint64, []types.Value{types.Uint64Value(0), types.Uint64Value(248), types.Uint64Value(1 << 40), types.Uint64Value(math.MaxUint64)}},
		{types.Float64, []types.Value{types.Float64Value(-math.MaxFloat64), types.Float64Value(0), types.Float64Value(math.MaxFloat64)}},
	} {
		typ := types.Of(tc.kind)
		width, ok := fixedWidth(typ)
		if !ok {
			t.Fatalf("%s has no fixed width", typ)
		}
		for _, v := range tc.values {
			kv, err := keyValue(typ, v)
			if err != nil {
				t.Fatal(err)
			}
			enc, err := keyspace.EncodeBitmapValue(keyspace.BitmapOf(kv))
			if err != nil {
				t.Fatal(err)
			}
			if len(enc) > width {
				t.Errorf("%s %v takes %d bytes, more than the width %d", typ, v, len(enc), width)
			}
		}
	}
}
