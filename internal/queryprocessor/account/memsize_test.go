package account

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// FixedSize holds for the scalar types whose values have one size, and
// EqualSize for the types with no part of JSON, at any depth.
func TestFixedSizeAndEqualSize(t *testing.T) {
	must := func(typ types.Type, err error) types.Type {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	of := types.Of
	structOf := func(typ types.Type) types.Type {
		return must(types.StructOf([]types.Field{{Name: "f", Type: typ}}))
	}
	jsonStruct := structOf(of(types.JSON))
	for _, c := range []struct {
		name         string
		typ          types.Type
		fixed, equal bool
	}{
		{"INT64", of(types.Int64), true, true},
		{"Nullable(DECIMAL)", must(types.NullableOf(must(types.DecimalOf(10, 2)))), true, true},
		{"UUID", of(types.UUID), true, true},
		{"STRING", of(types.String), false, true},
		{"BYTES", must(types.NullableOf(of(types.Bytes))), false, true},
		{"JSON", must(types.NullableOf(of(types.JSON))), false, false},
		{"Struct(INT64)", structOf(of(types.Int64)), false, true},
		{"Struct(JSON)", jsonStruct, false, false},
		{"Array(Struct(JSON))", must(types.ArrayOf(jsonStruct)), false, false},
		{"Map(STRING, JSON)", must(types.MapOf(of(types.String), of(types.JSON))), false, false},
		{"Map(STRING, INT64)", must(types.MapOf(of(types.String), of(types.Int64))), false, true},
	} {
		if got := FixedSize(c.typ); got != c.fixed {
			t.Errorf("FixedSize(%s) = %t", c.name, got)
		}
		if got := EqualSize(c.typ); got != c.equal {
			t.Errorf("EqualSize(%s) = %t", c.name, got)
		}
	}
}
