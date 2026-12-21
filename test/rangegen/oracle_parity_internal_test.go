package rangegen

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
)

func TestCompareResultRowsUsesSQLModelCanonicalOrder(t *testing.T) {
	// Ordered comparison respects row position and Value equality.
	r1 := [][]Value{{DecVal(100), StrVal("a")}, {NullVal(sqltypes.Int64), ArrVal("x")}}
	r2 := [][]Value{{DecVal(100), StrVal("a")}, {NullVal(sqltypes.Int64), ArrVal("x")}}
	rSwapped := [][]Value{r1[1], r1[0]}
	if diff := compareResultRows(r1, r2, true); diff != "" {
		t.Fatalf("equal ordered rows differed: %s", diff)
	}
	if diff := compareResultRows(r1, rSwapped, true); diff == "" {
		t.Fatal("swapped ordered rows compared equal")
	}
	// Unordered comparison ignores row order and distinguishes NULL from values
	// and distinct Array/Decimal values.
	if diff := compareResultRows(r1, rSwapped, false); diff != "" {
		t.Fatalf("swapped unordered rows differed: %s", diff)
	}
	rDiff := [][]Value{{DecVal(105), StrVal("a")}, {NullVal(sqltypes.Int64), ArrVal("x")}}
	if diff := compareResultRows(r1, rDiff, false); diff == "" {
		t.Fatal("distinct unordered rows compared equal")
	}
}
