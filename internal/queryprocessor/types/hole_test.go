package types

import (
	"math"
	"testing"
)

func TestHoleMemorySizeRejectsASizeThatOverflowsInt(t *testing.T) {
	largest := Value{kind: Kind(holeKind), i: math.MaxInt}
	if size, ok := HoleMemorySize(largest); !ok || size != math.MaxInt {
		t.Fatalf("HoleMemorySize(hole of MaxInt) = (%d, %v), want (%d, true)", size, ok, math.MaxInt)
	}
	defer func() {
		const want = "types: hole memory size overflows int"
		if r := recover(); r != want {
			t.Errorf("HoleMemorySize(hole of MaxInt+1) panicked with %v, want %q", r, want)
		}
	}()
	HoleMemorySize(Value{kind: Kind(holeKind), i: uint64(math.MaxInt) + 1})
}
