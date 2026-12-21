package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
)

func truthStateOf(a *batchTruth, i int) batchTruthState {
	switch {
	case a.t.Test(i):
		return truthTrue
	case a.f.Test(i):
		return truthFalse
	case a.skip.Test(i):
		return truthSkip
	default:
		return truthUnknown
	}
}

func truthBitCount(a *batchTruth, i int) int {
	n := 0
	if a.t.Test(i) {
		n++
	}
	if a.f.Test(i) {
		n++
	}
	if a.skip.Test(i) {
		n++
	}
	return n
}

func TestSetTruthCoversAllStatesAndClearsPriorBits(t *testing.T) {
	states := []batchTruthState{truthUnknown, truthTrue, truthFalse, truthSkip}
	for _, from := range states {
		for _, to := range states {
			var bt batchTruth
			const row = 7
			setTruth(&bt, row, from)
			if got := truthStateOf(&bt, row); got != from {
				t.Fatalf("setTruth(%d) = %d, want %d", from, got, from)
			}
			setTruth(&bt, row, to)
			if got := truthStateOf(&bt, row); got != to {
				t.Fatalf("setTruth(%d -> %d) = %d, want %d", from, to, got, to)
			}
			wantBits := 1
			if to == truthUnknown {
				wantBits = 0
			}
			if got := truthBitCount(&bt, row); got != wantBits {
				t.Fatalf("setTruth(%d -> %d) set %d bits, want %d", from, to, got, wantBits)
			}
		}
	}
}

func TestBatchTruthAndOrTables(t *testing.T) {
	sel := colpart.Selection{0}
	cases := []struct {
		a, b    batchTruthState
		wantAnd batchTruthState
		wantOr  batchTruthState
	}{
		{truthTrue, truthTrue, truthTrue, truthTrue},
		{truthTrue, truthFalse, truthFalse, truthTrue},
		{truthTrue, truthUnknown, truthUnknown, truthTrue},
		{truthTrue, truthSkip, truthSkip, truthTrue},
		{truthFalse, truthFalse, truthFalse, truthFalse},
		{truthFalse, truthUnknown, truthFalse, truthUnknown},
		{truthFalse, truthSkip, truthFalse, truthSkip},
		{truthUnknown, truthUnknown, truthUnknown, truthUnknown},
		{truthUnknown, truthSkip, truthSkip, truthSkip},
		{truthSkip, truthSkip, truthSkip, truthSkip},
	}
	for _, tc := range cases {
		var aAnd, bAnd, aOr, bOr batchTruth
		setTruth(&aAnd, 0, tc.a)
		setTruth(&bAnd, 0, tc.b)
		and(&aAnd, &bAnd, sel)
		if got := truthStateOf(&aAnd, 0); got != tc.wantAnd {
			t.Errorf("and(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.wantAnd)
		}
		setTruth(&aOr, 0, tc.a)
		setTruth(&bOr, 0, tc.b)
		or(&aOr, &bOr, sel)
		if got := truthStateOf(&aOr, 0); got != tc.wantOr {
			t.Errorf("or(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.wantOr)
		}
	}
}
