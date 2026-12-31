package sqlmodel_test

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestComparatorsMatchTypes(t *testing.T) {
	type pair struct {
		h history.Value
		e types.Value
	}
	mustDec := func(s string) pair {
		t.Helper()
		d, err := decimal.Parse(s)
		if err != nil {
			t.Fatalf("decimal.Parse(%q): %v", s, err)
		}
		return pair{h: history.DecimalValue(s), e: types.DecimalValue(d)}
	}
	negZero := math.Copysign(0, -1)

	groups := [][]pair{
		// Int64 including extremes.
		{
			{history.Int64Value(math.MinInt64), types.Int64Value(math.MinInt64)},
			{history.Int64Value(-10), types.Int64Value(-10)},
			{history.Int64Value(0), types.Int64Value(0)},
			{history.Int64Value(10), types.Int64Value(10)},
			{history.Int64Value(math.MaxInt64), types.Int64Value(math.MaxInt64)},
		},
		// String: byte order, embedded NUL, prefixes, UTF-8.
		{
			{history.StringValue(""), types.StringValue("")},
			{history.StringValue("a"), types.StringValue("a")},
			{history.StringValue("a\x00"), types.StringValue("a\x00")},
			{history.StringValue("a\x01"), types.StringValue("a\x01")},
			{history.StringValue("b"), types.StringValue("b")},
			{history.StringValue("é"), types.StringValue("é")},
		},
		// Decimal: negative values and differing scales.
		{
			mustDec("-1.05"),
			mustDec("-1.00"),
			mustDec("0.0"),
			mustDec("0.05"),
			mustDec("0.55"),
			mustDec("1.00"),
			mustDec("1.05"),
		},
		// Float64: -0.0, +0.0, and finite values.
		{
			{history.Float64Value(-math.MaxFloat64), types.Float64Value(-math.MaxFloat64)},
			{history.Float64Value(-1.5), types.Float64Value(-1.5)},
			{history.Float64Value(-math.SmallestNonzeroFloat64), types.Float64Value(-math.SmallestNonzeroFloat64)},
			{history.Float64Value(negZero), types.Float64Value(negZero)},
			{history.Float64Value(0), types.Float64Value(0)},
			{history.Float64Value(1.5), types.Float64Value(1.5)},
		},
	}

	hNull := history.NullValue()
	for _, vals := range groups {
		for _, a := range vals {
			for _, b := range vals {
				cSM, err := sqlmodel.CompareValues(a.h, b.h)
				if err != nil {
					t.Fatalf("sqlmodel.CompareValues(%v, %v): %v", a.h, b.h, err)
				}
				cT := types.Compare(a.e, b.e)
				if cSM != cT {
					t.Errorf("Compare(%v, %v): sqlmodel=%d types=%d", a.h, b.h, cSM, cT)
				}
				eqSM := sqlmodel.SameStoredValue(a.h, b.h)
				eqT := types.SameStoredValue(a.e, b.e)
				if eqSM != eqT {
					t.Errorf("SameStoredValue(%v, %v): sqlmodel=%t types=%t", a.h, b.h, eqSM, eqT)
				}
				for _, desc := range []bool{false, true} {
					want := cSM
					if desc {
						want = -want
					}
					for _, nf := range []bool{false, true} {
						got, err := sqlmodel.SortOrder(a.h, b.h, desc, nf)
						if err != nil || got != want {
							t.Errorf("SortOrder(%v, %v, desc=%t, nf=%t) = %d, %v; want %d", a.h, b.h, desc, nf, got, err, want)
						}
					}
				}
			}
			// Direct sqlmodel.SortOrder assertions for NULL placement in both directions.
			for _, desc := range []bool{false, true} {
				for _, nf := range []bool{false, true} {
					wantNullFirst := -1
					wantNonNullFirst := 1
					if !nf {
						wantNullFirst = 1
						wantNonNullFirst = -1
					}
					if got, err := sqlmodel.SortOrder(hNull, a.h, desc, nf); err != nil || got != wantNullFirst {
						t.Errorf("SortOrder(NULL, %v, desc=%t, nf=%t) = %d, %v; want %d", a.h, desc, nf, got, err, wantNullFirst)
					}
					if got, err := sqlmodel.SortOrder(a.h, hNull, desc, nf); err != nil || got != wantNonNullFirst {
						t.Errorf("SortOrder(%v, NULL, desc=%t, nf=%t) = %d, %v; want %d", a.h, desc, nf, got, err, wantNonNullFirst)
					}
					if got, err := sqlmodel.SortOrder(hNull, hNull, desc, nf); err != nil || got != 0 {
						t.Errorf("SortOrder(NULL, NULL, desc=%t, nf=%t) = %d, %v; want 0", desc, nf, got, err)
					}
				}
			}
			if !sqlmodel.SameStoredValue(hNull, hNull) || sqlmodel.SameStoredValue(hNull, a.h) || sqlmodel.SameStoredValue(a.h, hNull) {
				t.Errorf("NULL SameStoredValue mismatch for %v", a.h)
			}
		}
	}

	// NaN and -Inf are rejected by types.Float64Value; verify sqlmodel's own deterministic order.
	nan := math.NaN()
	for _, tc := range []struct {
		a, b float64
		want int
	}{
		{nan, nan, 0},
		{nan, math.Inf(-1), -1},
		{math.Inf(-1), nan, 1},
		{nan, 1, -1},
	} {
		if c, err := sqlmodel.CompareValues(history.Float64Value(tc.a), history.Float64Value(tc.b)); err != nil || c != tc.want {
			t.Errorf("sqlmodel.CompareValues(%v, %v) = %d, %v; want %d", tc.a, tc.b, c, err, tc.want)
		}
	}
}
