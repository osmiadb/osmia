package colpart

import (
	"bytes"
	"cmp"
	"math"
	"math/rand/v2"
	"testing"
)

// checkOrder fails when the encoding of two values does not compare as cmp
// compares the values.
func checkOrder[T any](t *testing.T, name string, vs []T, enc func(T) []byte, compare func(a, b T) int) {
	t.Helper()
	for _, a := range vs {
		for _, b := range vs {
			if got, want := bytes.Compare(enc(a), enc(b)), compare(a, b); got != want {
				t.Fatalf("%s: the bounds of %v and %v compare as %d, and the values as %d", name, a, b, got, want)
			}
		}
	}
}

// TestBoundsOrderAsTheValues checks each Bound function on edge values and
// random values.
func TestBoundsOrderAsTheValues(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	ints := []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64}
	uints := []uint64{0, 1, 1 << 63, math.MaxUint64}
	floats := []float64{-math.MaxFloat64, -1, -math.SmallestNonzeroFloat64, math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, 0.1, 1, math.MaxFloat64}
	decimals := []Decimal128{{Hi: math.MinInt64}, {Hi: -1, Lo: math.MaxUint64}, {Hi: -1}, {}, {Lo: 1}, {Hi: 1}, {Hi: math.MaxInt64, Lo: math.MaxUint64}}
	uuids := [][16]byte{{}, {0, 1}, {1}, {0xff}}
	for range 50 {
		ints = append(ints, int64(r.Uint64()))
		uints = append(uints, r.Uint64())
		floats = append(floats, math.Float64frombits(r.Uint64()&^(0x7ff<<52)))
		decimals = append(decimals, Decimal128{Hi: int64(r.Uint64()), Lo: r.Uint64()})
	}
	checkOrder(t, "BOOL", []bool{false, true}, BoolBound, func(a, b bool) int {
		return cmp.Compare(boolInt(a), boolInt(b))
	})
	checkOrder(t, "INT64", ints, Int64Bound, cmp.Compare[int64])
	checkOrder(t, "UINT64", uints, Uint64Bound, cmp.Compare[uint64])
	checkOrder(t, "FLOAT64", floats, Float64Bound, cmp.Compare[float64])
	checkOrder(t, "DECIMAL", decimals, DecimalBound, func(a, b Decimal128) int {
		if c := cmp.Compare(a.Hi, b.Hi); c != 0 {
			return c
		}
		return cmp.Compare(a.Lo, b.Lo)
	})
	checkOrder(t, "UUID", uuids, Bytes16Bound, func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// TestStringBoundsHoldEachValue checks that the bounds of a STRING value
// have at most ZoneStringBoundBytes bytes, and hold the value and each
// value that the bounds of other values put on the same side.
func TestStringBoundsHoldEachValue(t *testing.T) {
	long := bytes.Repeat([]byte("é"), 100)
	vs := [][]byte{nil, []byte("a"), bytes.Repeat([]byte("z"), 64), bytes.Repeat([]byte("z"), 65), long, append(bytes.Repeat([]byte("a"), 63), 0xfe, 'x')}
	for _, v := range vs {
		lo := StringLowerBound(v)
		hi, ok := StringUpperBound(v)
		if !ok || len(lo) > ZoneStringBoundBytes || len(hi) > ZoneStringBoundBytes {
			t.Fatalf("the value of %d bytes has the bounds of %d and %d bytes, ok %v", len(v), len(lo), len(hi), ok)
		}
		if bytes.Compare(lo, v) > 0 || bytes.Compare(v, hi) > 0 {
			t.Fatalf("the value %q is outside its bounds %q and %q", v, lo, hi)
		}
		if len(v) <= ZoneStringBoundBytes && (!bytes.Equal(lo, v) || !bytes.Equal(hi, v)) {
			t.Fatalf("a short value %q has the bounds %q and %q, want itself", v, lo, hi)
		}
	}
	if _, ok := StringUpperBound(bytes.Repeat([]byte{0xff}, 65)); ok {
		t.Error("a value that starts with 64 bytes of 0xFF has an upper bound")
	}
	p64 := bytes.Repeat([]byte("a"), ZoneStringBoundBytes)
	hi, ok := StringPrefixUpperBound(p64)
	wantHi := append(bytes.Repeat([]byte("a"), ZoneStringBoundBytes-1), 'b')
	if !ok || !bytes.Equal(hi, wantHi) {
		t.Fatalf("StringPrefixUpperBound(64*'a') = (%q, %v), want (%q, true)", hi, ok, wantHi)
	}
	actual := append(bytes.Clone(p64), "zzz"...)
	if bytes.Compare(actual, hi) > 0 {
		t.Fatalf("actual %q exceeds prefix upper bound %q", actual, hi)
	}
	trailFF := append(bytes.Repeat([]byte("a"), ZoneStringBoundBytes-1), 0xff)
	hiFF, ok := StringPrefixUpperBound(trailFF)
	wantFF := append(bytes.Repeat([]byte("a"), ZoneStringBoundBytes-2), 'b')
	if !ok || !bytes.Equal(hiFF, wantFF) {
		t.Fatalf("StringPrefixUpperBound(63*'a'+0xff) = (%x, %v), want (%x, true)", hiFF, ok, wantFF)
	}
	if _, ok := StringPrefixUpperBound(bytes.Repeat([]byte{0xff}, ZoneStringBoundBytes)); ok {
		t.Error("a 64-byte prefix of 0xFF has an upper bound")
	}
	shortP := []byte("abc")
	hiShort, ok := StringPrefixUpperBound(shortP)
	if !ok || !bytes.Equal(hiShort, []byte("abd")) {
		t.Fatalf("StringPrefixUpperBound(%q) = (%q, %v), want (%q, true)", shortP, hiShort, ok, "abd")
	}
}
