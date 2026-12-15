package bitmap

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// boundsBitmaps returns bitmaps with each kind of container, in the first
// chunk, in a middle chunk, and in the last chunk of the row IDs, and bitmaps
// with spans.
func boundsBitmaps(t *testing.T) []*RoaringBitmap {
	t.Helper()
	var out []*RoaringBitmap
	for i, kind := range []string{"array", "bitset", "run"} {
		for j, high := range []uint64{0, 7, maxChunks - 1} {
			rb, _ := makeTypedRoaring(t, kind, high, uint64(10*i+j+1))
			out = append(out, rb)
		}
	}
	span := NewRoaring()
	span.AddRange(3<<16, 9<<16)
	out = append(out, span)
	tail := NewRoaring()
	tail.AddRange(math.MaxUint64-(3<<16), math.MaxUint64)
	tail.Add(math.MaxUint64)
	out = append(out, tail)
	mixed := NewRoaring()
	mixed.Add(5)
	mixed.AddRange(2<<16, 4<<16+17)
	mixed.Add(1 << 40)
	out = append(out, mixed)
	return out
}

// The smallest and the largest row ID, and the test of a range, agree with
// the row IDs of the bitmap, for each kind of container, for spans, and at
// the ends of the row IDs.
func TestTheBoundsAndTheRangeTestOfABitmapAgreeWithItsRowIDs(t *testing.T) {
	if _, ok := NewRoaring().Minimum(); ok {
		t.Fatal("an empty bitmap has a minimum")
	}
	if _, ok := NewRoaring().Maximum(); ok {
		t.Fatal("an empty bitmap has a maximum")
	}
	if NewRoaring().HasAnyInRange(0, math.MaxUint64) {
		t.Fatal("an empty bitmap has a row ID in the range of all row IDs")
	}
	rng := rand.New(rand.NewPCG(1519, 2))
	for n, rb := range boundsBitmaps(t) {
		var runs [][2]uint64
		for s, e := range rb.Ranges() {
			runs = append(runs, [2]uint64{s, e - 1})
		}
		lo, hi := runs[0][0], runs[len(runs)-1][1]
		if got, ok := rb.Minimum(); !ok || got != lo {
			t.Fatalf("bitmap %d: Minimum = (%d, %t), want (%d, true)", n, got, ok, lo)
		}
		if got, ok := rb.Maximum(); !ok || got != hi {
			t.Fatalf("bitmap %d: Maximum = (%d, %t), want (%d, true)", n, got, ok, hi)
		}
		want := func(a, b uint64) bool {
			return slices.ContainsFunc(runs, func(r [2]uint64) bool { return r[0] <= b && a <= r[1] })
		}
		var probes []uint64
		for _, r := range runs {
			probes = append(probes, r[0], r[1], r[0]-1, r[1]+1)
		}
		for range 64 {
			probes = append(probes, rng.Uint64(), lo+rng.Uint64N(hi-lo+1))
		}
		probes = append(probes, 0, math.MaxUint64)
		for _, a := range probes {
			for _, b := range probes[:16] {
				if got := rb.HasAnyInRange(a, b); got != (a <= b && want(a, b)) {
					t.Fatalf("bitmap %d: HasAnyInRange(%d, %d) = %t, want %t", n, a, b, got, !got)
				}
			}
		}
	}
}

// The length of the canonical encoding is the length of the bytes that
// Encode builds, for each kind of container, for spans, after a union, and
// after RunOptimize, which does not change it.
func TestTheEncodedLengthIsTheLengthOfTheEncoding(t *testing.T) {
	all := boundsBitmaps(t)
	if got := NewRoaring().EncodedLen(); got != 0 {
		t.Fatalf("the empty bitmap has an encoding of %d bytes, want 0", got)
	}
	for i, a := range all {
		if got, want := a.EncodedLen(), len(a.Encode()); got != want {
			t.Fatalf("bitmap %d: EncodedLen = %d, want %d", i, got, want)
		}
		for j, b := range all {
			u := a.Clone()
			u.Or(b)
			want := len(u.Encode())
			if got := u.EncodedLen(); got != want {
				t.Fatalf("union %d|%d: EncodedLen = %d, want %d", i, j, got, want)
			}
			u.RunOptimize()
			if got := u.EncodedLen(); got != want {
				t.Fatalf("union %d|%d after RunOptimize: EncodedLen = %d, want %d", i, j, got, want)
			}
		}
	}
}
