// Package fuzzcheck checks the two properties that every decoder of bytes
// from the disk has, for the fuzz targets of the storage engine.
//
//  1. A decode and then an encode give the same bytes. A decoder that
//     accepts two encodings of one value would let a damaged file pass as a
//     good one, and the name of a file is the hash of its bytes.
//  2. The memory that a decode allocates is bounded for each byte of the
//     input. A decoder that allocates by a length in its input could
//     otherwise take all the memory from a few damaged bytes.
package fuzzcheck

import (
	"bytes"
	"math"
	"runtime"
	"testing"
)

// AllocBound is the most bytes that a decoder may allocate for an input of n
// bytes: a fixed part, and a part for each byte of the input.
func AllocBound(n int) uint64 { return 4096 + 8*uint64(n) }

// Alloc runs decode, and fails the test when it allocates more than
// AllocBound(n). The count of the runtime is of the whole process, and the
// fuzzing engine allocates in goroutines of its own. So Alloc runs decode
// three times, and takes the smallest count. decode must give the same
// result each time.
func Alloc(t testing.TB, n int, decode func()) {
	t.Helper()
	got := uint64(math.MaxUint64)
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		decode()
		runtime.ReadMemStats(&after)
		got = min(got, after.TotalAlloc-before.TotalAlloc)
	}
	if got > AllocBound(n) {
		t.Fatalf("the decoder allocated %d bytes for an input of %d bytes, more than the bound of %d", got, n, AllocBound(n))
	}
}

// SameBytes fails the test when again, the encoding of what a decoder read
// from input, is not input. what names the thing that the bytes encode.
func SameBytes(t testing.TB, what string, input, again []byte) {
	t.Helper()
	if bytes.Equal(input, again) {
		return
	}
	at := 0
	for at < len(input) && at < len(again) && input[at] == again[at] {
		at++
	}
	t.Fatalf("the %s decodes from %d bytes and encodes again to %d bytes, which differ first at the byte %d", what, len(input), len(again), at)
}
