// Package fuzzcheck checks the two properties that every decoder of bytes
// from the disk or the WAL has:
//
//  1. A decode and then an encode give the same bytes (except inputs that
//     carry forward-compatible extension fields skipped by this build). A
//     decoder that accepts two encodings of one value lets a damaged file
//     pass as a good one and breaks content-addressed names and digests.
//  2. The memory that a decode allocates is bounded for each byte of the
//     input. A decoder that allocates by a length in its input could
//     otherwise exhaust memory from a few damaged bytes instead of halting
//     with corrupted data.
package fuzzcheck

import (
	"bytes"
	"math"
	"runtime"
	"sync"
	"testing"
)

// allocMu serializes process-global runtime.ReadMemStats windows so
// concurrent callers do not corrupt each other's TotalAlloc delta.
var allocMu sync.Mutex

// DefaultPerByte is the default byte-per-input-byte allocation multiplier for
// compact binary decoders.
const DefaultPerByte uint64 = 8

// AllocBound is the most bytes that a compact binary decoder may allocate for
// an input of n bytes: a fixed part, and DefaultPerByte bytes for each byte
// of the input.
func AllocBound(n int) uint64 { return AllocBoundPerByte(n, DefaultPerByte) }

// AllocBoundPerByte is the most bytes that a decoder with a per-input-byte
// multiplier of perByte may allocate for an input of n bytes.
func AllocBoundPerByte(n int, perByte uint64) uint64 { return 4096 + perByte*uint64(n) }

// Alloc runs decode, and fails the test when it allocates more than
// AllocBound(n). The count of the runtime is of the whole process, and the
// fuzzing engine allocates in goroutines of its own. So Alloc runs decode
// three times, and takes the smallest count. decode must give the same
// result each time.
func Alloc(t testing.TB, n int, decode func()) {
	t.Helper()
	AllocPerByte(t, n, DefaultPerByte, decode)
}

// AllocPerByte runs decode, and fails the test when it allocates more than
// AllocBoundPerByte(n, perByte). Use Alloc for compact binary formats and
// AllocPerByte for formats whose Go in-memory representation has a higher
// linear constant (such as Protobuf messages or Roaring containers).
// Callers must run non-parallel because runtime.ReadMemStats is process-global;
// allocMu serializes concurrent in-process callers.
func AllocPerByte(t testing.TB, n int, perByte uint64, decode func()) {
	t.Helper()
	bound := AllocBoundPerByte(n, perByte)
	allocMu.Lock()
	defer allocMu.Unlock()
	got := uint64(math.MaxUint64)
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		decode()
		runtime.ReadMemStats(&after)
		got = min(got, after.TotalAlloc-before.TotalAlloc)
	}
	if got > bound {
		t.Fatalf("the decoder allocated %d bytes for an input of %d bytes, more than the bound of %d", got, n, bound)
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
