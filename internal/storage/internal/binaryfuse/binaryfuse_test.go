package binaryfuse

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestBuildAndLookupAcrossTinyAndLargeSets(t *testing.T) {
	// Test every tiny size 0..64 plus representative larger sizes.
	sizes := make([]int, 0, 75)
	for n := range 65 {
		sizes = append(sizes, n)
	}
	sizes = append(sizes, 100, 303, 304, 1009, 1010, 5000, 20000)

	for _, n := range sizes {
		keys := make([][]byte, n)
		for i := range n {
			keys[i] = fmt.Appendf(nil, "key-%08d", i)
		}
		f := BuildKeys(keys)
		if (n == 0) != f.Empty() {
			t.Fatalf("n=%d: Empty() = %t, want %t", n, f.Empty(), n == 0)
		}
		enc := Append(nil, f)
		if len(enc) != f.ByteSize() {
			t.Fatalf("n=%d: len(Append) = %d, want ByteSize %d", n, len(enc), f.ByteSize())
		}
		dec, err := Decode(enc)
		if err != nil {
			t.Fatalf("n=%d: Decode failed: %v", n, err)
		}
		if !bytes.Equal(enc, Append(nil, dec)) {
			t.Fatalf("n=%d: round-trip encoding mismatch", n)
		}
		// Zero false negatives.
		for _, k := range keys {
			if !dec.MayContain(k) {
				t.Fatalf("n=%d: false negative for key %q", n, k)
			}
		}
		// Size bound: at most HeaderSize + 2*n + 128 bytes for all n.
		if n > 0 {
			if maxSize := HeaderSize + 2*n + 128; len(enc) > maxSize {
				t.Fatalf("n=%d: encoded size %d exceeds bound %d", n, len(enc), maxSize)
			}
		}
	}
}

func TestFalsePositiveRateAndSpaceEfficiency(t *testing.T) {
	const n = 50000
	hashes := make([]uint64, n)
	for i := range n {
		hashes[i] = HashKey(fmt.Appendf(nil, "present-%08d", i))
	}
	f := Build(hashes)
	enc := Append(nil, f)
	bpk := float64(len(enc)) / float64(n)
	if bpk > 1.35 {
		t.Fatalf("encoded size %.3f B/key for %d keys, want <= 1.35 B/key", bpk, n)
	}
	for _, h := range hashes {
		if !f.MayContainHash(h) {
			t.Fatalf("false negative for hash %d", h)
		}
	}
	const probes = 20000
	fp := 0
	for i := range probes {
		if f.MayContain(fmt.Appendf(nil, "absent-%08d", i)) {
			fp++
		}
	}
	// Expected FPR is 1/256 (~0.39%), ~78 false positives in 20000 probes.
	if fp > 160 {
		t.Fatalf("false positive count %d / %d (%.3f%%) is too high, want <= 0.8%%", fp, probes, 100*float64(fp)/probes)
	}
	if fp == 0 {
		t.Fatalf("false positive count 0 / %d suggests filter is not populating fingerprints", probes)
	}
}

func TestBuildIsDeterministicAndOrderIndependent(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	hashes := make([]uint64, 500)
	for i := range hashes {
		hashes[i] = rng.Uint64()
	}
	// Include duplicates to verify deduplication.
	withDups := append(slices.Clone(hashes), hashes[:25]...)
	shuffled := slices.Clone(withDups)
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	a := Append(nil, Build(hashes))
	b := Append(nil, Build(withDups))
	c := Append(nil, Build(shuffled))
	if !bytes.Equal(a, b) || !bytes.Equal(a, c) {
		t.Fatal("Build produced different bytes for equivalent hash sets")
	}
}

func TestEmptyFilterRejectsAllKeys(t *testing.T) {
	f := Build(nil)
	enc := Append(nil, f)
	if len(enc) != HeaderSize {
		t.Fatalf("empty filter encoded length = %d, want %d", len(enc), HeaderSize)
	}
	dec, err := Decode(enc)
	if err != nil {
		t.Fatalf("Decode empty filter: %v", err)
	}
	for _, k := range [][]byte{{}, {0}, []byte("a"), []byte("hello")} {
		if dec.MayContain(k) {
			t.Fatalf("empty filter matched key %q", k)
		}
	}
}

func TestDecodeRejectsCorruptAndNonCanonicalBytes(t *testing.T) {
	good := Append(nil, BuildKeys([][]byte{[]byte("a"), []byte("b"), []byte("c")}))
	empty := Append(nil, Build(nil))

	cases := []struct {
		name string
		body []byte
		want string
	}{
		{"short header", empty[:HeaderSize-1], "fewer than"},
		{"empty with non-zero seed", func() []byte {
			b := slices.Clone(empty)
			b[0] = 1
			return b
		}(), "non-canonical"},
		{"empty with non-zero segLog2", func() []byte {
			b := slices.Clone(empty)
			b[12] = 2
			return b
		}(), "non-canonical"},
		{"empty with trailing byte", append(slices.Clone(empty), 0), "non-canonical"},
		{"segLog2 too small", func() []byte {
			b := slices.Clone(good)
			b[12] = minSegLog2 - 1
			return b
		}(), "segment log2"},
		{"segLog2 too large", func() []byte {
			b := slices.Clone(good)
			b[12] = maxSegLog2 + 1
			return b
		}(), "segment log2"},
		{"array length overflow", func() []byte {
			b := slices.Clone(good)
			binary.LittleEndian.PutUint32(b[8:12], math.MaxUint32)
			b[12] = maxSegLog2
			return b
		}(), "array length"},
		{"truncated fingerprints", good[:len(good)-1], "fingerprint bytes"},
		{"extra trailing fingerprint byte", append(slices.Clone(good), 0), "fingerprint bytes"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode(c.body)
			if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Decode = %v, want ErrDataCorrupted containing %q", err, c.want)
			}
		})
	}
}

func TestHashKeyDistinguishesEdgeKeys(t *testing.T) {
	keys := [][]byte{
		{},
		{0},
		{0, 0},
		{1},
		{1, 0},
		bytes.Repeat([]byte{'a'}, 7),
		bytes.Repeat([]byte{'a'}, 8),
		bytes.Repeat([]byte{'a'}, 9),
		bytes.Repeat([]byte{'a'}, 4096),
		append(bytes.Repeat([]byte{'a'}, 4095), 'b'),
	}
	seen := map[uint64][]byte{}
	for _, k := range keys {
		h := HashKey(k)
		if prev, dup := seen[h]; dup {
			t.Fatalf("HashKey collision between %x and %x", prev, k)
		}
		seen[h] = k
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Append(nil, Build(nil)))
	f.Add(Append(nil, BuildKeys([][]byte{[]byte("a")})))
	f.Add(Append(nil, BuildKeys([][]byte{[]byte("apple"), []byte("apricot"), []byte("banana")})))
	f.Fuzz(func(t *testing.T, b []byte) {
		var flt Filter
		var err error
		fuzzcheck.Alloc(t, len(b), func() { flt, err = Decode(b) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Decode = %v, want ErrDataCorrupted", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "binary fuse filter", b, Append(nil, flt))
		// Ensure lookup never panics on any decoded filter.
		_ = flt.MayContain(nil)
		_ = flt.MayContain([]byte("probe"))
		_ = flt.MayContainHash(math.MaxUint64)
	})
}
