package bitmap

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestChunkCanonicalSelectionAndRoundTrips(t *testing.T) {
	// Empty chunk encodes to nil and decodes back to empty.
	var empty Chunk
	if enc := empty.Encode(); enc != nil {
		t.Fatalf("empty.Encode() = %x, want nil", enc)
	}
	decEmpty, err := DecodeChunk(nil)
	if err != nil || !decEmpty.IsEmpty() {
		t.Fatalf("DecodeChunk(nil) = empty:%v, err:%v", decEmpty.IsEmpty(), err)
	}

	// Single bit -> Array (3 bytes < Run 5 bytes).
	var single Chunk
	single.Set(0)
	enc := single.Encode()
	if len(enc) != 3 || enc[0] != TagArray {
		t.Fatalf("single bit encoded as tag=%02x len=%d, want TagArray len=3", enc[0], len(enc))
	}

	// Two contiguous bits -> Array (5 bytes ties Run 5 bytes, canonical prefers Array).
	var two Chunk
	two.Set(10)
	two.Set(11)
	enc = two.Encode()
	if len(enc) != 5 || enc[0] != TagArray {
		t.Fatalf("2 contiguous bits encoded as tag=%02x len=%d, want TagArray len=5", enc[0], len(enc))
	}

	// Three contiguous bits -> Run (5 bytes < Array 7 bytes).
	var three Chunk
	three.Set(10)
	three.Set(11)
	three.Set(12)
	enc = three.Encode()
	if len(enc) != 5 || enc[0] != TagRun {
		t.Fatalf("3 contiguous bits encoded as tag=%02x len=%d, want TagRun len=5", enc[0], len(enc))
	}

	// Contiguous run crossing 64-bit word boundary (62..66) -> 1 Run of 5 bytes.
	var cross Chunk
	for i := uint16(62); i <= 66; i++ {
		cross.Set(i)
	}
	enc = cross.Encode()
	if len(enc) != 5 || enc[0] != TagRun {
		t.Fatalf("cross-word run encoded as tag=%02x len=%d, want TagRun len=5", enc[0], len(enc))
	}
	decCross, err := DecodeChunk(enc)
	if err != nil || decCross != cross {
		t.Fatalf("DecodeChunk(cross) mismatch: err=%v", err)
	}

	// Full 4,096-bit chunk -> 1 Run [0..4095], 5 bytes.
	var full Chunk
	for i := range uint16(ChunkBits) {
		full.Set(i)
	}
	enc = full.Encode()
	if len(enc) != 5 || enc[0] != TagRun {
		t.Fatalf("full chunk encoded as tag=%02x len=%d, want TagRun len=5", enc[0], len(enc))
	}
	decFull, err := DecodeChunk(enc)
	if err != nil || decFull != full || decFull.Cardinality() != ChunkBits {
		t.Fatalf("DecodeChunk(full) card=%d err=%v", decFull.Cardinality(), err)
	}

	// Exactly 256 isolated bits (256 runs) -> Array (513 bytes, ties Bitmap, canonical prefers Array).
	var arr256 Chunk
	for i := range uint16(MaxArrayCount) {
		arr256.Set(i * 16)
	}
	enc = arr256.Encode()
	if len(enc) != 1+2*MaxArrayCount || enc[0] != TagArray {
		t.Fatalf("256 isolated bits encoded as tag=%02x len=%d, want TagArray len=513", enc[0], len(enc))
	}
	dec256, err := DecodeChunk(enc)
	if err != nil || dec256 != arr256 {
		t.Fatalf("DecodeChunk(arr256) err=%v", err)
	}

	// 257 isolated bits (257 runs) -> Bitmap (513 bytes).
	var bm257 Chunk
	for i := range uint16(MaxArrayCount + 1) {
		bm257.Set(i * 15)
	}
	enc = bm257.Encode()
	if len(enc) != ChunkBitmapEncodedBytes || enc[0] != TagBitmap {
		t.Fatalf("257 isolated bits encoded as tag=%02x len=%d, want TagBitmap len=513", enc[0], len(enc))
	}
	dec257, err := DecodeChunk(enc)
	if err != nil || dec257 != bm257 {
		t.Fatalf("DecodeChunk(bm257) err=%v", err)
	}

	// 127 runs of length 4 (508 bits) -> Run (1+4*127 = 509 bytes < 513 bytes).
	var run127 Chunk
	for r := range uint16(MaxRunCount) {
		for k := range uint16(4) {
			run127.Set(r*6 + k)
		}
	}
	enc = run127.Encode()
	if len(enc) != 1+4*MaxRunCount || enc[0] != TagRun {
		t.Fatalf("127 runs of 4 encoded as tag=%02x len=%d, want TagRun len=509", enc[0], len(enc))
	}
	dec127, err := DecodeChunk(enc)
	if err != nil || dec127 != run127 {
		t.Fatalf("DecodeChunk(run127) err=%v", err)
	}

	// 128 runs of length 4 (512 bits) -> Bitmap (513 bytes ties Run 513 bytes, canonical prefers Bitmap).
	var run128 Chunk
	for r := range uint16(MaxRunCount + 1) {
		for k := range uint16(4) {
			run128.Set(r*6 + k)
		}
	}
	enc = run128.Encode()
	if len(enc) != ChunkBitmapEncodedBytes || enc[0] != TagBitmap {
		t.Fatalf("128 runs of 4 encoded as tag=%02x len=%d, want TagBitmap len=513", enc[0], len(enc))
	}
	dec128, err := DecodeChunk(enc)
	if err != nil || dec128 != run128 {
		t.Fatalf("DecodeChunk(run128) err=%v", err)
	}
}

func TestChunkRandomModelRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 780))
	for iter := range 200 {
		var c Chunk
		model := map[uint16]bool{}
		// Exercise sparse, medium, dense, and run-heavy distributions.
		switch iter % 4 {
		case 0: // sparse random
			n := rng.IntN(300)
			for range n {
				v := uint16(rng.IntN(ChunkBits))
				c.Set(v)
				model[v] = true
			}
		case 1: // dense random
			for i := range uint16(ChunkBits) {
				if rng.IntN(3) == 0 {
					c.Set(i)
					model[i] = true
				}
			}
		case 2: // random runs
			nRuns := rng.IntN(160)
			for range nRuns {
				s := uint16(rng.IntN(ChunkBits))
				l := uint16(rng.IntN(40) + 1)
				for k := range l {
					if int(s)+int(k) >= ChunkBits {
						break
					}
					c.Set(s + k)
					model[s+k] = true
				}
			}
		case 3: // ApplyChunk mutations
			var raw []byte
			for range 5 {
				var setList, clearList []uint16
				for range rng.IntN(80) {
					v := uint16(rng.IntN(ChunkBits))
					setList = append(setList, v)
				}
				for range rng.IntN(40) {
					v := uint16(rng.IntN(ChunkBits))
					clearList = append(clearList, v)
				}
				for _, v := range clearList {
					delete(model, v)
				}
				for _, v := range setList {
					model[v] = true
				}
				var err error
				raw, err = ApplyChunk(raw, setList, clearList)
				if err != nil {
					t.Fatalf("iter %d ApplyChunk: %v", iter, err)
				}
			}
			var err error
			c, err = DecodeChunk(raw)
			if err != nil {
				t.Fatalf("iter %d DecodeChunk: %v", iter, err)
			}
		}

		enc := c.Encode()
		dec, err := DecodeChunk(enc)
		if err != nil {
			t.Fatalf("iter %d DecodeChunk failed: %v", iter, err)
		}
		if dec != c {
			t.Fatalf("iter %d round-trip chunk mismatch", iter)
		}
		if !bytes.Equal(dec.Encode(), enc) {
			t.Fatalf("iter %d re-encode not canonical", iter)
		}
		if dec.Cardinality() != len(model) {
			t.Fatalf("iter %d cardinality = %d, want %d", iter, dec.Cardinality(), len(model))
		}
		var got []uint16
		dec.ForEach(func(off uint16) bool {
			got = append(got, off)
			return true
		})
		var want []uint16
		for k := range model {
			want = append(want, k)
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("iter %d ForEach mismatch: got %d bits, want %d", iter, len(got), len(want))
		}
	}
}

func TestDecodeChunkRejectsCorruptAndNonCanonicalInputs(t *testing.T) {
	makeArray := func(vals ...uint16) []byte {
		b := make([]byte, 1+2*len(vals))
		b[0] = TagArray
		for i, v := range vals {
			binary.LittleEndian.PutUint16(b[1+i*2:], v)
		}
		return b
	}
	makeRun := func(pairs ...[2]uint16) []byte {
		b := make([]byte, 1+4*len(pairs))
		b[0] = TagRun
		for i, p := range pairs {
			binary.LittleEndian.PutUint16(b[1+i*4:], p[0])
			binary.LittleEndian.PutUint16(b[1+i*4+2:], p[1])
		}
		return b
	}
	makeBitmap := func(c Chunk) []byte {
		b := make([]byte, ChunkBitmapEncodedBytes)
		b[0] = TagBitmap
		for wi, w := range c.words {
			binary.LittleEndian.PutUint64(b[1+wi*8:], w)
		}
		return b
	}

	var over256 []uint16
	for i := range uint16(MaxArrayCount + 1) {
		over256 = append(over256, i*2)
	}
	var sparseBitmap Chunk
	sparseBitmap.Set(1)
	sparseBitmap.Set(10)
	var denseRunBitmap Chunk
	for i := range uint16(500) {
		denseRunBitmap.Set(i)
	}
	var tooManyRuns [][2]uint16
	for i := range uint16(MaxRunCount + 1) {
		tooManyRuns = append(tooManyRuns, [2]uint16{i * 6, 3})
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"unknown tag 0x00", []byte{0x00}},
		{"unknown tag 0x04", []byte{0x04, 0x00, 0x00}},
		{"empty array tag only", []byte{TagArray}},
		{"array odd payload", []byte{TagArray, 0x01}},
		{"array > 256 elements", makeArray(over256...)},
		{"array offset >= 4096", makeArray(4096)},
		{"array unsorted", makeArray(10, 5)},
		{"array duplicate", makeArray(10, 10)},
		{"array non-canonical (3 contiguous -> Run smaller)", makeArray(10, 11, 12)},
		{"bitmap wrong length short", make([]byte, ChunkBitmapEncodedBytes-1)},
		{"bitmap wrong length long", append([]byte{TagBitmap}, make([]byte, ChunkBitmapBytes+1)...)},
		{"bitmap empty", makeBitmap(Chunk{})},
		{"bitmap non-canonical (sparse -> Array smaller)", makeBitmap(sparseBitmap)},
		{"bitmap non-canonical (1 run -> Run smaller)", makeBitmap(denseRunBitmap)},
		{"run tag only", []byte{TagRun}},
		{"run misaligned payload", []byte{TagRun, 0, 0, 0}},
		{"run > 127 runs", makeRun(tooManyRuns...)},
		{"run out of bounds end", makeRun([2]uint16{4090, 6})},
		{"run unsorted", makeRun([2]uint16{20, 3}, [2]uint16{10, 3})},
		{"run overlapping", makeRun([2]uint16{10, 5}, [2]uint16{14, 5})},
		{"run adjacent not merged", makeRun([2]uint16{10, 2}, [2]uint16{13, 2})},
		{"run non-canonical (1 run of len 1 -> Array smaller)", makeRun([2]uint16{10, 0})},
		{"run non-canonical (1 run of len 2 -> Array ties)", makeRun([2]uint16{10, 1})},
	}
	// Fix tag byte on short bitmap test case.
	cases[9].data[0] = TagBitmap

	for _, tc := range cases {
		if _, err := DecodeChunk(tc.data); err == nil {
			t.Errorf("DecodeChunk accepted %q (%d bytes)", tc.name, len(tc.data))
		}
	}

	// ApplyChunk rejects out-of-range offsets.
	if _, err := ApplyChunk(nil, []uint16{ChunkBits}, nil); err == nil {
		t.Fatal("ApplyChunk accepted Set offset 4096")
	}
	if _, err := ApplyChunk(nil, nil, []uint16{ChunkBits}); err == nil {
		t.Fatal("ApplyChunk accepted Clear offset 4096")
	}
	// ApplyChunk applies Clear before Set (self-update preserves bit).
	raw, err := ApplyChunk(nil, []uint16{42}, []uint16{42})
	if err != nil {
		t.Fatalf("ApplyChunk(set=42, clear=42): %v", err)
	}
	c, err := DecodeChunk(raw)
	if err != nil || !c.Contains(42) || c.Cardinality() != 1 {
		t.Fatalf("self-update chunk = card:%d contains42:%v err:%v", c.Cardinality(), c.Contains(42), err)
	}
}

func FuzzDecodeChunk(f *testing.F) {
	// Empty, Array, Run, and Bitmap canonical seeds.
	f.Add([]byte{})
	var arr Chunk
	arr.Set(0)
	arr.Set(100)
	arr.Set(ChunkBits - 1)
	f.Add(arr.Encode())
	var run Chunk
	for i := uint16(10); i < 600; i++ {
		run.Set(i)
	}
	f.Add(run.Encode())
	var bm Chunk
	for i := uint16(0); i < ChunkBits; i += 2 {
		bm.Set(i)
	}
	f.Add(bm.Encode())
	f.Add([]byte{TagArray, 0, 0})
	f.Add([]byte{TagRun, 0, 0, 10, 0})
	f.Add([]byte{0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var c Chunk
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			c, err = DecodeChunk(data)
		})
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "bitmap chunk", data, c.Encode())
	})
}
