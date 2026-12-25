package columnar

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// fullBlock returns a block with room for a Row Group in each slice, as a
// reader that reuses a block has after its first chunk.
func fullBlock() *block {
	const n = colpart.RowGroupRows
	return &block{
		bools: make([]bool, 0, n), i64: make([]int64, 0, n), u64: make([]uint64, 0, n),
		f64: make([]float64, 0, n), dec: make([]colpart.Decimal128, 0, n), b16: make([][16]byte, 0, n),
		strs: make([]strRef, 0, n), dict: make([]strRef, 0, n), order: make([]uint16, 0, n),
	}
}

func FuzzDecodeBlock(f *testing.F) {
	r := rand.New(rand.NewPCG(1, 1))
	for i, c := range allCodecs {
		for _, rows := range []int{1, 9, 300} {
			raw, err := appendBlock(nil, randomBlock(r, c, rows, 1+i))
			if err != nil {
				f.Fatal(err)
			}
			f.Add(raw, uint8(i), uint16(rows))
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte, c uint8, rows uint16) {
		cd := allCodecs[int(c)%len(allCodecs)]
		n := 1 + int(rows)%colpart.RowGroupRows
		dst := fullBlock()
		var err error
		fuzzcheck.Alloc(t, len(raw), func() { err = decodeBlock(raw, cd, n, dst) })
		if err != nil {
			// A decode that fails must fail before it allocates by the
			// number of the rows.
			fuzzcheck.Alloc(t, len(raw), func() { _ = decodeBlock(raw, cd, n, &block{}) })
			return
		}
		again, err := appendBlock(nil, dst)
		if err != nil {
			t.Fatal(err)
		}
		fuzzcheck.SameBytes(t, "column chunk", raw, again)
	})
}

// FuzzDecodeDictionary decodes strDict strings into an empty block. A
// decode that fails must fail before it allocates by the number of the rows.
func FuzzDecodeDictionary(f *testing.F) {
	f.Add(appendStrings(nil, toBytes([]string{"a", "b", "a", "a", "a"}), true), uint16(5))
	// The rows argument maps to 1 + rows%colpart.RowGroupRows rows.
	f.Add(malformedDict(3, 2, colpart.RowGroupRows, 3), uint16(colpart.RowGroupRows-1))
	f.Fuzz(func(t *testing.T, b []byte, rows uint16) {
		n := 1 + int(rows)%colpart.RowGroupRows
		if len(b) == 0 || b[0] != strDict {
			return
		}
		if err := decodeDict(b, n, n, &block{}); err == nil {
			return
		}
		fuzzcheck.Alloc(t, len(b), func() { _ = decodeDict(b, n, n, &block{}) })
	})
}

// malformedDict returns strDict strings of n rows with a dictionary of d
// values, indexes of width bits, and the index bad at the last row.
func malformedDict(d uint64, width uint8, n int, bad uint64) []byte {
	b := binary.AppendUvarint([]byte{strDict}, d)
	for i := range d {
		b = append(b, 1, byte('a'+i))
	}
	b = append(b, width)
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i) % d
	}
	ids[n-1] = bad
	return appendPacked(b, ids, width)
}

// TestADamagedDictionaryAllocatesNothingByItsRows checks a strDict of a size
// that is not a power of two: 3 values, indexes of 2 bits, and 8192 rows.
// The indexes then can name a value past the dictionary. Each damage must
// fail before the decoder allocates memory for the rows, so that an empty
// block allocates within the bound of the bytes of the input.
func TestADamagedDictionaryAllocatesNothingByItsRows(t *testing.T) {
	const n = colpart.RowGroupRows
	good := malformedDict(3, 2, n, 2)
	if err := decodeDict(good, n, n, &block{}); err != nil {
		t.Fatalf("the good dictionary fails: %v", err)
	}
	cases := map[string][]byte{
		"an index past the dictionary": malformedDict(3, 2, n, 3),
		"indexes of 3 bits":            malformedDict(3, 3, n, 2),
		"indexes of 1 bit":             malformedDict(3, 1, n, 1),
		"one byte short":               good[:len(good)-1],
		"one byte more":                append(bytes.Clone(good), 0),
		"a dictionary of n/2 values":   binary.AppendUvarint([]byte{strDict}, n/2),
	}
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i % 2)
	}
	cases["an unused value"] = appendPacked(append(binary.AppendUvarint([]byte{strDict}, 3), 1, 'a', 1, 'b', 1, 'c', 2), ids, 2)
	ids[0], ids[1] = 1, 0
	cases["a new index out of order"] = appendPacked(append(binary.AppendUvarint([]byte{strDict}, 2), 1, 'a', 1, 'b', 1), ids, 1)
	for i := range ids {
		ids[i] = uint64(i % 3)
	}
	cases["a value twice"] = appendPacked(append(binary.AppendUvarint([]byte{strDict}, 3), 1, 'a', 1, 'b', 1, 'a', 2), ids, 2)
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			if err := decodeDict(b, n, n, &block{}); err == nil {
				t.Fatal("the damaged dictionary decodes")
			}
			fuzzcheck.Alloc(t, len(b), func() { _ = decodeDict(b, n, n, &block{}) })
			raw := append([]byte{0}, b...)
			if err := decodeBlock(raw, codecString, n, &block{}); err == nil {
				t.Fatal("the chunk of the damaged dictionary decodes")
			}
			fuzzcheck.Alloc(t, len(raw), func() { _ = decodeBlock(raw, codecString, n, &block{}) })
		})
	}
}

func withCRC(b []byte) []byte {
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func FuzzReadHeader(f *testing.F) {
	f.Add(appendHeader(nil, &header{table: 1, cols: allColumns}))
	f.Add(appendHeader(nil, &header{table: 2}))
	f.Fuzz(func(t *testing.T, b []byte) {
		// Give the fuzzer a good checksum, so that it reaches the fields.
		if len(b) >= headerFixed+4 {
			if n := int(binary.LittleEndian.Uint32(b[20:])); n <= columnsMax && len(b) >= headerSize(n) {
				b = withCRC(bytes.Clone(b[:headerSize(n)-4]))
			}
		}
		var h *header
		var size int
		var err error
		fuzzcheck.Alloc(t, len(b), func() { h, size, err = readHeader(b) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "header", b[:size], appendHeader(nil, h))
	})
}

func FuzzReadFooter(f *testing.F) {
	f.Add(appendFooter(nil, footer{dirOff: 100, dirLen: 50, rowGroups: 2}), int64(100+50+footerSize), uint16(100))
	f.Fuzz(func(t *testing.T, b []byte, size int64, hsize uint16) {
		if len(b) == footerSize {
			b = withCRC(bytes.Clone(b[:footerSize-4]))
		}
		var ft footer
		var err error
		fuzzcheck.Alloc(t, len(b), func() { ft, err = readFooter(b, size, int(hsize)) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "footer", b, appendFooter(nil, ft))
	})
}

func FuzzReadDirectory(f *testing.F) {
	for _, s := range directorySeeds() {
		h := &header{table: 1, cols: allColumns}
		if _, err := readDirectory(s.dir, h, int(s.hsize), footer{dirOff: uint64(s.dirOff), dirLen: uint64(len(s.dir)), rowGroups: uint32(s.groups)}); err != nil {
			f.Fatalf("a seed directory fails: %v", err)
		}
		f.Add(s.dir, s.kinds, s.hsize, s.dirOff, s.groups)
	}
	f.Fuzz(func(t *testing.T, dir, kinds []byte, hsize uint16, dirOff uint32, groups uint8) {
		if len(kinds) > 16 {
			return
		}
		h := &header{table: 1}
		for i, k := range kinds {
			h.cols = append(h.cols, colpart.Column{ID: uint64(i + 1), Kind: colpart.Kind(1 + k%7)})
		}
		if len(dir) >= 4 {
			dir = withCRC(bytes.Clone(dir[:len(dir)-4]))
		}
		ft := footer{dirOff: uint64(dirOff), dirLen: uint64(len(dir)), rowGroups: uint32(groups)}
		var rgs []rowGroupMeta
		var err error
		fuzzcheck.Alloc(t, len(dir), func() { rgs, err = readDirectory(dir, h, int(hsize), ft) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "directory", dir, appendDirectory(nil, rgs))
	})
}

type directorySeed struct {
	dir, kinds []byte
	hsize      uint16
	dirOff     uint32
	groups     uint8
}

// directorySeeds returns directories of one and of three Row Groups.
func directorySeeds() []directorySeed {
	var seeds []directorySeed
	for _, rgs := range []int{1, 3} {
		var groups []rowGroupMeta
		at := uint64(headerSize(len(allColumns)))
		for g := range rgs {
			rg := rowGroupMeta{rows: colpart.RowGroupRows, spans: []colpart.TenantSpan{{EncTenant: []byte{byte(g)}, RowCount: colpart.RowGroupRows, MinRowID: 1, MaxRowID: colpart.RowGroupRows}}}
			if g == rgs-1 {
				rg.rows, rg.spans[0].RowCount, rg.spans[0].MaxRowID = 10, 10, 10
			}
			for range sysChunks + len(allColumns) {
				rg.chunks = append(rg.chunks, chunkRef{off: at, size: 20, raw: 30})
				at += 20
			}
			for range allColumns {
				rg.zones = append(rg.zones, colpart.ZoneMap{NullCount: uint32(rg.rows)})
			}
			groups = append(groups, rg)
		}
		kinds := make([]byte, len(allColumns))
		for i, c := range allColumns {
			kinds[i] = byte(c.Kind - 1)
		}
		dir := appendDirectory(nil, groups)
		seeds = append(seeds, directorySeed{dir: dir, kinds: kinds, hsize: uint16(headerSize(len(allColumns))), dirOff: uint32(at), groups: uint8(rgs)})
	}
	return seeds
}

func FuzzDecompress(f *testing.F) {
	cs := &codecs{}
	f.Add(cs.compress(nil, []byte("some raw bytes of a chunk")), uint32(25))
	f.Add(cs.compress(nil, bytes.Repeat([]byte{7}, 5000)), uint32(5000))
	f.Fuzz(func(t *testing.T, src []byte, n uint32) {
		out, err := cs.decompress(src, int(n%(1<<20)))
		if err == nil && len(out) != int(n%(1<<20)) {
			t.Fatalf("decompress gave %d bytes, want %d", len(out), n%(1<<20))
		}
	})
}

// TestADamagedFrameAllocatesNothingByItsSize gives zstd frames that name or
// imply a large number of raw bytes, and checks that each fails without the
// memory of that number.
func TestADamagedFrameAllocatesNothingByItsSize(t *testing.T) {
	cs := &codecs{}
	good := cs.compress(nil, bytes.Repeat([]byte("abc"), 1000))
	if _, err := cs.decompress(good, 3000); err != nil {
		t.Fatal(err)
	}
	// Warm up a decoder, so that its own memory is not in the count.
	_, _ = cs.decompress(good, 3000)
	type frame struct {
		src []byte
		n   int
	}
	for name, f := range map[string]frame{
		"one byte":         {[]byte{0xff}, chunkRawMax},
		"a cut frame":      {good[:len(good)/2], chunkRawMax},
		"a frame header":   {good[:6], chunkRawMax},
		"a reserved block": {append(bytes.Clone(good[:6]), 0x07, 0, 0), chunkRawMax},
		// Each empty compressed block may give 128 KiB, so the blocks may
		// give the chunk, and give nothing.
		"empty blocks":             {emptyBlocks([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 16 << 3}, 257), chunkRawMax},
		"empty blocks with a size": {emptyBlocks(binary.LittleEndian.AppendUint32([]byte{0x28, 0xb5, 0x2f, 0xfd, 0xa0}, chunkRawMax), 257), chunkRawMax},
		// Each RLE block gives 128 KiB from 4 bytes, far more than the chunk,
		// in a window of 128 KiB.
		"RLE blocks past the size": {rleBlocks([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 7 << 3}, 64), 3000},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := cs.decompress(f.src, f.n); err == nil {
				t.Fatal("the damaged frame decompresses")
			}
			fuzzcheck.Alloc(t, len(f.src), func() { _, _ = cs.decompress(f.src, f.n) })
		})
	}
}

// emptyBlocks returns the zstd frame header h with n compressed blocks of
// no bytes after it, the last one marked last.
func emptyBlocks(h []byte, n int) []byte {
	b := bytes.Clone(h)
	for i := range n {
		bh := byte(2 << 1)
		if i == n-1 {
			bh |= 1
		}
		b = append(b, bh, 0, 0)
	}
	return b
}

// rleBlocks returns the zstd frame header h with n RLE blocks of the most
// bytes after it, the last one marked last.
func rleBlocks(h []byte, n int) []byte {
	b := bytes.Clone(h)
	for i := range n {
		bh := uint32(zstdBlockMax)<<3 | 1<<1
		if i == n-1 {
			bh |= 1
		}
		b = append(b, byte(bh), byte(bh>>8), byte(bh>>16), 'x')
	}
	return b
}

// TestADamagedChunkAllocatesNothingByItsRows gives raw chunks that fail
// after the checks of their lengths: values that the encoder writes in
// another way. Each must fail before the decoder allocates memory for the
// rows, so that an empty block allocates within the bound of the bytes of
// the input.
func TestADamagedChunkAllocatesNothingByItsRows(t *testing.T) {
	const n = colpart.RowGroupRows
	nulls := make([]uint64, n)
	for i := 1; i < n; i++ {
		nulls[i] = 1
	}
	cases := []struct {
		name string
		c    codec
		raw  []byte
	}{{
		// Zeros at the scale (1, 1), where the encoder chooses (0, 0).
		"FLOAT64 zeros at another scale", codecFloat64,
		append([]byte{0, alpScaled, 1, 1}, make([]byte, 8+1+2)...),
	}, {
		// One raw value of 8191 NULL rows, which the scale (0, 0) holds.
		"one raw FLOAT64 value", codecFloat64,
		binary.LittleEndian.AppendUint64(append(appendPacked([]byte{chunkNulls}, nulls, 1), alpRaw), math.Float64bits(1)),
	}, {
		// 8192 empty strings, which strDict holds.
		"one plain STRING value", codecString,
		make([]byte, 2+n),
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := decodeBlock(tc.raw, tc.c, n, &block{}); err == nil {
				t.Fatal("the damaged chunk decodes")
			}
			fuzzcheck.Alloc(t, len(tc.raw), func() { _ = decodeBlock(tc.raw, tc.c, n, &block{}) })
		})
	}
}

func FuzzParseName(f *testing.F) {
	f.Add(fileName([32]byte{1, 2, 3}))
	f.Add("tmp-1" + tmpSuffix)
	f.Fuzz(func(t *testing.T, name string) {
		var h [32]byte
		var ok bool
		fuzzcheck.Alloc(t, len(name), func() { h, ok = ParseName(name) })
		if !ok {
			return
		}
		if again := fileName(h); again != name {
			t.Fatalf("the name %q parses to a hash whose name is %q", name, again)
		}
	})
}
