package datafile

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
)

// unhex returns the bytes of the hexadecimal parts, which may have spaces.
func unhex(t testing.TB, parts ...string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(strings.Join(parts, ""), " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// storedItems are the items of storedFile.
var storedItems = []base.Item{
	{Key: []byte("apple"), Kind: base.KindValue, Value: []byte("x")},
	{Key: []byte("apricot"), Kind: base.KindDelete},
	{Key: []byte("avocado"), Kind: base.KindValueRef, Ref: base.ValueRef{File: 1, Ordinal: 2, Size: 3, Checksum: 4}},
	{Key: []byte("banana"), Kind: base.KindValue, Value: []byte{}},
}

// storedOptions are the options of the writer of storedFile.
func storedOptions() Options {
	f := testFixed()
	f.DataBlockSizeTarget = 110
	f.LargeValueThreshold = 1
	return Options{Version: FormatVersion1, Fixed: f, Group: firstByte, Generation: 5, Number: 2}
}

// storedFile returns a data file of storedItems, as the format version 1
// stores it.
func storedFile(t testing.TB) []byte {
	return unhex(t,
		// the data block of apple, apricot, and avocado
		"00",
		"03000000 01000000 10000000 19000000 00000000",
		"61", "01 02 03",
		"70706c65 70726963 766f6361",
		"04000000 0a000000 10000000",
		"01000000 01000000 19000000",
		"70706c65 707269636f74 766f6361646f",
		"78",
		"0100000000000000 02000000 0300000000000000 04000000",
		// the data block of banana
		"00",
		"01000000 06000000 00000000 00000000 00000000",
		"62616e616e61", "01", "00000000", "00000000", "00000000",
		// the root index block, a leaf: the separator b of the first data
		// block, which is after avocado and before banana, and the
		// separator banana of the last data block, which share the prefix b
		"00",
		"02000000 01000000 05000000 00000000",
		"62",
		"00000000 616e616e",
		"00000000 05000000",
		"0000000000000000 6600000000000000",
		"66000000 28000000",
		"c4e94858 fa2c9038",
		"616e616e61",
		// the filter: FuseAndSuRF (37-byte BinaryFuse8 + 23-byte SuRF + 0-byte ext)
		"00",
		"25000000",
		"afcd1d7b39a820e2 01000000 03 0000000000000600000000000000000000003d00002a007a",
		"00 00000000 06000000",
		"616270767072 05 15 00",
		"0f 616f6c69",
		"00000000",
		// the properties
		"00",
		"0400000000000000 0100000000000000 0100000000000000 3b00000000000000 0500000000000000 02000000",
		"05000000 06000000 01000000 00000000",
		"6170706c65", "62616e616e61",
		"01000000 61 0100000000000000",
		// the tail
		"8e00000000000000 47000000 6f121e46",
		"d500000000000000 45000000 b65ccb8a",
		"1a01000000000000 55000000 7ddc6d9a",
		"6f01000000000000 00000000 00000000",
		"01000000 01000000 01000000",
	)
}

func TestTheWriterWritesTheStoredFile(t *testing.T) {
	w := write(t, storedItems, storedOptions())
	want := storedFile(t)
	if !bytes.Equal(w.bytes, want) {
		t.Fatalf("the file of the stored items is\n%x\nwant\n%x", w.bytes, want)
	}
}

func TestReadAStoredFile(t *testing.T) {
	data := storedFile(t)
	tail := data[len(data)-TailSize:]
	w := written{res: Result{Name: base.FileNameOf(base.DataFile, data), TailChecksum: block.Checksum(tail)}}
	r, _, err := openBytes(t, data, w, noCache())
	if err != nil {
		t.Fatal(err)
	}
	want := Properties{
		Version: FormatVersion1, Items: 4, Deletes: 1, ValueRefs: 1, RawBytes: 59, Generation: 5, Number: 2,
		Smallest: []byte("apple"), Largest: []byte("banana"),
		Groups: []GroupBytes{{Prefix: []byte("a"), Bytes: 1}},
	}
	if !sameProperties(r.Properties(), want) || !r.HasFilter() || r.tail.Height != 1 {
		t.Fatalf("the stored file has the properties %+v, a filter %t, and an index of height %d", r.Properties(), r.HasFilter(), r.tail.Height)
	}
	if err := checkWalk(r, storedItems, base.Range{Upper: base.NoUpper()}, nil); err != nil {
		t.Fatal(err)
	}
	for _, k := range probeKeys(storedItems) {
		if err := checkGet(r, storedItems, k); err != nil {
			t.Fatal(err)
		}
	}
}

// storedTail returns a good tail.
func storedTail() Tail {
	return Tail{
		Root:       block.Handle{Offset: 100, Size: 10, Checksum: 1},
		Filter:     block.Handle{Offset: 110, Size: 20, Checksum: 2},
		Properties: block.Handle{Offset: 130, Size: 30, Checksum: 3},
		Extension:  block.Handle{Offset: 160},
		Height:     2, FilterMethod: FuseAndSuRF, Version: FormatVersion1,
	}
}

func TestDecodeTailRefusesABadTail(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*Tail)
		want   string
	}{
		{"another version", func(t *Tail) { t.Version = 2 }, "format version 2"},
		{"no height", func(t *Tail) { t.Height = 0 }, "height 0"},
		{"too high", func(t *Tail) { t.Height = maxHeight + 1 }, "height 41"},
		{"an empty root", func(t *Tail) { t.Root.Size = 0; t.Root.Offset = 110 }, "neither can be empty"},
		{"empty properties", func(t *Tail) { t.Properties.Size = 0; t.Extension.Offset = 130 }, "neither can be empty"},
		{"a filter with no method", func(t *Tail) { t.FilterMethod = NoFilter }, "no filter has a filter"},
		{"an empty filter", func(t *Tail) { t.Filter.Size = 0; t.Filter.Offset = 130 }, "filter of 0 bytes"},
		{"another filter method", func(t *Tail) { t.FilterMethod = 2 }, "filter method 2"},
		{"a gap after the root", func(t *Tail) { t.Root.Offset = 99 }, "the root of a data file"},
		{"a gap after the filter", func(t *Tail) { t.Filter.Size = 19 }, "the filter of a data file"},
		{"a gap after the properties", func(t *Tail) { t.Extension.Offset = 161 }, "the properties of a data file"},
		{"a root after the largest offset", func(t *Tail) { t.Root.Offset = 1 << 63 }, "the root of a data file"},
		{"an extension that ends after the largest offset", func(t *Tail) {
			const top = 1<<63 - 1
			t.Root.Offset, t.Filter.Offset, t.Properties.Offset = top-60, top-50, top-30
			t.Extension = block.Handle{Offset: top, Size: 2}
		}, "ends after the largest offset"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tail := storedTail()
			c.change(&tail)
			_, err := DecodeTail(AppendTail(nil, tail))
			if !isCorrupted(err) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("DecodeTail = %v, want corrupted data that says %q", err, c.want)
			}
		})
	}
	if _, err := DecodeTail(make([]byte, TailSize-1)); !isCorrupted(err) {
		t.Fatalf("DecodeTail of a short tail = %v, want corrupted data", err)
	}
	if _, err := DecodeTail(AppendTail(nil, storedTail())); err != nil {
		t.Fatalf("DecodeTail of a good tail = %v", err)
	}
	noFilter := storedTail()
	noFilter.FilterMethod, noFilter.Filter, noFilter.Root.Offset = NoFilter, block.Handle{}, 120
	if _, err := DecodeTail(AppendTail(nil, noFilter)); err != nil {
		t.Fatalf("DecodeTail of a good tail with no filter = %v", err)
	}
}

// storedProps returns the body of good properties.
func storedProps() Properties {
	return Properties{
		Items: 5, Deletes: 2, ValueRefs: 3, RawBytes: 100, Generation: 9, Number: 1,
		Smallest: []byte("a"), Largest: []byte("z"),
		Groups: []GroupBytes{{Prefix: []byte(""), Bytes: 1}, {Prefix: []byte("a"), Bytes: 2}},
	}
}

func TestDecodePropertiesRefusesBadProperties(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*Properties)
		want   string
	}{
		{"no item", func(p *Properties) { p.Items, p.Deletes, p.ValueRefs = 0, 0, 0 }, "no item"},
		{"more delete marks than items", func(p *Properties) { p.Deletes, p.ValueRefs = 6, 0 }, "6 delete marks"},
		{"more marks and references than items", func(p *Properties) { p.ValueRefs = 4 }, "4 value references"},
		{"one item with two keys", func(p *Properties) { p.Items, p.Deletes, p.ValueRefs = 1, 0, 0 }, "one item"},
		{"keys out of order", func(p *Properties) { p.Smallest, p.Largest = p.Largest, p.Smallest }, "not before the largest"},
		{"the same key twice", func(p *Properties) { p.Largest = p.Smallest }, "not before the largest"},
		{"fewer raw bytes than the keys", func(p *Properties) { p.RawBytes = 1 }, "fewer than the 2 bytes"},
		{"a group of no bytes", func(p *Properties) { p.Groups[1].Bytes = 0 }, "0 bytes of large values"},
		{"groups out of order", func(p *Properties) { p.Groups[0], p.Groups[1] = p.Groups[1], p.Groups[0] }, "not after the group before it"},
		{"the same group twice", func(p *Properties) { p.Groups[1].Prefix = nil }, "not after the group before it"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := storedProps()
			c.change(&p)
			_, err := DecodeProperties(AppendProperties(nil, p), FormatVersion1)
			if !isCorrupted(err) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("DecodeProperties = %v, want corrupted data that says %q", err, c.want)
			}
		})
	}
	good := AppendProperties(nil, storedProps())
	for _, c := range []struct {
		name string
		body []byte
	}{
		{"a short header", good[:propsHeaderSize-1]},
		{"a short key", good[:propsHeaderSize+1]},
		{"a short group", good[:len(good)-1]},
		{"a byte after the end", append(slices.Clone(good), 0)},
		{"too many groups", func() []byte {
			b := slices.Clone(good)
			binary.LittleEndian.PutUint32(b[52:], 1<<30)
			return b
		}()},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := DecodeProperties(c.body, FormatVersion1); !isCorrupted(err) {
				t.Fatalf("DecodeProperties = %v, want corrupted data", err)
			}
		})
	}
	if _, err := DecodeProperties(good, FormatVersion1); err != nil {
		t.Fatalf("DecodeProperties of good properties = %v", err)
	}
}

func buildTestFilter(keys ...string) []byte {
	var fb filterBuilder
	for _, k := range keys {
		fb.add([]byte(k))
	}
	return fb.build()
}

func TestDecodeFilterRefusesABadFilter(t *testing.T) {
	good := buildTestFilter("apple", "apricot", "avocado", "banana")
	bfLen := binary.LittleEndian.Uint32(good[:4])
	for _, c := range []struct {
		name string
		body []byte
		want string
	}{
		{"short bfLen", good[:3], "filter of a data file"},
		{"bfLen past end", func() []byte {
			b := slices.Clone(good)
			binary.LittleEndian.PutUint32(b[:4], uint32(len(good)+1))
			return b
		}(), "filter of a data file"},
		{"empty Binary Fuse", func() []byte {
			var b []byte
			b = binary.LittleEndian.AppendUint32(b, 13)
			b = append(b, make([]byte, 13)...)
			b = append(b, good[4+bfLen:]...)
			return b
		}(), "Binary Fuse filter of a data file is empty"},
		{"corrupt Binary Fuse", func() []byte {
			b := slices.Clone(good)
			b[4+12] = 99 // invalid segLog2
			return b
		}(), "Binary Fuse filter"},
		{"truncated SuRF", good[:4+bfLen+4], "SuRF filter"},
		{"missing extLen", good[:len(good)-1], "extension of the filter"},
		{"extLen past end", func() []byte {
			b := slices.Clone(good)
			binary.LittleEndian.PutUint32(b[len(b)-4:], 10)
			return b
		}(), "extension of the filter"},
		{"trailing bytes after ext", append(slices.Clone(good), 0), "parts end at"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := decodeFilter(c.body); !isCorrupted(err) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("decodeFilter = %v, want corrupted data that says %q", err, c.want)
			}
		})
	}
	f, err := decodeFilter(good)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"apple", "apricot", "avocado", "banana"} {
		if !f.mayContain([]byte(k)) {
			t.Fatalf("the filter does not hold key %q that it was built with", k)
		}
	}
}

func FuzzDecodeTail(f *testing.F) {
	f.Add(AppendTail(nil, storedTail()))
	data := storedFile(f)
	f.Add(data[len(data)-TailSize:])
	f.Fuzz(func(t *testing.T, b []byte) {
		tail, err := DecodeTail(b)
		fuzzcheck.Alloc(t, len(b), func() { _, _ = DecodeTail(b) })
		if err != nil {
			if !isCorrupted(err) {
				t.Fatalf("DecodeTail = %v, want corrupted data", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "tail", b, AppendTail(nil, tail))
	})
}

func FuzzDecodeProperties(f *testing.F) {
	f.Add(AppendProperties(nil, storedProps()))
	f.Add(AppendProperties(nil, props(1, "", "")))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := DecodeProperties(b, FormatVersion1)
		fuzzcheck.Alloc(t, len(b), func() { _, _ = DecodeProperties(b, FormatVersion1) })
		if err != nil {
			if !isCorrupted(err) {
				t.Fatalf("DecodeProperties = %v, want corrupted data", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "properties", b, AppendProperties(nil, p))
	})
}

func FuzzDecodeFilter(f *testing.F) {
	f.Add(buildTestFilter("a"))
	f.Add(buildTestFilter(""))
	f.Add(buildTestFilter("apple", "apricot", "avocado", "banana"))
	withExt := buildTestFilter("a", "b")
	binary.LittleEndian.PutUint32(withExt[len(withExt)-4:], 2)
	withExt = append(withExt, 0xaa, 0xbb)
	f.Add(withExt)
	f.Fuzz(func(t *testing.T, b []byte) {
		flt, err := decodeFilter(b)
		fuzzcheck.Alloc(t, len(b), func() { _, _ = decodeFilter(b) })
		if err != nil {
			if !isCorrupted(err) {
				t.Fatalf("decodeFilter = %v, want corrupted data", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "FuseAndSuRF filter", b, appendFilter(nil, flt))
		_ = flt.mayContain([]byte("apple"))
		_ = flt.mayOverlap(base.Range{Lower: []byte("a"), Upper: base.UpperAt([]byte("z"))})
	})
}

func FuzzDecodeSuRF(f *testing.F) {
	seedSuRF := func(keys ...string) []byte {
		var sb surfBuilder
		for _, k := range keys {
			sb.add([]byte(k))
		}
		return appendSuRF(nil, sb.build())
	}
	f.Add(seedSuRF(""))
	f.Add(seedSuRF("", "a", "ab", "b"))
	f.Add(seedSuRF("apple", "apricot", "avocado", "banana"))
	f.Add(seedSuRF(strings.Repeat("p", 64)+"a", strings.Repeat("p", 64)+"b", "z"))
	// High-fanout seed that activates LOUDS-Dense at the root.
	var denseSeed surfBuilder
	for i := range 80 {
		denseSeed.add([]byte{byte(i), 'a', '1'})
		denseSeed.add([]byte{byte(i), 'b', '2'})
	}
	f.Add(appendSuRF(nil, denseSeed.build()))
	f.Fuzz(func(t *testing.T, b []byte) {
		sf, n, err := decodeSuRF(b)
		fuzzcheck.Alloc(t, len(b), func() { _, _, _ = decodeSuRF(b) })
		if err != nil {
			if !isCorrupted(err) {
				t.Fatalf("decodeSuRF = %v, want corrupted data", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "SuRF filter", b[:n], appendSuRF(nil, sf))
		_ = sf.mayOverlap(base.Range{Lower: nil, Upper: base.NoUpper()})
		_ = sf.mayOverlap(base.Range{Lower: []byte("a"), Upper: base.UpperAt([]byte("z"))})
		_ = sf.mayOverlap(base.Range{Lower: []byte{0xff}, Upper: base.NoUpper()})
	})
}
