package columnar

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"runtime"
	"testing"
	"unsafe"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

// payloadCases holds canonical payloads of each kind with a codec of its
// own, and of an opaque kind.
func payloadCases() map[uint8][][]byte {
	ints := [][]byte{}
	for _, v := range []int64{0, 1, -1, 63, -64, 64, 1 << 40, math.MinInt64, math.MaxInt64, 5, 5, 5} {
		ints = append(ints, binary.AppendVarint(nil, v))
	}
	uints := [][]byte{}
	for _, v := range []uint64{0, 1, 127, 128, math.MaxUint64, 3} {
		uints = append(uints, binary.AppendUvarint(nil, v))
	}
	decimals := [][]byte{{0}, {1}, {0x7f}, {0x00, 0x80}, {0xff}, {0x80}, {0xff, 0x7f}, bytes.Repeat([]byte{0x12}, 16)}
	uuids := [][]byte{make([]byte, 16), bytes.Repeat([]byte{0xab}, 16)}
	floats := [][]byte{}
	for _, f := range []float64{0, -0.5, 3.25, math.NaN(), math.Inf(1)} {
		floats = append(floats, binary.BigEndian.AppendUint64(nil, math.Float64bits(f)))
	}
	strs := [][]byte{[]byte("a"), []byte(""), []byte("a"), []byte("a"), []byte("bb"), []byte("a")}
	return map[uint8][][]byte{
		kindInt64: ints, kindTimestamp: ints, kindDate: ints, kindInterval: ints, kindUint64: uints,
		kindDecimal: decimals, kindUUID: uuids, kindFloat64: floats, kindBool: {{0}, {1}, {1}},
		kindString: strs, kindBytes: strs, 12: {[]byte(`{"a":1}`), []byte(`[]`)},
	}
}

// TestEachCodecGivesBackItsPayloads encodes the payloads of each kind, and
// checks that the decoding gives them back, and refuses the encoding with a
// byte more or a byte less.
func TestEachCodecGivesBackItsPayloads(t *testing.T) {
	for kind, ps := range payloadCases() {
		for _, p := range ps {
			if err := checkPayload(kind, p); err != nil {
				t.Fatalf("the payload %x of the kind %d is not canonical: %v", p, kind, err)
			}
		}
		raw := appendValues(nil, kind, ps)
		got, err := readValues(kind, raw, len(ps))
		if err != nil {
			t.Fatalf("readValues of the kind %d: %v", kind, err)
		}
		for i := range ps {
			if !bytes.Equal(got[i], ps[i]) {
				t.Errorf("value %d of the kind %d comes back as %x, want %x", i, kind, got[i], ps[i])
			}
		}
		if _, err := readValues(kind, append(bytes.Clone(raw), 0), len(ps)); err == nil {
			t.Errorf("the decoder of the kind %d took a byte after the values", kind)
		}
		if _, err := readValues(kind, raw[:len(raw)-1], len(ps)); err == nil && len(raw) > 1 {
			t.Errorf("the decoder of the kind %d took the values without their last byte", kind)
		}
	}
}

// TestNonCanonicalPayloadsAreRefused checks the payloads that a row must not
// have: a varint that is not the shortest, a DECIMAL with a byte that only
// repeats its sign, and payloads of the wrong length.
func TestNonCanonicalPayloadsAreRefused(t *testing.T) {
	for _, c := range []struct {
		kind    uint8
		payload []byte
	}{
		{kindInt64, []byte{0x80, 0x00}},
		{kindUint64, []byte{0x81, 0x00}},
		{kindDecimal, []byte{0x00, 0x01}},
		{kindDecimal, []byte{0xff, 0x80}},
		{kindDecimal, make([]byte, 17)},
		{kindFloat64, make([]byte, 7)},
		{kindUUID, make([]byte, 15)},
		{kindBool, []byte{2}},
	} {
		if err := checkPayload(c.kind, c.payload); err == nil {
			t.Errorf("the payload %x of the kind %d passes the check", c.payload, c.kind)
		}
	}
}

// TestZoneKeysKeepTheOrderOfTheValues checks that the keys of a zone map
// compare as the values do.
func TestZoneKeysKeepTheOrderOfTheValues(t *testing.T) {
	ints := []int64{math.MinInt64, -5, -1, 0, 1, 300, math.MaxInt64}
	for i := 1; i < len(ints); i++ {
		a, _ := ZoneKey(kindInt64, binary.AppendVarint(nil, ints[i-1]))
		b, _ := ZoneKey(kindInt64, binary.AppendVarint(nil, ints[i]))
		if bytes.Compare(a, b) >= 0 {
			t.Errorf("the zone key of %d is not before the key of %d", ints[i-1], ints[i])
		}
	}
	floats := []float64{math.Inf(-1), -2.5, -1e-300, 0, 1e-300, 7, math.Inf(1)}
	for i := 1; i < len(floats); i++ {
		a, _ := ZoneKey(kindFloat64, binary.BigEndian.AppendUint64(nil, math.Float64bits(floats[i-1])))
		b, _ := ZoneKey(kindFloat64, binary.BigEndian.AppendUint64(nil, math.Float64bits(floats[i])))
		if bytes.Compare(a, b) >= 0 {
			t.Errorf("the zone key of %g is not before the key of %g", floats[i-1], floats[i])
		}
	}
	negZero, _ := ZoneKey(kindFloat64, binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1))))
	zero, _ := ZoneKey(kindFloat64, make([]byte, 8))
	if !bytes.Equal(negZero, zero) {
		t.Errorf("-0 and 0 have other zone keys")
	}
	if _, ok := ZoneKey(kindFloat64, binary.BigEndian.AppendUint64(nil, math.Float64bits(math.NaN()))); ok {
		t.Errorf("NaN has a zone key")
	}
	decs := [][]byte{{0x80}, {0xff}, {0}, {1}, {0x7f}}
	for i := 1; i < len(decs); i++ {
		a, _ := ZoneKey(kindDecimal, decs[i-1])
		b, _ := ZoneKey(kindDecimal, decs[i])
		if bytes.Compare(a, b) >= 0 {
			t.Errorf("the zone key of the DECIMAL %x is not before the key of %x", decs[i-1], decs[i])
		}
	}
}

// partFile writes a part of rows of two tenants with each kind of the test
// columns, with NULLs, and returns its bytes.
func partFile(t testing.TB) []byte {
	t.Helper()
	e := newEnv(t, vfs.NewMem())
	e.s.lim = smallLimits()
	defer e.close()
	var rows []testRow
	for i := range 20 {
		rows = append(rows, testRow{time: micros(20000, int64(i)), n: int64(i * 3), s: []string{"x", "y", "zz"}[i%3], f: float64(i) / 4, null: i%5 == 0, uuidID: byte(i)})
	}
	e.mustApply(appendOf(1, "a", 1, rows[:10]...), appendOf(1, "b", 1, rows[10:]...))
	e.checkpoint()
	b, err := vfs.ReadFile(e.fs, "cols/"+e.liveNames()[0])
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestAPartDecodesAndEncodesToTheSameBytes decodes a part with every kind of
// the test columns, and checks that writing its rows again gives the same
// bytes, and that a part with a byte changed or cut fails to decode.
func TestAPartDecodesAndEncodesToTheSameBytes(t *testing.T) {
	b := partFile(t)
	n, err := DecodePartFile(b)
	if err != nil || n != 20 {
		t.Fatalf("DecodePartFile = %d, %v, want 20 rows", n, err)
	}
	for _, at := range []int{0, 30, len(b) / 2, len(b) - 40, len(b) - 1} {
		bad := bytes.Clone(b)
		bad[at] ^= 0x40
		if _, err := DecodePartFile(bad); err == nil {
			t.Errorf("a part with the byte %d changed decodes", at)
		}
	}
	if _, err := DecodePartFile(b[:len(b)-1]); err == nil {
		t.Errorf("a cut part decodes")
	}
}

// FuzzDecodeCPart decodes bytes as a part file. A decoding that succeeds
// writes the rows again to the same bytes. The metadata of a part, which a
// read decodes before it reads a chunk, takes memory within a bound of the
// input on every input.
func FuzzDecodeCPart(f *testing.F) {
	f.Add(partFile(f))
	for _, b := range craftedParts() {
		f.Add(b)
	}
	f.Add(craftedHugeRawPart())
	f.Fuzz(func(t *testing.T, b []byte) {
		fuzzcheck.Alloc(t, len(b), func() { _, _ = readMeta(&memFile{b: b}, int64(len(b))) })
		_, _ = DecodePartFile(b)
	})
}

// TestColumnsOfAppendsMerge checks the union of the columns of two appends,
// and the refusal of a column with another kind.
func TestColumnsOfAppendsMerge(t *testing.T) {
	a := []Column{{ID: 1, Kind: kindTimestamp}, {ID: 3, Kind: kindInt64}}
	b := []Column{{ID: 2, Kind: kindString}, {ID: 3, Kind: kindInt64, Indexed: true}}
	got, ok := mergeColumns(a, b)
	if !ok || len(got) != 3 || got[1].ID != 2 || !got[2].Indexed {
		t.Errorf("mergeColumns = %v, %t", got, ok)
	}
	if _, ok := mergeColumns(a, []Column{{ID: 3, Kind: kindUint64}}); ok {
		t.Errorf("mergeColumns takes a column of another kind")
	}
}

// TestCanonicalRowChecksTheRowAgainstItsColumns checks the refusals of the
// value of a row of an append.
func TestCanonicalRowChecksTheRowAgainstItsColumns(t *testing.T) {
	a := appendOf(1, "a", 1, testRow{time: micros(20000, 1), null: true})
	good := appendOf(1, "a", 1, testRow{time: micros(20000, 1)}).Rows[0]
	for name, value := range map[string][]byte{
		"another time index value": appendField(nil, 1, timePayload(micros(20000, 2))),
		"no time index value":      appendField(nil, 2, timePayload(1)),
		"an unknown column":        appendField(appendField(nil, 1, timePayload(micros(20000, 1))), 99, []byte{1}),
		"a payload not canonical":  appendField(appendField(nil, 1, timePayload(micros(20000, 1))), 2, []byte{0x80, 0}),
		"a cut field":              good[:len(good)-1],
	} {
		bad := a
		bad.Rows = [][]byte{value}
		if _, err := CheckAppend(0, 1, bad); err == nil {
			t.Errorf("CheckAppend takes a row with %s", name)
		}
	}
	null := a
	null.Columns = append([]logentry.ColumnarColumnSpec{}, a.Columns...)
	null.Columns[1].Nullable = false
	if _, err := CheckAppend(0, 1, null); err == nil {
		t.Errorf("CheckAppend takes a row with no value in a column that does not allow NULL")
	}
}

// craftedParts returns part files whose footer, directory, and header pass
// their CRC-32C, and whose directory names more row groups, or more columns
// in a row group, than its bytes can hold.
func craftedParts() map[string][]byte {
	part := func(h *header, dir []byte, rows uint64) []byte {
		b := appendHeader(nil, h)
		dirOff := uint64(len(b))
		b = append(b, dir...)
		return appendFooter(b, footer{dirOff: dirOff, dirLen: uint32(len(dir)), dirCRC: crc32.Checksum(dir, crcTable), rows: rows})
	}
	one := &header{table: 1, day: 20000, timeIndex: 1, cols: []Column{{ID: 1, Kind: kindTimestamp}}}
	wide := &header{table: 1, day: 20000, timeIndex: 1, hasTenant: true}
	for i := range columnsMax {
		wide.cols = append(wide.cols, Column{ID: uint32(i + 1), Kind: kindTimestamp, Indexed: i > 0})
	}
	return map[string][]byte{
		"many row groups": part(one, binary.LittleEndian.AppendUint32(nil, 1<<16), 1<<16),
		"many columns":    part(wide, append(binary.LittleEndian.AppendUint32(nil, 1), make([]byte, 64)...), 1),
	}
}

// TestTheMetadataOfAPartTakesMemoryWithinItsBytes reads the metadata of
// crafted parts whose directory names more than its bytes hold, and checks
// that the reader refuses them, and allocates within a bound of the bytes of
// the input.
func TestTheMetadataOfAPartTakesMemoryWithinItsBytes(t *testing.T) {
	for name, b := range craftedParts() {
		t.Run(name, func(t *testing.T) {
			if _, err := readMeta(&memFile{b: b}, int64(len(b))); err == nil {
				t.Fatalf("readMeta takes the crafted part")
			}
			fuzzcheck.Alloc(t, len(b), func() { _, _ = readMeta(&memFile{b: b}, int64(len(b))) })
		})
	}
}

// TestTheCacheCountsTheMemoryOfTheMetadataOfAPart reads the metadata of a
// part of 200 STRING columns, and checks that the cache counts for it at
// least the memory that the read allocated and keeps: all of it but the
// buffer of the header and of the footer, which the read drops. The
// constants of the count cover the sizes of their types.
func TestTheCacheCountsTheMemoryOfTheMetadataOfAPart(t *testing.T) {
	for _, c := range []struct {
		name       string
		size, want uintptr
	}{
		{"a column of a header", unsafe.Sizeof(Column{}), headerColumnBytes},
		{"a row group", unsafe.Sizeof(rowGroup{}), rowGroupMetaBytes},
		{"a column of a row group", unsafe.Sizeof(colMeta{}), colMetaBytes},
		{"the fixed fields", unsafe.Sizeof(partMeta{}) + unsafe.Sizeof(header{}), metaFixedBytes},
	} {
		if c.size > c.want {
			t.Errorf("%s takes %d bytes, more than the %d that the cache counts", c.name, c.size, c.want)
		}
	}
	e := newEnv(t, vfs.NewMem())
	defer e.close()
	cols := []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: kindTimestamp}}
	for c := range 200 {
		cols = append(cols, logentry.ColumnarColumnSpec{ColumnID: uint32(c + 2), Kind: kindString})
	}
	a := logentry.ColumnarAppend{TableID: 3, PartitionDay: 20000, TimeIndexColumnID: 1, Columns: cols, FirstSeq: 1}
	value := bytes.Repeat([]byte("v"), 70)
	for i := range 3000 {
		at := micros(20000, int64(i))
		row := appendField(nil, 1, timePayload(at))
		for c := range 200 {
			row = appendField(row, uint32(c+2), value)
		}
		a.Timestamps = append(a.Timestamps, at)
		a.Rows = append(a.Rows, row)
	}
	e.mustApply(a)
	e.checkpoint()
	p := e.s.head.parts[dayKey{3, 20000}][0]
	b, err := vfs.ReadFile(e.fs, "cols/"+p.Name())
	if err != nil {
		t.Fatal(err)
	}
	f := &memFile{b: b}
	allocated, counted := uint64(math.MaxUint64), int64(0)
	for range 3 {
		e.pool.cache.dropFile(p.Name())
		cached := e.pool.cache.bytes()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := e.s.metaOf(&p, f)
		runtime.ReadMemStats(&after)
		if err != nil {
			t.Fatal(err)
		}
		allocated = min(allocated, after.TotalAlloc-before.TotalAlloc)
		counted = e.pool.cache.bytes() - cached
	}
	dropped := uint64(headerSize(len(cols)) + footerSize)
	if uint64(counted)+dropped < allocated {
		t.Errorf("the cache counts %d bytes for the metadata, and the read allocated %d bytes, of which it dropped at most %d", counted, allocated, dropped)
	}
}
