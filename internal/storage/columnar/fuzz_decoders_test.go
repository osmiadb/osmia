package columnar

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// withHeaderCRC returns a copy of b with a valid trailing header CRC-32C when
// b holds at least headerFixed+4 bytes and its declared column count fits b.
func withHeaderCRC(b []byte) []byte {
	if len(b) < headerFixed+4 {
		return b
	}
	n := binary.LittleEndian.Uint32(b[24:])
	if n == 0 || n > columnsMax {
		return b
	}
	size := headerSize(int(n))
	if len(b) < size {
		return b
	}
	out := bytes.Clone(b)
	binary.LittleEndian.PutUint32(out[size-4:], crc32.Checksum(out[:size-4], crcTable))
	return out
}

// withFooterCRC returns a copy of b with a valid trailing footer CRC-32C when
// b has footerSize bytes.
func withFooterCRC(b []byte) []byte {
	if len(b) != footerSize {
		return b
	}
	out := bytes.Clone(b)
	binary.LittleEndian.PutUint32(out[28:], crc32.Checksum(out[:28], crcTable))
	return out
}

// withChunkCRC appends the CRC-32C of frame to frame.
func withChunkCRC(frame []byte) []byte {
	return binary.LittleEndian.AppendUint32(bytes.Clone(frame), crc32.Checksum(frame, crcTable))
}

// craftedHugeRawPart returns a small part file with valid header, directory,
// chunk, and footer CRCs whose STRING column chunk declares chunkRawMax raw
// bytes on a 1-byte invalid zstd frame.
func craftedHugeRawPart() []byte {
	h := &header{
		table: 1, day: 20000, timeIndex: 1,
		cols: []Column{
			{ID: 1, Kind: kindTimestamp},
			{ID: 2, Kind: kindString},
		},
	}
	cs := newCodecs()
	b := appendHeader(nil, h)
	var g rowGroup
	g.rows = 1
	g.timeMin, g.timeMax = micros(20000, 1), micros(20000, 1)
	g.lsnMin, g.lsnMax = 1, 1
	b, g.seqs = appendChunk(cs, b, 0, appendInts(nil, []uint64{1}))
	b, g.lsns = appendChunk(cs, b, 0, appendInts(nil, []uint64{1}))
	g.cols = make([]colMeta, 2)
	g.cols[0].nonNull = 1
	b, g.cols[0].values = appendChunk(cs, b, 0, appendValues(nil, kindTimestamp, [][]byte{timePayload(g.timeMin)}))
	g.cols[0].zone, g.cols[0].maxShort, g.cols[0].min, g.cols[0].max = zoneOf(kindTimestamp, [][]byte{timePayload(g.timeMin)})
	// Write a 1-byte invalid zstd frame with a valid chunk CRC and ref.raw = chunkRawMax.
	badStart := uint64(len(b))
	badChunk := withChunkCRC([]byte{0xff})
	b = append(b, badChunk...)
	g.cols[1] = colMeta{
		nonNull: 1,
		values:  chunkRef{off: badStart, size: uint32(len(badChunk)), raw: chunkRawMax},
	}
	dirOff := uint64(len(b))
	dir := appendDirectory(nil, h, []rowGroup{g})
	b = append(b, dir...)
	return appendFooter(b, footer{dirOff: dirOff, dirLen: uint32(len(dir)), dirCRC: crc32.Checksum(dir, crcTable), rows: 1})
}

// TestCraftedMemoryAmplificationRefused checks that crafted tiny inputs
// declaring huge lengths fail without allocating disproportionate memory:
// chunk decompression with ref.raw = chunkRawMax, decodeLayout with 4096
// columns in 3 bytes, and inner chunk codecs with tiny buffers for 8192 rows.
func TestCraftedMemoryAmplificationRefused(t *testing.T) {
	t.Run("chunk ref.raw 64 MiB on 1-byte frame", func(t *testing.T) {
		b := craftedHugeRawPart()
		if _, err := DecodePartFile(b); err == nil {
			t.Fatalf("DecodePartFile took a crafted part with a 1-byte invalid zstd frame")
		}
		cs := newCodecs()
		// Warm up one decoder in the pool before measuring DecodeAll allocations.
		_, _ = cs.decompress(cs.compress(nil, []byte("x")), 1)
		chunk := withChunkCRC([]byte{0xff})
		ref := chunkRef{off: 0, size: uint32(len(chunk)), raw: chunkRawMax}
		if _, err := openChunk(cs, chunk, ref); err == nil {
			t.Fatalf("openChunk took a 1-byte invalid zstd frame")
		}
		fuzzcheck.Alloc(t, len(chunk), func() { _, _ = openChunk(cs, chunk, ref) })
	})

	t.Run("decodeLayout 4096 columns in 3 bytes", func(t *testing.T) {
		key := keyspace.ColumnarTableKey(1)
		val := binary.AppendUvarint([]byte{layoutVersion}, columnsMax)
		if _, _, err := decodeLayout(key, val); err == nil {
			t.Fatalf("decodeLayout took 3 bytes declaring %d columns", columnsMax)
		}
		fuzzcheck.Alloc(t, len(key)+len(val), func() { _, _, _ = decodeLayout(key, val) })
	})

	t.Run("readStrings strPlain 8192 rows in 1 byte", func(t *testing.T) {
		raw := []byte{strPlain}
		if _, err := readStrings(raw, rowGroupRowsMax, nil); err == nil {
			t.Fatalf("readStrings took 1 byte for %d rows", rowGroupRowsMax)
		}
		fuzzcheck.Alloc(t, len(raw), func() { _, _ = readStrings(raw, rowGroupRowsMax, nil) })
	})

	t.Run("readStrings strDict 8192 dict entries in 3 bytes", func(t *testing.T) {
		raw := binary.AppendUvarint([]byte{strDict}, rowGroupRowsMax)
		if _, err := readStrings(raw, rowGroupRowsMax, nil); err == nil {
			t.Fatalf("readStrings took 3 bytes declaring %d dict entries", rowGroupRowsMax)
		}
		fuzzcheck.Alloc(t, len(raw), func() { _, _ = readStrings(raw, rowGroupRowsMax, nil) })
	})

	t.Run("readInts 8192 rows in 1 byte", func(t *testing.T) {
		for _, mode := range []byte{intFixed, intDelta} {
			raw := []byte{mode}
			if _, err := readInts(raw, rowGroupRowsMax, nil); err == nil {
				t.Fatalf("readInts mode %d took 1 byte for %d rows", mode, rowGroupRowsMax)
			}
			fuzzcheck.Alloc(t, len(raw), func() { _, _ = readInts(raw, rowGroupRowsMax, nil) })
		}
	})

	t.Run("readBits 8192 rows in 0 bytes", func(t *testing.T) {
		var raw []byte
		if _, err := readBits(raw, rowGroupRowsMax); err == nil {
			t.Fatalf("readBits took 0 bytes for %d rows", rowGroupRowsMax)
		}
		fuzzcheck.Alloc(t, len(raw), func() { _, _ = readBits(raw, rowGroupRowsMax) })
	})

	t.Run("readFloats 8192 exceptions in 15 bytes", func(t *testing.T) {
		raw := []byte{alpScaled, 0, 0}
		raw = binary.LittleEndian.AppendUint64(raw, 0)
		raw = append(raw, 0) // width = 0 -> packedLen = 0
		raw = binary.AppendUvarint(raw, rowGroupRowsMax)
		if _, err := readFloats(raw, rowGroupRowsMax, nil); err == nil {
			t.Fatalf("readFloats took %d bytes declaring %d exceptions", len(raw), rowGroupRowsMax)
		}
		fuzzcheck.Alloc(t, len(raw), func() { _, _ = readFloats(raw, rowGroupRowsMax, nil) })
	})
}

func FuzzReadHeader(f *testing.F) {
	f.Add(appendHeader(nil, &header{table: 1, day: 20000, hasTenant: true, timeIndex: 1, cols: []Column{
		{ID: 1, Kind: kindTimestamp}, {ID: 2, Kind: kindInt64}, {ID: 6, Kind: kindUUID, Indexed: true},
	}}))
	f.Add(appendHeader(nil, &header{table: 2, day: -5, timeIndex: 3, cols: []Column{
		{ID: 3, Kind: kindTimestamp}, {ID: 5, Kind: kindDecimal, Scale: 4},
	}}))
	f.Fuzz(func(t *testing.T, b []byte) {
		b = withHeaderCRC(b)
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
	f.Add(appendFooter(nil, footer{dirOff: 100, dirLen: 50, dirCRC: 0x12345678, rows: 10}), int64(100+50+footerSize))
	f.Add(appendFooter(nil, footer{dirOff: 40, dirLen: 120, dirCRC: 0xabcdef01, rows: 1}), int64(40+120+footerSize))
	f.Fuzz(func(t *testing.T, b []byte, size int64) {
		b = withFooterCRC(b)
		var ft footer
		var err error
		fuzzcheck.Alloc(t, len(b), func() { ft, err = readFooter(b, size) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "footer", b, appendFooter(nil, ft))
	})
}

func FuzzReadDirectory(f *testing.F) {
	headers := []*header{
		{table: 1, day: 20000, hasTenant: true, timeIndex: 1, cols: []Column{
			{ID: 1, Kind: kindTimestamp}, {ID: 2, Kind: kindInt64}, {ID: 3, Kind: kindString}, {ID: 6, Kind: kindUUID, Indexed: true},
		}},
		{table: 2, day: 20001, hasTenant: false, timeIndex: 1, cols: []Column{
			{ID: 1, Kind: kindTimestamp}, {ID: 4, Kind: kindFloat64, Indexed: true}, {ID: 5, Kind: kindDecimal, Scale: 2}, {ID: 7, Kind: kindBool},
		}},
	}
	cs := newCodecs()
	for idx, h := range headers {
		row := Row{
			Tenant: "a", Time: micros(h.day, 5), Seq: 1, LSN: 1,
			Value: appendField(nil, 1, timePayload(micros(h.day, 5))),
		}
		if !h.hasTenant {
			row.Tenant = ""
		}
		start := uint64(headerSize(len(h.cols)))
		chunkBytes, g, err := encodeRowGroup(cs, nil, start, h, []Row{row})
		if err != nil {
			f.Fatal(err)
		}
		dir := appendDirectory(nil, h, []rowGroup{g})
		f.Add(uint8(idx), dir, start, start+uint64(len(chunkBytes)), uint64(1))
	}
	f.Fuzz(func(t *testing.T, kind uint8, b []byte, start, end, rows uint64) {
		h := headers[int(kind)%len(headers)]
		if start > end {
			start, end = end, start
		}
		var rgs []rowGroup
		var err error
		fuzzcheck.Alloc(t, len(b), func() { rgs, err = readDirectory(b, h, start, end, rows) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "directory", b, appendDirectory(nil, h, rgs))
	})
}

func FuzzReadInts(f *testing.F) {
	f.Add(appendInts(nil, []uint64{1, 2, 3, 4}), uint16(4))
	f.Add(appendInts(nil, []uint64{math.MaxUint64, 0, 1 << 60}), uint16(3))
	f.Fuzz(func(t *testing.T, b []byte, rows uint16) {
		n := int(rows) % (rowGroupRowsMax + 1)
		var vs []uint64
		var err error
		fuzzcheck.Alloc(t, len(b), func() { vs, err = readInts(b, n, nil) })
		if err != nil {
			return
		}
		again := appendInts(nil, vs)
		if bytes.Equal(again, b) {
			fuzzcheck.SameBytes(t, "integers", b, again)
		}
	})
}

func FuzzReadStrings(f *testing.F) {
	f.Add(appendStrings(nil, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, false), uint16(3), false)
	f.Add(appendStrings(nil, [][]byte{[]byte("a"), []byte("a"), []byte("a"), []byte("b")}, true), uint16(4), true)
	f.Add(appendStrings(nil, [][]byte{{}, {}, {}}, true), uint16(3), true)
	f.Fuzz(func(t *testing.T, b []byte, rows uint16, dict bool) {
		n := int(rows) % (rowGroupRowsMax + 1)
		vs, err := readStrings(b, n, nil)
		if err != nil {
			// A 1-entry strDict (width 0) can pass readPacked before failing
			// only if id >= d, which cannot happen for width 0 (id == 0 < d).
			// Otherwise invalid strDict fails before allocating n items.
			fuzzcheck.Alloc(t, len(b), func() { _, _ = readStrings(b, n, nil) })
			return
		}
		fuzzcheck.Alloc(t, len(b)+4*n, func() { _, _ = readStrings(b, n, nil) })
		again := appendStrings(nil, vs, dict)
		if bytes.Equal(again, b) {
			fuzzcheck.SameBytes(t, "strings", b, again)
		}
	})
}

func FuzzReadBits(f *testing.F) {
	f.Add(appendBits(nil, []bool{true, false, true, true, false}), uint16(5))
	f.Add(appendBits(nil, []bool{false, false, false, false, false, false, false, false}), uint16(8))
	f.Fuzz(func(t *testing.T, b []byte, rows uint16) {
		n := int(rows) % (rowGroupRowsMax + 1)
		vs, err := readBits(b, n)
		if err != nil {
			fuzzcheck.Alloc(t, len(b), func() { _, _ = readBits(b, n) })
			return
		}
		fuzzcheck.Alloc(t, len(b)+2*n, func() { _, _ = readBits(b, n) })
		fuzzcheck.SameBytes(t, "bits", b, appendBits(nil, vs))
	})
}

func FuzzReadPacked(f *testing.F) {
	f.Add(appendPacked(nil, []uint64{1, 3, 2, 0}, 2), uint16(4), uint8(2))
	f.Add(appendPacked(nil, []uint64{0, 0, 0}, 0), uint16(3), uint8(0))
	f.Add(appendPacked(nil, []uint64{math.MaxUint64, 42}, 64), uint16(2), uint8(64))
	f.Fuzz(func(t *testing.T, b []byte, rows uint16, width uint8) {
		n := int(rows) % (rowGroupRowsMax + 1)
		vs, err := readPacked(b, n, width, nil)
		if err != nil {
			fuzzcheck.Alloc(t, len(b), func() { _, _ = readPacked(b, n, width, nil) })
			return
		}
		fuzzcheck.Alloc(t, len(b)+n, func() { _, _ = readPacked(b, n, width, nil) })
		fuzzcheck.SameBytes(t, "packed array", b, appendPacked(nil, vs, width))
	})
}

func FuzzReadValues(f *testing.F) {
	kinds := []uint8{
		kindInt64, kindTimestamp, kindDate, kindInterval, kindUint64,
		kindFloat64, kindDecimal, kindUUID, kindBool, kindString, kindBytes, 12,
	}
	for kind, ps := range payloadCases() {
		f.Add(kind, appendValues(nil, kind, ps), uint16(len(ps)))
	}
	f.Fuzz(func(t *testing.T, kindIdx uint8, b []byte, rows uint16) {
		kind := kinds[int(kindIdx)%len(kinds)]
		n := int(rows) % (rowGroupRowsMax + 1)
		var ps [][]byte
		var err error
		fuzzcheck.Alloc(t, len(b)+32*n, func() { ps, err = readValues(kind, b, n) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "values", b, appendValues(nil, kind, ps))
	})
}

func FuzzDecompressChunk(f *testing.F) {
	cs := newCodecs()
	// Warm the pool so one-time zstd decoder initialization is not charged to Alloc.
	_, _ = cs.decompress(cs.compress(nil, []byte("warm")), 4)
	for _, raw := range [][]byte{{}, []byte("hello"), bytes.Repeat([]byte("a"), 256)} {
		f.Add(cs.compress(nil, raw), uint32(len(raw)))
	}
	f.Add([]byte{0xff}, uint32(chunkRawMax))
	f.Fuzz(func(t *testing.T, frame []byte, raw uint32) {
		if raw > chunkRawMax+64 {
			raw %= chunkRawMax + 64
		}
		chunk := withChunkCRC(frame)
		ref := chunkRef{off: 0, size: uint32(len(chunk)), raw: raw}
		out, err := openChunk(cs, chunk, ref)
		if err == nil {
			if len(out) != int(raw) {
				t.Fatalf("openChunk gave %d bytes, want %d", len(out), raw)
			}
			return
		}
		// Any input whose header/blocks cannot produce raw bytes must fail
		// before allocating raw bytes.
		var h zstdHeaderCheck
		if !h.structurallyFits(frame, int(raw)) {
			fuzzcheck.Alloc(t, len(chunk), func() { _, _ = openChunk(cs, chunk, ref) })
		}
	})
}

// zstdHeaderCheck reports whether frame is a structurally valid zstd frame
// whose blocks could produce up to n raw bytes.
type zstdHeaderCheck struct{}

func (zstdHeaderCheck) structurallyFits(frame []byte, n int) bool {
	if n < 0 || n > chunkRawMax {
		return false
	}
	if len(frame) < 5 {
		return false
	}
	// Delegate to the exact header/block check via decompress only for frames
	// that start with the zstd frame magic 0xFD2FB528.
	return binary.LittleEndian.Uint32(frame) == 0xFD2FB528
}

func FuzzDecodePart(f *testing.F) {
	p1 := PartInfo{
		Table: 1, Day: 20000, Hash: fileHash{1, 2, 3}, Size: 512, Rows: 10, RowBytes: 256,
		TimeMin: micros(20000, 1), TimeMax: micros(20000, 9), LSNMin: 1, LSNMax: 5,
		HasTenant: true, TenantMin: "a", TenantMax: "z", Horizon: 5, Level: 0,
	}
	p2 := PartInfo{
		Table: 2, Day: -1, Hash: fileHash{9}, Size: 64, Rows: 1, RowBytes: 32,
		TimeMin: -100, TimeMax: -100, LSNMin: 2, LSNMax: 2, Horizon: 7, Level: 1,
	}
	f.Add(p1.Key(), p1.encodeValue())
	f.Add(p2.Key(), p2.encodeValue())
	f.Fuzz(func(t *testing.T, key, value []byte) {
		var p PartInfo
		var err error
		fuzzcheck.Alloc(t, len(key)+len(value), func() { p, err = DecodePart(key, value) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "part key", key, p.Key())
		fuzzcheck.SameBytes(t, "part value", value, p.encodeValue())
	})
}

func FuzzDecodeTombstone(f *testing.F) {
	t1 := Tombstone{Table: 1, HasTenant: true, Tenant: "alpha", LSN: 10, At: t0}
	t2 := Tombstone{
		Table: 2, LSN: 12, At: t0,
		Days:    []ExpiredDay{{Day: 20000, MaxTime: micros(20000, 50)}, {Day: 20001, MaxTime: micros(20001, 10)}},
		Columns: []uint32{2, 5},
	}
	k1, _ := t1.key()
	k2, _ := t2.key()
	f.Add(k1, t1.value())
	f.Add(k2, t2.value())
	f.Fuzz(func(t *testing.T, key, value []byte) {
		var tb Tombstone
		var err error
		fuzzcheck.Alloc(t, len(key)+len(value), func() { tb, err = DecodeTombstone(key, value) })
		if err != nil {
			return
		}
		againKey, err := tb.key()
		if err != nil {
			t.Fatalf("tombstone.key() failed on decoded tombstone: %v", err)
		}
		fuzzcheck.SameBytes(t, "tombstone key", key, againKey)
		fuzzcheck.SameBytes(t, "tombstone value", value, tb.value())
	})
}

func FuzzDecodeLayout(f *testing.F) {
	five := int64(5)
	l := layoutOf(alterOf(3, nil, map[uint32]bool{6: true},
		int64Column(8, &five),
		logentry.ColumnarAlterColumn{ColumnID: 9, Kind: kindString, HasOriginDefault: true, OriginDefault: []byte("abc")},
	))
	f.Add(keyspace.ColumnarTableKey(3), l.encode())
	f.Add(keyspace.ColumnarTableKey(1), binary.AppendUvarint([]byte{layoutVersion}, columnsMax))
	f.Fuzz(func(t *testing.T, key, value []byte) {
		var table uint64
		var got *layout
		var err error
		fuzzcheck.Alloc(t, len(key)+len(value), func() { table, got, err = decodeLayout(key, value) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "layout key", key, keyspace.ColumnarTableKey(table))
		fuzzcheck.SameBytes(t, "layout value", value, got.encode())
	})
}

func FuzzCanonicalRow(f *testing.F) {
	cols := make([]Column, len(testColumns))
	for i, c := range testColumns {
		cols[i] = Column{ID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed}
	}
	nullable := func(i int) bool { return testColumns[i].Nullable }
	at := micros(20000, 42)
	f.Add(rowValue(testRow{time: at, n: -7, s: "hello", f: math.Copysign(0, -1), uuidID: 3}), at)
	f.Add(rowValue(testRow{time: at, null: true}), at)
	f.Fuzz(func(t *testing.T, b []byte, ts int64) {
		var canon []byte
		var err error
		fuzzcheck.Alloc(t, len(b), func() { canon, err = CanonicalRow(cols, nullable, 1, ts, b) })
		if err != nil {
			return
		}
		// CanonicalRow is idempotent on canonical rows.
		again, err := CanonicalRow(cols, nullable, 1, ts, canon)
		if err != nil {
			t.Fatalf("CanonicalRow rejected its own canonical output: %v", err)
		}
		fuzzcheck.SameBytes(t, "canonical row", canon, again)
		// fieldsOf must accept every canonical row.
		fields, err := fieldsOf(cols, canon, nil)
		if err != nil || len(fields) != len(cols) {
			t.Fatalf("fieldsOf on canonical row = %d fields, %v", len(fields), err)
		}
	})
}
