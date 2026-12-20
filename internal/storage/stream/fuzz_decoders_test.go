package stream

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// withHeaderCRC returns a copy of b with a valid trailing header CRC-32C when
// b has segmentHeaderSize bytes.
func withHeaderCRC(b []byte) []byte {
	if len(b) != segmentHeaderSize {
		return b
	}
	out := bytes.Clone(b)
	binary.BigEndian.PutUint32(out[28:], crc32.Checksum(out[:28], crcTable))
	return out
}

// buildCRCValidRecords interprets fuzzed bytes as a sequence of (pos, event)
// records with valid CRC-32Cs, optionally ending in a partial tail when trail
// is non-empty.
func buildCRCValidRecords(data []byte, trailing bool) []byte {
	buf := appendSegmentHeader(nil, segmentHeader{})
	rest := data
	for len(rest) >= 9 {
		pos := logentry.StreamPos(binary.BigEndian.Uint64(rest[:8]))
		l := int(rest[8])
		rest = rest[9:]
		if l > len(rest) {
			l = len(rest)
		}
		buf = appendRecord(buf, pos, rest[:l])
		rest = rest[l:]
	}
	if trailing && len(rest) > 0 {
		buf = append(buf, rest...)
	}
	return buf
}

// TestRecordReaderSmallSegmentAllocBounded checks that reading a small
// segment file allocates within fuzzcheck.AllocBound rather than reserving a
// full 64 KiB read buffer.
func TestRecordReaderSmallSegmentAllocBounded(t *testing.T) {
	raw := appendRecord(appendSegmentHeader(nil, segmentHeader{}), 0, []byte("hi"))
	fsys := vfs.NewMem()
	f, err := fsys.Create("small.seg")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	rd, err := fsys.Open("small.seg")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rd.Close() }()
	fuzzcheck.Alloc(t, len(raw), func() {
		rr := newRecordReader(rd, "small.seg", int64(len(raw)))
		for {
			_, ok, err := rr.next()
			if err != nil || !ok {
				break
			}
		}
	})
}

func FuzzDecodeSegmentHeader(f *testing.F) {
	f.Add(appendSegmentHeader(nil, segmentHeader{}), uint32(0))
	f.Add(appendSegmentHeader(nil, segmentHeader{end: 100, compacted: 7}), uint32(1))
	f.Fuzz(func(t *testing.T, b []byte, gen uint32) {
		b = withHeaderCRC(b)
		var h segmentHeader
		var err error
		fuzzcheck.Alloc(t, len(b), func() { h, err = decodeSegmentHeader(b, gen) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "segment header", b, appendSegmentHeader(nil, h))
	})
}

func FuzzParseSegmentName(f *testing.F) {
	f.Add(segmentName(0, 0))
	f.Add(segmentName(12345, 2))
	f.Add("00000000000000000000-0000000A.seg")
	f.Add("bad.tmp")
	f.Fuzz(func(t *testing.T, name string) {
		var first logentry.StreamPos
		var gen uint32
		var ok bool
		fuzzcheck.Alloc(t, len(name), func() { first, gen, ok = parseSegmentName(name) })
		if !ok {
			return
		}
		if got := segmentName(first, gen); got != name {
			t.Fatalf("parseSegmentName(%q) = (%d, %d), formats back as %q", name, first, gen, got)
		}
	})
}

func FuzzParseDroppedName(f *testing.F) {
	f.Add(formatNumber(1) + "." + formatNumber(42))
	f.Add(formatNumber(0) + "." + formatNumber(0))
	f.Add("1.2")
	f.Fuzz(func(t *testing.T, name string) {
		var id logentry.StreamID
		var drop uint64
		var ok bool
		fuzzcheck.Alloc(t, len(name), func() {
			var d uint64
			id, dropLSN, ok := parseDroppedName(name)
			d = uint64(dropLSN)
			_, drop = id, d
			_ = ok
		})
		id, dropLSN, ok := parseDroppedName(name)
		if !ok {
			return
		}
		_ = drop
		if got := formatNumber(uint64(id)) + "." + formatNumber(uint64(dropLSN)); got != name {
			t.Fatalf("parseDroppedName(%q) = (%d, %d), formats back as %q", name, id, dropLSN, got)
		}
	})
}

func FuzzRecordReader(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 2, 'e', '0', 0, 0, 0, 0, 0, 0, 0, 1, 0}, false)
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 3, 'a', 'b', 'c', 9, 9}, true)
	f.Fuzz(func(t *testing.T, data []byte, trailing bool) {
		raw := buildCRCValidRecords(data, trailing)
		fsys := vfs.NewMem()
		w, err := fsys.Create("s.seg")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		rd, err := fsys.Open("s.seg")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rd.Close() }()
		fuzzcheck.Alloc(t, len(raw), func() {
			rr := newRecordReader(rd, "s.seg", int64(len(raw)))
			for {
				_, ok, err := rr.next()
				if err != nil {
					if !errors.Is(err, errPartialRecord) && !trailing {
						t.Fatalf("valid CRC records failed with %v", err)
					}
					break
				}
				if !ok {
					break
				}
			}
		})
	})
}
