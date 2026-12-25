package stream_test

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// TestCheckSegmentFindsEachChangedBit changes each bit of the segment files
// of a stream, one of generation 0 and one of a compaction. CheckSegment
// passes the files as they are, and fails for each change, for the file
// under the name of another segment, for a size shorter than the header, and
// for a record position that wraps past the largest uint64 position.
func TestCheckSegmentFindsEachChangedBit(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 20)...)
	mustAppend(t, s, 1, 20, "", "a")
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	del(t, s, 1, 5, logentry.StreamPosRange{Start: 0, End: 2}, logentry.StreamPosRange{Start: 4, End: 8})
	reclaim(t, s, 5, noView)
	gens := map[string]bool{}
	for _, name := range segments(t, fsys, 1) {
		raw, err := vfs.ReadFile(fsys, filepath.Join(streamDir(1), name))
		if err != nil {
			t.Fatal(err)
		}
		gens[name[len(name)-len("0.seg"):]] = true
		check := func(name string) error { return stream.CheckSegment(name, int64(len(raw)), bytes.NewReader(raw)) }
		if err := check(name); err != nil {
			t.Errorf("CheckSegment(%s) = %v", name, err)
		}
		if err := stream.CheckSegment(name, 1, bytes.NewReader(raw[:1])); err == nil {
			t.Errorf("CheckSegment(%s) passed a size shorter than its header", name)
		}
		for i := range raw {
			for bit := range 8 {
				raw[i] ^= 1 << bit
				if check(name) == nil {
					t.Errorf("CheckSegment(%s) found no change of the bit %d of the byte %d", name, bit, i)
				}
				raw[i] ^= 1 << bit
			}
		}
		for _, other := range []string{segmentName(5), genName(100, 1), "index"} {
			if check(other) == nil {
				t.Errorf("CheckSegment(%s) passed the bytes of %s", other, name)
			}
		}
	}
	if !gens["0.seg"] || !gens["1.seg"] {
		t.Fatalf("the stream has the generations %v, want 0 and 1", gens)
	}

	// A crafted segment with a record at math.MaxUint64 followed by position 0
	// must fail even when every CRC-32C matches.
	table := crc32.MakeTable(crc32.Castagnoli)
	seg := binary.BigEndian.AppendUint32([]byte("OSMIASEG"), 1)
	seg = append(seg, make([]byte, 16)...)
	seg = binary.BigEndian.AppendUint32(seg, crc32.Checksum(seg, table))
	for _, pos := range []uint64{math.MaxUint64, 0} {
		start := len(seg)
		seg = binary.BigEndian.AppendUint64(seg, pos)
		seg = binary.BigEndian.AppendUint32(seg, 0)
		seg = binary.BigEndian.AppendUint32(seg, crc32.Checksum(seg[start:], table))
	}
	if err := stream.CheckSegment(segmentName(math.MaxUint64), int64(len(seg)), bytes.NewReader(seg)); err == nil {
		t.Errorf("CheckSegment passed a segment that wraps past math.MaxUint64")
	}
}
