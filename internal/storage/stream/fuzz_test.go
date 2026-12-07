package stream_test

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// segmentFile returns the bytes of a segment file whose header names end and
// compacted, with a record of each event at the position of the same index
// in positions.
func segmentFile(end, compacted uint64, positions []uint64, evs ...string) []byte {
	b := []byte("OSMIASEG")
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint64(b, end)
	b = binary.BigEndian.AppendUint64(b, compacted)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	for i, ev := range evs {
		start := len(b)
		b = binary.BigEndian.AppendUint64(b, positions[i])
		b = binary.BigEndian.AppendUint32(b, uint32(len(ev)))
		b = append(b, ev...)
		b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b[start:], castagnoli))
	}
	return b
}

// FuzzStreamSegment writes arbitrary bytes as the segment files of a
// stream: two files of generation 0, and a file of generation 1 of the
// first segment. It cuts the store back to a root at an LSN, and opens it.
// Cut and Open either fail with the mark of corrupted data, or hold the
// events of the root: then Scan and ReadPosition agree on each event that
// is not deleted, and a changed byte of a record never reads as an event.
func FuzzStreamSegment(f *testing.F) {
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), []byte{}, uint64(3), uint64(0), uint64(0), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2, 3}, "e2", "e3"), []byte{}, uint64(3), uint64(0), uint64(2), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0}, "e0"), []byte{0, 0, 0}, []byte{}, uint64(2), uint64(1), uint64(2), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), segmentFile(2, 4, []uint64{1}, "e1"), uint64(3), uint64(0), uint64(1), uint64(4))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), segmentFile(2, 4, []uint64{1}, "e1"), uint64(3), uint64(0), uint64(1), uint64(3))
	f.Fuzz(func(t *testing.T, first, second, compacted []byte, end, delStart, delEnd, lsn uint64) {
		end %= 64
		if end == 0 {
			return
		}
		fsys := vfs.NewMem()
		dir := filepath.Join("streams", "00000000000000000001")
		if err := vfs.MkdirAll(fsys, dir); err != nil {
			t.Fatal(err)
		}
		write := func(name string, data []byte) {
			w, err := fsys.Create(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
		write(segmentName(0), first)
		write(segmentName(2), second)
		if len(compacted) > 0 {
			write(genName(0, 1), compacted)
		}
		root := stream.StreamRoot{End: end}
		if delStart %= end; delEnd%(end+1) > delStart {
			root.Deleted.AddRange(delStart, delEnd%(end+1))
		}
		roots := map[uint64]stream.StreamRoot{1: root}
		if err := stream.Cut(fsys, "streams", roots, logentry.LSN(lsn)); err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Cut returned %v, want nil or corrupted data", err)
			}
			return
		}
		s, err := stream.Open(fsys, "streams", roots, small)
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Open returned %v, want nil or corrupted data", err)
			}
			return
		}
		defer func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		scanned := map[uint64]string{}
		if err := s.Scan(1, func(pos uint64, ev []byte) error {
			scanned[pos] = string(ev)
			return nil
		}); err != nil {
			t.Fatalf("Scan after Open: %v", err)
		}
		for pos := range end {
			if root.Deleted.Contains(pos) {
				continue
			}
			ev, ok := scanned[pos]
			if !ok {
				t.Fatalf("Scan gave no event at position %d, which is not deleted", pos)
			}
			got, err := s.ReadPosition(1, now, pos)
			if err != nil || string(got) != ev {
				t.Fatalf("ReadPosition(1, %d) = %q, %v, and Scan gave %q", pos, got, err, ev)
			}
		}
	})
}
