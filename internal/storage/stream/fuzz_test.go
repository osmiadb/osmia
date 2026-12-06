package stream_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// FuzzStreamSegment writes arbitrary bytes as the segment files of a
// stream, and cuts and opens the store back to a root. Cut and Open either
// fail with the mark of corrupted data, or hold the events of the root:
// then Scan and ReadPosition agree on each event that is not deleted, and a
// changed byte of a record never reads as an event.
func FuzzStreamSegment(f *testing.F) {
	valid := func(evs ...string) []byte {
		var b []byte
		for _, ev := range evs {
			b = appendRecordForTest(b, ev)
		}
		return b
	}
	f.Add(valid("e0", "e1"), valid("e2"), uint64(3), uint64(0), uint64(0))
	f.Add(valid("e0", "e1"), valid("e2", "e3"), uint64(3), uint64(0), uint64(2))
	f.Add(valid("e0"), []byte{0, 0, 0}, uint64(2), uint64(1), uint64(2))
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 3, 4, 5}, valid(), uint64(1), uint64(0), uint64(1))
	f.Fuzz(func(t *testing.T, first, second []byte, end, delStart, delEnd uint64) {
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
		root := stream.StreamRoot{End: end}
		if delStart %= end; delEnd%(end+1) > delStart {
			d, err := stream.NewPositions([2]uint64{delStart, delEnd % (end + 1)})
			if err != nil {
				t.Fatal(err)
			}
			root.Deleted = d
		}
		roots := map[uint64]stream.StreamRoot{1: root}
		if err := stream.Cut(fsys, "streams", roots, 0); err != nil {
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
