package stream_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// ten makes a segment hold ten events of two bytes.
var ten = stream.Options{SegmentSize: 32 + 10*18}

// evs returns the events of two digits from from up to to, to not
// included: the event of position 7 is "07".
func evs(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("%02d", i))
	}
	return out
}

// readAt returns the event at pos of the stream id as a snapshot at lsn
// reads it, or the error.
func readAt(s *stream.Store, id uint64, lsn logentry.LSN, pos uint64) (string, error) {
	ev, err := s.ReadPosition(logentry.StreamID(id), lsn, logentry.StreamPos(pos))
	return string(ev), err
}

// TestReclaimCompactsASegmentWithFewerThanHalfLive deletes positions of a
// sealed segment out of their order. When fewer than half of its events are
// live, it is compactable from the LSN of that deletion, and Reclaim writes
// its next generation once the root at that LSN is durable and no view reads
// an earlier LSN, also when Reclaim waits for another segment then.
// The generation before stays for the reads before the compacted LSN until
// that LSN is ready in the same way. Scan gives the same events before and
// after, and a compaction does not repeat until the live events are again
// fewer than half of the records.
func TestReclaimCompactsASegmentWithFewerThanHalfLive(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 20)...)
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	// Segment 20 waits for a Sync, so Reclaim does not compact it, and
	// comes back to it after each Reclaim.
	mustAppend(t, s, 1, 20, evs(20, 31)...)
	// Segments: 0 (00..09), 10 (10..19), 20 (20..29), 30 (30).
	del(t, s, 1, 5, logentry.StreamPosRange{Start: 0, End: 2}, logentry.StreamPosRange{Start: 4, End: 6}, logentry.StreamPosRange{Start: 20, End: 28})
	del(t, s, 1, 6, logentry.StreamPosRange{Start: 2, End: 4})
	del(t, s, 1, 7, logentry.StreamPosRange{Start: 7, End: 8})
	files := func() []string { t.Helper(); return segments(t, fsys, 1) }
	want, wantPos := read(t, s, 1)
	scanSame := func(when string) {
		t.Helper()
		got, pos := read(t, s, 1)
		if !slices.Equal(got, want) || !slices.Equal(pos, wantPos) {
			t.Errorf("%s, Scan gave %q at %v, want %q at %v", when, got, pos, want, wantPos)
		}
	}

	// Segment 0 became compactable at LSN 6, when 4 of its 10 events were
	// live, and segment 20 at LSN 5.
	reclaim(t, s, 5, noView)
	gen0 := []string{segmentName(0), segmentName(10), segmentName(20), segmentName(30)}
	if got := files(); !slices.Equal(got, gen0) {
		t.Fatalf("before LSN 6 is ready, the files are %q, want %q", got, gen0)
	}
	reclaim(t, s, 20, 6)
	if got := files(); !slices.Equal(got, gen0) {
		t.Fatalf("while a view reads LSN 6, the files are %q, want %q", got, gen0)
	}
	reclaim(t, s, 6, 7)
	both := []string{segmentName(0), genName(0, 1), segmentName(10), segmentName(20), segmentName(30)}
	if got := files(); !slices.Equal(got, both) {
		t.Fatalf("after the compaction, the files are %q, want %q", got, both)
	}
	scanSame("after the compaction")
	// The compacted LSN is 7, the last deletion of a position of the
	// segment. A snapshot before it reads the generation before.
	for _, c := range []struct {
		lsn  logentry.LSN
		pos  uint64
		want string
		err  error
	}{{6, 7, "07", nil}, {6, 1, "01", nil}, {7, 7, "", stream.ErrNotFound}, {now, 6, "06", nil}, {now, 9, "09", nil}, {now, 3, "", stream.ErrNotFound}} {
		if got, err := readAt(s, 1, c.lsn, c.pos); got != c.want || !errors.Is(err, c.err) {
			t.Errorf("ReadPosition at LSN %d of position %d = %q, %v, want %q, %v", c.lsn, c.pos, got, err, c.want, c.err)
		}
	}
	reclaim(t, s, 20, 7)
	if got := files(); !slices.Equal(got, both) {
		t.Fatalf("while a view reads LSN 7, the files are %q, want %q", got, both)
	}
	reclaim(t, s, 7, 8)
	compacted := []string{genName(0, 1), segmentName(10), segmentName(20), segmentName(30)}
	if got := files(); !slices.Equal(got, compacted) {
		t.Fatalf("after the compacted LSN is ready, the files are %q, want %q", got, compacted)
	}
	if _, err := readAt(s, 1, 6, 7); !errors.Is(err, stream.ErrNotFound) {
		t.Errorf("ReadPosition of a position that the compaction left out returned %v, want %v", err, stream.ErrNotFound)
	}
	// After a Sync, segment 20 compacts too.
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	reclaim(t, s, 8, noView)
	reclaim(t, s, 8, noView)
	compacted = []string{genName(0, 1), segmentName(10), genName(20, 1), segmentName(30)}
	if got := files(); !slices.Equal(got, compacted) {
		t.Fatalf("after the Sync, the files are %q, want %q", got, compacted)
	}
	scanSame("after the second compaction")
	// No compaction repeats: the file of segment 0 has 3 records, and 2 of
	// them are live after one more deletion.
	del(t, s, 1, 9, logentry.StreamPosRange{Start: 8, End: 9})
	reclaim(t, s, 9, noView)
	reclaim(t, s, 9, noView)
	if got := files(); !slices.Equal(got, compacted) {
		t.Fatalf("with 2 of 3 records live, the files are %q, want %q", got, compacted)
	}
	want, wantPos = read(t, s, 1)
	// With 1 of 3 records live, the segment compacts again.
	del(t, s, 1, 10, logentry.StreamPosRange{Start: 6, End: 7})
	want, wantPos = want[1:], wantPos[1:]
	reclaim(t, s, 10, noView)
	reclaim(t, s, 10, noView)
	if got, want := files(), []string{genName(0, 2), segmentName(10), genName(20, 1), segmentName(30)}; !slices.Equal(got, want) {
		t.Fatalf("after the third compaction, the files are %q, want %q", got, want)
	}
	scanSame("after the third compaction")
	// The store opens again from the compacted files, and the segment
	// retires and goes when its last event is deleted.
	s = open(t, fsys, ten, closeStore(t, s))
	scanSame("after the store opened again")
	if got, err := readAt(s, 1, now, 9); got != "09" || err != nil {
		t.Errorf("ReadPosition of the event of the compacted file = %q, %v, want 09", got, err)
	}
	del(t, s, 1, 11, logentry.StreamPosRange{Start: 9, End: 10})
	reclaim(t, s, 11, noView)
	if got, want := files(), []string{segmentName(10), genName(20, 1), segmentName(30)}; !slices.Equal(got, want) {
		t.Fatalf("after the segment retired, the files are %q, want %q", got, want)
	}
}

// TestReclaimCompactsOnlyAFileThatASyncMadeDurable seals a segment, and makes
// it compactable before a Sync. Reclaim waits for the Sync.
func TestReclaimCompactsOnlyAFileThatASyncMadeDurable(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 11)...)
	del(t, s, 1, 3, logentry.StreamPosRange{Start: 0, End: 8})
	reclaim(t, s, 3, noView)
	if got, want := segments(t, fsys, 1), []string{segmentName(0), segmentName(10)}; !slices.Equal(got, want) {
		t.Fatalf("before the Sync, the files are %q, want %q", got, want)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	reclaim(t, s, 3, noView)
	if got, want := segments(t, fsys, 1), []string{genName(0, 1), segmentName(10)}; !slices.Equal(got, want) {
		t.Fatalf("after the Sync, the files are %q, want %q", got, want)
	}
}

// TestCutGoesBackFromACompaction cuts a store to roots before and after the
// compacted LSN of a compaction. Cut keeps the generation of the root and
// removes the others, and removes a file that a compaction did not rename.
func TestCutGoesBackFromACompaction(t *testing.T) {
	build := func(t *testing.T) (*vfs.Mem, map[logentry.StreamID]stream.StreamRoot, map[logentry.StreamID]stream.StreamRoot) {
		fsys := vfs.NewMem()
		s := open(t, fsys, ten, nil)
		mustAppend(t, s, 1, 0, evs(0, 12)...)
		del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 7})
		before := rootsOf(s)
		del(t, s, 1, 5, logentry.StreamPosRange{Start: 7, End: 8})
		after := rootsOf(s)
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		reclaim(t, s, 4, 5)
		closeStore(t, s)
		create(t, fsys, filepath.Join(streamDir(1), genName(0, 2)+".tmp"))
		return fsys, before, after
	}
	for _, c := range []struct {
		name  string
		lsn   logentry.LSN
		after bool
		files []string
	}{
		{"a root before the compacted LSN", 4, false, []string{segmentName(0), segmentName(10)}},
		{"a root at the compacted LSN", 5, true, []string{genName(0, 1), segmentName(10)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fsys, before, after := build(t)
			roots := before
			if c.after {
				roots = after
			}
			if err := stream.Cut(fsys, "streams", roots, c.lsn); err != nil {
				t.Fatalf("Cut: %v", err)
			}
			if got := segments(t, fsys, 1); !slices.Equal(got, c.files) {
				t.Errorf("after Cut, the files are %q, want %q", got, c.files)
			}
			s := open(t, fsys, ten, roots)
			got, _ := read(t, s, 1)
			want := evs(7, 12)
			if c.after {
				want = evs(8, 12)
			}
			if !slices.Equal(got, want) {
				t.Errorf("after Cut, the stream has %q, want %q", got, want)
			}
		})
	}
}

// TestACompactionAfterTheRootCutsItsRecordsAfterTheEnd compacts a segment
// that got its last events after the durable root. Cut keeps the compaction,
// whose compacted LSN is the root, and removes its records at the end of the
// root or after it. The stream then gets new events in a new segment after
// the compacted one, and opens again.
func TestACompactionAfterTheRootCutsItsRecordsAfterTheEnd(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 7)...)
	del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 6})
	roots := rootsOf(s)
	mustAppend(t, s, 1, 7, evs(7, 11)...)
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	reclaim(t, s, 4, noView)
	reclaim(t, s, 4, noView)
	if got, want := segments(t, fsys, 1), []string{genName(0, 1), segmentName(10)}; !slices.Equal(got, want) {
		t.Fatalf("after the compaction, the files are %q, want %q", got, want)
	}
	closeStore(t, s)
	if err := stream.Cut(fsys, "streams", roots, 4); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	s = open(t, fsys, ten, roots)
	if got, pos := read(t, s, 1); !slices.Equal(got, []string{"06"}) || !slices.Equal(pos, []uint64{6}) {
		t.Fatalf("after Cut, Scan gave %q at %v, want 06 at 6", got, pos)
	}
	mustAppend(t, s, 1, 7, "n7", "n8", "n9", "n10")
	want := []string{"06", "n7", "n8", "n9", "n10"}
	if got, _ := read(t, s, 1); !slices.Equal(got, want) {
		t.Fatalf("after the appends, Scan gave %q, want %q", got, want)
	}
	s = open(t, fsys, ten, closeStore(t, s))
	if got, _ := read(t, s, 1); !slices.Equal(got, want) {
		t.Fatalf("after the store opened again, Scan gave %q, want %q", got, want)
	}
	for pos, ev := range []string{"06", "n7", "n8", "n9", "n10"} {
		if got, err := readAt(s, 1, now, uint64(pos+6)); got != ev || err != nil {
			t.Errorf("ReadPosition(%d) = %q, %v, want %q", pos+6, got, err, ev)
		}
	}
}

// TestCutRemovesNoFileBeforeItChecksTheKeptOne puts a compaction of the
// first segment that lost live events next to the file before it, as a
// defect could write it. Cut keeps the compaction by its compacted LSN, finds
// that it does not hold the events of the root, and fails with
// ErrMissingData, and the file before it stays.
func TestCutRemovesNoFileBeforeItChecksTheKeptOne(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 12)...)
	roots := closeStore(t, s)
	bad := segmentFile(10, 0, []uint64{9}, "09")
	f, err := fsys.Create(filepath.Join(streamDir(1), genName(0, 1)))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.Write(bad); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before := segments(t, fsys, 1)
	if err := stream.Cut(fsys, "streams", roots, 5); !errors.Is(err, stream.ErrMissingData) {
		t.Fatalf("Cut returned %v, want an error with %v", err, stream.ErrMissingData)
	}
	if got := segments(t, fsys, 1); !slices.Equal(got, before) {
		t.Errorf("after the failed Cut, the files are %q, want %q", got, before)
	}
}
