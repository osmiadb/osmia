package stream_test

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// countingFS returns a vfs.FS on fsys that counts in read the bytes that the
// files that it opens read with ReadAt.
func countingFS(fsys vfs.FS, read *atomic.Int64) vfs.FS {
	return &vfstest.HookFS{Base: fsys, OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			n, err := base.ReadAt(p, off)
			read.Add(int64(n))
			return n, err
		}}, nil
	}}
}

// TestReadPositionReadsFromTheNearestEntryOfTheIndex writes a segment of
// many small events, and reads each of them by its position, before and
// after the Store opens again. Each read reads at most 4 KiB of records
// before its own.
func TestReadPositionReadsFromTheNearestEntryOfTheIndex(t *testing.T) {
	var read atomic.Int64
	fsys := countingFS(vfs.NewMem(), &read)
	opts := stream.Options{SegmentSize: 1 << 20}
	s := open(t, fsys, opts, nil)
	var want []string
	for i := range 3000 {
		ev := fmt.Sprintf("%0*d", 50+i%100, i)
		want = append(want, ev)
		mustAppend(t, s, 1, logentry.StreamPos(i), ev)
	}
	// One event larger than the window of a read.
	big := string(make([]byte, 10000))
	mustAppend(t, s, 1, 3000, big)
	want = append(want, big)
	mustAppend(t, s, 1, 3001, "last")
	want = append(want, "last")
	check := func(t *testing.T, s *stream.Store) {
		t.Helper()
		for pos, ev := range want {
			read.Store(0)
			got, err := s.ReadPosition(1, now, logentry.StreamPos(pos))
			if err != nil || string(got) != ev {
				t.Fatalf("ReadPosition(1, %d) = %d bytes, %v, want %d bytes", pos, len(got), err, len(ev))
			}
			if n, limit := read.Load(), int64(4<<10+12+16+len(ev)); n > limit {
				t.Fatalf("ReadPosition(1, %d) read %d bytes, more than %d", pos, n, limit)
			}
		}
	}
	check(t, s)
	check(t, open(t, fsys, opts, closeStore(t, s)))
}

// runs returns the number of the runs of the positions of b.
func runs(b *bitmap.RoaringBitmap) int {
	n := 0
	for range b.Ranges() {
		n++
	}
	return n
}

// deleted returns the bitmap of the positions of the ranges, each a start
// and an end.
func deleted(ranges ...[2]uint64) bitmap.RoaringBitmap {
	var b bitmap.RoaringBitmap
	for _, r := range ranges {
		b.AddRange(r[0], r[1])
	}
	return b
}

// del deletes the ranges of the stream id at lsn.
func del(t *testing.T, s *stream.Store, id uint64, lsn logentry.LSN, ranges ...logentry.StreamPosRange) {
	t.Helper()
	if err := s.Delete(logentry.StreamID(id), lsn, false, false, ranges); err != nil {
		t.Fatalf("Delete(%d, %d, %v): %v", id, lsn, ranges, err)
	}
}

// reclaim calls Reclaim, and fails the test on an error.
func reclaim(t *testing.T, s *stream.Store, durable, minOpen logentry.LSN) {
	t.Helper()
	if err := s.Reclaim(durable, minOpen); err != nil {
		t.Fatalf("Reclaim(%d, %d): %v", durable, minOpen, err)
	}
}

// noView is the lowest LSN of the open views when no view is open.
const noView = logentry.LSN(1 << 62)

// TestReclaimRemovesRetiredSegmentsInAnyOrder deletes the positions of the
// segments of a stream out of their order. A segment retires when its last
// position is deleted, and Reclaim removes its file only after the root at
// its LSN is durable and no view reads an earlier LSN. Until then, the bytes
// of its deleted events stay readable.
func TestReclaimRemovesRetiredSegmentsInAnyOrder(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, small, nil)
	mustAppend(t, s, 1, 0, "e0", "e1", "e2", "e3", "e4", "e5", "e6")
	// Segments: 0 (e0 e1), 2 (e2 e3), 4 (e4 e5), 6 (e6).
	del(t, s, 1, 10, logentry.StreamPosRange{Start: 2, End: 3})
	del(t, s, 1, 11, logentry.StreamPosRange{Start: 3, End: 5})
	del(t, s, 1, 12, logentry.StreamPosRange{Start: 6, End: 7})
	files := func() []string { return segments(t, fsys, 1) }
	all := []string{segmentName(0), segmentName(2), segmentName(4), segmentName(6)}

	// Segment 2 retired at LSN 11. The last segment, 6, never retires.
	reclaim(t, s, 10, noView)
	reclaim(t, s, 20, 11)
	if got := files(); !slices.Equal(got, all) {
		t.Fatalf("after Reclaim before the retirement is durable or while a view reads LSN 11, the files are %q, want %q", got, all)
	}
	if got, err := s.ReadPosition(1, now, 3); err != nil || string(got) != "e3" {
		t.Errorf("ReadPosition of a deleted event of a segment on the disk = %q, %v, want e3", got, err)
	}
	reclaim(t, s, 11, 12)
	if got, want := files(), []string{segmentName(0), segmentName(4), segmentName(6)}; !slices.Equal(got, want) {
		t.Fatalf("after Reclaim, the files are %q, want %q", got, want)
	}
	if _, err := s.ReadPosition(1, now, 3); !errors.Is(err, stream.ErrNotFound) {
		t.Errorf("ReadPosition of a position of a removed segment returned %v, want %v", err, stream.ErrNotFound)
	}
	// Segment 0 retires after the ones after it.
	del(t, s, 1, 13, logentry.StreamPosRange{Start: 0, End: 2})
	del(t, s, 1, 14, logentry.StreamPosRange{Start: 5, End: 6})
	reclaim(t, s, 14, noView)
	if got, want := files(), []string{segmentName(6)}; !slices.Equal(got, want) {
		t.Fatalf("after Reclaim, the files are %q, want %q", got, want)
	}
	got, positions := read(t, s, 1)
	if len(got) != 0 || len(positions) != 0 {
		t.Errorf("Scan gave %q at %v, want no event", got, positions)
	}
	root, ok := s.Root(1)
	if !ok || root.End != 7 || runs(&root.Deleted) != 1 || root.Deleted.Cardinality() != 7 {
		t.Errorf("Root = %d, %d runs of %d positions, %v, want the end 7 and one run of 7 deleted positions", root.End, runs(&root.Deleted), root.Deleted.Cardinality(), ok)
	}
	// The stream gets new events in a new segment after its last one.
	mustAppend(t, s, 1, 7, "e7", "e8", "e9")
	roots := closeStore(t, s)
	again := open(t, fsys, small, roots)
	got, positions = read(t, again, 1)
	if !slices.Equal(got, []string{"e7", "e8", "e9"}) || !slices.Equal(positions, []uint64{7, 8, 9}) {
		t.Errorf("after the Store opened again, Scan gave %q at %v, want e7 e8 e9 at 7 8 9", got, positions)
	}
}

// TestReclaimRemovesADroppedStream drops a stream. The stream has no
// position at once, as a stream that never got an event, and a snapshot
// before the drop still reads its events until Reclaim removes its
// directory, after the drop is durable and no view reads an earlier LSN.
func TestReclaimRemovesADroppedStream(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, small, nil)
	mustAppend(t, s, 1, 0, "e0", "e1", "e2")
	mustAppend(t, s, 2, 0, "f0")
	if err := s.Delete(1, 5, true, false, nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := s.Streams(); !slices.Equal(got, []logentry.StreamID{2}) || s.Len(1) != 0 {
		t.Errorf("after the drop, Streams = %v and Len(1) = %d, want [2] and 0", got, s.Len(1))
	}
	if _, ok := s.Root(1); ok {
		t.Error("Root of a dropped stream reports a root")
	}
	if err := s.Append(1, 3, events("x")); err == nil {
		t.Error("Append to a dropped stream at its old end succeeded, want an error: it ends at 0")
	}
	reclaim(t, s, 4, noView)
	reclaim(t, s, 9, 5)
	if got, err := s.ReadPosition(1, 4, 2); err != nil || string(got) != "e2" {
		t.Errorf("ReadPosition before the drop, before Reclaim = %q, %v, want e2", got, err)
	}
	if _, err := s.ReadPosition(1, 5, 2); !errors.Is(err, stream.ErrNotFound) {
		t.Errorf("ReadPosition at the drop returned %v, want %v", err, stream.ErrNotFound)
	}
	reclaim(t, s, 5, 6)
	if _, err := fsys.Stat(streamDir(1)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after Reclaim, the directory of the dropped stream has Stat error %v, want %v", err, fs.ErrNotExist)
	}
	if _, err := s.ReadPosition(1, 4, 2); !errors.Is(err, stream.ErrNotFound) {
		t.Errorf("ReadPosition of a removed stream returned %v, want %v", err, stream.ErrNotFound)
	}
	// A drop of a stream that the Store does not have does nothing.
	if err := s.Delete(9, 7, true, false, nil); err != nil {
		t.Errorf("Delete of a stream that does not exist: %v", err)
	}
	checkStream(t, open(t, fsys, small, closeStore(t, s)), 2, "f0")
}

// TestAnAppendToTheIDOfADroppedStreamStartsAStream appends to the ID of a
// dropped stream, as an owner with a defect could, while the Store still
// keeps the dropped stream, and after Reclaim removed it. Both times the
// append starts a new stream at position 0, and a snapshot before the drop
// reads the dropped stream until Reclaim removes it.
func TestAnAppendToTheIDOfADroppedStreamStartsAStream(t *testing.T) {
	for _, removed := range []bool{false, true} {
		t.Run(fmt.Sprintf("removed %t", removed), func(t *testing.T) {
			fsys := vfs.NewMem()
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, "e0", "e1", "e2")
			if err := s.Delete(1, 5, true, false, nil); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if removed {
				reclaim(t, s, 5, noView)
			}
			mustAppend(t, s, 1, 0, "n0", "n1")
			checkStream(t, s, 1, "n0", "n1")
			got, err := s.ReadPosition(1, 4, 2)
			switch {
			case removed && !errors.Is(err, stream.ErrNotFound):
				t.Errorf("ReadPosition before the drop, after Reclaim = %q, %v, want %v", got, err, stream.ErrNotFound)
			case !removed && (err != nil || string(got) != "e2"):
				t.Errorf("ReadPosition before the drop = %q, %v, want e2", got, err)
			}
			reclaim(t, s, 6, noView)
			names, err := fsys.List("streams")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(names, []string{fmt.Sprintf("%020d", 1)}) {
				t.Errorf("after Reclaim, the store has %q, want only the new stream", names)
			}
			checkStream(t, open(t, fsys, small, closeStore(t, s)), 1, "n0", "n1")
		})
	}
}

// TestDeleteRefusesRangesThatItCannotDelete deletes ranges that are not
// valid. Delete fails, and changes nothing.
func TestDeleteRefusesRangesThatItCannotDelete(t *testing.T) {
	s := open(t, vfs.NewMem(), small, nil)
	mustAppend(t, s, 1, 0, "e0", "e1", "e2")
	for name, ranges := range map[string][]logentry.StreamPosRange{
		"a range after the end":         {{Start: 0, End: 1}, {Start: 2, End: 4}},
		"an empty range":                {{Start: 1, End: 1}},
		"ranges out of order":           {{Start: 2, End: 3}, {Start: 0, End: 1}},
		"a range of a stream with none": nil,
	} {
		id := uint64(1)
		if ranges == nil {
			id, ranges = 2, []logentry.StreamPosRange{{Start: 0, End: 1}}
		}
		if err := s.Delete(logentry.StreamID(id), 3, false, false, ranges); err == nil {
			t.Errorf("%s: Delete succeeded, want an error", name)
		}
	}
	if root, _ := s.Root(1); !root.Deleted.IsEmpty() {
		t.Errorf("after the refused deletes, %d positions are deleted, want none", root.Deleted.Cardinality())
	}
	// A deleted position stays deleted, and a later Delete of it changes
	// nothing.
	del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 2})
	del(t, s, 1, 5, logentry.StreamPosRange{Start: 1, End: 3})
	got, positions := read(t, s, 1)
	if len(got) != 0 {
		t.Errorf("Scan gave %q at %v, want none", got, positions)
	}
}

// TestCutRemovesRetiredSegmentsAndAllowsRemovedOnes cuts a store back to a
// root that names deleted positions. Cut removes a retired segment that
// Reclaim did not remove, keeps a missing one, and refuses a missing
// segment that has a position that is not deleted.
func TestCutRemovesRetiredSegmentsAndAllowsRemovedOnes(t *testing.T) {
	build := func(t *testing.T) (*vfs.Mem, map[logentry.StreamID]stream.StreamRoot) {
		fsys := vfs.NewMem()
		s := open(t, fsys, small, nil)
		mustAppend(t, s, 1, 0, "e0", "e1", "e2", "e3", "e4", "e5", "e6")
		del(t, s, 1, 3, logentry.StreamPosRange{Start: 0, End: 4})
		reclaim(t, s, 3, noView)
		del(t, s, 1, 4, logentry.StreamPosRange{Start: 4, End: 5})
		del(t, s, 1, 5, logentry.StreamPosRange{Start: 6, End: 7})
		return fsys, closeStore(t, s)
	}
	t.Run("a retired segment and a removed one", func(t *testing.T) {
		fsys, roots := build(t)
		if got, want := segments(t, fsys, 1), []string{segmentName(4), segmentName(6)}; !slices.Equal(got, want) {
			t.Fatalf("before Cut, the files are %q, want %q", got, want)
		}
		// The delete at LSN 4 left segment 4 with one position. The root
		// names position 5 deleted too, as after a crash before Reclaim.
		root := map[logentry.StreamID]stream.StreamRoot{1: {End: 7, Deleted: deleted([2]uint64{0, 7})}}
		if err := stream.Cut(fsys, "streams", root, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		if got := segments(t, fsys, 1); len(got) != 0 {
			t.Errorf("after Cut, the files are %q, want none (all-deleted tail removed)", got)
		}
		s := open(t, fsys, small, root)
		mustAppend(t, s, 1, 7, "e7")
		if got, positions := read(t, s, 1); !slices.Equal(got, []string{"e7"}) || !slices.Equal(positions, []uint64{7}) {
			t.Errorf("Scan gave %q at %v, want e7 at 7", got, positions)
		}
		_ = roots
	})
	t.Run("a missing segment of a live position", func(t *testing.T) {
		fsys, roots := build(t)
		remove(t, fsys, filepath.Join(streamDir(1), segmentName(4)))
		if err := stream.Cut(fsys, "streams", roots, 0); !errors.Is(err, stream.ErrMissingData) || !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("Cut returned %v, want an error with %v and %v", err, stream.ErrMissingData, diskerr.ErrDataCorrupted)
		}
	})
	t.Run("a stream with no segment and only deleted positions", func(t *testing.T) {
		fsys := vfs.NewMem()
		root := map[logentry.StreamID]stream.StreamRoot{1: {End: 3, Deleted: deleted([2]uint64{0, 3})}}
		if err := stream.Cut(fsys, "streams", root, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		s := open(t, fsys, small, root)
		mustAppend(t, s, 1, 3, "e3")
		if got, positions := read(t, s, 1); !slices.Equal(got, []string{"e3"}) || !slices.Equal(positions, []uint64{3}) {
			t.Errorf("Scan gave %q at %v, want e3 at 3", got, positions)
		}
	})
}

// TestTheRootStaysShortAfterRetirement deletes many positions apart from
// each other, as a long run of TRUNCATE and expiry leaves them, and then
// the positions between them, as retirement deletes them. The deleted
// positions are then one run, and the encoding of the root is short. A
// deletion of a billion positions keeps it short.
func TestTheRootStaysShortAfterRetirement(t *testing.T) {
	s := open(t, vfs.NewMem(), small, nil)
	const n = 2000
	for i := range uint64(n) {
		mustAppend(t, s, 1, logentry.StreamPos(i), fmt.Sprintf("e%d", i))
	}
	lsn := logentry.LSN(1)
	for i := uint64(0); i < n; i += 2 {
		del(t, s, 1, lsn, logentry.StreamPosRange{Start: logentry.StreamPos(i), End: logentry.StreamPos(i + 1)})
		lsn++
	}
	if root, _ := s.Root(1); runs(&root.Deleted) != n/2 {
		t.Fatalf("after the deletes apart from each other, the root has %d runs, want %d", runs(&root.Deleted), n/2)
	}
	for start := uint64(1); start < n-1; start += 200 {
		var ranges []logentry.StreamPosRange
		for i := start; i < min(start+200, n-1); i += 2 {
			ranges = append(ranges, logentry.StreamPosRange{Start: logentry.StreamPos(i), End: logentry.StreamPos(i + 1)})
		}
		del(t, s, 1, lsn, ranges...)
		lsn++
	}
	reclaim(t, s, lsn, noView)
	root, _ := s.Root(1)
	if enc := root.Deleted.Encode(); runs(&root.Deleted) != 1 || len(enc) > 8 {
		t.Errorf("after retirement, the root has %d runs in %d bytes, want 1 run in at most 8 bytes", runs(&root.Deleted), len(enc))
	}
	const billion = 1_000_000_000
	big := open(t, vfs.NewMem(), small, map[logentry.StreamID]stream.StreamRoot{1: {End: billion + 1, Deleted: deleted([2]uint64{0, billion + 1})}})
	mustAppend(t, big, 1, billion+1, "a", "b")
	del(t, big, 1, lsn+1, logentry.StreamPosRange{Start: billion + 2, End: billion + 3})
	root, _ = big.Root(1)
	if enc := root.Deleted.Encode(); runs(&root.Deleted) != 2 || len(enc) > 24 {
		t.Errorf("after a billion deletions, the root has %d runs in %d bytes, want 2 runs in at most 24 bytes", runs(&root.Deleted), len(enc))
	}
}
