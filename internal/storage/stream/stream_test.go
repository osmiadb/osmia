package stream_test

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// now is an LSN after every LSN of the tests: a read at it reads the
// streams that the Store has now.
const now = logentry.LSN(1 << 62)

// small makes a segment hold two events of two bytes: a segment has a
// header of 32 bytes, and a record of such an event has 18 bytes.
var small = stream.Options{SegmentSize: 80}

// open opens a Store in the directory "streams" on fsys, with the roots of
// the streams. It closes the Store at the end of the test, unless the test
// closed it.
func open(t *testing.T, fsys vfs.FS, opts stream.Options, roots map[logentry.StreamID]stream.StreamRoot) *stream.Store {
	t.Helper()
	s, err := stream.Open(fsys, "streams", roots, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, stream.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

// closeStore closes s, and fails the test on an error. It returns the roots
// of the streams of s before the close, which open takes again.
func closeStore(t *testing.T, s *stream.Store) map[logentry.StreamID]stream.StreamRoot {
	t.Helper()
	roots := rootsOf(s)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return roots
}

// rootsOf returns the root of each stream of s.
func rootsOf(s *stream.Store) map[logentry.StreamID]stream.StreamRoot {
	roots := map[logentry.StreamID]stream.StreamRoot{}
	for _, id := range s.Streams() {
		if root, ok := s.Root(id); ok {
			roots[id] = root
		}
	}
	return roots
}

// ends returns the roots of streams with the ends of ends and no deleted
// position.
func ends(ends map[uint64]uint64) map[logentry.StreamID]stream.StreamRoot {
	roots := map[logentry.StreamID]stream.StreamRoot{}
	for id, end := range ends {
		roots[logentry.StreamID(id)] = stream.StreamRoot{End: logentry.StreamPos(end)}
	}
	return roots
}

func events(evs ...string) [][]byte {
	var out [][]byte
	for _, ev := range evs {
		out = append(out, []byte(ev))
	}
	return out
}

// mustAppend appends the events to the stream id at position.
func mustAppend(t *testing.T, s *stream.Store, id logentry.StreamID, position logentry.StreamPos, evs ...string) {
	t.Helper()
	if err := s.Append(id, position, events(evs...)); err != nil {
		t.Fatalf("Append(%d, %d, %q): %v", id, position, evs, err)
	}
}

// read returns the events of the stream id that are not deleted, and their
// positions.
func read(t *testing.T, s *stream.Store, id uint64) ([]string, []uint64) {
	t.Helper()
	var got []string
	var positions []uint64
	if err := s.Scan(logentry.StreamID(id), func(pos logentry.StreamPos, ev []byte) error {
		got = append(got, string(ev))
		positions = append(positions, uint64(pos))
		return nil
	}); err != nil {
		t.Fatalf("Scan(%d): %v", id, err)
	}
	return got, positions
}

// checkStream fails the test when the stream id does not have the events
// want at the positions from 0, with none deleted. ReadPosition reads each
// of them too.
func checkStream(t *testing.T, s *stream.Store, id uint64, want ...string) {
	t.Helper()
	got, _ := read(t, s, id)
	if !slices.Equal(got, want) {
		t.Errorf("stream %d has the events %q, want %q", id, got, want)
	}
	if got := s.Len(logentry.StreamID(id)); uint64(got) != uint64(len(want)) {
		t.Errorf("Len(%d) = %d, want %d", id, got, len(want))
	}
	for pos, ev := range want {
		if got, err := s.ReadPosition(logentry.StreamID(id), now, logentry.StreamPos(pos)); err != nil || string(got) != ev {
			t.Errorf("ReadPosition(%d, %d) = %q, %v, want %q", id, pos, got, err, ev)
		}
	}
	if _, err := s.ReadPosition(logentry.StreamID(id), now, logentry.StreamPos(len(want))); !errors.Is(err, stream.ErrNotFound) {
		t.Errorf("ReadPosition(%d, %d) at the end returned %v, want %v", id, len(want), err, stream.ErrNotFound)
	}
}

// segments returns the names of the segment files of the stream id.
func segments(t *testing.T, fsys vfs.FS, id uint64) []string {
	t.Helper()
	names, err := fsys.List(streamDir(id))
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return names
}

func streamDir(id uint64) string { return filepath.Join("streams", fmt.Sprintf("%020d", id)) }

// segmentName returns the name of the file of generation 0 of the segment
// whose first position is first.
func segmentName(first uint64) string { return genName(first, 0) }

// genName returns the name of the file of the generation gen of the segment
// whose first position is first.
func genName(first uint64, gen uint32) string { return fmt.Sprintf("%020d-%08x.seg", first, gen) }

// The offsets in a segment file of two events of two bytes: the record of
// the first event, its length, and its event, and the record of the second
// event, which ends the file.
const (
	firstRecord  = 32
	firstLength  = firstRecord + 8
	firstEvent   = firstRecord + 12
	secondRecord = firstRecord + 18
	fileOfTwo    = secondRecord + 18
)

func TestAppendKeepsTheEventsOfEachStreamInOrder(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, small, nil)
	mustAppend(t, s, 1, 0, "e0")
	mustAppend(t, s, 2, 0, "f0", "f1", "f2")
	mustAppend(t, s, 1, 1, "e1", "e2", "e3")
	mustAppend(t, s, 1, 4, strings.Repeat("x", 100))
	mustAppend(t, s, 1, 5, "e5", "")
	mustAppend(t, s, 1, 7)
	want1 := []string{"e0", "e1", "e2", "e3", strings.Repeat("x", 100), "e5", ""}
	check := func(t *testing.T, s *stream.Store) {
		t.Helper()
		if got := s.Streams(); !slices.Equal(got, []logentry.StreamID{1, 2}) {
			t.Errorf("Streams = %v, want [1 2]", got)
		}
		checkStream(t, s, 1, want1...)
		checkStream(t, s, 2, "f0", "f1", "f2")
		checkStream(t, s, 3)
	}
	check(t, s)
	// A segment ends at 80 bytes. The event of 100 bytes has a segment of
	// its own.
	if got, want := segments(t, fsys, 1), []string{segmentName(0), segmentName(2), segmentName(4), segmentName(5)}; !slices.Equal(got, want) {
		t.Errorf("stream 1 has the segments %q, want %q", got, want)
	}
	check(t, open(t, fsys, small, closeStore(t, s)))
}

func TestAppendRefusesAnotherPosition(t *testing.T) {
	s := open(t, vfs.NewMem(), small, nil)
	if err := s.Append(1, 1, events("e1")); err == nil {
		t.Error("Append at position 1 of an empty stream succeeded, want an error")
	}
	mustAppend(t, s, 1, 0, "e0", "e1")
	for _, position := range []uint64{0, 1, 3} {
		if err := s.Append(1, logentry.StreamPos(position), events("x")); err == nil {
			t.Errorf("Append at position %d of a stream with 2 events succeeded, want an error", position)
		}
	}
	// The refused appends did not change the stream or break the store.
	mustAppend(t, s, 1, 2, "e2")
	checkStream(t, s, 1, "e0", "e1", "e2")
}

func TestScanStopsAtTheErrorOfItsFunction(t *testing.T) {
	s := open(t, vfs.NewMem(), small, nil)
	mustAppend(t, s, 1, 0, "e0", "e1", "e2")
	stop := errors.New("stop")
	calls := 0
	err := s.Scan(1, func(logentry.StreamPos, []byte) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Errorf("Scan returned %v after %d calls, want %v after 1 call", err, calls, stop)
	}
}

// TestOpenRefusesFilesThatTheStoreDidNotWrite changes the files of a closed
// Store. Open fails on each change, because the files no longer hold whole
// events of streams whose segments follow one another.
func TestOpenRefusesFilesThatTheStoreDidNotWrite(t *testing.T) {
	seg := func(first uint64) string { return filepath.Join(streamDir(1), segmentName(first)) }
	cases := []struct {
		name   string
		change func(t *testing.T, fsys *vfs.Mem)
	}{
		{"a segment that ends in a part of an event", func(t *testing.T, fsys *vfs.Mem) {
			truncate(t, fsys, seg(2), secondRecord+13)
		}},
		{"a segment that ends in a part of the length of an event", func(t *testing.T, fsys *vfs.Mem) {
			truncate(t, fsys, seg(2), secondRecord+9)
		}},
		{"a segment that ends in its header", func(t *testing.T, fsys *vfs.Mem) {
			truncate(t, fsys, seg(2), 20)
		}},
		{"a changed byte of an event", func(t *testing.T, fsys *vfs.Mem) {
			writeAt(t, fsys, seg(2), []byte("X"), firstEvent)
		}},
		{"a changed byte of a length", func(t *testing.T, fsys *vfs.Mem) {
			writeAt(t, fsys, seg(2), []byte{0}, firstLength+3)
		}},
		{"a changed byte of a position", func(t *testing.T, fsys *vfs.Mem) {
			writeAt(t, fsys, seg(2), []byte{9}, firstRecord+7)
		}},
		{"a changed byte of the header", func(t *testing.T, fsys *vfs.Mem) {
			writeAt(t, fsys, seg(2), []byte{9}, 13)
		}},
		{"a segment file of another generation", func(t *testing.T, fsys *vfs.Mem) {
			if err := fsys.Rename(seg(2), filepath.Join(streamDir(1), genName(2, 1))); err != nil {
				t.Fatalf("Rename: %v", err)
			}
		}},
		{"two files of a segment", func(t *testing.T, fsys *vfs.Mem) {
			create(t, fsys, filepath.Join(streamDir(1), genName(2, 1)))
		}},
		{"a file that a compaction left", func(t *testing.T, fsys *vfs.Mem) {
			create(t, fsys, filepath.Join(streamDir(1), genName(2, 1)+".tmp"))
		}},
		{"a missing segment in the middle", func(t *testing.T, fsys *vfs.Mem) {
			remove(t, fsys, seg(2))
		}},
		{"a missing first segment", func(t *testing.T, fsys *vfs.Mem) {
			remove(t, fsys, seg(0))
		}},
		{"a missing last segment", func(t *testing.T, fsys *vfs.Mem) {
			remove(t, fsys, seg(4))
		}},
		{"a segment that overlaps the one before it", func(t *testing.T, fsys *vfs.Mem) {
			remove(t, fsys, seg(2))
			create(t, fsys, seg(1))
		}},
		{"a stream that the roots do not name", func(t *testing.T, fsys *vfs.Mem) {
			if err := fsys.Mkdir(streamDir(7)); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
		}},
		{"a file that is not a segment", func(t *testing.T, fsys *vfs.Mem) {
			create(t, fsys, filepath.Join(streamDir(1), "notes.txt"))
		}},
		{"a name that is not a stream", func(t *testing.T, fsys *vfs.Mem) {
			create(t, fsys, filepath.Join("streams", "1"))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, "e0", "e1", "e2", "e3", "e4")
			roots := closeStore(t, s)
			c.change(t, fsys)
			s, err := stream.Open(fsys, "streams", roots, small)
			if err == nil {
				closeStore(t, s)
				t.Fatal("Open succeeded, want an error")
			}
			if !errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed) {
				t.Errorf("Open returned %v, want an error with the mark of corrupted data", err)
			}
		})
	}
}

// TestTheMarkOfCorruptedDataNamesTheSegment checks that the first mark of
// diskerr in the error of corrupted data names the file of the segment,
// because the line of a stop holds only the text of that mark.
func TestTheMarkOfCorruptedDataNamesTheSegment(t *testing.T) {
	cases := []struct {
		name string
		off  int64
		run  func(fsys vfs.FS, s *stream.Store) error
	}{{
		name: "a read of a changed event",
		off:  firstEvent,
		run: func(_ vfs.FS, s *stream.Store) error {
			defer func() { _ = s.Close() }()
			_, err := s.ReadPosition(1, now, 0)
			return err
		},
	}, {
		name: "a cut of a segment with a changed header",
		off:  0,
		run: func(fsys vfs.FS, s *stream.Store) error {
			if err := s.Close(); err != nil {
				return err
			}
			return stream.Cut(fsys, "streams", map[logentry.StreamID]stream.StreamRoot{1: {End: 2}}, now)
		},
	}, {
		name: "an open of a segment with a changed header",
		off:  0,
		run: func(fsys vfs.FS, s *stream.Store) error {
			if err := s.Close(); err != nil {
				return err
			}
			opened, err := stream.Open(fsys, "streams", map[logentry.StreamID]stream.StreamRoot{1: {End: 2}}, small)
			if err == nil {
				_ = opened.Close()
			}
			return err
		},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			s, err := stream.Open(fsys, "streams", nil, small)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			mustAppend(t, s, 1, 0, "e0", "e1")
			path := filepath.Join(streamDir(1), segmentName(0))
			b := make([]byte, 1)
			f, err := fsys.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.ReadAt(b, c.off); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			writeAt(t, fsys, path, []byte{b[0] ^ 1}, c.off)
			err = c.run(fsys, s)
			if e, ok := errors.AsType[*diskerr.Error](err); !ok || !errors.Is(e, diskerr.ErrDataCorrupted) || !strings.Contains(e.Error(), segmentName(0)) {
				t.Errorf("the error %q has the first mark %v, want a mark of corrupted data that names %s", err, e, segmentName(0))
			}
		})
	}
}

// TestScanReportsCorruptedData changes a byte of an event after the Store
// wrote it. Scan and ReadPosition fail with the mark of corrupted data, break
// the Store, call OnBroken once, and block further writes and reads.
func TestScanReportsCorruptedData(t *testing.T) {
	t.Run("Scan", func(t *testing.T) {
		fsys := vfs.NewMem()
		var broken []error
		opts := small
		opts.OnBroken = func(err error) { broken = append(broken, err) }
		s, err := stream.Open(fsys, "streams", nil, opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close() }()
		mustAppend(t, s, 1, 0, "e0", "e1")
		writeAt(t, fsys, filepath.Join(streamDir(1), segmentName(0)), []byte("X"), firstEvent)
		var got []string
		err = s.Scan(1, func(_ logentry.StreamPos, ev []byte) error {
			got = append(got, string(ev))
			return nil
		})
		if !errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed) {
			t.Errorf("Scan returned %v, want an error with the mark of corrupted data", err)
		}
		if len(got) != 0 {
			t.Errorf("Scan gave the events %q before the changed one, want none", got)
		}
		if len(broken) != 1 || !errors.Is(broken[0], diskerr.ErrDataCorrupted) {
			t.Errorf("OnBroken = %v, want one call with corrupted data", broken)
		}
		if aerr := s.Append(1, 2, events("e2")); !errors.Is(aerr, diskerr.ErrDataCorrupted) {
			t.Errorf("Append after Scan corruption returned %v, want corrupted data", aerr)
		}
		if len(broken) != 1 {
			t.Errorf("OnBroken ran %d times, want 1", len(broken))
		}
	})

	t.Run("ReadPosition", func(t *testing.T) {
		fsys := vfs.NewMem()
		var broken []error
		opts := small
		opts.OnBroken = func(err error) { broken = append(broken, err) }
		s, err := stream.Open(fsys, "streams", nil, opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close() }()
		mustAppend(t, s, 1, 0, "e0", "e1")
		writeAt(t, fsys, filepath.Join(streamDir(1), segmentName(0)), []byte("X"), firstEvent)

		// Reading an uncorrupted record does not fail on an earlier record.
		if got, err := s.ReadPosition(1, now, 1); err != nil || string(got) != "e1" {
			t.Fatalf("ReadPosition of the event after the changed one = %q, %v, want e1", got, err)
		}
		if len(broken) != 0 {
			t.Fatalf("OnBroken ran %d times before reading corrupted record", len(broken))
		}

		// Reading the corrupted record breaks the store and fires OnBroken once.
		if _, err := s.ReadPosition(1, now, 0); !errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed) {
			t.Errorf("ReadPosition returned %v, want an error with the mark of corrupted data", err)
		}
		if len(broken) != 1 || !errors.Is(broken[0], diskerr.ErrDataCorrupted) {
			t.Fatalf("OnBroken = %v, want one call with corrupted data", broken)
		}

		// Subsequent reads, writes, syncs, and compactions are blocked.
		if _, err := s.ReadPosition(1, now, 1); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("ReadPosition after break returned %v, want corrupted data", err)
		}
		if err := s.Append(1, 2, events("e2")); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("Append after break returned %v, want corrupted data", err)
		}
		if err := s.Sync(); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("Sync after break returned %v, want corrupted data", err)
		}
		if err := s.Reclaim(now, now); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("Reclaim after break returned %v, want corrupted data", err)
		}
		if len(broken) != 1 {
			t.Errorf("OnBroken ran %d times, want 1", len(broken))
		}
	})
}

func truncate(t *testing.T, fsys vfs.FS, name string, size int64) {
	t.Helper()
	f, err := fsys.OpenReadWrite(name)
	if err != nil {
		t.Fatalf("OpenReadWrite: %v", err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func writeAt(t *testing.T, fsys vfs.FS, name string, data []byte, off int64) {
	t.Helper()
	f, err := fsys.OpenReadWrite(name)
	if err != nil {
		t.Fatalf("OpenReadWrite: %v", err)
	}
	if _, err := f.WriteAt(data, off); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func remove(t *testing.T, fsys vfs.FS, name string) {
	t.Helper()
	if err := fsys.Remove(name); err != nil {
		t.Fatalf("Remove: %v", err)
	}
}

func create(t *testing.T, fsys vfs.FS, name string) {
	t.Helper()
	f, err := fsys.Create(name)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestStoreFailsAfterClose(t *testing.T) {
	s, err := stream.Open(vfs.NewMem(), "streams", nil, small)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mustAppend(t, s, 1, 0, "e0")
	closeStore(t, s)
	_, readErr := s.ReadPosition(1, now, 0)
	calls := map[string]error{
		"Append":       s.Append(1, 1, events("e1")),
		"Scan":         s.Scan(1, func(logentry.StreamPos, []byte) error { return nil }),
		"ReadPosition": readErr,
		"Delete":       s.Delete(1, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 1}}),
		"Reclaim":      s.Reclaim(2, 3),
		"Sync":         s.Sync(),
		"Close":        s.Close(),
	}
	for name, err := range calls {
		if !errors.Is(err, stream.ErrClosed) {
			t.Errorf("%s after Close returned %v, want %v", name, err, stream.ErrClosed)
		}
	}
}

// TestCutGoesBackToTheEnds writes after the ends that Cut keeps: more
// events, a part of a record, new segments, and a new stream. Cut goes back
// to the ends, and the store opens with the events up to them.
func TestCutGoesBackToTheEnds(t *testing.T) {
	cases := []struct {
		name     string
		end      uint64
		segments []string
	}{
		{"in a segment", 3, []string{segmentName(0), segmentName(2)}},
		{"at the end of a segment", 4, []string{segmentName(0), segmentName(2)}},
		{"at the end of the stream", 6, []string{segmentName(0), segmentName(2), segmentName(4)}},
	}
	all := []string{"e0", "e1", "e2", "e3", "e4", "e5"}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, all...)
			mustAppend(t, s, 2, 0, "f0", "f1")
			mustAppend(t, s, 3, 0, "g0")
			closeStore(t, s)
			// A part of a record after the last whole event of stream 2.
			writeAt(t, fsys, filepath.Join(streamDir(2), segmentName(0)), []byte{0, 0, 0}, fileOfTwo)

			roots := ends(map[uint64]uint64{1: c.end, 2: 1, 4: 0})
			if err := stream.Cut(fsys, "streams", roots, 0); err != nil {
				t.Fatalf("Cut: %v", err)
			}
			again := open(t, fsys, small, roots)
			checkStream(t, again, 1, all[:c.end]...)
			checkStream(t, again, 2, "f0")
			checkStream(t, again, 3)
			if got := again.Streams(); !slices.Equal(got, []logentry.StreamID{1, 2}) {
				t.Errorf("after Cut, Streams = %v, want [1 2]", got)
			}
			if got := segments(t, fsys, 1); !slices.Equal(got, c.segments) {
				t.Errorf("after Cut, stream 1 has the files %q, want %q", got, c.segments)
			}
			if _, err := fsys.Stat(streamDir(3)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("after Cut, the directory of stream 3 has Stat error %v, want %v", err, fs.ErrNotExist)
			}
			// The streams get new events at their ends.
			mustAppend(t, again, 1, logentry.StreamPos(c.end), "new")
			checkStream(t, again, 1, append(slices.Clone(all[:c.end]), "new")...)
			mustAppend(t, again, 2, 1, "f1")
			checkStream(t, again, 2, "f0", "f1")
		})
	}
}

func TestCutOfNoEndsRemovesEveryStream(t *testing.T) {
	t.Run("a store", func(t *testing.T) {
		fsys := vfs.NewMem()
		s := open(t, fsys, small, nil)
		mustAppend(t, s, 1, 0, "e0", "e1", "e2")
		closeStore(t, s)
		if err := stream.Cut(fsys, "streams", nil, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		if got := open(t, fsys, small, nil).Streams(); len(got) != 0 {
			t.Errorf("after Cut, the store has the streams %v, want none", got)
		}
	})
	t.Run("no directory", func(t *testing.T) {
		if err := stream.Cut(vfs.NewMem(), "streams", nil, 0); err != nil {
			t.Fatalf("Cut: %v", err)
		}
	})
}

// TestCutRefusesStreamsThatLostData cuts back to ends that the disk does not
// hold. The disk lost data that a sync made durable, so Cut fails with
// ErrMissingData, and reports corrupted data.
func TestCutRefusesStreamsThatLostData(t *testing.T) {
	seg := filepath.Join(streamDir(1), segmentName(2))
	cases := []struct {
		name   string
		change func(t *testing.T, fsys *vfs.Mem)
	}{
		{"a shorter segment", func(t *testing.T, fsys *vfs.Mem) { truncate(t, fsys, seg, firstRecord) }},
		{"a missing segment", func(t *testing.T, fsys *vfs.Mem) { remove(t, fsys, seg) }},
		{"a missing first segment", func(t *testing.T, fsys *vfs.Mem) {
			remove(t, fsys, filepath.Join(streamDir(1), segmentName(0)))
			remove(t, fsys, seg)
		}},
		{"a missing stream", func(t *testing.T, fsys *vfs.Mem) {
			if err := vfs.RemoveAll(fsys, streamDir(1)); err != nil {
				t.Fatalf("RemoveAll: %v", err)
			}
		}},
		{"no directory", func(t *testing.T, fsys *vfs.Mem) {
			if err := vfs.RemoveAll(fsys, "streams"); err != nil {
				t.Fatalf("RemoveAll: %v", err)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fsys := vfs.NewMem()
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, "e0", "e1", "e2")
			closeStore(t, s)
			c.change(t, fsys)
			if err := stream.Cut(fsys, "streams", ends(map[uint64]uint64{1: 3}), 0); !errors.Is(err, stream.ErrMissingData) || !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Cut returned %v, want an error with %v and %v", err, stream.ErrMissingData, diskerr.ErrDataCorrupted)
			}
		})
	}
}

// TestCutKeepsAFileThatDoesNotHoldItsRootAsItIs changes each bit of a
// segment file, one at a time, and cuts the file inside each of its header
// and records. Cut reads the records of the positions before the end, and of
// a compaction also the first record at the end or after it. A changed
// position or length there must not make Cut take a record for a part that
// a crash left after the end: Cut reports corrupted data that names the
// file, and does not change the file, so that the bit can be changed back. A
// changed bit after the records that Cut reads is in what the root does not
// name, and Cut removes those records.
func TestCutKeepsAFileThatDoesNotHoldItsRootAsItIs(t *testing.T) {
	type store struct {
		fsys  *vfs.Mem
		roots map[logentry.StreamID]stream.StreamRoot
		lsn   logentry.LSN
		path  string
	}
	cases := []struct {
		name  string
		build func(t *testing.T) store
		// read is the size of the header and the records that Cut reads,
		// and kept the size of those that it keeps. The events have two
		// bytes, so the records have 18.
		read, kept int64
	}{
		{"generation 0", func(t *testing.T) store {
			fsys := vfs.NewMem()
			s := open(t, fsys, small, nil)
			mustAppend(t, s, 1, 0, "e0", "e1")
			closeStore(t, s)
			return store{fsys, ends(map[uint64]uint64{1: 1}), 0, filepath.Join(streamDir(1), segmentName(0))}
		}, secondRecord, secondRecord},
		{"a compaction", func(t *testing.T) store {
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
			closeStore(t, s)
			// The compaction holds the positions 6 to 9, and the root ends
			// at 7.
			return store{fsys, roots, 4, filepath.Join(streamDir(1), genName(0, 1))}
		}, firstRecord + 2*18, firstRecord + 18},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			built := c.build(t)
			orig, err := vfs.ReadFile(built.fsys, built.path)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			// cut writes data in place of the file, cuts the store, and
			// returns the error of Cut and the file after it.
			cut := func(t *testing.T, data []byte) ([]byte, error) {
				t.Helper()
				st := c.build(t)
				if err := st.fsys.Remove(st.path); err != nil {
					t.Fatalf("Remove: %v", err)
				}
				f, err := st.fsys.Create(st.path)
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				if _, err := f.Write(data); err != nil {
					t.Fatalf("Write: %v", err)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				cerr := stream.Cut(st.fsys, "streams", st.roots, st.lsn)
				after, err := vfs.ReadFile(st.fsys, st.path)
				if err != nil {
					t.Fatalf("after Cut, ReadFile: %v", err)
				}
				return after, cerr
			}
			refused := func(t *testing.T, what string, data []byte) {
				t.Helper()
				after, err := cut(t, data)
				if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(fmt.Sprint(err), filepath.Base(built.path)) {
					t.Fatalf("with %s, Cut returned %v, want corrupted data that names the file", what, err)
				}
				if !slices.Equal(after, data) {
					t.Fatalf("with %s, Cut changed the file from %x to %x", what, data, after)
				}
			}
			for off := range int64(len(orig)) {
				for bit := range 8 {
					data := slices.Clone(orig)
					data[off] ^= 1 << bit
					what := fmt.Sprintf("bit %d of byte %d changed", bit, off)
					if off < c.read {
						refused(t, what, data)
						continue
					}
					if after, err := cut(t, data); err != nil || !slices.Equal(after, orig[:c.kept]) {
						t.Fatalf("with %s, Cut returned %v and left %x, want no error and %x", what, err, after, orig[:c.kept])
					}
				}
			}
			// A file that ends between two records lost whole records:
			// TestCutRefusesStreamsThatLostData.
			for size := range c.read {
				if size < firstRecord || (size-firstRecord)%18 != 0 {
					refused(t, fmt.Sprintf("the file cut to %d bytes", size), orig[:size])
				}
			}
		})
	}
}

// TestCutRefusesAChangedEventBeforeTheEnd changes a byte of an event before
// the end. Cut reports corrupted data.
func TestCutRefusesAChangedEventBeforeTheEnd(t *testing.T) {
	fsys := vfs.NewMem()
	s := open(t, fsys, small, nil)
	mustAppend(t, s, 1, 0, "e0", "e1")
	closeStore(t, s)
	writeAt(t, fsys, filepath.Join(streamDir(1), segmentName(0)), []byte{'x'}, firstEvent)
	if err := stream.Cut(fsys, "streams", ends(map[uint64]uint64{1: 2}), 0); !errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, stream.ErrMissingData) {
		t.Fatalf("Cut returned %v, want an error with %v and without %v", err, diskerr.ErrDataCorrupted, stream.ErrMissingData)
	}
}

// closeFailFS is a vfs.FS whose files that Open opened fail to close while
// fail is true.
type closeFailFS struct {
	vfstest.HookFS
	fail bool
}

func newCloseFailFS() *closeFailFS {
	c := &closeFailFS{}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
			err := base.Close()
			if c.fail {
				return fmt.Errorf("the test fails the close: %w", syscall.EIO)
			}
			return err
		}}, nil
	}}
	return c
}

// TestAFailedCloseForAnotherStoreBreaksTheStore puts two Stores on a pool of
// one open file. A read of the second Store closes the file of the first,
// and that close fails. The read of the second Store succeeds, and the next
// method of the first Store fails with the mark of corrupted data, breaks
// it, and calls OnBroken once.
func TestAFailedCloseForAnotherStoreBreaksTheStore(t *testing.T) {
	pool := filepool.New(1)
	failing := newCloseFailFS()
	var broken []error
	optsA := small
	optsA.Files = pool
	optsA.OnBroken = func(err error) { broken = append(broken, err) }
	a := open(t, failing, optsA, nil)
	optsB := small
	optsB.Files = pool
	b := open(t, vfs.NewMem(), optsB, nil)
	mustAppend(t, a, 1, 0, "a0")
	mustAppend(t, b, 1, 0, "b0")
	if _, err := a.ReadPosition(1, now, 0); err != nil {
		t.Fatal(err)
	}
	failing.fail = true
	if got, err := b.ReadPosition(1, now, 0); err != nil || string(got) != "b0" {
		t.Fatalf("ReadPosition of the second Store = %q, %v, want b0", got, err)
	}
	failing.fail = false
	if len(broken) != 0 {
		t.Fatalf("OnBroken ran with %v before a method of the first Store", broken)
	}
	if err := a.Append(1, 1, events("a1")); !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, syscall.EIO) {
		t.Fatalf("Append after the failed close = %v, want the error of the close with the mark of corrupted data", err)
	}
	if len(broken) != 1 || !errors.Is(broken[0], syscall.EIO) {
		t.Fatalf("OnBroken = %v, want one call with the error of the close", broken)
	}
	if err := a.Close(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Close of the broken Store = %v, want the error that broke it", err)
	}
}

func TestAPanicInsideGateRunDoesNotDeadlockFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		panicOnce := false
		failMkdir := false
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnMkdir: func(base vfs.FS, name string) error {
				if panicOnce {
					panicOnce = false
					panic("mkdir panic")
				}
				if failMkdir {
					return syscall.EIO
				}
				return base.Mkdir(name)
			},
		}
		var calls int
		opts := small
		opts.OnBroken = func(error) { calls++ }
		s, err := stream.Open(fsys, "streams", nil, opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close() }()

		panicOnce = true
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = s.Append(1, 0, events("e0"))
		}()
		if panicked != "mkdir panic" {
			t.Fatalf("panic = %v, want %q", panicked, "mkdir panic")
		}

		failMkdir = true
		if err := s.Append(2, 0, events("e0")); !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, syscall.EIO) {
			t.Fatalf("Append after panic = %v, want ErrWriteFailed with EIO", err)
		}
		if calls != 1 {
			t.Fatalf("OnBroken called %d times, want 1", calls)
		}
	})
}
