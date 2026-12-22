package stream

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// ioHookFS returns a vfs.FS on fsys that calls hook with the path of each
// Open and Create, of each ReadAt of the files that it opens for reading, of
// each WriteAt and Sync of the files that it creates, and with the old path
// of each Rename.
func ioHookFS(fsys vfs.FS, hook func(op, path string)) vfs.FS {
	return &vfstest.HookFS{
		Base: fsys,
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			hook("open", name)
			f, err := base.Open(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				hook("read", name)
				return base.ReadAt(p, off)
			}}, nil
		},
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			hook("create", name)
			f, err := base.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
					hook("write", name)
					return base.WriteAt(p, off)
				},
				OnSync: func(base vfs.File) error {
					hook("sync", name)
					return base.Sync()
				},
			}, nil
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			hook("rename", oldname)
			return base.Rename(oldname, newname)
		},
	}
}

// compactable returns a Store on fsys with a stream whose first segment of
// ten events of two bytes is compactable at LSN 4 and synced.
func compactable(t *testing.T, fsys vfs.FS) *Store {
	t.Helper()
	s, err := Open(fsys, "streams", nil, Options{SegmentSize: 32 + 10*18})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var evs [][]byte
	for i := range 12 {
		evs = append(evs, fmt.Appendf(nil, "%02d", i))
	}
	if err := s.Append(1, 0, evs); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	return s
}

// TestACompactionHoldsNoLockDuringItsReadsAndWrites compacts a segment, and
// checks in each read, write, and sync of the records of the compaction that
// the lock of the Store is free, so the Appends and the reads go on, and in
// each open, create, and rename that the lock is held, so the directory of
// the stream does not move.
func TestACompactionHoldsNoLockDuringItsReadsAndWrites(t *testing.T) {
	var s *Store
	checking := false
	seen := map[string]bool{}
	fsys := ioHookFS(vfs.NewMem(), func(op, path string) {
		if !checking {
			return
		}
		seen[op] = true
		free := s.mu.TryLock()
		if free {
			s.mu.Unlock()
		}
		switch op {
		case "read", "write", "sync":
			if !free {
				t.Errorf("the compaction holds the lock of the Store in a %s of %s", op, path)
			}
		default:
			if free {
				t.Errorf("the compaction does not hold the lock of the Store in a %s of %s", op, path)
			}
		}
	})
	s = compactable(t, fsys)
	checking = true
	if err := s.Reclaim(4, 5); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	checking = false
	for _, op := range []string{"open", "create", "read", "write", "sync", "rename"} {
		if !seen[op] {
			t.Errorf("the compaction made no %s", op)
		}
	}
	if s.streams[1].segments[0].file.gen != 1 {
		t.Error("Reclaim did not compact the segment")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestAReadOfAFileThatReclaimRemovesReadsItsBytes starts a read of an event
// in the file of generation 0, and, in the read of the disk, compacts the
// segment and removes that file. The read, which opened the file before,
// reads the event.
func TestAReadOfAFileThatReclaimRemovesReadsItsBytes(t *testing.T) {
	var s *Store
	reclaimed := false
	fsys := ioHookFS(vfs.NewMem(), func(op, path string) {
		if reclaimed || op != "read" || !strings.HasSuffix(path, segmentName(0, 0)) {
			return
		}
		reclaimed = true
		for range 2 {
			if err := s.Reclaim(4, 1<<62); err != nil {
				t.Errorf("Reclaim: %v", err)
			}
		}
		if _, err := s.fs.Stat(path); err == nil {
			t.Errorf("Reclaim did not remove %s", path)
		}
	})
	s = compactable(t, fsys)
	if got, err := s.ReadPosition(1, 1<<62, 8); err != nil || string(got) != "08" {
		t.Errorf("ReadPosition = %q, %v, want 08", got, err)
	}
	if !reclaimed {
		t.Error("the read did not reach the hook")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestADropAndAnAppendDuringACompactionKeepTheNewStream drops a stream and
// appends to its ID again in the first operation of a compaction of the
// stream that runs without the lock of the Store, so that the dropped stream
// moves aside and a new stream gets the name of its directory. The
// compaction writes nothing under the name of the new stream, and after a
// Sync, a Cut to the root of the new stream, and an Open, the new stream has
// all its events.
func TestADropAndAnAppendDuringACompactionKeepTheNewStream(t *testing.T) {
	var s *Store
	reclaiming, done := false, false
	mem := vfs.NewMem()
	var appended []string
	fsys := ioHookFS(mem, func(op, path string) {
		if !reclaiming || done || !strings.Contains(path, "00000000000000000001") {
			return
		}
		if !s.mu.TryLock() {
			return
		}
		s.mu.Unlock()
		done = true
		if err := s.Delete(1, 5, true, false, nil); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		var evs [][]byte
		for i := range 12 {
			ev := fmt.Sprintf("n%d", i%10)
			evs, appended = append(evs, []byte(ev)), append(appended, ev)
		}
		if err := s.Append(1, 0, evs); err != nil {
			t.Fatalf("Append: %v", err)
		}
	})
	s = compactable(t, fsys)
	reclaiming = true
	if err := s.Reclaim(4, 5); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	reclaiming = false
	if !done {
		t.Fatal("the compaction made no operation without the lock")
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	root, _ := s.Root(1)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	roots := map[logentry.StreamID]StreamRoot{1: root}
	if err := Cut(mem, "streams", roots, 10); err != nil {
		t.Fatalf("Cut to a root of the new stream: %v", err)
	}
	again, err := Open(mem, "streams", roots, Options{SegmentSize: 32 + 10*18})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var got []string
	if err := again.Scan(1, func(_ logentry.StreamPos, ev []byte) error {
		got = append(got, string(ev))
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if !slices.Equal(got, appended) {
		t.Errorf("after the restart, the new stream has %q, want %q", got, appended)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
