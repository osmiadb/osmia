package stream

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// ioHookFS calls hook with the path of each ReadAt of the files that it
// opens for reading, and of each WriteAt and Sync of the files that it
// creates, and with the paths of each Rename.
type ioHookFS struct {
	vfs.FS
	hook func(op, path string)
}

func (h ioHookFS) Open(name string) (vfs.File, error) {
	f, err := h.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return ioHookFile{File: f, path: name, hook: h.hook}, nil
}

func (h ioHookFS) Create(name string) (vfs.File, error) {
	f, err := h.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return ioHookFile{File: f, path: name, hook: h.hook}, nil
}

func (h ioHookFS) Rename(oldname, newname string) error {
	h.hook("rename", oldname)
	return h.FS.Rename(oldname, newname)
}

type ioHookFile struct {
	vfs.File
	path string
	hook func(op, path string)
}

func (f ioHookFile) ReadAt(p []byte, off int64) (int, error) {
	f.hook("read", f.path)
	return f.File.ReadAt(p, off)
}

func (f ioHookFile) WriteAt(p []byte, off int64) (int, error) {
	f.hook("write", f.path)
	return f.File.WriteAt(p, off)
}

func (f ioHookFile) Sync() error {
	f.hook("sync", f.path)
	return f.File.Sync()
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
	if err := s.Delete(1, 4, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	return s
}

// TestACompactionHoldsNoLockDuringItsReadsAndWrites compacts a segment, and
// checks in each read, write, sync, and rename of the compaction that the
// lock of the Store is free, so the Appends and the reads go on.
func TestACompactionHoldsNoLockDuringItsReadsAndWrites(t *testing.T) {
	var s *Store
	checking := false
	seen := map[string]bool{}
	fsys := ioHookFS{FS: vfs.NewMem(), hook: func(op, path string) {
		if !checking {
			return
		}
		seen[op] = true
		if !s.mu.TryLock() {
			t.Errorf("the compaction holds the lock of the Store in a %s of %s", op, path)
			return
		}
		s.mu.Unlock()
	}}
	s = compactable(t, fsys)
	checking = true
	if err := s.Reclaim(4, 5); err != nil {
		t.Fatalf("Reclaim: %v", err)
	}
	checking = false
	for _, op := range []string{"read", "write", "sync", "rename"} {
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
	fsys := ioHookFS{FS: vfs.NewMem(), hook: func(op, path string) {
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
	}}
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
