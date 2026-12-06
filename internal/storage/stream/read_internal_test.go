package stream

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// hookFS calls hook in each ReadAt of the files that it opens for reading.
type hookFS struct {
	vfs.FS
	hook func()
}

func (h hookFS) Open(name string) (vfs.File, error) {
	f, err := h.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return hookFile{File: f, hook: h.hook}, nil
}

type hookFile struct {
	vfs.File
	hook func()
}

func (f hookFile) ReadAt(p []byte, off int64) (int, error) {
	f.hook()
	return f.File.ReadAt(p, off)
}

// TestReadPositionHoldsNoLockDuringTheRead reads an event, and checks in the
// read of the disk that the lock of the Store is free, so an Append on
// another goroutine does not wait for the read.
func TestReadPositionHoldsNoLockDuringTheRead(t *testing.T) {
	var s *Store
	reads := 0
	fsys := hookFS{FS: vfs.NewMem(), hook: func() {
		reads++
		if !s.mu.TryLock() {
			t.Error("ReadPosition holds the lock of the Store while it reads the disk")
			return
		}
		s.mu.Unlock()
	}}
	var err error
	if s, err = Open(fsys, "streams", nil, Options{SegmentSize: 40}); err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Append(1, 0, [][]byte{[]byte("e0"), []byte("e1")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	reads = 0
	if got, err := s.ReadPosition(1, 1<<62, 1); err != nil || string(got) != "e1" {
		t.Errorf("ReadPosition = %q, %v, want e1", got, err)
	}
	if reads == 0 {
		t.Error("ReadPosition did not read the disk")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
