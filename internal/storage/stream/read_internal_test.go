package stream

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// hookFS returns a vfs.FS on fsys that calls hook in each ReadAt of the
// files that it opens for reading.
func hookFS(fsys vfs.FS, hook func()) vfs.FS {
	return &vfstest.HookFS{Base: fsys, OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			hook()
			return base.ReadAt(p, off)
		}}, nil
	}}
}

// TestReadPositionHoldsNoLockDuringTheRead reads an event, and checks in the
// read of the disk that the lock of the Store is free, so an Append on
// another goroutine does not wait for the read.
func TestReadPositionHoldsNoLockDuringTheRead(t *testing.T) {
	var s *Store
	reads := 0
	fsys := hookFS(vfs.NewMem(), func() {
		reads++
		if !s.mu.TryLock() {
			t.Error("ReadPosition holds the lock of the Store while it reads the disk")
			return
		}
		s.mu.Unlock()
	})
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
