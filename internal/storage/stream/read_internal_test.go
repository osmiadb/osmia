package stream

import (
	"bytes"
	"slices"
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
		if !s.locks.mu.TryLock() {
			t.Error("ReadPosition holds the lock of the Store while it reads the disk")
			return
		}
		s.locks.mu.Unlock()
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

func TestRecordEventClampsSliceBeforeChecksum(t *testing.T) {
	buf := appendSegmentHeader(nil, segmentHeader{})
	buf = appendRecord(buf, 0, []byte("alpha"))
	buf = appendRecord(buf, 1, []byte("beta"))
	mem := vfs.NewMem()
	w, err := mem.Create("0.seg")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(buf); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rf, err := mem.Open("0.seg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rf.Close() })
	rr := newRecordReader(rf, "0.seg", int64(len(buf)))
	rec, ok, err := rr.next()
	if err != nil || !ok {
		t.Fatalf("rr.next() = (%v, %v), want (true, nil)", ok, err)
	}
	wantCRC := slices.Clone(rec.raw[len(rec.raw)-4:])
	ev := rec.event()
	if cap(ev) != len(ev) {
		t.Fatalf("cap(rec.event()) = %d, len = %d, want equal", cap(ev), len(ev))
	}
	_ = append(ev, []byte("ZZZZ")...)
	if gotCRC := rec.raw[len(rec.raw)-4:]; !bytes.Equal(gotCRC, wantCRC) {
		t.Fatalf("record CRC trailer after append = %x, want %x", gotCRC, wantCRC)
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = rec.event() }); allocs != 0 {
		t.Fatalf("rec.event() allocated %.2f times per run, want 0", allocs)
	}
}
