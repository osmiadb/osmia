package statemachine

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// failCloseFile is a vfs.File whose Close fails.
type failCloseFile struct{ vfs.File }

func (failCloseFile) Close() error { return fmt.Errorf("the test fails the close: %w", syscall.EIO) }

// TestTheEndOfASnapshotClosesItsFiles ends a snapshot that keeps a file
// open whose close fails. The end returns the error of the close, forgets
// the file, and makes the reads fail.
func TestTheEndOfASnapshotClosesItsFiles(t *testing.T) {
	s := &Snapshot{open: map[string]vfs.File{"kv/a.data": failCloseFile{}}}
	if err := s.end(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("end = %v, want the error of the close", err)
	}
	if len(s.open) != 0 {
		t.Fatalf("after the end, the snapshot keeps %d files", len(s.open))
	}
	if err := s.usable(); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("usable after the end = %v, want ErrSnapshotClosed", err)
	}
}

// failReadFS is a vfs.FS on vfs.Mem whose files that Open opened fail each
// read while fail is true, and that counts its opens.
type failReadFS struct {
	*vfs.Mem
	fail  bool
	opens int
}

func (f *failReadFS) Open(name string) (vfs.File, error) {
	file, err := f.Mem.Open(name)
	if err != nil {
		return nil, err
	}
	f.opens++
	return &failReadFile{File: file, fs: f}, nil
}

type failReadFile struct {
	vfs.File
	fs *failReadFS
}

func (f *failReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.fs.fail {
		return 0, fmt.Errorf("the test fails the read: %w", syscall.EIO)
	}
	return f.File.ReadAt(p, off)
}

// TestAFailedReadOfASnapshotOpensTheFileAgain fails a read of a file of a
// snapshot. The read returns the error, and the next read opens the file
// again and reads it.
func TestAFailedReadOfASnapshotOpensTheFileAgain(t *testing.T) {
	fsys := &failReadFS{Mem: vfs.NewMem()}
	w, err := fsys.Create("a.data")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("bytes")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	s := &Snapshot{fsys: fsys, sources: map[string]snapshotSource{"kv/a.data": {path: "a.data", size: 5}}}
	r, err := s.Open("kv/a.data")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	fsys.fail = true
	if _, err := r.ReadAt(buf, 0); !errors.Is(err, syscall.EIO) {
		t.Fatalf("a failed read = %v, want its error", err)
	}
	fsys.fail = false
	if n, err := r.ReadAt(buf, 0); err != nil || string(buf[:n]) != "bytes" {
		t.Fatalf("the read after the failed one = %q, %v", buf[:n], err)
	}
	if fsys.opens != 2 {
		t.Fatalf("the reads opened the file %d times, want 2", fsys.opens)
	}
	if err := s.closeFiles(); err != nil {
		t.Fatal(err)
	}
}
