package statemachine

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// hookFS is a vfs.FS on vfs.Mem that counts its opens. The files that Open
// opened call read, when it is not nil, before each ReadAt, which fails
// with the error of read, and fail each close while failClose is true.
type hookFS struct {
	vfstest.HookFS
	read      func(off int64) error
	failClose bool
	opens     int
}

func newHookFS() *hookFS {
	f := &hookFS{}
	f.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		file, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		f.opens++
		return &vfstest.HookFile{
			Base: file,
			OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				if f.read != nil {
					if err := f.read(off); err != nil {
						return 0, err
					}
				}
				return base.ReadAt(p, off)
			},
			OnClose: func(base vfs.File) error {
				err := base.Close()
				if err == nil && f.failClose {
					err = fmt.Errorf("the test fails the close: %w", syscall.EIO)
				}
				return err
			},
		}, nil
	}}
	return f
}

// snapshotOfFile returns a Snapshot of one file kv/a.data, whose bytes are
// "bytes", on fsys, which reads its files in a pool of limit open files.
func snapshotOfFile(t *testing.T, fsys *hookFS, limit int) *Snapshot {
	t.Helper()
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
	s := &Snapshot{fsys: fsys, sources: map[string]snapshotSource{"kv/a.data": {path: "a.data", size: 5}}, state: snapshotOpen{}}
	s.attach(filepool.New(limit))
	return s
}

// TestTheEndOfASnapshotClosesItsFiles ends a snapshot that keeps a file
// open whose close fails. The end returns the error of the close, closes
// the file, and makes the reads fail.
func TestTheEndOfASnapshotClosesItsFiles(t *testing.T) {
	fsys := newHookFS()
	s := snapshotOfFile(t, fsys, 4)
	r, err := s.Open("kv/a.data")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadAt(make([]byte, 5), 0); err != nil {
		t.Fatal(err)
	}
	fsys.failClose = true
	if err := s.end(ErrSnapshotClosed); !errors.Is(err, syscall.EIO) {
		t.Fatalf("end = %v, want the error of the close", err)
	}
	if n := s.disk.Count(); n != 0 {
		t.Fatalf("after the end, the snapshot keeps %d files open", n)
	}
	if err := s.usable(); !errors.Is(err, ErrSnapshotClosed) {
		t.Fatalf("usable after the end = %v, want ErrSnapshotClosed", err)
	}
}

// TestAFailedReadOfASnapshotOpensTheFileAgain fails a read of a file of a
// snapshot. The read returns the error, and the next read opens the file
// again and reads it.
func TestAFailedReadOfASnapshotOpensTheFileAgain(t *testing.T) {
	fsys := newHookFS()
	s := snapshotOfFile(t, fsys, 4)
	r, err := s.Open("kv/a.data")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	fsys.read = func(int64) error { return fmt.Errorf("the test fails the read: %w", syscall.EIO) }
	if _, err := r.ReadAt(buf, 0); !errors.Is(err, syscall.EIO) {
		t.Fatalf("a failed read = %v, want its error", err)
	}
	fsys.read = nil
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

// TestAFailedReadOfASnapshotDoesNotCloseTheFileOfAnotherRead fails a read
// of a file of a snapshot while another read of the same file waits in the
// middle of its ReadAt. The failed read returns its error, and the other
// read then reads the file, which is not closed under it.
func TestAFailedReadOfASnapshotDoesNotCloseTheFileOfAnotherRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newHookFS()
		s := snapshotOfFile(t, fsys, 4)
		r, err := s.Open("kv/a.data")
		if err != nil {
			t.Fatal(err)
		}
		entered, proceed := make(chan struct{}), make(chan struct{})
		fsys.read = func(off int64) error {
			if off == 0 {
				// The read that waits.
				close(entered)
				<-proceed
				return nil
			}
			return fmt.Errorf("the test fails the read: %w", syscall.EIO)
		}
		type result struct {
			got string
			err error
		}
		done := make(chan result)
		go func() {
			buf := make([]byte, 5)
			n, err := r.ReadAt(buf, 0)
			done <- result{string(buf[:n]), err}
		}()
		<-entered
		if _, err := r.ReadAt(make([]byte, 4), 1); !errors.Is(err, syscall.EIO) {
			t.Errorf("the failed read = %v, want its error", err)
		}
		close(proceed)
		if res := <-done; res.err != nil || res.got != "bytes" {
			t.Errorf("the read during the failed one = %q, %v, want bytes", res.got, res.err)
			if errors.Is(res.err, fs.ErrClosed) {
				t.Errorf("the failed read closed the file of the other read")
			}
		}
		fsys.read = nil
		if err := s.closeFiles(); err != nil {
			t.Fatal(err)
		}
	})
}
