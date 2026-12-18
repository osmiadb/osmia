package disk

import (
	"errors"
	"io"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// lockFS is a vfs.FS that fails a lock or the release of a lock on demand,
// and counts the locks that reach it.
type lockFS struct {
	vfstest.HookFS
	failLock, failRelease bool
	locks                 int
}

func newLockFS(fsys vfs.FS) *lockFS {
	f := &lockFS{}
	f.HookFS = vfstest.HookFS{Base: fsys, OnLock: func(base vfs.FS, name string) (io.Closer, error) {
		f.locks++
		if f.failLock {
			return nil, errDisk
		}
		c, err := base.Lock(name)
		if err != nil {
			return nil, err
		}
		return &failingRelease{Closer: c, fs: f}, nil
	}}
	return f
}

// failingRelease releases the lock, and then fails when its FS says so.
type failingRelease struct {
	io.Closer
	fs *lockFS
}

func (r *failingRelease) Close() error {
	err := r.Closer.Close()
	if r.fs.failRelease {
		return errDisk
	}
	return err
}

// lockAgain reports whether a new FS on fsys can take the lock of name, and
// releases it.
func lockAgain(t *testing.T, fsys vfs.FS, name string) bool {
	t.Helper()
	l, err := New(fsys, nil).Lock(name)
	if err != nil {
		return false
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return true
}

func TestALockKeepsOutASecondLockUntilClose(t *testing.T) {
	mem := vfs.NewMem()
	b := &broken{}
	d := New(mem, b.on)
	l, err := d.Lock("lock")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := d.Stat("lock"); err != nil || info.IsDir() {
		t.Fatalf("Stat of the file of the lock = %v, %v, want a file", info, err)
	}
	if lockAgain(t, mem, "lock") {
		t.Fatal("a second FS took the lock that the first holds")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if !lockAgain(t, mem, "lock") {
		t.Fatal("a second FS could not take the lock after Close")
	}
	if d.Err() != nil || len(b.errs) != 0 {
		t.Fatalf("the FS broke: %v", d.Err())
	}
}

func TestALockThatAnotherLockHoldsBreaksTheFS(t *testing.T) {
	mem := vfs.NewMem()
	held, err := New(mem, nil).Lock("lock")
	if err != nil {
		t.Fatal(err)
	}
	b := &broken{}
	d := New(mem, b.on)
	if _, err := d.Lock("lock"); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("the lock of a held file returned %v, want the mark of a failed write", err)
	}
	if len(b.errs) != 1 || !errors.Is(d.Err(), diskerr.ErrWriteFailed) {
		t.Errorf("the FS broke %d times with %v, want once", len(b.errs), d.Err())
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAFailedLockBreaksTheFSWithItsMark(t *testing.T) {
	cases := []struct {
		name string
		run  func(f *lockFS, d *FS) error
	}{
		{"lock", func(f *lockFS, d *FS) error {
			f.failLock = true
			_, err := d.Lock("lock")
			return err
		}},
		{"release", func(f *lockFS, d *FS) error {
			l, err := d.Lock("lock")
			if err != nil {
				return err
			}
			f.failRelease = true
			return l.Close()
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newLockFS(vfs.NewMem())
			b := &broken{}
			d := New(f, b.on)
			err := c.run(f, d)
			if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errDisk) {
				t.Fatalf("the failed %s returned %v, want the mark of a failed write and the cause", c.name, err)
			}
			if len(b.errs) != 1 || !errors.Is(d.Err(), diskerr.ErrWriteFailed) {
				t.Errorf("the FS broke %d times with %v, want once", len(b.errs), d.Err())
			}
		})
	}
}

func TestABrokenFSRefusesALockAndStillReleasesOne(t *testing.T) {
	mem := vfs.NewMem()
	f := newLockFS(mem)
	d := New(f, nil)
	l, err := d.Lock("lock")
	if err != nil {
		t.Fatal(err)
	}
	first := d.Fail(diskerr.Corrupted(errors.New("a bad checksum")))
	if _, err := d.Lock("other"); !errors.Is(err, first) {
		t.Errorf("a lock after the break returned %v, want the first error", err)
	}
	if f.locks != 1 {
		t.Errorf("the lock after the break reached the disk")
	}
	if err := l.Close(); !errors.Is(err, first) {
		t.Errorf("the release after the break returned %v, want the first error", err)
	}
	if !lockAgain(t, mem, "lock") {
		t.Error("the release after the break did not release the lock")
	}
}
