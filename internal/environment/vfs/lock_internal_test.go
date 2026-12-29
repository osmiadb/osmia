//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The directory is opened, then removed or replaced before the lock is taken.
func TestLockOpenedDirRefusesADirectoryThatLeftItsPath(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "removed"
		if replaced {
			name = "replaced"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "d")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			f, err := openKind(dir, true)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Close() }()
			if err := os.Remove(dir); err != nil {
				t.Fatal(err)
			}
			if replaced {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := lockOpenedDir(f, dir); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("lockOpenedDir = %v, want fs.ErrNotExist", err)
			}
		})
	}
}

// Every worker removes the directory only while it holds its lock, so a lock
// that LockDir returns is on the directory at the path.
func TestLockDirConcurrentWithRemoveAndMake(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	err := testworkers.Start(4, func(int) error {
		for range 500 {
			if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			lock, err := OS{}.LockDir(dir)
			if err != nil {
				continue // held by another worker, or removed by it
			}
			held, herr := lock.(*fileLock).f.Stat()
			now, nerr := os.Stat(dir)
			if herr != nil || nerr != nil || !os.SameFile(held, now) {
				return errors.Join(errors.New("the lock is on a directory that is not at the path"), herr, nerr, lock.Close())
			}
			if err := errors.Join(os.Remove(dir), lock.Close()); err != nil {
				return err
			}
		}
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
}
