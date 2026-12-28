//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestLockOSDetectsUnlinkedAndReplacedInode(t *testing.T) {
	t.Run("lock_retries_when_replaced_by_live_holder", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "mark")
		holderA, err := (OS{}).LockCreate(p)
		if err != nil {
			t.Fatalf("LockCreate A: %v", err)
		}
		var holderC interface{ Close() error }
		_, err = lockOS(p, os.O_CREATE, func(_ *os.File) {
			if rerr := os.Remove(p); rerr != nil {
				t.Errorf("remove inode 1: %v", rerr)
			}
			if cerr := holderA.Close(); cerr != nil {
				t.Errorf("close A: %v", cerr)
			}
			var lerr error
			holderC, lerr = (OS{}).LockCreate(p)
			if lerr != nil {
				t.Errorf("LockCreate C: %v", lerr)
			}
		})
		if holderC != nil {
			t.Cleanup(func() { _ = holderC.Close() })
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("Lock after replace = %v, want EWOULDBLOCK/EAGAIN", err)
		}
	})

	t.Run("lock_existing_retries_when_replaced_by_live_holder", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "mark")
		holderA, err := (OS{}).LockCreate(p)
		if err != nil {
			t.Fatalf("LockCreate A: %v", err)
		}
		var holderC interface{ Close() error }
		_, err = lockOS(p, 0, func(_ *os.File) {
			if rerr := os.Remove(p); rerr != nil {
				t.Errorf("remove inode 1: %v", rerr)
			}
			if cerr := holderA.Close(); cerr != nil {
				t.Errorf("close A: %v", cerr)
			}
			var lerr error
			holderC, lerr = (OS{}).LockCreate(p)
			if lerr != nil {
				t.Errorf("LockCreate C: %v", lerr)
			}
		})
		if holderC != nil {
			t.Cleanup(func() { _ = holderC.Close() })
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("LockExisting after replace = %v, want EWOULDBLOCK/EAGAIN", err)
		}
	})

	t.Run("lock_existing_returns_not_exist_when_unlinked", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "mark")
		holderA, err := (OS{}).LockCreate(p)
		if err != nil {
			t.Fatalf("LockCreate A: %v", err)
		}
		_, err = lockOS(p, 0, func(_ *os.File) {
			if rerr := os.Remove(p); rerr != nil {
				t.Errorf("remove inode 1: %v", rerr)
			}
			if cerr := holderA.Close(); cerr != nil {
				t.Errorf("close A: %v", cerr)
			}
		})
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("LockExisting after unlink = %v, want ErrNotExist", err)
		}
		if _, serr := os.Stat(p); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("LockExisting recreated %s: %v", p, serr)
		}
	})

	t.Run("lock_recreates_when_unlinked_without_replacement", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "mark")
		holderA, err := (OS{}).LockCreate(p)
		if err != nil {
			t.Fatalf("LockCreate A: %v", err)
		}
		l, err := lockOS(p, os.O_CREATE, func(_ *os.File) {
			if rerr := os.Remove(p); rerr != nil {
				t.Errorf("remove inode 1: %v", rerr)
			}
			if cerr := holderA.Close(); cerr != nil {
				t.Errorf("close A: %v", cerr)
			}
		})
		if err != nil {
			t.Fatalf("Lock after unlink: %v", err)
		}
		defer func() { _ = l.Close() }()
		fi, err := l.(*os.File).Stat()
		if err != nil {
			t.Fatal(err)
		}
		pi, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(fi, pi) {
			t.Fatal("returned lock file is not the current file at path")
		}
	})

	t.Run("lock_create_detects_unlink_and_replace", func(t *testing.T) {
		dir := t.TempDir()
		pUnlink := filepath.Join(dir, "unlink")
		_, err := lockOS(pUnlink, os.O_CREATE|os.O_EXCL, func(_ *os.File) {
			if rerr := os.Remove(pUnlink); rerr != nil {
				t.Errorf("remove created file: %v", rerr)
			}
		})
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("LockCreate after unlink = %v, want ErrNotExist", err)
		}

		pReplace := filepath.Join(dir, "replace")
		var holderC interface{ Close() error }
		_, err = lockOS(pReplace, os.O_CREATE|os.O_EXCL, func(_ *os.File) {
			if rerr := os.Remove(pReplace); rerr != nil {
				t.Errorf("remove created file: %v", rerr)
			}
			var lerr error
			holderC, lerr = (OS{}).LockCreate(pReplace)
			if lerr != nil {
				t.Errorf("LockCreate C: %v", lerr)
			}
		})
		if holderC != nil {
			t.Cleanup(func() { _ = holderC.Close() })
		}
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("LockCreate after replace = %v, want ErrExist", err)
		}
	})

	t.Run("lock_methods_refuse_symlinks", func(t *testing.T) {
		outside := filepath.Join(t.TempDir(), "secret")
		if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(t.TempDir(), "mark")
		if err := os.Symlink(outside, link); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			fn   func(string) (interface{ Close() error }, error)
		}{
			{"Lock", func(p string) (interface{ Close() error }, error) { return (OS{}).Lock(p) }},
			{"LockExisting", func(p string) (interface{ Close() error }, error) { return (OS{}).LockExisting(p) }},
			{"LockCreate", func(p string) (interface{ Close() error }, error) { return (OS{}).LockCreate(p) }},
		} {
			l, err := tc.fn(link)
			if l != nil {
				_ = l.Close()
			}
			if err == nil {
				t.Fatalf("%s followed symlink", tc.name)
			}
		}
		if got, err := os.ReadFile(outside); err != nil || string(got) != "keep" {
			t.Fatalf("outside file altered: got=%q err=%v", got, err)
		}
	})
}
