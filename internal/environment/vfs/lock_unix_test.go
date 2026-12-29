//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vfs

import (
	"errors"
	"io"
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
		fi, err := l.(*fileLock).f.Stat()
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

	// A closed file makes flock fail for a reason other than contention.
	t.Run("lock_create_removes_its_file_when_flock_fails", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "mark")
		_, err := lockOS(p, os.O_CREATE|os.O_EXCL, func(f *os.File) {
			if cerr := f.Close(); cerr != nil {
				t.Errorf("close: %v", cerr)
			}
		})
		if !errors.Is(err, syscall.EBADF) {
			t.Fatalf("LockCreate = %v, want EBADF", err)
		}
		if _, serr := os.Lstat(p); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("failed LockCreate left its file: %v", serr)
		}
	})

	t.Run("flock_failure_keeps_files_that_the_call_did_not_make", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			flags   int
			replace bool
		}{
			{"Lock", os.O_CREATE, false},
			{"LockExisting", 0, false},
			{"LockCreate after replace", os.O_CREATE | os.O_EXCL, true},
		} {
			p := filepath.Join(t.TempDir(), "mark")
			if !tc.replace {
				if err := os.WriteFile(p, []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			_, err := lockOS(p, tc.flags, func(f *os.File) {
				if tc.replace {
					if err := errors.Join(os.Remove(p), os.WriteFile(p, []byte("keep"), 0o600)); err != nil {
						t.Errorf("replace: %v", err)
					}
				}
				if cerr := f.Close(); cerr != nil {
					t.Errorf("close: %v", cerr)
				}
			})
			if !errors.Is(err, syscall.EBADF) {
				t.Fatalf("%s = %v, want EBADF", tc.name, err)
			}
			if got, err := os.ReadFile(p); err != nil || string(got) != "keep" {
				t.Fatalf("%s: file = %q, %v", tc.name, got, err)
			}
		}
	})

	// Another caller locks, writes, and unlocks the new file before the creator
	// locks it.
	t.Run("lock_create_refuses_a_file_that_another_caller_wrote", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			failFlock bool
			want      error
		}{
			{"flock succeeds", false, fs.ErrExist},
			{"flock fails", true, syscall.EBADF},
		} {
			p := filepath.Join(t.TempDir(), "mark")
			_, err := lockOS(p, os.O_CREATE|os.O_EXCL, func(f *os.File) {
				other, lerr := (OS{}).LockExisting(p)
				if lerr != nil {
					t.Errorf("LockExisting: %v", lerr)
					return
				}
				if err := errors.Join(os.WriteFile(p, []byte("records"), 0o600), other.Close()); err != nil {
					t.Errorf("write as the other caller: %v", err)
				}
				if tc.failFlock {
					if cerr := f.Close(); cerr != nil {
						t.Errorf("close: %v", cerr)
					}
				}
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("%s: LockCreate = %v, want %v", tc.name, err, tc.want)
			}
			if got, err := os.ReadFile(p); err != nil || string(got) != "records" {
				t.Fatalf("%s: file = %q, %v", tc.name, got, err)
			}
			l, err := (OS{}).LockExisting(p)
			if err != nil {
				t.Fatalf("%s: LockExisting after refusal: %v", tc.name, err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("lock_create_keeps_the_file_of_another_holder", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "mark")
		var holder interface{ Close() error }
		_, err := lockOS(p, os.O_CREATE|os.O_EXCL, func(_ *os.File) {
			var lerr error
			holder, lerr = (OS{}).LockExisting(p)
			if lerr != nil {
				t.Errorf("LockExisting: %v", lerr)
			}
		})
		if holder != nil {
			t.Cleanup(func() { _ = holder.Close() })
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("LockCreate = %v, want EWOULDBLOCK/EAGAIN", err)
		}
		if _, serr := os.Lstat(p); serr != nil {
			t.Fatalf("file of the holder: %v", serr)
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

func dupLockFD(t *testing.T, l io.Closer) int {
	t.Helper()
	dupFD, err := syscall.Dup(int(l.(*fileLock).f.Fd()))
	if err != nil {
		t.Fatalf("dup lock fd: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(dupFD) })
	return dupFD
}

// TestLockCloseReleasesWithDupFD duplicates the locked descriptor to force a
// second reference to the same open file description (matching a forked child
// between clone and execve) and verifies Close still releases the flock before
// returning.
func TestLockCloseReleasesWithDupFD(t *testing.T) {
	t.Run("Lock", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "lock")
		l, err := (OS{}).Lock(p)
		if err != nil {
			t.Fatalf("Lock: %v", err)
		}
		_ = dupLockFD(t, l)
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		l2, err := (OS{}).Lock(p)
		if err != nil {
			t.Fatalf("Lock after Close with dup fd open: %v", err)
		}
		if err := l2.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})

	t.Run("LockExisting", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "lock")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		l, err := (OS{}).LockExisting(p)
		if err != nil {
			t.Fatalf("LockExisting: %v", err)
		}
		_ = dupLockFD(t, l)
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		l2, err := (OS{}).LockExisting(p)
		if err != nil {
			t.Fatalf("LockExisting after Close with dup fd open: %v", err)
		}
		if err := l2.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})

	t.Run("LockCreate", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "lock")
		l, err := (OS{}).LockCreate(p)
		if err != nil {
			t.Fatalf("LockCreate: %v", err)
		}
		_ = dupLockFD(t, l)
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		l2, err := (OS{}).LockExisting(p)
		if err != nil {
			t.Fatalf("LockExisting after LockCreate.Close with dup fd open: %v", err)
		}
		if err := l2.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})

	t.Run("LockDir", func(t *testing.T) {
		d := filepath.Join(t.TempDir(), "dir")
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
		l, err := (OS{}).LockDir(d)
		if err != nil {
			t.Fatalf("LockDir: %v", err)
		}
		_ = dupLockFD(t, l)
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		l2, err := (OS{}).LockDir(d)
		if err != nil {
			t.Fatalf("LockDir after Close with dup fd open: %v", err)
		}
		if err := l2.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})
}

func TestLockOSFailureAfterFlockReleasesWithDupFD(t *testing.T) {
	p := filepath.Join(t.TempDir(), "mark")
	var dupFD int
	_, err := lockOS(p, os.O_CREATE|os.O_EXCL, func(f *os.File) {
		var derr error
		dupFD, derr = syscall.Dup(int(f.Fd()))
		if derr != nil {
			t.Errorf("dup: %v", derr)
		}
		if werr := os.WriteFile(p, []byte("x"), 0o600); werr != nil {
			t.Errorf("write: %v", werr)
		}
	})
	t.Cleanup(func() {
		if dupFD > 0 {
			_ = syscall.Close(dupFD)
		}
	})
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("lockOS = %v, want fs.ErrExist", err)
	}
	l2, err := (OS{}).LockExisting(p)
	if err != nil {
		t.Fatalf("LockExisting after failed lockOS with dup fd open: %v", err)
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestLockOpenedDirFailureAfterFlockReleasesWithDupFD(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "removed"
		if replaced {
			name = "replaced"
		}
		t.Run(name, func(t *testing.T) {
			d := filepath.Join(t.TempDir(), "dir")
			if err := os.Mkdir(d, 0o700); err != nil {
				t.Fatal(err)
			}
			f, err := openKind(d, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = f.Close() })
			check, err := openKind(d, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = check.Close() })
			dupFD, err := syscall.Dup(int(f.Fd()))
			if err != nil {
				t.Fatalf("dup: %v", err)
			}
			t.Cleanup(func() { _ = syscall.Close(dupFD) })
			if err := os.Remove(d); err != nil {
				t.Fatal(err)
			}
			if replaced {
				if err := os.Mkdir(d, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := lockOpenedDir(f, d); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("lockOpenedDir = %v, want fs.ErrNotExist", err)
			}
			if err := flock(check); err != nil {
				t.Fatalf("flock on old dir after failed lockOpenedDir with dup fd open: %v", err)
			}
		})
	}
}

func TestFileLockDoubleClose(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	l, err := (OS{}).Lock(p)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := l.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("second Close = %v, want os.ErrClosed", err)
	}
}

// A file that is closed under the lock cannot be unlocked, and Close says so.
func TestFileLockCloseReportsUnlockFailure(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	l, err := (OS{}).Lock(p)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	if err := l.(*fileLock).f.Close(); err != nil {
		t.Fatalf("close the locked file: %v", err)
	}
	err = l.Close()
	pe, ok := errors.AsType[*fs.PathError](err)
	if !ok || pe.Op != "unlock" {
		t.Fatalf("Close = %v, want a *fs.PathError with Op unlock", err)
	}
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Close = %v, want os.ErrClosed", err)
	}
}
