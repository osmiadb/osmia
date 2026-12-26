//go:build osmiatest

package stream

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// onceAtDrain runs fn the first time a latched failure is about to drain the
// gate.
func onceAtDrain(t *testing.T, fn func()) {
	var ran atomic.Bool
	SetDrainHook(func() {
		if ran.CompareAndSwap(false, true) {
			fn()
		}
	})
	t.Cleanup(func() { SetDrainHook(nil) })
}

// onceInAppendGap runs fn the first time an Append is between its check and
// its write.
func onceInAppendGap(t *testing.T, fn func()) {
	var ran atomic.Bool
	SetAppendGapHook(func() {
		if ran.CompareAndSwap(false, true) {
			fn()
		}
	})
	t.Cleanup(func() { SetAppendGapHook(nil) })
}

// TestNoCallSucceedsBetweenAFailureAndTheDrain stops the call that sees a
// failure after it released mu and before the gate drains, and checks that
// the Store is already broken for every other call. Without that, an Append
// writes after a segment whose header failed, and Sync acknowledges data that
// a crash loses.
func TestNoCallSucceedsBetweenAFailureAndTheDrain(t *testing.T) {
	errDisk := errors.New("disk failed")
	for _, c := range []struct {
		name string
		fail func(s *Store, h *Hold, held HeldFile) error
	}{
		{"Append", func(s *Store, _ *Hold, _ HeldFile) error {
			return s.Append(2, 0, [][]byte{[]byte("a")})
		}},
		{"ReadPosition", func(s *Store, _ *Hold, _ HeldFile) error {
			_, err := s.ReadPosition(1, 10, 0)
			return err
		}},
		{"Scan", func(s *Store, _ *Hold, _ HeldFile) error {
			return s.Scan(1, func(logentry.StreamPos, []byte) error { return nil })
		}},
		{"Hold.ReadAt", func(_ *Store, h *Hold, held HeldFile) error {
			_, err := h.ReadAt(held, make([]byte, 4), 0)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var failing atomic.Bool
			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
					if failing.Load() {
						return nil, errDisk
					}
					return base.Open(name)
				},
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					f, err := base.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{Base: f, OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
						if failing.CompareAndSwap(true, false) {
							return 0, errDisk
						}
						return base.WriteAt(p, off)
					}}, nil
				},
			}
			s := mustOpenMem(t, fsys, Options{})
			if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
				t.Fatal(err)
			}
			h, held, err := s.Hold(1)
			if err != nil || len(held) != 1 {
				t.Fatalf("Hold = %v, %v, want one file", held, err)
			}
			var during []error
			onceAtDrain(t, func() {
				if gerr := s.disk.gate.Err(); gerr != nil {
					t.Errorf("gate.Err() = %v before the drain, want nil", gerr)
				}
				_, _, herr := s.Hold(2)
				during = []error{
					s.Append(2, 0, [][]byte{[]byte("b")}),
					s.Append(1, 1, [][]byte{[]byte("e1")}),
					s.Sync(),
					s.Delete(1, 3, false, false, []logentry.StreamPosRange{{Start: 0, End: 1}}),
					herr,
				}
			})
			failing.Store(true)
			cause := c.fail(s, h, held[0])
			if !errors.Is(cause, errDisk) {
				t.Fatalf("the failing call = %v, want %v", cause, errDisk)
			}
			if len(during) == 0 {
				t.Fatal("the drain hook did not run")
			}
			for i, err := range during {
				if !errors.Is(err, errDisk) {
					t.Errorf("call %d before the drain = %v, want the error that broke the Store", i, err)
				}
			}
			if gerr := s.disk.gate.Err(); !errors.Is(cause, gerr) {
				t.Errorf("gate.Err() = %v, want the error of the failing call %v", gerr, cause)
			}
			h.Release()
			if err := s.Close(); !errors.Is(err, errDisk) {
				t.Errorf("Close = %v, want %v", err, errDisk)
			}
		})
	}
}

// TestSecondFailureReturnsTheFirst checks that a failure seen while the first
// one drains does not replace it.
func TestSecondFailureReturnsTheFirst(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	s := mustOpenMem(t, vfs.NewMem(), Options{})
	var got error
	onceAtDrain(t, func() { got = s.fail(diskerr.WriteFailed(second)) })
	err := s.fail(diskerr.WriteFailed(first))
	for _, e := range []error{got, err, s.disk.gate.Err()} {
		if !errors.Is(e, first) || errors.Is(e, second) {
			t.Errorf("error = %v, want the first failure", e)
		}
	}
}

// TestAppendChecksAgainAfterConcurrentAppend appends at the same position
// between the check and the write of an Append.
func TestAppendChecksAgainAfterConcurrentAppend(t *testing.T) {
	s := mustOpenMem(t, vfs.NewMem(), Options{})
	var inner error
	onceInAppendGap(t, func() { inner = s.Append(1, 0, [][]byte{[]byte("first")}) })
	err := s.Append(1, 0, [][]byte{[]byte("second")})
	if inner != nil {
		t.Fatalf("inner Append: %v", inner)
	}
	if err == nil || !strings.Contains(err.Error(), "the stream ends at position 1") {
		t.Fatalf("Append = %v, want an error about the end of the stream", err)
	}
	if got := scanAll(t, s, 1); len(got) != 1 || got[0] != "first" {
		t.Fatalf("Scan = %q, want [first]", got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAppendChecksAgainAfterConcurrentDrop creates and drops the stream
// between the check and the write of an Append. The Append must then take
// syncing before it moves the directory of the dropped stream.
func TestAppendChecksAgainAfterConcurrentDrop(t *testing.T) {
	var s *Store
	var renames int
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnRename: func(base vfs.FS, oldname, newname string) error {
			renames++
			// The renaming Append holds mu, which guards syncing.
			if !s.locks.syncing {
				t.Errorf("rename of %s without syncing", oldname)
			}
			return base.Rename(oldname, newname)
		},
	}
	s = mustOpenMem(t, fsys, Options{})
	var inner error
	onceInAppendGap(t, func() {
		inner = errors.Join(
			s.Append(1, 0, [][]byte{[]byte("old")}),
			s.Delete(1, 1, true, false, nil),
		)
	})
	if err := s.Append(1, 0, [][]byte{[]byte("new")}); err != nil {
		t.Fatal(err)
	}
	if inner != nil {
		t.Fatalf("inner calls: %v", inner)
	}
	if renames != 1 {
		t.Fatalf("renames = %d, want 1", renames)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAppendChecksAgainAfterConcurrentClose starts Close between the check
// and the write of an Append, and holds Close in its final sync. The Append
// must be refused, because that sync does not cover it.
func TestAppendChecksAgainAfterConcurrentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var block atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil {
					return nil, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if block.CompareAndSwap(true, false) {
						close(entered)
						<-release
					}
					return base.Sync()
				}}, nil
			},
		}
		s := mustOpenMem(t, fsys, Options{})
		if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
			t.Fatal(err)
		}
		var closing *testworkers.Calls
		onceInAppendGap(t, func() {
			block.Store(true)
			closing = testworkers.Start(1, func(int) error { return s.Close() })
			<-entered
		})
		err := s.Append(1, 1, [][]byte{[]byte("e1")})
		close(release)
		if werr := closing.Wait(); werr != nil {
			t.Fatal(werr)
		}
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Append during Close = %v, want ErrClosed", err)
		}
	})
}

// TestAppendWaitingForADrainDoesNotHoldMu lets an Append pass its check, and
// then breaks the Store while another mutation is in flight. The Append waits
// for the drain without mu.
func TestAppendWaitingForADrainDoesNotHoldMu(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := mustOpenMem(t, vfs.NewMem(), Options{})
		permit, err := s.disk.beginIO()
		if err != nil {
			t.Fatal(err)
		}
		release := sync.OnceFunc(func() { s.disk.endIO(permit) })
		defer release()
		inGap := make(chan struct{})
		onceInAppendGap(t, func() { <-inGap })
		errBreak := errors.New("broken")
		startFail := make(chan struct{})
		var appendErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				appendErr = s.Append(1, 0, [][]byte{[]byte("e0")})
				return nil
			}
			<-startFail
			_ = s.fail(errBreak)
			return nil
		})
		synctest.Wait()
		close(startFail)
		synctest.Wait()
		close(inGap)
		synctest.Wait()
		free := s.locks.mu.TryLock()
		if free {
			s.locks.mu.Unlock()
		}
		release()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if !free {
			t.Fatal("mu held while Append waited for the drain")
		}
		if !errors.Is(appendErr, errBreak) {
			t.Fatalf("Append = %v, want %v", appendErr, errBreak)
		}
	})
}
