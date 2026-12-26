package stream_test

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// wantBrokenByClose fails the test unless err and the one call of OnBroken
// in broken carry the error of the failed close with the mark of corrupted
// data.
func wantBrokenByClose(t *testing.T, what string, err error, broken []error) {
	t.Helper()
	if !errors.Is(err, diskerr.ErrDataCorrupted) || !errors.Is(err, syscall.EIO) {
		t.Errorf("%s = %v, want the error of the close with the mark of corrupted data", what, err)
	}
	if len(broken) != 1 || !errors.Is(broken[0], syscall.EIO) || !errors.Is(broken[0], diskerr.ErrDataCorrupted) {
		t.Errorf("after %s, OnBroken = %v, want one call with the error of the close", what, broken)
	}
}

// TestEachMethodAfterAFailedCloseForAnotherStoreReportsIt puts two Stores on
// a pool of one open file. A read of the second Store closes the file of the
// first, and that close fails. The next method of the first Store, whichever
// it is, returns the error of the close and calls OnBroken once.
func TestEachMethodAfterAFailedCloseForAnotherStoreReportsIt(t *testing.T) {
	for _, c := range []struct {
		name string
		call func(a *stream.Store, h *stream.Hold, f stream.HeldFile) error
	}{
		{"Close", func(a *stream.Store, _ *stream.Hold, _ stream.HeldFile) error { return a.Close() }},
		{"Delete", func(a *stream.Store, _ *stream.Hold, _ stream.HeldFile) error {
			return a.Delete(1, 5, false, false, []logentry.StreamPosRange{{Start: 0, End: 1}})
		}},
		{"Hold", func(a *stream.Store, _ *stream.Hold, _ stream.HeldFile) error {
			_, _, err := a.Hold(5)
			return err
		}},
		{"Hold.ReadAt", func(_ *stream.Store, h *stream.Hold, f stream.HeldFile) error {
			_, err := h.ReadAt(f, make([]byte, 4), 0)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			pool := filepool.New(1)
			failing := newCloseFailFS()
			var broken []error
			optsA := small
			optsA.Files = pool
			optsA.OnBroken = func(err error) { broken = append(broken, err) }
			a := open(t, failing, optsA, nil)
			optsB := small
			optsB.Files = pool
			b := open(t, vfs.NewMem(), optsB, nil)
			mustAppend(t, a, 1, 0, "a0")
			mustAppend(t, b, 1, 0, "b0")
			h, held, err := a.Hold(4)
			if err != nil || len(held) != 1 {
				t.Fatalf("Hold = %v, %v, want one file", held, err)
			}
			t.Cleanup(h.Release)
			if _, err := a.ReadPosition(1, now, 0); err != nil {
				t.Fatal(err)
			}
			failing.fail = true
			if got, err := b.ReadPosition(1, now, 0); err != nil || string(got) != "b0" {
				t.Fatalf("ReadPosition of the second Store = %q, %v, want b0", got, err)
			}
			failing.fail = false
			if len(broken) != 0 {
				t.Fatalf("OnBroken ran with %v before a method of the first Store", broken)
			}
			wantBrokenByClose(t, c.name, c.call(a, h, held[0]), broken)
			if c.name != "Close" {
				if err := a.Close(); !errors.Is(err, syscall.EIO) {
					t.Errorf("Close of the broken Store = %v, want the error that broke it", err)
				}
			}
		})
	}
}

// hookFS is a vfs.FS whose files that Open opened call onRead before each
// ReadAt, and fail to close while fail is true.
type hookFS struct {
	vfstest.HookFS
	onRead func(name string)
	fail   bool
}

func newHookFS() *hookFS {
	c := &hookFS{}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{
			Base: f,
			OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				if c.onRead != nil {
					c.onRead(name)
				}
				return base.ReadAt(p, off)
			},
			OnClose: func(base vfs.File) error {
				err := base.Close()
				if c.fail {
					return fmt.Errorf("the test fails the close: %w", syscall.EIO)
				}
				return err
			},
		}, nil
	}}
	return c
}

// fillPool opens a file of another Group of pool and keeps it open, so that
// the pool of one file closes the file that a read of a Store releases. It
// returns the release of that file.
func fillPool(t *testing.T, pool *filepool.Pool) func() {
	t.Helper()
	other := vfs.NewMem()
	w, err := other.Create("other")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	g := filepool.Attach(pool, other.Open, nil)
	h, err := g.Open("other")
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := h.Release(); err != nil {
			t.Error(err)
		}
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	}
}

// TestAReadThatFailsReturnsTheFailedCloseOfItsFile fails the close of the
// segment file that a read releases, while the read itself fails with an
// error that does not break the Store: a ReadPosition of a position that a
// compaction left out, and a Scan whose function fails. Each returns its
// own error and the error of the close, breaks the Store, and calls
// OnBroken once.
func TestAReadThatFailsReturnsTheFailedCloseOfItsFile(t *testing.T) {
	errStop := errors.New("the function of the test stops the scan")
	for _, c := range []struct {
		name string
		want error
		call func(s *stream.Store, fsys *hookFS, fill func() func()) (func(), error)
	}{
		{"ReadPosition", stream.ErrNotFound, func(s *stream.Store, fsys *hookFS, fill func() func()) (func(), error) {
			var release func()
			fsys.onRead = func(string) {
				if release == nil {
					release = fill()
					fsys.fail = true
				}
			}
			// Position 7 was deleted at LSN 7, and the compacted file
			// of segment 0 left it out.
			_, err := s.ReadPosition(1, 7, 7)
			return release, err
		}},
		{"Scan", errStop, func(s *stream.Store, fsys *hookFS, fill func() func()) (func(), error) {
			var release func()
			err := s.Scan(1, func(logentry.StreamPos, []byte) error {
				release = fill()
				fsys.fail = true
				return errStop
			})
			return release, err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			pool := filepool.New(1)
			fsys := newHookFS()
			var broken []error
			opts := ten
			opts.Files = pool
			opts.OnBroken = func(err error) { broken = append(broken, err) }
			s := open(t, fsys, opts, nil)
			mustAppend(t, s, 1, 0, evs(0, 11)...)
			del(t, s, 1, 7, logentry.StreamPosRange{Start: 0, End: 6}, logentry.StreamPosRange{Start: 7, End: 8})
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			reclaim(t, s, 7, 8)
			release, err := c.call(s, fsys, func() func() { return fillPool(t, pool) })
			fsys.onRead, fsys.fail = nil, false
			if release == nil {
				t.Fatal("the read did not read a segment file")
			}
			release()
			if !errors.Is(err, c.want) {
				t.Errorf("%s = %v, want its own error %v", c.name, err, c.want)
			}
			wantBrokenByClose(t, c.name, err, broken)
			if err := s.Close(); !errors.Is(err, syscall.EIO) {
				t.Errorf("Close of the broken Store = %v, want the error that broke it", err)
			}
		})
	}
}

// TestAHeldReadThatClosesAnotherFileOfTheStoreReportsItsFailedClose puts
// a Store of two segments on a pool of one open file. A read leaves the
// file of the first segment open, and a read of the Hold opens the file of
// the second, which closes the first, and that close fails. The read of the
// Hold returns the error of the close, breaks the Store, and calls OnBroken
// once.
func TestAHeldReadThatClosesAnotherFileOfTheStoreReportsItsFailedClose(t *testing.T) {
	failing := newCloseFailFS()
	var broken []error
	opts := small
	opts.Files = filepool.New(1)
	opts.OnBroken = func(err error) { broken = append(broken, err) }
	s := open(t, failing, opts, nil)
	mustAppend(t, s, 1, 0, "a0", "a1", "a2")
	h, held, err := s.Hold(4)
	if err != nil || len(held) != 2 {
		t.Fatalf("Hold = %v, %v, want two files", held, err)
	}
	t.Cleanup(h.Release)
	if _, err := s.ReadPosition(1, now, 0); err != nil {
		t.Fatal(err)
	}
	failing.fail = true
	_, err = h.ReadAt(held[1], make([]byte, 4), 0)
	failing.fail = false
	wantBrokenByClose(t, "Hold.ReadAt", err, broken)
	if err := s.Append(1, 3, events("a3")); !errors.Is(err, syscall.EIO) {
		t.Errorf("Append to the broken Store = %v, want the error that broke it", err)
	}
	if err := s.Close(); !errors.Is(err, syscall.EIO) {
		t.Errorf("Close of the broken Store = %v, want the error that broke it", err)
	}
}

// syncHookFS is a closeFailFS whose files that Create and OpenReadWrite
// opened call onSync before each Sync.
type syncHookFS struct {
	*closeFailFS
	onSync func()
}

func newSyncHookFS() *syncHookFS {
	c := &syncHookFS{closeFailFS: newCloseFailFS()}
	hook := func(f vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
			if c.onSync != nil {
				c.onSync()
			}
			return base.Sync()
		}}, nil
	}
	c.OnCreate = func(base vfs.FS, name string) (vfs.File, error) { return hook(base.Create(name)) }
	c.OnOpenReadWrite = func(base vfs.FS, name string) (vfs.File, error) { return hook(base.OpenReadWrite(name)) }
	return c
}

// TestCloseReportsAFailedCloseForAnotherStoreWhileItSyncs puts two Stores
// on a pool of one open file. While Close of the first Store syncs, a read
// of the second Store closes the file of the first, and that close fails.
// Close returns the error of the close and calls OnBroken once.
func TestCloseReportsAFailedCloseForAnotherStoreWhileItSyncs(t *testing.T) {
	pool := filepool.New(1)
	failing := newSyncHookFS()
	var broken []error
	optsA := small
	optsA.Files = pool
	optsA.OnBroken = func(err error) { broken = append(broken, err) }
	a := open(t, failing, optsA, nil)
	optsB := small
	optsB.Files = pool
	b := open(t, vfs.NewMem(), optsB, nil)
	mustAppend(t, a, 1, 0, "a0")
	mustAppend(t, b, 1, 0, "b0")
	if _, err := a.ReadPosition(1, now, 0); err != nil {
		t.Fatal(err)
	}
	read := false
	failing.onSync = func() {
		if read {
			return
		}
		read = true
		failing.fail = true
		if got, err := b.ReadPosition(1, now, 0); err != nil || string(got) != "b0" {
			t.Errorf("ReadPosition of the second Store = %q, %v, want b0", got, err)
		}
		failing.fail = false
	}
	err := a.Close()
	if !read {
		t.Fatal("Close of the first Store did not sync a segment file")
	}
	wantBrokenByClose(t, "Close", err, broken)
}

// TestCloseReportsAFailedCloseForAnotherStoreAfterSyncCheck puts two Stores on
// a pool of one open file. During Close of the first Store, after syncStore
// finishes its final checkState and closes a detached non-last segment writer,
// a read of the second Store closes the cached read handle of the first and
// that close fails. Close still catches closeFailed and breaks the Store.
func TestCloseReportsAFailedCloseForAnotherStoreAfterSyncCheck(t *testing.T) {
	pool := filepool.New(1)
	failing := newCloseFailFS()
	var onWriterClose func(name string)
	failing.OnCreate = func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Create(name)
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
			if onWriterClose != nil {
				onWriterClose(name)
			}
			return base.Close()
		}}, nil
	}
	var broken []error
	optsA := small
	optsA.Files = pool
	optsA.OnBroken = func(err error) { broken = append(broken, err) }
	a := open(t, failing, optsA, nil)
	optsB := small
	optsB.Files = pool
	b := open(t, vfs.NewMem(), optsB, nil)
	// Three events roll over small into two segments so seg 0 is non-last and
	// detached for closing at the end of syncStore inside Close.
	mustAppend(t, a, 1, 0, "a0", "a1", "a2")
	mustAppend(t, b, 1, 0, "b0")
	if _, err := a.ReadPosition(1, now, 0); err != nil {
		t.Fatal(err)
	}
	triggered := false
	onWriterClose = func(name string) {
		if triggered {
			return
		}
		triggered = true
		failing.fail = true
		if got, err := b.ReadPosition(1, now, 0); err != nil || string(got) != "b0" {
			t.Errorf("ReadPosition of the second Store = %q, %v, want b0", got, err)
		}
		failing.fail = false
	}
	err := a.Close()
	if !triggered {
		t.Fatal("Close did not close a detached writer during syncStore")
	}
	wantBrokenByClose(t, "Close", err, broken)
}
