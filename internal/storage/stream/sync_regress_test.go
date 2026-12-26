package stream

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestMuNeverHeldAcrossSyncRemoveOrRename checks via TryLock inside every
// file Sync, directory Sync, Remove, and Rename that mu is free throughout
// Sync, Reclaim (retired segment, dropped stream, compaction, prev file), and
// Maintain.
func TestMuNeverHeldAcrossSyncRemoveOrRename(t *testing.T) {
	var s *Store
	var checking atomic.Bool
	var ops []string
	var opsMu sync.Mutex
	checkMu := func(op, path string) {
		if !checking.Load() {
			return
		}
		if !s.locks.mu.TryLock() {
			t.Errorf("mu held during %s of %s", op, path)
			return
		}
		s.locks.mu.Unlock()
		opsMu.Lock()
		ops = append(ops, op+":"+path)
		opsMu.Unlock()
	}
	wrapFile := func(f vfs.File, name string, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{
			Base: f,
			OnSync: func(base vfs.File) error {
				checkMu("file_sync", name)
				return base.Sync()
			},
		}, nil
	}
	fsys := &vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			return wrapFile(f, name, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return wrapFile(f, name, err)
		},
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{
				Base: d,
				OnSync: func(base vfs.Dir) error {
					checkMu("dir_sync", name)
					return base.Sync()
				},
			}, nil
		},
		OnRemove: func(base vfs.FS, name string) error {
			checkMu("remove", name)
			return base.Remove(name)
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			checkMu("rename", oldname)
			return base.Rename(oldname, newname)
		},
	}

	var now atomic.Int64
	s = mustOpenMem(t, fsys, Options{
		SegmentSize: 32 + 10*18,
		Timeline:    LiveTimeline{Now: func() time.Duration { return time.Duration(now.Load()) }},
	})
	var evs [][]byte
	for i := range 12 {
		evs = append(evs, fmt.Appendf(nil, "%02d", i))
	}
	if err := s.Append(1, 0, evs); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(2, 0, [][]byte{[]byte("d0")}); err != nil {
		t.Fatal(err)
	}
	checking.Store(true)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// Verify M28: every file sync in Sync runs before stream dirs, and stream
	// dirs run before the root dir.
	lastFile, firstStreamDir, firstRootDir := -1, len(ops), len(ops)
	for i, op := range ops {
		switch {
		case strings.HasPrefix(op, "file_sync:"):
			lastFile = i
		case op == "dir_sync:streams":
			firstRootDir = min(firstRootDir, i)
		case strings.HasPrefix(op, "dir_sync:"):
			firstStreamDir = min(firstStreamDir, i)
		}
	}
	if lastFile < 0 || firstStreamDir == len(ops) || firstRootDir == len(ops) {
		t.Fatalf("Sync missing expected sync ops: %v", ops)
	}
	if lastFile >= firstStreamDir || firstStreamDir >= firstRootDir {
		t.Fatalf("Sync ordered files/dirs incorrectly: lastFile=%d firstStreamDir=%d firstRootDir=%d ops=%v",
			lastFile, firstStreamDir, firstRootDir, ops)
	}

	// Trigger compaction (rename + dir sync), prev removal, dropped stream
	// RemoveAll, and retired segment removal through Reclaim and Maintain.
	if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(1, 5, false, false, []logentry.StreamPosRange{{Start: 7, End: 8}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(2, 6, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(3, 0, [][]byte{[]byte("t0")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(3, 7, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	opsMu.Lock()
	ops = nil
	opsMu.Unlock()
	if err := s.Reclaim(4, 1<<62); err != nil {
		t.Fatal(err)
	}
	if err := s.Reclaim(6, 1<<62); err != nil {
		t.Fatal(err)
	}
	now.Store(int64(TailRotateAge))
	if _, err := s.Maintain(7, 1<<62); err != nil {
		t.Fatal(err)
	}
	var sawRemove, sawRename, sawDirSync bool
	for _, op := range ops {
		switch {
		case strings.HasPrefix(op, "remove:"):
			sawRemove = true
		case strings.HasPrefix(op, "rename:"):
			sawRename = true
		case strings.HasPrefix(op, "dir_sync:"):
			sawDirSync = true
		}
	}
	if !sawRemove || !sawRename || !sawDirSync {
		t.Fatalf("missing expected ops: remove=%t rename=%t dir_sync=%t ops=%v", sawRemove, sawRename, sawDirSync, ops)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestReadRetiredInWindowReturnsNotFound proves that reading a deleted
// position in a retired segment while Remove is in flight returns ErrNotFound
// without breaking the Store (F2a).
func TestReadRetiredInWindowReturnsNotFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fire atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(base vfs.FS, name string) error {
				err := base.Remove(name)
				if fire.CompareAndSwap(true, false) {
					enterOnce()
					<-release
				}
				return err
			},
		}
		var broken atomic.Int32
		s := mustOpenMem(t, fsys, Options{
			SegmentSize: 32 + 2*18,
			OnBroken:    func(error) { broken.Add(1) },
		})
		if err := errors.Join(
			s.Append(1, 0, [][]byte{[]byte("a0"), []byte("a1"), []byte("a2")}),
			s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}}),
			s.Sync(),
		); err != nil {
			t.Fatal(err)
		}
		fire.Store(true)
		var reclErr, readErr error
		readDone := make(chan struct{})
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				reclErr = s.Reclaim(4, math.MaxUint64)
				return nil
			}
			<-entered
			_, readErr = s.ReadPosition(1, 10, 0)
			close(readDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-readDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("ReadPosition blocked on retired segment Remove")
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(readErr, ErrNotFound) || reclErr != nil || broken.Load() != 0 {
			t.Fatalf("ReadPosition=%v Reclaim=%v broken=%d, want ErrNotFound, nil, 0", readErr, reclErr, broken.Load())
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestStaleHandleAfterDropPrevented proves that reading a dropped stream
// between Evict and Remove returns ErrNotFound and cannot cache a stale file
// handle reused after stream ID recreation (F2b).
func TestStaleHandleAfterDropPrevented(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fire atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(base vfs.FS, name string) error {
				if strings.HasSuffix(name, ".seg") && fire.CompareAndSwap(true, false) {
					enterOnce()
					<-release
				}
				return base.Remove(name)
			},
		}
		s := mustOpenMem(t, fsys, Options{})
		if err := errors.Join(
			s.Append(1, 0, [][]byte{[]byte("old0")}),
			s.Sync(),
			s.Delete(1, 2, true, false, nil),
		); err != nil {
			t.Fatal(err)
		}
		fire.Store(true)
		var reclErr, readErr error
		readDone := make(chan struct{})
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				reclErr = s.Reclaim(2, math.MaxUint64)
				return nil
			}
			<-entered
			_, readErr = s.ReadPosition(1, 1, 0)
			close(readDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-readDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("ReadPosition blocked on dropped stream RemoveAll")
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if reclErr != nil || !errors.Is(readErr, ErrNotFound) {
			t.Fatalf("Reclaim=%v ReadPosition=%v, want nil and ErrNotFound", reclErr, readErr)
		}
		if err := s.Append(1, 0, [][]byte{[]byte("new0")}); err != nil {
			t.Fatal(err)
		}
		if got, err := s.ReadPosition(1, 10, 0); err != nil || string(got) != "new0" {
			t.Fatalf("new stream reads %q, %v; want new0", got, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestPanicUnderMuDoesNotHang proves that panics inside both Close and a
// mu-held section under syncing (moveDropped Rename) unwind mu before deferred
// logical unlocks run and reach the caller cleanly (F3).
func TestPanicUnderMuDoesNotHang(t *testing.T) {
	t.Run("panic_in_close_file", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var fire atomic.Bool
			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
					f, err := base.Open(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
						if fire.Load() {
							panic("boom-close")
						}
						return base.Close()
					}}, nil
				},
			}
			s := mustOpenMem(t, fsys, Options{})
			if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.ReadPosition(1, 10, 0); err != nil {
				t.Fatal(err)
			}
			fire.Store(true)
			var got any
			w := testworkers.Start(1, func(int) error {
				defer func() { got = recover() }()
				_ = s.Close()
				return nil
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if got != "boom-close" {
				t.Fatalf("recovered = %v, want boom-close", got)
			}
		})
	})

	t.Run("panic_under_mu_and_syncing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var fire atomic.Bool
			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnRename: func(base vfs.FS, oldname, newname string) error {
					if fire.Load() {
						panic("boom-mu")
					}
					return base.Rename(oldname, newname)
				},
			}
			s := mustOpenMem(t, fsys, Options{})
			if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
				t.Fatal(err)
			}
			if err := s.Delete(1, 2, true, false, nil); err != nil {
				t.Fatal(err)
			}
			fire.Store(true)
			var got any
			w := testworkers.Start(1, func(int) error {
				defer func() { got = recover() }()
				_ = s.Append(1, 0, [][]byte{[]byte("new")})
				return nil
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if got != "boom-mu" {
				t.Fatalf("recovered = %v, want boom-mu", got)
			}
			fire.Store(false)
			if err := s.Close(); err != nil {
				t.Fatalf("Close after panic = %v, want nil", err)
			}
		})
	})
}

// TestFailDoesNotHoldMuAcrossFsync proves that the drain of a break never
// holds mu while it waits for an in-flight Sync fsync: Len and Root return at
// once, and Append returns the error that broke the Store.
func TestFailDoesNotHoldMuAcrossFsync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blockSync, bad atomic.Bool
		syncEntered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(syncEntered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				if bad.Load() {
					return nil, errors.New("EIO")
				}
				return base.Open(name)
			},
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if blockSync.CompareAndSwap(true, false) {
						enterOnce()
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
		blockSync.Store(true)
		startMeta := make(chan struct{})
		metaDone := make(chan struct{})
		var (
			gotLen  logentry.StreamPos
			gotRoot StreamRoot
			rootOK  bool
			badErr  error
			wrErr   error
		)
		w := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				_ = s.Sync()
				return nil
			case 1:
				<-syncEntered
				bad.Store(true)
				_, _ = s.ReadPosition(1, 10, 0)
				return nil
			default:
				<-startMeta
				gotLen = s.Len(1)
				gotRoot, rootOK = s.Root(1)
				badErr = s.Append(1, 99, [][]byte{[]byte("bad")})
				wrErr = s.Append(1, 1, [][]byte{[]byte("e1")})
				close(metaDone)
				return nil
			}
		})
		<-syncEntered
		synctest.Wait()
		// Worker 1 is now blocked inside gate.Fail draining worker 0's fsync.
		// It must not hold mu there: a worker that waits for a sync.Mutex is
		// not durably blocked, so synctest.Wait would not return.
		if !s.locks.mu.TryLock() {
			close(startMeta)
			relOnce()
			_ = w.Wait()
			t.Fatal("mu held while gate.Fail waits for the in-flight fsync")
		}
		s.locks.mu.Unlock()
		close(startMeta)
		synctest.Wait()
		select {
		case <-metaDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("Len, Root, or Append blocked behind gate.Fail during in-flight fsync")
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if gotLen != 1 || !rootOK || gotRoot.End != 1 {
			t.Fatalf("Len=%d Root=(%d,%t), want 1, (1,true)", gotLen, gotRoot.End, rootOK)
		}
		if badErr == nil || wrErr == nil {
			t.Fatalf("Append on broken Store = %v and %v, want the error that broke it", badErr, wrErr)
		}
	})
}

// TestWaitCondBroadcastWakesBothLogicalLocks ensures unlockSyncing calls
// Broadcast rather than Signal when a waiter for reclaiming sits ahead of a
// waiter for syncing on waitCond (M14).
func TestWaitCondBroadcastWakesBothLogicalLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blockCopy, blockSync atomic.Bool
		copyEntered := make(chan struct{})
		releaseCopy := make(chan struct{})
		syncEntered := make(chan struct{})
		releaseSync := make(chan struct{})
		copyEnterOnce := sync.OnceFunc(func() { close(copyEntered) })
		copyRelOnce := sync.OnceFunc(func() { close(releaseCopy) })
		syncEnterOnce := sync.OnceFunc(func() { close(syncEntered) })
		syncRelOnce := sync.OnceFunc(func() { close(releaseSync) })
		defer copyRelOnce()
		defer syncRelOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
					if blockCopy.CompareAndSwap(true, false) {
						copyEnterOnce()
						<-releaseCopy
					}
					return base.ReadAt(p, off)
				}}, nil
			},
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil || !strings.Contains(name, formatNumber(2)) {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if blockSync.CompareAndSwap(true, false) {
						syncEnterOnce()
						<-releaseSync
					}
					return base.Sync()
				}}, nil
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 32 + 10*18})
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		if err := errors.Join(
			s.Append(1, 0, evs),
			s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}),
			s.Sync(),
			s.Append(2, 0, [][]byte{[]byte("f0")}),
		); err != nil {
			t.Fatal(err)
		}

		blockCopy.Store(true)
		blockSync.Store(true)
		reclaim2Started := make(chan struct{})
		startSync2 := make(chan struct{})
		sync2Done := make(chan struct{})
		var errs [4]error
		w := testworkers.Start(4, func(i int) error {
			switch i {
			case 0:
				errs[0] = s.Reclaim(4, 1<<62)
			case 1:
				<-copyEntered
				errs[1] = s.Sync()
			case 2:
				<-syncEntered
				close(reclaim2Started)
				errs[2] = s.Reclaim(4, 1<<62)
			default:
				<-startSync2
				errs[3] = s.Sync()
				close(sync2Done)
			}
			return nil
		})
		<-reclaim2Started
		synctest.Wait()
		close(startSync2)
		synctest.Wait()
		syncRelOnce()
		synctest.Wait()
		select {
		case <-sync2Done:
		default:
			copyRelOnce()
			_ = w.Wait()
			t.Fatal("second Sync stayed asleep when unlockSyncing woke a reclaiming waiter first (Signal instead of Broadcast)")
		}
		copyRelOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		for i, err := range errs {
			if err != nil {
				t.Fatalf("worker %d: %v", i, err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestCloseWaitsForReclaimDuringCompactionCopy ensures Close waits on
// reclaiming while Reclaim copies a compaction file without holding syncing
// (M09).
func TestCloseWaitsForReclaimDuringCompactionCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blockCopy atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
					return f, err
				}
				return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
					if blockCopy.CompareAndSwap(true, false) {
						enterOnce()
						<-release
					}
					return base.ReadAt(p, off)
				}}, nil
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 32 + 10*18})
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		if err := errors.Join(
			s.Append(1, 0, evs),
			s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}),
			s.Sync(),
		); err != nil {
			t.Fatal(err)
		}
		blockCopy.Store(true)
		closeDone := make(chan struct{})
		var reclErr, closeErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				reclErr = s.Reclaim(4, 1<<62)
				return nil
			}
			<-entered
			closeErr = s.Close()
			close(closeDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-closeDone:
			relOnce()
			_ = w.Wait()
			t.Fatal("Close returned while Reclaim was blocked in compaction copy")
		default:
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if reclErr != nil || closeErr != nil {
			t.Fatalf("Reclaim=%v Close=%v, want nil", reclErr, closeErr)
		}
		if s.meta.streams[1].segments[0].file.gen != 1 {
			t.Fatal("Reclaim did not finish compacting before Close")
		}
	})
}

// TestDropAndRecreateBeforeOpenCompactionSkipsJob covers the first directory
// check in openCompaction without forging state (F6, M24).
func TestDropAndRecreateBeforeOpenCompactionSkipsJob(t *testing.T) {
	var s *Store
	var fired atomic.Bool
	mem := vfs.NewMem()
	s = mustOpenMem(t, mem, Options{
		SegmentSize: 32 + 10*18,
		Timeline: LiveTimeline{
			Now: func() time.Duration { return 0 },
			FreeSpace: func() (opt.Val[uint64], error) {
				if fired.CompareAndSwap(true, false) {
					if err := s.Delete(1, 5, true, false, nil); err != nil {
						return opt.None[uint64](), err
					}
					if err := s.Append(1, 0, [][]byte{[]byte("new0")}); err != nil {
						return opt.None[uint64](), err
					}
				}
				return opt.None[uint64](), nil
			},
		},
	})
	var evs [][]byte
	for i := range 12 {
		evs = append(evs, fmt.Appendf(nil, "%02d", i))
	}
	if err := errors.Join(
		s.Append(1, 0, evs),
		s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}),
		s.Sync(),
	); err != nil {
		t.Fatal(err)
	}
	fired.Store(true)
	if _, err := s.Maintain(4, 5); err != nil {
		t.Fatalf("Maintain: %v", err)
	}
	names, err := mem.List(filepath.Join("streams", formatNumber(1)))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if strings.HasSuffix(name, tmpSuffix) {
			t.Fatalf("openCompaction wrote tmp file %s in recreated stream directory", name)
		}
	}
	if got := scanAll(t, s, 1); !slices.Equal(got, []string{"new0"}) {
		t.Fatalf("new stream events = %q, want [new0]", got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestFailedRemovalClosesRemainingWriters verifies that a failure partway
// through execRemove still closes every remaining detached writer (M27).
func TestFailedRemovalClosesRemainingWriters(t *testing.T) {
	errClose := errors.New("writer close failed")
	for _, failAt := range []string{"close_tail", "remove_all"} {
		t.Run(failAt, func(t *testing.T) {
			var mu sync.Mutex
			closed := map[string]bool{}
			var now atomic.Int64
			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					f, err := base.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
						mu.Lock()
						closed[name] = true
						mu.Unlock()
						cerr := base.Close()
						if failAt == "close_tail" && strings.Contains(name, formatNumber(1)) {
							return errors.Join(errClose, cerr)
						}
						return cerr
					}}, nil
				},
				OnRemove: func(base vfs.FS, name string) error {
					if failAt == "remove_all" && strings.Contains(name, formatNumber(2)) {
						return errClose
					}
					return base.Remove(name)
				},
			}
			s := mustOpenMem(t, fsys, Options{
				SegmentSize: 32 + 2*18,
				Timeline:    LiveTimeline{Now: func() time.Duration { return time.Duration(now.Load()) }},
			})
			// Stream 1: clean tail stamped for rotation (closeTails).
			if err := errors.Join(
				s.Append(1, 0, [][]byte{[]byte("a0"), []byte("a1")}),
				s.Delete(1, 1, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}),
				s.Sync(),
			); err != nil {
				t.Fatal(err)
			}
			tailPath := s.meta.streams[1].segments[0].file.path
			// Stream 2 and 4: dropped streams with open dirty writers (dropStreams).
			if err := errors.Join(
				s.Append(2, 0, [][]byte{[]byte("b0")}),
				s.Delete(2, 2, true, false, nil),
				s.Append(4, 0, [][]byte{[]byte("d0")}),
				s.Delete(4, 2, true, false, nil),
			); err != nil {
				t.Fatal(err)
			}
			droppedFirstPath := func(entry droppedEntry) string {
				switch d := entry.(type) {
				case retainedDrop:
					return d.st.segments[0].file.path
				default:
					t.Fatalf("unexpected droppedEntry %T", entry)
					return ""
				}
			}
			drop2Path := droppedFirstPath(s.meta.dropped[0])
			drop4Path := droppedFirstPath(s.meta.dropped[1])
			// Stream 3: retired non-last segment with open dirty writer (dropSegs).
			if err := errors.Join(
				s.Append(3, 0, [][]byte{[]byte("c0"), []byte("c1"), []byte("c2")}),
				s.Delete(3, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}}),
			); err != nil {
				t.Fatal(err)
			}
			seg3Path := s.meta.streams[3].segments[0].file.path

			now.Store(int64(TailRotateAge))
			_, merr := s.Maintain(2, 1<<62)
			if !errors.Is(merr, errClose) || !errors.Is(merr, diskerr.ErrWriteFailed) {
				t.Fatalf("Maintain = %v, want errClose with ErrWriteFailed", merr)
			}
			if failAt == "close_tail" && !strings.Contains(merr.Error(), tailPath) {
				t.Errorf("Maintain = %v, want the path %s of the writer that failed to close", merr, tailPath)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, p := range []string{tailPath, drop2Path, drop4Path, seg3Path} {
				if !closed[p] {
					t.Errorf("detached writer %s was not closed after failure at %s", p, failAt)
				}
			}
		})
	}
}
