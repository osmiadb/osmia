//go:build osmiatest

package kv_test

// The failure tests of the store on the storage engine. Each fails one
// operation of the disk, the n-th of its class, for each n that the work of
// the test reaches. The tests run in bubbles of testing/synctest: a goroutine
// of the store that stays after the bubble ends fails the test. The stores
// run on an executor of backgroundtest, on a Virtual clock that the test
// moves.

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// nth is a vfs.Injector that fails the n-th operation of one class, from 1,
// while it is on. After the store broke, it records each operation that
// would change the disk: a write or a sync. The store breaks after the
// failure, when the goroutine that got the error tells it. A write of
// another goroutine can reach the disk between the two, and is not after
// the break.
type nth struct {
	mu    sync.Mutex
	on    bool
	class vfs.Class
	n     int
	seen  int
	// failed is true after the failure.
	failed bool
	// broken, when it is not nil, reports whether the store broke, and
	// later are the writes and syncs that reached the Fault after the break.
	broken func() bool
	later  []string
}

func (f *nth) inject(class vfs.Class, p string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if class != vfs.ClassRead && f.broken != nil && f.broken() {
		f.later = append(f.later, string(class)+" "+p)
	}
	if !f.on || class != f.class {
		return nil
	}
	f.seen++
	if f.seen == f.n {
		f.failed = true
		return syscall.EIO
	}
	return nil
}

func (f *nth) set(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.on = on
}

// watch sets the function that reports whether the store broke.
func (f *nth) watch(broken func() bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.broken = broken
}

// state returns the number of the operations of the class that it saw,
// whether one failed, and the writes and syncs after the break.
func (f *nth) state() (seen int, failed bool, later []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen, f.failed, append([]string(nil), f.later...)
}

// brokenCalls records the calls of OnBroken.
type brokenCalls struct {
	mu   sync.Mutex
	errs []error
	// then, when it is not nil, runs in each call of OnBroken, and its
	// errors are in thens.
	then  func() error
	thens []error
}

func (b *brokenCalls) on(err error) {
	b.mu.Lock()
	b.errs = append(b.errs, err)
	then := b.then
	b.mu.Unlock()
	if then != nil {
		terr := then()
		b.mu.Lock()
		b.thens = append(b.thens, terr)
		b.mu.Unlock()
	}
}

func (b *brokenCalls) all() []error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]error(nil), b.errs...)
}

// thenErrs returns the errors of the calls of then.
func (b *brokenCalls) thenErrs() []error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]error(nil), b.thens...)
}

// faultWork is the work of the failure tests: batches, flushes, merges, a
// delete of a range, a View, and reads of the files. It runs the background
// work of s on ex for a minute of v. It returns the first error of a call of
// the store.
func faultWork(t *testing.T, s *kv.EngineStore, ex *background.Executor, v *clock.Virtual) error {
	for round := range 3 {
		for i := range 60 {
			var b kv.Batch
			b.Set(fmt.Appendf(nil, "key %05d", i*3+round), bytes.Repeat([]byte{byte(round)}, 40))
			b.SetApplied(fmt.Appendf(nil, "batch %d %d", round, i))
			if err := s.Write(&b); err != nil {
				return err
			}
		}
		if err := s.Flush(); err != nil {
			return err
		}
	}
	view, err := s.View()
	if err != nil {
		return err
	}
	var b kv.Batch
	b.DeleteRange([]byte("key 00030"), []byte("key 00050"))
	if err := s.Write(&b); err != nil {
		return errors.Join(err, view.Close())
	}
	if err := view.Scan(nil, nil, func([]byte, []byte) error { return nil }); err != nil {
		return errors.Join(err, view.Close())
	}
	if err := view.Close(); err != nil {
		return err
	}
	if err := s.Flush(); err != nil {
		return err
	}
	backgroundtest.RunFor(t, ex, v, time.Minute)
	for i := range 60 {
		if _, _, err := s.Get(fmt.Appendf(nil, "key %05d", i*5)); err != nil {
			return err
		}
	}
	return s.Scan(nil, nil, func([]byte, []byte) error { return nil })
}

// waitVirtual waits for d of the virtual time of the bubble of the caller.
func waitVirtual(d time.Duration) {
	t := clock.NewTimer(clock.Real{}, d)
	<-t.C()
}

// faultRun is the result of one run of the work with the n-th operation of
// a class failing.
type faultRun struct {
	seen   int
	failed bool
}

// runFault runs the work on a store whose n-th operation of the class fails,
// in a bubble, and checks the store after the failure: OnBroken ran once,
// with no lock held, since it closes the store; every call returns the first
// error, Close too; and the hook of the breaks ran once, and no write or
// sync reached the disk after it started. The bubble fails the test when a
// goroutine of the store remains. It returns the error of a failed check.
func runFault(t *testing.T, class vfs.Class, n int) (run faultRun, failure error) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		failure = checkFault(t, class, n, &run)
	})
	return run, failure
}

// checkFault is the body of runFault in its bubble.
func checkFault(t *testing.T, class vfs.Class, n int, run *faultRun) error {
	inj := &nth{class: class, n: n}
	var (
		breaks   atomic.Int32
		breakErr atomic.Pointer[error]
	)
	kv.SetBreakHook(func(err error) {
		breaks.Add(1)
		breakErr.Store(&err)
	})
	defer kv.SetBreakHook(nil)
	fsys := vfs.NewFault(vfs.NewMem(), inj.inject)
	f := ownerFixed()
	calls := &brokenCalls{}
	var s *kv.EngineStore
	calls.then = func() error { return s.Close() }
	inj.set(true)
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	ex := backgroundtest.New(t, v)
	var err error
	s, err = kv.OpenWith(fsys, "kv", kv.Options{OnBroken: calls.on, Clock: v, Group: keyspace.Group, Executor: ex}, &f)
	if err != nil {
		run.seen, run.failed, _ = inj.state()
		if !run.failed {
			return fmt.Errorf("the open failed with no failure of the disk: %w", err)
		}
		return nil
	}
	inj.watch(func() bool { return breaks.Load() > 0 })
	workErr := faultWork(t, s, ex, v)
	ex.RunUntilQuiet()
	seen, failed, later := inj.state()
	run.seen, run.failed = seen, failed
	if !failed {
		if workErr != nil {
			return fmt.Errorf("the work failed with no failure of the disk: %w", workErr)
		}
		if n := breaks.Load(); n != 0 {
			return fmt.Errorf("with no failure of the disk, the hook of the breaks ran %d times", n)
		}
		return s.Close()
	}
	defer func() { _ = s.Close() }()
	errs := calls.all()
	if len(errs) != 1 {
		return fmt.Errorf("after the failure, OnBroken ran %d times, want once; the work returned %w", len(errs), workErr)
	}
	first := errs[0]
	mark := diskerr.ErrWriteFailed
	if class == vfs.ClassRead {
		mark = diskerr.ErrDataCorrupted
	}
	if !errors.Is(first, mark) || !errors.Is(first, syscall.EIO) {
		return fmt.Errorf("OnBroken got %w, want the failure with the mark %w", first, mark)
	}
	if workErr != nil && !errors.Is(workErr, first) && !errors.Is(workErr, kv.ErrClosed) {
		return fmt.Errorf("the work returned %w, want the first error %w", workErr, first)
	}
	if closes := calls.thenErrs(); len(closes) != 1 || !errors.Is(closes[0], first) {
		return fmt.Errorf("the Close that OnBroken made returned %w, want the first error %w", errors.Join(closes...), first)
	}
	var b kv.Batch
	b.Set([]byte("after"), nil)
	if err := s.Write(&b); !errors.Is(err, kv.ErrClosed) {
		return fmt.Errorf("a Write after the Close returned %w, want %w", err, kv.ErrClosed)
	}
	if n := breaks.Load(); n != 1 || !errors.Is(*breakErr.Load(), first) {
		return fmt.Errorf("after the failure, the hook of the breaks ran %d times, want once with the first error %w", n, first)
	}
	if len(later) > 0 {
		return fmt.Errorf("after the break, %d writes and syncs reached the disk: %s", len(later), strings.Join(later, ", "))
	}
	return nil
}

// TestAFailureAtEachPlaceBreaksTheStore fails the n-th write, sync, and read
// of the disk, for each n that the work reaches. The store breaks: OnBroken
// runs once, from the failure function of the task with no lock held, and
// may close the store; the calls return the first error; no write or sync reaches the disk
// after the break (SE-10); and no goroutine of the store remains.
func TestAFailureAtEachPlaceBreaksTheStore(t *testing.T) {
	for _, class := range []vfs.Class{vfs.ClassWrite, vfs.ClassSync, vfs.ClassRead} {
		t.Run(string(class), func(t *testing.T) {
			broke := 0
			n := 1
			for ; ; n++ {
				run, err := runFault(t, class, n)
				if err != nil {
					t.Fatalf("the failure of the operation %d of the class %s: %v", n, class, err)
				}
				if !run.failed {
					break
				}
				broke++
			}
			if broke < 10 {
				t.Fatalf("the work broke the store at %d places of the class %s, want 10 or more", broke, class)
			}
			t.Logf("the work broke the store at %d places of the class %s", broke, class)
		})
	}
}

// lateFS is a vfs.FS over a Fault. Once armed, the next rename that switches
// the manifest waits for a second of the time of the bubble before it reaches
// the Fault, and closes switching when its wait starts. A read that the Fault
// fails returns its error after readLate.
type lateFS struct {
	vfstest.HookFS
	armed     atomic.Bool
	switching chan struct{}
	// switched is true after the late rename reached the Fault.
	switched atomic.Bool
}

func newLateFS(fault *vfs.Fault, readLate time.Duration) *lateFS {
	l := &lateFS{switching: make(chan struct{})}
	l.HookFS = vfstest.HookFS{
		Base: fault,
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if !strings.HasSuffix(newname, ".manifest") || !l.armed.CompareAndSwap(true, false) {
				return base.Rename(oldname, newname)
			}
			close(l.switching)
			waitVirtual(time.Second)
			err := base.Rename(oldname, newname)
			l.switched.Store(true)
			return err
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{Base: f, OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
				n, err := base.ReadAt(p, off)
				if errors.Is(err, syscall.EIO) {
					waitVirtual(readLate)
				}
				return n, err
			}}, nil
		},
	}
	return l
}

// TestASwitchThatRunsWhenAReadFailsComesBeforeTheBreak fails a read of a Get
// while the stage switches the manifest at the end of a flush. The
// goroutine of the Get breaks the store at once, or after the switch reached
// the disk. In both orders, the switch comes before the break: no write or
// sync reaches the disk after the break (SE-10), and OnBroken runs once.
func TestASwitchThatRunsWhenAReadFailsComesBeforeTheBreak(t *testing.T) {
	for _, late := range []time.Duration{0, 2 * time.Second} {
		t.Run(fmt.Sprintf("the read returns its error after %s", late), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inj := &nth{class: vfs.ClassRead, n: 1}
				fsys := newLateFS(vfs.NewFault(vfs.NewMem(), inj.inject), late)
				calls := &brokenCalls{}
				f := ownerFixed()
				// With no cache of blocks, each Get reads its block from the
				// disk.
				f.BlockCacheSize = 0
				first, _, _ := openOwned(t, fsys, f, nil)
				writeKeys(t, first, 0, 50)
				if err := first.Close(); err != nil {
					t.Fatal(err)
				}
				s, ex, _ := openOwnedBroken(t, fsys, f, calls.on)
				inj.watch(func() bool { return s.Broken() != nil })
				// The first Get opens the data file, so that the Get with the
				// failed read reads only a block, and waits with no lock held.
				if _, _, err := s.Get([]byte("key 00003")); err != nil {
					t.Fatal(err)
				}
				writeKeys(t, s, 50, 50)
				fsys.armed.Store(true)
				if err := s.Freeze(); err != nil {
					t.Fatal(err)
				}
				<-fsys.switching
				inj.set(true)
				_, _, err := s.Get([]byte("key 00003"))
				if !errors.Is(err, diskerr.ErrDataCorrupted) {
					t.Fatalf("the Get with a failed read returned %v, want corrupted data", err)
				}
				// The stage ends after the late switch, and the task reports the
				// break.
				ex.RunUntilQuiet()
				if !fsys.switched.Load() {
					t.Fatal("the switch of the manifest did not reach the disk")
				}
				if _, _, later := inj.state(); len(later) > 0 {
					t.Fatalf("after the break, %d writes and syncs reached the disk: %s", len(later), strings.Join(later, ", "))
				}
				if errs := calls.all(); len(errs) != 1 || !errors.Is(errs[0], err) {
					t.Fatalf("OnBroken got %v, want the error of the read once", errs)
				}
			})
		})
	}
}

// TestAFailedReadOnAnIdleStoreReachesTheTask breaks the store with a read
// of a View, with no Write after it. The task of the store hears of the
// break from the goroutine of the read, and its failure function calls
// OnBroken (EL-3).
func TestAFailedReadOnAnIdleStoreReachesTheTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inj := &nth{class: vfs.ClassRead, n: 1}
		fsys := vfs.NewFault(vfs.NewMem(), inj.inject)
		calls := &brokenCalls{}
		f := ownerFixed()
		first, _, _ := openOwned(t, fsys, f, nil)
		writeKeys(t, first, 0, 50)
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		s, ex, _ := openOwnedBroken(t, fsys, f, calls.on)
		v := view(t, s)
		ex.RunUntilQuiet()
		inj.set(true)
		_, _, err := v.Get([]byte("key 00003"))
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("the Get with a failed read returned %v, want corrupted data", err)
		}
		ex.RunUntilQuiet()
		if errs := calls.all(); len(errs) != 1 || !errors.Is(errs[0], err) {
			t.Fatalf("after the failed read, OnBroken got %v, want the error of the read once", errs)
		}
		if err := s.Close(); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("Close returned %v, want the first error", err)
		}
	})
}

// TestAWaitingFlushAndWriteAfterBreakReturnTheFirstError makes a Flush wait
// for a flush that has no room (while a Write returns immediately), and breaks
// the store with a failed read. The waiting Flush and a Write after the break
// both return the first error.
func TestAWaitingFlushAndWriteAfterBreakReturnTheFirstError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inj := &nth{class: vfs.ClassRead, n: 1}
		space := newSpaceFS(1 << 40)
		f := ownerFixed()
		f.MemtableSize = 16 << 10
		calls := &brokenCalls{}
		fsys := vfs.NewFault(space, inj.inject)
		first, _, _ := openOwned(t, fsys, f, nil)
		writeKeys(t, first, 0, 20)
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		s, ex, _ := openOwnedBroken(t, fsys, f, calls.on)
		space.set(0)
		i := 1000
		for stats(t, s).WriteBufferBytes < 2*f.MemtableSize {
			writeKeys(t, s, i, 1)
			i++
		}
		var b kv.Batch
		b.Set([]byte("nowait"), nil)
		if err := s.Write(&b); err != nil {
			t.Fatalf("Write while flush has no room returned %v, want nil", err)
		}
		flushed := make(chan error, 1)
		go func() { flushed <- s.Flush() }()
		synctest.Wait()
		inj.set(true)
		_, _, err := s.Get([]byte("key 00003"))
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("the Get with a failed read returned %v, want corrupted data", err)
		}
		if ferr := <-flushed; !errors.Is(ferr, err) {
			t.Errorf("the waiting Flush returned %v, want the first error %v", ferr, err)
		}
		if werr := s.Write(&b); !errors.Is(werr, err) {
			t.Errorf("Write after break returned %v, want the first error %v", werr, err)
		}
		if cerr := s.Close(); !errors.Is(cerr, err) {
			t.Errorf("Close returned %v, want the first error", cerr)
		}
		ex.RunUntilQuiet()
		if errs := calls.all(); len(errs) != 1 {
			t.Errorf("OnBroken ran %d times, want once", len(errs))
		}
	})
}

// TestTheFailureTestFindsAStoreThatDoesNotReport turns on the deliberate
// defect that makes the task of the store end after a break without
// OnBroken. The check of the failure test reports it.
func TestTheFailureTestFindsAStoreThatDoesNotReport(t *testing.T) {
	kv.SetSkipReport(true)
	t.Cleanup(func() { kv.SetSkipReport(false) })
	run, err := runFault(t, vfs.ClassSync, 10)
	if !run.failed || err == nil || !strings.Contains(err.Error(), "OnBroken ran 0 times") {
		t.Fatalf("the failure test with the defect returned %v, want the report of no call of OnBroken", err)
	}
}

// TestAFailedStepOfTheTaskReportsTheBreak makes the merge of level 0, a step
// of the task, fail to open a data file: the hook of the steps turns the
// failure on when the merge starts. The step breaks the store, and the
// failure function of the task calls OnBroken once with the error. Each
// call after it returns the error, Close too, which calls OnBroken no more.
func TestAFailedStepOfTheTaskReportsTheBreak(t *testing.T) {
	fsys := newFailingFS()
	kv.SetStepHook(func(kind string) {
		if kind == kv.StepKindNames[1] {
			fsys.open.Store(true)
		}
	})
	t.Cleanup(func() { kv.SetStepHook(nil) })
	var broken brokenLog
	s, ex, v := openOwnedBroken(t, fsys, ownerFixed(), broken.on)
	writeKeys(t, s, 0, 100)
	flush(t, s)
	writeKeys(t, s, 50, 100)
	flush(t, s)
	backgroundtest.RunFor(t, ex, v, time.Minute)
	errs := broken.all()
	if len(errs) != 1 || !errors.Is(errs[0], diskerr.ErrDataCorrupted) || !errors.Is(errs[0], syscall.EIO) {
		t.Fatalf("after the failed merge, OnBroken got %v, want the failed read once", errs)
	}
	if !fsys.open.Load() {
		t.Fatal("the merge of level 0 did not start")
	}
	var b kv.Batch
	b.Set([]byte("after"), nil)
	if err := s.Write(&b); !errors.Is(err, errs[0]) {
		t.Errorf("Write after the break = %v, want the first error", err)
	}
	if err := s.Close(); !errors.Is(err, errs[0]) {
		t.Errorf("Close = %v, want the first error", err)
	}
	if got := broken.all(); len(got) != 1 {
		t.Errorf("after Close, OnBroken ran %d times, want once", len(got))
	}
}
