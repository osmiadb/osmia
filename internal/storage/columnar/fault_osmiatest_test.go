//go:build osmiatest

package columnar

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// errInjected is the error of an operation that the test makes fail.
var errInjected = errors.New("injected")

// TestAFailedWriteOfAPartBreaksTheStore makes each kind of operation of a
// flush and of a step fail once, and checks that the operation returns an
// error with the mark of a failed write, that the Store breaks, and that
// no later operation of the Store reaches the disk.
func TestAFailedWriteOfAPartBreaksTheStore(t *testing.T) {
	for _, c := range []struct {
		name  string
		class vfs.Class
		step  bool
	}{
		{"a write of a flush", vfs.ClassWrite, false},
		{"a sync of a flush", vfs.ClassSync, false},
		{"a write of a merge", vfs.ClassWrite, true},
		{"a sync of a merge", vfs.ClassSync, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var armed, after atomic.Bool
			var reached []string
			fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
				if after.Load() && class != vfs.ClassRead {
					reached = append(reached, string(class)+" "+path)
				}
				if armed.Load() && class == c.class && strings.HasPrefix(path, "cols") {
					armed.Store(false)
					after.Store(true)
					return errInjected
				}
				return nil
			})
			e := newEnv(t, fsys)
			e.s.lim = smallLimits()
			for i := range 4 {
				e.mustApply(appendOf(1, "a", uint64(i)+1, testRow{time: micros(20000, int64(i))}))
				if c.step || i == 3 {
					if !c.step {
						armed.Store(true)
					}
					txn := e.s.Begin(e.lsn, e.at, false)
					err := txn.Finish(true)
					if err == nil {
						e.commit(txn)
						err = e.s.Sync()
					}
					if !c.step {
						if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errInjected) {
							t.Fatalf("the flush = %v, want a failed write", err)
						}
						break
					}
					if err != nil {
						t.Fatalf("flush: %v", err)
					}
					e.flushKV()
				}
			}
			if c.step {
				armed.Store(true)
				st, err := e.s.Plan(e.lsn)
				if err != nil || st == nil {
					t.Fatalf("Plan = %v, %v, want a merge", st, err)
				}
				err = st.Run()
				st.Release()
				if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errInjected) {
					t.Fatalf("the merge = %v, want a failed write", err)
				}
			}
			if err := e.s.Sync(); !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Errorf("Sync after the failure = %v, want the failed write", err)
			}
			txn := e.s.Begin(e.lsn+1, e.at, false)
			e.s.head.mem[dayKey{1, 20000}] = &memPart{timeIndex: 1, hasTenant: true, cols: []Column{{ID: 1, Kind: kindTimestamp}}, rows: []Row{{Tenant: "a", Time: micros(20000, 9), Value: appendField(nil, 1, timePayload(micros(20000, 9)))}}}
			e.s.head.memRows, e.s.head.memBytes = 1, 1
			if err := txn.Finish(true); !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Errorf("a flush after the failure = %v, want the failed write", err)
			}
			e.s.AfterFlush(1 << 40)
			if slices.ContainsFunc(reached, func(s string) bool { return !strings.Contains(s, ".tmp") }) {
				t.Errorf("after the failure, the Store reached the disk: %v", reached)
			}
			_ = e.s.Close()
		})
	}
}

// TestARemovalThatFailsBreaksTheStoreAndCallsOnBroken makes the removal of a
// part fail, and checks that the Store breaks and calls OnBroken once.
func TestARemovalThatFailsBreaksTheStoreAndCallsOnBroken(t *testing.T) {
	var armed atomic.Bool
	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if armed.Load() && class == vfs.ClassWrite && strings.HasSuffix(path, partSuffix) {
			return errInjected
		}
		return nil
	})
	e := newEnv(t, fsys)
	e.close()
	var broken []error
	s, err := Open(fsys, "cols", e.durable, Options{Pool: e.pool, OnBroken: func(err error) { broken = append(broken, err) }})
	if err != nil {
		t.Fatal(err)
	}
	e.s = s
	e.mustApply(appendOf(2, "", 1, testRow{time: micros(20000, 1)}))
	e.checkpoint()
	e.mustApply(logentry.ColumnarDelete{TableID: 2})
	armed.Store(true)
	e.flushKV()
	if len(broken) != 1 || !errors.Is(broken[0], diskerr.ErrWriteFailed) {
		t.Errorf("OnBroken got %v, want one failed write", broken)
	}
	if err := e.s.Sync(); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Errorf("Sync after the failure = %v, want the failed write", err)
	}
	_ = e.s.Close()
}

// TestBreakHookFiresOnceAndStopsDiskMutations checks that SetBreakHook runs
// once with the first breaking error and no disk mutation follows the hook.
func TestBreakHookFiresOnceAndStopsDiskMutations(t *testing.T) {
	var armed, broke atomic.Bool
	var afterBreak []string
	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if broke.Load() && class != vfs.ClassRead && strings.HasPrefix(path, "cols") {
			afterBreak = append(afterBreak, string(class)+" "+path)
		}
		if armed.Load() && class == vfs.ClassWrite && strings.HasPrefix(path, "cols") {
			armed.Store(false)
			return errInjected
		}
		return nil
	})

	var hookErrs []error
	SetBreakHook(func(err error) {
		broke.Store(true)
		hookErrs = append(hookErrs, err)
	})
	defer SetBreakHook(nil)

	e := newEnv(t, fsys)
	e.s.lim = smallLimits()
	e.mustApply(appendOf(1, "a", 1, testRow{time: micros(20000, 1)}))
	armed.Store(true)
	txn := e.s.Begin(e.lsn, e.at, false)
	err := txn.Finish(true)
	if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errInjected) {
		t.Fatalf("Finish = %v, want injected write failure", err)
	}
	if serr := e.s.Sync(); !errors.Is(serr, errInjected) {
		t.Errorf("Sync after break = %v, want %v", serr, errInjected)
	}
	e.s.AfterFlush(1 << 40)
	if len(hookErrs) != 1 || !errors.Is(hookErrs[0], errInjected) {
		t.Errorf("break hook got %v, want 1 error with %v", hookErrs, errInjected)
	}
	if len(afterBreak) != 0 {
		t.Errorf("disk mutations after break hook: %v", afterBreak)
	}
	_ = e.s.Close()
}

// TestConcurrentWriterStopsBeforeDiskAfterBreak forces a merge Step.Run() to
// hold an open .tmp partWriter while a concurrent Txn.Finish(true) flush hits
// an injected write failure and breaks the Store. Once SetBreakHook runs, no
// ClassWrite or ClassSync operation from the paused merge writer may reach the
// underlying vfs.FS.
func TestConcurrentWriterStopsBeforeDiskAfterBreak(t *testing.T) {
	var (
		mergeTmpPath  atomic.Value
		mergeCreated  atomic.Bool
		pauseArmed    atomic.Bool
		pausedOnce    atomic.Bool
		failFlush     atomic.Bool
		broke         atomic.Bool
		breakCount    atomic.Int32
		mu            sync.Mutex
		afterBreak    []string
	)
	mergePaused := make(chan struct{})
	releaseMerge := make(chan struct{})
	brokeCh := make(chan struct{})

	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, path string) error {
		if broke.Load() && (class == vfs.ClassWrite || class == vfs.ClassSync) && strings.HasPrefix(path, "cols") {
			mu.Lock()
			afterBreak = append(afterBreak, string(class)+" "+path)
			mu.Unlock()
		}
		mt, _ := mergeTmpPath.Load().(string)
		if mt != "" && path == mt && class == vfs.ClassWrite {
			mergeCreated.Store(true)
		}
		if pauseArmed.Load() && mergeCreated.Load() && class == vfs.ClassRead && strings.HasSuffix(path, partSuffix) {
			if pausedOnce.CompareAndSwap(false, true) {
				close(mergePaused)
				<-releaseMerge
			}
		}
		if failFlush.Load() && class == vfs.ClassWrite && strings.HasSuffix(path, tempSuffix) && path != mt {
			failFlush.Store(false)
			return errInjected
		}
		return nil
	})

	SetWriterHook(func(path, kind string) {
		if kind == "merge" {
			mergeTmpPath.Store(path)
		}
	})
	defer SetWriterHook(nil)

	SetBreakHook(func(error) {
		broke.Store(true)
		if breakCount.Add(1) == 1 {
			close(brokeCh)
		}
	})
	defer SetBreakHook(nil)

	e := newEnv(t, fsys)
	e.s.lim = smallLimits()
	e.s.lim.rowGroupRows = 1
	// Flush two parts on untented table 2 with two row groups each so Step.Run()
	// creates mergeTmp on the first row and then reads another chunk from disk
	// before writing the remaining row groups, footer, and sync.
	for p := range 2 {
		base := int64(p * 10)
		e.mustApply(appendOf(2, "", uint64(base+1), testRow{time: micros(20000, base+1)}, testRow{time: micros(20000, base+2)}))
		e.checkpoint()
	}
	// Drop cached chunks so the merge reads the second row group from vfs.FS.
	e.pool.cache.dropFile(e.s.head.parts[dayKey{2, 20000}][0].Name())
	e.pool.cache.dropFile(e.s.head.parts[dayKey{2, 20000}][1].Name())

	st, err := e.s.Plan(e.lsn)
	if err != nil || st == nil {
		t.Fatalf("Plan = %v, %v, want a merge step", st, err)
	}
	defer st.Release()

	// Stage one MemPart row for the concurrent foreground flush.
	e.mustApply(appendOf(2, "", 100, testRow{time: micros(20000, 100)}))
	txn := e.s.Begin(e.lsn, e.at, false)

	pauseArmed.Store(true)
	calls := testworkers.Start(2, func(i int) error {
		if i == 0 {
			err := st.Run()
			if !errors.Is(err, diskerr.ErrWriteFailed) {
				return fmt.Errorf("merge Step.Run = %w, want ErrWriteFailed", err)
			}
			return nil
		}
		<-mergePaused
		failFlush.Store(true)
		err := txn.Finish(true)
		if !errors.Is(err, diskerr.ErrWriteFailed) || !errors.Is(err, errInjected) {
			close(releaseMerge)
			return fmt.Errorf("flush Txn.Finish = %w, want injected ErrWriteFailed", err)
		}
		<-brokeCh
		close(releaseMerge)
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := breakCount.Load(); got != 1 {
		t.Errorf("SetBreakHook fired %d times, want 1", got)
	}
	mu.Lock()
	leaked := slices.Clone(afterBreak)
	mu.Unlock()
	if len(leaked) != 0 {
		t.Errorf("disk mutations reached vfs.FS after SetBreakHook: %v", leaked)
	}
	_ = e.s.Close()
}
