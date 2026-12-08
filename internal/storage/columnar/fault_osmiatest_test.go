//go:build osmiatest

package columnar

import (
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
