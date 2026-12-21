//go:build osmiatest

package engine

import (
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestFlushReturnsTheBreakThatCameWhileItWaited holds the call of
// AfterFlush of the flush that a Flush waits for, and breaks the engine with
// a failed read of a Get then. The waiting Flush wakes at the break, and the
// hook holds it before it takes the lock again, while the flush ends and
// marks its batches reported. Flush returns the first error all the same.
func TestFlushReturnsTheBreakThatCameWhileItWaited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var failing, holding, holdWake atomic.Bool
		fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, _ string) error {
			if failing.Load() && class == vfs.ClassRead {
				return syscall.EIO
			}
			return nil
		})
		entered, release := make(chan struct{}), make(chan struct{})
		var b breaks
		o := options(fsys, testFixed(), &b)
		o.AfterFlush = func(uint64) {
			if holding.CompareAndSwap(true, false) {
				close(entered)
				<-release
			}
		}
		e := mustOpen(t, o)
		mustWrite(t, e, "r1", set("a", "1"), set("b", "2"))
		woke, resume := make(chan struct{}), make(chan struct{})
		setHook(t, &onWoken, func() {
			if holdWake.CompareAndSwap(true, false) {
				close(woke)
				<-resume
			}
		})
		holding.Store(true)
		flushed := make(chan error, 1)
		go func() { flushed <- e.Flush() }()
		synctest.Wait()
		stepped := make(chan error, 1)
		go func() {
			_, err := e.Step()
			stepped <- err
		}()
		<-entered
		holdWake.Store(true)
		failing.Store(true)
		if _, _, err := e.Get([]byte("a")); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Get with failed reads = %v, want the failed read", err)
		}
		<-woke
		close(release)
		stepErr := <-stepped
		if e.versions.reported < e.versions.seq {
			t.Fatalf("the flush reported the batch %d, want %d", e.versions.reported, e.versions.seq)
		}
		close(resume)
		err := <-flushed
		first := e.fs.Err()
		if first == nil || err == nil || !errors.Is(err, first) {
			t.Fatalf("Flush = %v after the break %v, want the first error (the step returned %v)", err, first, stepErr)
		}
	})
}
