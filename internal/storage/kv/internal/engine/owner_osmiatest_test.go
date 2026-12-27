//go:build osmiatest

package engine

import (
	"errors"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestAWaitingFlushAndWriteAfterBreakReturnTheFirstError verifies that Write
// returns immediately while a frozen memtable waits, Flush waits and returns
// the first error when the flush fails, and Write after the break returns the
// first error. No goroutine of the engine remains.
func TestAWaitingFlushAndWriteAfterBreakReturnTheFirstError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOwner()
		f := testFixed()
		f.MemtableSize = 8 << 10
		d := newFaultDisk(vfs.NewMem(), vfs.ClassWrite, 1)
		b := &breaks{}
		opts := options(d.fs, f, b)
		opts.Wake = o.wakeUp
		e, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		go o.run(e)
		fill(t, e, "a")
		mustWrite(t, e, "", set("b", "1"))
		fill(t, e, "c")
		if err := e.Write(nil, []byte("last"), nil); err != nil {
			t.Fatalf("Write while frozen memtable waited = %v, want nil", err)
		}
		var flushErr error
		flushed := make(chan struct{})
		go func() {
			flushErr = e.Flush()
			close(flushed)
		}()
		synctest.Wait()
		if returned(flushed) {
			t.Fatal("Flush returned before the flush ran")
		}
		d.inj.set(true)
		o.open()
		synctest.Wait()
		<-o.done
		first := o.err
		if !errors.Is(first, diskerr.ErrWriteFailed) || !errors.Is(first, syscall.EIO) {
			t.Fatalf("the step of the owner = %v, want the failed write", first)
		}
		if !returned(flushed) || !errors.Is(flushErr, first) {
			t.Fatalf("after the break, Flush returned %t with %v, want the first error", returned(flushed), flushErr)
		}
		if werr := e.Write(nil, []byte("after"), nil); !errors.Is(werr, first) {
			t.Fatalf("Write after break = %v, want the first error %v", werr, first)
		}
		if b.count() != 1 {
			t.Fatalf("the owner heard of the break %d times, want once", b.count())
		}
		if err := e.Close(); !errors.Is(err, first) {
			t.Fatalf("Close after the break = %v, want the first error", err)
		}
	})
}
