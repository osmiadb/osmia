package engine

import (
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// owner plays the part of the owner of the engine in a bubble: a goroutine
// that runs the steps each time the engine wakes it. While gate is not
// closed, the goroutine waits for it before it runs the steps, so that a
// test holds a memtable that waits for its flush.
type owner struct {
	wake chan struct{}
	gate chan struct{}
	stop atomic.Bool
	done chan struct{}
	// err is the error of the last step that failed. It is set before done
	// is closed.
	err error
}

func newOwner() *owner {
	return &owner{wake: make(chan struct{}, 1), gate: make(chan struct{}), done: make(chan struct{})}
}

// wakeUp is the function Wake of the engine. It does not wait.
func (o *owner) wakeUp() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// run runs the steps of e each time e wakes it, until stop.
func (o *owner) run(e *Engine) {
	defer close(o.done)
	for range o.wake {
		if o.stop.Load() {
			return
		}
		<-o.gate
		for {
			ran, err := e.Step()
			if err != nil {
				o.err = err
				return
			}
			if !ran {
				break
			}
		}
	}
}

// open lets the owner run its steps from now on.
func (o *owner) open() { close(o.gate) }

// end stops the goroutine of the owner, and waits for it. The gate must be
// open.
func (o *owner) end() {
	o.stop.Store(true)
	o.wakeUp()
	<-o.done
}

// returned reports whether done is closed.
func returned(done chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func TestFlushWaitsForTheStepOfTheOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOwner()
		opts := options(vfs.NewMem(), testFixed(), nil)
		opts.Wake = o.wakeUp
		e, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		go o.run(e)
		mustWrite(t, e, "r1", set("a", "1"))
		mustWrite(t, e, "r2", set("b", "2"))
		var flushErr error
		flushed := make(chan struct{})
		go func() {
			flushErr = e.Flush()
			close(flushed)
		}()
		synctest.Wait()
		if returned(flushed) {
			t.Fatal("Flush returned before the owner ran the step")
		}
		o.open()
		synctest.Wait()
		if !returned(flushed) || flushErr != nil {
			t.Fatalf("after the step of the owner, Flush returned: %t, with %v", returned(flushed), flushErr)
		}
		if rec, _ := e.DurableApplied(); string(rec) != "r2" {
			t.Fatalf("after Flush, the durable applied record is %q, want r2", rec)
		}
		o.end()
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// fill writes batches into the active memtable until it is full.
func fill(t *testing.T, e *Engine, prefix string) {
	t.Helper()
	for i := 0; !e.versions.active.m.Full(); i++ {
		mustWrite(t, e, "", set(fmt.Sprintf("%s%04d", prefix, i), "value"))
	}
}

func TestAWriteDoesNotWaitWhileAMemtableWaitsForItsFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOwner()
		f := testFixed()
		f.MemtableSize = 8 << 10
		opts := options(vfs.NewMem(), f, nil)
		opts.Wake = o.wakeUp
		e, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		go o.run(e)
		fill(t, e, "a")
		mustWrite(t, e, "", set("b", "1")) // freezes the full memtable
		fill(t, e, "c")
		full := e.versions.active
		// Write on a full active memtable returns immediately while a frozen
		// memtable awaits flush, and records a deferred freeze.
		if err := e.Write(nil, []byte("last"), nil); err != nil {
			t.Fatalf("Write failed while frozen memtable waited: %v", err)
		}
		e.versions.mu.Lock()
		wanted := e.versions.freezeWanted
		e.versions.mu.Unlock()
		if !wanted {
			t.Fatal("expected deferred freezeWanted = true")
		}
		o.open()
		synctest.Wait()
		if e.versions.frozen != nil && e.versions.frozen != full {
			t.Fatal("the deferred freeze froze another memtable than the full one")
		}
		if rec, _ := e.Applied(); string(rec) != "last" {
			t.Fatalf("the applied record is %q, want last", rec)
		}
		o.end()
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAMemtableWithTheMostRangeDeletionsDoesNotWaitWhileFrozenFlushes writes a
// batch with a delete of a range, freezes it, holds the flush, and writes two
// batches past MemtableRangeDeletionsMax: both return immediately, and the
// grown active memtable flushes once the first flush finishes.
func TestAMemtableWithTheMostRangeDeletionsDoesNotWaitWhileFrozenFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOwner()
		f := testFixed()
		f.MemtableRangeDeletionsMax = 3
		opts := options(vfs.NewMem(), f, nil)
		opts.Wake = o.wakeUp
		e, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		go o.run(e)
		mustWrite(t, e, "r1", set("a", "1"), delRange("x", "y"))
		if e.versions.frozen != nil {
			t.Fatal("the memtable with a delete of a range froze before the next freeze")
		}
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		first := e.versions.frozen
		if first == nil {
			t.Fatal("Freeze did not freeze the memtable")
		}
		mustWrite(t, e, "r2", delRange("b", "c"), delRange("d", "e"), delRange("f", "g"), delRange("h", "i"), delRange("j", "k"))
		second := e.versions.active
		if second.m.RangeDeletions() != 5 || e.versions.frozen != first {
			t.Fatalf("the batch of 5 range deletions left %d in the active memtable, and the frozen memtable changed: %t", second.m.RangeDeletions(), e.versions.frozen != first)
		}
		if err := e.Write([]memtable.Op{set("z", "3")}, []byte("r3"), nil); err != nil {
			t.Fatalf("Write on memtable past range-deletion limit failed: %v", err)
		}
		if e.versions.active != second {
			t.Fatal("Write swapped active memtable while frozen memtable still waited")
		}
		o.open()
		synctest.Wait()
		if rec, _ := e.DurableApplied(); string(rec) != "r3" {
			t.Fatalf("the durable applied record is %q, want r3 after deferred freeze flushed", rec)
		}
		mustContain(t, e, map[string]string{"a": "1", "z": "3"})
		o.end()
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
