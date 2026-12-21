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

func TestAWriteWaitsWhileAMemtableWaitsForItsFlush(t *testing.T) {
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
		var writeErr error
		written := make(chan struct{})
		go func() {
			writeErr = e.Write(nil, []byte("last"))
			close(written)
		}()
		synctest.Wait()
		if returned(written) {
			t.Fatal("a Write on a full memtable returned while a memtable waited for its flush")
		}
		o.open()
		synctest.Wait()
		if !returned(written) || writeErr != nil {
			t.Fatalf("after the flush, the Write returned: %t, with %v", returned(written), writeErr)
		}
		if e.versions.frozen != nil && e.versions.frozen != full {
			t.Fatal("the Write froze another memtable than the full one")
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

// TestAMemtableWithTheMostRangeDeletionsFreezesBeforeTheNextWrite writes a
// batch with a delete of a range, which does not freeze its memtable, and
// freezes it. It holds that frozen memtable, which waits for its flush, and
// writes one batch with more
// range deletions than MemtableRangeDeletionsMax into the active memtable:
// the batch goes in whole. The next Write waits for the flush, and goes into
// a new memtable after the freeze at its end.
func TestAMemtableWithTheMostRangeDeletionsFreezesBeforeTheNextWrite(t *testing.T) {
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
		var writeErr error
		written := make(chan struct{})
		go func() {
			writeErr = e.Write([]memtable.Op{set("z", "3")}, []byte("r3"))
			close(written)
		}()
		synctest.Wait()
		if returned(written) {
			t.Fatal("a Write on a memtable with the most range deletions returned while a memtable waited for its flush")
		}
		o.open()
		synctest.Wait()
		if !returned(written) || writeErr != nil {
			t.Fatalf("after the flush, the Write returned: %t, with %v", returned(written), writeErr)
		}
		if e.versions.active == second || e.versions.active.m.Last() != 3 {
			t.Fatal("the Write did not go into a new memtable")
		}
		if rec, _ := e.DurableApplied(); string(rec) != "r2" {
			t.Fatalf("the durable applied record is %q, want r2: the memtable with the most range deletions was not flushed", rec)
		}
		mustContain(t, e, map[string]string{"a": "1", "z": "3"})
		o.end()
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
