package engine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// TestTheFlushOfABatchCallsItsFunctionOnceAfterTheManifest writes batches with
// a function for their durability: each function runs once, at the flush of
// the memtable of its batch, after the manifest holds the batch, and not
// again. A batch that Write refused gives its function to no one.
func TestTheFlushOfABatchCallsItsFunctionOnceAfterTheManifest(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	calls := map[string]int{}
	durableAt := map[string]uint64{}
	write := func(name string, ops ...memtable.Op) error {
		return e.Write(ops, nil, func() {
			calls[name]++
			_, durableAt[name] = e.Batches()
		})
	}
	if err := write("a", set("a", "1")); err != nil {
		t.Fatal(err)
	}
	if err := write("long", set(strings.Repeat("k", base.MaxKeySize+1), "1")); err == nil {
		t.Fatal("Write took a batch with a key past the largest key")
	}
	if err := write("b", set("b", "1")); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 0 {
		t.Fatalf("the functions %v ran before a flush", calls)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if err := write("c", set("c", "1")); err != nil {
		t.Fatal(err)
	}
	mustSteps(t, e)
	if want := map[string]int{"a": 1, "b": 1}; len(calls) != len(want) || calls["a"] != 1 || calls["b"] != 1 {
		t.Fatalf("after the flush of the first memtable the functions ran %v times, want %v", calls, want)
	}
	if durableAt["a"] < 2 || durableAt["b"] < 2 {
		t.Errorf("the functions ran with the durable batches %v, want the manifest to hold the batch 2", durableAt)
	}
	mustFlush(t, e)
	if calls["c"] != 1 || calls["a"] != 1 || calls["long"] != 0 {
		t.Errorf("after the second flush the functions ran %v times, want a, b, and c once and long never", calls)
	}
}

// TestWriteAfterABreakTakesNoBatch breaks the engine and calls Write: Write
// returns the error of the break, takes no part of the batch, and keeps no
// function for its durability.
func TestWriteAfterABreakTakesNoBatch(t *testing.T) {
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), b))
	mustWrite(t, e, "", set("a", "1"))
	disk := errors.New("the disk failed")
	if err := e.fs.Fail(disk); !errors.Is(err, disk) {
		t.Fatalf("the break = %v, want the error of the disk", err)
	}
	called := false
	if err := e.Write([]memtable.Op{set("b", "1")}, []byte("rec"), func() { called = true }); !errors.Is(err, disk) {
		t.Fatalf("Write after the break = %v, want the error of the break", err)
	}
	if e.versions.seq != 1 || e.versions.active.m.Last() != 1 || len(e.versions.active.onDurable) != 0 || e.versions.writing || string(e.versions.applied) != "" {
		t.Errorf("after the refused Write the engine has the batch %d, the memtable the batch %d, %d functions, writing %t, and the record %q, want the batch 1, no function, no write, and no record",
			e.versions.seq, e.versions.active.m.Last(), len(e.versions.active.onDurable), e.versions.writing, e.versions.applied)
	}
	if !e.Unflushed() {
		t.Error("Unflushed is false while the batch 1 is not durable")
	}
	if called {
		t.Error("the engine called the function of the refused batch")
	}
}

// TestAFreezeDuringAWriteWaitsForItsEnd calls Freeze from the clock of the
// engine, which a Write with a range deletion reads after it took the active
// memtable: the memtable stays active for the batch, and is frozen when Write
// returns.
func TestAFreezeDuringAWriteWaitsForItsEnd(t *testing.T) {
	o := options(vfs.NewMem(), testFixed(), nil)
	live := testTimeline(NewTestClock())
	now := live.Now
	var e *Engine
	armed, frozenInside := false, false
	live.Now = func() time.Duration {
		if armed {
			armed = false
			if err := e.Freeze(); err != nil {
				t.Errorf("Freeze inside Write: %v", err)
			}
			frozenInside = e.versions.frozen != nil
		}
		return now()
	}
	o.Timeline = live
	e = mustOpen(t, o)
	mustWrite(t, e, "", set("a", "1"))
	armed = true
	if err := e.Write([]memtable.Op{memtable.DeleteRange(base.Range{Lower: []byte("b"), Upper: base.UpperAt([]byte("c"))})}, nil, nil); err != nil {
		t.Fatalf("Write = %v, want no error", err)
	}
	if armed {
		t.Fatal("Write did not read the clock of the engine")
	}
	if frozenInside {
		t.Error("Freeze froze the memtable while a Write inserted into it")
	}
	if e.versions.frozen == nil || e.versions.frozen.m.Last() != 2 {
		t.Error("after Write the memtable with the batch 2 is not frozen")
	}
}

// TestUnflushedHoldsUntilTheFlushEndsItsCalls looks at Unflushed from the
// function of a batch, which the flush calls after Batches reports the
// batch durable: Unflushed is still true there, and in AfterFlush, and is
// false after the flush.
func TestUnflushedHoldsUntilTheFlushEndsItsCalls(t *testing.T) {
	o := options(vfs.NewMem(), testFixed(), nil)
	var e *Engine
	var inAfterFlush bool
	o.AfterFlush = func(uint64) {
		inAfterFlush = e.versions.seq > e.versions.reported
	}
	e = mustOpen(t, o)
	var durable uint64
	var inDurable, ran bool
	if err := e.Write([]memtable.Op{set("a", "1")}, nil, func() {
		ran = true
		_, durable = e.Batches()
		inDurable = e.Unflushed()
	}); err != nil {
		t.Fatal(err)
	}
	if !e.Unflushed() {
		t.Fatal("Unflushed is false before the flush")
	}
	mustFlush(t, e)
	if !ran || durable != 1 {
		t.Fatalf("the function of the batch ran %t with the durable batch %d, want a run with the batch 1 durable", ran, durable)
	}
	if !inDurable || !inAfterFlush {
		t.Errorf("Unflushed while the flush calls the function of the batch = %t, and in AfterFlush = %t, want true", inDurable, inAfterFlush)
	}
	if e.Unflushed() {
		t.Error("Unflushed is true after the flush")
	}
}
