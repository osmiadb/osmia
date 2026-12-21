package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// TestTheFlushOfABatchCallsItsFunctionOnceAfterTheManifest inserts batches
// with a function for their durability: each function runs once, at the
// flush of the memtable of its batch, after the manifest holds the batch, and
// not again. A batch that Insert refused gives its function to no one.
func TestTheFlushOfABatchCallsItsFunctionOnceAfterTheManifest(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	calls := map[string]int{}
	durableAt := map[string]uint64{}
	insert := func(name string, ops ...memtable.Op) error {
		r, err := e.ReserveWrite()
		if err != nil {
			t.Fatal(err)
		}
		return r.Insert(ops, nil, func() {
			calls[name]++
			_, durableAt[name] = e.Batches()
		})
	}
	if err := insert("a", set("a", "1")); err != nil {
		t.Fatal(err)
	}
	if err := insert("long", set(strings.Repeat("k", base.MaxKeySize+1), "1")); err == nil {
		t.Fatal("Insert took a batch with a key past the largest key")
	}
	if err := insert("b", set("b", "1")); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 0 {
		t.Fatalf("the functions %v ran before a flush", calls)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if err := insert("c", set("c", "1")); err != nil {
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

// TestAReservationKeepsItsRoom holds a Reservation while a Freeze asks for a
// freeze: the active memtable stays, Insert takes the batch, and the freeze
// runs at the end of the Reservation. Release ends a Reservation with no
// batch, so that the next write goes on, and does nothing after Insert.
func TestAReservationKeepsItsRoom(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"))
	r, err := e.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	if p, err := e.Plan(); err != nil || p.Frozen {
		t.Fatalf("Plan while a Reservation is open = %+v, %v, want no frozen memtable", p, err)
	}
	if err := r.Insert([]memtable.Op{set("b", "1")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	r.Release()
	if p, err := e.Plan(); err != nil || !p.Frozen {
		t.Fatalf("Plan after the Reservation = %+v, %v, want the frozen memtable", p, err)
	}
	r, err = e.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	r.Release()
	r.Release()
	if err := r.Insert([]memtable.Op{set("c", "1")}, nil, nil); err == nil {
		t.Error("Insert of a Reservation that Release ended took the batch")
	}
	mustWrite(t, e, "", set("d", "1"))
	mustSteps(t, e)
	mustContain(t, e, map[string]string{"a": "1", "b": "1", "d": "1"}, "c")
}

// TestInsertIntoAFullMemtableBreaksTheEngineWithNoWait fills the active
// memtable behind an open Reservation, as only a defect could: Insert does
// not wait for a flush, and breaks the engine with the defect.
func TestInsertIntoAFullMemtableBreaksTheEngineWithNoWait(t *testing.T) {
	f := testFixed()
	f.MemtableSize = 1
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), f, b))
	r, err := e.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.m.m.Insert(e.versions.seq+1, []memtable.Op{set("x", "1")}); err != nil {
		t.Fatal(err)
	}
	e.versions.seq++
	if err := r.Insert([]memtable.Op{set("a", "1")}, nil, nil); err == nil || e.fs.Err() == nil {
		t.Fatalf("Insert into a full memtable = %v with the engine error %v, want a defect that breaks the engine", err, e.fs.Err())
	}
	if b.count() != 1 {
		t.Errorf("OnBroken ran %d times, want once", b.count())
	}
}

// TestInsertAfterABreakTakesNoBatch breaks the engine while a Reservation is
// open: Insert returns the error of the break, takes no part of the batch,
// keeps no function for its durability, and ends the Reservation, so that
// the next write returns the error too, with no wait.
func TestInsertAfterABreakTakesNoBatch(t *testing.T) {
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), b))
	mustWrite(t, e, "", set("a", "1"))
	r, err := e.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	disk := errors.New("the disk failed")
	if err := e.fs.Fail(disk); !errors.Is(err, disk) {
		t.Fatalf("the break = %v, want the error of the disk", err)
	}
	called := false
	if err := r.Insert([]memtable.Op{set("b", "1")}, []byte("rec"), func() { called = true }); !errors.Is(err, disk) {
		t.Fatalf("Insert after the break = %v, want the error of the break", err)
	}
	if e.versions.seq != 1 || r.m.m.Last() != 1 || len(r.m.onDurable) != 0 || e.versions.writing || string(e.versions.applied) != "" {
		t.Errorf("after the refused Insert the engine has the batch %d, the memtable the batch %d, %d functions, writing %t, and the record %q, want the batch 1, no function, no write, and no record",
			e.versions.seq, r.m.m.Last(), len(r.m.onDurable), e.versions.writing, e.versions.applied)
	}
	if !e.Unflushed() {
		t.Error("Unflushed is false while the batch 1 is not durable")
	}
	if _, err := e.ReserveWrite(); !errors.Is(err, disk) {
		t.Errorf("ReserveWrite after the refused Insert = %v, want the error of the break", err)
	}
	if called {
		t.Error("the engine called the function of the refused batch")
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
	r, err := e.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	var durable uint64
	var inDurable, ran bool
	if err := r.Insert([]memtable.Op{set("a", "1")}, nil, func() {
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
