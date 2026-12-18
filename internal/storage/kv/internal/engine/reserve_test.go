package engine

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// TestTheFlushOfABatchCallsItsFunctionOnceAfterTheManifest inserts batches
// with a function for their durability: each function runs once, at the
// flush of the memtable of its batch, after the manifest holds the batch, and
// and not again. A batch that Insert refused gives its function to no one.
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
	if err := r.m.m.Insert(e.seq+1, []memtable.Op{set("x", "1")}); err != nil {
		t.Fatal(err)
	}
	e.seq++
	if err := r.Insert([]memtable.Op{set("a", "1")}, nil, nil); err == nil || e.fs.Err() == nil {
		t.Fatalf("Insert into a full memtable = %v with the engine error %v, want a defect that breaks the engine", err, e.fs.Err())
	}
	if b.count() != 1 {
		t.Errorf("OnBroken ran %d times, want once", b.count())
	}
}
