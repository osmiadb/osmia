//go:build osmiatest

package engine

import (
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

func TestNoValueRowDisablesValueBacklog(t *testing.T) {
	withDefect(t, &noValueRow)
	f := base.LoadFixed(0)
	slack := uint64(8 * f.ValueFileSizeTarget)
	s := backlogState(t, 0, nil, backlogVF{id: 1, valueBytes: slack + 1, referenced: 0})
	if got := nextStep(s, false, Start, false, &f); got.kind != StepNone {
		t.Fatalf("with noValueRow, nextStep = %+v (row=%s), want StepNone", got, got.row)
	}
}

func TestValueBacklogNoRoomHookSeesScanBeforeFlush(t *testing.T) {
	fsys := newSpaceFS(1 << 40)
	e, vf1, _ := stageBacklogNoRoom(t, fsys)
	mustWrite(t, e, "", memtable.DeleteRange(keyRange("drop/", "drop0")))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	fm, cur, _, dense, err := e.versions.stepSnapshot()
	if err != nil || fm == nil {
		t.Fatalf("stepSnapshot = (%v, %v), want frozen memtable", fm, err)
	}
	st := nextStepWith(cur, true, e.tick(), false, &e.fixed, dense, true)
	if st.row != RowValueBacklog || st.value != vf1.ID {
		t.Fatalf("nextStepWith = %+v, want RowValueBacklog on %d", st, vf1.ID)
	}
	flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
	fsys.set(uint64(boundOf(&e.fixed, flushIn, flushCuts)))

	var scanned int
	setHook(t, &onLiveScanned, func() { scanned++ })
	r, err := e.StepIfRoom()
	if err != nil {
		t.Fatal(err)
	}
	if scanned != 1 {
		t.Fatalf("onLiveScanned called %d times, want 1", scanned)
	}
	if !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
		t.Fatalf("StepIfRoom = %+v, want RowFlush after RowValueBacklog scan", r)
	}
	if e.Unflushed() {
		t.Fatal("expected 0 unflushed batches after flush")
	}
}

func TestValueBacklogNoRoomFreezeDuringScanRespectsWhileUnfrozen(t *testing.T) {
	fsys := newSpaceFS(1 << 40)
	e, vf1, _ := stageBacklogNoRoom(t, fsys)
	var hooked bool
	setHook(t, &onLiveScanned, func() {
		if hooked {
			return
		}
		hooked = true
		mustWrite(t, e, "", memtable.DeleteRange(keyRange("drop/", "drop0")))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fm, cur, _, _, err := e.versions.stepSnapshot()
		if err != nil || fm == nil {
			t.Fatalf("during scan: stepSnapshot = (%v, %v), want frozen memtable", fm, err)
		}
		flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
		fsys.set(uint64(boundOf(&e.fixed, flushIn, flushCuts)))
	})
	r, err := e.StepIfRoomWhile(false)
	if err != nil || !r.NoRoom || r.Ran() || r.Row != RowValueBacklog || r.Kind != StepRewriteValue {
		t.Fatalf("StepIfRoomWhile(false) = (%+v, %v), want NoRoom RowValueBacklog", r, err)
	}
	if _, ok := e.current().ValueFile(vf1.ID); !ok {
		t.Fatalf("value file %d disappeared despite NoRoom", vf1.ID)
	}
	if !e.Unflushed() {
		t.Fatal("StepIfRoomWhile(false) flushed despite whileUnfrozen")
	}
}
