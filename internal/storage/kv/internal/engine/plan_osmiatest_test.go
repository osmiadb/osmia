//go:build osmiatest

package engine

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// TestTheCheckOfTheBytesFindsABoundWithoutTheOverheadOfTheFiles makes the
// bound of the bytes of a step leave out the fixed amount of each new file.
// A flush of one item with a key of base.MaxKeySize bytes writes a data file
// that holds the key three more times, in its index and its properties, so
// it writes more than its bound, and the check of the test-only build
// breaks the engine (SE-11).
func TestTheCheckOfTheBytesFindsABoundWithoutTheOverheadOfTheFiles(t *testing.T) {
	noFileOverhead = true
	t.Cleanup(func() { noFileOverhead = false })
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set(strings.Repeat("k", base.MaxKeySize), "v"))
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	_, err := e.Step()
	if err == nil || !strings.Contains(err.Error(), "SE-11") || !errors.Is(e.fs.Err(), err) {
		t.Fatalf("the flush with the defect returned %v, want the break of the check of the bytes", err)
	}
}

// TestTheCheckOfTheThresholdFindsAThresholdWithoutTheBaseLevel makes
// StepBytesMax leave out the data files of the base level from the bound of
// a merge of level 0. A merge of level 0 that rewrites data files of the
// base level may then write more than that threshold, and the check of the
// test-only build breaks the engine.
func TestTheCheckOfTheThresholdFindsAThresholdWithoutTheBaseLevel(t *testing.T) {
	quickChecks(t)
	thresholdWithoutBase = true
	t.Cleanup(func() { thresholdWithoutBase = false })
	e := mustOpen(t, options(vfs.NewMem(), bigLevel6Fixed(), nil))
	_, err := fillLevel6(t, e, 64<<10, func(Result, int64) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "threshold") {
		t.Fatalf("the steps with the defect returned %v, want the break of the check of the threshold", err)
	}
}

// quickChecks turns off the checks of the reads and of the references after
// each step, which read each key of the state, for a test whose state is
// large. The checks of the runs and of the bytes stay.
func quickChecks(t *testing.T) {
	noReadCheck, noRefCheck = true, true
	t.Cleanup(func() { noReadCheck, noRefCheck = false, false })
}

// TestPostValueRewriteNoRoomFlushFallback exercises the unified flush fallback
// after StepRewriteValue returns NoRoom: neither fits, state changes during
// live scan with a full frozen memtable, and a non-full frozen memtable.
func TestPostValueRewriteNoRoomFlushFallback(t *testing.T) {
	t.Run("neither fits", func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var beforeFlushCalls int
		e := stageUrgentLiveValueRewrite(t, fsys, urgentLiveValueFixed(), 1024, func() error {
			beforeFlushCalls++
			return nil
		})
		beforeFlushCalls = 0
		mustWrite(t, e, "", set("w", "2"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fsys.set(0)
		r, err := e.StepIfRoom()
		if err != nil || !r.NoRoom || r.Ran() || r.Kind != StepRewriteValue || e.Err() != nil {
			t.Fatalf("StepIfRoom with 0 B free = (%+v, %v), e.Err=%v, want NoRoom StepRewriteValue", r, err, e.Err())
		}
		if beforeFlushCalls != 0 || len(e.current().Runs(0)) != 4 || len(valueFilesOf(e)) != 1 {
			t.Fatalf("unexpected state after NoRoom: beforeFlush=%d runs=%d valueFiles=%d",
				beforeFlushCalls, len(e.current().Runs(0)), len(valueFilesOf(e)))
		}
	})

	t.Run("state changes during scan and full memtable", func(t *testing.T) {
		f := urgentLiveValueFixed()
		f.MemtableSize = 16 << 10
		fsys := newSpaceFS(1 << 40)
		var beforeFlushCalls int
		var beforeFlushGen uint64
		var e *Engine
		e = stageUrgentLiveValueRewrite(t, fsys, f, 8192, func() error {
			if e == nil {
				return nil
			}
			beforeFlushCalls++
			beforeFlushGen = e.current().Generation()
			return nil
		})
		beforeFlushCalls = 0
		beforeFlushGen = 0
		origGen := e.current().Generation()
		st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
		if st.kind != StepRewriteValue || st.row != RowUrgent {
			t.Fatalf("nextStep = %+v, want RowUrgent StepRewriteValue", st)
		}
		valIn, valCuts := e.inputOf(e.current(), st, nil)
		valMay := boundOf(&e.fixed, valIn, valCuts)
		var hooked bool
		setHook(t, &onLiveScanned, func() {
			if hooked {
				return
			}
			hooked = true
			for i := 0; e.versions.frozen == nil; i++ {
				mustWrite(t, e, "", set(fmt.Sprintf("full%02d", i), strings.Repeat("x", 1024)))
			}
			testStep(t, e, nil, func(b *manifest.Builder, _ *manifest.State) {
				b.SetApplied([]byte("during-scan"))
			})
			fm, cur, _, _, err := e.versions.stepSnapshot()
			if err != nil || fm == nil || !fm.full {
				t.Fatalf("during scan: stepSnapshot = (%v, %v), want full frozen memtable", fm, err)
			}
			flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
			flushMay := boundOf(&e.fixed, flushIn, flushCuts)
			if flushMay >= valMay {
				t.Fatalf("expected flushMay (%d) < valMay (%d)", flushMay, valMay)
			}
			fsys.set(uint64(flushMay))
		})
		r, err := e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush || !r.Full {
			t.Fatalf("StepIfRoom = (%+v, %v), want ran StepFlush with Full=true", r, err)
		}
		if beforeFlushCalls != 1 || beforeFlushGen != origGen+1 {
			t.Fatalf("BeforeFlush called %d times at gen %d, want 1 time at gen %d", beforeFlushCalls, beforeFlushGen, origGen+1)
		}
		rec, err := e.DurableApplied()
		if err != nil || string(rec) != "during-scan" {
			t.Fatalf("DurableApplied = (%q, %v), want %q from fresh snapshot", rec, err, "during-scan")
		}
		if got := len(e.current().Runs(0)); got != 5 {
			t.Fatalf("after fallback flush, level 0 has %d runs, want 5", got)
		}
	})

	t.Run("non-full frozen memtable", func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var beforeFlushCalls int
		e := stageUrgentLiveValueRewrite(t, fsys, urgentLiveValueFixed(), 1024, func() error {
			beforeFlushCalls++
			return nil
		})
		beforeFlushCalls = 0
		mustWrite(t, e, "", set("w", "2"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fm, cur, _, _, err := e.versions.stepSnapshot()
		if err != nil || fm == nil || fm.full {
			t.Fatalf("stepSnapshot = (%v, %v), want non-full frozen memtable", fm, err)
		}
		flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
		fsys.set(uint64(boundOf(&e.fixed, flushIn, flushCuts)))
		r, err := e.StepIfRoom()
		if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush || r.Full {
			t.Fatalf("StepIfRoom = (%+v, %v), want ran StepFlush with Full=false", r, err)
		}
		if beforeFlushCalls != 1 || len(e.current().Runs(0)) != 5 {
			t.Fatalf("beforeFlushCalls=%d runs=%d, want 1 and 5", beforeFlushCalls, len(e.current().Runs(0)))
		}
	})
}

// TestOnLiveScannedFreezeRespectsStepIfRoomWhile verifies that when a
// memtable freezes during onLiveScanned under StepIfRoomWhile(false), no
// fallback flush runs, while a subsequent StepIfRoom runs the flush.
func TestOnLiveScannedFreezeRespectsStepIfRoomWhile(t *testing.T) {
	fsys := newSpaceFS(1 << 40)
	e := stageUrgentLiveValueRewrite(t, fsys, urgentLiveValueFixed(), 1024, nil)
	st := nextStep(e.current(), false, e.tick(), false, &e.fixed)
	if st.kind != StepRewriteValue || st.row != RowUrgent {
		t.Fatalf("nextStep = %+v, want RowUrgent StepRewriteValue", st)
	}
	valIn, valCuts := e.inputOf(e.current(), st, nil)
	valMay := boundOf(&e.fixed, valIn, valCuts)

	var hooked bool
	setHook(t, &onLiveScanned, func() {
		if hooked {
			return
		}
		hooked = true
		mustWrite(t, e, "", set("w", "2"))
		if err := e.Freeze(); err != nil {
			t.Fatal(err)
		}
		fm, cur, _, _, err := e.versions.stepSnapshot()
		if err != nil || fm == nil {
			t.Fatalf("during scan: stepSnapshot = (%v, %v), want frozen memtable", fm, err)
		}
		flushIn, flushCuts := e.inputOf(cur, step{kind: StepFlush, row: RowFlush}, fm)
		flushMay := boundOf(&e.fixed, flushIn, flushCuts)
		if flushMay >= valMay {
			t.Fatalf("expected flushMay (%d) < valMay (%d)", flushMay, valMay)
		}
		fsys.set(uint64(flushMay))
	})
	r, err := e.StepIfRoomWhile(false)
	if err != nil || !r.NoRoom || r.Ran() || r.Kind != StepRewriteValue {
		t.Fatalf("StepIfRoomWhile(false) = (%+v, %v), want NoRoom StepRewriteValue", r, err)
	}
	if got := len(e.current().Runs(0)); got != 4 {
		t.Fatalf("StepIfRoomWhile(false) flushed despite whileUnfrozen: runs=%d, want 4", got)
	}
	if e.versions.frozen == nil {
		t.Fatal("expected frozen memtable to remain waiting")
	}

	onLiveScanned.Store(nil)
	r, err = e.StepIfRoom()
	if err != nil || !r.Ran() || r.Kind != StepFlush || r.Row != RowFlush {
		t.Fatalf("StepIfRoom = (%+v, %v), want fallback StepFlush", r, err)
	}
	if got := len(e.current().Runs(0)); got != 5 {
		t.Fatalf("after StepIfRoom, level 0 has %d runs, want 5", got)
	}
}
