//go:build osmiatest

package engine

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// checkMovePoints pins a memtable in a snapshot, with no memory for pinned
// memtables, and reads the snapshot at each point of its move. It returns
// the points and the first read that did not give the state, as an error.
func checkMovePoints(t *testing.T) ([]movePoint, error) {
	e := mustOpen(t, options(vfs.NewMem(), pinnedFixed(0), nil))
	want := map[string]string{}
	mustWrite(t, e, "", roundOps(0, want)...)
	mustWrite(t, e, "", roundOps(1, want)...)
	s := mustView(t, e)
	var points []movePoint
	var errs []error
	setHook(t, &onMove, func(p movePoint) {
		points = append(points, p)
		if err := checkContents(s, want); err != nil {
			errs = append(errs, fmt.Errorf("a read at the point %d of the move: %w", p, err))
		}
	})
	mustFlush(t, e)
	onMove.Store(nil)
	if _, inFile := pinStates(e); inFile != 1 {
		t.Fatal("the flush did not move the memtable of the snapshot")
	}
	mustContain(t, s, want)
	return points, errors.Join(errs...)
}

// TestASnapshotAtEachPointOfTheMoveReadsItsState reads a snapshot before the
// move writes the file, right before the change of the form that the reads
// read, and right after it. Each read gives the state of the snapshot
// (SE-2): the change is one store, which a read sees whole.
func TestASnapshotAtEachPointOfTheMoveReadsItsState(t *testing.T) {
	points, err := checkMovePoints(t)
	if err != nil {
		t.Fatal(err)
	}
	if want := []movePoint{moveStarts, beforeMoveSwitch, afterMoveSwitch}; fmt.Sprint(points) != fmt.Sprint(want) {
		t.Fatalf("the move ran the hook at the points %v, want %v", points, want)
	}
}

// TestAMoveInTwoChangesLosesTheBatchesOfTheMemtable splits the change of
// the form in two: the reads read a memtable with no batch first, and the
// file after. A read between the two misses the batches of the memtable.
func TestAMoveInTwoChangesLosesTheBatchesOfTheMemtable(t *testing.T) {
	withAtomicDefect(t, &splitMove)
	points, err := checkMovePoints(t)
	if err == nil || len(points) != 4 || !strings.Contains(err.Error(), fmt.Sprintf("point %d", betweenMoveChanges)) {
		t.Fatalf("a read between the two changes at the points %v passed the check: %v", points, err)
	}
}

// TestASnapshotThatClosesWhileItsMemtableMovesLeavesNoFile closes the last
// snapshot of a memtable while the move writes its file. The move removes
// the file at its end, and nothing stays pinned (SE-5).
func TestASnapshotThatClosesWhileItsMemtableMovesLeavesNoFile(t *testing.T) {
	fsys := newRemoves(vfs.NewMem())
	e := mustOpen(t, options(fsys, pinnedFixed(0), nil))
	want := map[string]string{}
	mustWrite(t, e, "", roundOps(0, want)...)
	s := mustView(t, e)
	var inArea []string
	setHook(t, &onMove, func(p movePoint) {
		if p != beforeMoveSwitch {
			return
		}
		inArea = tempFiles(t, fsys)
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	mustFlush(t, e)
	onMove.Store(nil)
	if len(inArea) != 1 || fsys.count(inArea[0]) != 1 {
		t.Fatalf("the move wrote %q, and removed it %d times, want one file removed once", inArea, fsys.count(inArea[0]))
	}
	mustCheck(t, e, nil)
	if memory, disk := e.PinnedBytes(); memory != 0 || disk != 0 || len(e.versions.pins.list) != 0 {
		t.Fatalf("PinnedBytes = %d, %d with %d pinned memtables, want none", memory, disk, len(e.versions.pins.list))
	}
}

// moveState writes a memtable that a snapshot holds, and freezes it, so that
// the next step flushes it and moves it. It returns the snapshot and the
// state that it reads.
func moveState(t *testing.T, e *Engine) (*Snapshot, map[string]string) {
	t.Helper()
	want := map[string]string{}
	for r := range 3 {
		mustWrite(t, e, fmt.Sprintf("round %d", r), roundOps(r, want)...)
	}
	s, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Freeze(); err != nil {
		t.Fatal(err)
	}
	return s, want
}

// TestAFailureAtEachPlaceOfAMoveBreaksTheEngine fails each write, each sync,
// and each read of the first move of an open, one at a time. The step
// returns the error with its mark, the engine breaks, the owner hears of it
// once, and no later operation reaches the disk (SE-10). An engine that
// opens on the disk afterwards holds the flush, which ended before the move,
// and an empty temporary area (SE-5).
func TestAFailureAtEachPlaceOfAMoveBreaksTheEngine(t *testing.T) {
	for _, class := range []vfs.Class{vfs.ClassWrite, vfs.ClassSync, vfs.ClassRead} {
		// The run with no failure counts the operations of the class.
		d := newFaultDisk(vfs.NewMem(), class, 0)
		e := mustOpen(t, options(d.fs, pinnedFixed(0), nil))
		moveState(t, e)
		setHook(t, &onMove, func(p movePoint) { d.inj.set(p == moveStarts) })
		mustSteps(t, e)
		onMove.Store(nil)
		places := d.inj.count()
		if places < 2 {
			t.Fatalf("the move made %d operations of the class %s, want more", places, class)
		}
		t.Logf("the move makes %d operations of the class %s", places, class)
		mark := diskerr.ErrWriteFailed
		if class == vfs.ClassRead {
			mark = diskerr.ErrDataCorrupted
		}
		for n := 1; n <= places; n++ {
			t.Run(fmt.Sprintf("%s %d", class, n), func(t *testing.T) {
				d := newFaultDisk(vfs.NewMem(), class, n)
				b := &breaks{}
				atBreak := -1
				b.at = func() { atBreak = len(d.rec.Ops()) }
				e, err := Open(options(d.fs, pinnedFixed(0), b))
				if err != nil {
					t.Fatal(err)
				}
				_, want := moveState(t, e)
				setHook(t, &onMove, func(p movePoint) { d.inj.set(p == moveStarts) })
				ran, err := e.Step()
				onMove.Store(nil)
				if !ran || !errors.Is(err, mark) || !errors.Is(err, syscall.EIO) {
					t.Fatalf("the step = %t, %v, want the failed %s with the mark %v", ran, err, class, mark)
				}
				if !strings.HasPrefix(d.inj.failed, path.Join(dir, manifest.TempDir)) && d.inj.failed != dir {
					t.Fatalf("the failed operation is on %s, which is not of the move", d.inj.failed)
				}
				checkBroken(t, e, d, b, err, atBreak)

				d.inj.set(false)
				e2 := mustOpen(t, options(d.rec, pinnedFixed(0), nil))
				if rec, err := e2.DurableApplied(); err != nil || string(rec) != "round 2" {
					t.Fatalf("after the failure at %s, the engine opens with the applied record %q, %v, want the flush", d.inj.failed, rec, err)
				}
				mustContain(t, e2, want)
				if err := e2.checkFiles(nil); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestTheTemporaryAreaIsEmptyAfterARestart stops the disk while snapshots
// hold moved memtables, once with every change kept and once with only the
// durable ones. The engine that opens on the disk holds an empty temporary
// area, or none (SE-5).
func TestTheTemporaryAreaIsEmptyAfterARestart(t *testing.T) {
	for _, c := range []struct {
		name  string
		crash vfs.Crash
	}{{"keep", vfs.KeepUnsynced}, {"lose", vfs.LoseUnsynced}} {
		t.Run(c.name, func(t *testing.T) {
			rec := vfs.NewRecording(vfs.NewMem())
			e := mustOpen(t, options(rec, pinnedFixed(0), nil))
			want := map[string]string{}
			for r := range 3 {
				pinOne(t, e, r, want)
			}
			if names := tempFiles(t, rec); len(names) != 3 {
				t.Fatalf("the temporary area holds %q, want three files", names)
			}
			after, err := rec.Crash(len(rec.Ops()), c.crash)
			if err != nil {
				t.Fatal(err)
			}
			e2 := mustOpen(t, options(after, pinnedFixed(0), nil))
			if err := e2.checkFiles(nil); err != nil {
				t.Fatal(err)
			}
			if names := tempFiles(t, after); len(names) != 0 {
				t.Fatalf("after the restart, the temporary area holds %q", names)
			}
			mustContain(t, e2, want)
		})
	}
}

// TestTheFirstMoveMakesTheTemporaryAreaAndSyncsTheDirectory opens a new
// directory, which has no temporary area, and moves two memtables. The first
// move makes the area, and syncs the directory of the engine before it
// writes the file. The second move makes nothing. An engine that opens the
// directory again finds the area, and makes nothing.
func TestTheFirstMoveMakesTheTemporaryAreaAndSyncsTheDirectory(t *testing.T) {
	rec := vfs.NewRecording(vfs.NewMem())
	e := mustOpen(t, options(rec, pinnedFixed(0), nil))
	area, engineDir := "/"+path.Join(dir, manifest.TempDir), "/"+dir
	if _, err := rec.Stat(area); err == nil {
		t.Fatal("the open of a new directory made the temporary area")
	}
	want := map[string]string{}
	start := len(rec.Ops())
	pinOne(t, e, 0, want)
	pinOne(t, e, 1, want)
	mkdir, synced, created := -1, -1, -1
	mkdirs := 0
	for i, op := range rec.Ops()[start:] {
		switch {
		case op.Kind == vfs.OpMkdir && op.Path == area:
			mkdir = i
			mkdirs++
		case op.Kind == vfs.OpSyncDir && op.Path == engineDir && mkdir >= 0 && synced < 0:
			synced = i
		case op.Kind == vfs.OpCreate && path.Dir(op.Path) == area && created < 0:
			created = i
		}
	}
	if mkdirs != 1 || mkdir >= synced || synced >= created {
		t.Fatalf("the moves made the area %d times, at %d, synced the directory at %d, and created the first file at %d, want one make, then the sync, then the file", mkdirs, mkdir, synced, created)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e2 := mustOpen(t, options(rec, pinnedFixed(0), nil))
	start = len(rec.Ops())
	pinOne(t, e2, 2, want)
	for _, op := range rec.Ops()[start:] {
		if op.Kind == vfs.OpMkdir {
			t.Fatalf("the move of a second open made %s, which the open kept", op.Path)
		}
	}
}

// SetNoMove turns on the deliberate defect that keeps each pinned memtable
// in memory for the rest of the test t.
func SetNoMove(t testing.TB) { withAtomicDefect(t, &noMove) }
