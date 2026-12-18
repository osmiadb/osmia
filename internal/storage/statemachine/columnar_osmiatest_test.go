//go:build osmiatest

package statemachine_test

import (
	"errors"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestTheDefectOfAWriteWithNoMarkIsSeen turns on the defect
// cpart_skip_mark_on_write: an update of a sealed row sets no mark, and a
// reader of the projection reads the stale copy of the row in the file.
func TestTheDefectOfAWriteWithNoMarkIsSeen(t *testing.T) {
	c := newColModel(t, vfs.NewMem())
	c.put("a", 1, pks("r", 20)...)
	c.seal("a")
	testport.SetDefect("cpart_skip_mark_on_write", true)
	defer testport.SetDefect("cpart_skip_mark_on_write", false)
	c.put("a", 2, "r0003")
	got, _ := c.readProjection()
	want := c.want()
	if len(got) != len(want) {
		t.Fatalf("the projection reads %d rows, want %d", len(got), len(want))
	}
	stale := 0
	for i := range got {
		if got[i] != want[i] {
			stale++
		}
	}
	if stale != 1 || c.marks("a") != 0 {
		t.Errorf("with the defect, the projection reads %d stale rows with %d marks, want 1 stale row and no mark", stale, c.marks("a"))
	}
}

// TestTheDefectOfAViewThatHoldsNoFileIsSeen turns on the defect
// cpart_unlinked_while_pinned: a drop removes the file of a table that an
// open View reads, once the drop is durable.
func TestTheDefectOfAViewThatHoldsNoFileIsSeen(t *testing.T) {
	fsys := vfs.NewMem()
	c := newColModel(t, fsys)
	c.put("a", 1, pks("r", 20)...)
	c.seal("a")
	h := c.parts()[0].Hash
	testport.SetDefect("cpart_unlinked_while_pinned", true)
	v, err := c.m.Views().View()
	testport.SetDefect("cpart_unlinked_while_pinned", false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	c.drop()
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, fsys, h) {
		t.Error("with the defect, the file of the View stays after the durable drop")
	}
}

// TestAPurgeKeepsTheFileOfItsTenantUntilThePurgeIsDurable purges the tenant
// of a file of one tenant while the writes of the Table / State layer wait:
// the file stays on the disk until the purge is durable. The delete of a
// range of the purge freezes the memtable, so the stage of the flushes
// starts a flush at once, and the wait holds that flush before it writes.
func TestAPurgeKeepsTheFileOfItsTenantUntilThePurgeIsDurable(t *testing.T) {
	var held atomic.Bool
	gate := make(chan struct{})
	fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, name string) error {
		if held.Load() && class == vfs.ClassWrite && strings.HasPrefix(name, path.Join("state", "kv")+"/") {
			<-gate
		}
		return nil
	})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	c := newColModel(t, fsys)
	// The cleanup lets the flush go before the Machine closes, as it runs
	// before the cleanup of newColModel.
	t.Cleanup(release)
	c.put("b", 1, pks("r", 20)...)
	c.seal("b")
	h := c.parts()[0].Hash
	held.Store(true)
	c.purge("b")
	if got := c.m.ColumnarParts(); len(got) != 0 {
		t.Fatalf("after the purge the table has the files %v", got)
	}
	if !fileExists(t, fsys, h) {
		t.Fatal("the file of b is gone before the batch that retired it is durable")
	}
	held.Store(false)
	release()
	if err := c.m.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if fileExists(t, fsys, h) {
		t.Error("the file of b stays after the purge is durable")
	}
}

// TestABuildOfAViewBeforeAnInstallIsStale builds a seal from a View, and
// installs a snapshot while the View is open: the install of the snapshot
// waits until the View closes, and the install of the seal after it fails
// with ErrProjectionStale, as the snapshot replaced the Columnar Store.
// Then a seal of the installed state installs.
func TestABuildOfAViewBeforeAnInstallIsStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := newColModel(t, vfs.NewMem())
		src.put("a", 1, pks("r", 20)...)
		src.put("b", 2, pks("r", 20)...)
		src.put("a", 3, pks("s", 10)...)
		snap, err := src.m.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot: %v", err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
		}()
		dst := newColModel(t, vfs.NewMem())
		dst.put("a", 1, pks("r", 20)...)
		step := dst.beginSeal("a")
		dst.buildSeal(step)

		gate := newStageGate(statemachine.StageInstallDrain)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)
		gate.armed.Store(true)
		var closeErr error
		err = testworkers.Start(2, func(i int) error {
			if i == 0 {
				return dst.m.InstallSnapshot(snap)
			}
			<-gate.entered
			defer close(gate.release)
			closeErr = step.v.Close()
			return nil
		}).Wait()
		if err = errors.Join(err, closeErr); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.m.InstallProjection(step.b); !errors.Is(err, statemachine.ErrProjectionStale) {
			t.Fatalf("InstallProjection of a build from before an install of a snapshot = %v, want ErrProjectionStale", err)
		}
		dst.rows, dst.counter, dst.at = src.rows, src.counter, src.at
		dst.check("after the install")
		dst.seal("a", "b")
		dst.check("after a seal of the installed state")
	})
}

// TestColumnarStatsDoesNotWaitForACheckpoint holds the writes of the flush
// of a snapshot of a Machine with sealed rows: the numbers of the Columnar
// Store come while the checkpoint of the snapshot waits.
func TestColumnarStatsDoesNotWaitForACheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var held atomic.Bool
		gate := make(chan struct{})
		fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, name string) error {
			if held.Load() && class == vfs.ClassWrite && strings.HasPrefix(name, path.Join("state", "kv")+"/") {
				<-gate
			}
			return nil
		})
		var once sync.Once
		release := func() { once.Do(func() { close(gate) }) }
		c := newColModel(t, fsys)
		t.Cleanup(release)
		c.put("a", 1, pks("r", 20)...)
		c.seal("a")
		c.put("a", 2, "r0001")
		held.Store(true)
		var parts int
		var taken, during atomic.Bool
		err := testworkers.Start(2, func(i int) error {
			if i == 0 {
				snap, err := c.m.TakeSnapshot()
				taken.Store(true)
				if err != nil {
					return err
				}
				return snap.Close()
			}
			// The snapshot waits in its checkpoint.
			synctest.Wait()
			parts = c.m.ColumnarStats().Parts
			during.Store(!taken.Load())
			held.Store(false)
			release()
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
		if !during.Load() || parts != 1 {
			t.Errorf("ColumnarStats gave %d files, during the checkpoint %v, want 1 file during it", parts, during.Load())
		}
	})
}
