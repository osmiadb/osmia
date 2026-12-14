//go:build osmiatest

package statemachine_test

import (
	"errors"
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

// TestAStepThatBeginsDuringAnInstallIsStale begins a seal and a rewrite
// while the Machine installs a snapshot and waits for its Views: each fails
// at once with ErrStepStale, and does not wait for the install while it
// holds the lock of the Columnar Store, which the install takes before it
// ends. Then the install ends, and a seal of the installed state installs.
func TestAStepThatBeginsDuringAnInstallIsStale(t *testing.T) {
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
		dst.seal("a")
		basis, targets, part := dst.basis(), dst.targets("a"), dst.parts()[0].Hash

		gate := newStageGate(statemachine.StageInstallDrain)
		statemachine.SetCommitHook(gate.hook)
		defer statemachine.SetCommitHook(nil)
		gate.armed.Store(true)
		var sealErr, rewriteErr error
		err = testworkers.Start(2, func(i int) error {
			if i == 0 {
				return dst.m.InstallSnapshot(snap)
			}
			<-gate.entered
			defer close(gate.release)
			_, sealErr = dst.m.BeginSeal(basis, colTable, colType, targets)
			_, rewriteErr = dst.m.BeginRewrite(colTable, part)
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
		if !errors.Is(sealErr, statemachine.ErrStepStale) || !errors.Is(rewriteErr, statemachine.ErrStepStale) {
			t.Fatalf("during an install BeginSeal = %v and BeginRewrite = %v, want ErrStepStale", sealErr, rewriteErr)
		}
		dst.rows, dst.counter, dst.at = src.rows, src.counter, src.at
		dst.check("after the install")
		dst.seal("a", "b")
		dst.check("after a seal of the installed state")
	})
}
