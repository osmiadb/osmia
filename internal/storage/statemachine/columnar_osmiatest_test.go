//go:build osmiatest

package statemachine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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
