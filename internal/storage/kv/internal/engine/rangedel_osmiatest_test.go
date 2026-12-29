//go:build osmiatest

package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The tests below turn on a deliberate defect that removes one rule of the
// range deletions or of the rewrites, and check that the test of the rule
// fails.

// TestTheNamedCheckFindsARewriteOfLevelZeroThatTakesTheOlderPlacesOfALevel
// takes the places older than a run of level 0, for its rewrite, for those
// of a level: the levels 1 to 6. The rewrite of the newer run drops the
// delete mark of k, and k comes back from the older run. The check of the
// reads after the step finds it first. With that check off, the get of k
// after the rewrites finds it.
func TestTheNamedCheckFindsARewriteOfLevelZeroThatTakesTheOlderPlacesOfALevel(t *testing.T) {
	withDefect(t, &rewriteAsLevel)
	err := rewriteLevelZero(t)
	t.Logf("the check reports: %v", err)
	if err == nil || !strings.Contains(err.Error(), "SE-3") {
		t.Fatalf("the check of the reads passed a rewrite of a run of level 0 that drops a delete mark that an older run needs: %v", err)
	}
	withDefect(t, &noReadCheck)
	err = rewriteLevelZero(t)
	t.Logf("with no check of the reads, the check reports: %v", err)
	if err == nil || !strings.Contains(err.Error(), "k has the value") {
		t.Fatalf("the get of k passed a rewrite of a run of level 0 that drops a delete mark that an older run needs: %v", err)
	}
}

// TestTheCheckOfTheDeletedBytesFindsAMergePositionThatStays keeps the merge
// position that the deleted range holds. The manifest keeps the bytes of a
// deleted key, and the scan of the files finds them.
func TestTheCheckOfTheDeletedBytesFindsAMergePositionThatStays(t *testing.T) {
	withDefect(t, &keepPositions)
	err := deletedBytesLeave(t)
	t.Logf("the check reports: %v", err)
	if err == nil {
		t.Fatal("the check passed a manifest that keeps a deleted key as a merge position")
	}
}

// TestTheCheckOfTheMarksFindsAFlushThatJudgesThemBeforeItsRangeDeletions
// judges the delete marks of a flush by the slices before its range
// deletions. The flush writes a mark that no slice needs.
func TestTheCheckOfTheMarksFindsAFlushThatJudgesThemBeforeItsRangeDeletions(t *testing.T) {
	withDefect(t, &marksBeforeDeletions)
	err := marksAfterDeletions(t)
	t.Logf("the check reports: %v", err)
	if err == nil {
		t.Fatal("the check passed a flush that wrote a delete mark that no slice needs")
	}
}

// TestARewriteThatLosesAnItemBreaksTheEngine makes a rewrite leave out an
// item that it neither writes nor drops. The counts of the items do not add
// up: the engine breaks with an error of a defect, before it switches the
// manifest.
func TestARewriteThatLosesAnItemBreaksTheEngine(t *testing.T) {
	withDefect(t, &loseItem)
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), mergeFixed(), b))
	n := layout(t, e, levelSpecs{3: {{file(val("a", "3"), val("b", "3"), val("c", "3"))}}})
	gen := e.current().Generation()
	err := runRewrite(e, n[3][0][0])
	if err == nil || !strings.Contains(err.Error(), "read 3 items, and wrote 2 and dropped 0") || errors.Is(err, diskerr.ErrWriteFailed) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("a rewrite that loses an item = %v, want an error of a defect that gives the counts", err)
	}
	if b.count() != 1 || e.current().Generation() != gen {
		t.Fatalf("the owner heard of %d breaks, and the generation moved from %d to %d", b.count(), gen, e.current().Generation())
	}
}

// TestTheCheckOfTheRunsFindsADataFileKeyOutsideKeyRanges turns on the defect
// that omits the smallest key of a new data file from its KeyRanges, flushes
// a file with multiple keys, and verifies that the check of the runs reports
// SE-4.
func TestTheCheckOfTheRunsFindsADataFileKeyOutsideKeyRanges(t *testing.T) {
	testport.SetDefect(testport.KeyRangeMissesKey, true)
	t.Cleanup(func() { testport.SetDefect(testport.KeyRangeMissesKey, false) })
	b := &breaks{}
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), b))
	mustWrite(t, e, "", set("a", "1"), set("b", "2"), set("c", "3"))
	mustFlush(t, e)
	if err := runRules(e, e.current(), true); err == nil || !strings.Contains(err.Error(), "outside its KeyRanges") {
		t.Fatalf("runRules with %s = %v, want KeyRanges containment error", testport.KeyRangeMissesKey, err)
	}
	if err := e.checkRuns(true); err == nil || !strings.Contains(err.Error(), "SE-4") || !strings.Contains(err.Error(), "outside its KeyRanges") {
		t.Fatalf("checkRuns with %s = %v, want SE-4 KeyRanges containment error", testport.KeyRangeMissesKey, err)
	}
	if b.count() != 1 {
		t.Fatalf("the owner heard of %d breaks, want 1", b.count())
	}
}
