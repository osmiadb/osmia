//go:build osmiatest

package engine_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// mergeStopSeeds are the seeds of the lists of the model test of the merges
// that stop at each boundary, each of stopOps operations.
var mergeStopSeeds = []uint64{13, 15}

// TestTheEngineWithMergesMatchesTheModelAfterAStop records lists whose steps
// merge, and stops the disk at each boundary of each recording. After each
// stop, the engine that opens holds exactly the batches that the last step,
// Flush, or Close made durable, or the batches of the one that ran at the
// stop (SE-1), and its directory holds only the manifest, the files that it
// names, and the lock file (SE-5). A merge changes no batch, so a stop in a
// merge leaves the batches of the flush before it. Each step checks its
// reads and its runs (SE-3, SE-4). In the last recording, each pinned
// memtable moves to a file right after the switch of the flush that ends it,
// between the merges.
func TestTheEngineWithMergesMatchesTheModelAfterAStop(t *testing.T) {
	merges := 0
	engine.SetOnStep(t, func(engine.MergeCounts) { merges++ })
	for i, seed := range mergeStopSeeds {
		merges = 0
		f := mergeModelFixed()
		if i == len(mergeStopSeeds)-1 {
			f.PinnedMemtableMemoryMax = 0
		}
		r, err := kvtest.Record(openStore(f), modelOptions(seed, stopOps))
		if err != nil {
			t.Fatal(err)
		}
		if merges < 10 {
			t.Fatalf("the recording of the seed %d ran %d merges, want 10 or more", seed, merges)
		}
		engine.SetOnStep(t, nil)
		if err := testworkers.Each(r.Boundaries(), r.CheckStop); err != nil {
			t.Fatal(err)
		}
		engine.SetOnStep(t, func(engine.MergeCounts) { merges++ })
		t.Logf("the recording of the seed %d has %d boundaries and %d merges", seed, r.Boundaries(), merges)
	}
}

// TestTwoRunsWithMergesMakeTheSameDisk runs three lists of the model test of
// the merges twice, each time on a new disk, and compares the operations of
// the disk: the merges write the same files, with the same names (SE-9).
func TestTwoRunsWithMergesMakeTheSameDisk(t *testing.T) {
	for _, seed := range mergeSeeds[:3] {
		o := modelOptions(seed, modelOps)
		a, err := record(mergeModelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		b, err := record(mergeModelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := sameOps(a, b); err != nil {
			t.Fatalf("the seed %d: %v", seed, err)
		}
	}
}

// stepTotals are the sums of the counts of the merges of a run.
type stepTotals struct {
	merges0, pushDowns, moved, newFiles int
	cutSize, cutOverlap, cutGap         int
	marks, shadowed                     int
	levels                              [7]int
}

// boundSteps returns a function that adds the counts of a merge to t, and
// keeps in errs each merge that reads more than its bound (SE-11). The bytes
// that a step writes come from the bytes that it reads. A merge of level 0
// reads level 0 and the data files of the base level that overlap it, and
// runs only when the base level is within its target, so it reads at most
// the target of the base level. A push-down reads one data file and the data
// files of the next level that overlap it: at most the limit of the overlap
// when the file came into its level, and the two data files at the ends of
// its range, which later steps can make larger.
func boundSteps(limit uint64, t *stepTotals, errs *[]error) func(engine.MergeCounts) {
	return func(c engine.MergeCounts) {
		if c.ItemsRead != c.ItemsWritten+c.Shadowed+c.MarksDropped {
			*errs = append(*errs, fmt.Errorf("a %s read %d items, and wrote %d and dropped %d", c.Kind, c.ItemsRead, c.ItemsWritten, c.Shadowed+c.MarksDropped))
		}
		switch c.Kind {
		case "merge of level 0":
			t.merges0++
			if c.ReadTo > c.BaseTarget {
				*errs = append(*errs, fmt.Errorf("a merge of level 0 into level %d read %d bytes of it, more than its target %d", c.To, c.ReadTo, c.BaseTarget))
			}
		case "push-down":
			t.pushDowns++
			if bound := limit + 2*c.LargestTo; c.ReadTo > bound {
				*errs = append(*errs, fmt.Errorf("a push-down into level %d read %d bytes of it, more than %d", c.To, c.ReadTo, bound))
			}
		default:
			*errs = append(*errs, fmt.Errorf("the counts of a %s", c.Kind))
		}
		t.moved += c.MovedFiles
		t.newFiles += c.NewFiles
		t.cutSize += c.CutSize
		t.cutOverlap += c.CutOverlap
		t.cutGap += c.CutGap
		t.marks += int(c.MarksDropped)
		t.shadowed += int(c.Shadowed)
		t.levels[c.To]++
	}
}

// TestTheMergesOfTheModelTestReadAndWriteWithinTheirBounds measures each
// merge of the lists of the model test of the merges: the bytes that it
// reads stay within the bound of its kind (SE-11), and the items that it
// reads are the items that it writes and drops. The lists reach each kind of
// merge, the moves, and each reason to cut a new file, so the check is not
// empty.
func TestTheMergesOfTheModelTestReadAndWriteWithinTheirBounds(t *testing.T) {
	var totals stepTotals
	var errs []error
	f := mergeModelFixed()
	engine.SetOnStep(t, boundSteps(uint64(f.OverlapMax), &totals, &errs))
	for _, seed := range mergeSeeds {
		if err := kvtest.Run(openStore(f), vfs.NewMem(), modelOptions(seed, modelOps)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	t.Logf("the merges: %+v", totals)
	if totals.merges0 == 0 || totals.pushDowns == 0 || totals.moved == 0 || totals.newFiles == 0 || totals.cutSize == 0 || totals.cutOverlap == 0 || totals.cutGap == 0 || totals.marks == 0 || totals.shadowed == 0 {
		t.Fatalf("the lists did not reach each kind of merge, move, cut, and drop: %+v", totals)
	}
	for level := 2; level < 7; level++ {
		if totals.levels[level] == 0 {
			t.Fatalf("no merge wrote into level %d: %+v", level, totals)
		}
	}
}

// TestTheBoundsFindAMoveThatIgnoresTheOverlap runs the lists with merges that
// move a data file whatever it overlaps in the level after the destination.
// The check of the overlaps after each step breaks the engine.
func TestTheBoundsFindAMoveThatIgnoresTheOverlap(t *testing.T) {
	engine.SetMoveIgnoresOverlap(true)
	t.Cleanup(func() { engine.SetMoveIgnoresOverlap(false) })
	var errs []error
	for _, seed := range mergeSeeds {
		errs = append(errs, kvtest.Run(openStore(mergeModelFixed()), vfs.NewMem(), modelOptions(seed, modelOps)))
	}
	if err := errors.Join(errs...); err == nil {
		t.Fatal("the model test passed merges that move a data file across more than the limit of the overlap")
	}
}

// TestTheModelTestFindsAMergeThatDropsEachDeleteMark gives a list to an
// engine whose merges drop each delete mark. A value that a mark hid comes
// back, and the check of the reads after the step breaks the engine (SE-3).
func TestTheModelTestFindsAMergeThatDropsEachDeleteMark(t *testing.T) {
	engine.SetDropMergeMarks(true)
	t.Cleanup(func() { engine.SetDropMergeMarks(false) })
	if err := kvtest.Run(openStore(mergeModelFixed()), vfs.NewMem(), modelOptions(mergeSeeds[0], modelOps)); err == nil {
		t.Fatal("the model test passed merges that drop each delete mark")
	}
}

// TestTheModelTestFindsAFlushThatTakesLevel0ForALevel gives a list to an
// engine whose flush looks only at the levels 1 to 6 for the key of a delete
// mark, as for an output into a level. A mark that hides a value of an older
// run of level 0 goes, and the value comes back.
func TestTheModelTestFindsAFlushThatTakesLevel0ForALevel(t *testing.T) {
	engine.SetLevel0AsLevel(true)
	t.Cleanup(func() { engine.SetLevel0AsLevel(false) })
	err := kvtest.Run(openStore(modelFixed()), vfs.NewMem(), modelOptions(modelSeeds[0], modelOps))
	if !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the model test of the engine with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}
