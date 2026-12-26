//go:build osmiatest

package engine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// valueTotals are the counts of the steps of the value files of a run.
type valueTotals struct {
	// rows and outcomes count the rewrites of the value files by the row
	// that chose them and by what they did.
	rows     map[engine.Row]int
	outcomes map[string]int
	// splits is the number of the value files that merges wrote.
	splits int
}

// countValues counts the steps of the value files into t until the test
// ends.
func countValues(t *testing.T, v *valueTotals) {
	v.rows, v.outcomes = map[engine.Row]int{}, map[string]int{}
	engine.SetOnValue(t, func(c engine.ValueCounts) {
		v.rows[c.Row]++
		v.outcomes[c.Outcome]++
	})
	engine.SetOnSplit(t, func(n int) { v.splits += n })
}

// TestTheListsOfTheValueFilesReachEachRowAndOutcome runs the lists of the
// model test of the value files, and counts the rewrites of the value files
// by their rows and their outcomes. Each row of the value files runs
// (RowUrgent, RowRewrite, and RowValue), the rewrites remove, dissolve, and
// copy value files, and merges
// write value files, so the model test checks each of them. A rewrite that
// finds each value live needs a range deletion between the keys of a value
// file that deletes none of its values, which the lists do not make: the
// tests of the outcomes check it. After each step, the engine checks that
// each first value reference names a value of the state (SE-7).
func TestTheListsOfTheValueFilesReachEachRowAndOutcome(t *testing.T) {
	var v valueTotals
	countValues(t, &v)
	for _, merges := range []bool{false, true} {
		for _, seed := range valueSeeds {
			if err := kvtest.Run(openStore(valueModelFixed(merges)), vfs.NewMem(), modelOptions(seed, modelOps)); err != nil {
				t.Fatalf("the seed %d, with merges %t: %v", seed, merges, err)
			}
		}
	}
	t.Logf("the rewrites of the value files: rows %v, outcomes %v; the merges wrote %d value files", v.rows, v.outcomes, v.splits)
	for _, row := range []engine.Row{engine.RowUrgent, engine.RowRewrite, engine.RowValue} {
		if v.rows[row] == 0 {
			t.Errorf("no rewrite of a value file of %s ran", row)
		}
	}
	for _, o := range []string{"removed", "dissolved", "copied"} {
		if v.outcomes[o] == 0 {
			t.Errorf("no rewrite of a value file was %s", o)
		}
	}
	if v.splits == 0 {
		t.Error("no merge wrote a value file")
	}
}

// valueStopSeeds are the seeds of the lists of the model test of the value
// files that stop at each boundary, each of stopOps operations. Their steps
// rewrite value files by RowUrgent, RowRewrite, and RowValue, and remove, dissolve, and
// copy them.
var valueStopSeeds = []uint64{48, 56, 54}

// TestTheEngineWithValueFilesMatchesTheModelAfterAStop records lists with
// values around the threshold of a large value, whose steps write, copy,
// and rewrite value files, and stops the disk at each boundary of each
// recording. After each stop, the engine that opens holds exactly the
// batches of the last flush that ended, or the batches of the flush that ran
// at the stop (SE-1), and its directory holds only the
// manifest, the files that it names, and the lock file (SE-5). Each step
// checks its reads, its runs, and its value references (SE-3, SE-4, SE-7).
// The last recording has merges.
func TestTheEngineWithValueFilesMatchesTheModelAfterAStop(t *testing.T) {
	var v valueTotals
	countValues(t, &v)
	for i, seed := range valueStopSeeds {
		r, err := kvtest.Record(openStore(valueModelFixed(i == len(valueStopSeeds)-1)), modelOptions(seed, stopOps))
		if err != nil {
			t.Fatal(err)
		}
		if err := testworkers.Each(r.Boundaries(), r.CheckStop); err != nil {
			t.Fatal(err)
		}
		t.Logf("the recording of the seed %d has %d boundaries", seed, r.Boundaries())
	}
	t.Logf("the rewrites of the value files: rows %v, outcomes %v", v.rows, v.outcomes)
	if len(v.rows) < 3 || len(v.outcomes) < 3 {
		t.Fatalf("the recordings reached the rows %v and the outcomes %v, want 3 of each", v.rows, v.outcomes)
	}
}

// TestTwoRunsWithValueFilesMakeTheSameDisk runs three lists of the model
// test of the value files twice, each time on a new disk with a new clock,
// and compares the operations of the disk: the steps write the same data
// files and value files, with the same names (SE-9).
func TestTwoRunsWithValueFilesMakeTheSameDisk(t *testing.T) {
	for _, seed := range valueSeeds[:3] {
		o := modelOptions(seed, modelOps)
		a, err := record(valueModelFixed(true), o)
		if err != nil {
			t.Fatal(err)
		}
		b, err := record(valueModelFixed(true), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := sameOps(a, b); err != nil {
			t.Fatalf("the seed %d: %v", seed, err)
		}
	}
}
