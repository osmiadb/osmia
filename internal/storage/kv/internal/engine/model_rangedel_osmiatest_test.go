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

// countRewrites returns a function that counts the rewrites of each row in
// rows, and keeps in errs each rewrite whose items do not add up.
func countRewrites(rows map[engine.Row]int, errs *[]error) func(engine.RewriteCounts) {
	return func(c engine.RewriteCounts) {
		rows[c.Row]++
		if dropped := c.MarksDropped + c.ItemsShadowed; c.ItemsRead != c.ItemsWritten+dropped {
			*errs = append(*errs, fmt.Errorf("a rewrite of %s read %d items, and wrote %d and dropped %d", c.Row, c.ItemsRead, c.ItemsWritten, dropped))
		}
	}
}

// TestTheListsOfTheRewritesReachEachRow runs the lists of the model test of
// the rewrites, and counts the rewrites of each row of the order: RowUrgent,
// RowSlices, RowFileSlices, and RowRewrite. Each row runs, so the model test
// checks each of them.
func TestTheListsOfTheRewritesReachEachRow(t *testing.T) {
	rows := map[engine.Row]int{}
	var errs []error
	engine.SetOnRewrite(t, countRewrites(rows, &errs))
	for _, seed := range rewriteSeeds {
		if err := kvtest.Run(openStore(rewriteModelFixed()), vfs.NewMem(), modelOptions(seed, modelOps)); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("the rewrites of each row: %v", rows)
	for _, err := range errs {
		t.Error(err)
	}
	for _, row := range []engine.Row{engine.RowUrgent, engine.RowSlices, engine.RowFileSlices, engine.RowRewrite} {
		if rows[row] == 0 {
			t.Errorf("no rewrite of %s ran: %v", row, rows)
		}
	}
}

// rewriteStopSeeds are the seeds of the lists of the model test of the
// rewrites that stop at each boundary, each of stopOps operations.
var rewriteStopSeeds = []uint64{21, 22, 23}

// TestTheEngineWithRewritesMatchesTheModelAfterAStop records lists with
// deletes of ranges, advances of the clock, and steps that rewrite, and
// stops the disk at each boundary of each recording. After each stop, the
// engine that opens holds exactly the batches of the last flush that ended,
// or the batches of the flush that ran at the stop (SE-1),
// and its directory holds only the manifest, the files that it names, and
// the lock file (SE-5). A rewrite changes no batch, so a stop in a rewrite
// leaves the batches of the flush before it. Each step checks its reads and
// its runs (SE-3, SE-4). The last recording has merges too.
func TestTheEngineWithRewritesMatchesTheModelAfterAStop(t *testing.T) {
	rows := map[engine.Row]int{}
	var errs []error
	for i, seed := range rewriteStopSeeds {
		f := rewriteModelFixed()
		if i == len(rewriteStopSeeds)-1 {
			f = mergeRewriteModelFixed()
		}
		engine.SetOnRewrite(t, countRewrites(rows, &errs))
		r, err := kvtest.Record(openStore(f), modelOptions(seed, stopOps))
		engine.SetOnRewrite(t, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := testworkers.Each(r.Boundaries(), r.CheckStop); err != nil {
			t.Fatal(err)
		}
		t.Logf("the recording of the seed %d has %d boundaries", seed, r.Boundaries())
	}
	t.Logf("the rewrites of each row: %v", rows)
	for _, err := range errs {
		t.Error(err)
	}
	if rows[engine.RowUrgent]+rows[engine.RowSlices]+rows[engine.RowFileSlices]+rows[engine.RowRewrite] < 10 {
		t.Fatalf("the recordings ran the rewrites %v, want 10 or more", rows)
	}
}

// TestTwoRunsWithRewritesMakeTheSameDisk runs three lists of the model test
// of the rewrites twice, each time on a new disk with a new clock, and
// compares the operations of the disk: the flushes of the deletes of ranges
// and the rewrites write the same files, with the same names (SE-9).
func TestTwoRunsWithRewritesMakeTheSameDisk(t *testing.T) {
	for _, seed := range rewriteSeeds[:3] {
		o := modelOptions(seed, modelOps)
		a, err := record(mergeRewriteModelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		b, err := record(mergeRewriteModelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := sameOps(a, b); err != nil {
			t.Fatalf("the seed %d: %v", seed, err)
		}
	}
}

// TestTheModelTestFindsAFlushThatKeepsTheDeletedSlices gives a list to an
// engine whose flush applies no range deletion to the slices. The keys of a
// deleted range come back after the flush, and a read finds them.
func TestTheModelTestFindsAFlushThatKeepsTheDeletedSlices(t *testing.T) {
	engine.SetKeepDeletedSlices(true)
	t.Cleanup(func() { engine.SetKeepDeletedSlices(false) })
	err := kvtest.Run(openStore(rewriteModelFixed()), vfs.NewMem(), modelOptions(rewriteSeeds[0], modelOps))
	if !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the model test of the engine with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}

// TestTheModelTestFindsAWalkThatIgnoresTheRangeDeletionsOfAMemtable gives a
// list to an engine whose walk gives the keys of an older source that a
// range deletion of a newer memtable holds.
func TestTheModelTestFindsAWalkThatIgnoresTheRangeDeletionsOfAMemtable(t *testing.T) {
	engine.SetWalkIgnoresRanges(true)
	t.Cleanup(func() { engine.SetWalkIgnoresRanges(false) })
	err := kvtest.Run(openStore(rewriteModelFixed()), vfs.NewMem(), modelOptions(rewriteSeeds[0], modelOps))
	if !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the model test of the engine with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}
