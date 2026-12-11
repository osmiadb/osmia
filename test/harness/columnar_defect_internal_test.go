//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The defects of the Columnar Store run a life in a child process to its
// end: it makes checkpoints, which flush the MemParts into parts, runs the
// steps of the Columnar Store after each entry, and holds views of the
// state while it does. The life runs the load, with its Append-Only tables
// (processLoad), or a script that meets the defect (partDeleted).

// TestRunFaultsReportsAFlushThatDropsARowOfTheColumnarStore runs the load
// with a defect of the flush of the MemParts: each part lacks the last row
// of its MemPart. Every State Machine has the defect, also the replays, so
// only the model of the committed entries sees the lost rows, and
// CheckModel reports CL-1.
func TestRunFaultsReportsAFlushThatDropsARowOfTheColumnarStore(t *testing.T) {
	checkDefect(t, "columnar_flush_drops_a_row", ofInvariant("CL-1"), processLoad)
}

// TestRunFaultsReportsAViewThatReadsTheCurrentParts runs the load with a
// defect of the views: the snapshot of the Columnar Store of a view reads
// the parts and the deletions that the state names at the time of the
// read. A view that the life holds while later checkpoints flush the
// MemParts, and later entries delete rows, reads other rows at the end of
// the life than at its LSN, and CheckViews reports CL-2.
func TestRunFaultsReportsAViewThatReadsTheCurrentParts(t *testing.T) {
	checkDefect(t, "columnar_view_reads_current_parts", ofInvariant("CL-2"), processLoad)
}

// TestRunFaultsReportsPartNamesThatVaryFromRunToRun runs the load with a
// defect of the writer of the parts: the name of a part also hashes the
// number of the parts that the process wrote before it. A replay of the
// same entries with the same checkpoints and steps in the process of the
// test names other parts than the life, and CheckParts reports CL-3.
func TestRunFaultsReportsPartNamesThatVaryFromRunToRun(t *testing.T) {
	checkDefect(t, "columnar_part_name_varies", ofInvariant("CL-3"), processLoad)
}

// partDeleted is the run in child processes of a life whose one worker
// appends rows to colShared in two entries, puts a key in the third, and
// deletes the rows of colShared in the fourth, with a checkpoint after
// every second entry, and a life that starts the State Machine at the
// checkpoint that it left. The checkpoint after the second entry flushes
// the rows into parts. The deletion takes the parts out of the state, and
// the checkpoint after it makes that durable.
func partDeleted(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	rng := rand.New(rand.NewPCG(0, 0))
	// The leader of the life gives the first sequence number of each
	// append. The encoding of an entry needs one.
	rows := func(name string) logentry.ColumnarAppend {
		a := colAppend(rng, colShared, "", name)
		a.FirstSeq = 1
		return a
	}
	entries := [][]logentry.Mutation{
		{logentry.TablePut{Key: []byte("k00"), Value: []byte("w0.0.0")}, rows("w0.0.c0")},
		{logentry.TablePut{Key: []byte("k01"), Value: []byte("w0.1.0")}, rows("w0.1.c0")},
		{logentry.TablePut{Key: []byte("k02"), Value: []byte("w0.2.0")}},
		{logentry.TablePut{Key: []byte("k03"), Value: []byte("w0.3.0")}, logentry.ColumnarDelete{TableID: colShared}},
	}
	script := make([][]byte, len(entries))
	for i, mutations := range entries {
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: clockStart, Mutations: mutations})
		if err != nil {
			return nil, 0, fmt.Errorf("encode entry %d of the script: %w", i, err)
		}
		script[i] = data
	}
	return processRun(func(Seed) []Life {
		return []Life{{Load: true, StateOnDisk: true, Checkpoint: 2, Script: script}, {StateOnDisk: true, KeepState: true}}
	})(ctx, root, s, defects)
}

// TestRunFaultsReportsPartsThatStayOnTheDisk runs partDeleted with a defect
// of the removal of the parts: a part that a merge, a rewrite, or a
// deletion replaced stays on the disk after no state names it. The State
// Machine of the life with the script leaves the parts that the deletion
// took out when it closes, and CheckColumnarFiles reports CL-4.
func TestRunFaultsReportsPartsThatStayOnTheDisk(t *testing.T) {
	checkDefect(t, "columnar_parts_stay_on_disk", ofInvariant("CL-4"), partDeleted)
}
