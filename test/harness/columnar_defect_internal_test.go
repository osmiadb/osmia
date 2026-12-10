//go:build osmiatest

package harness

import "testing"

// The defects of the Columnar Store run the load in a child process, whose
// life with the load runs to its end: it makes checkpoints, which flush the
// MemParts into parts, runs the steps of the Columnar Store after each
// entry, and holds views of the state while it does, with the Append-Only
// tables of the load (processLoad).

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

// TestRunFaultsReportsPartsThatStayOnTheDisk runs the load with a defect of
// the removal of the parts: a part that a merge, a rewrite, or a deletion
// replaced stays on the disk after no state names it. The State Machine of
// a life leaves its files when it closes, and CheckColumnarFiles reports
// CL-4.
func TestRunFaultsReportsPartsThatStayOnTheDisk(t *testing.T) {
	checkDefect(t, "columnar_parts_stay_on_disk", ofInvariant("CL-4"), processLoad)
}
