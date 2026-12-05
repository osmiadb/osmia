//go:build osmiatest

package harness_test

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness"
)

// The defects of the storage engine of the Table / State layer. Each breaks
// one invariant of the engine, and the harness reports a violation of that
// invariant under the faults of the completion run. SE-8 and SE-9 need a
// clock that moves a day and two runs of the same calls, which the faults do
// not make: the scale check of the dropped tables and a test of the storage
// engine check them.

// TestRunFaultsReportsAFlushThatDropsAnItem runs crash points with a defect
// of the flush: it leaves out the first item that it would write, and still
// writes the applied record of its memtable. A crash after such a flush
// opens a Table / State layer that names batches whose writes it does not
// hold, and the harness reports SE-1. The scenarios of both kinds flush.
func TestRunFaultsReportsAFlushThatDropsAnItem(t *testing.T) {
	runDefect(t, "flush_drops_an_item", "SE-1", harness.Size{CrashPoints: 1})
}

// TestRunFaultsReportsASnapshotThatReadsLaterBatches runs the changes of a
// bit of a WAL frame in child processes with a defect of the snapshots: a
// snapshot reads the batches that a Write added to its memtables after it.
// The life with the load in a child process holds views of the state while
// it applies later entries, and the harness reports SE-2 when a view reads
// them.
func TestRunFaultsReportsASnapshotThatReadsLaterBatches(t *testing.T) {
	runDefectOf(t, "snapshot_reads_later_batches", ofInvariant("SE-2"), harness.Size{Corruptions: 8}, "frame, in a child process")
}

// TestRunFaultsReportsAMergeThatKeepsAnOlderItem runs kills with a defect of
// the merges: a merge keeps the item of the oldest source of a key. The
// check of the test-only build reads each key before and after each merge,
// finds another value, and stops the DB with bug_detected, which the harness
// reports as SE-3.
func TestRunFaultsReportsAMergeThatKeepsAnOlderItem(t *testing.T) {
	runDefect(t, "merge_keeps_older_item", "SE-3", harness.Size{Kills: 12})
}

// TestRunFaultsReportsASlicePastItsFile runs kills with a defect of the new
// data files: each gets a slice that reaches one key past its largest key.
// The check of the runs of the test-only build reads the keys of the files
// after a merge, and stops the DB, which the harness reports as SE-4.
func TestRunFaultsReportsASlicePastItsFile(t *testing.T) {
	runDefect(t, "slice_past_its_file", "SE-4", harness.Size{Kills: 8})
}

// TestRunFaultsReportsFilesThatStayAfterTheirState runs kills with a defect
// of the removal of the files: the engine does not remove a data file that
// no state keeps. The check of the names of the test-only build after the
// next step finds the file, and stops the DB, which the harness reports as
// SE-5.
func TestRunFaultsReportsFilesThatStayAfterTheirState(t *testing.T) {
	runDefect(t, "files_stay_after_their_state", "SE-5", harness.Size{Kills: 8})
}

// TestRunFaultsReportsAReadThatSkipsChecksums runs the changes of a bit of a
// data file of the storage engine with a defect of the reads of the data
// files: a read of a block does not check its checksum. A changed bit of a
// value in a data file then reaches a Query, which reads other rows than
// before the change, and the harness reports SE-6. With ten shards on disk,
// a subset of changes land in a user-row block that a Query returns without
// failing decode.
func TestRunFaultsReportsAReadThatSkipsChecksums(t *testing.T) {
	runDefectOf(t, "read_skips_checksums", ofInvariant("SE-6"), harness.Size{Corruptions: 160}, "committed file of the storage engine")
}

// TestRunFaultsReportsAReferenceToAMissingValueFile runs clock jumps on a
// server with a defect of the large values: each value reference that a
// step writes names a value file that the state does not hold. The load of
// a server writes large values, the engine moves them into value files in
// about one run in two, and the check of the references of the test-only
// build stops the DB, which the harness reports as SE-7.
func TestRunFaultsReportsAReferenceToAMissingValueFile(t *testing.T) {
	runDefectOf(t, "ref_to_missing_value_file", ofInvariant("SE-7"), harness.Size{ClockJumps: 20}, "as a server reads it")
}

// TestRunFaultsReportsADiskThatKeepsNoFailure runs the failed writes and
// syncs of a server in a flush and in a merge with a defect of the disk of
// the storage engine: it takes a failed operation as one that did not fail.
// After the failure, the engine goes on writing its files, and the harness
// reports SE-10.
func TestRunFaultsReportsADiskThatKeepsNoFailure(t *testing.T) {
	runDefectOf(t, "disk_keeps_no_failure", ofInvariant("SE-10"), harness.Size{WriteFailures: 12}, "of the storage engine")
}

// TestRunFaultsReportsABoundOfTheRawBytes runs kills with a defect of the
// bound of a step: it counts only the raw bytes of the input, with no
// overhead of an item or of a file. The check of the test-only build finds
// a step that wrote more than its bound, and stops the DB, which the harness
// reports as SE-11.
func TestRunFaultsReportsABoundOfTheRawBytes(t *testing.T) {
	runDefect(t, "bound_of_raw_bytes", "SE-11", harness.Size{Kills: 8})
}
