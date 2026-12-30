//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The defects of the storage engine of the Table / State layer. Each breaks
// one invariant of the engine, and the harness reports a violation of that
// invariant. SE-8 and SE-9 need a clock that moves a day and two runs of
// the same calls, which the runs of the faults do not make: the scale check
// of the dropped tables and a test of the storage engine check them.

// processLoad is the run in child processes of a life with the load at the
// boundary between the Journal and the State Machine, which runs to its end
// with checkpoints, and a life that starts the State Machine at the
// checkpoint that it left.
func processLoad(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	every := checkpointEvery(s.Rand(StreamFaults))
	return processRun(func(Seed) []Life {
		return []Life{{Load: true, StateOnDisk: true, Checkpoint: every}, {StateOnDisk: true, KeepState: true}}
	})(ctx, root, s, defects)
}

// putsRun is a crash scenario of the Log Layer and the State Machine in
// which one worker puts a new key in each entry, and the State Machine
// makes a checkpoint after every second entry. Each checkpoint flushes a
// memtable that holds rows alone, so the item that a flush leaves out is a
// row. A put applies on any state, so a start after a crash applies the
// later entries, and the harness checks the layer that it opened.
var putsRun = func() crashRun {
	ops := make([]plannedOp, 6)
	for i := range ops {
		ops[i] = plannedOp{mutations: []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%02d", i), Value: fmt.Appendf(nil, "w0.%d.0", i)}}}
	}
	return crashRun{load: load{workers: [][]plannedOp{ops}}, every: 2}
}()

// TestRunFaultsReportsAFlushThatDropsAnItem runs the crash points of
// putsRun in this process with a defect of the flush: it leaves out the
// first item that it would write, and still writes the applied record of
// its memtable. The first checkpoint flushes, and a crash after the flush
// opens a Table / State layer that names the batch of the row that the
// flush left out, without the row. The harness reports SE-1.
func TestRunFaultsReportsAFlushThatDropsAnItem(t *testing.T) {
	checkDefect(t, "flush_drops_an_item", ofInvariant("SE-1"), func(ctx context.Context, root string, s Seed, _ []string) (*Result, int, error) {
		return runCrashPointsOf(ctx, root, s, runtime.GOMAXPROCS(0), putsRun)
	})
}

// TestRunFaultsReportsASnapshotThatReadsLaterBatches runs the load in a
// child process with a defect of the snapshots: a snapshot reads the
// batches that a Write added to its memtables after it. The life with the
// load holds views of the state while it applies later entries, and the
// harness reports SE-2 when a view reads them.
func TestRunFaultsReportsASnapshotThatReadsLaterBatches(t *testing.T) {
	checkDefect(t, "snapshot_reads_later_batches", ofInvariant("SE-2"), processLoad)
}

// TestLiveMachineReportsSE2WhenCheckpointMatchesView checks that a view opened
// at the same LSN as a checkpoint still observes later batches in its active
// memtable, so CheckViews catches snapshot_reads_later_batches even when
// checkpointEvery equals viewEvery.
func TestLiveMachineReportsSE2WhenCheckpointMatchesView(t *testing.T) {
	lm, err := check.OpenMachine(vfs.NewMem(), "state", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := lm.Close(); err != nil {
			t.Errorf("close the state machine: %v", err)
		}
	}()
	testport.SetDefect("snapshot_reads_later_batches", true)
	t.Cleanup(func() { testport.SetDefect("snapshot_reads_later_batches", false) })

	live := &liveMachine{m: lm.Machine, every: viewEvery, hold: true}
	var commits []history.Commit
	for i := 1; i <= viewEvery+1; i++ {
		lsn := logentry.LSN(i)
		data, err := logentry.EncodeEntry(logentry.Entry{
			LSN:        lsn,
			LeaderTime: ids.StampOf(time.Unix(int64(i), 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k00"), Value: fmt.Appendf(nil, "v%d", i)}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := live.Apply(logentry.NewTicket(0, lsn), data); err != nil {
			t.Fatalf("apply LSN %d: %v", lsn, err)
		}
		commits = append(commits, history.Commit{LSN: lsn, Data: data})
	}
	views, err := live.readViews()
	if err != nil {
		t.Fatal(err)
	}
	vs := check.CheckViews(commits, views)
	if !slices.ContainsFunc(vs, ofInvariant("SE-2").is) {
		t.Fatalf("with every=%d and snapshot_reads_later_batches, CheckViews reported %v, want an SE-2 violation", viewEvery, vs)
	}
}

// TestRunFaultsReportsAMergeThatKeepsAnOlderItem runs the setup of the load
// on a server with the small thresholds, with a defect of the merges: a
// merge keeps the item of the oldest source of a key. The check of the
// test-only build reads each key before and after each merge, finds
// another value, and stops the DB with bug_detected, which the harness
// reports as SE-3.
func TestRunFaultsReportsAMergeThatKeepsAnOlderItem(t *testing.T) {
	checkDefect(t, "merge_keeps_older_item", ofInvariant("SE-3"), serverScript(setupOnly))
}

// TestRunFaultsReportsASlicePastItsFile runs the setup of the load on a
// server with the small thresholds, with a defect of the new data files:
// each gets a slice that reaches one key past its largest key. The check of
// the runs of the test-only build reads the keys of the files after a
// merge, and stops the DB, which the harness reports as SE-4.
func TestRunFaultsReportsASlicePastItsFile(t *testing.T) {
	checkDefect(t, "slice_past_its_file", ofInvariant("SE-4"), serverScript(setupOnly))
}

// TestRunFaultsReportsFilesThatStayAfterTheirState runs the setup of the
// load on a server with the small thresholds, with a defect of the removal
// of the files: the engine does not remove a data file that no state keeps.
// The check of the names of the test-only build after the next step finds
// the file, and stops the DB, which the harness reports as SE-5.
func TestRunFaultsReportsFilesThatStayAfterTheirState(t *testing.T) {
	checkDefect(t, "files_stay_after_their_state", ofInvariant("SE-5"), serverScript(setupOnly))
}

// TestRunFaultsReportsAReadThatSkipsChecksums runs the change of a bit of a
// value of a row in a data file of the storage engine of a server, with a
// defect of the reads of the data files: a read of a block does not check
// its checksum. Each life reads the row, so the Query of the life after the
// change reads the changed value instead of stopping with data_corrupted,
// and the harness reports SE-6.
func TestRunFaultsReportsAReadThatSkipsChecksums(t *testing.T) {
	checkDefect(t, "read_skips_checksums", ofInvariant("SE-6"), serverFaultRun(planServerEngineValueFlip))
}

// TestRunFaultsReportsAReferenceToAMissingValueFile runs the setup of the
// load on a server with the small thresholds, with a defect of the large
// values: each value reference that a step writes names a value file that
// the state does not hold. The check of the references of the test-only
// build stops the DB, which the harness reports as SE-7.
func TestRunFaultsReportsAReferenceToAMissingValueFile(t *testing.T) {
	checkDefect(t, "ref_to_missing_value_file", ofInvariant("SE-7"), serverScript(setupOnly))
}

// TestRunFaultsReportsADiskThatKeepsNoFailure runs the load on a server
// whose first sync of a file of the storage engine in a flush fails, with a
// defect of the disk of the storage engine: it takes a failed operation as
// one that did not fail. After the failed sync of its data file, the flush
// goes on and writes the next manifest, and the harness reports SE-10.
func TestRunFaultsReportsADiskThatKeepsNoFailure(t *testing.T) {
	checkDefect(t, "disk_keeps_no_failure", ofInvariant("SE-10"), serverFaultRun(func(Seed) []serverLife {
		return []serverLife{
			{load: true, small: true, disk: []DiskFault{{Op: DiskSync, Step: StepFlush, Errno: syscall.EIO}}, want: events.WriteFailed(dberr.Msg{}).Event()},
			{small: true},
		}
	}))
}

// TestRunFaultsReportsABoundOfTheRawBytes runs the setup of the load on a
// server with the small thresholds, with a defect of the bound of a step:
// it counts only the raw bytes of the input, with no overhead of an item or
// of a file. The check of the test-only build finds a step that wrote more
// than its bound, and stops the DB, which the harness reports as SE-11.
func TestRunFaultsReportsABoundOfTheRawBytes(t *testing.T) {
	checkDefect(t, "bound_of_raw_bytes", ofInvariant("SE-11"), serverScript(setupOnly))
}
