//go:build osmiatest

package harness

import (
	"context"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

// TestRunFaultsReportsACommitWithoutFsync runs the crash points of the
// scenario of batches on a server with the default thresholds, with a
// defect of the WAL: the WAL commits each group without the sync of its
// frame. The commits after the setup stay in one WAL segment, so a crash
// that loses what is not durable after a batch succeeded loses its entry,
// and the harness reports TX-1 (commitWithoutFsyncServerCrashRun).
func TestRunFaultsReportsACommitWithoutFsync(t *testing.T) {
	checkDefect(t, "commit_without_fsync", ofInvariant("TX-1"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		run := commitWithoutFsyncServerCrashRun
		run.seed, run.defects = s, defects
		return runServerCrashPointsWith(ctx, root, run)
	})
}

// TestRunFaultsReportsAnIgnoredFailedFsync runs the load on a server whose
// first sync of a WAL segment after the start fails, with a defect of the
// WAL: the WAL ignores a failed sync of a frame, and commits the group. The
// syncs of the WAL segments after the start are the syncs of their frames,
// so the server does not stop after the failed sync, and the harness
// reports EL-3.
func TestRunFaultsReportsAnIgnoredFailedFsync(t *testing.T) {
	checkDefect(t, "ignore_failed_fsync", ofInvariant("EL-3"), serverFaultRun(func(Seed) []serverLife {
		return []serverLife{
			{load: true, disk: []DiskFault{{Op: DiskSync, File: ".wal", Errno: syscall.EIO, Served: true}}, want: events.WriteFailed("").Event()},
			{},
		}
	}))
}

// TestRunFaultsReportsCommitLogDropsSecondShard runs the setup of the load
// on a server with a defect of the CommitLog: it drops the second shard of
// an entry of more than one shard. The setup commits such entries, and the
// harness reports SH-4 for the CommitLog, TX-1 for the lost writes, or the
// stop of the server that finds the break.
func TestRunFaultsReportsCommitLogDropsSecondShard(t *testing.T) {
	checkDefect(t, "commitlog_drops_second_shard", violationKind{name: "SH-4, TX-1, or a stop with the exit code 1", is: func(v Violation) bool {
		return v.Invariant == "SH-4" || v.Invariant == "TX-1" || (v.Check == CheckNameStop && strings.Contains(v.Message, "code 1"))
	}}, serverScript(setupOnly))
}

// TestRunFaultsReportsEventsWithoutTableChanges runs the load in a child
// process with a defect of the State Machine: it writes the events of an
// entry with an event, and drops the table changes of the entry. Every State
// Machine has the defect, in this process and in the child process, so the
// replay and the history check build the same state, and the model check
// reports TX-2 for the entries of the load that write rows and emit events.
func TestRunFaultsReportsEventsWithoutTableChanges(t *testing.T) {
	checkDefect(t, "events_without_table_changes", ofInvariant("TX-2"), processLoad)
}

// TestRunFaultsReportsEventsWithoutTableChangesOnAServer runs the setup of
// the load on a server with the defect of
// TestRunFaultsReportsEventsWithoutTableChanges. Each batch of the setup
// that writes rows emits events in the same entry, and the State Machine of
// the server drops the rows of such an entry. The last life reads the state
// that the server kept at its stop, and the model check of each shard
// reports TX-2.
func TestRunFaultsReportsEventsWithoutTableChangesOnAServer(t *testing.T) {
	checkDefect(t, "events_without_table_changes", ofInvariant("TX-2"), serverScript(setupOnly))
}
