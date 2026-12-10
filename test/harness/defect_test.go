//go:build osmiatest

package harness_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness"
)

// TestModelCheckReportsADefectThatEveryStateMachineRepeats runs the load of a
// fixed seed with a defect of the State Machine in how it writes a layer.
// Every State Machine of the process has the defect, so the replay and the
// history check, which apply the entries through a State Machine, build the
// same wrong state, and report nothing. The model check reports it, and so
// does the check of the views of the run, which compares them with the same
// model.
func TestModelCheckReportsADefectThatEveryStateMachineRepeats(t *testing.T) {
	for _, tc := range []struct {
		defect   string
		contains string
	}{
		{"wrong_table_value", "the table / state layer has a value of"},
		{"wrong_stream_event", "of the stream layer is not the event"},
	} {
		t.Run(tc.defect, func(t *testing.T) {
			testport.SetDefect(tc.defect, true)
			t.Cleanup(func() { testport.SetDefect(tc.defect, false) })
			res, err := harness.Run(t.Context(), harness.Config{Seed: harness.FixedSeeds()[0], LogLayer: harness.Mem, Root: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			ops, err := harness.Ops(res.History)
			if err != nil {
				t.Fatal(err)
			}
			hv, err := harness.CheckHistory(ops, res.Commits, res.Live)
			if err != nil {
				t.Fatal(err)
			}
			if len(hv) > 0 {
				t.Errorf("the history check through the State Machine reported %v", hv)
			}
			if rv := harness.CheckReplay(res.Live, res.Replays); len(rv) > 0 {
				t.Errorf("the replay check reported %v", rv)
			}
			mv := harness.CheckModel(res.Commits, res.Live, res.Layers)
			if len(mv) == 0 {
				t.Fatal("the model check reported no violation for the defect")
			}
			for _, v := range mv {
				if v.Invariant != "TX-2" || !strings.Contains(v.Message, tc.contains) {
					t.Errorf("violation %q is not of TX-2, or does not say %q", v, tc.contains)
				}
			}
			for _, v := range res.Violations {
				if !slices.Contains(mv, v) && (v.Check != harness.CheckNameEngine || v.Invariant != "SE-2") {
					t.Errorf("the run found the violation %q, which is neither of the model check nor of the check of the views", v)
				}
			}
			if res.Kept == "" {
				t.Errorf("the run found %d violations and was not kept", len(res.Violations))
			}
		})
	}
}

// runDefect runs the faults of size with the defect switch defect on, with the
// first fixed seed by default, a new seed with -seed=new, or the seed of
// -seed. It fails the test unless a run reports a violation of the invariant,
// and unless each run with a violation is kept.
func runDefect(t *testing.T, defect, invariant string, size harness.Size) {
	t.Helper()
	runDefectOf(t, defect, ofInvariant(invariant), size, "")
}

// violationKind says which violations a run with a defect reports: its name
// for the log, and whether a violation is of the kind.
type violationKind struct {
	name string
	is   func(harness.Violation) bool
}

// ofInvariant returns the kind of the violations of the invariant.
func ofInvariant(invariant string) violationKind {
	return violationKind{name: invariant, is: func(v harness.Violation) bool { return v.Invariant == invariant }}
}

// runDefectOf runs the faults of size with the defect switch defect on, with
// only the variants whose names hold variant. It fails the test unless a run
// reports a violation of the kind, and unless each run with a violation is
// kept. No run starts after the first run that reports a violation of the
// kind, because a later run would show nothing more. So size is the most
// runs, for a seed whose first runs miss the defect.
//
// A test binary with the race detector skips these runs. They show that the
// checks find a defect, and the test-only build without the race detector
// runs them. The server code that they run is the code of the runs without
// a defect, which the race detector checks in the other tests.
func runDefectOf(t *testing.T, defect string, kind violationKind, size harness.Size, variant string) {
	t.Helper()
	harness.NeedProcesses(t)
	if raceDetector {
		t.Skip("the runs with a defect switch run in the test-only build without the race detector")
	}
	seed, err := resolveDefectSeed(*seedFlag, harness.NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the seed is %s; run it again with: go test -tags osmiatest ./test/harness -run '^%s$' -processes -seed=%s", seed, t.Name(), seed)
	rep, err := harness.RunFaults(t.Context(), harness.FaultConfig{Seed: seed, Root: t.TempDir(), Size: size, Defects: []string{defect}, Variant: variant, Enough: func(res *harness.Result) bool {
		return slices.ContainsFunc(res.Violations, kind.is)
	}})
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, res := range rep.Failed {
		if res.Kept == "" {
			t.Errorf("the run of the %s found %d violations, and was not kept", res.Fault, len(res.Violations))
		}
		if slices.ContainsFunc(res.Violations, kind.is) {
			found++
		}
	}
	t.Logf("with the defect %s, %d of the %d runs of the faults %+v of the variants %q found violations, and %d of them a violation of %s", defect, len(rep.Failed), rep.Runs, size, variant, found, kind.name)
	if rep.Runs == 0 {
		t.Errorf("the faults %+v have no variant whose name holds %q", size, variant)
	}
	if found == 0 {
		for i, res := range rep.Failed {
			for j, v := range res.Violations {
				t.Logf("failed run %d violation %d: check=%q invariant=%q msg=%q", i, j, v.Check, v.Invariant, v.Message)
			}
		}
		t.Errorf("with the defect %s, no run of the faults %+v of the variants %q reported a violation of %s", defect, size, variant, kind.name)
	}
}

// TestRunFaultsReportsACommitWithoutFsync runs the crash points of the
// completion size with a defect of the WAL: the WAL commits each group
// without the sync of its frame. A crash that loses what is not durable then
// loses the entries of operations that succeeded, and the harness reports
// TX-1. A scenario reaches the defect with such a crash after an operation
// succeeded and before the WAL starts its second segment. After that, a crash
// that loses the frames leaves a segment with no frame before the next
// segment, and the WAL does not open. Most scenarios have such a crash, and
// the size runs several scenarios.
func TestRunFaultsReportsACommitWithoutFsync(t *testing.T) {
	runDefect(t, "commit_without_fsync", "TX-1", harness.Size{CrashPoints: harness.CompletionSize.CrashPoints})
}

// TestRunFaultsReportsEventsWithoutTableChanges runs kills with a defect of
// the State Machine: it writes the events of an entry with an event, and
// drops the table changes of the entry. Every State Machine has the defect,
// in this process and in the child processes, so the replay and the history
// check build the same state, and the model check reports TX-2. A kill run
// in a child process reaches the defect when an entry with an event and a
// table change commits before the kill. A kill early in the life can land
// before that, so the size runs each variant of the kill three times.
// TestRunFaultsReportsEventsWithoutTableChangesOnAServer runs the kills of a
// server alone.
func TestRunFaultsReportsEventsWithoutTableChanges(t *testing.T) {
	runDefect(t, "events_without_table_changes", "TX-2", harness.Size{Kills: 3 * harness.ShortSize().Kills})
}

// TestRunFaultsReportsALeaderTimeThatGoesBack runs clock jumps with a defect
// of the leader clock: the leader time goes back when the clock under it goes
// back. Each run of a clock jump makes that clock go back by at least one
// second while the load runs, so the leader times of the committed entries go
// back, and the harness reports TX-7. The State Machine refuses the entry
// whose leader time goes back, so the run also reports the stop and the
// replay that ended there. A run misses the defect only when no entry
// commits after the jump back, so the size runs ten of them.
func TestRunFaultsReportsALeaderTimeThatGoesBack(t *testing.T) {
	runDefect(t, "leader_time_goes_back", "TX-7", harness.Size{ClockJumps: 10})
}

// TestRunFaultsReportsANowThatGoesBack runs clock jumps with a defect of
// NOW(): NOW() takes the time of the clock of the operating system, as the
// server reads it, and not the transaction time. After a jump back of that
// clock, the leader time stays where it was, so the server goes on, and
// NOW() goes back. A request that starts after a request with NOW() ended
// then gets a NOW() before the NOW() or the commit time of that request, and
// the history check reports it as a violation of TX-7. A run misses the
// defect only when few requests with NOW() follow the first jump back: 129
// or 130 of the 140 runs of the first fixed seed found it in each of three
// runs of the test, and so did each of the first seven runs. So ten runs are
// enough, and the test ends at the first run that finds the defect. The
// defect of the leader clock does not show NOW() going back in this way: the
// server stops at the first entry after the jump back, and the load commits
// an entry before almost every request with NOW() that starts after the
// jump. The other variants of the clock jumps cannot meet the defect: a run
// in the process sends no request with NOW(), and the clock of the TTL does
// not go back. So the test runs only the clock jumps of a server.
func TestRunFaultsReportsANowThatGoesBack(t *testing.T) {
	runDefectOf(t, "now_goes_back", violationKind{name: "TX-7 of NOW() going back", is: func(v harness.Violation) bool {
		return v.Check == harness.CheckNameHistory && v.Invariant == "TX-7" && strings.Contains(v.Message, "NOW()") && strings.Contains(v.Message, "does not go back")
	}}, harness.Size{ClockJumps: 10}, serverClockJumps)
}

// TestRunFaultsReportsAUUIDv7ThatGoesBack runs clock jumps with a defect of
// uuidv7(): a UUID takes the millisecond of the clock under the leader, with
// a random counter. A request that starts after a jump back of the clock
// then gets UUIDs that are less than those of a request that ended before
// it, and the history check reports that the values of uuidv7() do not grow
// in the order of their generation. Almost every run on a server meets the
// defect, and the size runs twenty runs on a server.
func TestRunFaultsReportsAUUIDv7ThatGoesBack(t *testing.T) {
	runDefectOf(t, "uuidv7_goes_back", violationKind{name: "the order of uuidv7()", is: func(v harness.Violation) bool {
		return v.Check == harness.CheckNameHistory && strings.Contains(v.Message, "the values of uuidv7() grow in the order of their generation")
	}}, harness.Size{ClockJumps: 40}, "")
}

// TestRunFaultsReportsAnIgnoredFailedFsync runs write failures with a defect
// of the WAL: the WAL ignores a failed sync of a frame, and commits the
// group. The child process or the server then does not stop after the
// failed sync, and the harness reports EL-3. Half of the write failures make
// a sync fail: in a child process, or of a server. Less than half of those
// fail the sync of a WAL frame. The others fail the sync of the header of a
// WAL segment, or of another file, and the DB still stops. So the size runs
// 40 failed syncs.
func TestRunFaultsReportsAnIgnoredFailedFsync(t *testing.T) {
	runDefect(t, "ignore_failed_fsync", "EL-3", harness.Size{WriteFailures: 80})
}

// The defects of the batches run clock jumps. Of each two runs, one jumps
// the clock of a run in the process, which runs no batch, and one jumps the
// clock of a server. A run on a server runs the whole load in its first
// life, and SIGTERM stops it. A second life reads every table. The checks
// then read the history, the entries, and the state at the stop of the
// second life. A defect breaks its invariant in a run on a server only when
// the load meets it, so each size gives its defect more than ten runs that
// meet it on average, and a chance under one in a million that no run meets
// it.

// TestRunFaultsReportsACommitWithoutAConflictCheck runs clock jumps with a
// defect of the commit of a batch: the leader checks no conflict on the rows
// that a transaction read. Two batches that read and write the same hot row
// at the same time then both commit, and the later one writes a value that
// its statements do not give on the state before its entry. The history
// check reports TX-3. About one run on a server in three meets the defect.
func TestRunFaultsReportsACommitWithoutAConflictCheck(t *testing.T) {
	runDefect(t, "commit_without_conflict_check", "TX-3", harness.Size{ClockJumps: 80})
}

// TestRunFaultsReportsAStatementThatRecordsItsFirstTableOnly runs clock
// jumps with a defect of the record of the reads: a statement records the
// reads of the rows of only the first table whose rows it reads. A batch
// whose query reads a second table, and that writes, then commits also when
// a batch that committed after its snapshot wrote a row of the second table
// that the query read. Its read, or the rows that it writes from what it
// read, differ from what its statements give on the state before its entry,
// and the history check reports TX-3. Only the queries of the load read
// more than one table in one statement, so the checks of the queries find
// the defect, and the checks of the other reads cannot. The runs in the
// process send no query, so the test runs only the clock jumps of a server.
// About one in eleven meets the defect, so the size runs 150 of them.
func TestRunFaultsReportsAStatementThatRecordsItsFirstTableOnly(t *testing.T) {
	runDefectOf(t, "statement_records_first_table_only", ofInvariant("TX-3"), harness.Size{ClockJumps: 150}, "as a server reads it")
}

// TestRunFaultsReportsASnapshotThatMissesTheLastCommit runs clock jumps with
// a defect of the snapshots: a batch that does not run alone, or a query,
// can read the view of the state of the snapshot before it, which can miss
// the last commit. A request that starts after a batch committed then can
// read the state without the batch. The history check reports TX-4. About
// one run on a server in four meets the defect.
func TestRunFaultsReportsASnapshotThatMissesTheLastCommit(t *testing.T) {
	runDefect(t, "snapshot_misses_last_commit", "TX-4", harness.Size{ClockJumps: 140})
}

// TestRunFaultsReportsANullInAColumnThatDoesNotAllowNull runs clock jumps
// with a defect of the writes of rows: a statement writes NULL into a column
// that does not allow NULL. The load sets the amount of a hot row to NULL,
// and the server then commits it. The state check reports TX-5 for the
// entry and for the row in the state. A later read of the row fails with
// INTERNAL. About two runs on a server in three meet the defect.
func TestRunFaultsReportsANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	runDefect(t, "null_in_not_null_column", "TX-5", harness.Size{ClockJumps: 40})
}

// TestRunFaultsReportsAnEntryThatAnUpdateKeeps runs clock jumps with a
// defect of the entries: an UPDATE that changes the values of the columns
// of an index, of a unique constraint, or of the key of a link keeps the
// entry of the old values of the row. The load updates the indexed column
// and the unique column of npTable, the column of apTable that its indexed
// generated column follows, and the link of emTable, so the state check
// reports TX-5 for an entry that no row gives. The check of the entries of
// each commit reports TX-2 for the delete of the entry that the entry lacks.
// About half of the runs of the clock jumps are runs on a server, and
// almost every one of them meets the defect.
func TestRunFaultsReportsAnEntryThatAnUpdateKeeps(t *testing.T) {
	runDefect(t, "entry_kept_on_update", "TX-5", harness.Size{ClockJumps: 30})
}

// TestRunFaultsReportsAStatementThatIgnoresItsTenant runs clock jumps with a
// defect of the statements: the tables of a statement of a transaction with
// a tenant ID do not get the tenant ID. A read of a table with a tenant
// column in a batch or a Query with a tenant ID then returns the rows of
// every tenant, and an UPDATE, a DELETE, or a TRUNCATE TABLE changes or
// removes them. The history check reports TN-1. The setup inserts rows of
// each tenant into the tables with a tenant column, and many requests of the
// load read or write such a table with a tenant ID, so almost every run on a
// server meets the defect.
func TestRunFaultsReportsAStatementThatIgnoresItsTenant(t *testing.T) {
	runDefect(t, "statement_ignores_tenant", "TN-1", harness.Size{ClockJumps: 24})
}

// TestRunFaultsReportsAPurgeThatKeepsRowsOfLaterTables runs clock jumps with
// a defect of PURGE TENANT: it removes the rows of the tenant only from the
// first table with a tenant column. The setup creates two such tables, with
// rows of each tenant, and about two requests of the load in a hundred purge
// a tenant. A read after the purge, at the latest the read of every table in
// the last life, then returns a row of the tenant that a batch before the
// purge wrote, and the history check reports TN-2. About four runs on a
// server in five meet the defect.
func TestRunFaultsReportsAPurgeThatKeepsRowsOfLaterTables(t *testing.T) {
	runDefect(t, "purge_keeps_later_tables", "TN-2", harness.Size{ClockJumps: 30})
}

// TestRunFaultsReportsARecordOfAKeyThatTheLeaderIgnores runs clock jumps with
// a defect of the idempotency keys: the leader takes each record of a key
// for an expired one, so a request whose key has a valid record runs again.
// Clients of the load send some requests with a key once more after their
// answers, and send some at once from two workers. When a first send
// committed, a later one runs again, and fails on its marker or its rows.
// The history check reports TX-6. About nine runs on a server in ten meet
// the defect.
func TestRunFaultsReportsARecordOfAKeyThatTheLeaderIgnores(t *testing.T) {
	runDefect(t, "idempotency_record_ignored", "TX-6", harness.Size{ClockJumps: 20})
}

func TestRunFaultsReportsATenantRoutedToWrongShard(t *testing.T) {
	runDefect(t, "route_tenant_to_wrong_shard", "SH-1", harness.Size{ClockJumps: 20})
}

func TestRunFaultsReportsIgnoredMinCatalogVersion(t *testing.T) {
	runDefect(t, "ignore_min_catalog_version", "SH-3", harness.Size{ClockJumps: 20})
}

func TestRunFaultsReportsCommitLogDropsSecondShard(t *testing.T) {
	runDefectOf(t, "commitlog_drops_second_shard", violationKind{
		name: "SH-4 or TX-1",
		is: func(v harness.Violation) bool {
			return v.Invariant == "SH-4" || v.Invariant == "TX-1" || (v.Check == harness.CheckNameStop && strings.Contains(v.Message, "code 1"))
		},
	}, harness.Size{Kills: 20}, "")
}

// The defects of the Streams run the clock jumps of a server, whose load
// emits events, truncates the Streams, purges tenants, and reads the
// Streams. The runs in the process write no events through a server, so the
// tests leave them out. Each load of a server has the requests that meet
// these defects: each batch of its setup emits two events to one Stream with
// the rows of the batch, a burst passes a limit of its Stream, and a batch
// purges a tenant that has events. So each run on a server meets the defect,
// and the size runs three of them.

// serverClockJumps is the variant of the clock jumps of a server.
const serverClockJumps = "as a server reads it"

// TestRunFaultsReportsAStreamSeqThatDoesNotGrow runs clock jumps with a
// defect of the Adjudicator: each event after the first of a Stream on a
// shard gets the sequence number of the event before it. The second event of
// each batch of the setup then has the sequence number of the first, and the
// history check reports EV-1.
func TestRunFaultsReportsAStreamSeqThatDoesNotGrow(t *testing.T) {
	runDefectOf(t, "stream_seq_not_monotonic", ofInvariant("EV-1"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsAStreamOverItsLimits runs clock jumps with a defect of
// the Adjudicator: an EMIT checks neither max_size nor max_size_per_tenant.
// The burst of the load emits more bytes than a limit of 1 MiB of its
// Stream, so the Stream then holds more bytes than its limit, and the
// history check reports EV-9.
func TestRunFaultsReportsAStreamOverItsLimits(t *testing.T) {
	runDefectOf(t, "stream_ignores_max_size", ofInvariant("EV-9"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsAStreamThatIgnoresItsTenant runs clock jumps with a
// defect of the statements: an event of a transaction with a tenant ID gets
// no tenant, and a read of a Stream with a tenant ID reads the events of
// every tenant of its shard. The entry of the setup of each tenant appends
// events of no tenant, and the history check reports TN-1.
func TestRunFaultsReportsAStreamThatIgnoresItsTenant(t *testing.T) {
	runDefectOf(t, "stream_ignores_tenant", ofInvariant("TN-1"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsAPurgeThatKeepsTheEventsOfItsTenant runs clock jumps
// with a defect of the Adjudicator: PURGE TENANT keeps the events of the
// tenant. The tenant that the load purges has the events of its setup, and
// the read of every Stream in the last life then returns them, so the
// history check reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsTheEventsOfItsTenant(t *testing.T) {
	runDefectOf(t, "purge_keeps_stream_events", ofInvariant("TN-2"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// The defects of the scheduled events run the clock jumps of a server too.
// Before its other requests, worker 0 of each load sends the requests that
// meet them (schedSetupOps), on the events that the setup scheduled for an
// hour, so each run on a server meets the defect.

// TestRunFaultsReportsAnEventVisibleBeforeItsTime runs clock jumps with a
// defect of the Adjudicator: it makes each scheduled event of a Stream
// visible when it decides a request that references the Stream. The first
// request of worker 0 emits to the Stream of the scheduled events, whose
// events of the setup become visible an hour early, and the history check
// reports EV-5.
func TestRunFaultsReportsAnEventVisibleBeforeItsTime(t *testing.T) {
	runDefectOf(t, "stream_visible_early", ofInvariant("EV-5"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsACanceledEventThatBecomesVisible runs clock jumps with
// a defect of the Adjudicator: a CANCEL makes its event visible. A
// Transaction of worker 0 emits an event that becomes visible after an hour
// and cancels it, and the history check reports EV-5 for the entry that
// makes the canceled event visible.
func TestRunFaultsReportsACanceledEventThatBecomesVisible(t *testing.T) {
	runDefectOf(t, "cancel_makes_event_visible", ofInvariant("EV-5"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsACancelAfterTheEventBecameVisible runs clock jumps with
// a defect of the Adjudicator: a CANCEL whose receipt names no scheduled
// event succeeds. A Transaction of worker 0 emits an event that is visible
// at its commit and cancels it, which commits then, and the history check
// reports EV-5.
func TestRunFaultsReportsACancelAfterTheEventBecameVisible(t *testing.T) {
	runDefectOf(t, "cancel_after_visible", ofInvariant("EV-5"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsTwoScheduledEventsWithOneName runs clock jumps with a
// defect of the Adjudicator: a scheduled event does not hold its name. The
// first request of worker 0 emits an event with the name of the event of
// the setup, with ON CONFLICT IGNORE, which then schedules a second event
// with the name, and the history check reports EV-5.
func TestRunFaultsReportsTwoScheduledEventsWithOneName(t *testing.T) {
	runDefectOf(t, "stream_name_not_held", ofInvariant("EV-5"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsEventsWithoutTableChangesOnAServer runs the kills of a
// server with the defect of TestRunFaultsReportsEventsWithoutTableChanges.
// Each batch of the setup of a load writes rows and emits events in one
// entry, and the State Machine of the server drops the rows of such an
// entry. The last life of a run reads the state that the server kept at its
// stop, and the model check of each shard reports TX-2. A kill in the setup
// can land before these entries, so the size runs each of the six variants
// of a kill of a server twice.
func TestRunFaultsReportsEventsWithoutTableChangesOnAServer(t *testing.T) {
	runDefectOf(t, "events_without_table_changes", ofInvariant("TX-2"), harness.Size{Kills: 12}, "of a server")
}

// TestRunFaultsReportsAnAlterThatRewritesRows runs clock jumps of a server
// with a defect of the sync of the catalog: the sync of an immediate ALTER
// TABLE of a standard table to a Data Shard writes each row of the table
// again. The worker of the changes of each load changes the definition of
// altA, whose rows the setup inserts on the global shard, so each run on a
// server meets the defect, and the check of the online changes reports
// OP-1.
func TestRunFaultsReportsAnAlterThatRewritesRows(t *testing.T) {
	runDefectOf(t, "alter_table_rewrites_rows", ofInvariant("OP-1"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// TestRunFaultsReportsACommitAcrossAChangeOfAPartThatItUsed runs clock
// jumps of a server with a defect of the commit: a change of a part of the
// definition of a column that a statement of a transaction used, such as
// the DEFAULT of a column that an INSERT left out, or the type of a column
// that it read, is no conflict. The worker of the changes of each load runs
// a Transaction that uses the part across each such change of altTypes, so
// each run on a server meets the defect: the Transaction commits, and the
// check of the online changes reports TX-3.
func TestRunFaultsReportsACommitAcrossAChangeOfAPartThatItUsed(t *testing.T) {
	runDefectOf(t, "used_column_part_kept", ofInvariant("TX-3"), harness.Size{ClockJumps: 3}, serverClockJumps)
}

// The defects of the Consumers run the clock jumps of a server, whose load
// emits events to the Streams of the Consumers while the workers of the
// Consumers take and settle them (consumerload.go). The runs in the process
// have no Consumer, so the tests leave them out. c_fan delivers from the
// start of the load, and each worker keeps its first delivery. In a life with
// jumps of the clock, after the workers of the load, a worker that kept a
// delivery moves the clock forward past each ack_wait and settles what it
// kept (consumerworker.go). So most runs meet each defect, and the sizes run
// six runs.

// TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops runs clock jumps
// with a defect of the Adjudicator: a delivery whose ack_wait passed ends as
// an ACK ends it. The move of the clock forward after the workers of the load
// passes the ack_wait of the deliveries that the workers kept, and the check
// of the Consumers reports EV-2 for the event that leaves its Consumer with
// no ACK.
func TestRunFaultsReportsAnExpiredDeliveryThatTheConsumerDrops(t *testing.T) {
	runDefectOf(t, "consumer_drops_expired_delivery", ofInvariant("EV-2"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsAnAcknowledgedEventDeliveredAgain runs clock jumps with
// a defect of the Adjudicator: an ACK makes its event wait for a redelivery,
// as a NAK does. The check of the Consumers reports EV-3 for the ACK after
// which the Consumer keeps the event.
func TestRunFaultsReportsAnAcknowledgedEventDeliveredAgain(t *testing.T) {
	runDefectOf(t, "consumer_redelivers_acked_event", ofInvariant("EV-3"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsASettlementAfterItsAckWait runs clock jumps with a
// defect of the Adjudicator: a settlement of a delivery whose ack_wait
// passed still takes effect. After the move of the clock forward, a worker
// of the Consumers settles the deliveries that it kept at once, before the
// server ends them, and the check of the Consumers reports EV-4 for each
// settlement that commits after the deadline of its delivery.
func TestRunFaultsReportsASettlementAfterItsAckWait(t *testing.T) {
	runDefectOf(t, "ack_after_expiry", ofInvariant("EV-4"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsDeliveriesOutOfOrder runs clock jumps with a defect of
// the Adjudicator: a first delivery of a tenant takes its newest event that
// it can take. The flood of each load leaves many events of one tenant
// waiting, and the check of the Consumers reports EV-5 for a delivery that
// leaves an older event waiting.
func TestRunFaultsReportsDeliveriesOutOfOrder(t *testing.T) {
	runDefectOf(t, "consumer_delivers_out_of_order", ofInvariant("EV-5"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsTwoEventsOfAnOrderingKeyInProcess runs clock jumps
// with a defect of the Adjudicator: a first delivery takes an event whose
// ordering key an event in process holds. About half of the events of the
// Consumers have one of three ordering keys, and the check of the Consumers
// reports EV-6.
func TestRunFaultsReportsTwoEventsOfAnOrderingKeyInProcess(t *testing.T) {
	runDefectOf(t, "consumer_ignores_ordering_key", ofInvariant("EV-6"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsATenantOverMaxInflight runs clock jumps with a defect
// of the Adjudicator: a first delivery does not check
// max_inflight_per_tenant. The flood of each load gives one tenant more
// events than the limit of c_fan, and the check of the Consumers reports
// EV-7.
func TestRunFaultsReportsATenantOverMaxInflight(t *testing.T) {
	runDefectOf(t, "consumer_ignores_max_inflight", ofInvariant("EV-7"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsATenantThatStarvesTheOthers runs clock jumps with a
// defect of the Adjudicator: a decision of the deliveries goes on with the
// tenant that it delivered to. The flood of each load makes two tenants of
// one shard wait for their deliveries, and the check of the Consumers
// reports EV-8, also on the deliveries of one entry.
func TestRunFaultsReportsATenantThatStarvesTheOthers(t *testing.T) {
	runDefectOf(t, "consumer_starves_other_tenants", ofInvariant("EV-8"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsADLQOverItsMaxSize runs clock jumps with a defect of
// the Adjudicator: the DLQ deletes no event for its dead_letter_max_size.
// Each load emits two events of almost 1 MiB that the workers TERM, and the
// check of the Consumers reports EV-9.
func TestRunFaultsReportsADLQOverItsMaxSize(t *testing.T) {
	runDefectOf(t, "consumer_ignores_dlq_max_size", ofInvariant("EV-9"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers runs clock jumps
// with a defect of the Adjudicator: PURGE TENANT keeps the state of the
// Consumers for the tenant. The events of the Consumers have the tenants of
// the load, one of which the load purges, and the check of the Consumers
// reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsTheStateOfTheConsumers(t *testing.T) {
	runDefectOf(t, "purge_keeps_consumer_state", ofInvariant("TN-2"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsStreamReadSkipsChecksums flips one bit inside an event
// payload in a segment file of the Stream Store after startup while the defect
// skips CRC-32C verification on ReadPosition. The read then succeeds with the
// corrupted payload instead of stopping with data_corrupted, and the check of
// the changed engine reports SE-6.
func TestRunFaultsReportsStreamReadSkipsChecksums(t *testing.T) {
	runDefectOf(t, "stream_read_skips_checksums", ofInvariant("SE-6"), harness.Size{Corruptions: 2}, "event payload in a segment of the Stream Store")
}

// TestRunFaultsReportsSyncFromDiffSkipsDroppedSpans runs server crash points
// with a defect of CatalogSyncer.syncFromDiff that skips deleting dropped
// table, column, index, stream, and consumer spans. At a Meta-ahead checkpoint
// boundary (cur < baseVersion), post-restart Probe 1 detects the leftover
// dropped stream state on shard_0 and reports SH-3.
func TestRunFaultsReportsSyncFromDiffSkipsDroppedSpans(t *testing.T) {
	runDefectOf(t, "sync_from_diff_skips_dropped_spans", ofInvariant("SH-3"), harness.Size{CrashPoints: 1}, "batches on a server")
}

// The defects of SEEK and REDRIVE run the clock jumps of a server too. Each
// load SEEKs c_fan and REDRIVEs the DLQs of the Consumers while their workers
// take and settle events, and one worker of c_fan REDRIVEs the DLQ of a
// tenant whose events it TERMed (consumerload.go, consumerworker.go).

// ofViolation returns the kind of the violations of the invariant whose
// message holds part, so that a test with a defect names the check that
// reports it.
func ofViolation(invariant, part string) violationKind {
	return violationKind{name: invariant + " that says " + part, is: func(v harness.Violation) bool {
		return v.Invariant == invariant && strings.Contains(v.Message, part)
	}}
}

// TestRunFaultsReportsASettlementOfAReceiptFromBeforeASeek runs clock jumps
// with a defect of the Adjudicator: a SEEK keeps the events in process of its
// tenant, and the epoch of the SEEKs that their receipts name. The workers of
// c_fan keep some deliveries while a SEEK of their tenant commits, and
// settle them later, and the check of the Consumers reports EV-4 for the
// settlement of a delivery that started before the SEEK. The defect is not
// ack_after_expiry: that settlement is before the deadline of its delivery.
func TestRunFaultsReportsASettlementOfAReceiptFromBeforeASeek(t *testing.T) {
	runDefectOf(t, "seek_accepts_stale_receipt", ofViolation("EV-4", "before the SEEK of its tenant at LSN"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ runs clock jumps with a
// defect of the Adjudicator: a SEEK gives the events in the DLQ of c_fan
// again. The workers of c_fan TERM events of cw.term, which stay in the DLQ,
// and the check of the Consumers reports EV-3 for an event in the DLQ that
// waits for a delivery too.
func TestRunFaultsReportsASeekThatGivesTheEventsOfTheDLQ(t *testing.T) {
	runDefectOf(t, "seek_requeues_dlq_events", ofViolation("EV-3", "too, with no REDRIVE"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsARedriveThatKeepsTheRedriveCount runs clock jumps with
// a defect of the Adjudicator: a REDRIVE moves an event back with the
// redrive_count that it had in the DLQ. The check of the Consumers reports
// EV-1 for the event that a committed REDRIVE moves.
func TestRunFaultsReportsARedriveThatKeepsTheRedriveCount(t *testing.T) {
	runDefectOf(t, "redrive_keeps_redrive_count", ofViolation("EV-1", "of a REDRIVE moves the event"), harness.Size{ClockJumps: 6}, serverClockJumps)
}

// TestRunFaultsReportsConsumerColdStartIgnoresInflight runs server crash points
// with a defect of consumerTransitions that ignores cold-start in-flight
// deliveries (!st.Loaded && ShardInflightCount > 0). At crash boundaries where
// c_work holds an unacked delivery, post-restart Probe 4 detects that advancing
// the clock fails to expire and redeliver the delivery and reports EV-2.
func TestRunFaultsReportsConsumerColdStartIgnoresInflight(t *testing.T) {
	runDefectOf(t, "consumer_cold_start_ignores_inflight", ofInvariant("EV-2"), harness.Size{CrashPoints: 1}, "batches on a server")
}
