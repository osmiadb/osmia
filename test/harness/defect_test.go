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
	seed, err := harness.ResolveDefectSeed(*seedFlag, harness.NewSeed)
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

func TestRunFaultsReportsCommitLogDropsSecondShard(t *testing.T) {
	runDefectOf(t, "commitlog_drops_second_shard", violationKind{
		name: "SH-4 or TX-1",
		is: func(v harness.Violation) bool {
			return v.Invariant == "SH-4" || v.Invariant == "TX-1" || (v.Check == harness.CheckNameStop && strings.Contains(v.Message, "code 1"))
		},
	}, harness.Size{Kills: 20}, "")
}

// serverClockJumps is the variant of the clock jumps of a server.
const serverClockJumps = "as a server reads it"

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
