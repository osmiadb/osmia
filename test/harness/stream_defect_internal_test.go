//go:build osmiatest

package harness

import (
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The defects of the Streams and of the scheduled events run on a server.
// The setup of each load creates the Streams, and each batch of the setup
// that writes rows emits two events to one Stream, so each tenant and each
// shard has events. The requests after the setup meet the defects that the
// setup does not meet. The last life reads every event of each Stream, and
// the scheduled events.

// TestRunFaultsReportsAStreamSeqThatDoesNotGrow runs a setup on a server
// with a defect of the Adjudicator: each event after the first of a Stream
// on a shard gets the sequence number of the event before it. The second
// event of each batch of the setup then has the sequence number of the
// first, and the history check reports EV-1.
func TestRunFaultsReportsAStreamSeqThatDoesNotGrow(t *testing.T) {
	checkDefect(t, "stream_seq_not_monotonic", ofInvariant("EV-1"), serverScript(setupOnly))
}

// TestRunFaultsReportsAStreamOverItsLimits runs a burst on a server with a
// defect of the Adjudicator: an EMIT checks neither max_bytes nor
// max_bytes_per_tenant. The burst emits more bytes than the limit of 1 MiB
// of ev_reject, which then holds more bytes than its limit, and the history
// check reports EV-9.
func TestRunFaultsReportsAStreamOverItsLimits(t *testing.T) {
	checkDefect(t, "stream_ignores_max_size", ofInvariant("EV-9"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		tn := p.Tenants[0]
		events := p.Events(rand.New(rand.NewPCG(0, 0)), tn, workload.BurstEvents, true)
		for k := range events {
			events[k].Stream = "ev_reject"
		}
		steps, emits := p.EmitSteps(tn, events)
		op := workload.ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
		ex, _ := op.ExecuteTx()
		ex.Emits = emits
		op.Body = ex
		return []workload.TxOp{op}
	}))
}

// TestRunFaultsReportsAStreamThatIgnoresItsTenant runs a setup on a server
// with a defect of the statements: an event of a transaction with a tenant
// ID gets no tenant, and a read of a Stream with a tenant ID reads the
// events of every tenant of its shard. The entry of the setup of each
// tenant appends events of no tenant, and the history check reports TN-1.
func TestRunFaultsReportsAStreamThatIgnoresItsTenant(t *testing.T) {
	checkDefect(t, "stream_ignores_tenant", ofInvariant("TN-1"), serverScript(setupOnly))
}

// TestRunFaultsReportsAPurgeThatKeepsTheEventsOfItsTenant runs a PURGE
// TENANT on a server with a defect of the Adjudicator: it keeps the events
// of the tenant. The tenant has the events of its batch of the setup, the
// read of every Stream in the last life returns them, and the history
// check reports TN-2.
func TestRunFaultsReportsAPurgeThatKeepsTheEventsOfItsTenant(t *testing.T) {
	checkDefect(t, "purge_keeps_stream_events", ofInvariant("TN-2"), serverScript(func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
		tn := l.Tenants[0]
		return []workload.TxOp{workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{SQL: "PURGE TENANT FORCE"}})...)}
	}))
}

// schedSetup is the script of the requests of SchedSetupOps, which meet
// each defect of the scheduled events.
func schedSetup(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
	return p.SchedSetupOps(rand.New(rand.NewPCG(0, 0)))
}

// TestRunFaultsReportsAnEventVisibleBeforeItsTime runs the requests of
// SchedSetupOps on a server with a defect of the Adjudicator: it makes each
// scheduled event of a Stream visible when it decides a request that
// references the Stream. The first request emits to the Stream of the
// scheduled events, whose events of the setup become visible an hour
// early, and the history check reports EV-5.
func TestRunFaultsReportsAnEventVisibleBeforeItsTime(t *testing.T) {
	checkDefect(t, "stream_visible_early", ofInvariant("EV-5"), serverScript(schedSetup))
}

// TestRunFaultsReportsACanceledEventThatBecomesVisible runs the requests of
// SchedSetupOps on a server with a defect of the Adjudicator: a CANCEL
// makes its event visible. A Transaction emits an event that becomes
// visible after an hour and cancels it, and the history check reports EV-5
// for the entry that makes the canceled event visible.
func TestRunFaultsReportsACanceledEventThatBecomesVisible(t *testing.T) {
	checkDefect(t, "cancel_makes_event_visible", ofInvariant("EV-5"), serverScript(schedSetup))
}

// TestRunFaultsReportsACancelAfterTheEventBecameVisible runs the requests
// of SchedSetupOps on a server with a defect of the Adjudicator: a CANCEL
// whose receipt names no scheduled event succeeds. A Transaction emits an
// event that is visible at its commit and cancels it, which commits then,
// and the history check reports EV-5.
func TestRunFaultsReportsACancelAfterTheEventBecameVisible(t *testing.T) {
	checkDefect(t, "cancel_after_visible", ofInvariant("EV-5"), serverScript(schedSetup))
}

// TestRunFaultsReportsTwoScheduledEventsWithOneName runs the requests of
// SchedSetupOps on a server with a defect of the Adjudicator: a scheduled
// event does not hold its name. The first request emits an event with the
// name of the event of the setup, with ON CONFLICT IGNORE, which then
// schedules a second event with the name, and the history check reports
// EV-5.
func TestRunFaultsReportsTwoScheduledEventsWithOneName(t *testing.T) {
	checkDefect(t, "stream_name_not_held", ofInvariant("EV-5"), serverScript(schedSetup))
}

// TestRunFaultsReportsStreamReadSkipsChecksums changes one bit of the
// payload of an event in a segment file of the Stream Store of a server,
// after the server starts, with a defect that skips the check of the
// CRC-32C of a read of a position. The read of the event in that life then
// returns the changed payload instead of stopping with data_corrupted, and
// the check of the changed file reports SE-6.
func TestRunFaultsReportsStreamReadSkipsChecksums(t *testing.T) {
	checkDefect(t, "stream_read_skips_checksums", ofInvariant("SE-6"), serverFaultRun(planServerStreamReadFlip))
}
