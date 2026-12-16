//go:build osmiatest

package harness

import (
	"testing"
)

// The defects of the outboxes of EMIT ASYNC INTO run on a run of the
// outboxes whose drive runs only the steps that reach the defect. The checks
// of the outbox report each defect as a violation of the invariant that it
// breaks.

// outboxDefectRun returns the run of the outboxes whose drive runs steps.
func outboxDefectRun(steps ...outboxStep) defectRun {
	return outboxFaultRun(steps)
}

// A delivery that does not read the records of the receiver stores an event
// again when the sender sends it again after a kill between the store and
// the removal of the event from the outbox, which breaks EV-11.
func TestRunFaultsReportsOutboxSkipsInboxDedup(t *testing.T) {
	checkDefect(t, "outbox_skips_inbox_dedup", ofViolation("EV-11", "which stored it before"), outboxDefectRun((*outboxDrive).killInDelivery))
}

// A delivery that sends the events of a group out of the order of the group
// breaks EV-11. The events of one group that wait while the outbox is
// paused go in one delivery.
func TestRunFaultsReportsOutboxReordersGroupEvents(t *testing.T) {
	checkDefect(t, "outbox_reorders_group_events", ofViolation("EV-11", "of its group"), outboxDefectRun((*outboxDrive).paused))
}

// A delivery that does not ask for a commit time after the commit times of
// its events stores them at the commit time of their emit while the clock
// of the server stands still, which breaks EV-11.
func TestRunFaultsReportsOutboxSkipsHLCAdvance(t *testing.T) {
	checkDefect(t, "outbox_skips_hlc_advance", ofViolation("EV-11", "which is not after its emitted_at"), outboxDefectRun((*outboxDrive).basic))
}

// A delivery that stores its events while PAUSE OUTBOX pauses the delivery
// breaks EV-11.
func TestRunFaultsReportsOutboxDeliversWhilePaused(t *testing.T) {
	checkDefect(t, "outbox_delivers_while_paused", ofViolation("EV-11", "while PAUSE OUTBOX holds the outbox"), outboxDefectRun((*outboxDrive).paused))
}

// A delivery from a sender that is not fenced that stores its events for a
// receiver that is fenced breaks TN-4.
func TestRunFaultsReportsOutboxDeliversToFencedTenant(t *testing.T) {
	checkDefect(t, "outbox_delivers_to_fenced_tenant", ofViolation("TN-4", "which is fenced"), outboxDefectRun((*outboxDrive).fenced))
}

// A PURGE TENANT that keeps the records of the events that the tenant
// stored as a receiver breaks TN-2.
func TestRunFaultsReportsOutboxPurgeKeepsDedup(t *testing.T) {
	checkDefect(t, "purge_keeps_outbox_or_dedup", ofViolation("TN-2", "deletes no range of the keys of inbox_dedup"), outboxDefectRun((*outboxDrive).purges))
}
