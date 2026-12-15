//go:build osmiatest

package harness

import (
	"context"
	"testing"
)

// The defects of the automatic firing of the Schedules run on a run of the
// Schedules with no fault (scheduleRun): its prologue goes through each
// path of the firing on every seed, and the run that fills sc_full through
// the wait for room. The checks of the Schedules report each defect as a
// violation of the invariant that it breaks.

// scheduleDefectRun returns the run of the Schedules with no fault and no
// random request, which fills sc_full with fill.
func scheduleDefectRun(fill bool) defectRun {
	return scheduleKindRun(scheduleNone, fill)
}

// scheduleKindRun returns the run of the Schedules of the kind kind with no
// random request, which fills sc_full with fill.
func scheduleKindRun(kind scheduleFault, fill bool) defectRun {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runServerFault(ctx, root, scheduleRun(s, kind, fill, 0, defects))
	}
}

// A firing that adds a tick for the next time before it comes breaks CR-1:
// the _scheduled_at of a cron tick is not after its _emitted_at.
func TestScheduleDefectFiresBeforeScheduledAt(t *testing.T) {
	checkDefect(t, "schedule_fires_before_scheduled_at", ofViolation("CR-1", "which is after its _emitted_at"), scheduleKindRun(scheduleBrief, false))
}

// A firing that adds a tick and does not move the last counted time breaks
// CR-2: the next firing can add a tick of the same scheduled time again.
func TestScheduleDefectReplaysLastScheduledAt(t *testing.T) {
	checkDefect(t, "schedule_replays_last_scheduled_at", ofViolation("CR-2", "does not count that time"), scheduleKindRun(scheduleBrief, false))
}

// A firing that adds a tick for each of three times that passed at once
// breaks CR-3: one firing adds a tick for the latest time alone.
func TestScheduleDefectFiresOverdueBacklog(t *testing.T) {
	checkDefect(t, "schedule_fires_overdue_backlog", ofViolation("CR-3", "one firing adds a tick for the latest time alone"), scheduleDefectRun(false))
}

// A firing that has no room for a tick and counts the times as missed, in
// place of waiting, breaks CR-3: the times that passed are neither fired,
// nor skipped for a reason, nor waiting.
func TestScheduleDefectSkipsWhenBufferFull(t *testing.T) {
	checkDefect(t, "schedule_skips_when_buffer_full", ofViolation("CR-3", "with no tick and none still running"), scheduleDefectRun(true))
}

// A RESUME SCHEDULE that keeps the anchor from before the pause makes the
// firing count the times that passed while the Schedule was paused, which
// CR-3 does not count.
func TestScheduleDefectFiresPastTicksOnResume(t *testing.T) {
	checkDefect(t, "schedule_fires_past_ticks_on_resume", ofInvariant("CR-3"), scheduleDefectRun(false))
}

// A paused Schedule that fires breaks CR-4.
func TestScheduleDefectFiresWhilePaused(t *testing.T) {
	checkDefect(t, "schedule_fires_while_paused", ofInvariant("CR-4"), scheduleDefectRun(false))
}

// A firing that adds a tick while the cron tick before it waits breaks
// CR-5.
func TestScheduleDefectFiresWhileStillRunning(t *testing.T) {
	checkDefect(t, "schedule_fires_while_still_running", ofViolation("CR-5", "is not settled and was never in the DLQ"), scheduleDefectRun(false))
}

// A manual tick, or a tick that REDRIVE moved back, that holds the firing
// back breaks CR-5: the firing counts the time as 'STILL_RUNNING' while the
// last cron tick was settled.
func TestScheduleDefectRedriveOrManualBlocksStillRunning(t *testing.T) {
	checkDefect(t, "schedule_redrive_or_manual_blocks_still_running", ofViolation("CR-5", "as still running"), scheduleDefectRun(false))
}
