//go:build osmiatest

package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// withDefect turns the defect name on for the test.
func withDefect(t *testing.T, name string) {
	t.Helper()
	testport.SetDefect(name, true)
	t.Cleanup(func() { testport.SetDefect(name, false) })
}

// ackFirst settles the first tick of s that waits with an ACK.
func (e *consumerEnv) ackFirst(t *testing.T, s Consumer) {
	t.Helper()
	ds := e.deliver(t, s, 1)
	if len(ds) != 1 {
		t.Fatalf("the delivery gave %d ticks, want 1", len(ds))
	}
	if err := e.settle(t, s, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
}

// The defect schedule_fires_before_scheduled_at makes a firing with no time
// that passed add a tick for the next time, and the check of CR-1 finds it:
// the tick is emitted before its scheduled time.
func TestDefectScheduleFiresBeforeScheduledAt(t *testing.T) {
	withDefect(t, "schedule_fires_before_scheduled_at")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.at(30 * time.Second)
	e.fire(t, s)
	ticks := e.ticksOf(t, s)
	if len(ticks) != 1 || int64(ticks[0].EmittedAt) >= ticks[0].ScheduledAt {
		t.Fatalf("with the defect, the ticks are %+v, want one emitted before its scheduled time", ticks)
	}
}

// The defect schedule_replays_last_scheduled_at makes a firing keep the last
// counted time, and the check of CR-2 finds it: two ticks have the same
// scheduled time.
func TestDefectScheduleReplaysLastScheduledAt(t *testing.T) {
	withDefect(t, "schedule_replays_last_scheduled_at")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.at(90 * time.Second)
	e.fire(t, s)
	e.ackFirst(t, s)
	e.fire(t, s)
	ticks := e.ticksOf(t, s)
	if len(ticks) != 2 || ticks[0].ScheduledAt != ticks[1].ScheduledAt {
		t.Fatalf("with the defect, the ticks are %+v, want two of the same scheduled time", ticks)
	}
}

// The defect schedule_fires_overdue_backlog makes a firing add a tick for
// each time that passed, and the check of CR-3 finds it: three times passed,
// and three ticks came in place of one.
func TestDefectScheduleFiresOverdueBacklog(t *testing.T) {
	withDefect(t, "schedule_fires_overdue_backlog")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.at(3*time.Minute + 10*time.Second)
	e.fire(t, s)
	if ticks := e.ticksOf(t, s); len(ticks) != 3 {
		t.Fatalf("with the defect, the firing added %d ticks, want 3", len(ticks))
	}
}

// The defect schedule_skips_when_buffer_full makes a firing with no room
// count the time as missed, and the check of CR-3 finds it: the state has a
// skipped time and no wait.
func TestDefectScheduleSkipsWhenBufferFull(t *testing.T) {
	withDefect(t, "schedule_skips_when_buffer_full")
	tick := logentry.StreamEvent{HasTick: true}
	s := testSchedule(t, 7, "* * * * *", tick.Size())
	e, _ := scheduleEnv(t, s)
	e.mustCommit(t, e.manual(s))
	e.at(time.Minute)
	e.fire(t, s)
	if st := e.firingOf(t, s); st.BlockedReason == streamkey.BlockedBufferFull || st.SkippedMissedCount != 1 {
		t.Fatalf("with the defect, the state of the firing with no room is %+v, want a missed time and no wait", st)
	}
}

// The defect schedule_fires_while_paused makes a paused Schedule fire, and
// the check of CR-4 finds it.
func TestDefectScheduleFiresWhilePaused(t *testing.T) {
	withDefect(t, "schedule_fires_while_paused")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	s.Firing.Paused = true
	e, _ := scheduleEnv(t, s)
	e.at(time.Minute)
	e.fire(t, s)
	if ticks := e.ticksOf(t, s); len(ticks) != 1 {
		t.Fatalf("with the defect, the paused schedule has %d ticks, want 1", len(ticks))
	}
}

// The defect schedule_fires_while_still_running makes a firing add a tick
// while the last one is not settled, and the check of CR-5 finds it.
func TestDefectScheduleFiresWhileStillRunning(t *testing.T) {
	withDefect(t, "schedule_fires_while_still_running")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.at(time.Minute)
	e.fire(t, s)
	e.at(2 * time.Minute)
	e.fire(t, s)
	if ticks, st := e.ticksOf(t, s), e.firingOf(t, s); len(ticks) != 2 || st.SkippedStillRunningCount != 0 {
		t.Fatalf("with the defect, the schedule has %d ticks and the state %+v, want 2 ticks and no time still running", len(ticks), st)
	}
}

// The defect schedule_redrive_or_manual_blocks_still_running makes a tick
// of TRIGGER SCHEDULE the last tick of the firing, and the check of CR-5
// finds it: the next time is counted as still running.
func TestDefectScheduleRedriveOrManualBlocksStillRunning(t *testing.T) {
	withDefect(t, "schedule_redrive_or_manual_blocks_still_running")
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.mustCommit(t, e.manual(s))
	e.at(time.Minute)
	e.fire(t, s)
	if st := e.firingOf(t, s); st.SkippedStillRunningCount != 1 {
		t.Fatalf("with the defect, the state of the firing is %+v, want the time counted as still running", st)
	}
}
