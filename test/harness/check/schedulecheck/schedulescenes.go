package schedulecheck

// The scenes of the Schedules. The checks of the Schedules count them on
// the committed entries (schedulecheck.go), and the drive of a run of the
// Schedules counts those that need the clock of the server
// (test/harness/scheduleload.go).
const (
	// SceneScheduleKillAfterTick is a kill of a server right after the
	// firing of a Schedule added a cron tick, which the server committed.
	SceneScheduleKillAfterTick = "schedule_kill_after_tick"
	// SceneScheduleMissedWhileStopped is a first firing of a Schedule in a
	// life of a server after several of its scheduled times passed while
	// the server was stopped: one cron tick for the latest, and the others
	// counted as 'MISSED'.
	SceneScheduleMissedWhileStopped = "schedule_missed_while_stopped"
	// SceneScheduleMissedCollapsed is a firing that adds one cron tick for
	// the latest of several scheduled times that passed, and counts the
	// others as 'MISSED'.
	SceneScheduleMissedCollapsed = "schedule_missed_collapsed"
	// SceneScheduleClockBack is a cron tick after the clock of the
	// operating system went back before the leader time and came back past
	// the next scheduled time.
	SceneScheduleClockBack = "schedule_clock_back"
	// SceneScheduleBufferFull is a firing that waits with 'BUFFER_FULL'
	// because the ticks that are not settled fill max_bytes, and
	// SceneScheduleFiredAfterRoom a cron tick that ends such a wait.
	SceneScheduleBufferFull      = "schedule_buffer_full"
	SceneScheduleFiredAfterRoom  = "schedule_fired_after_room"
	SceneScheduleBlockedDiskFull = "schedule_blocked_disk_full"
	// SceneScheduleStillRunning is a scheduled time counted as
	// 'STILL_RUNNING' while the cron tick before it was not settled.
	SceneScheduleStillRunning = "schedule_still_running"
	// SceneScheduleFiresPastUnsettled is a cron tick added while another
	// tick of its Schedule is not settled: a tick that moved to the DLQ and
	// came back with REDRIVE, or a manual tick.
	SceneScheduleFiresPastUnsettled = "schedule_fires_past_unsettled"
	// SceneSchedulePauseLiquidated is a PAUSE SCHEDULE whose entry on the
	// Global Shard counts scheduled times that passed before it and that no
	// firing took yet, and SceneSchedulePauseRace a PAUSE SCHEDULE sent
	// right after the clock passed a scheduled time.
	SceneSchedulePauseLiquidated = "schedule_pause_liquidated"
	SceneSchedulePauseRace       = "schedule_pause_race"
	// SceneScheduleTriggerWhilePaused is a manual tick of TRIGGER SCHEDULE
	// that committed while its Schedule was paused, and that a worker got.
	SceneScheduleTriggerWhilePaused = "schedule_trigger_while_paused"
)

// ScheduleSceneNames are the scenes of the Schedules that the runs of the
// faults reach (scheduleFaultRun).
var ScheduleSceneNames = []string{
	SceneScheduleKillAfterTick, SceneScheduleMissedWhileStopped, SceneScheduleMissedCollapsed, SceneScheduleClockBack,
	SceneScheduleStillRunning, SceneScheduleFiresPastUnsettled, SceneSchedulePauseRace, SceneScheduleTriggerWhilePaused,
}

// ScheduleBufferSceneNames are the scenes of the Schedules that the run
// that fills sc_full reaches (ScheduleBufferRun).
var ScheduleBufferSceneNames = []string{SceneScheduleBufferFull, SceneScheduleFiredAfterRoom, SceneSchedulePauseLiquidated}

// The scenes that each fault variant of the runs of the Schedules aims at.
var (
	ScheduleKillScenes = []string{
		SceneScheduleKillAfterTick, SceneScheduleMissedWhileStopped, SceneScheduleMissedCollapsed, SceneScheduleStillRunning,
		SceneScheduleFiresPastUnsettled, SceneSchedulePauseRace, SceneScheduleTriggerWhilePaused,
	}
	ScheduleClockScenes = []string{SceneScheduleClockBack}
)
