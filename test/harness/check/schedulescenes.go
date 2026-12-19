package check

import (
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	SceneScheduleKillAfterTick      = schedulecheck.SceneScheduleKillAfterTick
	SceneScheduleMissedWhileStopped = schedulecheck.SceneScheduleMissedWhileStopped
	SceneScheduleMissedCollapsed    = schedulecheck.SceneScheduleMissedCollapsed
	SceneScheduleClockBack          = schedulecheck.SceneScheduleClockBack
	SceneScheduleBufferFull         = schedulecheck.SceneScheduleBufferFull
	SceneScheduleFiredAfterRoom     = schedulecheck.SceneScheduleFiredAfterRoom
	SceneScheduleStillRunning       = schedulecheck.SceneScheduleStillRunning
	SceneScheduleFiresPastUnsettled = schedulecheck.SceneScheduleFiresPastUnsettled
	SceneSchedulePauseLiquidated    = schedulecheck.SceneSchedulePauseLiquidated
	SceneSchedulePauseRace          = schedulecheck.SceneSchedulePauseRace
	SceneScheduleTriggerWhilePaused = schedulecheck.SceneScheduleTriggerWhilePaused
)

var (
	ScheduleSceneNames       = schedulecheck.ScheduleSceneNames
	ScheduleBufferSceneNames = schedulecheck.ScheduleBufferSceneNames
	ScheduleKillScenes       = schedulecheck.ScheduleKillScenes
	ScheduleClockScenes      = schedulecheck.ScheduleClockScenes
)

// CountLifeScheduleScenes counts SceneScheduleMissedWhileStopped.
func CountLifeScheduleScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	return c.schedules.CountLifeScheduleScenes(ends)
}
