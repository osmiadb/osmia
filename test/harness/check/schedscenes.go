package check

import (
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	SceneTimeAtCommit            = streamcheck.SceneTimeAtCommit
	SceneCancelAndVisibility     = streamcheck.SceneCancelAndVisibility
	SceneNamedEmitsOverlap       = streamcheck.SceneNamedEmitsOverlap
	SceneVisibleAfterKill        = streamcheck.SceneVisibleAfterKill
	SceneClockBackWhileScheduled = streamcheck.SceneClockBackWhileScheduled
	SceneVisibleAtLimit          = streamcheck.SceneVisibleAtLimit
	SceneVisibleBeyondLimit      = streamcheck.SceneVisibleBeyondLimit
	SceneEventCheckRejected      = streamcheck.SceneEventCheckRejected
	SceneCancelNamed             = streamcheck.SceneCancelNamed
)

// ScheduledSceneNames are the scenes of the scheduled events that a run of
// many faults reaches.
var ScheduledSceneNames = streamcheck.ScheduledSceneNames

func (c *TxChecker) countScheduledScenes() error {
	return c.streams.CountScheduledScenes(c.streamEnv())
}

// CountLifeScheduledScenes counts the scenes of the scheduled events that
// the kills and the jumps of the clock of the lives of a run on a server
// ends show, with the history and the committed entries that c checked.
func CountLifeScheduledScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	return c.streams.CountLifeScheduledScenes(c.historyIndex(), ends)
}
