package check

import (
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	SceneRedeliveredAfterExpiry     = consumercheck.SceneRedeliveredAfterExpiry
	SceneStaleSettleRejected        = consumercheck.SceneStaleSettleRejected
	SceneSettleAborted              = consumercheck.SceneSettleAborted
	SceneDLQMaxDeliver              = consumercheck.SceneDLQMaxDeliver
	SceneKillAfterDelivery          = consumercheck.SceneKillAfterDelivery
	SceneConsumeCut                 = consumercheck.SceneConsumeCut
	SceneDLQLimitDeleted            = consumercheck.SceneDLQLimitDeleted
	SceneAlterWhileDelivering       = consumercheck.SceneAlterWhileDelivering
	SceneTenantFlood                = consumercheck.SceneTenantFlood
	SceneTenantAtMaxInflight        = consumercheck.SceneTenantAtMaxInflight
	SceneOrderingKeyBlockedByNak    = consumercheck.SceneOrderingKeyBlockedByNak
	SceneOrderingKeyResumedAfterDLQ = consumercheck.SceneOrderingKeyResumedAfterDLQ
	SceneStreamSegmentCompacted     = consumercheck.SceneStreamSegmentCompacted
	SceneSeekStaleSettleRejected    = consumercheck.SceneSeekStaleSettleRejected
	SceneRedriveWhileDelivering     = consumercheck.SceneRedriveWhileDelivering
	SceneRedriveRepeatedWithLimit   = consumercheck.SceneRedriveRepeatedWithLimit
	SceneDLQCLIInterrupted          = consumercheck.SceneDLQCLIInterrupted
	SceneSeekBackfilled             = consumercheck.SceneSeekBackfilled
	SceneSeekKeptOutOfStream        = consumercheck.SceneSeekKeptOutOfStream
	SceneDLQInserted                = consumercheck.SceneDLQInserted
	SceneDLQMaxDefer                = consumercheck.SceneDLQMaxDefer
	SceneQueueDelivered             = consumercheck.SceneQueueDelivered
	SceneTenantSubscription         = consumercheck.SceneTenantSubscription
	SceneDeferredHoldsKey           = consumercheck.SceneDeferredHoldsKey
	SceneBackoffAfterExpiry         = consumercheck.SceneBackoffAfterExpiry
	ScenePauseHeld                  = consumercheck.ScenePauseHeld
	ScenePauseUnchanged             = consumercheck.ScenePauseUnchanged
	SceneSettleWhilePaused          = consumercheck.SceneSettleWhilePaused
	SceneRedriveWhilePaused         = consumercheck.SceneRedriveWhilePaused
	SceneRedeliveredAfterPause      = consumercheck.SceneRedeliveredAfterPause
	ScenePausedAcrossRestart        = consumercheck.ScenePausedAcrossRestart
)

// ConsumerSceneNames are the scenes of the Consumers.
var ConsumerSceneNames = consumercheck.ConsumerSceneNames

func (c *TxChecker) countConsumerScenes() {
	c.consumers.CountScenes(c.consumerEnv())
}

// CountLifeConsumerScenes counts the scenes of the Consumers that the kills
// of the lives of a run on a server ends show.
func CountLifeConsumerScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	return c.consumers.CountLifeConsumerScenes(c.consumerEnv(), ends)
}
