package check

import (
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	ActionPauseOutbox               = outboxcheck.ActionPauseOutbox
	ActionResumeOutbox              = outboxcheck.ActionResumeOutbox
	ActionDropOutbox                = outboxcheck.ActionDropOutbox
	ConsumeOutboxSettled            = outboxcheck.ConsumeOutboxSettled
	SceneOutboxAcrossTypes          = outboxcheck.SceneOutboxAcrossTypes
	SceneOutboxFromGlobal           = outboxcheck.SceneOutboxFromGlobal
	SceneOutboxToGlobal             = outboxcheck.SceneOutboxToGlobal
	SceneOutboxFanOut               = outboxcheck.SceneOutboxFanOut
	SceneOutboxPausedGroup          = outboxcheck.SceneOutboxPausedGroup
	SceneOutboxRolledBack           = outboxcheck.SceneOutboxRolledBack
	SceneOutboxInteractiveSettle    = outboxcheck.SceneOutboxInteractiveSettle
	SceneOutboxFenceHeld            = outboxcheck.SceneOutboxFenceHeld
	SceneOutboxFullHeld             = outboxcheck.SceneOutboxFullHeld
	SceneOutboxGroupCapped          = outboxcheck.SceneOutboxGroupCapped
	SceneOutboxSenderCapped         = outboxcheck.SceneOutboxSenderCapped
	SceneOutboxGlobalCapped         = outboxcheck.SceneOutboxGlobalCapped
	SceneOutboxAlteredWhileWaiting  = outboxcheck.SceneOutboxAlteredWhileWaiting
	SceneOutboxPaused               = outboxcheck.SceneOutboxPaused
	SceneOutboxControlUnchanged     = outboxcheck.SceneOutboxControlUnchanged
	SceneOutboxDropFromTenant       = outboxcheck.SceneOutboxDropFromTenant
	SceneOutboxDropToTenant         = outboxcheck.SceneOutboxDropToTenant
	SceneOutboxDropGlobal           = outboxcheck.SceneOutboxDropGlobal
	SceneOutboxDropOn               = outboxcheck.SceneOutboxDropOn
	SceneOutboxTargetDropped        = outboxcheck.SceneOutboxTargetDropped
	SceneOutboxPurgeForce           = outboxcheck.SceneOutboxPurgeForce
	SceneOutboxPurgeDrained         = outboxcheck.SceneOutboxPurgeDrained
	SceneOutboxStoredAfterPurge     = outboxcheck.SceneOutboxStoredAfterPurge
	SceneOutboxRetiredSwept         = outboxcheck.SceneOutboxRetiredSwept
	SceneOutboxPayloadSwept         = outboxcheck.SceneOutboxPayloadSwept
	SceneOutboxSettled              = outboxcheck.SceneOutboxSettled
	SceneSkipAsyncEventRows         = outboxcheck.SceneSkipAsyncEventRows
	SceneOutboxRedeliveredAfterKill = outboxcheck.SceneOutboxRedeliveredAfterKill
	SceneOutboxClockBack            = outboxcheck.SceneOutboxClockBack
)

// OutboxSceneNames are the scenes of the events of EMIT ASYNC INTO.
var OutboxSceneNames = outboxcheck.OutboxSceneNames

// CountOutboxKillScenes counts SceneOutboxRedeliveredAfterKill.
func CountOutboxKillScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	return c.outbox.CountOutboxKillScenes(ends)
}
