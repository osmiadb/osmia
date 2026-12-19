package check

import "github.com/osmiadb/osmia/test/harness/check/fencecheck"

const (
	SceneFenceSet                    = fencecheck.SceneFenceSet
	SceneFenceKept                   = fencecheck.SceneFenceKept
	SceneFenceReplaced               = fencecheck.SceneFenceReplaced
	SceneFenceReplacedPurged         = fencecheck.SceneFenceReplacedPurged
	SceneFenceForced                 = fencecheck.SceneFenceForced
	SceneUnfenced                    = fencecheck.SceneUnfenced
	SceneUnfenceForced               = fencecheck.SceneUnfenceForced
	SceneFencedWriteWithToken        = fencecheck.SceneFencedWriteWithToken
	SceneFencedReadWithToken         = fencecheck.SceneFencedReadWithToken
	SceneFenceRefusedQuery           = fencecheck.SceneFenceRefusedQuery
	SceneFenceRefusedBatch           = fencecheck.SceneFenceRefusedBatch
	SceneFenceRefusedTransaction     = fencecheck.SceneFenceRefusedTransaction
	SceneFenceRefusedStaleToken      = fencecheck.SceneFenceRefusedStaleToken
	SceneFenceRefusedCross           = fencecheck.SceneFenceRefusedCross
	SceneFenceRaceAborted            = fencecheck.SceneFenceRaceAborted
	SceneFenceCrossDisjoint          = fencecheck.SceneFenceCrossDisjoint
	SceneFenceExcludingSkipped       = fencecheck.SceneFenceExcludingSkipped
	SceneFenceViewRead               = fencecheck.SceneFenceViewRead
	SceneFenceReplayAfterUnfence     = fencecheck.SceneFenceReplayAfterUnfence
	SceneFenceGaveBack               = fencecheck.SceneFenceGaveBack
	SceneFenceRedelivered            = fencecheck.SceneFenceRedelivered
	SceneFenceKeptWaiting            = fencecheck.SceneFenceKeptWaiting
	SceneFenceWaitingRedelivered     = fencecheck.SceneFenceWaitingRedelivered
	SceneFenceRefusedSettle          = fencecheck.SceneFenceRefusedSettle
	SceneFenceRefusedExtend          = fencecheck.SceneFenceRefusedExtend
	SceneFenceRefusedExtendScheduled = fencecheck.SceneFenceRefusedExtendScheduled
	SceneFenceFairSkipped            = fencecheck.SceneFenceFairSkipped
	SceneFenceCutWhileFenced         = fencecheck.SceneFenceCutWhileFenced
)

// FenceSceneNames are the scenes of the checks of the fences that each run
// of the fences reaches (fenceload.go).
var FenceSceneNames = fencecheck.FenceSceneNames
