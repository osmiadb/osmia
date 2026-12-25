package fencecheck

import "github.com/osmiadb/osmia/test/harness/check/checkcore"

// Scenes of the checks of tenant fences.
const (
	// SceneFenceSet is a committed FENCE TENANT of a tenant without a
	// fence, SceneFenceKept one of a tenant with the fence of its
	// fence_token, which keeps it, SceneFenceReplaced a committed FENCE
	// TENANT REPLACE, SceneFenceReplacedPurged one with PURGE TENANT in its
	// batch, and SceneFenceForced a committed FENCE TENANT FORCE of a tenant
	// with a fence.
	SceneFenceSet            = "fence_set"
	SceneFenceKept           = "fence_kept_for_same_token"
	SceneFenceReplaced       = "fence_replaced"
	SceneFenceReplacedPurged = "fence_replaced_with_purge"
	SceneFenceForced         = "fence_forced"
	// SceneUnfenced is a committed UNFENCE TENANT, and SceneUnfenceForced a
	// committed UNFENCE TENANT FORCE without a fence_token.
	SceneUnfenced      = "unfenced"
	SceneUnfenceForced = "unfence_forced_without_token"
	// SceneFencedWriteWithToken is a committed write of a fenced tenant
	// with the fence_token of its fence, and SceneFencedReadWithToken a read
	// of such a tenant with it that succeeded.
	SceneFencedWriteWithToken = "fenced_write_with_token"
	SceneFencedReadWithToken  = "fenced_read_with_token"
	// Requests that failed with TENANT_FENCED: a Query, a batch, and a
	// Transaction without the fence_token of the fence of their tenant, a
	// request with the fence_token of a fence that is gone, and a CROSS
	// TENANT Query that reads a fenced tenant.
	SceneFenceRefusedQuery       = "fence_refused_query"
	SceneFenceRefusedBatch       = "fence_refused_batch"
	SceneFenceRefusedTransaction = "fence_refused_transaction"
	SceneFenceRefusedStaleToken  = "fence_refused_stale_token"
	SceneFenceRefusedCross       = "fence_refused_cross_tenant"
	// SceneFenceRaceAborted is a Transaction of a tenant whose client sent
	// a change of the fence of the tenant between its statements
	// (Request.FenceRace), and that failed with TENANT_FENCED.
	SceneFenceRaceAborted = "fence_race_transaction_aborted"
	// SceneFenceCrossDisjoint is a CROSS TENANT read of apTable whose WHERE
	// leaves out a tenant with a fence through its window, and that
	// succeeded. SceneFenceExcludingSkipped is a read with EXCLUDING FENCED
	// that returned rows of a tenant and none of a fenced one.
	SceneFenceCrossDisjoint    = "fence_cross_tenant_disjoint_read"
	SceneFenceExcludingSkipped = "fence_excluding_fenced_skipped"
	// SceneFenceViewRead is a read of system.tenant_fences with a row.
	SceneFenceViewRead = "fence_view_read"
	// SceneFenceReplayAfterUnfence is a request of a fenced tenant with its
	// fence_token whose idempotency key the server replayed after an
	// UNFENCE TENANT.
	SceneFenceReplayAfterUnfence = "fence_replay_after_unfence"
	// Shared fence/consumer scene names owned by checkcore.
	SceneFenceGaveBack           = checkcore.SceneFenceGaveBack
	SceneFenceRedelivered        = checkcore.SceneFenceRedelivered
	SceneFenceKeptWaiting        = checkcore.SceneFenceKeptWaiting
	SceneFenceWaitingRedelivered = checkcore.SceneFenceWaitingRedelivered
	SceneFenceFairSkipped        = checkcore.SceneFenceFairSkipped
	// SceneFenceRefusedSettle and SceneFenceRefusedExtend are a lone
	// settlement and an Extend of a delivery of a fenced tenant that failed
	// with TENANT_FENCED.
	SceneFenceRefusedSettle = "fence_refused_settlement"
	SceneFenceRefusedExtend = "fence_refused_extend"
	// SceneFenceRefusedExtendScheduled is an Extend of a scheduled event of
	// a fenced tenant that failed with TENANT_FENCED.
	SceneFenceRefusedExtendScheduled = "fence_refused_extend_scheduled"
	// SceneFenceCutWhileFenced is a request of a tenant with a fence in its
	// window without the fence_token, whose client cut its connection.
	SceneFenceCutWhileFenced = "fence_cut_while_fenced"
	// SceneFenceEvictedWatch is an active Watch evicted with TENANT_FENCED
	// by a mismatched fence transition (checked by CheckWatches for TN-4).
	SceneFenceEvictedWatch = "fence_evicted_watch"
)

// FenceSceneNames are the scenes of the checks of the fences that each run
// of the fences reaches.
var FenceSceneNames = []string{
	SceneFenceSet, SceneFenceKept, SceneFenceReplaced, SceneFenceReplacedPurged, SceneFenceForced,
	SceneUnfenced, SceneUnfenceForced, SceneFencedWriteWithToken, SceneFencedReadWithToken,
	SceneFenceRefusedQuery, SceneFenceRefusedBatch, SceneFenceRefusedTransaction, SceneFenceRefusedStaleToken, SceneFenceRefusedCross,
	SceneFenceRaceAborted, SceneFenceCrossDisjoint, SceneFenceExcludingSkipped, SceneFenceViewRead, SceneFenceReplayAfterUnfence,
	SceneFenceGaveBack, SceneFenceRedelivered, SceneFenceKeptWaiting, SceneFenceWaitingRedelivered, SceneFenceRefusedSettle, SceneFenceRefusedExtend, SceneFenceRefusedExtendScheduled, SceneFenceFairSkipped,
}
