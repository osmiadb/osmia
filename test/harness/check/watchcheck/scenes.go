package watchcheck

import "slices"

// Watch oracle scene names emitted by Check.
const (
	SceneCausalReadChecked     = "watch_causal_read_checked"
	SceneGapCommitCaught       = "watch_gap_commit_caught"
	SceneTransientChangeCaught = "watch_transient_change_caught"
	SceneCatalogChangeCaught   = "watch_catalog_change_caught"
	SceneSharedChangeCaught    = "watch_shared_change_caught"
	SceneHistoryTrimConverged  = "watch_history_trim_converged"
	SceneAuthEvictionChecked   = "watch_auth_eviction_checked"
	SceneFenceEvictionChecked  = "watch_fence_eviction_checked"
	SceneKillWatchChecked      = "watch_kill_watch_checked"
	SceneSnapshotReleased      = "watch_snapshot_released"
)

var allSceneNames = []string{
	SceneCausalReadChecked,
	SceneGapCommitCaught,
	SceneTransientChangeCaught,
	SceneCatalogChangeCaught,
	SceneSharedChangeCaught,
	SceneHistoryTrimConverged,
	SceneAuthEvictionChecked,
	SceneFenceEvictionChecked,
	SceneKillWatchChecked,
	SceneSnapshotReleased,
}

// SceneNames returns a fresh copy of watchcheck's scene names.
func SceneNames() []string {
	return slices.Clone(allSceneNames)
}
