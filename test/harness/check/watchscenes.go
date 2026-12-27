package check

import (
	"slices"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
)

// WatchServerSceneNames returns a fresh copy of the child-server Watch
// testport scene names exported from server processes and verified across
// fault and completion runs, without adding mutable package variables to
// package check.
func WatchServerSceneNames() []string {
	return []string{
		testport.WatchShardApplied,
		testport.WatchRefApplied,
		testport.WatchGapTriggered,
		testport.WatchHistoryTrimmed,
		testport.WatchFenceEvicted,
		testport.KillWatchDiskFullAdmitted,
		testport.CommitHistoryPoolDropped,
		testport.CommitHistoryAgeEmptied,
	}
}

// WatchCompletionSceneNames returns a fresh copy of the parent-oracle Watch
// scene names (WT-1 through WT-5 from watchcheck and TN-4 Watch fence
// eviction from fencecheck) verified across completion runs, without adding
// mutable package variables to package check.
func WatchCompletionSceneNames() []string {
	return slices.Concat(
		watchcheck.SceneNames(),
		[]string{fencecheck.SceneFenceEvictedWatch},
	)
}
