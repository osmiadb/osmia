package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
)

// M33SceneNames returns a fresh copy of the 9 query, completed-event, and
// statistics testport scene names exported by child server processes and
// verified across fault and completion runs, without adding mutable package
// variables to package check.
func M33SceneNames() []string {
	return slices.Concat(
		[]string{
			completedcheck.SceneCompletedEventRecorded,
			completedcheck.SceneCompletedEventEvictedSize,
			completedcheck.SceneCompletedEventEvictedAge,
		},
		[]string{
			statscheck.SceneQueryKilled,
			statscheck.SceneQuerySlotBypassed,
			statscheck.SceneStatementStatsFlushed,
			statscheck.SceneStatementStatsOverflowOther,
			statscheck.SceneTenantStatsFlushed,
			statscheck.SceneTenantStatsOverflowOther,
		},
	)
}
