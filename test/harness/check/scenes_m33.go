package check

import (
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
)

// M33SceneNames returns a fresh copy of the 6 query and statistics testport
// scene names exported by child server processes and verified across fault and
// completion runs, without adding mutable package variables to package check.
func M33SceneNames() []string {
	return []string{
		statscheck.SceneQueryKilled,
		statscheck.SceneQuerySlotBypassed,
		statscheck.SceneStatementStatsFlushed,
		statscheck.SceneStatementStatsOverflowOther,
		statscheck.SceneTenantStatsFlushed,
		statscheck.SceneTenantStatsOverflowOther,
	}
}
