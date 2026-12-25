package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
)

// CompletedSceneNames returns the completed_event scene names tracked by
// completedcheck without adding mutable package variables to package check.
func CompletedSceneNames() []string {
	return slices.Clone(completedcheck.SceneNames)
}

// StatsSceneNames returns the query/stats scene names tracked by statscheck
// without adding mutable package variables to package check.
func StatsSceneNames() []string {
	return slices.Clone(statscheck.SceneNames)
}
