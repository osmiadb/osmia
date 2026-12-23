package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
)

// QuiesceSceneNames returns the OP-4 quiesce scene names tracked by
// quiescecheck without adding mutable package variables to package check.
func QuiesceSceneNames() []string {
	return slices.Clone(quiescecheck.SceneNames)
}
