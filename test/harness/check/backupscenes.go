package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
)

// QuiesceSceneNames returns the OP-4 quiesce scene names tracked by
// quiescecheck without adding mutable package variables to package check.
func QuiesceSceneNames() []string {
	return slices.Clone(quiescecheck.SceneNames)
}

// BackupSceneNames returns the OP-2 backup and restore scene names tracked by
// backupcheck without adding mutable package variables to package check.
func BackupSceneNames() []string {
	return slices.Clone(backupcheck.SceneNames)
}

// BackupCompletionSceneNames returns the backupcheck scene names guaranteed by
// completion destination-fault runs without adding mutable package variables
// to package check.
func BackupCompletionSceneNames() []string {
	return slices.Clone(backupcheck.CompletionSceneNames)
}
