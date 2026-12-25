package check

import (
	"slices"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
)

// JobServerSceneNames returns a fresh copy of the 4 online DDL job testport
// scene names exported from child server processes and verified across fault
// and completion runs, without adding mutable package variables to package
// check.
func JobServerSceneNames() []string {
	return []string{
		testport.JobDDLCompleted,
		testport.JobDDLAborted,
		testport.JobStopBarrierAcked,
		testport.JobChunkBuiltAgain,
	}
}

// JobCompletionSceneNames returns a fresh copy of the parent-oracle online DDL
// job scene names (jobcheck scenes and quiescecheck's active-job pause check)
// verified across short and completion runs, without adding mutable package
// variables to package check.
func JobCompletionSceneNames() []string {
	return slices.Concat(
		jobcheck.SceneNames(),
		[]string{quiescecheck.SceneJobPauseChecked},
	)
}
