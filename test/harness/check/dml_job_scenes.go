package check

import "github.com/osmiadb/osmia/test/harness/check/jobcheck"

// DMLJobSceneNames returns a fresh copy of the DML job oracle scene names
// verified across short and completion runs, without adding mutable package
// variables to package check.
func DMLJobSceneNames() []string {
	return jobcheck.DMLSceneNames()
}
