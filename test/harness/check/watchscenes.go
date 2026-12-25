package check

import "github.com/osmiadb/osmia/test/harness/check/watchcheck"

// WatchSceneNames returns the watchcheck scene names without adding mutable
// package variables to package check.
func WatchSceneNames() []string {
	return watchcheck.SceneNames()
}
