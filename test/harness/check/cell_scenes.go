package check

import "github.com/osmiadb/osmia/test/harness/check/txmodel"

// CellSceneNames returns a fresh copy of the external cell scene names
// counted by txmodel from committed entries, without adding mutable package
// variables to package check.
func CellSceneNames() []string {
	return txmodel.CellSceneNames()
}
