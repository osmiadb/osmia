package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/ttlcheck"
)

// TTLSceneNames returns a fresh copy of the scene names recorded by ttlcheck
// without adding mutable package variables to package check.
func TTLSceneNames() []string {
	return ttlcheck.SceneNames()
}

func tableHasTTL(t *catalog.Table) bool {
	return t != nil && t.RowTTL.IsSome()
}
