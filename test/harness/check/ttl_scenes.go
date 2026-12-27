package check

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/ttlcheck"
)

// TTLSceneNames returns a fresh copy of the scene names recorded by ttlcheck
// without adding mutable package variables to package check.
func TTLSceneNames() []string {
	return ttlcheck.SceneNames()
}

func tableHasTTL(t *catalog.Table) bool {
	if t == nil {
		return false
	}
	if t.RowTTL.IsSome() {
		return true
	}
	return slices.ContainsFunc(t.Columns, func(c catalog.Column) bool {
		return c.TTL.IsSome()
	})
}
