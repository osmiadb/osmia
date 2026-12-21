package check

import (
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names of the load of the rules of the tables.
const (
	SceneUniqueContention                = tablecheck.SceneUniqueContention
	SceneIndexedUpdates                  = tablecheck.SceneIndexedUpdates
	SceneGeneratedUpdates                = tablecheck.SceneGeneratedUpdates
	SceneTenantNumbers                   = tablecheck.SceneTenantNumbers
	SceneParentDeleteChildInsert         = tablecheck.SceneParentDeleteChildInsert
	SceneParentDeleteChildInsertNoTenant = tablecheck.SceneParentDeleteChildInsertNoTenant
	SceneManagerAndReports               = tablecheck.SceneManagerAndReports
	ScenePathsWithoutTenant              = tablecheck.ScenePathsWithoutTenant
	SceneEqualNumbers                    = tablecheck.SceneEqualNumbers
	SceneSetAutoIncrementRaised          = tablecheck.SceneSetAutoIncrementRaised
	SceneSetAutoIncrementKept            = tablecheck.SceneSetAutoIncrementKept
	SceneNumberAfterRaise                = tablecheck.SceneNumberAfterRaise
	SceneAutoIncrementsTenant            = tablecheck.SceneAutoIncrementsTenant
	SceneAutoIncrementsReadOnly          = tablecheck.SceneAutoIncrementsReadOnly
	SceneAutoIncrementsGlobal            = tablecheck.SceneAutoIncrementsGlobal
	SceneAutoIncrementsCross             = tablecheck.SceneAutoIncrementsCross
)

// RuleSceneNames are the names of the scenes of the load of the rules of the
// tables.
var RuleSceneNames = tablecheck.RuleSceneNames

// CountRuleScenes counts the scenes of the load of the rules of the tables
// that the history of ops, with events events, shows.
func CountRuleScenes(ops []history.Op, events int) Scenes {
	return tablecheck.CountRuleScenes(ops, nil, events)
}

// CountRuleScenes counts the scenes of the load of the rules of the tables
// on the history that c checked, reusing its parsed statements.
func (c *TxChecker) CountRuleScenes(events int) Scenes {
	return tablecheck.CountRuleScenes(c.ops, c.probes.Statements(), events)
}
