package check

import (
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names of the online changes of definitions.
const (
	SceneAlterRowsBuiltAgain              = tablecheck.SceneAlterRowsBuiltAgain
	SceneDropColumnReadOnly               = tablecheck.SceneDropColumnReadOnly
	SceneDropColumnDisjointWrite          = tablecheck.SceneDropColumnDisjointWrite
	SceneDropColumnWriteRejected          = tablecheck.SceneDropColumnWriteRejected
	SceneDropColumnReadWriteConflict      = tablecheck.SceneDropColumnReadWriteConflict
	SceneUsedPartWriteConflict            = tablecheck.SceneUsedPartWriteConflict
	SceneUnusedPartWriteCommit            = tablecheck.SceneUnusedPartWriteCommit
	SceneWritesAcrossPartChange           = tablecheck.SceneWritesAcrossPartChange
	SceneAlterAborted                     = tablecheck.SceneAlterAborted
	SceneKillAfterAlter                   = tablecheck.SceneKillAfterAlter
	SceneEventsDropColumnReadOnly         = tablecheck.SceneEventsDropColumnReadOnly
	SceneEventsDropColumnDisjointEmit     = tablecheck.SceneEventsDropColumnDisjointEmit
	SceneEventsDropColumnEmitRejected     = tablecheck.SceneEventsDropColumnEmitRejected
	SceneEventsDropColumnReadEmitConflict = tablecheck.SceneEventsDropColumnReadEmitConflict
	SceneEventsUsedPartEmitConflict       = tablecheck.SceneEventsUsedPartEmitConflict
	SceneEventsUnusedPartEmitCommit       = tablecheck.SceneEventsUnusedPartEmitCommit
	SceneEventsAddColumnEmitCommit        = tablecheck.SceneEventsAddColumnEmitCommit
	SceneEventsOriginRead                 = tablecheck.SceneEventsOriginRead
	SceneEventsScheduledOrigin            = tablecheck.SceneEventsScheduledOrigin
	SceneEventsOriginAfterRestart         = tablecheck.SceneEventsOriginAfterRestart
	SceneEventsDroppedHidden              = tablecheck.SceneEventsDroppedHidden
	SceneEventsDropOldest                 = tablecheck.SceneEventsDropOldest
	SceneEventsLimitRejected              = tablecheck.SceneEventsLimitRejected
	SceneEventsAlterProbe                 = tablecheck.SceneEventsAlterProbe
)

// AlterPortScenes are the scenes of the online changes of the definitions
// that a server process of the test-only build counts.
var AlterPortScenes = tablecheck.AlterPortScenes

// EventStraddleScenes holds the scene of a Transaction of each kind across a
// change of a Stream or a Queue that ended as the rules of the changes say.
var EventStraddleScenes = tablecheck.EventStraddleScenes

// EventAlterSceneNames are the scenes of the online changes of the
// definitions of the Streams and the Queues.
var EventAlterSceneNames = tablecheck.EventAlterSceneNames

// AlterSceneNames are the scenes of the online changes of the definitions.
var AlterSceneNames = tablecheck.AlterSceneNames

// CountAlterScenes counts the scenes of the online changes of the
// definitions of ops, whose checks c ran. killed are the lives that a kill ended.
func CountAlterScenes(ops []history.Op, c *TxChecker, killed []int) Scenes {
	return tablecheck.CountAlterScenes(ops, c.historyIndex(), killed)
}
