package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scenes of the online changes of the definitions of tables. A server
// process of the test-only build counts the scenes of AlterPortScenes, which
// only the leader sees, and writes them when it ends without a kill
// (batchScenes). The harness counts the others from the history and from
// the committed entries.
const (
	// SceneAlterRowsBuiltAgain is an ALTER TABLE that committed while a
	// transaction that wrote the table ran: the leader builds the writes of
	// the rows of the transaction again with the new definition.
	SceneAlterRowsBuiltAgain = "alter_rows_built_again"
)

// AlterPortScenes are the scenes of the online changes of the definitions
// that a server process of the test-only build counts.
var AlterPortScenes = []string{SceneAlterRowsBuiltAgain}

// The scenes of the online changes of the definitions that the harness
// counts from the history and from the committed entries.
const (
	// SceneDropColumnReadOnly is a Transaction that read a column, ran
	// across its DROP COLUMN, and committed, as it only read.
	SceneDropColumnReadOnly = "drop_column_read_only_commit"
	// SceneDropColumnDisjointWrite is a Transaction that ran across a DROP
	// COLUMN, neither read nor wrote the column, wrote another column of the
	// row, and committed.
	SceneDropColumnDisjointWrite = "drop_column_disjoint_write_commit"
	// SceneDropColumnWriteRejected is a Transaction that wrote a column
	// after its DROP COLUMN committed, at the snapshot before it, and failed
	// with OBJECT_NOT_FOUND.
	SceneDropColumnWriteRejected = "drop_column_write_rejected"
	// SceneDropColumnReadWriteConflict is a Transaction that read a column,
	// ran across its DROP COLUMN, wrote another column, and failed with
	// TX_CONFLICT.
	SceneDropColumnReadWriteConflict = "drop_column_read_write_conflict"
	// SceneUsedPartWriteConflict is a Transaction that used a part of the
	// definition of a column, ran across a change of the part, wrote, and
	// failed with TX_CONFLICT.
	SceneUsedPartWriteConflict = "used_part_write_conflict"
	// SceneUnusedPartWriteCommit is a Transaction that ran across a change
	// of a part of the definition of a column, used no part that the change
	// changed, wrote, and committed.
	SceneUnusedPartWriteCommit = "unused_part_write_commit"
	// SceneWritesAcrossPartChange is a request of a worker that wrote rows
	// of altTypes, altChild, or altGen while a change of a part of the
	// definition of a column of the table ran, and committed, as the change
	// did.
	SceneWritesAcrossPartChange = "writes_across_part_change"
	// SceneAlterAborted is a batch of two ALTER TABLE statements whose
	// second failed, so that the batch changed nothing.
	SceneAlterAborted = "alter_batch_aborted"
	// SceneKillAfterAlter is a kill of a server with SIGKILL whose last
	// committed transaction before the kill is an ALTER TABLE, after which
	// the next life starts on the state and the checks run.
	SceneKillAfterAlter = "kill_after_alter"
)

// The scenes of the online changes of the definitions of the Streams and
// the Queues, which the harness counts from the history and from the
// committed entries (alterexec.go).
const (
	// SceneEventsDropColumnReadOnly is a Transaction that read a column of
	// the events, ran across its DROP COLUMN, and committed, as it only
	// read.
	SceneEventsDropColumnReadOnly = "events_drop_column_read_only_commit"
	// SceneEventsDropColumnDisjointEmit is a Transaction that ran across a
	// DROP COLUMN of the events, neither read nor wrote the column, emitted
	// an event, and committed.
	SceneEventsDropColumnDisjointEmit = "events_drop_column_disjoint_emit_commit"
	// SceneEventsDropColumnEmitRejected is a Transaction that emitted an
	// event with a value of a column after its DROP COLUMN committed, and
	// failed with OBJECT_NOT_FOUND.
	SceneEventsDropColumnEmitRejected = "events_drop_column_emit_rejected"
	// SceneEventsDropColumnReadEmitConflict is a Transaction that read a
	// column of the events, ran across its DROP COLUMN, emitted an event,
	// and failed with TX_CONFLICT.
	SceneEventsDropColumnReadEmitConflict = "events_drop_column_read_emit_conflict"
	// SceneEventsUsedPartEmitConflict is a Transaction whose EMIT or read
	// used a part of the definition of a column of the events, which ran
	// across a change of the part, wrote after it, and failed with
	// TX_CONFLICT.
	SceneEventsUsedPartEmitConflict = "events_used_part_emit_conflict"
	// SceneEventsUnusedPartEmitCommit is a Transaction whose EMIT used no
	// part that a change of the definition of the events changed, which ran
	// across the change, and committed.
	SceneEventsUnusedPartEmitCommit = "events_unused_part_emit_commit"
	// SceneEventsAddColumnEmitCommit is a Transaction that read the events,
	// ran across an ADD COLUMN, emitted an event without the column, and
	// committed, with the DEFAULT of the column in the event.
	SceneEventsAddColumnEmitCommit = "events_add_column_emit_commit"
	// SceneEventsOriginRead is a read of an event from before a column that
	// ADD COLUMN added, which returned the value that ADD COLUMN gave it.
	SceneEventsOriginRead = "events_origin_read"
	// SceneEventsScheduledOrigin is a read of scheduled_events() of an event
	// from before a column that ADD COLUMN added, which returned the value
	// that ADD COLUMN gave it.
	SceneEventsScheduledOrigin = "events_scheduled_origin_read"
	// SceneEventsOriginAfterRestart is a read of an event that a life of the
	// server before the read committed, from before a column that ADD COLUMN
	// added, which returned the value that ADD COLUMN gave it.
	SceneEventsOriginAfterRestart = "events_origin_read_after_restart"
	// SceneEventsDroppedHidden is a read of an event that had a column that
	// DROP COLUMN dropped after its commit, which did not return the column.
	SceneEventsDroppedHidden = "events_dropped_column_hidden"
	// SceneEventsDropOldest is the entry of an EMIT that deleted the oldest
	// events of a Stream with on_full = 'DROP_OLDEST' to make room for its
	// event, after ALTER STREAM lowered the limit.
	SceneEventsDropOldest = "events_drop_oldest_append"
	// SceneEventsLimitRejected is an EMIT of the worker of the changes that
	// failed with BUFFER_FULL or TENANT_QUOTA_EXCEEDED by its plan, after an
	// ALTER lowered a limit below the bytes that the object held.
	SceneEventsLimitRejected = "events_lowered_limit_rejected"
	// SceneEventsAlterProbe is an ALTER STREAM or an ALTER QUEUE of the
	// worker of the changes that the rules of the changes forbid, and that
	// failed with the reason of its plan.
	SceneEventsAlterProbe = "events_alter_probe_rejected"
)

// EventStraddleScenes holds the scene of a Transaction of each kind across a
// change of a Stream or a Queue that ended as the rules of the changes say.
var EventStraddleScenes = map[string]string{
	workload.StraddleReadOnly:         SceneEventsDropColumnReadOnly,
	workload.StraddleDisjointWrite:    SceneEventsDropColumnDisjointEmit,
	workload.StraddleWriteDropped:     SceneEventsDropColumnEmitRejected,
	workload.StraddleReadDroppedWrite: SceneEventsDropColumnReadEmitConflict,
	workload.StraddleUsedPartWrite:    SceneEventsUsedPartEmitConflict,
	workload.StraddleUnusedPartWrite:  SceneEventsUnusedPartEmitCommit,
	workload.StraddleAddColumnWrite:   SceneEventsAddColumnEmitCommit,
}

// EventAlterSceneNames are the scenes of the online changes of the
// definitions of the Streams and the Queues.
var EventAlterSceneNames = []string{
	SceneEventsDropColumnReadOnly, SceneEventsDropColumnDisjointEmit, SceneEventsDropColumnEmitRejected, SceneEventsDropColumnReadEmitConflict,
	SceneEventsUsedPartEmitConflict, SceneEventsUnusedPartEmitCommit, SceneEventsAddColumnEmitCommit,
	SceneEventsOriginRead, SceneEventsScheduledOrigin, SceneEventsOriginAfterRestart, SceneEventsDroppedHidden,
	SceneEventsDropOldest, SceneEventsLimitRejected, SceneEventsAlterProbe,
}

// AlterSceneNames are the scenes of the online changes of the definitions.
// A run of many faults on servers reaches each of them: a single run
// reaches only some of them.
var AlterSceneNames = slices.Concat(AlterPortScenes, []string{
	SceneDropColumnReadOnly, SceneDropColumnDisjointWrite, SceneDropColumnWriteRejected, SceneDropColumnReadWriteConflict,
	SceneUsedPartWriteConflict, SceneUnusedPartWriteCommit, SceneWritesAcrossPartChange,
	SceneAlterAborted, SceneKillAfterAlter,
}, EventAlterSceneNames)

// straddleScenes holds the scene of a Transaction of each kind that ended as
// the rules of the changes say.
var straddleScenes = map[string]string{
	workload.StraddleReadOnly:         SceneDropColumnReadOnly,
	workload.StraddleDisjointWrite:    SceneDropColumnDisjointWrite,
	workload.StraddleWriteDropped:     SceneDropColumnWriteRejected,
	workload.StraddleReadDroppedWrite: SceneDropColumnReadWriteConflict,
	workload.StraddleUsedPartWrite:    SceneUsedPartWriteConflict,
	workload.StraddleUnusedPartWrite:  SceneUnusedPartWriteCommit,
}

// CountAlterScenes counts the scenes of the online changes of the
// definitions of ops, the operations of a run on a server, whose checks c
// ran. killed are the lives that a kill ended.
func CountAlterScenes(ops []history.Op, c *TxChecker, killed []int) Scenes {
	s := Scenes{}
	for _, name := range AlterSceneNames {
		if !slices.Contains(AlterPortScenes, name) {
			s[name] = 0
		}
	}
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		if txBody, ok := op.Request.Transaction(); ok {
			if straddle, hasStraddle := txBody.Straddle.Get(); hasStraddle {
				if scene, known := straddleScenes[straddle]; known {
					if st, ok := straddleOf(ops, i); ok && st.expect() == st.got() {
						s[scene]++
					}
				}
			}
		}
		alters := alterStatements(c.statements[i])
		if len(alters) > 1 && len(alters) == len(c.statements[i]) && op.Outcome == history.Fail && op.Reason == reasons.ObjectNotFound.Reason() {
			s[SceneAlterAborted]++
		}
		for _, name := range []string{workload.AltTypes, workload.AltChild, workload.AltGen} {
			if op.Outcome == history.OK && changesPart(alters, name) && slices.ContainsFunc(ops, func(other history.Op) bool {
				if other.Request == nil {
					return false
				}
				otherTx, isTx := other.Request.Transaction()
				straddling := isTx && otherTx.Straddle.IsSome()
				return !other.Request.Planned && !straddling && other.Request.Life == op.Request.Life && other.Outcome == history.OK &&
					writesRows(other, name) && other.Invoked < op.Ended && op.Invoked < other.Ended
			}) {
				s[SceneWritesAcrossPartChange]++
			}
		}
	}
	s[SceneKillAfterAlter] += countKillsAfterAlter(c, killed)
	for _, op := range ops {
		if op.Request == nil || !op.Request.Planned || op.Outcome != history.Fail {
			continue
		}
		failsWith, hasFail := op.Request.FailsWith.Get()
		if !hasFail || op.Reason != failsWith {
			continue
		}
		switch {
		case EventAlters(op.Request.Steps()):
			s[SceneEventsAlterProbe]++
		case op.Reason == reasons.BufferFull.Reason() || op.Reason == reasons.TenantQuotaExceeded.Reason():
			s[SceneEventsLimitRejected]++
		}
	}
	return s
}

// alterStatements returns the ALTER TABLE statements of stmts.
func alterStatements(stmts []syntax.Statement) []*syntax.AlterTable {
	var out []*syntax.AlterTable
	for _, s := range stmts {
		if a, ok := s.(*syntax.AlterTable); ok {
			out = append(out, a)
		}
	}
	return out
}

// changesPart reports whether alters, the ALTER TABLE statements of a
// request, change a part of the definition of a column of the table name
// that a write can use: its DEFAULT, its generated expression, or its type
// with the fields of a Struct.
func changesPart(alters []*syntax.AlterTable, name string) bool {
	return slices.ContainsFunc(alters, func(a *syntax.AlterTable) bool {
		if a.Name.Name.Name != name {
			return false
		}
		switch a.Action {
		case syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropExpression, syntax.AlterSetDataType,
			syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
			return true
		case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
			syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL, syntax.AlterAddIndex, syntax.AlterDropIndex,
			syntax.AlterRebuildIndex, syntax.AlterAddConstraint, syntax.AlterDropConstraint, syntax.AlterRebuildConstraint,
			syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
			return false
		}
		return false
	})
}

// writesRows reports whether op writes rows of the table name with INSERT
// or UPDATE.
func writesRows(op history.Op, name string) bool {
	return slices.ContainsFunc(op.Request.Steps(), func(st history.Step) bool {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		switch s := p.Statement.(type) {
		case *syntax.Insert:
			return s.Table != nil && s.Table.Name.Name == name
		case *syntax.Update:
			return s.Table.Name.Name == name
		}
		return false
	})
}

// countKillsAfterAlter returns the number of the lives of killed whose last
// committed transaction is an ALTER TABLE.
func countKillsAfterAlter(c *TxChecker, killed []int) uint64 {
	var n uint64
	for _, life := range killed {
		for k := len(c.lsns) - 1; k >= 0; k-- {
			i, ok := c.commitOp[c.lsns[k]]
			if !ok || c.ops[i].Request.Life != life {
				continue
			}
			if len(alterStatements(c.statements[i])) > 0 {
				n++
			}
			break
		}
	}
	return n
}
