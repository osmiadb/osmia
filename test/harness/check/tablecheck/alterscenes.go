package tablecheck

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The scenes of the online changes of the definitions of tables.
const (
	SceneAlterRowsBuiltAgain = "alter_rows_built_again"
)

// AlterPortScenes are the scenes of the online changes of the definitions
// that a server process of the test-only build counts.
var AlterPortScenes = []string{SceneAlterRowsBuiltAgain}

// The scenes of the online changes of table definitions counted from history
// and committed entries.
const (
	SceneDropColumnReadOnly          = "drop_column_read_only_commit"
	SceneDropColumnDisjointWrite     = "drop_column_disjoint_write_commit"
	SceneDropColumnWriteRejected     = "drop_column_write_rejected"
	SceneDropColumnReadWriteConflict = "drop_column_read_write_conflict"
	SceneUsedPartWriteConflict       = "used_part_write_conflict"
	SceneUnusedPartWriteCommit       = "unused_part_write_commit"
	SceneWritesAcrossPartChange      = "writes_across_part_change"
	SceneAlterAborted                = "alter_batch_aborted"
	SceneKillAfterAlter              = "kill_after_alter"
)

// The scenes of the online changes of Streams and Queues.
const (
	SceneEventsDropColumnReadOnly         = "events_drop_column_read_only_commit"
	SceneEventsDropColumnDisjointEmit     = "events_drop_column_disjoint_emit_commit"
	SceneEventsDropColumnEmitRejected     = "events_drop_column_emit_rejected"
	SceneEventsDropColumnReadEmitConflict = "events_drop_column_read_emit_conflict"
	SceneEventsUsedPartEmitConflict       = "events_used_part_emit_conflict"
	SceneEventsUnusedPartEmitCommit       = "events_unused_part_emit_commit"
	SceneEventsAddColumnEmitCommit        = "events_add_column_emit_commit"
	SceneEventsOriginRead                 = "events_origin_read"
	SceneEventsScheduledOrigin            = "events_scheduled_origin_read"
	SceneEventsOriginAfterRestart         = "events_origin_read_after_restart"
	SceneEventsDroppedHidden              = "events_dropped_column_hidden"
	SceneEventsDropOldest                 = "events_drop_oldest_append"
	SceneEventsLimitRejected              = "events_lowered_limit_rejected"
	SceneEventsAlterProbe                 = "events_alter_probe_rejected"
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
var AlterSceneNames = slices.Concat(AlterPortScenes, []string{
	SceneDropColumnReadOnly, SceneDropColumnDisjointWrite, SceneDropColumnWriteRejected, SceneDropColumnReadWriteConflict,
	SceneUsedPartWriteConflict, SceneUnusedPartWriteCommit, SceneWritesAcrossPartChange,
	SceneAlterAborted, SceneKillAfterAlter,
}, EventAlterSceneNames)

var straddleScenes = map[string]string{
	workload.StraddleReadOnly:         SceneDropColumnReadOnly,
	workload.StraddleDisjointWrite:    SceneDropColumnDisjointWrite,
	workload.StraddleWriteDropped:     SceneDropColumnWriteRejected,
	workload.StraddleReadDroppedWrite: SceneDropColumnReadWriteConflict,
	workload.StraddleUsedPartWrite:    SceneUsedPartWriteConflict,
	workload.StraddleUnusedPartWrite:  SceneUnusedPartWriteCommit,
}

// CountAlterScenes counts the scenes of the online changes of definitions in
// ops using the Pass-1/2 history index h. killed lists the lives ended by kill.
func CountAlterScenes(ops []history.Op, h *checkcore.HistoryIndex, killed []int) checkcore.Scenes {
	s := checkcore.Scenes{}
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
					if st, ok := checkcore.StraddleOf(ops, i); ok && st.Expect() == st.Got() {
						s[scene]++
					}
				}
			}
		}
		alters := alterStatements(h.Statements[i])
		if len(alters) > 1 && len(alters) == len(h.Statements[i]) && op.Outcome == history.Fail && op.Reason == reasons.ObjectNotFound.Reason() {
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
	s[SceneKillAfterAlter] += countKillsAfterAlter(h, killed)
	for _, op := range ops {
		if op.Request == nil || !op.Request.Planned || op.Outcome != history.Fail {
			continue
		}
		failsWith, hasFail := op.Request.FailsWith.Get()
		if !hasFail || op.Reason != failsWith {
			continue
		}
		switch {
		case checkcore.EventAlters(op.Request.Steps()):
			s[SceneEventsAlterProbe]++
		case op.Reason == reasons.BufferFull.Reason() || op.Reason == reasons.TenantQuotaExceeded.Reason():
			s[SceneEventsLimitRejected]++
		}
	}
	return s
}

func alterStatements(stmts []syntax.Statement) []*syntax.AlterTable {
	var out []*syntax.AlterTable
	for _, s := range stmts {
		if a, ok := s.(*syntax.AlterTable); ok {
			out = append(out, a)
		}
	}
	return out
}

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

func countKillsAfterAlter(h *checkcore.HistoryIndex, killed []int) uint64 {
	var n uint64
	for _, life := range killed {
		for k := len(h.LSNs) - 1; k >= 0; k-- {
			i, ok := h.CommitOp[h.LSNs[k]]
			if !ok || h.Ops[i].Request.Life != life {
				continue
			}
			if len(alterStatements(h.Statements[i])) > 0 {
				n++
			}
			break
		}
	}
	return n
}
