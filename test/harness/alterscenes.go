package harness

import (
	"slices"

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
	// SceneAlterAppendsBuiltAgain is an ALTER TABLE of an Append-Only table
	// that committed while a transaction that appended rows to it ran: the
	// leader builds the appends again with the new definition.
	SceneAlterAppendsBuiltAgain = "alter_appends_built_again"
)

// AlterPortScenes are the scenes of the online changes of the definitions
// that a server process of the test-only build counts.
var AlterPortScenes = []string{SceneAlterRowsBuiltAgain, SceneAlterAppendsBuiltAgain}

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
	// The scenes of the appends to an Append-Only table that a worker sent
	// while ALTER TABLE ADD COLUMN, DROP COLUMN, SET TTL, or DROP TTL of the
	// table ran, and that committed, as the change did.
	SceneAppendsAcrossAddColumn  = "appends_across_add_column"
	SceneAppendsAcrossDropColumn = "appends_across_drop_column"
	SceneAppendsAcrossSetTTL     = "appends_across_set_ttl"
	SceneAppendsAcrossDropTTL    = "appends_across_drop_ttl"
)

// AlterSceneNames are the scenes of the online changes of the definitions.
// A run of many faults on servers reaches each of them: a single run
// reaches only some of them.
var AlterSceneNames = slices.Concat(AlterPortScenes, []string{
	SceneDropColumnReadOnly, SceneDropColumnDisjointWrite, SceneDropColumnWriteRejected, SceneDropColumnReadWriteConflict,
	SceneUsedPartWriteConflict, SceneUnusedPartWriteCommit, SceneWritesAcrossPartChange,
	SceneAlterAborted, SceneKillAfterAlter,
	SceneAppendsAcrossAddColumn, SceneAppendsAcrossDropColumn, SceneAppendsAcrossSetTTL, SceneAppendsAcrossDropTTL,
})

// straddleScenes holds the scene of a Transaction of each kind that ended as
// the rules of the changes say.
var straddleScenes = map[string]string{
	StraddleReadOnly:         SceneDropColumnReadOnly,
	StraddleDisjointWrite:    SceneDropColumnDisjointWrite,
	StraddleWriteDropped:     SceneDropColumnWriteRejected,
	StraddleReadDroppedWrite: SceneDropColumnReadWriteConflict,
	StraddleUsedPartWrite:    SceneUsedPartWriteConflict,
	StraddleUnusedPartWrite:  SceneUnusedPartWriteCommit,
}

// countAlterScenes counts the scenes of the online changes of the
// definitions of ops, the operations of a run on a server, whose checks c
// ran. killed are the lives that a kill ended.
func countAlterScenes(ops []Op, c *txChecker, killed []int) Scenes {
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
		if scene, known := straddleScenes[op.Request.Straddle]; known {
			if st, ok := straddleOf(ops, i); ok && st.expect() == st.got() {
				s[scene]++
			}
		}
		alters := alterStatements(c.statements[i])
		if len(alters) > 1 && len(alters) == len(c.statements[i]) && op.Outcome == Fail && op.Reason == reasons.ObjectNotFound.Reason() {
			s[SceneAlterAborted]++
		}
		for _, name := range []string{altTypes, altChild, altGen} {
			if op.Outcome == OK && changesPart(alters, name) && slices.ContainsFunc(ops, func(other Op) bool {
				return other.Request != nil && !other.Request.Planned && other.Request.Straddle == "" && other.Request.Life == op.Request.Life && other.Outcome == OK &&
					writesRows(other, name) && other.Invoked < op.Ended && op.Invoked < other.Ended
			}) {
				s[SceneWritesAcrossPartChange]++
			}
		}
		if op.Outcome != OK || len(alters) != 1 {
			continue
		}
		target := alters[0].Name.Name.Name
		if target != altAppend && target != altTenantAppend {
			continue
		}
		var scene string
		//exhaustive:ignore
		switch alters[0].Action {
		case syntax.AlterAddColumn:
			scene = SceneAppendsAcrossAddColumn
		case syntax.AlterDropColumn:
			scene = SceneAppendsAcrossDropColumn
		case syntax.AlterSetTTL:
			scene = SceneAppendsAcrossSetTTL
		case syntax.AlterDropTTL:
			scene = SceneAppendsAcrossDropTTL
		default:
			continue
		}
		if slices.ContainsFunc(ops, func(other Op) bool {
			return other.Request != nil && other.Request.Life == op.Request.Life && other.Outcome == OK && appendsTo(other, target) &&
				other.Invoked < op.Ended && op.Invoked < other.Ended
		}) {
			s[scene]++
		}
	}
	s[SceneKillAfterAlter] += countKillsAfterAlter(c, killed)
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
		//exhaustive:ignore
		switch a.Action {
		case syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropExpression, syntax.AlterSetDataType,
			syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
			return true
		}
		return false
	})
}

// writesRows reports whether op writes rows of the table name with INSERT
// or UPDATE.
func writesRows(op Op, name string) bool {
	return slices.ContainsFunc(op.Request.Steps, func(st Step) bool {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		switch s := p.Statement.(type) {
		case *syntax.Insert:
			return s.Table.Name.Name == name
		case *syntax.Update:
			return s.Table.Name.Name == name
		}
		return false
	})
}

// appendsTo reports whether op appends rows to the Append-Only table name:
// with an AppendBatch, or with an INSERT.
func appendsTo(op Op, name string) bool {
	if slices.ContainsFunc(op.Request.Appends, func(a AppendBatch) bool { return a.Table == name }) {
		return true
	}
	return slices.ContainsFunc(op.Request.Steps, func(st Step) bool {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		ins, ok := p.Statement.(*syntax.Insert)
		return ok && ins.Table.Name.Name == name
	})
}

// countKillsAfterAlter returns the number of the lives of killed whose last
// committed transaction is an ALTER TABLE.
func countKillsAfterAlter(c *txChecker, killed []int) uint64 {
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
