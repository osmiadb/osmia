package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// alterTTL binds the actions of ALTER TABLE on the TTL of the table and of
// its columns into a: SET TTL and DROP TTL of an Append-Only table. SET TTL
// has the form and the bounds of the TTL of CREATE APPEND ONLY TABLE, and
// DROP TTL leaves the table with no TTL. Neither rewrites a row: the expiry
// of the leader reads the TTL of the definition at each of its rounds. This
// server runs no TTL of a standard table and of its columns, so those fail
// with UNIMPLEMENTED, and appendOnlyAction refuses the TTL of a column of an
// Append-Only table.
func (b *binder) alterTTL(s *syntax.AlterTable, a *AlterTable) error {
	if !a.Def.AppendOnly {
		return unbuiltAction(s)
	}
	if s.Action == syntax.AlterDropTTL {
		a.Def.TTLInterval = timeval.Interval{}
		return nil
	}
	return b.appendOnlyTTL(a.Def, &syntax.CreateTable{Name: s.Name, TTL: s.TTL}, a.Full)
}

// appendOnlyAction checks that the action of s is one that the Append-Only
// table of a takes, or fails with INVALID_REQUEST. An Append-Only table has
// no AUTO_INCREMENT column, no REF, no unique constraint, and no TTL of a
// column, so no action adds them. Its keys have no version of their
// encoding, so it rebuilds no index and no constraint. It takes no change of
// a Struct and no DROP EXPRESSION. Its TIME INDEX orders its rows, so the
// column of TIME INDEX keeps its type and stays, as dropColumn keeps the
// column of TENANT KEY. The actions that process its rows in a job are the
// actions of appendOnlyJob alone, as checkAlterClass checks.
func (b *binder) appendOnlyAction(s *syntax.AlterTable, a *AlterTable) error {
	refuse := func(why string) error {
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows; why is a constant
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ALTER TABLE ... %s of the Append-Only table %s: %s", s.Action, a.Full, why))
	}
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddColumn:
		c := s.ColumnDef
		switch {
		case c.AutoIncrement:
			return refuse("an Append-Only table has no AUTO_INCREMENT column")
		case c.TTL != nil:
			return refuse("an Append-Only table updates no value, and has the TTL of the table alone")
		case namesRef(c.Type):
			return refuse("an Append-Only table has no REF column, and keeps the ID of a row in a column of the type of the key")
		}
	case syntax.AlterDropColumn:
		if pos, ok := a.Old.ColumnIndexByName(s.Column.Name); ok && a.Old.Columns[pos].ID == a.Old.TimeIndexColumn {
			return refuse("the column " + s.Column.Name + " is the column of TIME INDEX, which orders the rows and does not change")
		}
	case syntax.AlterSetDataType:
		if namesRef(s.Type) {
			return refuse("an Append-Only table has no REF column, and keeps the ID of a row in a column of the type of the key")
		}
	case syntax.AlterAddConstraint:
		if s.Constraint.Kind == syntax.ConstraintUnique {
			return refuse("an Append-Only table has no unique constraint")
		}
	case syntax.AlterDropExpression:
		return refuse("a generated column of an Append-Only table stays generated")
	case syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField:
		return refuse("an Append-Only table takes no change of a Struct")
	case syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL:
		return refuse("an Append-Only table updates no value, and has the TTL of the table alone")
	case syntax.AlterRebuildIndex, syntax.AlterRebuildConstraint:
		return refuse("the indexes of an Append-Only table have no version of the encoding of their keys")
	case syntax.AlterAddLink, syntax.AlterDropLink:
		return refuse("an Append-Only table has no LINK")
	}
	return nil
}

// appendOnlyJob reports whether the action of s, which processes the rows
// of a table in a job, is one that an Append-Only table takes in a job: ADD
// INDEX and ADD CHECK. Another such action, as the column of ADD COLUMN that
// the rows take only from a job or SET DATA TYPE that stops allowing NULL,
// applies to an Append-Only table only while the table has no row, in the
// transaction that created it.
func appendOnlyJob(s *syntax.AlterTable) bool {
	return s.Action == syntax.AlterAddIndex || s.Action == syntax.AlterAddConstraint
}

// namesRef reports whether the type t, as the statement writes it, holds a
// REF.
func namesRef(t *syntax.Type) bool {
	if t == nil {
		return false
	}
	if t.Target != nil || namesRef(t.Elem) || namesRef(t.Key) {
		return true
	}
	for _, f := range t.Fields {
		if namesRef(f.Type) {
			return true
		}
	}
	return false
}
