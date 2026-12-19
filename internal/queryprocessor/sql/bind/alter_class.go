package bind

import (
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// alterClass is how an action of ALTER TABLE changes a table that has rows:
// at once, or in a job.
type alterClass uint8

// The classes of the actions of ALTER TABLE.
const (
	// immediate is an action that changes the definition alone, whatever
	// the number of the rows of the table.
	immediate alterClass = iota + 1
	// background is an action that processes the rows of the table, such
	// as an index that it builds or a constraint that it checks.
	background
)

// actionClass returns the class of the action of s, and false for ADD
// COLUMN and SET DATA TYPE, whose class depends on the column that the
// statement adds and on the type that it gives. The binder of those actions
// checks the class. ADD LINK ... ENFORCED checks the rows, and a default ADD
// LINK checks none.
func actionClass(s *syntax.SchemaAlteration) (alterClass, bool) {
	switch s.Action {
	case syntax.AlterAddColumn, syntax.AlterSetDataType:
		return 0, false
	case syntax.AlterAddIndex, syntax.AlterRebuildIndex, syntax.AlterAddConstraint, syntax.AlterRebuildConstraint:
		return background, true
	case syntax.AlterAddLink:
		if s.Link.Enforced {
			return background, true
		}
		return immediate, true
	case syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterDropIndex, syntax.AlterDropConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterDropLink:
		return immediate, true
	}
	panic(fmt.Sprintf("bind: unknown alter action %d", s.Action))
}

// checkAlterClass checks the action of s, of the class class, against
// START JOB and the table of a. Only an action that processes the rows of a
// table that existed before the transaction runs in a job, which START JOB
// registers; START JOB of any other action fails with INVALID_REQUEST, and
// so does such an action without START JOB. A table that the transaction
// created has no rows, so each action on it applies at once. This server
// runs no job, so an action in a job fails with UNIMPLEMENTED.
//
// It reads whether the table existed from the snapshot of the transaction,
// which the transaction does not read, only when the class or START JOB
// needs it.
func (b binder) checkAlterClass(s *syntax.SchemaAlteration, a *alteration, class alterClass) error {
	what := "ALTER TABLE ... " + s.Action.String()
	if class == immediate && !b.job {
		return nil
	}
	if class == immediate {
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the table %s changes the definition alone and runs in no job; send it without START JOB with ExecuteCatalogTx", what, a.full))
	}
	_, existed, err := b.catalog.Snapshot.Descriptor(a.old.objectID())
	if err != nil {
		return err
	}
	_, isTable := a.def.table()
	switch _, word := a.objectType(); {
	case !existed:
		return nil
	case !isTable:
		//msgcheck:allow the message holds the words of an action and the name of an object, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ALTER %s ... %s of the %s %s would process the events that it keeps, and the events of a %s do not change; only a %s that the same transaction created takes it", strings.ToUpper(word), s.Action, word, a.full, word, word))
	case !b.job:
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the table %s processes the rows of the table in a job; send it as START JOB ALTER TABLE with StartJob", what, a.full))
	}
	return notBuilt("this server does not run the job of START JOB " + what)
}
