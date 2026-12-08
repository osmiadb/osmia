package bind

import (
	"fmt"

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

// actionClass returns the class of the action a, and false for ADD COLUMN
// and SET DATA TYPE, whose class depends on the column that the statement
// adds and on the type that it gives. The binder of those actions checks
// the class.
func actionClass(a syntax.AlterAction) (alterClass, bool) {
	//exhaustive:ignore
	switch a {
	case syntax.AlterAddColumn, syntax.AlterSetDataType:
		return 0, false
	case syntax.AlterAddIndex, syntax.AlterRebuildIndex, syntax.AlterAddConstraint, syntax.AlterRebuildConstraint, syntax.AlterAddLink:
		return background, true
	}
	return immediate, true
}

// checkAlterClass checks the action of s, of the class class, against IN
// BACKGROUND and the table of a. Only an action that processes the rows of
// a table that existed before the transaction runs in a job, and has IN
// BACKGROUND; IN BACKGROUND anywhere else fails with INVALID_REQUEST. A
// table that the transaction created has no rows, so each action on it
// applies at once. An Append-Only table that existed runs in a job only the
// actions of appendOnlyJob, and another action that processes its rows
// fails with INVALID_REQUEST. This server runs no job, so an action in a
// job fails with UNIMPLEMENTED.
//
// It reads whether the table existed from the snapshot of the transaction,
// which the transaction does not read, only when the class or IN
// BACKGROUND needs it.
func (b *binder) checkAlterClass(s *syntax.AlterTable, a *AlterTable, class alterClass) error {
	what := "ALTER TABLE ... " + s.Action.String()
	if class == immediate && !s.InBackground {
		return nil
	}
	if class == immediate {
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the table %s changes the definition alone and takes no IN BACKGROUND; remove IN BACKGROUND", what, a.Full))
	}
	_, existed, err := b.catalog.Snapshot.Descriptor(a.Old.ID)
	if err != nil {
		return err
	}
	switch {
	case !existed && s.InBackground:
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the table %s, which this transaction created, applies at once and takes no IN BACKGROUND; remove IN BACKGROUND", what, a.Full))
	case !existed:
		return nil
	case a.Old.AppendOnly && !appendOnlyJob(s):
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the Append-Only table %s processes its rows in a job, which an Append-Only table runs only for ADD INDEX and ADD CHECK; apply it in the transaction that creates the table", what, a.Full))
	case !s.InBackground:
		//msgcheck:allow the message holds the words of an action and the name of a table, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s of the table %s processes the rows of the table in a job; add IN BACKGROUND", what, a.Full))
	}
	return notBuilt("this server does not run the job of " + what + " IN BACKGROUND")
}
