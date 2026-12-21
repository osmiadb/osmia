package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// bindFunc binds a statement of one kind.
type bindFunc func(b binder, s syntax.Statement) (Statement, error)

// binders holds the function that binds each kind of statement. A kind that
// this server does not run binds with unbuilt. init sets it, because the
// functions that bind EXPLAIN bind the statement that it explains with it.
var binders statements.Table[bindFunc]

func init() {
	binders = statements.NewTable(statements.Cases[bindFunc]{
		Select:                 typed(binder.bindSelect),
		Explain:                typed(binder.bindExplain),
		Insert:                 typed(binder.bindInsertAccess),
		Update:                 typed(binder.bindUpdateAccess),
		Delete:                 typed(binder.bindDeleteAccess),
		TruncateTable:          typed(binder.bindTruncateTableAccess),
		SetAutoIncrement:       typed(binder.bindSetAutoIncrement),
		Emit:                   typed(binder.bindEmit),
		Cancel:                 typed(binder.bindCancel),
		Ack:                    typed(binder.bindSettle),
		Nak:                    typed(binder.bindSettle),
		Defer:                  typed(binder.bindSettle),
		Term:                   typed(binder.bindSettle),
		InsertIntoDeadLetters:  typed(binder.bindInsertDeadLetters),
		RedriveFromDeadLetters: typed(binder.bindRedrive),
		DeleteFromDeadLetters:  typed(binder.bindDeleteDeadLetters),
		SeekConsumer:           typed(binder.bindSeek),
		TruncateStream:         typed(binder.bindTruncateStream),
		TruncateQueue:          typed(binder.bindTruncateQueue),
		TriggerSchedule:        typed(binder.bindTriggerSchedule),
		PurgeTenant:            typed(binder.bindPurgeTenant),
		FenceTenant:            typed(binder.bindFenceTenant),
		UnfenceTenant:          typed(binder.bindUnfenceTenant),
		CreateSchema:           typed(binder.bindCreateSchema),
		DropSchema:             typed(binder.bindDropSchema),
		CreateType:             typed(binder.bindCreateType),
		DropType:               typed(binder.bindDropType),
		CreateTable:            typed(binder.bindCreateTable),
		AlterTable:             typed(binder.bindAlterTable),
		DropTable:              typed(binder.bindDropTable),
		CreateStream:           typed(binder.bindCreateStream),
		AlterStream:            typed(binder.bindAlterStream),
		DropStream:             typed(binder.bindDropStream),
		CreateQueue:            typed(binder.bindCreateQueue),
		AlterQueue:             typed(binder.bindAlterQueue),
		DropQueue:              typed(binder.bindDropQueue),
		CreateConsumer:         typed(binder.bindCreateConsumer),
		AlterConsumer:          typed(binder.bindAlterConsumer),
		DropConsumer:           typed(binder.bindDropConsumer),
		CreateSchedule:         typed(binder.bindCreateSchedule),
		AlterSchedule:          typed(binder.bindAlterSchedule),
		DropSchedule:           typed(binder.bindDropSchedule),
		CreateRole:             unbuilt,
		DropRole:               unbuilt,
		Grant:                  unbuilt,
		Revoke:                 unbuilt,
		CreateToken:            unbuilt,
		DropToken:              unbuilt,
		CreateTokenIssuer:      unbuilt,
		AlterTokenIssuer:       unbuilt,
		DropTokenIssuer:        unbuilt,
		StartJob:               typed(binder.bindStartJob),
		PauseJob:               unbuilt,
		ResumeJob:              unbuilt,
		KillJob:                unbuilt,
		PauseConsumer:          unbuilt,
		ResumeConsumer:         unbuilt,
		PauseQueue:             unbuilt,
		ResumeQueue:            unbuilt,
		PauseSchedule:          unbuilt,
		ResumeSchedule:         unbuilt,
		PauseOutbox:            unbuilt,
		ResumeOutbox:           unbuilt,
		DropOutbox:             controlOnly,
		KillQuery:              unbuilt,
		AlterCluster:           unbuilt,
		Begin:                  unbuilt,
		Commit:                 unbuilt,
		Rollback:               unbuilt,
		ExtendOn:               unbuilt,
	})
}

// typed returns the function that passes the statement to f as the type of
// the syntax tree of its kind.
func typed[S syntax.Statement](f func(b binder, s S) (Statement, error)) bindFunc {
	return func(b binder, s syntax.Statement) (Statement, error) { return f(b, s.(S)) }
}

// unbuilt fails with UNIMPLEMENTED. It binds the statements of the kinds
// that this server does not run.
func unbuilt(_ binder, s syntax.Statement) (Statement, error) {
	return nil, notBuilt(dberr.Sprintf("this server does not run %s", dberr.IdentOf(s.Kind())))
}

// controlOnly fails with INVALID_REQUEST for operational control statements
// bound outside Bind (for example, DROP OUTBOX via BindDropOutbox).
func controlOnly(_ binder, s syntax.Statement) (Statement, error) {
	return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s is a statement of the class %s; send it with Control", dberr.IdentOf(s.Kind()), dberr.IdentOf(s.Kind().Class())))
}
