package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// bindFunc binds a statement of one kind.
type bindFunc func(b stmtBinder, s syntax.Statement) (Statement, error)

// binders holds the function that binds each kind of statement. A kind that
// this server does not run binds with unbuilt. init sets it, because the
// functions that bind EXPLAIN bind the statement that it explains with it.
var binders statements.Table[bindFunc]

func init() {
	binders = statements.NewTable(statements.Cases[bindFunc]{
		Select:                 queryStmt(queryBinder.bindSelect),
		Explain:                topStmt(stmtBinder.bindExplain),
		Insert:                 dmlStmt(dmlBinder.bindInsertAccess),
		Update:                 dmlStmt(dmlBinder.bindUpdateAccess),
		Delete:                 dmlStmt(dmlBinder.bindDeleteAccess),
		TruncateTable:          dmlStmt(dmlBinder.bindTruncateTableAccess),
		SetAutoIncrement:       dmlStmt(dmlBinder.bindSetAutoIncrement),
		Emit:                   eventStmt(eventBinder.bindEmit),
		Cancel:                 eventStmt(eventBinder.bindCancel),
		Ack:                    eventStmt(eventBinder.bindSettle),
		Nak:                    eventStmt(eventBinder.bindSettle),
		Defer:                  eventStmt(eventBinder.bindSettle),
		Term:                   eventStmt(eventBinder.bindSettle),
		InsertIntoDeadLetters:  eventStmt(eventBinder.bindInsertDeadLetters),
		RedriveFromDeadLetters: eventStmt(eventBinder.bindRedrive),
		DeleteFromDeadLetters:  eventStmt(eventBinder.bindDeleteDeadLetters),
		SeekConsumer:           eventStmt(eventBinder.bindSeek),
		TruncateStream:         ddlStmt(ddlBinder.bindTruncateStream),
		TruncateQueue:          ddlStmt(ddlBinder.bindTruncateQueue),
		TriggerSchedule:        eventStmt(eventBinder.bindTriggerSchedule),
		PurgeTenant:            dmlStmt(dmlBinder.bindPurgeTenant),
		FenceTenant:            ddlStmt(ddlBinder.bindFenceTenant),
		UnfenceTenant:          ddlStmt(ddlBinder.bindUnfenceTenant),
		CreateSchema:           ddlStmt(ddlBinder.bindCreateSchema),
		DropSchema:             ddlStmt(ddlBinder.bindDropSchema),
		CreateType:             ddlStmt(ddlBinder.bindCreateType),
		DropType:               ddlStmt(ddlBinder.bindDropType),
		CreateTable:            ddlStmt(ddlBinder.bindCreateTable),
		AlterTable:             alterStmt(alterBinder.bindAlterTable),
		DropTable:              ddlStmt(ddlBinder.bindDropTable),
		CreateStream:           ddlStmt(ddlBinder.bindCreateStream),
		AlterStream:            alterStmt(alterBinder.bindAlterStream),
		DropStream:             ddlStmt(ddlBinder.bindDropStream),
		CreateQueue:            ddlStmt(ddlBinder.bindCreateQueue),
		AlterQueue:             alterStmt(alterBinder.bindAlterQueue),
		DropQueue:              ddlStmt(ddlBinder.bindDropQueue),
		CreateConsumer:         ddlStmt(ddlBinder.bindCreateConsumer),
		AlterConsumer:          ddlStmt(ddlBinder.bindAlterConsumer),
		DropConsumer:           ddlStmt(ddlBinder.bindDropConsumer),
		CreateSchedule:         ddlStmt(ddlBinder.bindCreateSchedule),
		AlterSchedule:          ddlStmt(ddlBinder.bindAlterSchedule),
		DropSchedule:           ddlStmt(ddlBinder.bindDropSchedule),
		CreateRole:             ddlStmt(ddlBinder.bindCreateRole),
		DropRole:               ddlStmt(ddlBinder.bindDropRole),
		Grant:                  ddlStmt(ddlBinder.bindGrant),
		Revoke:                 ddlStmt(ddlBinder.bindRevoke),
		CreateToken:            ddlStmt(ddlBinder.bindCreateToken),
		AlterToken:             ddlStmt(ddlBinder.bindAlterToken),
		DropToken:              ddlStmt(ddlBinder.bindDropToken),
		CreateTokenIssuer:      ddlStmt(bindCreateTokenIssuer),
		AlterTokenIssuer:       ddlStmt(bindAlterTokenIssuer),
		DropTokenIssuer:        ddlStmt(bindDropTokenIssuer),
		StartJob:               topStmt(stmtBinder.bindStartJob),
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
		PauseBackground:        unbuilt,
		ResumeBackground:       unbuilt,
		DropOutbox:             controlOnly,
		KillQuery:              controlOnly,
		KillWatch:              controlOnly,
		AlterCluster:           unbuilt,
		Begin:                  unbuilt,
		Commit:                 unbuilt,
		Rollback:               unbuilt,
		ExtendOn:               unbuilt,
	})
}

// topStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using stmtBinder.
func topStmt[S syntax.Statement](f func(b stmtBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(b, s.(S)) }
}

// queryStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using queryBinder.
func queryStmt[S syntax.Statement](f func(b queryBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(queryBinder(b), s.(S)) }
}

// dmlStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using dmlBinder.
func dmlStmt[S syntax.Statement](f func(b dmlBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(dmlBinder(b), s.(S)) }
}

// eventStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using eventBinder.
func eventStmt[S syntax.Statement](f func(b eventBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(eventBinder(b), s.(S)) }
}

// ddlStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using ddlBinder.
func ddlStmt[S syntax.Statement](f func(b ddlBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(ddlBinder(b), s.(S)) }
}

// alterStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using alterBinder.
func alterStmt[S syntax.Statement](f func(b alterBinder, s S) (Statement, error)) bindFunc {
	return func(b stmtBinder, s syntax.Statement) (Statement, error) { return f(alterBinder(b), s.(S)) }
}

// unbuilt fails with UNIMPLEMENTED. It binds the statements of the kinds
// that this server does not run.
func unbuilt(_ stmtBinder, s syntax.Statement) (Statement, error) {
	return nil, notBuilt(dberr.Sprintf("this server does not run %s", dberr.IdentOf(s.Kind())))
}

// controlOnly fails with INVALID_REQUEST for operational control statements
// bound outside Bind (for example, DROP OUTBOX via BindDropOutbox).
func controlOnly(_ stmtBinder, s syntax.Statement) (Statement, error) {
	return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s is a statement of the class %s; send it with Control", dberr.IdentOf(s.Kind()), dberr.IdentOf(s.Kind().Class())))
}
