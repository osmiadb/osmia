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
		Select:                 stmt(binder.bindSelect),
		Explain:                stmt(binder.bindExplain),
		Insert:                 stmt(binder.bindInsertAccess),
		Update:                 stmt(binder.bindUpdateAccess),
		Delete:                 stmt(binder.bindDeleteAccess),
		TruncateTable:          stmt(binder.bindTruncateTableAccess),
		SetAutoIncrement:       stmt(binder.bindSetAutoIncrement),
		Emit:                   stmt(binder.bindEmit),
		Cancel:                 stmt(binder.bindCancel),
		Ack:                    stmt(binder.bindSettle),
		Nak:                    stmt(binder.bindSettle),
		Defer:                  stmt(binder.bindSettle),
		Term:                   stmt(binder.bindSettle),
		InsertIntoDeadLetters:  stmt(binder.bindInsertDeadLetters),
		RedriveFromDeadLetters: stmt(binder.bindRedrive),
		DeleteFromDeadLetters:  stmt(binder.bindDeleteDeadLetters),
		TruncateEvent:          ddlStmt(ddlBinder.bindTruncateEvent),
		TruncateStream:         stmt(binder.bindTruncateStream),
		TruncateQueue:          ddlStmt(ddlBinder.bindTruncateQueue),
		TriggerSchedule:        stmt(binder.bindTriggerSchedule),
		PurgeTenant:            stmt(binder.bindPurgeTenant),
		FenceTenant:            stmt(binder.bindFenceTenant),
		UnfenceTenant:          stmt(binder.bindUnfenceTenant),
		CreateSchema:           ddlStmt(ddlBinder.bindCreateSchema),
		DropSchema:             ddlStmt(ddlBinder.bindDropSchema),
		CreateType:             ddlStmt(ddlBinder.bindCreateType),
		DropType:               ddlStmt(ddlBinder.bindDropType),
		CreateTable:            ddlStmt(ddlBinder.bindCreateTable),
		AlterTable:             ddlStmt(ddlBinder.bindAlterTable),
		DropTable:              ddlStmt(ddlBinder.bindDropTable),
		CreateEvent:            ddlStmt(ddlBinder.bindCreateEvent),
		AlterEvent:             ddlStmt(ddlBinder.bindAlterEvent),
		DropEvent:              ddlStmt(ddlBinder.bindDropEvent),
		CreateStream:           ddlStmt(ddlBinder.bindCreateStream),
		AlterStream:            ddlStmt(ddlBinder.bindAlterStream),
		DropStream:             ddlStmt(ddlBinder.bindDropStream),
		CreateQueue:            ddlStmt(ddlBinder.bindCreateQueue),
		AlterQueue:             ddlStmt(ddlBinder.bindAlterQueue),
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
		StartJob:               stmt(binder.bindStartJob),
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
	})
}

// stmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using binder.
func stmt[S syntax.Statement](f func(b binder, s S) (Statement, error)) bindFunc {
	return func(b binder, s syntax.Statement) (Statement, error) { return f(b, s.(S)) }
}

// ddlStmt returns the function that passes the statement to f as the type of
// the syntax tree of its kind using ddlBinder.
func ddlStmt[S syntax.Statement](f func(b ddlBinder, s S) (Statement, error)) bindFunc {
	return func(b binder, s syntax.Statement) (Statement, error) { return f(b.ddl(), s.(S)) }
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
