package bind

import (
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// bindFunc binds a statement of one kind.
type bindFunc func(b *binder, s syntax.Statement) (Statement, error)

// binders holds the function that binds each kind of statement.
var binders = statements.NewTable[bindFunc](kindBinders{})

// kindBinders gives the function that binds each kind of statement. A kind
// that this server does not run binds with unbuilt.
type kindBinders struct{}

// typed returns the function that passes the statement to f as the type of
// the syntax tree of its kind.
func typed[S syntax.Statement](f func(b *binder, s S) (Statement, error)) bindFunc {
	return func(b *binder, s syntax.Statement) (Statement, error) { return f(b, s.(S)) }
}

// unbuilt fails with UNIMPLEMENTED. It binds the statements of the kinds
// that this server does not run.
func unbuilt(_ *binder, s syntax.Statement) (Statement, error) {
	return nil, notBuilt("this server does not run " + s.Kind().Name())
}

func (kindBinders) Select(statements.Kind) bindFunc  { return typed((*binder).bindSelect) }
func (kindBinders) Explain(statements.Kind) bindFunc { return typed((*binder).bindExplain) }
func (kindBinders) Insert(statements.Kind) bindFunc  { return typed((*binder).bindInsertAccess) }
func (kindBinders) Update(statements.Kind) bindFunc  { return typed((*binder).bindUpdateAccess) }
func (kindBinders) Delete(statements.Kind) bindFunc  { return typed((*binder).bindDeleteAccess) }
func (kindBinders) TruncateTable(statements.Kind) bindFunc {
	return typed((*binder).bindTruncateTableAccess)
}
func (kindBinders) SetAutoIncrement(statements.Kind) bindFunc {
	return typed((*binder).bindSetAutoIncrement)
}
func (kindBinders) Emit(statements.Kind) bindFunc   { return typed((*binder).bindEmit) }
func (kindBinders) Cancel(statements.Kind) bindFunc { return typed((*binder).bindCancel) }
func (kindBinders) Ack(statements.Kind) bindFunc    { return typed((*binder).bindSettle) }
func (kindBinders) Nak(statements.Kind) bindFunc    { return typed((*binder).bindSettle) }
func (kindBinders) Defer(statements.Kind) bindFunc  { return typed((*binder).bindSettle) }
func (kindBinders) Term(statements.Kind) bindFunc   { return typed((*binder).bindSettle) }
func (kindBinders) InsertIntoDeadLetters(statements.Kind) bindFunc {
	return typed((*binder).bindInsertDeadLetters)
}
func (kindBinders) RedriveFromDeadLetters(statements.Kind) bindFunc {
	return typed((*binder).bindRedrive)
}
func (kindBinders) DeleteFromDeadLetters(statements.Kind) bindFunc {
	return typed((*binder).bindDeleteDeadLetters)
}
func (kindBinders) SeekConsumer(statements.Kind) bindFunc { return typed((*binder).bindSeek) }
func (kindBinders) TruncateStream(statements.Kind) bindFunc {
	return typed((*binder).bindTruncateStream)
}
func (kindBinders) TruncateQueue(statements.Kind) bindFunc {
	return typed((*binder).bindTruncateQueue)
}
func (kindBinders) TriggerSchedule(statements.Kind) bindFunc {
	return typed((*binder).bindTriggerSchedule)
}
func (kindBinders) PurgeTenant(statements.Kind) bindFunc   { return typed((*binder).bindPurgeTenant) }
func (kindBinders) FenceTenant(statements.Kind) bindFunc   { return typed((*binder).bindFenceTenant) }
func (kindBinders) UnfenceTenant(statements.Kind) bindFunc { return typed((*binder).bindUnfenceTenant) }
func (kindBinders) CreateSchema(statements.Kind) bindFunc  { return typed((*binder).bindCreateSchema) }
func (kindBinders) DropSchema(statements.Kind) bindFunc    { return typed((*binder).bindDropSchema) }
func (kindBinders) CreateType(statements.Kind) bindFunc    { return typed((*binder).bindCreateType) }
func (kindBinders) DropType(statements.Kind) bindFunc      { return typed((*binder).bindDropType) }
func (kindBinders) CreateTable(statements.Kind) bindFunc   { return typed((*binder).bindCreateTable) }
func (kindBinders) AlterTable(statements.Kind) bindFunc    { return typed((*binder).bindAlterTable) }
func (kindBinders) DropTable(statements.Kind) bindFunc     { return typed((*binder).bindDropTable) }
func (kindBinders) CreateStream(statements.Kind) bindFunc  { return typed((*binder).bindCreateStream) }
func (kindBinders) AlterStream(statements.Kind) bindFunc   { return typed((*binder).bindAlterStream) }
func (kindBinders) DropStream(statements.Kind) bindFunc    { return typed((*binder).bindDropStream) }
func (kindBinders) CreateQueue(statements.Kind) bindFunc   { return typed((*binder).bindCreateQueue) }
func (kindBinders) AlterQueue(statements.Kind) bindFunc    { return typed((*binder).bindAlterQueue) }
func (kindBinders) DropQueue(statements.Kind) bindFunc     { return typed((*binder).bindDropQueue) }
func (kindBinders) CreateConsumer(statements.Kind) bindFunc {
	return typed((*binder).bindCreateConsumer)
}
func (kindBinders) AlterConsumer(statements.Kind) bindFunc { return typed((*binder).bindAlterConsumer) }
func (kindBinders) DropConsumer(statements.Kind) bindFunc  { return typed((*binder).bindDropConsumer) }
func (kindBinders) CreateSchedule(statements.Kind) bindFunc {
	return typed((*binder).bindCreateSchedule)
}
func (kindBinders) AlterSchedule(statements.Kind) bindFunc     { return typed((*binder).bindAlterSchedule) }
func (kindBinders) DropSchedule(statements.Kind) bindFunc      { return typed((*binder).bindDropSchedule) }
func (kindBinders) CreateRole(statements.Kind) bindFunc        { return unbuilt }
func (kindBinders) DropRole(statements.Kind) bindFunc          { return unbuilt }
func (kindBinders) Grant(statements.Kind) bindFunc             { return unbuilt }
func (kindBinders) Revoke(statements.Kind) bindFunc            { return unbuilt }
func (kindBinders) CreateToken(statements.Kind) bindFunc       { return unbuilt }
func (kindBinders) DropToken(statements.Kind) bindFunc         { return unbuilt }
func (kindBinders) CreateTokenIssuer(statements.Kind) bindFunc { return unbuilt }
func (kindBinders) AlterTokenIssuer(statements.Kind) bindFunc  { return unbuilt }
func (kindBinders) DropTokenIssuer(statements.Kind) bindFunc   { return unbuilt }
func (kindBinders) StartJob(statements.Kind) bindFunc          { return typed((*binder).bindStartJob) }
func (kindBinders) PauseJob(statements.Kind) bindFunc          { return unbuilt }
func (kindBinders) ResumeJob(statements.Kind) bindFunc         { return unbuilt }
func (kindBinders) KillJob(statements.Kind) bindFunc           { return unbuilt }
func (kindBinders) PauseConsumer(statements.Kind) bindFunc     { return unbuilt }
func (kindBinders) ResumeConsumer(statements.Kind) bindFunc    { return unbuilt }
func (kindBinders) PauseQueue(statements.Kind) bindFunc        { return unbuilt }
func (kindBinders) ResumeQueue(statements.Kind) bindFunc       { return unbuilt }
func (kindBinders) PauseSchedule(statements.Kind) bindFunc     { return unbuilt }
func (kindBinders) ResumeSchedule(statements.Kind) bindFunc    { return unbuilt }
func (kindBinders) PauseOutbox(statements.Kind) bindFunc       { return unbuilt }
func (kindBinders) ResumeOutbox(statements.Kind) bindFunc      { return unbuilt }
func (kindBinders) DropOutbox(statements.Kind) bindFunc        { return typed((*binder).bindDropOutbox) }
func (kindBinders) KillQuery(statements.Kind) bindFunc         { return unbuilt }
func (kindBinders) AlterCluster(statements.Kind) bindFunc      { return unbuilt }
func (kindBinders) Begin(statements.Kind) bindFunc             { return unbuilt }
func (kindBinders) Commit(statements.Kind) bindFunc            { return unbuilt }
func (kindBinders) Rollback(statements.Kind) bindFunc          { return unbuilt }
func (kindBinders) ExtendOn(statements.Kind) bindFunc          { return unbuilt }
