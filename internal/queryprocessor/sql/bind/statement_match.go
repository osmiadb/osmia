package bind

import "fmt"

// StatementCases holds one handler for each Statement implementation.
// exhaustruct rejects a literal that omits a statement kind.
//
//exhaustruct:enforce
type StatementCases[R any] struct {
	Select            func(*Select) R
	Explain           func(*Explain) R
	Insert            func(*Insert) R
	Update            func(*Update) R
	Delete            func(*Delete) R
	TruncateTable     func(*TruncateTable) R
	SetAutoIncrement  func(*SetAutoIncrement) R
	PurgeTenant       func(*PurgeTenant) R
	FenceTenant       func(*FenceTenant) R
	UnfenceTenant     func(*UnfenceTenant) R
	CreateSchema      func(*CreateSchema) R
	DropSchema        func(*DropSchema) R
	CreateType        func(*CreateType) R
	DropType          func(*DropType) R
	CreateTable       func(*CreateTable) R
	DropTable         func(*DropTable) R
	AlterTable        func(*AlterTable) R
	DDLJobPlan        func(*DDLJobPlan) R
	CreateStream      func(*CreateStream) R
	AlterStream       func(*AlterStream) R
	DropStream        func(*DropStream) R
	TruncateStream    func(*TruncateStream) R
	CreateQueue       func(*CreateQueue) R
	TruncateQueue     func(*TruncateQueue) R
	Emit              func(*Emit) R
	Cancel            func(*Cancel) R
	TriggerSchedule   func(*TriggerSchedule) R
	Settle            func(*Settle) R
	InsertDeadLetters func(*InsertDeadLetters) R
	Redrive           func(*Redrive) R
	DeleteDeadLetters func(*DeleteDeadLetters) R
	SeekConsumer      func(*SeekConsumer) R
	CreateConsumer    func(*CreateConsumer) R
	AlterConsumer     func(*AlterConsumer) R
	DropConsumer      func(*DropConsumer) R
	CreateSchedule    func(*CreateSchedule) R
	AlterSchedule     func(*AlterSchedule) R
	DropSchedule      func(*DropSchedule) R
	CreateRole        func(*CreateRole) R
	DropRole          func(*DropRole) R
	GrantRole         func(*GrantRole) R
	RevokeRole        func(*RevokeRole) R
	GrantPrivileges   func(*GrantPrivileges) R
	RevokePrivileges  func(*RevokePrivileges) R
	CreateToken       func(*CreateToken) R
	AlterToken        func(*AlterToken) R
	DropToken         func(*DropToken) R
	CreateTokenIssuer func(*CreateTokenIssuer) R
	AlterTokenIssuer  func(*AlterTokenIssuer) R
	DropTokenIssuer   func(*DropTokenIssuer) R
	Nothing           func(*Nothing) R
}

// MatchStatement runs the handler in c matching s.
func MatchStatement[R any](s Statement, c StatementCases[R]) R {
	switch s := s.(type) {
	case *Select:
		return c.Select(s)
	case *Explain:
		return c.Explain(s)
	case *Insert:
		return c.Insert(s)
	case *Update:
		return c.Update(s)
	case *Delete:
		return c.Delete(s)
	case *TruncateTable:
		return c.TruncateTable(s)
	case *SetAutoIncrement:
		return c.SetAutoIncrement(s)
	case *PurgeTenant:
		return c.PurgeTenant(s)
	case *FenceTenant:
		return c.FenceTenant(s)
	case *UnfenceTenant:
		return c.UnfenceTenant(s)
	case *CreateSchema:
		return c.CreateSchema(s)
	case *DropSchema:
		return c.DropSchema(s)
	case *CreateType:
		return c.CreateType(s)
	case *DropType:
		return c.DropType(s)
	case *CreateTable:
		return c.CreateTable(s)
	case *DropTable:
		return c.DropTable(s)
	case *AlterTable:
		return c.AlterTable(s)
	case *DDLJobPlan:
		return c.DDLJobPlan(s)
	case *CreateStream:
		return c.CreateStream(s)
	case *AlterStream:
		return c.AlterStream(s)
	case *DropStream:
		return c.DropStream(s)
	case *TruncateStream:
		return c.TruncateStream(s)
	case *CreateQueue:
		return c.CreateQueue(s)
	case *TruncateQueue:
		return c.TruncateQueue(s)
	case *Emit:
		return c.Emit(s)
	case *Cancel:
		return c.Cancel(s)
	case *TriggerSchedule:
		return c.TriggerSchedule(s)
	case *Settle:
		return c.Settle(s)
	case *InsertDeadLetters:
		return c.InsertDeadLetters(s)
	case *Redrive:
		return c.Redrive(s)
	case *DeleteDeadLetters:
		return c.DeleteDeadLetters(s)
	case *SeekConsumer:
		return c.SeekConsumer(s)
	case *CreateConsumer:
		return c.CreateConsumer(s)
	case *AlterConsumer:
		return c.AlterConsumer(s)
	case *DropConsumer:
		return c.DropConsumer(s)
	case *CreateSchedule:
		return c.CreateSchedule(s)
	case *AlterSchedule:
		return c.AlterSchedule(s)
	case *DropSchedule:
		return c.DropSchedule(s)
	case *CreateRole:
		return c.CreateRole(s)
	case *DropRole:
		return c.DropRole(s)
	case *GrantRole:
		return c.GrantRole(s)
	case *RevokeRole:
		return c.RevokeRole(s)
	case *GrantPrivileges:
		return c.GrantPrivileges(s)
	case *RevokePrivileges:
		return c.RevokePrivileges(s)
	case *CreateToken:
		return c.CreateToken(s)
	case *AlterToken:
		return c.AlterToken(s)
	case *DropToken:
		return c.DropToken(s)
	case *CreateTokenIssuer:
		return c.CreateTokenIssuer(s)
	case *AlterTokenIssuer:
		return c.AlterTokenIssuer(s)
	case *DropTokenIssuer:
		return c.DropTokenIssuer(s)
	case *Nothing:
		return c.Nothing(s)
	default:
		panic(fmt.Sprintf("bind: unknown statement %T", s))
	}
}
