package bind

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// DiskFullClass classifies a bound statement for DISK_FULL admission.
// The zero value is DiskFullRejectClient so unclassified statements fail closed.
type DiskFullClass uint8

const (
	// DiskFullRejectClient rejects the statement with DISK_FULL while disk
	// space is below the write-stop threshold.
	DiskFullRejectClient DiskFullClass = iota
	// DiskFullAdmitClient admits the statement in data-plane transactions
	// (ExecuteTx and interactive Transaction) while disk space is full.
	DiskFullAdmitClient
	// DiskFullAdmitPurge admits PURGE TENANT [FORCE] in data-plane
	// transactions and permits pairing it with FENCE TENANT while full.
	DiskFullAdmitPurge
	// DiskFullAdmitFence admits FENCE TENANT [REPLACE|FORCE] standalone or
	// paired solely with PURGE TENANT [FORCE] and an optional trailing
	// UNFENCE TENANT [FORCE].
	DiskFullAdmitFence
	// DiskFullAdmitUnfence admits UNFENCE TENANT [FORCE] when every other step
	// in the transaction is exempt while full.
	DiskFullAdmitUnfence
	// DiskFullAdmitCatalogDrop admits DROP DDL statements in ExecuteCatalogTx
	// while full.
	DiskFullAdmitCatalogDrop
)

// ClassifyStatement returns the DISK_FULL admission class of s via an
// exhaustive dispatch over all bound Statement variants.
func ClassifyStatement(s Statement) DiskFullClass {
	if s == nil {
		return DiskFullRejectClient
	}
	return MatchStatement(s, StatementCases[DiskFullClass]{
		Select:            func(*Select) DiskFullClass { return DiskFullAdmitClient },
		Explain:           func(*Explain) DiskFullClass { return DiskFullAdmitClient },
		Insert:            func(*Insert) DiskFullClass { return DiskFullRejectClient },
		Update:            func(*Update) DiskFullClass { return DiskFullRejectClient },
		Delete:            func(*Delete) DiskFullClass { return DiskFullRejectClient },
		TruncateTable:     func(*TruncateTable) DiskFullClass { return DiskFullAdmitClient },
		SetAutoIncrement:  func(*SetAutoIncrement) DiskFullClass { return DiskFullRejectClient },
		PurgeTenant:       func(*PurgeTenant) DiskFullClass { return DiskFullAdmitPurge },
		FenceTenant:       func(*FenceTenant) DiskFullClass { return DiskFullAdmitFence },
		UnfenceTenant:     func(*UnfenceTenant) DiskFullClass { return DiskFullAdmitUnfence },
		CreateSchema:      func(*CreateSchema) DiskFullClass { return DiskFullRejectClient },
		DropSchema:        func(*DropSchema) DiskFullClass { return DiskFullAdmitCatalogDrop },
		CreateType:        func(*CreateType) DiskFullClass { return DiskFullRejectClient },
		DropType:          func(*DropType) DiskFullClass { return DiskFullAdmitCatalogDrop },
		CreateTable:       func(*CreateTable) DiskFullClass { return DiskFullRejectClient },
		DropTable:         func(*DropTable) DiskFullClass { return DiskFullAdmitCatalogDrop },
		AlterTable:        func(*AlterTable) DiskFullClass { return DiskFullRejectClient },
		DDLJobPlan:        func(*DDLJobPlan) DiskFullClass { return DiskFullRejectClient },
		CreateEvent:       func(*CreateEvent) DiskFullClass { return DiskFullRejectClient },
		AlterEvent:        func(*AlterEvent) DiskFullClass { return DiskFullRejectClient },
		DropEvent:         func(*DropEvent) DiskFullClass { return DiskFullAdmitCatalogDrop },
		TruncateEvent:     func(*TruncateEvent) DiskFullClass { return DiskFullAdmitClient },
		EmitEvent:         func(*EmitEvent) DiskFullClass { return DiskFullRejectClient },
		CreateStream:      func(*CreateStream) DiskFullClass { return DiskFullRejectClient },
		AlterStream:       func(*AlterStream) DiskFullClass { return DiskFullRejectClient },
		DropStream:        func(*DropStream) DiskFullClass { return DiskFullAdmitCatalogDrop },
		TruncateStream:    func(*TruncateStream) DiskFullClass { return DiskFullAdmitClient },
		CreateQueue:       func(*CreateQueue) DiskFullClass { return DiskFullRejectClient },
		TruncateQueue:     func(*TruncateQueue) DiskFullClass { return DiskFullAdmitClient },
		Emit:              func(*Emit) DiskFullClass { return DiskFullRejectClient },
		Cancel:            func(*Cancel) DiskFullClass { return DiskFullAdmitClient },
		TriggerSchedule:   func(*TriggerSchedule) DiskFullClass { return DiskFullRejectClient },
		Settle:            func(*Settle) DiskFullClass { return DiskFullAdmitClient },
		InsertDeadLetters: func(*InsertDeadLetters) DiskFullClass { return DiskFullRejectClient },
		Redrive:           func(*Redrive) DiskFullClass { return DiskFullRejectClient },
		DeleteDeadLetters: func(*DeleteDeadLetters) DiskFullClass { return DiskFullRejectClient },
		CreateConsumer:    func(*CreateConsumer) DiskFullClass { return DiskFullRejectClient },
		AlterConsumer:     func(*AlterConsumer) DiskFullClass { return DiskFullRejectClient },
		DropConsumer:      func(*DropConsumer) DiskFullClass { return DiskFullAdmitCatalogDrop },
		CreateSchedule:    func(*CreateSchedule) DiskFullClass { return DiskFullRejectClient },
		AlterSchedule:     func(*AlterSchedule) DiskFullClass { return DiskFullRejectClient },
		DropSchedule:      func(*DropSchedule) DiskFullClass { return DiskFullAdmitCatalogDrop },
		CreateRole:        func(*CreateRole) DiskFullClass { return DiskFullRejectClient },
		DropRole:          func(*DropRole) DiskFullClass { return DiskFullRejectClient },
		GrantRole:         func(*GrantRole) DiskFullClass { return DiskFullRejectClient },
		RevokeRole:        func(*RevokeRole) DiskFullClass { return DiskFullRejectClient },
		GrantPrivileges:   func(*GrantPrivileges) DiskFullClass { return DiskFullRejectClient },
		RevokePrivileges:  func(*RevokePrivileges) DiskFullClass { return DiskFullRejectClient },
		CreateToken:       func(*CreateToken) DiskFullClass { return DiskFullRejectClient },
		AlterToken:        func(*AlterToken) DiskFullClass { return DiskFullRejectClient },
		DropToken:         func(*DropToken) DiskFullClass { return DiskFullRejectClient },
		CreateTokenIssuer: func(*CreateTokenIssuer) DiskFullClass { return DiskFullRejectClient },
		AlterTokenIssuer:  func(*AlterTokenIssuer) DiskFullClass { return DiskFullRejectClient },
		DropTokenIssuer:   func(*DropTokenIssuer) DiskFullClass { return DiskFullRejectClient },
		Nothing:           func(s *Nothing) DiskFullClass { return nothingDiskFullClasses.Get(s.Kind) },
	})
}

var nothingDiskFullClasses = statements.NewTable(statements.Cases[DiskFullClass]{
	Select:                 DiskFullRejectClient,
	Explain:                DiskFullRejectClient,
	Insert:                 DiskFullRejectClient,
	Update:                 DiskFullRejectClient,
	Delete:                 DiskFullRejectClient,
	TruncateTable:          DiskFullRejectClient,
	SetAutoIncrement:       DiskFullRejectClient,
	Emit:                   DiskFullRejectClient,
	Cancel:                 DiskFullRejectClient,
	Ack:                    DiskFullRejectClient,
	Nak:                    DiskFullRejectClient,
	Defer:                  DiskFullRejectClient,
	Term:                   DiskFullRejectClient,
	InsertIntoDeadLetters:  DiskFullRejectClient,
	RedriveFromDeadLetters: DiskFullRejectClient,
	DeleteFromDeadLetters:  DiskFullRejectClient,
	TruncateEvent:          DiskFullRejectClient,
	TruncateStream:         DiskFullRejectClient,
	TruncateQueue:          DiskFullRejectClient,
	TriggerSchedule:        DiskFullRejectClient,
	PurgeTenant:            DiskFullRejectClient,
	FenceTenant:            DiskFullRejectClient,
	UnfenceTenant:          DiskFullRejectClient,
	CreateSchema:           DiskFullRejectClient,
	DropSchema:             DiskFullAdmitCatalogDrop,
	CreateType:             DiskFullRejectClient,
	DropType:               DiskFullAdmitCatalogDrop,
	CreateTable:            DiskFullRejectClient,
	AlterTable:             DiskFullRejectClient,
	DropTable:              DiskFullAdmitCatalogDrop,
	CreateEvent:            DiskFullRejectClient,
	AlterEvent:             DiskFullRejectClient,
	DropEvent:              DiskFullAdmitCatalogDrop,
	CreateStream:           DiskFullRejectClient,
	AlterStream:            DiskFullRejectClient,
	DropStream:             DiskFullAdmitCatalogDrop,
	CreateQueue:            DiskFullRejectClient,
	AlterQueue:             DiskFullRejectClient,
	DropQueue:              DiskFullAdmitCatalogDrop,
	CreateConsumer:         DiskFullRejectClient,
	AlterConsumer:          DiskFullRejectClient,
	DropConsumer:           DiskFullAdmitCatalogDrop,
	CreateSchedule:         DiskFullRejectClient,
	AlterSchedule:          DiskFullRejectClient,
	DropSchedule:           DiskFullAdmitCatalogDrop,
	CreateRole:             DiskFullRejectClient,
	DropRole:               DiskFullRejectClient,
	Grant:                  DiskFullRejectClient,
	Revoke:                 DiskFullRejectClient,
	CreateToken:            DiskFullRejectClient,
	AlterToken:             DiskFullRejectClient,
	DropToken:              DiskFullRejectClient,
	CreateTokenIssuer:      DiskFullRejectClient,
	AlterTokenIssuer:       DiskFullRejectClient,
	DropTokenIssuer:        DiskFullRejectClient,
	StartJob:               DiskFullRejectClient,
	PauseJob:               DiskFullRejectClient,
	ResumeJob:              DiskFullRejectClient,
	KillJob:                DiskFullRejectClient,
	PauseConsumer:          DiskFullRejectClient,
	ResumeConsumer:         DiskFullRejectClient,
	PauseQueue:             DiskFullRejectClient,
	ResumeQueue:            DiskFullRejectClient,
	PauseSchedule:          DiskFullRejectClient,
	ResumeSchedule:         DiskFullRejectClient,
	PauseOutbox:            DiskFullRejectClient,
	ResumeOutbox:           DiskFullRejectClient,
	PauseBackground:        DiskFullRejectClient,
	ResumeBackground:       DiskFullRejectClient,
	DropOutbox:             DiskFullRejectClient,
	KillQuery:              DiskFullAdmitClient,
	KillWatch:              DiskFullAdmitClient,
	AlterCluster:           DiskFullRejectClient,
	Begin:                  DiskFullRejectClient,
	Commit:                 DiskFullRejectClient,
	Rollback:               DiskFullRejectClient,
})
