package consumercheck

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// hasUnknownSettle reports whether settles holds an unused unknown-outcome
// lone settlement of action for the delivery (ev, token).
func hasUnknownSettle(settles map[deliveryKey][]*settleAct, ev cevent, token uint64, action string) bool {
	return slices.ContainsFunc(settles[deliveryKey{ev: ev, token: token}], func(a *settleAct) bool {
		return a.unknown && !a.used && a.action == action
	})
}

var settleActionNames = statements.NewTable(statements.Cases[string]{
	Select:                 history.SettleTerm,
	Explain:                history.SettleTerm,
	Insert:                 history.SettleTerm,
	Update:                 history.SettleTerm,
	Delete:                 history.SettleTerm,
	TruncateTable:          history.SettleTerm,
	SetAutoIncrement:       history.SettleTerm,
	Emit:                   history.SettleTerm,
	Cancel:                 history.SettleTerm,
	Ack:                    history.SettleAck,
	Nak:                    history.SettleNak,
	Defer:                  history.SettleDefer,
	Term:                   history.SettleTerm,
	InsertIntoDeadLetters:  history.SettleTerm,
	RedriveFromDeadLetters: history.SettleTerm,
	DeleteFromDeadLetters:  history.SettleTerm,
	TruncateEvent:          history.SettleTerm,
	TruncateStream:         history.SettleTerm,
	TruncateQueue:          history.SettleTerm,
	TriggerSchedule:        history.SettleTerm,
	PurgeTenant:            history.SettleTerm,
	FenceTenant:            history.SettleTerm,
	UnfenceTenant:          history.SettleTerm,
	CreateSchema:           history.SettleTerm,
	DropSchema:             history.SettleTerm,
	CreateType:             history.SettleTerm,
	DropType:               history.SettleTerm,
	CreateTable:            history.SettleTerm,
	AlterTable:             history.SettleTerm,
	DropTable:              history.SettleTerm,
	CreateEvent:            history.SettleTerm,
	AlterEvent:             history.SettleTerm,
	DropEvent:              history.SettleTerm,
	CreateStream:           history.SettleTerm,
	AlterStream:            history.SettleTerm,
	DropStream:             history.SettleTerm,
	CreateQueue:            history.SettleTerm,
	AlterQueue:             history.SettleTerm,
	DropQueue:              history.SettleTerm,
	CreateConsumer:         history.SettleTerm,
	AlterConsumer:          history.SettleTerm,
	DropConsumer:           history.SettleTerm,
	CreateSchedule:         history.SettleTerm,
	AlterSchedule:          history.SettleTerm,
	DropSchedule:           history.SettleTerm,
	CreateRole:             history.SettleTerm,
	DropRole:               history.SettleTerm,
	Grant:                  history.SettleTerm,
	Revoke:                 history.SettleTerm,
	CreateToken:            history.SettleTerm,
	AlterToken:             history.SettleTerm,
	DropToken:              history.SettleTerm,
	CreateTokenIssuer:      history.SettleTerm,
	AlterTokenIssuer:       history.SettleTerm,
	DropTokenIssuer:        history.SettleTerm,
	StartJob:               history.SettleTerm,
	PauseJob:               history.SettleTerm,
	ResumeJob:              history.SettleTerm,
	KillJob:                history.SettleTerm,
	PauseConsumer:          history.SettleTerm,
	ResumeConsumer:         history.SettleTerm,
	PauseQueue:             history.SettleTerm,
	ResumeQueue:            history.SettleTerm,
	PauseSchedule:          history.SettleTerm,
	ResumeSchedule:         history.SettleTerm,
	PauseOutbox:            history.SettleTerm,
	ResumeOutbox:           history.SettleTerm,
	PauseBackground:        history.SettleTerm,
	ResumeBackground:       history.SettleTerm,
	DropOutbox:             history.SettleTerm,
	KillQuery:              history.SettleTerm,
	KillWatch:              history.SettleTerm,
	AlterCluster:           history.SettleTerm,
	Begin:                  history.SettleTerm,
	Commit:                 history.SettleTerm,
	Rollback:               history.SettleTerm,
})
