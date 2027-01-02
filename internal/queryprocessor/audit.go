package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/pendingaudit"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// PendingAudits tracks audit lines awaiting State Machine apply confirmation
// after a commit returns an Unknown answer.
type PendingAudits = pendingaudit.Queue

// NewPendingAudits returns an empty PendingAudits queue.
func NewPendingAudits() *PendingAudits { return pendingaudit.New() }

type auditMode uint8

const (
	auditNone auditMode = iota
	auditDDL
	auditShape
	auditStartJob
)

var statementAuditModes = statements.NewTable(statements.Cases[auditMode]{
	Select:                 auditNone,
	Explain:                auditNone,
	Insert:                 auditNone,
	Update:                 auditNone,
	Delete:                 auditNone,
	TruncateTable:          auditNone,
	SetAutoIncrement:       auditNone,
	Emit:                   auditNone,
	Cancel:                 auditNone,
	Ack:                    auditNone,
	Nak:                    auditNone,
	Defer:                  auditNone,
	Term:                   auditNone,
	InsertIntoDeadLetters:  auditNone,
	RedriveFromDeadLetters: auditNone,
	DeleteFromDeadLetters:  auditNone,
	TruncateEvent:          auditNone,
	TruncateStream:         auditNone,
	TruncateQueue:          auditNone,
	TriggerSchedule:        auditNone,
	PurgeTenant:            auditShape,
	FenceTenant:            auditShape,
	UnfenceTenant:          auditShape,
	CreateSchema:           auditDDL,
	DropSchema:             auditDDL,
	CreateType:             auditDDL,
	DropType:               auditDDL,
	CreateTable:            auditDDL,
	AlterTable:             auditDDL,
	DropTable:              auditDDL,
	CreateEvent:            auditDDL,
	AlterEvent:             auditDDL,
	DropEvent:              auditDDL,
	CreateStream:           auditDDL,
	AlterStream:            auditDDL,
	DropStream:             auditDDL,
	CreateQueue:            auditDDL,
	AlterQueue:             auditDDL,
	DropQueue:              auditDDL,
	CreateConsumer:         auditDDL,
	AlterConsumer:          auditDDL,
	DropConsumer:           auditDDL,
	CreateSchedule:         auditDDL,
	AlterSchedule:          auditDDL,
	DropSchedule:           auditDDL,
	CreateRole:             auditDDL,
	DropRole:               auditDDL,
	Grant:                  auditDDL,
	Revoke:                 auditDDL,
	CreateToken:            auditDDL,
	AlterToken:             auditDDL,
	DropToken:              auditDDL,
	CreateTokenIssuer:      auditDDL,
	AlterTokenIssuer:       auditDDL,
	DropTokenIssuer:        auditDDL,
	StartJob:               auditStartJob,
	PauseJob:               auditShape,
	ResumeJob:              auditShape,
	KillJob:                auditShape,
	PauseConsumer:          auditShape,
	ResumeConsumer:         auditShape,
	PauseQueue:             auditShape,
	ResumeQueue:            auditShape,
	PauseSchedule:          auditShape,
	ResumeSchedule:         auditShape,
	PauseOutbox:            auditShape,
	ResumeOutbox:           auditShape,
	PauseBackground:        auditShape,
	ResumeBackground:       auditShape,
	DropOutbox:             auditShape,
	KillQuery:              auditShape,
	KillWatch:              auditShape,
	AlterCluster:           auditShape,
	Begin:                  auditNone,
	Commit:                 auditNone,
	Rollback:               auditNone,
})

func buildAuditEntry(parsed *syntax.Parsed, tn tenant.Key, tenantType opt.Val[dberr.Ident]) (interactive.AuditEntry, bool) {
	if parsed == nil || parsed.Statement == nil {
		return interactive.AuditEntry{}, false
	}
	var norm syntax.NormalizedSQL
	switch statementAuditModes.Get(parsed.Statement.Kind()) {
	case auditNone:
		return interactive.AuditEntry{}, false
	case auditDDL, auditStartJob:
		norm = syntax.NormalizeAuditDDL(parsed)
	case auditShape:
		norm = syntax.StatementShape(parsed)
	default:
		return interactive.AuditEntry{}, false
	}
	return interactive.AuditEntry{
		Statement:  dberr.Sprintf("%s", dberr.IdentOf(norm)),
		Tenant:     tn,
		TenantType: tenantType,
	}, true
}

func resolveTenantTypeIdent(p *Processor, tn tenant.Key) (opt.Val[dberr.Ident], error) {
	if _, ok := tn.Get(); !ok {
		return opt.None[dberr.Ident](), nil
	}
	id, err := p.tenantTypeName(tn.TypeID())
	if err != nil {
		return opt.None[dberr.Ident](), err
	}
	return opt.Some(id), nil
}

func buildBatchAudit(p *Processor, parsed []*syntax.Parsed, tn tenant.Key) ([]interactive.AuditEntry, error) {
	var tenantType opt.Val[dberr.Ident]
	loaded := false
	var out []interactive.AuditEntry
	for _, ps := range parsed {
		if ps == nil || ps.Statement == nil || statementAuditModes.Get(ps.Statement.Kind()) == auditNone {
			continue
		}
		if !loaded {
			tt, err := resolveTenantTypeIdent(p, tn)
			if err != nil {
				return nil, err
			}
			tenantType = tt
			loaded = true
		}
		if entry, ok := buildAuditEntry(ps, tn, tenantType); ok {
			out = append(out, entry)
		}
	}
	return out, nil
}

func emitAuditLines(ctx context.Context, logger *logging.Logger, principal authz.Principal, roles []authz.RoleName, entries []interactive.AuditEntry) {
	if logger == nil || len(entries) == 0 {
		return
	}
	auditCtx := context.WithoutCancel(ctx)
	traceID := dberr.Const("")
	if id, ok := logging.TraceIDMsg(ctx); ok {
		traceID = id
	}
	roleMsgs := make([]dberr.Msg, 0, len(roles))
	for _, r := range roles {
		roleMsgs = append(roleMsgs, dberr.Sprintf("%s", dberr.IdentOf(r)))
	}
	var tokenNameMsg *dberr.Msg
	if tn, ok := principal.TokenName().Get(); ok {
		m := dberr.Sprintf("%s", dberr.IdentOf(tn))
		tokenNameMsg = &m
	}
	var issuerNameMsg *dberr.Msg
	if iss, ok := principal.IssuerName().Get(); ok {
		m := dberr.Sprintf("%s", dberr.IdentOf(iss))
		issuerNameMsg = &m
	}
	var subjectMsg *dberr.Msg
	if sub, ok := principal.Subject().Get(); ok {
		m := dberr.Sprintf("%s", dberr.IdentOf(sub.ForAudit()))
		subjectMsg = &m
	}
	for _, e := range entries {
		var tenantTypeMsg, tenantMsg, shardIDMsg *dberr.Msg
		var countPtr *uint64
		if tt, ok := e.TenantType.Get(); ok {
			m := dberr.Sprintf("%s", tt)
			tenantTypeMsg = &m
		}
		if _, ok := e.Tenant.Get(); ok {
			m := dberr.Sprintf("%s", dberr.IdentOf(e.Tenant))
			tenantMsg = &m
		}
		if sid, ok := e.ShardID.Get(); ok {
			if sn, valid := shardmap.ShardNameOf(sid); valid {
				m := dberr.Sprintf("%s", dberr.IdentOf(sn))
				shardIDMsg = &m
			}
		}
		if c, ok := e.Count.Get(); ok {
			countVal := c
			countPtr = &countVal
		}
		var queryIDPtr *dberr.Msg
		if qid, ok := e.QueryID.Get(); ok {
			m := dberr.Sprintf("%s", dberr.IdentOf(qid))
			queryIDPtr = &m
		}
		var watchIDPtr *dberr.Msg
		if wid, ok := e.WatchID.Get(); ok {
			m := dberr.Sprintf("%s", dberr.IdentOf(wid))
			watchIDPtr = &m
		}
		var jobIDPtr *dberr.Msg
		if jid, ok := e.JobID.Get(); ok {
			m := dberr.Sprintf("%s", dberr.IdentOf(jid))
			jobIDPtr = &m
		}
		logger.Log(auditCtx, events.Audit(
			e.Statement,
			roleMsgs,
			tokenNameMsg,
			issuerNameMsg,
			subjectMsg,
			traceID,
			tenantTypeMsg,
			tenantMsg,
			shardIDMsg,
			countPtr,
			queryIDPtr,
			watchIDPtr,
			jobIDPtr,
		))
	}
}

func emitDropOutboxAuditLines(ctx context.Context, p *Processor, parsed *syntax.Parsed, d OutboxDrop, tenantType opt.Val[dberr.Ident], counts []ShardDiscardCount, principal authz.Principal, roles []authz.RoleName) {
	if p.logger == nil || len(counts) == 0 {
		return
	}
	agg := make(map[ids.ShardID]uint64, len(counts))
	var order []ids.ShardID
	for _, c := range counts {
		if c.Count == 0 {
			continue
		}
		if _, seen := agg[c.ShardID]; !seen {
			order = append(order, c.ShardID)
		}
		agg[c.ShardID] += c.Count
	}
	if len(order) == 0 {
		return
	}
	shape := dberr.Sprintf("%s", dberr.IdentOf(syntax.StatementShape(parsed)))
	entries := make([]interactive.AuditEntry, 0, len(order))
	for _, sid := range order {
		entries = append(entries, interactive.AuditEntry{
			Statement:  shape,
			Tenant:     d.TenantKey,
			TenantType: tenantType,
			ShardID:    opt.Some(sid),
			Count:      opt.Some(agg[sid]),
		})
	}
	emitAuditLines(ctx, p.logger, principal, roles, entries)
	testport.Scene(testport.AuthDropOutboxAudited)
}
