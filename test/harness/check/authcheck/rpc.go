package authcheck

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

// RPCCaller describes an authenticated caller's partition scope and expanded
// effective roles for RPC authorization oracle checks.
type RPCCaller struct {
	Scope authz.Scope
	Roles []authz.RoleName
}

func (c RPCCaller) hasAdmin() bool {
	return slices.Contains(c.Roles, authz.RoleAdmin())
}

func (c RPCCaller) checkTenantEntry(tn opt.Val[tenant.Key], allows GrantFunc) bool {
	req, hasReq := tn.Get()
	if bound, isBound := c.Scope.Tenant(); isBound {
		return hasReq && req == bound
	}
	if !c.Scope.IsUnbound() {
		return false
	}
	if !hasReq {
		return true
	}
	if c.hasAdmin() {
		return true
	}
	return allows != nil && allows(c.Roles, authz.RequiredPrivilege{
		Privilege: authz.PrivAnyTenant,
		Target:    authz.TenantTypeTarget(req.TypeID()),
	})
}

func (c RPCCaller) checkPriv(req authz.RequiredPrivilege, allows GrantFunc) bool {
	if !req.Privilege.Valid() || !req.Target.Valid() {
		return false
	}
	if c.hasAdmin() {
		return true
	}
	return allows != nil && allows(c.Roles, req)
}

// ControlOp is the sealed set of operational Control RPC operations.
type ControlOp interface {
	acceptControlOp(controlOpVisitor)
}

type controlOpVisitor interface {
	pauseTarget(PauseTargetOp)
	pauseOutbox(PauseOutboxOp)
	resumeOutbox(ResumeOutboxOp)
	pauseBackground(PauseBackgroundOp)
	resumeBackground(ResumeBackgroundOp)
	dropOutboxGlobal(DropOutboxGlobalOp)
	dropOutboxTenant(DropOutboxTenantOp)
}

// PauseTargetOp models PAUSE or RESUME on a Consumer, Queue, or Schedule.
type PauseTargetOp struct {
	Target authz.PrivilegeTarget
}

// PauseOutboxOp models PAUSE OUTBOX.
type PauseOutboxOp struct{}

// ResumeOutboxOp models RESUME OUTBOX.
type ResumeOutboxOp struct{}

// PauseBackgroundOp models PAUSE BACKGROUND.
type PauseBackgroundOp struct{}

// ResumeBackgroundOp models RESUME BACKGROUND.
type ResumeBackgroundOp struct{}

// DropOutboxGlobalOp models DROP OUTBOX { FROM | TO } GLOBAL.
type DropOutboxGlobalOp struct{}

// DropOutboxTenantOp models DROP OUTBOX { FROM | TO } TENANT <type> <expr>.
type DropOutboxTenantOp struct {
	TenantType ids.TenantTypeID
}

func (o PauseTargetOp) acceptControlOp(v controlOpVisitor)      { v.pauseTarget(o) }
func (o PauseOutboxOp) acceptControlOp(v controlOpVisitor)      { v.pauseOutbox(o) }
func (o ResumeOutboxOp) acceptControlOp(v controlOpVisitor)     { v.resumeOutbox(o) }
func (o PauseBackgroundOp) acceptControlOp(v controlOpVisitor)  { v.pauseBackground(o) }
func (o ResumeBackgroundOp) acceptControlOp(v controlOpVisitor) { v.resumeBackground(o) }
func (o DropOutboxGlobalOp) acceptControlOp(v controlOpVisitor) { v.dropOutboxGlobal(o) }
func (o DropOutboxTenantOp) acceptControlOp(v controlOpVisitor) { v.dropOutboxTenant(o) }

// ControlOpCases handles every ControlOp variant.
//
//exhaustruct:enforce
type ControlOpCases[R any] struct {
	PauseTarget      func(PauseTargetOp) R
	PauseOutbox      func(PauseOutboxOp) R
	ResumeOutbox     func(ResumeOutboxOp) R
	PauseBackground  func(PauseBackgroundOp) R
	ResumeBackground func(ResumeBackgroundOp) R
	DropOutboxGlobal func(DropOutboxGlobalOp) R
	DropOutboxTenant func(DropOutboxTenantOp) R
}

type controlOpMatcher[R any] struct {
	cases ControlOpCases[R]
	out   R
}

func (m *controlOpMatcher[R]) pauseTarget(o PauseTargetOp)   { m.out = m.cases.PauseTarget(o) }
func (m *controlOpMatcher[R]) pauseOutbox(o PauseOutboxOp)   { m.out = m.cases.PauseOutbox(o) }
func (m *controlOpMatcher[R]) resumeOutbox(o ResumeOutboxOp) { m.out = m.cases.ResumeOutbox(o) }
func (m *controlOpMatcher[R]) pauseBackground(o PauseBackgroundOp) {
	m.out = m.cases.PauseBackground(o)
}
func (m *controlOpMatcher[R]) resumeBackground(o ResumeBackgroundOp) {
	m.out = m.cases.ResumeBackground(o)
}
func (m *controlOpMatcher[R]) dropOutboxGlobal(o DropOutboxGlobalOp) {
	m.out = m.cases.DropOutboxGlobal(o)
}
func (m *controlOpMatcher[R]) dropOutboxTenant(o DropOutboxTenantOp) {
	m.out = m.cases.DropOutboxTenant(o)
}

// MatchControlOp dispatches exhaustively over op.
func MatchControlOp[R any](op ControlOp, cases ControlOpCases[R]) R {
	m := &controlOpMatcher[R]{cases: cases}
	op.acceptControlOp(m)
	return m.out
}

// CheckControl reports whether caller is authorized to execute op under Scope
// intersected with Role privileges.
func CheckControl(caller RPCCaller, op ControlOp, allows GrantFunc) bool {
	if !caller.Scope.IsUnbound() || op == nil {
		return false
	}
	return MatchControlOp(op, ControlOpCases[bool]{
		PauseTarget: func(o PauseTargetOp) bool {
			return caller.checkPriv(authz.RequiredPrivilege{
				Privilege: authz.PrivPause,
				Target:    o.Target,
			}, allows)
		},
		PauseOutbox:      func(PauseOutboxOp) bool { return caller.hasAdmin() },
		ResumeOutbox:     func(ResumeOutboxOp) bool { return caller.hasAdmin() },
		PauseBackground:  func(PauseBackgroundOp) bool { return caller.hasAdmin() },
		ResumeBackground: func(ResumeBackgroundOp) bool { return caller.hasAdmin() },
		DropOutboxGlobal: func(DropOutboxGlobalOp) bool { return caller.hasAdmin() },
		DropOutboxTenant: func(o DropOutboxTenantOp) bool {
			if caller.hasAdmin() {
				return true
			}
			tt := authz.TenantTypeTarget(o.TenantType)
			return caller.checkPriv(authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: tt}, allows) &&
				caller.checkPriv(authz.RequiredPrivilege{Privilege: authz.PrivPurge, Target: tt}, allows)
		},
	})
}

// ConsumeOp models a Consume subscription request. TargetTenantType is set
// when the subscribed Consumer or Queue has a TENANT KEY.
type ConsumeOp struct {
	Target           authz.PrivilegeTarget
	TargetTenantType opt.Val[ids.TenantTypeID]
	Tenant           opt.Val[tenant.Key]
}

// CheckConsume reports whether caller is authorized to open op.
func CheckConsume(caller RPCCaller, op ConsumeOp, allows GrantFunc) bool {
	if !caller.checkTenantEntry(op.Tenant, allows) {
		return false
	}
	if _, hasReq := op.Tenant.Get(); !hasReq {
		if tt, isTenanted := op.TargetTenantType.Get(); isTenanted {
			if !caller.checkPriv(authz.RequiredPrivilege{
				Privilege: authz.PrivAnyTenant,
				Target:    authz.TenantTypeTarget(tt),
			}, allows) {
				return false
			}
		}
	}
	return caller.checkPriv(authz.RequiredPrivilege{
		Privilege: authz.PrivConsume,
		Target:    op.Target,
		Tenant:    op.Tenant,
	}, allows)
}

// ExtendKind identifies the lease extended by an Extend RPC.
type ExtendKind uint8

const (
	ExtendDelivery ExtendKind = iota + 1
	ExtendScheduled
)

// ExtendOp models an Extend RPC request.
type ExtendOp struct {
	Kind   ExtendKind
	Target authz.PrivilegeTarget
	Tenant opt.Val[tenant.Key]
}

// CheckExtend reports whether caller is authorized to execute op.
func CheckExtend(caller RPCCaller, op ExtendOp, allows GrantFunc) bool {
	if !caller.checkTenantEntry(op.Tenant, allows) {
		return false
	}
	var priv authz.Privilege
	switch op.Kind {
	case ExtendDelivery:
		priv = authz.PrivConsume
	case ExtendScheduled:
		priv = authz.PrivEmit
	default:
		return false
	}
	return caller.checkPriv(authz.RequiredPrivilege{
		Privilege: priv,
		Target:    op.Target,
		Tenant:    op.Tenant,
	}, allows)
}

// VerifyRPCObservation records an authorization violation in findings when the
// observed authorization decision disagrees with the oracle expectation.
func VerifyRPCObservation(findings *checkcore.Findings, opID uint64, label string, wantAllowed, gotAllowed bool) {
	if findings == nil || wantAllowed == gotAllowed {
		return
	}
	findings.AddViolation("authorization", "operation %d (%s): authorized=%t, want %t", opID, label, gotAllowed, wantAllowed)
}
