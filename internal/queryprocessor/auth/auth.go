// Package auth implements live credential verification, bearer token
// authentication, authorization checks, and unforgeable RPC capability tokens.
//
// # Invariants
//
//   - Every RPC capability carries an unexported minted marker set only by the
//     Authorize* constructors in this package. Zero-value capabilities fail
//     Check immediately.
//   - Authentication failure causes are carried only on *AuthFailureError for
//     metrics accounting; client-visible error text never carries a cause or
//     any byte of the submitted credential.
//   - AuthenticateBearer compares the computed static token digest with
//     subtle.ConstantTimeCompare against a 32-byte zero digest when lookup
//     misses so miss and hit paths execute the same comparison.
//   - Authorization checks fail closed when the principal is invalid or the
//     snapshot is nil.
package auth

import (
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// AuthFailureError wraps a client-safe UNAUTHENTICATED error with the
// specific cause recorded in metrics.
type AuthFailureError struct {
	Cause authfailures.Item
	Err   error
}

func (e *AuthFailureError) Error() string { return e.Err.Error() }

func (e *AuthFailureError) Unwrap() error { return e.Err }

func newAuthFailure(cause authfailures.Item) *AuthFailureError {
	return &AuthFailureError{
		Cause: cause,
		Err:   dberr.New(reasons.Unauthenticated, "authentication failed"),
	}
}

func denied(msg dberr.ConstMsg) error {
	return dberr.NewMsg(reasons.PermissionDenied, dberr.Const(msg))
}

func invalidRequest(msg dberr.ConstMsg) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Const(msg))
}

// VerifyLiveCredential checks that p remains valid against snap at now.
func VerifyLiveCredential(p authz.Principal, now time.Time, snap authz.Snapshot) error {
	if !p.Valid() || snap == nil {
		return newAuthFailure(authfailures.TokenMissing)
	}
	if p.IsLoopback() {
		if snap.AuthEnabled() {
			return newAuthFailure(authfailures.TokenMissing)
		}
		return nil
	}
	cred, ok := p.Credential().Get()
	if !ok {
		return newAuthFailure(authfailures.TokenMissing)
	}
	return cred.Match(authz.CredentialCases[error]{
		StaticToken: func(s authz.StaticTokenCredential) error {
			entry, found := snap.TokenByID(s.ID)
			if !found || entry.Generation != s.Generation {
				return newAuthFailure(authfailures.TokenUnknown)
			}
			if exp, hasExp := entry.ExpiresAt.Get(); hasExp && !now.Before(exp) {
				return newAuthFailure(authfailures.TokenExpired)
			}
			return nil
		},
		JWT: func(authz.JWTCredential) error {
			if p.Expired(now) {
				return newAuthFailure(authfailures.JwtExpired)
			}
			return nil
		},
	})
}

func checkPrincipalSnapshot(p authz.Principal, snap authz.Snapshot) error {
	if !p.Valid() {
		return newAuthFailure(authfailures.TokenMissing)
	}
	if snap == nil {
		return denied("authorization snapshot is unavailable")
	}
	return nil
}

func checkUnbound(p authz.Principal) error {
	if !p.Scope().IsUnbound() {
		return denied("tenant-scoped credential cannot perform this operation")
	}
	return nil
}

func checkTenantEntry(p authz.Principal, tn tenant.Key, snap authz.Snapshot, allowLifecycle bool) error {
	bound, isBound := p.Scope().Tenant()
	reqID, hasReq := tn.Get()
	if isBound {
		if !hasReq || tn != bound {
			return denied("credential is not authorized for the requested tenant")
		}
		return nil
	}
	if !p.Scope().IsUnbound() {
		return denied("credential scope is invalid")
	}
	if !hasReq || reqID == "" {
		return nil
	}
	roles := p.Roles()
	if slices.Contains(snap.ExpandRoles(roles), authz.RoleAdmin()) {
		return nil
	}
	typeID := tn.TypeID()
	if hasTenantTypePriv(snap, roles, typeID, authz.PrivAnyTenant) {
		return nil
	}
	if allowLifecycle && (hasTenantTypePriv(snap, roles, typeID, authz.PrivFence) || hasTenantTypePriv(snap, roles, typeID, authz.PrivPurge)) {
		return nil
	}
	return denied("credential lacks permission for the requested tenant type")
}

func hasTenantTypePriv(snap authz.Snapshot, roles []authz.RoleName, typeID tenantTypeID, priv authz.Privilege) bool {
	return snap.HasPrivilege(roles, authz.RequiredPrivilege{
		Privilege:  priv,
		Target:     authz.TargetTenantType,
		TenantType: someTenantType(typeID),
	})
}

func hasEffectiveRole(p authz.Principal, snap authz.Snapshot, role authz.RoleName) bool {
	return slices.Contains(snap.ExpandRoles(p.Roles()), role)
}

// AuthorizeCatalogTx authorizes an ExecuteCatalogTx request and mints CatalogTxCap.
// Callers verify live credential validity with VerifyLiveCredential beforehand.
// Statement-level privileges for catalog operations are enforced during execution.
func AuthorizeCatalogTx(p authz.Principal, snap authz.Snapshot) (CatalogTxCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return CatalogTxCap{}, err
	}
	if err := checkUnbound(p); err != nil {
		return CatalogTxCap{}, err
	}
	return CatalogTxCap{minted: capMinted, principal: p}, nil
}

// AuthorizeDataTx authorizes an ExecuteTx or Transaction request and mints DataTxCap.
func AuthorizeDataTx(p authz.Principal, tn tenant.Key, snap authz.Snapshot) (DataTxCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return DataTxCap{}, err
	}
	if err := checkTenantEntry(p, tn, snap, true); err != nil {
		return DataTxCap{}, err
	}
	return DataTxCap{minted: capMinted, principal: p}, nil
}

// AuthorizeQuery authorizes a Query request and mints QueryCap.
func AuthorizeQuery(p authz.Principal, tn tenant.Key, snap authz.Snapshot) (QueryCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return QueryCap{}, err
	}
	if err := checkTenantEntry(p, tn, snap, false); err != nil {
		return QueryCap{}, err
	}
	return QueryCap{minted: capMinted, principal: p}, nil
}

// AuthorizeConsume authorizes a Consume stream subscription and mints ConsumeCap.
func AuthorizeConsume(p authz.Principal, tn tenant.Key, snap authz.Snapshot) (ConsumeCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return ConsumeCap{}, err
	}
	if err := checkTenantEntry(p, tn, snap, false); err != nil {
		return ConsumeCap{}, err
	}
	return ConsumeCap{minted: capMinted, principal: p}, nil
}

// AuthorizeExtend authorizes an Extend request and mints ExtendCap.
func AuthorizeExtend(p authz.Principal, tn tenant.Key, snap authz.Snapshot) (ExtendCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return ExtendCap{}, err
	}
	if err := checkTenantEntry(p, tn, snap, false); err != nil {
		return ExtendCap{}, err
	}
	return ExtendCap{minted: capMinted, principal: p}, nil
}

// AuthorizeControl authorizes a Control RPC request and mints ControlCap.
func AuthorizeControl(p authz.Principal, snap authz.Snapshot) (ControlCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return ControlCap{}, err
	}
	if err := checkUnbound(p); err != nil {
		return ControlCap{}, err
	}
	return ControlCap{minted: capMinted, principal: p}, nil
}

// AuthorizeJob authorizes a StartJob or ControlJob request and mints JobCap.
func AuthorizeJob(p authz.Principal, tn tenant.Key, snap authz.Snapshot) (JobCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return JobCap{}, err
	}
	if err := checkTenantEntry(p, tn, snap, false); err != nil {
		return JobCap{}, err
	}
	return JobCap{minted: capMinted, principal: p}, nil
}

// AuthorizeMetrics authorizes access to /metrics and mints MetricsCap.
func AuthorizeMetrics(p authz.Principal, snap authz.Snapshot) (MetricsCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return MetricsCap{}, err
	}
	if err := checkUnbound(p); err != nil {
		return MetricsCap{}, err
	}
	expanded := snap.ExpandRoles(p.Roles())
	if !slices.Contains(expanded, authz.RoleAdmin()) && !slices.Contains(expanded, authz.RoleMonitor()) {
		return MetricsCap{}, denied("metrics endpoint requires the admin or monitor role")
	}
	return MetricsCap{minted: capMinted, principal: p}, nil
}

// AuthorizeTestService authorizes a TestService RPC request and mints TestServiceCap.
func AuthorizeTestService(p authz.Principal, snap authz.Snapshot) (TestServiceCap, error) {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return TestServiceCap{}, err
	}
	if err := checkUnbound(p); err != nil {
		return TestServiceCap{}, err
	}
	if !hasEffectiveRole(p, snap, authz.RoleAdmin()) {
		return TestServiceCap{}, denied("test service requires the admin role")
	}
	return TestServiceCap{minted: capMinted, principal: p}, nil
}

// AuthorizePrivilege checks whether p holds req against snap.
func AuthorizePrivilege(p authz.Principal, req authz.RequiredPrivilege, snap authz.Snapshot) error {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return err
	}
	if req.Privilege == authz.PrivAnyTenant || req.Privilege == authz.PrivCrossTenantSelect {
		if err := checkUnbound(p); err != nil {
			return err
		}
	}
	if bound, isBound := p.Scope().Tenant(); isBound {
		if tn, hasTn := req.Tenant.Get(); !hasTn || tn != bound {
			return denied("credential is not authorized for the requested tenant")
		}
	}
	if hasEffectiveRole(p, snap, authz.RoleAdmin()) {
		return nil
	}
	if snap.HasPrivilege(p.Roles(), req) {
		return nil
	}
	return denied("credential lacks the required privilege")
}

// AuthorizeSysview enforces scope and role rules for system view categories
// 1A, 1B, 2, 3A, 3B, and 4 across Modes 1, 2, and 3.
func AuthorizeSysview(p authz.Principal, req authz.SysviewRequirement, snap authz.Snapshot) error {
	if err := checkPrincipalSnapshot(p, snap); err != nil {
		return err
	}
	if !req.Mode.Valid() {
		return invalidRequest("system view mode is unspecified")
	}
	expanded := snap.ExpandRoles(p.Roles())
	hasMonitorOrAdmin := slices.Contains(expanded, authz.RoleAdmin()) || slices.Contains(expanded, authz.RoleMonitor())
	hasSelect := func() bool {
		if hasMonitorOrAdmin {
			return true
		}
		if req.Category == authz.Category1A && slices.Contains(expanded, authz.RoleReadAll()) {
			return true
		}
		return snap.HasPrivilege(p.Roles(), authz.RequiredPrivilege{
			Privilege: authz.PrivSelect,
			Target:    authz.TargetSystemView,
			Schema:    someString("system"),
			Object:    someString(req.View),
		})
	}
	checkTenantMode := func(tn tenant.Key) error {
		if err := checkTenantEntry(p, tn, snap, false); err != nil {
			return err
		}
		if !hasSelect() {
			return denied("credential lacks SELECT privilege on the requested system view")
		}
		return nil
	}
	checkNoTenantMode := func() error {
		if err := checkUnbound(p); err != nil {
			return err
		}
		if !hasSelect() {
			return denied("credential lacks SELECT privilege on the requested system view")
		}
		return nil
	}
	checkCrossTenantMode := func() error {
		if err := checkUnbound(p); err != nil {
			return err
		}
		if !hasMonitorOrAdmin {
			return denied("CROSS TENANT system view requires the monitor or admin role")
		}
		return nil
	}
	switch req.Category {
	case authz.Category1A, authz.Category1B, authz.Category2:
		return req.Mode.Match(authz.SysviewModeCases[error]{
			Tenant:      func(tenant.Key) error { return invalidRequest("system view requires a query without a tenant") },
			NoTenant:    checkNoTenantMode,
			CrossTenant: func() error { return invalidRequest("system view requires a query without a tenant") },
		})
	case authz.Category3A:
		return req.Mode.Match(authz.SysviewModeCases[error]{
			Tenant:      checkTenantMode,
			NoTenant:    func() error { return invalidRequest("system view requires a tenant or CROSS TENANT") },
			CrossTenant: checkCrossTenantMode,
		})
	case authz.Category3B:
		return req.Mode.Match(authz.SysviewModeCases[error]{
			Tenant:      func(tenant.Key) error { return invalidRequest("system view requires CROSS TENANT") },
			NoTenant:    func() error { return invalidRequest("system view requires CROSS TENANT") },
			CrossTenant: checkCrossTenantMode,
		})
	case authz.Category4:
		return req.Mode.Match(authz.SysviewModeCases[error]{
			Tenant:      checkTenantMode,
			NoTenant:    checkNoTenantMode,
			CrossTenant: checkCrossTenantMode,
		})
	case authz.CategoryUnspecified:
		return dberr.Internal(errors.New("system view category is unspecified"))
	}
	return dberr.Internal(errors.New("system view requirement is invalid"))
}
