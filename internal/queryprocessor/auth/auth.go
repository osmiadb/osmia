// Package auth implements live credential verification, bearer token
// authentication, authorization checks, and unforgeable RPC capability tokens.
//
// # Invariants
//
//   - LivePrincipal carries an unexported verified marker set only by
//     VerifyLiveCredential together with the verified principal, snapshot, and
//     snapshot-expanded effective roles. Every Authorize* entrypoint accepts a
//     LivePrincipal and fails closed on zero or invalid values.
//   - Every RPC capability carries an unexported minted marker set only by the
//     Authorize* constructors in this package. Zero-value capabilities fail
//     Check immediately.
//   - Authentication failure causes are carried only on *AuthFailureError for
//     metrics accounting; client-visible error text never carries a cause or
//     any byte of the submitted credential.
//   - AuthenticateBearer enforces all 15 failure stages in order and compares
//     computed static token digests with subtle.ConstantTimeCompare against a
//     32-byte zero digest on miss so miss and hit paths share the same
//     comparison.
//   - Every Snapshot.HasPrivilege call passes the pre-expanded effective roles
//     computed during VerifyLiveCredential.
package auth

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const liveVerified uint8 = 1

// LivePrincipal proves that a principal was verified against a live Snapshot
// by VerifyLiveCredential and caches its expanded effective roles for that
// snapshot. Its zero value fails closed in every Authorize* function.
type LivePrincipal struct {
	verified uint8
	p        authz.Principal
	snap     authz.Snapshot
	direct   []authz.RoleName
	expanded []authz.RoleName
}

// Valid reports whether lp was returned by VerifyLiveCredential.
func (lp LivePrincipal) Valid() bool {
	return lp.verified == liveVerified && lp.p.Valid() && lp.snap != nil
}

// Principal returns the verified principal, or the zero Principal if invalid.
func (lp LivePrincipal) Principal() authz.Principal {
	if !lp.Valid() {
		return authz.Principal{}
	}
	return lp.p
}

// DirectRoles returns a clone of the direct live roles of lp against the
// snapshot used to verify lp.
func (lp LivePrincipal) DirectRoles() []authz.RoleName {
	if !lp.Valid() {
		return nil
	}
	return slices.Clone(lp.direct)
}

// ExpandedRoles returns a clone of the effective roles expanded against the
// snapshot used to verify lp.
func (lp LivePrincipal) ExpandedRoles() []authz.RoleName {
	if !lp.Valid() {
		return nil
	}
	return slices.Clone(lp.expanded)
}

// Snapshot returns the immutable authz.Snapshot against which lp was verified,
// or false if lp is invalid.
func (lp LivePrincipal) Snapshot() (authz.Snapshot, bool) {
	if !lp.Valid() {
		return nil, false
	}
	return lp.snap, true
}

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

// VerifyLoopbackPrincipal checks that p is a valid loopback principal against
// snap (with AuthEnabled false) and returns its LivePrincipal. Loopback
// principals have no expiring credential, so no wall-clock time is required.
func VerifyLoopbackPrincipal(p authz.Principal, snap authz.Snapshot) (LivePrincipal, *AuthFailureError) {
	if !p.Valid() || !p.IsLoopback() || snap == nil || snap.AuthEnabled() {
		return LivePrincipal{}, newAuthFailure(authfailures.TokenMissing)
	}
	direct := slices.Clone(p.Roles())
	return LivePrincipal{
		verified: liveVerified,
		p:        p,
		snap:     snap,
		direct:   direct,
		expanded: slices.Clone(snap.ExpandRoles(direct)),
	}, nil
}

// VerifyLiveCredential checks that p remains valid against snap at now and
// returns a LivePrincipal holding p, snap, and the live expanded role slice.
func VerifyLiveCredential(p authz.Principal, now clock.Wall, snap authz.Snapshot) (LivePrincipal, *AuthFailureError) {
	if !p.Valid() || snap == nil {
		return LivePrincipal{}, newAuthFailure(authfailures.TokenMissing)
	}
	if p.IsLoopback() {
		return VerifyLoopbackPrincipal(p, snap)
	}
	cred, ok := p.Credential().Get()
	if !ok {
		return LivePrincipal{}, newAuthFailure(authfailures.TokenMissing)
	}
	directRoles := p.Roles()
	af := cred.Match(authz.CredentialCases[*AuthFailureError]{
		StaticToken: func(s authz.StaticTokenCredential) *AuthFailureError {
			entry, found := snap.TokenByID(s.ID)
			if !found || entry.Generation != s.Generation {
				return newAuthFailure(authfailures.TokenUnknown)
			}
			if exp, hasExp := entry.ExpiresAt.Get(); hasExp && !now.Before(clock.WallOf(exp)) {
				return newAuthFailure(authfailures.TokenExpired)
			}
			directRoles = []authz.RoleName{entry.Role}
			return nil
		},
		JWT: func(j authz.JWTCredential) *AuthFailureError {
			entry, found := snap.IssuerByID(j.IssuerID)
			if !found || entry.Generation != j.IssuerGeneration {
				return newAuthFailure(authfailures.IssuerUnknown)
			}
			if p.Expired(now) {
				return newAuthFailure(authfailures.JwtExpired)
			}
			if len(snap.ExpandRoles(p.Roles())) == 0 {
				return newAuthFailure(authfailures.RoleUnknown)
			}
			return nil
		},
	})
	if af != nil {
		return LivePrincipal{}, af
	}
	return LivePrincipal{
		verified: liveVerified,
		p:        p,
		snap:     snap,
		direct:   slices.Clone(directRoles),
		expanded: slices.Clone(snap.ExpandRoles(directRoles)),
	}, nil
}

func checkLivePrincipal(lp LivePrincipal) error {
	if !lp.Valid() {
		return newAuthFailure(authfailures.TokenMissing)
	}
	return nil
}

func checkUnbound(p authz.Principal) error {
	if !p.Scope().IsUnbound() {
		return denied("tenant-scoped credential cannot perform this operation")
	}
	return nil
}

// CheckBoundTenantMatch reports whether a tenant-bound principal's bound
// tenant permits the requested tenant tn. An omitted tenant is always
// rejected. Under testport.JWTIgnoresTenantScope, a named foreign tenant is
// accepted.
func CheckBoundTenantMatch(bound, tn tenant.Key) error {
	reqID, hasReq := tn.Get()
	if !hasReq || reqID == "" {
		return denied("credential is not authorized for the requested tenant")
	}
	if tn != bound && (!testport.Enabled || !testport.Defect(testport.JWTIgnoresTenantScope)) {
		return denied("credential is not authorized for the requested tenant")
	}
	return nil
}

func checkTenantEntry(lp LivePrincipal, tn tenant.Key, allowLifecycle bool) (lifecycleOnly bool, err error) {
	bound, isBound := lp.p.Scope().Tenant()
	reqID, hasReq := tn.Get()
	if isBound {
		if err := CheckBoundTenantMatch(bound, tn); err != nil {
			return false, err
		}
		return false, nil
	}
	if !lp.p.Scope().IsUnbound() {
		return false, denied("credential scope is invalid")
	}
	if !hasReq || reqID == "" {
		return false, nil
	}
	if slices.Contains(lp.expanded, authz.RoleAdmin()) {
		return false, nil
	}
	typeID := tn.TypeID()
	if hasTenantTypePriv(lp, typeID, authz.PrivAnyTenant) {
		return false, nil
	}
	if allowLifecycle && (hasTenantTypePriv(lp, typeID, authz.PrivFence) || hasTenantTypePriv(lp, typeID, authz.PrivPurge)) {
		return true, nil
	}
	return false, denied("credential lacks permission for the requested tenant type")
}

func hasTenantTypePriv(lp LivePrincipal, typeID ids.TenantTypeID, priv authz.Privilege) bool {
	target := authz.TenantTypeTarget(typeID)
	if !target.Valid() {
		return false
	}
	return lp.snap.HasPrivilege(lp.expanded, authz.RequiredPrivilege{
		Privilege: priv,
		Target:    target,
	})
}

// AuthorizeCatalogTx authorizes an ExecuteCatalogTx request and mints CatalogTxCap.
// Statement-level privileges for catalog operations are enforced during execution.
func AuthorizeCatalogTx(lp LivePrincipal) (CatalogTxCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return CatalogTxCap{}, err
	}
	if err := checkUnbound(lp.p); err != nil {
		return CatalogTxCap{}, err
	}
	return CatalogTxCap{minted: capMinted, principal: lp.p}, nil
}

// AuthorizeDataTx authorizes an ExecuteTx or Transaction request and mints DataTxCap.
func AuthorizeDataTx(lp LivePrincipal, tn tenant.Key) (DataTxCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return DataTxCap{}, err
	}
	lifecycleOnly, err := checkTenantEntry(lp, tn, true)
	if err != nil {
		return DataTxCap{}, err
	}
	return DataTxCap{minted: capMinted, principal: lp.p, tenant: tn, lifecycleOnly: lifecycleOnly}, nil
}

// AuthorizeQuery authorizes a Query request and mints QueryCap.
func AuthorizeQuery(lp LivePrincipal, tn tenant.Key) (QueryCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return QueryCap{}, err
	}
	if _, err := checkTenantEntry(lp, tn, false); err != nil {
		return QueryCap{}, err
	}
	return QueryCap{minted: capMinted, principal: lp.p, tenant: tn}, nil
}

// AuthorizeConsume authorizes a Consume stream subscription and mints ConsumeCap.
func AuthorizeConsume(lp LivePrincipal, tn tenant.Key) (ConsumeCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return ConsumeCap{}, err
	}
	if _, err := checkTenantEntry(lp, tn, false); err != nil {
		return ConsumeCap{}, err
	}
	return ConsumeCap{minted: capMinted, principal: lp.p, tenant: tn}, nil
}

// AuthorizeExtend authorizes an Extend request and mints ExtendCap.
func AuthorizeExtend(lp LivePrincipal, tn tenant.Key) (ExtendCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return ExtendCap{}, err
	}
	if _, err := checkTenantEntry(lp, tn, false); err != nil {
		return ExtendCap{}, err
	}
	return ExtendCap{minted: capMinted, principal: lp.p, tenant: tn}, nil
}

// AuthorizeControl authorizes a Control RPC request and mints ControlCap.
func AuthorizeControl(lp LivePrincipal) (ControlCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return ControlCap{}, err
	}
	if err := checkUnbound(lp.p); err != nil {
		return ControlCap{}, err
	}
	return ControlCap{minted: capMinted, principal: lp.p}, nil
}

// AuthorizeJob authorizes a StartJob or ControlJob request and mints JobCap.
func AuthorizeJob(lp LivePrincipal, tn tenant.Key) (JobCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return JobCap{}, err
	}
	if _, err := checkTenantEntry(lp, tn, false); err != nil {
		return JobCap{}, err
	}
	return JobCap{minted: capMinted, principal: lp.p, tenant: tn}, nil
}

// AuthorizeMetrics authorizes access to /metrics and mints MetricsCap.
func AuthorizeMetrics(lp LivePrincipal) (MetricsCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return MetricsCap{}, err
	}
	if err := checkUnbound(lp.p); err != nil {
		return MetricsCap{}, err
	}
	if !slices.Contains(lp.expanded, authz.RoleAdmin()) && !slices.Contains(lp.expanded, authz.RoleMonitor()) {
		return MetricsCap{}, denied("metrics endpoint requires the admin or monitor role")
	}
	return MetricsCap{minted: capMinted, principal: lp.p}, nil
}

// AuthorizeClone authorizes an online Clone RPC stream and mints CloneCap.
func AuthorizeClone(lp LivePrincipal) (CloneCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return CloneCap{}, err
	}
	if err := checkUnbound(lp.p); err != nil {
		return CloneCap{}, err
	}
	if !slices.Contains(lp.expanded, authz.RoleAdmin()) {
		return CloneCap{}, denied("clone requires the admin role")
	}
	return CloneCap{minted: capMinted, principal: lp.p}, nil
}

// AuthorizeTestService authorizes a TestService RPC request and mints TestServiceCap.
func AuthorizeTestService(lp LivePrincipal) (TestServiceCap, error) {
	if err := checkLivePrincipal(lp); err != nil {
		return TestServiceCap{}, err
	}
	if err := checkUnbound(lp.p); err != nil {
		return TestServiceCap{}, err
	}
	if !slices.Contains(lp.expanded, authz.RoleAdmin()) {
		return TestServiceCap{}, denied("test service requires the admin role")
	}
	return TestServiceCap{minted: capMinted, principal: lp.p}, nil
}

// AuthorizePrivilege checks whether lp holds req.
func AuthorizePrivilege(lp LivePrincipal, req authz.RequiredPrivilege) error {
	if err := checkLivePrincipal(lp); err != nil {
		return err
	}
	if !req.Privilege.Valid() || !req.Target.Valid() {
		return dberr.Internal(errors.New("privilege requirement is invalid"))
	}
	if req.Privilege == authz.PrivAnyTenant || req.Privilege == authz.PrivCrossTenantSelect {
		if err := checkUnbound(lp.p); err != nil {
			return err
		}
	}
	if bound, isBound := lp.p.Scope().Tenant(); isBound {
		tn, hasTn := req.Tenant.Get()
		if !hasTn {
			return denied("credential is not authorized for the requested tenant")
		}
		if err := CheckBoundTenantMatch(bound, tn); err != nil {
			return err
		}
	}
	if slices.Contains(lp.expanded, authz.RoleAdmin()) {
		return nil
	}
	lookupReq := req
	lookupReq.LinkPath = opt.None[authz.LinkPath]()
	if lp.snap.HasPrivilege(lp.expanded, lookupReq) {
		return nil
	}
	if path, hasPath := req.LinkPath.Get(); hasPath && path.Valid() {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("credential lacks %s privilege on %s via LINK path %s", req.Privilege.Msg(), req.Target.TargetMsg(), path.Ident()))
	}
	return dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("credential lacks %s privilege on %s", req.Privilege.Msg(), req.Target.TargetMsg()))
}

// AuthorizeSysview enforces scope and role rules for system view categories
// 1A, 1B, 2, 3A, 3B, and 4 across Modes 1, 2, and 3.
func AuthorizeSysview(lp LivePrincipal, req authz.SysviewRequirement) error {
	if err := checkLivePrincipal(lp); err != nil {
		return err
	}
	if !req.Mode.Valid() {
		return invalidRequest("system view mode is unspecified")
	}
	target := authz.SystemViewTarget(req.View)
	if !target.Valid() {
		return dberr.Internal(errors.New("system view name is invalid"))
	}
	hasMonitorOrAdmin := slices.Contains(lp.expanded, authz.RoleAdmin()) || slices.Contains(lp.expanded, authz.RoleMonitor())
	hasSelect := func() bool {
		if hasMonitorOrAdmin {
			return true
		}
		if req.Category == authz.Category1A && slices.Contains(lp.expanded, authz.RoleReadAll()) {
			return true
		}
		return lp.snap.HasPrivilege(lp.expanded, authz.RequiredPrivilege{
			Privilege: authz.PrivSelect,
			Target:    target,
		})
	}
	checkTenantMode := func(tn tenant.Key) error {
		if _, err := checkTenantEntry(lp, tn, false); err != nil {
			return err
		}
		if !hasSelect() {
			return denied("credential lacks SELECT privilege on the requested system view")
		}
		return nil
	}
	checkNoTenantMode := func() error {
		if err := checkUnbound(lp.p); err != nil {
			return err
		}
		if !hasSelect() {
			return denied("credential lacks SELECT privilege on the requested system view")
		}
		return nil
	}
	checkCrossTenantMode := func() error {
		if testport.Enabled && testport.Defect(testport.SysviewIgnoresScope) {
			return nil
		}
		if err := checkUnbound(lp.p); err != nil {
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
