package queryprocessor

import (
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type preboundStep struct {
	cp  plancache.Cached
	err error
}

// authSnapshotSource loads the decoded auth catalog snapshot used for live
// credential verification and privilege checks.
type authSnapshotSource func() (catalog.AuthSnapshot, error)

// stmtAuth represents the sealed per-statement authorization decision passed
// to execute after LookupPlan. A nil stmtAuth fails closed with INTERNAL.
type stmtAuth interface {
	authorize(b *plancache.Bound) error
}

type loopbackAuth struct{}

func (loopbackAuth) authorize(*plancache.Bound) error { return nil }

type preauthorizedBatchAuth struct{}

func (preauthorizedBatchAuth) authorize(*plancache.Bound) error { return nil }

type checkStmtAuth struct {
	fn func(*plancache.Bound) error
}

func (a checkStmtAuth) authorize(b *plancache.Bound) error {
	if a.fn == nil {
		return dberr.Internal(errors.New("statement authorization check is missing"))
	}
	return a.fn(b)
}

type entryKind uint8

const (
	entryDataTx entryKind = iota + 1
	entryCatalogTx
	entryQuery
	entryJob
)

func checkEntry(kind entryKind, lp auth.LivePrincipal, tn tenant.Key) (lifecycleOnly bool, err error) {
	switch kind {
	case entryDataTx:
		reCap, err := auth.AuthorizeDataTx(lp, tn)
		if err != nil {
			return false, err
		}
		return reCap.LifecycleOnly(), nil
	case entryCatalogTx:
		_, err := auth.AuthorizeCatalogTx(lp)
		return false, err
	case entryQuery:
		_, err := auth.AuthorizeQuery(lp, tn)
		return false, err
	case entryJob:
		_, err := auth.AuthorizeJob(lp, tn)
		return false, err
	}
	return false, dberr.Internal(errors.New("unknown authorization entry kind"))
}

// authorizer centralizes live credential verification, entry capability
// re-checks, and bound statement authorization for Processor.
type authorizer struct {
	clock    clock.Clock
	router   ShardRouter
	catalogs *catalog.Versions
}

func (a authorizer) liveSnapshot(ctx context.Context) (catalog.AuthSnapshot, error) {
	if _, err := a.router.MetaCatalogVersion(ctx); err != nil {
		return catalog.AuthSnapshot{}, err
	}
	v, err := a.router.Meta().Storage().View()
	if err != nil {
		return catalog.AuthSnapshot{}, snapshots.StateStopped()
	}
	cv := a.catalogs.Take(v.CatalogVersion())
	snap, err := cv.Auth(v.Scan)
	a.catalogs.Release(cv)
	if cerr := v.Close(); cerr != nil {
		return catalog.AuthSnapshot{}, errors.Join(err, cerr)
	}
	return snap, err
}

func (a authorizer) verify(p authz.Principal, load authSnapshotSource) (auth.LivePrincipal, catalog.AuthSnapshot, error) {
	if load == nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, dberr.Internal(errors.New("auth snapshot source is missing"))
	}
	snap, err := load()
	if err != nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, err
	}
	now := a.clock.WallNow()
	liveSnap := snap.WithAuthEnabled(true)
	lp, af := auth.VerifyLiveCredential(p, now, liveSnap)
	if af != nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, af
	}
	return lp, liveSnap, nil
}

func (a authorizer) verifyAndCheck(load authSnapshotSource, p authz.Principal, tn tenant.Key, entry entryKind, stmtKind statements.Kind, b *plancache.Bound) error {
	lp, _, err := a.verify(p, load)
	if err != nil {
		return err
	}
	lifecycleOnly, err := checkEntry(entry, lp, tn)
	if err != nil {
		return err
	}
	return authorizeBound(lp, tn, b, lifecycleOnly, stmtKind)
}

func authorizeBound(lp auth.LivePrincipal, tn tenant.Key, b *plancache.Bound, lifecycleOnly bool, stmtKind statements.Kind) error {
	if lifecycleOnly && !bind.IsLifecycleStatement(stmtKind) {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is authorized only for tenant lifecycle statements"))
	}
	if b == nil {
		return dberr.Internal(errors.New("bound statement is missing for authorization"))
	}
	if b.RequiresAdmin && !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("statement requires the admin role"))
	}
	_, hasTenant := tn.Get()
	for _, req := range b.Privileges {
		if hasTenant {
			req.Tenant = opt.Some(tn)
		}
		if err := auth.AuthorizePrivilege(lp, req); err != nil {
			return err
		}
	}
	for _, sv := range b.Sysviews {
		var mode authz.SysviewMode
		switch sv.Mode {
		case catalog.ModeTenant:
			mode = authz.SysviewTenantMode(tn)
		case catalog.ModeNoTenant:
			mode = authz.SysviewNoTenantMode()
		case catalog.ModeCrossTenant:
			mode = authz.SysviewCrossTenantMode()
		}
		if err := auth.AuthorizeSysview(lp, authz.SysviewRequirement{
			View:     sv.View,
			Category: sv.Category,
			Mode:     mode,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (a authorizer) batchSteps(ctx context.Context, tx *txn.Tx, b *batchRun, allowBindErrOnNotFound bool) (authErr, bindErr error) {
	dc, isData := b.auth.dataCap()
	if !isData {
		return nil, nil
	}
	if err := dc.CheckTenant(tx.Tenant()); err != nil {
		return err, nil
	}
	if dc.Principal().IsLoopback() {
		return nil, nil
	}
	lp, _, err := a.verify(dc.Principal(), func() (catalog.AuthSnapshot, error) {
		return a.liveSnapshot(ctx)
	})
	if err != nil {
		return err, nil
	}
	lifecycleOnly, err := checkEntry(entryDataTx, lp, tx.Tenant())
	if err != nil {
		return err, nil
	}
	ver := tx.CatalogVersion()
	if len(b.prebound) != len(b.steps) || b.preboundVersion != ver || tx.WroteCatalog() {
		b.prebound = make([]preboundStep, len(b.steps))
		for i := range b.steps {
			req := bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: b.readOnly, Paginated: b.page(i).Size > 0}
			cp, berr := b.plans.LookupPlan(tx, b.parsed[i], req, nil)
			b.prebound[i] = preboundStep{cp: cp, err: berr}
		}
		b.preboundVersion = ver
	}
	for i := range b.steps {
		if err := authorizeBound(lp, tx.Tenant(), b.prebound[i].cp.Bound, lifecycleOnly, b.parsed[i].Statement.Kind()); err != nil {
			return AtStep(i, err), nil
		}
	}
	if allowBindErrOnNotFound {
		for i := range b.steps {
			if b.prebound[i].err != nil {
				return nil, AtStep(i, b.prebound[i].err)
			}
		}
	}
	return nil, nil
}

func (a authorizer) interactiveAuth(ctx context.Context, tx *txn.Tx, dc auth.DataTxCap, stmtKind statements.Kind) (stmtAuth, error) {
	if err := dc.CheckTenant(tx.Tenant()); err != nil {
		return nil, err
	}
	if dc.Principal().IsLoopback() {
		return loopbackAuth{}, nil
	}
	tn := tx.Tenant()
	return checkStmtAuth{fn: func(b *plancache.Bound) error {
		return a.verifyAndCheck(func() (catalog.AuthSnapshot, error) {
			return a.liveSnapshot(ctx)
		}, dc.Principal(), tn, entryDataTx, stmtKind, b)
	}}, nil
}

func (a authorizer) catalogAuth(ctx context.Context, tx *txn.Tx, cc auth.CatalogTxCap, stmtKind statements.Kind) (stmtAuth, error) {
	if err := cc.Check(); err != nil {
		return nil, err
	}
	if cc.Principal().IsLoopback() {
		return loopbackAuth{}, nil
	}
	tn := tx.Tenant()
	return checkStmtAuth{fn: func(b *plancache.Bound) error {
		return a.verifyAndCheck(func() (catalog.AuthSnapshot, error) {
			return a.liveSnapshot(ctx)
		}, cc.Principal(), tn, entryCatalogTx, stmtKind, b)
	}}, nil
}

func (a authorizer) query(load authSnapshotSource, cap auth.QueryCap, tn tenant.Key, stmtKind statements.Kind, b *plancache.Bound) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	return a.verifyAndCheck(load, cap.Principal(), tn, entryQuery, stmtKind, b)
}

func (a authorizer) job(load authSnapshotSource, cap auth.JobCap, tn tenant.Key, stmtKind statements.Kind, b *plancache.Bound) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	return a.verifyAndCheck(load, cap.Principal(), tn, entryJob, stmtKind, b)
}

func (a authorizer) controlJob(ctx context.Context, cap auth.JobCap, tn tenant.Key) (auth.LivePrincipal, catalog.AuthSnapshot, error) {
	if err := cap.CheckTenant(tn); err != nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, err
	}
	if cap.Principal().IsLoopback() {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, nil
	}
	lp, snap, err := a.verify(cap.Principal(), func() (catalog.AuthSnapshot, error) {
		return a.liveSnapshot(ctx)
	})
	if err != nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, err
	}
	if _, err := checkEntry(entryJob, lp, tn); err != nil {
		return auth.LivePrincipal{}, catalog.AuthSnapshot{}, err
	}
	return lp, snap, nil
}

func (a authorizer) controlEntry(ctx context.Context, cap auth.ControlCap) error {
	if err := cap.Check(); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	lp, _, err := a.verify(cap.Principal(), func() (catalog.AuthSnapshot, error) {
		return a.liveSnapshot(ctx)
	})
	if err != nil {
		return err
	}
	_, err = auth.AuthorizeControl(lp)
	return err
}

func (a authorizer) controlAdmin(load authSnapshotSource, cap auth.ControlCap, msg dberr.ConstMsg) ([]authz.RoleName, error) {
	if err := cap.Check(); err != nil {
		return nil, err
	}
	if cap.Principal().IsLoopback() {
		return cap.Principal().Roles(), nil
	}
	lp, _, err := a.verify(cap.Principal(), load)
	if err != nil {
		return nil, err
	}
	if _, err := auth.AuthorizeControl(lp); err != nil {
		return nil, err
	}
	if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return nil, dberr.NewMsg(reasons.PermissionDenied, dberr.Const(msg))
	}
	return lp.DirectRoles(), nil
}

func (a authorizer) controlTarget(load authSnapshotSource, cap auth.ControlCap, kind catalog.ObjectKind, schema, object string) error {
	if err := cap.Check(); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	lp, _, err := a.verify(cap.Principal(), load)
	if err != nil {
		return err
	}
	if _, err := auth.AuthorizeControl(lp); err != nil {
		return err
	}
	if slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return nil
	}
	target, err := catalog.EventPrivilegeTarget(kind, schema, object)
	if err != nil {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential lacks PAUSE privilege on the requested target"))
	}
	return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
		Privilege: authz.PrivPause,
		Target:    target,
	})
}

func (a authorizer) controlDropOutboxTenant(load authSnapshotSource, cap auth.ControlCap, tenantTypeName *syntax.ObjectName, cat catalog.Reader) ([]authz.RoleName, error) {
	if err := cap.Check(); err != nil {
		return nil, err
	}
	if cap.Principal().IsLoopback() {
		return cap.Principal().Roles(), nil
	}
	lp, _, err := a.verify(cap.Principal(), load)
	if err != nil {
		return nil, err
	}
	if _, err := auth.AuthorizeControl(lp); err != nil {
		return nil, err
	}
	if slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return lp.DirectRoles(), nil
	}
	tenantType, err := bind.ResolveDropOutboxTenantType(tenantTypeName, cat)
	if err != nil {
		return nil, err
	}
	target := authz.TenantTypeTarget(tenantType)
	if err := auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: target}); err != nil {
		return nil, err
	}
	if err := auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{Privilege: authz.PrivPurge, Target: target}); err != nil {
		return nil, err
	}
	return lp.DirectRoles(), nil
}
