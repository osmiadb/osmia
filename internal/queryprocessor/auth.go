package queryprocessor

import (
	"context"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type preboundStep struct {
	cp  plancache.Cached
	err error
}

func verifyLiveFromSnapshot(p authz.Principal, now time.Time, load func() (catalog.AuthSnapshot, error)) (auth.LivePrincipal, error) {
	snap, err := load()
	if err != nil {
		return auth.LivePrincipal{}, err
	}
	lp, af := auth.VerifyLiveCredential(p, now, snap.WithAuthEnabled(true))
	if af != nil {
		return auth.LivePrincipal{}, af
	}
	return lp, nil
}

func authorizeBound(lp auth.LivePrincipal, tn tenant.Key, b *plancache.Bound, lifecycleOnly bool, stmtKind statements.Kind) error {
	if lifecycleOnly && !bind.IsLifecycleStatement(stmtKind) {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is authorized only for tenant lifecycle statements"))
	}
	if b == nil {
		return nil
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

func authorizeBatchSteps(p *Processor, tx *txn.Tx, b *batchRun) error {
	dc, hasData := b.dataCap.Get()
	if !hasData || dc.Principal().IsLoopback() {
		return nil
	}
	if err := dc.CheckTenant(tx.Tenant()); err != nil {
		return err
	}
	lp, err := verifyLiveFromSnapshot(dc.Principal(), p.wall.Now(), func() (catalog.AuthSnapshot, error) { return txn.AuthSnapshot(tx) })
	if err != nil {
		return err
	}
	reCap, err := auth.AuthorizeDataTx(lp, tx.Tenant())
	if err != nil {
		return err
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
		if err := authorizeBound(lp, tx.Tenant(), b.prebound[i].cp.Bound, reCap.LifecycleOnly(), b.parsed[i].Statement.Kind()); err != nil {
			return AtStep(i, err)
		}
	}
	return nil
}

func authorizeInteractiveCheck(p *Processor, tx *txn.Tx, dc auth.DataTxCap, stmtKind statements.Kind) func(*plancache.Bound) error {
	if !dc.Valid() || dc.Principal().IsLoopback() {
		return nil
	}
	return func(b *plancache.Bound) error {
		if err := dc.CheckTenant(tx.Tenant()); err != nil {
			return err
		}
		lp, err := verifyLiveFromSnapshot(dc.Principal(), p.wall.Now(), func() (catalog.AuthSnapshot, error) { return txn.AuthSnapshot(tx) })
		if err != nil {
			return err
		}
		reCap, err := auth.AuthorizeDataTx(lp, tx.Tenant())
		if err != nil {
			return err
		}
		return authorizeBound(lp, tx.Tenant(), b, reCap.LifecycleOnly(), stmtKind)
	}
}

func authorizeCatalogCheck(p *Processor, tx *txn.Tx, cc auth.CatalogTxCap, stmtKind statements.Kind) func(*plancache.Bound) error {
	if !cc.Valid() || cc.Principal().IsLoopback() {
		return nil
	}
	return func(b *plancache.Bound) error {
		lp, err := verifyLiveFromSnapshot(cc.Principal(), p.wall.Now(), func() (catalog.AuthSnapshot, error) { return txn.AuthSnapshot(tx) })
		if err != nil {
			return err
		}
		if _, err := auth.AuthorizeCatalogTx(lp); err != nil {
			return err
		}
		return authorizeBound(lp, tx.Tenant(), b, false, stmtKind)
	}
}

func authorizeQueryBound(load func() (catalog.AuthSnapshot, error), cap auth.QueryCap, now time.Time, tn tenant.Key, stmtKind statements.Kind, b *plancache.Bound) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	lp, err := verifyLiveFromSnapshot(cap.Principal(), now, load)
	if err != nil {
		return err
	}
	if _, err := auth.AuthorizeQuery(lp, tn); err != nil {
		return err
	}
	return authorizeBound(lp, tn, b, false, stmtKind)
}

func authorizeJobBound(load func() (catalog.AuthSnapshot, error), cap auth.JobCap, now time.Time, tn tenant.Key, stmtKind statements.Kind, b *plancache.Bound) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	lp, err := verifyLiveFromSnapshot(cap.Principal(), now, load)
	if err != nil {
		return err
	}
	if _, err := auth.AuthorizeJob(lp, tn); err != nil {
		return err
	}
	return authorizeBound(lp, tn, b, false, stmtKind)
}

func authorizeControlJob(p *Processor, cap auth.JobCap, tn tenant.Key) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	if cap.Principal().IsLoopback() {
		return nil
	}
	s, err := p.confirmedSnapshot(context.Background(), 0)
	if err != nil {
		return err
	}
	lp, authErr := verifyLiveFromSnapshot(cap.Principal(), p.wall.Now(), func() (catalog.AuthSnapshot, error) {
		return s.Catalog().Auth(s.Scan)
	})
	closeErr := s.Close()
	if authErr != nil {
		return authErr
	}
	if closeErr != nil {
		return closeErr
	}
	if _, err := auth.AuthorizeJob(lp, tn); err != nil {
		return err
	}
	if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("ControlJob requires the admin role"))
	}
	return nil
}
