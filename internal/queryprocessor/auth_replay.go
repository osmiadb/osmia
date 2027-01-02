package queryprocessor

import (
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/admission"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func hasJobPrivilege(pl idempotency.PrivilegeList) bool {
	entries, ok := pl.Get()
	if !ok {
		return false
	}
	return slices.ContainsFunc(entries, func(e idempotency.PrivilegeEntry) bool {
		return e.Match(idempotency.PrivilegeTargetCases[bool]{
			Admin:      func() bool { return false },
			Instance:   func(p authz.Privilege) bool { return p == authz.PrivJob },
			Schema:     func(p authz.Privilege, _ ids.ObjectID) bool { return p == authz.PrivJob },
			TenantType: func(p authz.Privilege, _ ids.TenantTypeID) bool { return p == authz.PrivJob },
			Object: func(_ idempotency.PrivilegeTargetKind, p authz.Privilege, _, _ ids.ObjectID) bool {
				return p == authz.PrivJob
			},
			SystemView: func(systemviews.View) bool { return false },
		})
	})
}

// recordAllowsDDLSchemaFallback reports whether a dropped-schema entry in rec
// may be satisfied by instance-level CREATE SCHEMA during replay authorization.
// Only recorded DDL operations qualify: DML StartJob records always include JOB
// privilege, while DDL StartJob records never do.
func recordAllowsDDLSchemaFallback(rec idempotency.Record) bool {
	switch rec.Kind {
	case idempotency.RecordOfExecuteCatalogTx:
		return true
	case idempotency.RecordOfStartJob:
		return !hasJobPrivilege(rec.Privileges)
	case idempotency.RecordOfExecuteTx, idempotency.RecordOfTransaction:
		return false
	default:
		return false
	}
}

// resolvePrivilegeEntries translates bound authorization requirements into
// ObjectID-based persisted privilege entries using the pre-step catalog cat
// (so DROP/RENAME statements still resolve the existing SchemaID and ObjectID
// while schemas/objects created by earlier steps in the same transaction are
// visible).
func resolvePrivilegeEntries(cat catalog.Reader, tn tenant.Key, isCatalog bool, b *plancache.Bound, stmtKind statements.Kind) ([]idempotency.PrivilegeEntry, bool, error) {
	if b == nil {
		return nil, false, nil
	}
	nonLifecycle := !isCatalog && !bind.IsLifecycleStatement(stmtKind)
	var out []idempotency.PrivilegeEntry
	if b.RequiresAdmin {
		out = append(out, idempotency.AdminPrivilege())
	}
	resolveObj := func(kind idempotency.PrivilegeTargetKind, catKind catalog.ObjectKind, priv authz.Privilege, schema, name types.ValidName) (idempotency.PrivilegeEntry, error) {
		ns, nsFound, err := cat.Name(catalog.NoNamespace, schema.String())
		if err != nil {
			return idempotency.PrivilegeEntry{}, err
		}
		if !nsFound || ns.Kind != catalog.KindNamespace {
			if isCatalog {
				return idempotency.InstancePrivilege(authz.PrivCreateSchema), nil
			}
			return idempotency.AdminPrivilege(), nil
		}
		obj, objFound, err := cat.Name(ns.ID, name.String())
		if err != nil {
			return idempotency.PrivilegeEntry{}, err
		}
		if !objFound || obj.Kind != catKind {
			return idempotency.SchemaPrivilege(authz.PrivAll, ns.ID), nil
		}
		return idempotency.ObjectPrivilege(kind, priv, ns.ID, obj.ID), nil
	}
	for _, req := range b.Privileges {
		type res struct {
			entry idempotency.PrivilegeEntry
			err   error
		}
		r := req.Target.Match(authz.PrivilegeTargetCases[res]{
			Instance: func() res {
				return res{entry: idempotency.InstancePrivilege(req.Privilege)}
			},
			Schema: func(schema types.ValidName) res {
				ns, found, err := cat.Name(catalog.NoNamespace, schema.String())
				if err != nil {
					return res{err: err}
				}
				if !found || ns.Kind != catalog.KindNamespace {
					if isCatalog {
						return res{entry: idempotency.InstancePrivilege(authz.PrivCreateSchema)}
					}
					return res{entry: idempotency.AdminPrivilege()}
				}
				return res{entry: idempotency.SchemaPrivilege(req.Privilege, ns.ID)}
			},
			TenantType: func(id ids.TenantTypeID) res {
				return res{entry: idempotency.TenantTypePrivilege(req.Privilege, id)}
			},
			Table: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetTable, catalog.KindTable, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			Stream: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetStream, catalog.KindStream, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			Queue: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetQueue, catalog.KindQueue, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			Consumer: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetConsumer, catalog.KindConsumer, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			Schedule: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetSchedule, catalog.KindSchedule, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			Event: func(s, n types.ValidName) res {
				e, err := resolveObj(idempotency.PrivTargetEvent, catalog.KindEvent, req.Privilege, s, n)
				return res{entry: e, err: err}
			},
			SystemView: func(v types.ValidName) res {
				sv, ok := systemviews.Lookup(v.String())
				if !ok {
					return res{err: dberr.Internal(errors.New("bound privilege references an unknown system view"))}
				}
				return res{entry: idempotency.SystemViewPrivilege(sv)}
			},
		})
		if r.err != nil {
			return nil, false, r.err
		}
		if !r.entry.Valid() {
			return nil, false, dberr.Internal(errors.New("resolved idempotency privilege entry is invalid"))
		}
		out = append(out, r.entry)
	}
	for _, sv := range b.Sysviews {
		view, ok := systemviews.Lookup(sv.View.String())
		if !ok {
			return nil, false, dberr.Internal(errors.New("bound query references an unknown system view"))
		}
		out = append(out, idempotency.SystemViewPrivilege(view))
	}
	if _, hasTenant := tn.Get(); hasTenant && nonLifecycle {
		out = append(out, idempotency.TenantTypePrivilege(authz.PrivAnyTenant, tn.TypeID()))
	}
	return out, nonLifecycle, nil
}

func (a authorizer) liveSnapshotAtLeast(ctx context.Context, minCatalog logentry.LSN) (catalog.AuthSnapshot, catalog.Scan, func() error, error) {
	metaVer, err := a.router.MetaCatalogVersion(ctx)
	if err != nil {
		return catalog.AuthSnapshot{}, nil, nil, err
	}
	if minCatalog > metaVer {
		if err := a.router.CatchUpCatalog(ctx, minCatalog, shardmap.MetaID); err != nil {
			return catalog.AuthSnapshot{}, nil, nil, err
		}
	}
	v, err := a.router.Meta().Storage().View()
	if err != nil {
		return catalog.AuthSnapshot{}, nil, nil, snapshots.StateStopped()
	}
	if v.CatalogVersion() < minCatalog {
		if cerr := v.Close(); cerr != nil {
			return catalog.AuthSnapshot{}, nil, nil, cerr
		}
		if err := a.router.CatchUpCatalog(ctx, minCatalog, shardmap.MetaID); err != nil {
			return catalog.AuthSnapshot{}, nil, nil, err
		}
		v, err = a.router.Meta().Storage().View()
		if err != nil {
			return catalog.AuthSnapshot{}, nil, nil, snapshots.StateStopped()
		}
	}
	cv := a.catalogs.Take(v.CatalogVersion())
	snap, err := cv.Auth(v.Scan)
	a.catalogs.Release(cv)
	if err != nil {
		return catalog.AuthSnapshot{}, nil, nil, errors.Join(err, v.Close())
	}
	return snap, v.Scan, v.Close, nil
}

func errCommitDenied() error {
	return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential lacks permission to commit this operation"))
}

func checkPrivilegeEntries(lp auth.LivePrincipal, scan catalog.Scan, tn tenant.Key, allowDDLSchemaFallback, lifecycleOnly, forReplay bool, entries []idempotency.PrivilegeEntry) error {
	if slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
		return nil
	}
	cache := catalog.NewNameCache(scan)
	optTn := opt.None[tenant.Key]()
	if _, hasTn := tn.Get(); hasTn {
		optTn = opt.Some(tn)
	}
	boundTn, isBound := lp.Principal().Scope().Tenant()
	for _, entry := range entries {
		err := entry.Match(idempotency.PrivilegeTargetCases[error]{
			Admin: func() error {
				return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("statement requires the admin role"))
			},
			Instance: func(priv authz.Privilege) error {
				if lifecycleOnly {
					return errCommitDenied()
				}
				return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
					Privilege: priv,
					Target:    authz.InstanceTarget(),
				})
			},
			Schema: func(priv authz.Privilege, schemaID ids.ObjectID) error {
				if lifecycleOnly {
					return errCommitDenied()
				}
				sn, found, err := cache.Schema(schemaID)
				if err != nil {
					return err
				}
				if !found {
					if forReplay && allowDDLSchemaFallback {
						return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
							Privilege: authz.PrivCreateSchema,
							Target:    authz.InstanceTarget(),
						})
					}
					return errCommitDenied()
				}
				return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
					Privilege: priv,
					Target:    authz.SchemaTarget(sn),
					Tenant:    optTn,
				})
			},
			TenantType: func(priv authz.Privilege, ttID ids.TenantTypeID) error {
				if lifecycleOnly && ((priv != authz.PrivFence && priv != authz.PrivPurge) || ttID != tn.TypeID()) {
					return errCommitDenied()
				}
				if priv == authz.PrivAnyTenant && isBound && ttID == tn.TypeID() && auth.CheckBoundTenantMatch(boundTn, tn) == nil {
					return nil
				}
				return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
					Privilege: priv,
					Target:    authz.TenantTypeTarget(ttID),
					Tenant:    optTn,
				})
			},
			Object: func(kind idempotency.PrivilegeTargetKind, priv authz.Privilege, schemaID, objectID ids.ObjectID) error {
				if lifecycleOnly {
					return errCommitDenied()
				}
				var catKind catalog.ObjectKind
				var makeTarget func(s, n types.ValidName) authz.PrivilegeTarget
				switch kind {
				case idempotency.PrivTargetTable:
					catKind, makeTarget = catalog.KindTable, authz.TableTarget
				case idempotency.PrivTargetStream:
					catKind, makeTarget = catalog.KindStream, authz.StreamTarget
				case idempotency.PrivTargetQueue:
					catKind, makeTarget = catalog.KindQueue, authz.QueueTarget
				case idempotency.PrivTargetConsumer:
					catKind, makeTarget = catalog.KindConsumer, authz.ConsumerTarget
				case idempotency.PrivTargetSchedule:
					catKind, makeTarget = catalog.KindSchedule, authz.ScheduleTarget
				case idempotency.PrivTargetEvent:
					catKind, makeTarget = catalog.KindEvent, authz.EventTarget
				case idempotency.PrivTargetAdmin, idempotency.PrivTargetInstance,
					idempotency.PrivTargetSchema, idempotency.PrivTargetTenantType,
					idempotency.PrivTargetSystemView:
					return dberr.Internal(errors.New("object privilege entry has a non-object target kind"))
				default:
					return dberr.Internal(errors.New("object privilege entry has an unknown target kind"))
				}
				sn, on, schemaFound, objFound, err := cache.Object(schemaID, objectID, catKind)
				if err != nil {
					return err
				}
				if objFound {
					return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
						Privilege: priv,
						Target:    makeTarget(sn, on),
						Tenant:    optTn,
					})
				}
				if schemaFound {
					return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
						Privilege: authz.PrivAll,
						Target:    authz.SchemaTarget(sn),
						Tenant:    optTn,
					})
				}
				if forReplay && allowDDLSchemaFallback {
					return auth.AuthorizePrivilege(lp, authz.RequiredPrivilege{
						Privilege: authz.PrivCreateSchema,
						Target:    authz.InstanceTarget(),
					})
				}
				return errCommitDenied()
			},
			SystemView: func(view systemviews.View) error {
				if lifecycleOnly {
					return errCommitDenied()
				}
				spec := catalog.SystemViewSpecOf(view)
				var mode authz.SysviewMode
				if _, hasTn := tn.Get(); hasTn {
					mode = authz.SysviewTenantMode(tn)
				} else {
					mode = authz.SysviewNoTenantMode()
				}
				vn, err := catalog.SystemViewValidName(view)
				if err != nil {
					return dberr.Internal(err)
				}
				return auth.AuthorizeSysview(lp, authz.SysviewRequirement{
					View:     vn,
					Category: spec.Category,
					Mode:     mode,
				})
			},
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (a authorizer) checkReplayAuth(ctx context.Context, principal authz.Principal, tn tenant.Key, isCatalog bool, minCatalog logentry.LSN, rec idempotency.Record) (out admission.ReplayAuthOutcome, err error) {
	if principal.IsLoopback() {
		return admission.ReplayAuthAllowed(), nil
	}
	snap, scan, closeFn, err := a.liveSnapshotAtLeast(ctx, minCatalog)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := closeFn(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	liveSnap := snap.WithAuthEnabled(true)
	lp, af := auth.VerifyLiveCredential(principal, a.clock.WallNow(), liveSnap)
	if af != nil {
		return admission.ReplayAuthUnauth(af), nil
	}
	entry := entryDataTx
	if isCatalog {
		entry = entryCatalogTx
	}
	lifecycleOnly, cerr := checkEntry(entry, lp, tn)
	if cerr != nil {
		if de, isDB := errors.AsType[*dberr.Error](cerr); isDB && de.Reason() == reasons.PermissionDenied {
			testport.Scene(testport.AuthReplayDenied)
			return admission.ReplayAuthDenied(admission.ErrRecordedReplayDenied()), nil
		}
		return nil, cerr
	}
	if testport.Enabled && testport.Defect(testport.AuthReplaySkipsPrivilege) {
		return admission.ReplayAuthAllowed(), nil
	}
	privs, recorded := rec.Privileges.Get()
	if !recorded {
		if lp.Principal().Scope().IsUnbound() && slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
			return admission.ReplayAuthAllowed(), nil
		}
		testport.Scene(testport.AuthReplayDenied)
		return admission.ReplayAuthDenied(admission.ErrRecordedReplayDenied()), nil
	}
	allowFallback := recordAllowsDDLSchemaFallback(rec)
	if perr := checkPrivilegeEntries(lp, scan, tn, allowFallback, lifecycleOnly, true, privs); perr != nil {
		if _, isAuth := errors.AsType[*auth.AuthFailureError](perr); isAuth {
			return admission.ReplayAuthUnauth(perr), nil
		}
		if de, isDB := errors.AsType[*dberr.Error](perr); isDB && de.Reason() == reasons.PermissionDenied {
			testport.Scene(testport.AuthReplayDenied)
			return admission.ReplayAuthDenied(admission.ErrRecordedReplayDenied()), nil
		}
		return nil, perr
	}
	return admission.ReplayAuthAllowed(), nil
}

func (a authorizer) verifyCommitAuth(ctx context.Context, principal authz.Principal, tn tenant.Key, isCatalog bool, minCatalog logentry.LSN, privs []idempotency.PrivilegeEntry, nonLifecycle bool) (roles []authz.RoleName, err error) {
	if principal.IsLoopback() {
		return principal.Roles(), nil
	}
	snap, scan, closeFn, err := a.liveSnapshotAtLeast(ctx, minCatalog)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := closeFn(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()
	liveSnap := snap.WithAuthEnabled(true)
	lp, af := auth.VerifyLiveCredential(principal, a.clock.WallNow(), liveSnap)
	if af != nil {
		return nil, af
	}
	entry := entryDataTx
	if isCatalog {
		entry = entryCatalogTx
	}
	lifecycleOnly, cerr := checkEntry(entry, lp, tn)
	if cerr != nil {
		if de, isDB := errors.AsType[*dberr.Error](cerr); isDB && de.Reason() == reasons.PermissionDenied {
			testport.Scene(testport.AuthCommitDeniedAfterRevoke)
		}
		return nil, cerr
	}
	if lifecycleOnly && nonLifecycle {
		testport.Scene(testport.AuthCommitDeniedAfterRevoke)
		return nil, dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is authorized only for tenant lifecycle statements"))
	}
	if perr := checkPrivilegeEntries(lp, scan, tn, isCatalog, lifecycleOnly, false, privs); perr != nil {
		if de, isDB := errors.AsType[*dberr.Error](perr); isDB && de.Reason() == reasons.PermissionDenied {
			testport.Scene(testport.AuthCommitDeniedAfterRevoke)
		}
		return nil, perr
	}
	return lp.DirectRoles(), nil
}

// catalogSteps binds and authorizes every step of an ExecuteCatalogTx probe
// before revealing IDEMPOTENCY_KEY_REUSED or recorded-key permission denials.
func (a authorizer) catalogSteps(ctx context.Context, tx *txn.Tx, b *batchRun, allowBindErrOnNotFound bool) error {
	if b.auth == nil || !b.hasDDL {
		return nil
	}
	cc, ok := b.auth.(catalogBatchAuth)
	if !ok || cc.cap.Principal().IsLoopback() {
		return nil
	}
	lp, _, err := a.verify(cc.cap.Principal(), func() (catalog.AuthSnapshot, error) {
		return a.liveSnapshot(ctx)
	})
	if err != nil {
		return err
	}
	if _, err := checkEntry(entryCatalogTx, lp, tx.Tenant()); err != nil {
		return err
	}
	createdSchemas := map[string]bool{}
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	for i := range b.steps {
		req := bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: b.readOnly, Paginated: b.page(i).Size > 0}
		cp, berr := b.plans.LookupPlanWithScan(tx, scan, b.parsed[i], req, nil)
		if aerr := authorizeBound(lp, tx.Tenant(), cp.Bound, false, b.parsed[i].Statement.Kind()); aerr != nil {
			return AtStep(i, aerr)
		}
		if berr != nil && allowBindErrOnNotFound {
			if de, isDB := errors.AsType[*dberr.Error](berr); isDB && de.Reason() == reasons.ObjectNotFound {
				if !referencesCreatedSchema(b.parsed[i].Statement, createdSchemas) {
					return AtStep(i, berr)
				}
			} else {
				return AtStep(i, berr)
			}
		}
		if cs, isCS := b.parsed[i].Statement.(*syntax.CreateSchema); isCS && cs.Name != nil {
			createdSchemas[cs.Name.Name] = true
		}
	}
	return nil
}

func referencesCreatedSchema(st syntax.Statement, created map[string]bool) bool {
	if len(created) == 0 {
		return false
	}
	var name *syntax.ObjectName
	switch s := st.(type) {
	case *syntax.CreateTable:
		name = s.Name
	case *syntax.AlterTable:
		name = s.Name
	case *syntax.DropTable:
		name = s.Name
	case *syntax.CreateType:
		name = s.Name
	case *syntax.DropType:
		name = s.Name
	case *syntax.CreateEvent:
		name = s.Name
	case *syntax.AlterEvent:
		name = s.Name
	case *syntax.DropEvent:
		name = s.Name
	case *syntax.CreateStream:
		name = s.Name
	case *syntax.AlterStream:
		name = s.Name
	case *syntax.DropStream:
		name = s.Name
	case *syntax.CreateQueue:
		name = s.Name
	case *syntax.AlterQueue:
		name = s.Name
	case *syntax.DropQueue:
		name = s.Name
	case *syntax.CreateConsumer:
		name = s.Name
	case *syntax.AlterConsumer:
		name = s.Name
	case *syntax.DropConsumer:
		name = s.Name
	case *syntax.CreateSchedule:
		name = s.Name
	case *syntax.AlterSchedule:
		name = s.Name
	case *syntax.DropSchedule:
		name = s.Name
	}
	return name != nil && name.Schema != nil && created[name.Schema.Name]
}
