package queryprocessor

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// ValidateWatchRequest parses sql, checks Watch single-partition SELECT and
// pagination rules, and validates afterWatermark syntax, partition, and DB ID
// without acquiring a slotgate or Watch slot.
func ValidateWatchRequest(p *Processor, tn tenant.Key, sql string, params ParamMap, pageSize uint32, pageToken, afterWatermark string) error {
	if _, err := parseWatchQuery(sql, tn, params, pageSize, pageToken); err != nil {
		return err
	}
	if afterWatermark != "" {
		if _, err := decodeWatermarkForRequest(p, tn, afterWatermark, "after_watermark"); err != nil {
			return err
		}
	}
	return nil
}

// CheckWatchPrincipal verifies that lp remains live, satisfies Watch entry
// scope and tenant-type rules for tn, and still holds SELECT on every
// surviving referenced object in targets (plus any ExtraPrivileges). Dropped
// objects and schemas are skipped so DROP emits WATCH_STATE_CHANGED rather
// than PERMISSION_DENIED.
func CheckWatchPrincipal(lp auth.LivePrincipal, tn tenant.Key, targets WatchSurvivingTargets) error {
	if _, err := auth.AuthorizeQuery(lp, tn); err != nil {
		return err
	}
	snap, ok := lp.Snapshot()
	if !ok {
		return dberr.New(reasons.Unauthenticated, "authentication failed")
	}
	_, hasTenant := tn.Get()
	for _, objID := range targets.ObjectIDs {
		ident, exists := snap.ObjectIdentityByID(objID)
		if !exists {
			continue
		}
		if _, schemaExists := snap.SchemaTargetByID(ident.SchemaID); !schemaExists {
			continue
		}
		target := ident.PrivilegeTarget()
		if !target.Valid() {
			continue
		}
		req := authz.RequiredPrivilege{
			Privilege: authz.PrivSelect,
			Target:    target,
		}
		if hasTenant {
			req.Tenant = opt.Some(tn)
		}
		if err := auth.AuthorizePrivilege(lp, req); err != nil {
			return err
		}
	}
	for _, req := range targets.ExtraPrivileges {
		if hasTenant {
			req.Tenant = opt.Some(tn)
		}
		if err := auth.AuthorizePrivilege(lp, req); err != nil {
			return err
		}
	}
	return nil
}

func parseWatchQuery(sql string, tn tenant.Key, params ParamMap, pageSize uint32, pageToken string) (*syntax.Parsed, error) {
	parsed, err := parse(sql, statements.RpcQuery, tn, params, pageSize > 0)
	if err != nil {
		return nil, err
	}
	if _, ok := parsed.Statement.(*syntax.Query); !ok {
		return nil, dberr.New(reasons.InvalidRequest, "Watch only accepts SELECT statements")
	}
	if crossTenant(parsed.Statement) {
		return nil, dberr.New(reasons.InvalidRequest, "Watch does not accept CROSS TENANT queries; send a single-partition SELECT")
	}
	if err := checkPageStatement(parsed, pageSize, pageToken); err != nil {
		return nil, err
	}
	return parsed, nil
}

func authorizeWatchPrivileges(sp *Processor, load authSnapshotSource, cap auth.QueryCap, tn tenant.Key, reqs []authz.RequiredPrivilege) error {
	if cap.Principal().IsLoopback() {
		return nil
	}
	lp, _, err := sp.auth.verify(cap.Principal(), load)
	if err != nil {
		return err
	}
	if _, err := auth.AuthorizeQuery(lp, tn); err != nil {
		return err
	}
	_, hasTenant := tn.Get()
	for _, r := range reqs {
		if hasTenant {
			r.Tenant = opt.Some(tn)
		}
		if err := auth.AuthorizePrivilege(lp, r); err != nil {
			return err
		}
	}
	return nil
}

func resolveWatchTargets(cat catalog.Reader, reqs []authz.RequiredPrivilege) (WatchSurvivingTargets, error) {
	if len(reqs) == 0 {
		return WatchSurvivingTargets{}, nil
	}
	var (
		objIDs []ids.ObjectID
		extras []authz.RequiredPrivilege
	)
	type resolvedObj struct {
		schema string
		name   string
		kind   catalog.ObjectKind
		ok     bool
	}
	for _, req := range reqs {
		if req.Privilege != authz.PrivSelect {
			extras = append(extras, req)
			continue
		}
		ro := req.Target.Match(authz.PrivilegeTargetCases[resolvedObj]{
			Instance:   func() resolvedObj { return resolvedObj{} },
			Schema:     func(types.ValidName) resolvedObj { return resolvedObj{} },
			TenantType: func(ids.TenantTypeID) resolvedObj { return resolvedObj{} },
			Table: func(s, n types.ValidName) resolvedObj {
				return resolvedObj{schema: s.String(), name: n.String(), kind: catalog.KindTable, ok: true}
			},
			Stream: func(s, n types.ValidName) resolvedObj {
				return resolvedObj{schema: s.String(), name: n.String(), kind: catalog.KindStream, ok: true}
			},
			Queue: func(s, n types.ValidName) resolvedObj {
				return resolvedObj{schema: s.String(), name: n.String(), kind: catalog.KindQueue, ok: true}
			},
			Consumer: func(s, n types.ValidName) resolvedObj {
				return resolvedObj{schema: s.String(), name: n.String(), kind: catalog.KindConsumer, ok: true}
			},
			Schedule: func(s, n types.ValidName) resolvedObj {
				return resolvedObj{schema: s.String(), name: n.String(), kind: catalog.KindSchedule, ok: true}
			},
			SystemView: func(types.ValidName) resolvedObj { return resolvedObj{} },
		})
		if !ro.ok {
			extras = append(extras, req)
			continue
		}
		nsID := catalog.PublicID
		if ro.schema != catalog.PublicName {
			nsTarget, found, err := cat.Name(catalog.NoNamespace, ro.schema)
			if err != nil {
				return WatchSurvivingTargets{}, err
			}
			if !found || nsTarget.Kind != catalog.KindNamespace {
				continue
			}
			nsID = nsTarget.ID
		}
		target, found, err := cat.Name(nsID, ro.name)
		if err != nil {
			return WatchSurvivingTargets{}, err
		}
		if !found || target.Kind != ro.kind {
			continue
		}
		objIDs = append(objIDs, target.ID)
	}
	slices.Sort(objIDs)
	objIDs = slices.Compact(objIDs)
	return WatchSurvivingTargets{ObjectIDs: objIDs, ExtraPrivileges: extras}, nil
}

func checkWatchEvictAndAuthAndFence(sp *Processor, req WatchRequest, surviving WatchSurvivingTargets) error {
	if evErr := watchEvictErr(req); evErr != nil {
		return evErr
	}
	if req.CheckLiveAuth != nil {
		lpOpt, err := req.CheckLiveAuth()
		if err != nil {
			return err
		}
		if lp, ok := lpOpt.Get(); ok {
			if err := CheckWatchPrincipal(lp, req.Tenant, surviving); err != nil {
				return err
			}
		}
	}
	if _, hasTenant := req.Tenant.Get(); hasTenant {
		v, err := sp.storage.View()
		if err != nil {
			return snapshots.StateStopped()
		}
		ferr := sp.admitRead(v.Get, req.Tenant, req.Fence)
		cerr := v.Close()
		if ferr != nil {
			return ferr
		}
		if cerr != nil {
			return cerr
		}
	}
	return nil
}

func watchEvictErr(req WatchRequest) error {
	if req.EvictErr == nil {
		return nil
	}
	return req.EvictErr()
}

func watchFenceError(sp *Processor, o WatchOutcomeFenced) error {
	typeName, err := sp.tenantTypeName(o.Tenant.TypeID())
	if err != nil {
		return err
	}
	fields := []dberr.FieldValue{
		dberr.FieldIdent(reasons.MetadataTenantType, typeName),
		dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(o.Tenant)),
	}
	if fid, ok := o.FenceID.Get(); ok {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataFenceId, dberr.IdentOf(fid)))
		return dberr.New(
			reasons.TenantFenced,
			"the tenant is fenced, and the fence_token of the watch does not match the fence; send it again with the matching fence_token, or after UNFENCE TENANT",
			fields...,
		)
	}
	return dberr.New(
		reasons.TenantFenced,
		"the tenant is not fenced with the fence_token of the watch; send it again without fence_token",
		fields...,
	)
}
