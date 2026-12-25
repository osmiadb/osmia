package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func controlJob(p *Processor, ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, cap auth.JobCap) (ControlJobResult, error) {
	if err := cap.CheckTenant(tn); err != nil {
		return ControlJobResult{}, err
	}
	parsed, err := parse(sql, statements.RpcControlJob, tn, params, false)
	if err != nil {
		return ControlJobResult{}, err
	}
	jc, ok := parsed.Statement.(*syntax.JobControl)
	if !ok {
		return ControlJobResult{}, fmt.Errorf("the statement of the class of job control is a %s", parsed.Statement.Kind().Name())
	}
	if err := checkParamNames(params, parsed.ParamTokens); err != nil {
		return ControlJobResult{}, err
	}
	release, err := p.slots.BeginSlot(slotgate.Bypass)
	if err != nil {
		return ControlJobResult{}, err
	}
	defer release()

	_, hasTenant := tn.Get()
	var tenantShard Shard
	if hasTenant {
		id, _ := tn.Get()
		tenantShard, err = p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return ControlJobResult{}, err
		}
		if err := p.catchUpCatalog(ctx, tenantShard.ID()); err != nil {
			return ControlJobResult{}, err
		}
	} else if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlJobResult{}, err
	}
	lp, authSnap, err := p.auth.controlJob(ctx, cap, tn)
	if err != nil {
		return ControlJobResult{}, err
	}
	if hasTenant {
		stops := jc.Op == syntax.JobControlPause || jc.Op == syntax.JobControlKill
		owner := p
		if tenantShard != nil {
			if sp, ok := tenantShard.Processor(); ok {
				owner = sp
			}
		}
		if fence.Has() || !stops {
			cur, fenced, err := owner.adj.TenantFence(sharedrefs.RefTenant(tn))
			if err != nil {
				return ControlJobResult{}, err
			}
			if err := owner.decideFence(tn, cur, fenced, fence, commitrequest.FenceTransition{}); err != nil {
				return ControlJobResult{}, err
			}
		}
		jobID, err := evalJobControlID(p, ctx, parsed, jc, params)
		if err != nil {
			return ControlJobResult{}, err
		}
		found, err := hasJobOnShard(ctx, tenantShard, owner, jobID)
		if err != nil {
			return ControlJobResult{}, err
		}
		if !found {
			return ControlJobResult{}, jobNotFoundErr(jobID)
		}
		metaProc, _ := metaProcessorOf(p)
		return controlJobOnShard(ctx, p, owner, metaProc, tn, parsed, jc, jobID, cap, lp, authSnap)
	}

	jobID, err := evalJobControlID(p, ctx, parsed, jc, params)
	if err != nil {
		return ControlJobResult{}, err
	}
	metaProc, hasMeta := metaProcessorOf(p)
	if !p.sharedRefs.IsMultiShard() {
		found, err := hasJobOnShard(ctx, nil, metaProc, jobID)
		if err != nil {
			return ControlJobResult{}, err
		}
		if !found {
			return ControlJobResult{}, jobNotFoundErr(jobID)
		}
		return controlJobOnShard(ctx, p, metaProc, metaProc, tenant.Key{}, parsed, jc, jobID, cap, lp, authSnap)
	}

	globalShard := p.router.Global()
	var globalProc *Processor
	if globalShard != nil {
		if sp, ok := globalShard.Processor(); ok {
			globalProc = sp
		}
	}
	metaFound, metaErr := hasJobOnShard(ctx, p.router.Meta(), metaProc, jobID)
	if metaFound && metaErr == nil {
		if !hasMeta {
			return ControlJobResult{}, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
		}
		return controlJobOnShard(ctx, p, metaProc, metaProc, tenant.Key{}, parsed, jc, jobID, cap, lp, authSnap)
	}
	globalFound, globalErr := hasJobOnShard(ctx, globalShard, globalProc, jobID)
	if globalFound && globalErr == nil {
		if globalProc == nil {
			return ControlJobResult{}, dberr.New(reasons.LeaderUnavailable, "the global shard leader is unavailable")
		}
		return controlJobOnShard(ctx, p, globalProc, metaProc, tenant.Key{}, parsed, jc, jobID, cap, lp, authSnap)
	}
	if errors.Is(metaErr, context.Canceled) || errors.Is(metaErr, context.DeadlineExceeded) {
		return ControlJobResult{}, metaErr
	}
	if errors.Is(globalErr, context.Canceled) || errors.Is(globalErr, context.DeadlineExceeded) {
		return ControlJobResult{}, globalErr
	}
	if metaErr != nil {
		return ControlJobResult{}, metaErr
	}
	if globalErr != nil {
		return ControlJobResult{}, globalErr
	}
	return ControlJobResult{}, jobNotFoundErr(jobID)
}

func metaProcessorOf(p *Processor) (*Processor, bool) {
	if !p.sharedRefs.IsMultiShard() {
		return p, true
	}
	if m := p.router.Meta(); m != nil {
		if sp, ok := m.Processor(); ok {
			return sp, true
		}
	}
	return nil, false
}

func evalJobControlID(p *Processor, ctx context.Context, parsed *syntax.Parsed, jc *syntax.JobControl, params ParamMap) (ids.JobID, error) {
	what := jobControlVerb(jc.Op)
	bound, paramTable, err := bind.BindKillUUID(parsed, jc.ID, what)
	if err != nil {
		return ids.JobID{}, err
	}
	values, err := namedParams(params, paramTable)
	if err != nil {
		return ids.JobID{}, err
	}
	req := newRequest(ctx, tenant.Key{})
	env := &bind.Env{
		Params: values,
		Now:    p.now().Truncate(time.Microsecond),
		IDs:    p.lead,
		Work:   req.Transaction(nil).Statement(),
	}
	u, err := bind.KillUUIDValue(bound, env, what)
	if err != nil {
		return ids.JobID{}, err
	}
	jid, err := ids.JobIDFromBytes(u[:])
	if err != nil {
		// The value has the size of a job ID, so it is the zero UUID.
		return ids.JobID{}, jobNotFoundErr(ids.JobID{})
	}
	return jid, nil
}

func hasJobOnShard(ctx context.Context, sh Shard, proc *Processor, jobID ids.JobID) (bool, error) {
	if proc != nil {
		lsn, err := proc.readLSN(ctx)
		if err != nil {
			return false, err
		}
		if err := proc.waitApplied(ctx, lsn); err != nil {
			return false, err
		}
		v, err := proc.storage.View()
		if err != nil {
			return false, snapshots.StateStopped()
		}
		_, found, err := v.Get(keyspace.JobKey(jobID))
		return found, errors.Join(err, v.Close())
	}
	if sh == nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	lsn, err := snapshots.ReadLSN(ctx, sh.Journal())
	if err != nil {
		return false, err
	}
	select {
	case <-sh.Storage().Wait(lsn):
	case <-ctx.Done():
		return false, ctx.Err()
	}
	v, err := sh.Storage().View()
	if err != nil {
		return false, snapshots.StateStopped()
	}
	_, found, err := v.Get(keyspace.JobKey(jobID))
	return found, errors.Join(err, v.Close())
}

func controlJobOnShard(
	ctx context.Context,
	entry, owner, metaProc *Processor,
	tn tenant.Key,
	parsed *syntax.Parsed,
	jc *syntax.JobControl,
	jobID ids.JobID,
	cap auth.JobCap,
	lp auth.LivePrincipal,
	authSnap catalog.AuthSnapshot,
) (ControlJobResult, error) {
	if owner != entry {
		release, err := owner.slots.BeginSlot(slotgate.Bypass)
		if err != nil {
			return ControlJobResult{}, err
		}
		defer release()
	}
	var seen logentry.LSN
	for {
		res, found, err := controlJobOnce(ctx, owner, metaProc, tn, parsed, jc, jobID, cap, lp, authSnap, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return ControlJobResult{}, err
		}
		if !found {
			return ControlJobResult{}, jobNotFoundErr(jobID)
		}
		return res, nil
	}
}

func controlJobOnce(
	ctx context.Context,
	owner, metaProc *Processor,
	tn tenant.Key,
	parsed *syntax.Parsed,
	jc *syntax.JobControl,
	jobID ids.JobID,
	cap auth.JobCap,
	lp auth.LivePrincipal,
	entryAuthSnap catalog.AuthSnapshot,
	seen logentry.LSN,
) (res ControlJobResult, found bool, retErr error) {
	s, err := owner.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlJobResult{}, false, err
	}
	snapCatalog := s.Catalog().Version()
	tx := owner.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	closeTx := func() error {
		if !txOpen {
			return nil
		}
		txOpen = false
		return tx.Close()
	}
	defer func() {
		if cerr := closeTx(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()

	rec, exists, err := readMetaJobInTx(tx, jobID)
	if err != nil || !exists {
		return ControlJobResult{}, exists, err
	}
	if !jobMatchesScope(rec.Spec, tn) {
		return ControlJobResult{}, false, nil
	}

	var (
		privs      []idempotency.PrivilegeEntry
		canSeeJobs = true
	)
	if !cap.Principal().IsLoopback() {
		authSnap := entryAuthSnap
		metaScan := func(lower, upper []byte, fn func(key, value []byte) error) error {
			return tx.Scan(nil, lower, upper, fn)
		}
		var closeMetaView func() error
		if owner == metaProc {
			loaded, aerr := s.Catalog().Auth(metaScan)
			if aerr != nil {
				return ControlJobResult{}, true, aerr
			}
			authSnap = loaded.WithAuthEnabled(true)
		} else {
			if metaProc == nil {
				return ControlJobResult{}, true, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
			}
			mv, merr := metaProc.storage.View()
			if merr != nil {
				return ControlJobResult{}, true, snapshots.StateStopped()
			}
			closeMetaView = mv.Close
			metaScan = mv.Scan
		}
		allowed, p, vis, aerr := authorizeJobControlRecord(lp, authSnap, metaScan, rec)
		if closeMetaView != nil {
			aerr = errors.Join(aerr, closeMetaView())
		}
		if aerr != nil {
			return ControlJobResult{}, true, aerr
		}
		canSeeJobs = vis
		if !allowed {
			if canSeeJobs {
				return ControlJobResult{}, true, dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("credential lacks permission to control job %s", dberr.IdentOf(jobID)))
			}
			return ControlJobResult{}, true, jobNotFoundErr(jobID)
		}
		privs = p
	}

	kind := rec.Spec.Kind()
	state := rec.State()
	full := diskfull.IsFull(owner.diskFull)
	switch jc.Op {
	case syntax.JobControlPause:
		switch state {
		case jobfmt.JobStatePaused:
			stopSeq := rec.StopSeq
			if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
				if tbl, ok, terr := readTableInTx(tx, ddlSpec.TableID); terr != nil {
					return ControlJobResult{}, true, terr
				} else if ok {
					if hdr, hasHdr := findPendingHeader(tbl, jobID); hasHdr && hdr.StopSeq > stopSeq {
						stopSeq = hdr.StopSeq
					}
				}
			}
			if err := closeTx(); err != nil {
				return ControlJobResult{}, true, err
			}
			if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: stopSeq}, snapCatalog); err != nil {
				return ControlJobResult{}, true, err
			}
			return ControlJobResult{State: jobfmt.JobStatePaused.String(), Changed: false}, true, nil
		case jobfmt.JobStateRunning:
			newStopSeq := rec.StopSeq
			if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
				tbl, tblFound, terr := readTableInTx(tx, ddlSpec.TableID)
				if terr != nil {
					return ControlJobResult{}, true, terr
				}
				if tblFound {
					if _, hasHdr := findPendingHeader(tbl, jobID); hasHdr {
						updated, serr := catalog.SetPendingDDLPaused(tbl, jobID, true)
						if serr != nil {
							return ControlJobResult{}, true, serr
						}
						if hdr, hasNew := findPendingHeader(updated, jobID); hasNew {
							newStopSeq = hdr.StopSeq
						}
						if perr := putTableDescriptorInTx(tx, ddlSpec.NamespaceID, ddlSpec.TableID, updated); perr != nil {
							return ControlJobResult{}, true, perr
						}
					}
				}
			}
			rec.StopSeq = newStopSeq
			rec.Status = jobfmt.StatusPaused{}
			jobKey := keyspace.JobKey(jobID)
			encoded, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				return ControlJobResult{}, true, dberr.Internal(err)
			}
			if err := tx.Put(jobKey, encoded); err != nil {
				return ControlJobResult{}, true, err
			}
			audits, err := jobControlAudits(owner, parsed, tn, jobID)
			if err != nil {
				return ControlJobResult{}, true, err
			}
			ca := &commitAuth{
				principal:  cap.Principal(),
				tenant:     tn,
				isCatalog:  owner == metaProc,
				privileges: privs,
				audits:     audits,
			}
			txOpen = false
			cr, err := owner.commitCatalog(ctx, tx, owner.adj.Commit, commitrequest.DiskFullAdmitClient, ca, jobStateChangedEvent{id: jobID, kind: kind, state: jobfmt.JobStatePaused})
			if err != nil {
				return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
			}
			commitLSN := snapCatalog
			if cr.committed {
				commitLSN = cr.catalogVersion
			}
			if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: newStopSeq}, commitLSN); err != nil {
				return ControlJobResult{}, true, err
			}
			return ControlJobResult{State: jobfmt.JobStatePaused.String(), Changed: true}, true, nil
		case jobfmt.JobStateSucceeded, jobfmt.JobStateFailed, jobfmt.JobStateKilled:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		default:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		}

	case syntax.JobControlResume:
		switch state {
		case jobfmt.JobStateKilled:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		case jobfmt.JobStateFailed:
			if kind == jobfmt.JobKindDDL {
				return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
			}
		case jobfmt.JobStateRunning, jobfmt.JobStateSucceeded:
			if full {
				return ControlJobResult{}, true, diskfull.Err(dberr.Sprintf("RESUME JOB %s is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", dberr.IdentOf(jobID)))
			}
			return ControlJobResult{State: state.String(), Changed: false}, true, nil
		case jobfmt.JobStatePaused:
		default:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		}
		if full {
			return ControlJobResult{}, true, diskfull.Err(dberr.Sprintf("RESUME JOB %s is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", dberr.IdentOf(jobID)))
		}
		newStopSeq := rec.StopSeq
		if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
			tbl, tblFound, terr := readTableInTx(tx, ddlSpec.TableID)
			if terr != nil {
				return ControlJobResult{}, true, terr
			}
			if tblFound {
				if _, hasHdr := findPendingHeader(tbl, jobID); hasHdr {
					updated, serr := catalog.SetPendingDDLPaused(tbl, jobID, false)
					if serr != nil {
						return ControlJobResult{}, true, serr
					}
					if hdr, hasNew := findPendingHeader(updated, jobID); hasNew {
						newStopSeq = hdr.StopSeq
					}
					if perr := putTableDescriptorInTx(tx, ddlSpec.NamespaceID, ddlSpec.TableID, updated); perr != nil {
						return ControlJobResult{}, true, perr
					}
				}
			}
		}
		rec.StopSeq = newStopSeq
		rec.Status = jobfmt.StatusRunning{}
		jobKey := keyspace.JobKey(jobID)
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return ControlJobResult{}, true, dberr.Internal(err)
		}
		if err := tx.Put(jobKey, encoded); err != nil {
			return ControlJobResult{}, true, err
		}
		audits, err := jobControlAudits(owner, parsed, tn, jobID)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		ca := &commitAuth{
			principal:  cap.Principal(),
			tenant:     tn,
			isCatalog:  owner == metaProc,
			privileges: privs,
			audits:     audits,
		}
		txOpen = false
		_, err = owner.commitCatalog(ctx, tx, owner.adj.Commit, commitrequest.DiskFullRejectClient, ca, jobStateChangedEvent{id: jobID, kind: kind, state: jobfmt.JobStateRunning})
		if err != nil {
			return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
		}
		return ControlJobResult{State: jobfmt.JobStateRunning.String(), Changed: true}, true, nil

	case syntax.JobControlKill:
		switch state {
		case jobfmt.JobStateKilled:
			if err := closeTx(); err != nil {
				return ControlJobResult{}, true, err
			}
			if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, snapCatalog); err != nil {
				return ControlJobResult{}, true, err
			}
			return ControlJobResult{State: jobfmt.JobStateKilled.String(), Changed: false}, true, nil
		case jobfmt.JobStateSucceeded:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		case jobfmt.JobStateFailed:
			if kind == jobfmt.JobKindDDL {
				return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
			}
		case jobfmt.JobStateRunning, jobfmt.JobStatePaused:
		default:
			return ControlJobResult{}, true, invalidJobStateErr(jc.Op, jobID, state)
		}
		if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
			if err := abortPendingDDLInTx(tx, ddlSpec.TableID, jobID); err != nil {
				return ControlJobResult{}, true, err
			}
		}
		if rec.StopSeq < math.MaxUint64 {
			rec.StopSeq++
		}
		rec.Status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicros(math.MaxInt64)}
		jobKey := keyspace.JobKey(jobID)
		placeholder, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return ControlJobResult{}, true, dberr.Internal(err)
		}
		if err := tx.Put(jobKey, placeholder); err != nil {
			return ControlJobResult{}, true, err
		}
		audits, err := jobControlAudits(owner, parsed, tn, jobID)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		ca := &commitAuth{
			principal:  cap.Principal(),
			tenant:     tn,
			isCatalog:  owner == metaProc,
			privileges: privs,
			audits:     audits,
		}
		txOpen = false
		cr, err := owner.commitCatalog(ctx, tx, stampJobSend(owner.adj.Commit, jobKey, func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
			r := rec
			r.Status = jobfmt.StatusKilled{FinishedAt: at}
			return r, nil
		}), commitrequest.DiskFullAdmitClient, ca, jobStateChangedEvent{id: jobID, kind: kind, state: jobfmt.JobStateKilled})
		if err != nil {
			return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
		}
		commitLSN := snapCatalog
		if cr.committed {
			commitLSN = cr.catalogVersion
		}
		if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, commitLSN); err != nil {
			return ControlJobResult{}, true, err
		}
		return ControlJobResult{State: jobfmt.JobStateKilled.String(), Changed: true}, true, nil
	default:
		return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("unknown job control op %d", jc.Op))
	}
}

func jobMatchesScope(spec jobfmt.JobSpec, tn tenant.Key) bool {
	_, hasTenant := tn.Get()
	switch spec.(type) {
	case jobfmt.DDLJobSpec:
		return !hasTenant
	default:
		return false
	}
}

func authorizeJobControlRecord(
	lp auth.LivePrincipal,
	authSnap catalog.AuthSnapshot,
	metaScan catalog.Scan,
	rec jobfmt.JobRecord,
) (allowed bool, privs []idempotency.PrivilegeEntry, canSeeJobs bool, err error) {
	roles := lp.ExpandedRoles()
	if slices.Contains(roles, authz.RoleAdmin()) {
		return true, []idempotency.PrivilegeEntry{idempotency.AdminPrivilege()}, true, nil
	}
	canSeeJobs = authSnap.CanSelectSystemJobs(roles)
	if rec.Owner.Kind() == jobfmt.JobOwnerMigration {
		return false, nil, canSeeJobs, nil
	}
	switch sp := rec.Spec.(type) {
	case jobfmt.DDLJobSpec:
		schemaName, found, serr := catalog.NewNameCache(metaScan).Schema(sp.NamespaceID)
		if serr != nil {
			return false, nil, canSeeJobs, serr
		}
		if !found {
			return false, nil, canSeeJobs, nil
		}
		if authSnap.HasPrivilege(roles, authz.RequiredPrivilege{
			Privilege: authz.PrivAlter,
			Target:    authz.SchemaTarget(schemaName),
		}) {
			return true, []idempotency.PrivilegeEntry{idempotency.SchemaPrivilege(authz.PrivAlter, sp.NamespaceID)}, canSeeJobs, nil
		}
		return false, nil, canSeeJobs, nil
	default:
		return false, nil, canSeeJobs, nil
	}
}

func readTableInTx(tx interface {
	Get(catalog.ReadSource, []byte) ([]byte, bool, error)
}, tableID ids.ObjectID) (*catalog.Table, bool, error) {
	raw, found, err := tx.Get(nil, catalog.DescriptorKey(tableID))
	if err != nil || !found {
		return nil, false, err
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		return nil, false, err
	}
	tbl, ok := desc.(*catalog.Table)
	if !ok {
		return nil, false, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", tableID, desc))
	}
	return tbl, true, nil
}

func putTableDescriptorInTx(tx interface {
	Scan(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error
	Get(catalog.ReadSource, []byte) ([]byte, bool, error)
	Put([]byte, []byte) error
	CatalogBytes() (int64, error)
}, schemaID, tableID ids.ObjectID, tbl *catalog.Table) error {
	descKey := catalog.DescriptorKey(tableID)
	oldBytes, _, err := tx.Get(nil, descKey)
	if err != nil {
		return err
	}
	encoded, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		return err
	}
	tblIdent, _ := resolveTableIdent(func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}, schemaID, tableID)
	if err := catalog.CheckDefinition(tbl, tblIdent, encoded); err != nil {
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	if err := catalog.CheckGrowth(before, before+int64(len(encoded)-len(oldBytes))); err != nil {
		return err
	}
	return tx.Put(descKey, encoded)
}

func abortPendingDDLInTx(tx interface {
	Get(catalog.ReadSource, []byte) ([]byte, bool, error)
	Put([]byte, []byte) error
	DeleteRange([]byte, opt.Val[[]byte]) error
}, tableID ids.ObjectID, jobID ids.JobID) error {
	oldTbl, found, err := readTableInTx(tx, tableID)
	if err != nil || !found {
		return err
	}
	if _, hasPending := findPendingHeader(oldTbl, jobID); !hasPending {
		return nil
	}
	peers, err := loadOnlineDDLPeersInTx(tx, oldTbl, jobID)
	if err != nil {
		return err
	}
	abortedTbl, updatedPeers, err := catalog.AbortOnlineDDL(oldTbl, jobID, peers)
	if err != nil {
		return err
	}
	encoded, err := catalog.EncodeDescriptor(abortedTbl)
	if err != nil {
		return err
	}
	if err := tx.Put(catalog.DescriptorKey(tableID), encoded); err != nil {
		return err
	}
	for _, p := range oldTbl.PendingDDL {
		if p == nil || p.DDLHeader().JobID != jobID {
			continue
		}
		if op, ok := p.(catalog.PendingSetColumnTenantType); ok {
			ntKey := catalog.DescriptorKey(catalog.ObjectID(op.TenantTypeID))
			rawNT, ntFound, gerr := tx.Get(nil, ntKey)
			if gerr != nil {
				return gerr
			}
			if !ntFound {
				return dberr.Internal(fmt.Errorf("nominal type %d referenced by pending DDL job %s on table %d not found", op.TenantTypeID, jobID, tableID))
			}
			desc, derr := catalog.DecodeDescriptor(catalog.ObjectID(op.TenantTypeID), rawNT)
			if derr != nil {
				return derr
			}
			nt, isNT := desc.(*catalog.NominalType)
			if !isNT {
				return dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.NominalType", op.TenantTypeID, desc))
			}
			nt = nt.Clone()
			nt.RemoveUser(tableID, op.ColumnID)
			newNT, eerr := catalog.EncodeDescriptor(nt)
			if eerr != nil {
				return eerr
			}
			if perr := tx.Put(ntKey, newNT); perr != nil {
				return perr
			}
		}
	}
	if err := putUpdatedPeersInTx(tx, updatedPeers); err != nil {
		return err
	}
	spans, err := catalog.DroppedSpans(oldTbl, abortedTbl)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if err := tx.DeleteRange(sp.Start, opt.Some(sp.End)); err != nil {
			return err
		}
	}
	return nil
}

func jobControlAudits(p *Processor, parsed *syntax.Parsed, tn tenant.Key, jobID ids.JobID) ([]interactive.AuditEntry, error) {
	tenantType, err := resolveTenantTypeIdent(p, tn)
	if err != nil {
		return nil, err
	}
	entry, ok := buildAuditEntry(parsed, tn, tenantType)
	if !ok {
		return nil, nil
	}
	entry.JobID = opt.Some(jobID)
	return []interactive.AuditEntry{entry}, nil
}

func hideRevokedJobErr(err error, canSeeJobs bool, jobID ids.JobID) error {
	if canSeeJobs {
		return err
	}
	if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.PermissionDenied {
		return jobNotFoundErr(jobID)
	}
	return err
}

func jobControlVerb(op syntax.JobControlOp) dberr.ConstMsg {
	switch op {
	case syntax.JobControlPause:
		return "PAUSE JOB"
	case syntax.JobControlResume:
		return "RESUME JOB"
	case syntax.JobControlKill:
		return "KILL JOB"
	default:
		return "JOB"
	}
}

func jobNotFoundErr(jobID ids.JobID) error {
	id := dberr.IdentOf(jobID)
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the job %s does not exist", id),
		dberr.Field(reasons.MetadataObjectType, "JOB"),
		dberr.FieldIdent(reasons.MetadataObjectName, id))
}

func invalidJobStateErr(op syntax.JobControlOp, jobID ids.JobID, state jobfmt.JobState) error {
	return dberr.NewMsg(reasons.InvalidState, dberr.Sprintf("cannot run %s on job %s in state %s", dberr.Const(jobControlVerb(op)), dberr.IdentOf(jobID), jobStateMsg(state)))
}

func jobKindMsg(k jobfmt.JobKind) dberr.Msg {
	switch k {
	case jobfmt.JobKindDDL:
		return dberr.Const("DDL")
	case jobfmt.JobKindDML:
		return dberr.Const("DML")
	default:
		return dberr.Const("UNKNOWN")
	}
}

func jobStateMsg(s jobfmt.JobState) dberr.Msg {
	switch s {
	case jobfmt.JobStateRunning:
		return dberr.Const("RUNNING")
	case jobfmt.JobStatePaused:
		return dberr.Const("PAUSED")
	case jobfmt.JobStateSucceeded:
		return dberr.Const("SUCCEEDED")
	case jobfmt.JobStateFailed:
		return dberr.Const("FAILED")
	case jobfmt.JobStateKilled:
		return dberr.Const("KILLED")
	default:
		return dberr.Const("UNKNOWN")
	}
}

func emitJobStateChanged(ctx context.Context, logger *logging.Logger, id ids.JobID, kind jobfmt.JobKind, state jobfmt.JobState) {
	if logger == nil {
		return
	}
	logger.Log(context.WithoutCancel(ctx), events.JobStateChanged(dberr.Sprintf("%s", dberr.IdentOf(id)), jobKindMsg(kind), jobStateMsg(state)))
}

func emitJobFailed(ctx context.Context, logger *logging.Logger, id ids.JobID, kind jobfmt.JobKind) {
	if logger == nil {
		return
	}
	logger.Log(context.WithoutCancel(ctx), events.JobFailed(dberr.Sprintf("%s", dberr.IdentOf(id)), jobKindMsg(kind)))
}

type killedJobEntry struct {
	id   ids.JobID
	kind jobfmt.JobKind
	rec  jobfmt.JobRecord
}

func killJobsOnDrop(
	ctx context.Context,
	az authorizer,
	tx *txn.Tx,
	b *batchRun,
	jobIDs []ids.JobID,
	stmtKind statements.Kind,
	stepPrivs *[]idempotency.PrivilegeEntry,
) error {
	principal := b.auth.principal()
	checkedAdmin := principal.IsLoopback()
	for _, jid := range jobIDs {
		if slices.ContainsFunc(b.killedJobs, func(k killedJobEntry) bool { return k.id == jid }) {
			continue
		}
		rec, found, err := readMetaJobInTx(tx, jid)
		if err != nil {
			return err
		}
		if !found || rec.State().IsTerminal(rec.Spec.Kind()) {
			continue
		}
		if rec.Owner.Kind() == jobfmt.JobOwnerMigration {
			if !checkedAdmin {
				lp, _, verr := az.verify(principal, func() (catalog.AuthSnapshot, error) {
					return az.liveSnapshot(ctx)
				})
				if verr != nil {
					return verr
				}
				if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
					return dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("killing migration job %s via %s CASCADE requires the admin role", dberr.IdentOf(jid), dberr.IdentOf(stmtKind)))
				}
				checkedAdmin = true
			}
			*stepPrivs = append(*stepPrivs, idempotency.AdminPrivilege())
		}
		if rec.StopSeq < math.MaxUint64 {
			rec.StopSeq++
		}
		rec.Status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicros(math.MaxInt64)}
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return dberr.Internal(err)
		}
		if err := tx.Put(keyspace.JobKey(jid), encoded); err != nil {
			return err
		}
		b.killedJobs = append(b.killedJobs, killedJobEntry{id: jid, kind: rec.Spec.Kind(), rec: rec})
	}
	return nil
}

func stampKilledJobs(next send, killed []killedJobEntry) send {
	for _, k := range killed {
		rec := k.rec
		next = stampJobSend(next, keyspace.JobKey(k.id), func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
			r := rec
			r.Status = jobfmt.StatusKilled{FinishedAt: at}
			return r, nil
		})
	}
	return next
}

type jobEvent interface {
	emit(ctx context.Context, logger *logging.Logger)
}

type jobStateChangedEvent struct {
	id    ids.JobID
	kind  jobfmt.JobKind
	state jobfmt.JobState
}

func (e jobStateChangedEvent) emit(ctx context.Context, logger *logging.Logger) {
	emitJobStateChanged(ctx, logger, e.id, e.kind, e.state)
}

type jobFailedEvent struct {
	id   ids.JobID
	kind jobfmt.JobKind
}

func (e jobFailedEvent) emit(ctx context.Context, logger *logging.Logger) {
	emitJobFailed(ctx, logger, e.id, e.kind)
}

func emitJobEvents(ctx context.Context, logger *logging.Logger, evs []jobEvent) {
	if logger == nil {
		return
	}
	for _, ev := range evs {
		ev.emit(ctx, logger)
	}
}

func killedJobEvents(killed []killedJobEntry) []jobEvent {
	if len(killed) == 0 {
		return nil
	}
	evs := make([]jobEvent, len(killed))
	for i, k := range killed {
		evs[i] = jobStateChangedEvent{id: k.id, kind: k.kind, state: jobfmt.JobStateKilled}
	}
	return evs
}

func batchHasDropCascade(parsed []*syntax.Parsed) bool {
	for _, ps := range parsed {
		if ps == nil {
			continue
		}
		switch s := ps.Statement.(type) {
		case *syntax.DropTable:
			if s.Cascade {
				return true
			}
		case *syntax.DropSchema:
			if s.Cascade {
				return true
			}
		}
	}
	return false
}

func finishKilledJobs(ctx context.Context, p *Processor, killed []killedJobEntry, commitLSN logentry.LSN) error {
	var errs []error
	for _, k := range killed {
		if err := p.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: k.id, StopSeq: math.MaxUint64}, commitLSN); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
