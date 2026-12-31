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
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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
	if !hasTenant && fence.Has() {
		return ControlJobResult{}, dberr.New(reasons.InvalidRequest, "a ControlJob request without a tenant cannot carry a fence_token")
	}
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
		found, err := locateJobOnShard(ctx, tenantShard, owner, tn, false, p.sharedRefs.IsMultiShard(), jobID)
		if err != nil {
			return ControlJobResult{}, err
		}
		if !found {
			return ControlJobResult{}, jobNotFoundErr(jobID)
		}
		metaProc, _ := metaProcessorOf(p)
		return controlJobOnShard(ctx, p, owner, metaProc, tn, fence, parsed, jc, jobID, cap, lp, authSnap)
	}

	jobID, err := evalJobControlID(p, ctx, parsed, jc, params)
	if err != nil {
		return ControlJobResult{}, err
	}
	metaProc, hasMeta := metaProcessorOf(p)
	if !p.sharedRefs.IsMultiShard() {
		found, err := locateJobOnShard(ctx, nil, metaProc, tenant.Key{}, true, false, jobID)
		if err != nil {
			return ControlJobResult{}, err
		}
		if !found {
			return ControlJobResult{}, jobNotFoundErr(jobID)
		}
		return controlJobOnShard(ctx, p, metaProc, metaProc, tenant.Key{}, fence, parsed, jc, jobID, cap, lp, authSnap)
	}

	globalShard := p.router.Global()
	var globalProc *Processor
	if globalShard != nil {
		if sp, ok := globalShard.Processor(); ok {
			globalProc = sp
		}
	}
	metaFound, metaErr := locateJobOnShard(ctx, p.router.Meta(), metaProc, tenant.Key{}, true, true, jobID)
	if metaFound && metaErr == nil {
		if !hasMeta {
			return ControlJobResult{}, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
		}
		return controlJobOnShard(ctx, p, metaProc, metaProc, tenant.Key{}, fence, parsed, jc, jobID, cap, lp, authSnap)
	}
	globalFound, globalErr := locateJobOnShard(ctx, globalShard, globalProc, tenant.Key{}, false, true, jobID)
	if globalFound && globalErr == nil {
		if globalProc == nil {
			return ControlJobResult{}, dberr.New(reasons.LeaderUnavailable, "the global shard leader is unavailable")
		}
		return controlJobOnShard(ctx, p, globalProc, metaProc, tenant.Key{}, fence, parsed, jc, jobID, cap, lp, authSnap)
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

func jobProbeKeys(tn tenant.Key, isMeta, multiShard bool, jobID ids.JobID) ([][]byte, error) {
	if _, hasTenant := tn.Get(); hasTenant {
		ktn := keyspaceTenantOf(tn)
		activeKey, err := keyspace.ActiveDmlJobKey(ktn, jobID)
		if err != nil {
			return nil, err
		}
		termKey, err := keyspace.TenantJobKey(ktn, jobID)
		if err != nil {
			return nil, err
		}
		return [][]byte{activeKey, termKey}, nil
	}
	if isMeta && multiShard {
		return [][]byte{keyspace.JobKey(jobID)}, nil
	}
	activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return nil, err
	}
	return [][]byte{activeKey, keyspace.JobKey(jobID)}, nil
}

func locateJobOnShard(ctx context.Context, sh Shard, proc *Processor, tn tenant.Key, isMeta, multiShard bool, jobID ids.JobID) (bool, error) {
	keysToCheck, err := jobProbeKeys(tn, isMeta, multiShard, jobID)
	if err != nil {
		return false, err
	}
	checkView := func(v View) (bool, error) {
		for _, k := range keysToCheck {
			_, found, gerr := v.Get(k)
			if gerr != nil {
				return false, errors.Join(gerr, v.Close())
			}
			if found {
				return true, v.Close()
			}
		}
		return false, v.Close()
	}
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
		return checkView(v)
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
	return checkView(v)
}

type jobRecordLoc struct {
	key    []byte
	active bool
	ktn    keyspace.Tenant
}

func readControlJobInTx(tx *txn.Tx, tn tenant.Key, isMeta, multiShard bool, jobID ids.JobID) (jobfmt.JobRecord, jobRecordLoc, bool, error) {
	if _, hasTenant := tn.Get(); hasTenant {
		ktn := keyspaceTenantOf(tn)
		activeKey, err := keyspace.ActiveDmlJobKey(ktn, jobID)
		if err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		}
		if raw, found, err := tx.Get(nil, activeKey); err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		} else if found {
			rec, derr := jobfmt.DecodeJobRecord(raw)
			return rec, jobRecordLoc{key: activeKey, active: true, ktn: ktn}, derr == nil, derr
		}
		termKey, err := keyspace.TenantJobKey(ktn, jobID)
		if err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		}
		if raw, found, err := tx.Get(nil, termKey); err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		} else if found {
			rec, derr := jobfmt.DecodeJobRecord(raw)
			return rec, jobRecordLoc{key: termKey, active: false, ktn: ktn}, derr == nil, derr
		}
		var zero jobfmt.JobRecord
		return zero, jobRecordLoc{}, false, nil
	}
	if !isMeta || !multiShard {
		activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jobID)
		if err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		}
		if raw, found, err := tx.Get(nil, activeKey); err != nil {
			return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
		} else if found {
			rec, derr := jobfmt.DecodeJobRecord(raw)
			return rec, jobRecordLoc{key: activeKey, active: true, ktn: keyspace.NoTenant()}, derr == nil, derr
		}
	}
	jobKey := keyspace.JobKey(jobID)
	raw, found, err := tx.Get(nil, jobKey)
	if err != nil || !found {
		return jobfmt.JobRecord{}, jobRecordLoc{}, false, err
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	return rec, jobRecordLoc{key: jobKey, active: false, ktn: keyspace.NoTenant()}, err == nil, err
}

func controlJobOnShard(
	ctx context.Context,
	entry, owner, metaProc *Processor,
	tn tenant.Key,
	fence fencetoken.Digest,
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
		res, found, err := controlJobOnce(ctx, owner, metaProc, tn, fence, parsed, jc, jobID, cap, lp, authSnap, seen)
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
	fence fencetoken.Digest,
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

	multiShard := owner.sharedRefs.IsMultiShard()
	isMeta := owner == metaProc && (!multiShard || owner.router.Meta() == nil || func() bool {
		mp, ok := owner.router.Meta().Processor()
		return ok && mp == owner
	}())
	rec, loc, exists, err := readControlJobInTx(tx, tn, isMeta, multiShard, jobID)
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
	_, hasTenant := tn.Get()
	crossDMLSpec, isCrossDML := func() (jobfmt.DMLJobSpec, bool) {
		if sp, ok := rec.Spec.(jobfmt.DMLJobSpec); ok {
			if _, cross := sp.Scope.(jobfmt.DMLCrossTenant); cross {
				return sp, true
			}
		}
		var zero jobfmt.DMLJobSpec
		return zero, false
	}()
	switch jc.Op {
	case syntax.JobControlPause:
		if state == jobfmt.JobStatePaused {
			stopSeq := rec.StopSeq
			if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
				if tbl, ok, terr := readJobTable(shardmap.MetaID, tx, ddlSpec.TableID); terr != nil {
					return ControlJobResult{}, true, terr
				} else if ok {
					if hdr, hasHdr := tbl.PendingHeader(jobID); hasHdr && hdr.StopSeq > stopSeq {
						stopSeq = hdr.StopSeq
					}
				}
			} else if isCrossDML {
				slotTables, serr := crossDMLSpec.SlotTableIDs()
				if serr != nil {
					return ControlJobResult{}, true, dberr.Internal(serr)
				}
				for _, tid := range slotTables {
					if tbl, ok, terr := readJobTable(shardmap.MetaID, tx, tid); terr != nil {
						return ControlJobResult{}, true, terr
					} else if ok {
						if res, hasRes := tbl.DMLReservation.Get(); hasRes && res.JobID == jobID && res.StopSeq > stopSeq {
							stopSeq = res.StopSeq
						}
					}
				}
			}
			if err := closeTx(); err != nil {
				return ControlJobResult{}, true, err
			}
			var barrierLSN logentry.LSN
			if kind == jobfmt.JobKindDDL || isCrossDML {
				barrierLSN = snapCatalog
			}
			if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: stopSeq}, barrierLSN); err != nil {
				return ControlJobResult{}, true, err
			}
			return ControlJobResult{State: jobfmt.JobStatePaused.String(), Changed: false}, true, nil
		}
		var cmd jobfmt.Command
		switch sp := rec.Spec.(type) {
		case jobfmt.DDLJobSpec:
			headerStop := rec.StopSeq
			if state == jobfmt.JobStateRunning {
				var perr error
				headerStop, perr = setJobPaused(tx, sp, jobID, true, rec.StopSeq)
				if perr != nil {
					return ControlJobResult{}, true, perr
				}
			}
			cmd = jobfmt.PauseDDL{HeaderStopSeq: headerStop}
		case jobfmt.DMLJobSpec:
			cmd = jobfmt.PauseDML{}
		default:
			return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("unexpected job spec %T", rec.Spec))
		}
		nextRec, eff, err := jobfmt.Next(rec, cmd)
		if err != nil {
			return ControlJobResult{}, true, mapJobTransitionErr(jc.Op, err)
		}
		if !eff.WriteRecord {
			return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("pause transition for job %s in state %s produced no write", jobID, state))
		}
		if isCrossDML {
			slotTables, serr := crossDMLSpec.SlotTableIDs()
			if serr != nil {
				return ControlJobResult{}, true, dberr.Internal(serr)
			}
			if _, err := applyCrossTenantReservationEffect(tx, slotTables, jobID, eff.Reservation); err != nil {
				return ControlJobResult{}, true, err
			}
		}
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return ControlJobResult{}, true, dberr.Internal(err)
		}
		if err := tx.Put(loc.key, encoded); err != nil {
			return ControlJobResult{}, true, err
		}
		evs, err := mapJobEvent(eff.Event)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		audits, err := jobControlAudits(owner, parsed, tn, jobID)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		ca := &commitAuth{
			principal:  cap.Principal(),
			tenant:     tn,
			isCatalog:  kind == jobfmt.JobKindDDL || isCrossDML,
			privileges: privs,
			audits:     audits,
		}
		sendFn := owner.adj.Commit
		if hasTenant && fence.Has() {
			f := fence
			base := sendFn
			sendFn = func(c context.Context, creq commitrequest.Request) (commitrequest.Answer, error) {
				creq.Tenant = sharedrefs.RefTenant(tn)
				creq.FencePrecondition = &commitrequest.FencePrecondition{Token: f}
				return base(c, creq)
			}
		}
		txOpen = false
		cr, err := owner.commitCatalog(ctx, tx, sendFn, commitrequest.DiskFullAdmitClient, ca, commitEffects{events: evs})
		if err != nil {
			if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
				return ControlJobResult{}, true, owner.fenceError(tn, err)
			}
			return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
		}
		var barrierLSN logentry.LSN
		if kind == jobfmt.JobKindDDL || isCrossDML {
			barrierLSN = snapCatalog
			if cr.committed {
				barrierLSN = cr.catalogVersion
			}
		}
		if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: nextRec.StopSeq}, barrierLSN); err != nil {
			return ControlJobResult{}, true, err
		}
		return ControlJobResult{State: nextRec.State().String(), Changed: eff.StateChanged}, true, nil

	case syntax.JobControlResume:
		if state == jobfmt.JobStateRunning || state == jobfmt.JobStateSucceeded {
			if full {
				return ControlJobResult{}, true, diskfull.Err(dberr.Sprintf("RESUME JOB %s is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", dberr.IdentOf(jobID)))
			}
			return ControlJobResult{State: state.String(), Changed: false}, true, nil
		}
		canResume := state == jobfmt.JobStatePaused || (state == jobfmt.JobStateFailed && kind != jobfmt.JobKindDDL)
		if canResume && full {
			return ControlJobResult{}, true, diskfull.Err(dberr.Sprintf("RESUME JOB %s is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", dberr.IdentOf(jobID)))
		}
		var cmd jobfmt.Command
		switch sp := rec.Spec.(type) {
		case jobfmt.DDLJobSpec:
			headerStop := rec.StopSeq
			if canResume {
				var perr error
				headerStop, perr = setJobPaused(tx, sp, jobID, false, rec.StopSeq)
				if perr != nil {
					return ControlJobResult{}, true, perr
				}
			}
			cmd = jobfmt.ResumeDDL{HeaderStopSeq: headerStop}
		case jobfmt.DMLJobSpec:
			switch sp.Scope.(type) {
			case jobfmt.DMLSingleTenant:
				var regScope jobfmt.DMLRegistrationScope = jobfmt.DMLRegistrationUnbound{}
				if fence.Has() {
					regScope = jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: fence.Sum()}
				}
				cmd = jobfmt.ResumeSingleTenantDML{Registration: regScope}
			case jobfmt.DMLGlobal:
				cmd = jobfmt.ResumeGlobalDML{}
			case jobfmt.DMLCrossTenant:
				cmd = jobfmt.ResumeCrossTenantDML{}
			default:
				return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("unexpected DML job scope %T", sp.Scope))
			}
		default:
			return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("unexpected job spec %T", rec.Spec))
		}
		nextRec, eff, err := jobfmt.Next(rec, cmd)
		if err != nil {
			return ControlJobResult{}, true, mapJobTransitionErr(jc.Op, err)
		}
		if !eff.WriteRecord {
			return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("resume transition for job %s in state %s produced no write", jobID, state))
		}
		if isCrossDML {
			slotTables, serr := crossDMLSpec.SlotTableIDs()
			if serr != nil {
				return ControlJobResult{}, true, dberr.Internal(serr)
			}
			if _, err := applyCrossTenantReservationEffect(tx, slotTables, jobID, eff.Reservation); err != nil {
				return ControlJobResult{}, true, err
			}
		}
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return ControlJobResult{}, true, dberr.Internal(err)
		}
		if err := tx.Put(loc.key, encoded); err != nil {
			return ControlJobResult{}, true, err
		}
		evs, err := mapJobEvent(eff.Event)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		audits, err := jobControlAudits(owner, parsed, tn, jobID)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		ca := &commitAuth{
			principal:  cap.Principal(),
			tenant:     tn,
			isCatalog:  kind == jobfmt.JobKindDDL || isCrossDML,
			privileges: privs,
			audits:     audits,
		}
		sendFn := owner.adj.Commit
		if hasTenant && loc.active {
			f := fence
			base := sendFn
			sendFn = func(c context.Context, creq commitrequest.Request) (commitrequest.Answer, error) {
				creq.Tenant = sharedrefs.RefTenant(tn)
				creq.FencePrecondition = &commitrequest.FencePrecondition{Token: f}
				return base(c, creq)
			}
		}
		txOpen = false
		cr, err := owner.commitCatalog(ctx, tx, sendFn, commitrequest.DiskFullRejectClient, ca, commitEffects{events: evs})
		if err != nil {
			if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
				return ControlJobResult{}, true, owner.fenceError(tn, err)
			}
			return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
		}
		if isCrossDML && cr.committed && owner.sharedRefs.IsMultiShard() {
			if err := owner.router.CatchUpCatalog(ctx, cr.catalogVersion, owner.allDataShards()...); err != nil {
				return ControlJobResult{}, true, err
			}
		}
		return ControlJobResult{State: nextRec.State().String(), Changed: eff.StateChanged}, true, nil

	case syntax.JobControlKill:
		if state == jobfmt.JobStateKilled {
			if err := closeTx(); err != nil {
				return ControlJobResult{}, true, err
			}
			var barrierLSN logentry.LSN
			if kind == jobfmt.JobKindDDL || isCrossDML {
				barrierLSN = snapCatalog
			}
			if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, barrierLSN); err != nil {
				return ControlJobResult{}, true, err
			}
			if dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
				if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
					slotTables, serr := dmlSpec.SlotTableIDs()
					if serr != nil {
						return ControlJobResult{}, true, dberr.Internal(serr)
					}
					if lerr := releaseKilledDMLJobLease(ctx, owner, jobID, slotTables); lerr != nil {
						return ControlJobResult{}, true, lerr
					}
					if owner.leases != nil {
						// Reconcile after ReleaseJob so a retry still verifies Meta released
						// 0x29 when an earlier failed attempt already removed the local slot
						// or a leader transition emptied the tracker.
						if _, rerr := owner.leases.Reconcile(context.WithoutCancel(ctx)); rerr != nil {
							return ControlJobResult{}, true, mapLeaseErr(owner.leases.ShardID(), rerr)
						}
					}
				}
			}
			return ControlJobResult{State: jobfmt.JobStateKilled.String(), Changed: false}, true, nil
		}
		if _, _, err := jobfmt.Next(rec, jobfmt.Kill{
			FinishedAt:    jobfmt.PlaceholderCommitTime,
			ProcessedRows: opt.None[uint64](),
		}); err != nil {
			return ControlJobResult{}, true, mapJobTransitionErr(jc.Op, err)
		}
		var dmlSlotTables []ids.ObjectID
		processedOpt := opt.None[uint64]()
		termKey := loc.key
		if ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
			if err := exec.AbortOnlineDDL(tx, ddlSpec.TableID, jobID); err != nil {
				return ControlJobResult{}, true, err
			}
		} else if isCrossDML {
			// Stop all shards via AwaitJobStopBarrier BEFORE folding 0x27
			// ProcessedRows into Meta 0x06 KILLED and clearing 0x08/0x2b(0x01).
			if err := closeTx(); err != nil {
				return ControlJobResult{}, true, err
			}
			folded, ferr := pauseAndFoldCrossTenantDML(NewJobCoordinator(owner), ctx, jobID)
			if ferr != nil {
				return ControlJobResult{}, true, ferr
			}
			return finalizeKillCrossTenantDML(ctx, owner, parsed, tn, cap, jobID, privs, canSeeJobs, folded)
		} else if dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML && loc.active {
			slotTables, serr := dmlSpec.SlotTableIDs()
			if serr != nil {
				return ControlJobResult{}, true, dberr.Internal(serr)
			}
			dmlSlotTables = slotTables
			payloadKey, perr := keyspace.JobPayloadKey(loc.ktn, jobID)
			if perr != nil {
				return ControlJobResult{}, true, dberr.Internal(perr)
			}
			cursorKey, cerr := keyspace.JobRowCursorKey(loc.ktn, jobID)
			if cerr != nil {
				return ControlJobResult{}, true, dberr.Internal(cerr)
			}
			// Always point-read 0x2b(0x02) so concurrent chunk progress conflicts cleanly.
			rawCur, hasCur, gerr := tx.Get(nil, cursorKey)
			if gerr != nil {
				return ControlJobResult{}, true, gerr
			}
			if hasCur {
				cur, derr := jobfmt.DecodeJobRowCursor(rawCur)
				if derr != nil {
					return ControlJobResult{}, true, dberr.Internal(derr)
				}
				processedOpt = opt.Some(max(rec.ProcessedRows, cur.ProcessedRows))
			}
			if derr := tx.Delete(loc.key); derr != nil {
				return ControlJobResult{}, true, derr
			}
			if derr := tx.Delete(payloadKey); derr != nil {
				return ControlJobResult{}, true, derr
			}
			if hasCur {
				if derr := tx.Delete(cursorKey); derr != nil {
					return ControlJobResult{}, true, derr
				}
			}
			if loc.ktn.HasTenant() {
				tk, terr := keyspace.TenantJobKey(loc.ktn, jobID)
				if terr != nil {
					return ControlJobResult{}, true, dberr.Internal(terr)
				}
				termKey = tk
			} else {
				termKey = keyspace.JobKey(jobID)
			}
		}
		nextRec, eff, err := jobfmt.Next(rec, jobfmt.Kill{
			FinishedAt:    jobfmt.PlaceholderCommitTime,
			ProcessedRows: processedOpt,
		})
		if err != nil {
			return ControlJobResult{}, true, mapJobTransitionErr(jc.Op, err)
		}
		var dmlTablesToRelease []ids.ObjectID
		if loc.active && eff.ReleaseShardLease {
			dmlTablesToRelease = dmlSlotTables
		}
		placeholder, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return ControlJobResult{}, true, dberr.Internal(err)
		}
		if err := tx.Put(termKey, placeholder); err != nil {
			return ControlJobResult{}, true, err
		}
		evs, err := mapJobEvent(eff.Event)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		audits, err := jobControlAudits(owner, parsed, tn, jobID)
		if err != nil {
			return ControlJobResult{}, true, err
		}
		ca := &commitAuth{
			principal:  cap.Principal(),
			tenant:     tn,
			isCatalog:  kind == jobfmt.JobKindDDL,
			privileges: privs,
			audits:     audits,
		}
		sendFn := withJobCommitTime(owner.adj.Commit, termKey, nextRec, eff.CommitTimeFill)
		if hasTenant && fence.Has() {
			f := fence
			base := sendFn
			sendFn = func(c context.Context, creq commitrequest.Request) (commitrequest.Answer, error) {
				creq.Tenant = sharedrefs.RefTenant(tn)
				creq.FencePrecondition = &commitrequest.FencePrecondition{Token: f}
				return base(c, creq)
			}
		}
		txOpen = false
		var killedDML []killedDMLJob
		if len(dmlTablesToRelease) > 0 {
			killedDML = []killedDMLJob{{jobID: jobID, tableIDs: dmlTablesToRelease}}
		}
		cr, err := owner.commitCatalog(ctx, tx, sendFn, commitrequest.DiskFullAdmitClient, ca, commitEffects{events: evs, killed: killedDML})
		if err != nil {
			if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
				return ControlJobResult{}, true, owner.fenceError(tn, err)
			}
			return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
		}
		var barrierLSN logentry.LSN
		if kind == jobfmt.JobKindDDL {
			barrierLSN = snapCatalog
			if cr.committed {
				barrierLSN = cr.catalogVersion
			}
		}
		if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, barrierLSN); err != nil {
			if len(dmlTablesToRelease) > 0 && owner.leases != nil {
				owner.leases.NoteJobLeft(jobID, dmlTablesToRelease)
			}
			return ControlJobResult{}, true, err
		}
		if lerr := releaseKilledDMLJobLease(ctx, owner, jobID, dmlTablesToRelease); lerr != nil {
			return ControlJobResult{}, true, lerr
		}
		return ControlJobResult{State: nextRec.State().String(), Changed: eff.StateChanged}, true, nil
	default:
		return ControlJobResult{}, true, dberr.Internal(fmt.Errorf("unknown job control op %d", jc.Op))
	}
}

func jobMatchesScope(spec jobfmt.JobSpec, tn tenant.Key) bool {
	tnID, hasTenant := tn.Get()
	switch sp := spec.(type) {
	case jobfmt.DDLJobSpec:
		return !hasTenant
	case jobfmt.DMLJobSpec:
		switch sc := sp.Scope.(type) {
		case jobfmt.DMLSingleTenant:
			return hasTenant && sc.Tenant.TypeID == tn.TypeID() && sc.Tenant.ID == tnID
		case jobfmt.DMLGlobal, jobfmt.DMLCrossTenant:
			return !hasTenant
		default:
			return false
		}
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
	case jobfmt.DMLJobSpec:
		names := catalog.NewNameCache(metaScan)
		lookupDesc := func(id ids.ObjectID) (catalog.Descriptor, bool, error) {
			return catalog.Get(func(k []byte) ([]byte, bool, error) {
				var out []byte
				var hit bool
				serr := metaScan(k, codec.KeyAfter(k), func(gk, gv []byte) error {
					if slices.Equal(gk, k) {
						out = slices.Clone(gv)
						hit = true
					}
					return nil
				})
				return out, hit, serr
			}).Descriptor(id)
		}
		d, found, derr := lookupDesc(sp.TargetTableID)
		if derr != nil {
			return false, nil, canSeeJobs, wrapCatalogErr(shardmap.MetaID, derr)
		}
		nsID, hasNS := sp.TargetNamespaceID.Get()
		var outPrivs []idempotency.PrivilegeEntry
		tenantType := opt.None[ids.TenantTypeID]()
		if !found {
			// Dropped destination fallback: require ALL or DROP on the target
			// namespace, and still verify surviving source/tenant privileges below.
			if !hasNS {
				return false, nil, canSeeJobs, nil
			}
			schemaName, sfound, serr := names.Schema(nsID)
			if serr != nil || !sfound {
				return false, nil, canSeeJobs, serr
			}
			schemaTarget := authz.SchemaTarget(schemaName)
			switch {
			case authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivAll, Target: schemaTarget}):
				outPrivs = append(outPrivs, idempotency.SchemaPrivilege(authz.PrivAll, nsID))
			case authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivDrop, Target: schemaTarget}):
				outPrivs = append(outPrivs, idempotency.SchemaPrivilege(authz.PrivDrop, nsID))
			default:
				return false, nil, canSeeJobs, nil
			}
		} else {
			tbl, isTbl := d.(*catalog.Table)
			if !isTbl || !hasNS {
				return false, nil, canSeeJobs, nil
			}
			schemaName, objName, _, ofound, oerr := names.Object(nsID, tbl.ID, catalog.KindTable)
			if oerr != nil || !ofound {
				return false, nil, canSeeJobs, oerr
			}
			target := authz.TableTarget(schemaName, objName)
			dmlPriv, perr := dmlJobPrivilege(sp.Statement)
			if perr != nil {
				return false, nil, canSeeJobs, perr
			}
			if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: dmlPriv, Target: target}) {
				return false, nil, canSeeJobs, nil
			}
			if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivJob, Target: target}) {
				return false, nil, canSeeJobs, nil
			}
			outPrivs = append(outPrivs,
				idempotency.ObjectPrivilege(idempotency.PrivTargetTable, dmlPriv, nsID, tbl.ID),
				idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivJob, nsID, tbl.ID),
			)
			if ins, isIns := sp.Statement.(jobfmt.DMLInsertSelect); isIns && ins.HasConflictUpdate {
				if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivUpdate, Target: target}) {
					return false, nil, canSeeJobs, nil
				}
				outPrivs = append(outPrivs, idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivUpdate, nsID, tbl.ID))
			}
			if tbl.HasTenant() {
				tenantType = opt.Some(tbl.TenantTypeID())
			}
		}
		if ins, isIns := sp.Statement.(jobfmt.DMLInsertSelect); isIns {
			srcNSID, srcSchema, srcObj, sfound, serr := metaScan.ObjectLocationByID(catalog.KindTable, ins.Source)
			if serr != nil {
				return false, nil, canSeeJobs, serr
			}
			if !sfound {
				srcNS, hasSrcNS := ins.SourceNamespaceID.Get()
				if !hasSrcNS {
					return false, nil, canSeeJobs, nil
				}
				srcSchemaName, schFound, schErr := names.Schema(srcNS)
				if schErr != nil || !schFound {
					return false, nil, canSeeJobs, schErr
				}
				srcSchemaTarget := authz.SchemaTarget(srcSchemaName)
				switch {
				case authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivAll, Target: srcSchemaTarget}):
					outPrivs = append(outPrivs, idempotency.SchemaPrivilege(authz.PrivAll, srcNS))
				case authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivDrop, Target: srcSchemaTarget}):
					outPrivs = append(outPrivs, idempotency.SchemaPrivilege(authz.PrivDrop, srcNS))
				default:
					return false, nil, canSeeJobs, nil
				}
			} else {
				srcTarget := authz.TableTarget(srcSchema, srcObj)
				if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: srcTarget}) {
					return false, nil, canSeeJobs, nil
				}
				if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivJob, Target: srcTarget}) {
					return false, nil, canSeeJobs, nil
				}
				outPrivs = append(outPrivs,
					idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivSelect, srcNSID, ins.Source),
					idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivJob, srcNSID, ins.Source),
				)
				if !tenantType.IsSome() {
					sd, sdFound, sdErr := lookupDesc(ins.Source)
					if sdErr != nil {
						return false, nil, canSeeJobs, sdErr
					}
					if sdFound {
						if srcTbl, ok := sd.(*catalog.Table); ok && srcTbl.HasTenant() {
							tenantType = opt.Some(srcTbl.TenantTypeID())
						}
					}
				}
			}
		}
		if _, isCross := sp.Scope.(jobfmt.DMLCrossTenant); isCross {
			if ttID, hasTT := tenantType.Get(); hasTT {
				if !authSnap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ttID)}) {
					return false, nil, canSeeJobs, nil
				}
				outPrivs = append(outPrivs, idempotency.TenantTypePrivilege(authz.PrivAnyTenant, ttID))
			}
		}
		return true, outPrivs, canSeeJobs, nil
	default:
		return false, nil, canSeeJobs, nil
	}
}

// setJobPaused writes the pause flag of jobID on the table of spec, when the
// table holds the job, and returns the stop sequence of the job, or stopSeq.
func setJobPaused(tx *txn.Tx, spec jobfmt.DDLJobSpec, jobID ids.JobID, paused bool, stopSeq uint64) (uint64, error) {
	tbl, found, err := readJobTable(shardmap.MetaID, tx, spec.TableID)
	if err != nil || !found {
		return stopSeq, err
	}
	if _, pending := tbl.PendingHeader(jobID); !pending {
		return stopSeq, nil
	}
	ident, _ := resolveTableIdent(func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}, spec.NamespaceID, spec.TableID)
	hdr, err := exec.SetOnlineDDLPaused(tx, tbl, jobID, paused, ident)
	if err != nil {
		return stopSeq, err
	}
	return hdr.StopSeq, nil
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

func mapJobTransitionErr(op syntax.JobControlOp, err error) error {
	if inv, ok := errors.AsType[*jobfmt.InvalidTransitionError](err); ok {
		return invalidJobStateErr(op, inv.JobID, inv.From)
	}
	return dberr.Internal(err)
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

func emitJobStateChanged(_ context.Context, logger *logging.Logger, id ids.JobID, kind jobfmt.JobKind, state jobfmt.JobState) {
	if logger == nil {
		return
	}
	// Use context.Background so this non-request lifecycle event never inherits
	// a request trace_id from the caller's context.
	logger.Log(context.Background(), events.JobStateChanged(dberr.Sprintf("%s", dberr.IdentOf(id)), jobKindMsg(kind), jobStateMsg(state)))
}

func emitJobFailed(_ context.Context, logger *logging.Logger, id ids.JobID, kind jobfmt.JobKind) {
	if logger == nil {
		return
	}
	// Use context.Background so this non-request lifecycle event never inherits
	// a request trace_id from the caller's context.
	logger.Log(context.Background(), events.JobFailed(dberr.Sprintf("%s", dberr.IdentOf(id)), jobKindMsg(kind)))
}
