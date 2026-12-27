package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func (c *JobCoordinator) ExecuteCrossTenantDMLChunk(
	ctx context.Context,
	shardID ids.ShardID,
	task CrossTenantDMLTask,
	maxRows int,
	hooks CrossTenantChunkHooks,
) (out DMLChunkOutcome, retErr error) {
	if maxRows <= 0 {
		maxRows = DMLChunkMaxRows
	}
	if maxRows > DMLChunkMaxRows {
		maxRows = DMLChunkMaxRows
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return DMLChunkNotLeader{}, nil
	}
	paused, err := c.IsBackgroundPaused(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return DMLChunkNotLeader{}, nil
		}
		return nil, err
	}
	if paused {
		return DMLChunkBackgroundPaused{}, nil
	}
	if diskfull.IsFull(p.diskFull) {
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.DiskFull, "disk space is below disk_write_stop_bytes; free disk space before resuming the job", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}

	rec, payload, dmlSpec, active, err := loadActiveCrossTenantMeta(c, task.JobID, task.StopSeq)
	if err != nil {
		if isLeaderLost(err) {
			return DMLChunkNotLeader{}, nil
		}
		return nil, err
	}
	if !active {
		return DMLChunkStopped{}, nil
	}

	// Pre-flight descriptor check, table-identity check, and auth check on a
	// non-tenant snapshot. All failures here are global/meta errors and must
	// not set FailedTenant.
	s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, maxRows, hooks.BeforeBarrier)
	}
	sOpen := true
	closeS := func() error {
		if !sOpen {
			return nil
		}
		sOpen = false
		return s.Close()
	}
	defer func() {
		if cerr := closeS(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()

	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return nil, dberr.Internal(serr)
	}
	for _, tid := range slotTables {
		rawDesc, foundDesc, err := s.Get(keyspace.DescriptorKey(tid))
		if err != nil {
			return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, maxRows, hooks.BeforeBarrier)
		}
		if !foundDesc {
			if cerr := closeS(); cerr != nil {
				return nil, cerr
			}
			msg := "target table no longer exists"
			if tid != dmlSpec.TargetTableID {
				msg = "source table no longer exists"
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, msg, opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
		desc, err := catalog.DecodeDescriptor(tid, rawDesc)
		if err != nil {
			return nil, err
		}
		tbl, isTbl := desc.(*catalog.Table)
		if !isTbl {
			if cerr := closeS(); cerr != nil {
				return nil, cerr
			}
			msg := "target table no longer exists"
			if tid != dmlSpec.TargetTableID {
				msg = "source table no longer exists"
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, msg, opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
		res, hasRes := tbl.DMLReservation.Get()
		if !hasRes || res.JobID != task.JobID || res.Paused || res.StopSeq != task.StopSeq {
			return DMLChunkStopped{}, nil
		}
		if tid == dmlSpec.TargetTableID && len(tbl.OnDeleteEmits) > 0 {
			if cerr := closeS(); cerr != nil {
				return nil, cerr
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
	}
	chunkParams, err := decodeDMLJobParams(payload.Params)
	if err != nil {
		return nil, err
	}
	checkSQL := "START JOB CROSS TENANT " + payload.RawSQL
	checkParsed, err := parse(checkSQL, statements.RpcStartJob, tenant.Key{}, chunkParams, false)
	if err != nil {
		cerr := closeS()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}
	checkTx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	sOpen = false
	checkCP, bindErr := p.plans.LookupPlan(checkTx, checkParsed, bind.Request{Scope: bind.ScopeOf(tenant.Key{})}, nil)
	if bindErr != nil {
		cerr := checkTx.Close()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), bindErr, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}
	boundTargetID, boundSourceID, boundRefIDs, idErr := dmlJobTableIDs(checkCP.Bound.Plan)
	if idErr != nil {
		return nil, errors.Join(idErr, checkTx.Close())
	}
	if boundTargetID != dmlSpec.TargetTableID {
		if cerr := checkTx.Close(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "target table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	if boundSourceID != dmlSpecSourceID(dmlSpec) {
		if cerr := checkTx.Close(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "source table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	if !slices.Equal(boundRefIDs, payload.ReferencedTableIDs) {
		if cerr := checkTx.Close(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "referenced table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	if cerr := checkTx.Close(); cerr != nil {
		return nil, cerr
	}
	allowed, privErr := checkCrossTenantDMLPrivilege(c, ctx, task.TenantTypeID, dmlSpec, rec.Owner, checkCP.Bound.Privileges)
	if privErr != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), privErr, maxRows, hooks.BeforeBarrier)
	}
	if !allowed {
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.PermissionDenied, "job owner no longer holds required privileges", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}

	sm, err := shardMapOf(c.meta)
	if err != nil {
		return nil, err
	}
	owned := ownedBuckets(c.meta.sharedRefs.IsMultiShard(), sm, shardID, task.TenantTypeID)
	workSnap, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, maxRows, hooks.BeforeBarrier)
	}
	scanTableID := task.TableID
	if srcID, hasSrc := dmlSpecSourceID(dmlSpec).Get(); hasSrc {
		scanTableID = srcID
	}
	work, err := nextBucketWork(workSnap.Scan, owned, scanTableID, task.TenantTypeID, task.JobID, false)
	if err != nil {
		return nil, errors.Join(err, workSnap.Close())
	}
	switch w := work.(type) {
	case bucketWorkAllDone:
		if cerr := workSnap.Close(); cerr != nil {
			return nil, cerr
		}
		return DMLChunkAdvanced{ProcessedRows: w.totalProcessed, Done: true}, nil
	case bucketWorkEmptySpan:
		entries, eerr := scanJobProgressOnView(workSnap.Scan, task.TenantTypeID, task.JobID)
		if eerr != nil {
			return nil, errors.Join(eerr, workSnap.Close())
		}
		doneAfter := isShardFinishedAfter(entries, owned, w.bucket, w.throughBucket)
		reportProcessed := totalProcessedAfter(entries, w.bucket, w.bucketProcessed)
		return commitCrossProgressOnly(c, ctx, p, workSnap, task, w.progKey, w.bucketProcessed, reportProcessed, jobfmt.CursorBucketDone{ThroughBucket: w.throughBucket}, func(tx *txn.Tx) error {
			_, rerr := checkEmptySpanInTx(tx, w.rangeStart, w.rangeEnd)
			return rerr
		}, doneAfter, hooks.BeforeBarrier)
	case bucketWorkResumeTenant:
		kt := keyspace.ForTenant(task.TenantTypeID, w.tenantID)
		cursorKey, kerr := keyspace.JobRowCursorKey(kt, task.JobID)
		if kerr != nil {
			return nil, errors.Join(kerr, workSnap.Close())
		}
		// Purged-before-fenced: check for a missing 0x2b cursor (with empty
		// 0x27 PrimaryKey) BEFORE checking the tenant fence. A purged tenant
		// is skipped with a progress-only commit even while fenced.
		_, foundCursor, gerr := workSnap.Get(cursorKey)
		if gerr != nil {
			cerr := workSnap.Close()
			out, ferr := classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), gerr, maxRows, hooks.BeforeBarrier)
			return out, errors.Join(ferr, cerr)
		}
		if !foundCursor && len(w.legacyPK) == 0 {
			return commitCrossProgressOnly(c, ctx, p, workSnap, task, w.progKey, w.bucketProcessed, w.bucketProcessed, jobfmt.CursorAfterTenant{TenantID: w.tenantID}, func(tx *txn.Tx) error {
				_, exists, err := tx.Get(nil, cursorKey)
				if err != nil {
					return err
				}
				if exists {
					return conflictError{}
				}
				return nil
			}, false, hooks.BeforeBarrier)
		}
		discoveryLSN := workSnap.LSN()
		if cerr := workSnap.Close(); cerr != nil {
			return nil, cerr
		}
		return executeCrossTenantRowChunk(c, ctx, p, task, dmlSpec, payload, chunkParams, maxRows, hooks, kt, w.progKey, w.bucketProcessed, opt.Some(w.legacyPK), true, nil, nil, discoveryLSN)
	case bucketWorkStartTenant:
		discoveryLSN := workSnap.LSN()
		if cerr := workSnap.Close(); cerr != nil {
			return nil, cerr
		}
		return executeCrossTenantRowChunk(c, ctx, p, task, dmlSpec, payload, chunkParams, maxRows, hooks, w.tenant, w.progKey, w.bucketProcessed, opt.None[[]byte](), false, w.gapStart, w.gapEnd, discoveryLSN)
	default:
		return nil, errors.Join(fmt.Errorf("unexpected bucket work %T", work), workSnap.Close())
	}
}

func loadActiveCrossTenantMeta(c *JobCoordinator, jobID ids.JobID, stopSeq uint64) (rec jobfmt.JobRecord, payload jobfmt.DMLExecPayload, spec jobfmt.DMLJobSpec, active bool, retErr error) {
	var zeroRec jobfmt.JobRecord
	var zeroPayload jobfmt.DMLExecPayload
	var zeroSpec jobfmt.DMLJobSpec
	mv, err := c.meta.storage.View()
	if err != nil {
		return zeroRec, zeroPayload, zeroSpec, false, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, mv.Close()) }()
	raw, found, err := mv.Get(keyspace.JobKey(jobID))
	if err != nil || !found {
		return zeroRec, zeroPayload, zeroSpec, false, err
	}
	rec, err = jobfmt.DecodeJobRecord(raw)
	if err != nil {
		return zeroRec, zeroPayload, zeroSpec, false, err
	}
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != stopSeq {
		return zeroRec, zeroPayload, zeroSpec, false, nil
	}
	spec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return zeroRec, zeroPayload, zeroSpec, false, nil
	}
	if _, isCross := spec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return zeroRec, zeroPayload, zeroSpec, false, nil
	}
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return zeroRec, zeroPayload, zeroSpec, false, err
	}
	rawPayload, foundPayload, err := mv.Get(payloadKey)
	if err != nil || !foundPayload {
		return zeroRec, zeroPayload, zeroSpec, false, err
	}
	payload, err = jobfmt.DecodeDMLExecPayload(rawPayload)
	if err != nil {
		return jobfmt.JobRecord{}, jobfmt.DMLExecPayload{}, jobfmt.DMLJobSpec{}, false, err
	}
	return rec, payload, spec, true, nil
}

func checkCrossTenantDMLPrivilege(c *JobCoordinator, ctx context.Context, tenantTypeID ids.TenantTypeID, spec jobfmt.DMLJobSpec, owner jobfmt.JobOwner, boundPrivs []authz.RequiredPrivilege) (allowed bool, retErr error) {
	if c.meta == nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
	}
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
	if err != nil {
		return false, err
	}
	defer func() { retErr = errors.Join(retErr, s.Close()) }()
	authSnap, err := s.Catalog().Auth(s.Scan)
	if err != nil {
		return false, err
	}
	roles := make([]catalog.RoleIdentity, 0, len(owner.Roles))
	for _, r := range owner.Roles {
		rn, rerr := authz.ParseRoleName(r.Name)
		if rerr != nil {
			continue
		}
		roles = append(roles, catalog.RoleIdentity{Name: rn, RoleID: r.ID})
	}
	if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{
		Privilege: authz.PrivAnyTenant,
		Target:    authz.TenantTypeTarget(tenantTypeID),
	}) {
		return false, nil
	}
	return checkDMLSlotPrivileges(s, authSnap, roles, spec, boundPrivs)
}

func commitCrossProgressOnly(
	c *JobCoordinator,
	ctx context.Context,
	p *Processor,
	s *snapshots.Handle,
	task CrossTenantDMLTask,
	progKey []byte,
	processedRows uint64,
	reportRows uint64,
	cursor jobfmt.ProgressCursor,
	extraRead func(tx *txn.Tx) error,
	doneAfter bool,
	beforeBarrier func() context.Context,
) (out DMLChunkOutcome, retErr error) {
	tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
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
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(task.TableID))
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, DMLChunkMaxRows, beforeBarrier)
	}
	if !foundDesc {
		return DMLChunkStopped{}, nil
	}
	desc, err := catalog.DecodeDescriptor(task.TableID, rawDesc)
	if err != nil {
		return nil, err
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl {
		return DMLChunkStopped{}, nil
	}
	res, hasRes := tbl.DMLReservation.Get()
	if !hasRes || res.JobID != task.JobID || res.Paused || res.StopSeq != task.StopSeq {
		return DMLChunkStopped{}, nil
	}
	if _, _, err := tx.Get(nil, progKey); err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, DMLChunkMaxRows, beforeBarrier)
	}
	if extraRead != nil {
		if err := extraRead(tx); err != nil {
			return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, DMLChunkMaxRows, beforeBarrier)
		}
	}
	return putAndCommitCrossProgress(c, ctx, p, tx, closeTx, task, opt.None[jobfmt.JobTenantRef](), progKey, processedRows, reportRows, cursor, doneAfter, beforeBarrier)
}

func putAndCommitCrossProgress(
	c *JobCoordinator,
	ctx context.Context,
	p *Processor,
	tx *txn.Tx,
	closeTx func() error,
	task CrossTenantDMLTask,
	ftRef opt.Val[jobfmt.JobTenantRef],
	progKey []byte,
	processedRows uint64,
	reportRows uint64,
	cursor jobfmt.ProgressCursor,
	doneAfter bool,
	beforeBarrier func() context.Context,
) (DMLChunkOutcome, error) {
	encodedProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         task.JobID,
		StopSeq:       task.StopSeq,
		ProcessedRows: processedRows,
		Cursor:        cursor,
	})
	if err != nil {
		return nil, err
	}
	if err := tx.Put(progKey, encodedProg); err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, DMLChunkMaxRows, beforeBarrier)
	}
	req, failure, err := tx.Request()
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, DMLChunkMaxRows, beforeBarrier)
	}
	if failure != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, failure, DMLChunkMaxRows, beforeBarrier)
	}
	req.Tenant = sharedrefs.RefTenant(tenant.Key{})
	req.DiskFullPolicy = commitrequest.DiskFullRejectClient
	if err := closeTx(); err != nil {
		return nil, err
	}
	ans, err := p.adj.Commit(ctx, req)
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, DMLChunkMaxRows, beforeBarrier)
	}
	switch ans.Kind {
	case commitrequest.Committed:
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return nil, err
		}
		return DMLChunkAdvanced{ProcessedRows: reportRows, Done: doneAfter}, nil
	case commitrequest.Aborted, commitrequest.BuildAgain, commitrequest.Unknown:
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	default:
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	}
}

func executeCrossTenantRowChunk(
	c *JobCoordinator,
	ctx context.Context,
	p *Processor,
	task CrossTenantDMLTask,
	dmlSpec jobfmt.DMLJobSpec,
	payload jobfmt.DMLExecPayload,
	chunkParams ParamMap,
	maxRows int,
	hooks CrossTenantChunkHooks,
	kt keyspace.Tenant,
	progKey []byte,
	bucketProcessed uint64,
	legacyPKOpt opt.Val[[]byte],
	resuming bool,
	gapStart, gapEnd []byte,
	discoveryLSN logentry.LSN,
) (out DMLChunkOutcome, retErr error) {
	if hooks.AttachTenant != nil {
		hooks.AttachTenant(kt)
	}
	tenantID, _ := kt.ID()
	tn, err := tenant.Parse(task.TenantTypeID, tenantID, "the tenant ID of the cross-tenant DML job")
	if err != nil {
		return nil, err
	}
	tenantTypeIdent, err := resolveTenantTypeIdent(p, tn)
	if err != nil {
		return nil, err
	}
	typeName := opt.None[string]()
	if tt, ok := tenantTypeIdent.Get(); ok {
		typeName = opt.Some(tt.String())
	}
	ftRef := opt.Some(jobfmt.JobTenantRef{
		TypeID:   task.TenantTypeID,
		ID:       tenantID,
		TypeName: typeName,
	})
	cursorKey, err := keyspace.JobRowCursorKey(kt, task.JobID)
	if err != nil {
		return nil, err
	}

	ss := stmtStatsOf(p)
	chunkStart := ss.startTime()
	parsed, err := parse(payload.RawSQL, statements.RpcExecuteTx, tn, chunkParams, false)
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}
	s, err := p.sharedRefs.TenantSnapshot(ctx, tn, 0)
	if err != nil {
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}
	var shared *snapshots.Handle
	if p.sharedRefs.IsTenantShard() {
		s, shared, err = p.sharedRefs.Align(ctx, tn, s, 0, func(sn *snapshots.Handle) (bool, error) {
			return sharedrefs.StmtReferences(parsed.Statement, sn)
		})
		if err != nil {
			return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
		}
	}
	var accum tenantTxAccum
	// Anchor the stats origin at discoveryLSN when workSnap saw this tenant
	// before a concurrent PURGE TENANT committed ahead of s.
	accum.beginAdmitted(min(discoveryLSN, s.LSN()), s.Taken())
	tx := p.newTxWithShared(s, shared, newRequest(ctx, tn))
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

	rowSlotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return nil, dberr.Internal(serr)
	}
	for _, tid := range rowSlotTables {
		rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tid))
		if err != nil {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyCrossDMLChunkErr(ctx, c, task, opt.None[jobfmt.JobTenantRef](), err, maxRows, hooks.BeforeBarrier)
		}
		if !foundDesc {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			if cerr := closeTx(); cerr != nil {
				return nil, cerr
			}
			msg := "target table no longer exists"
			if tid != dmlSpec.TargetTableID {
				msg = "source table no longer exists"
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, msg, opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
		desc, err := catalog.DecodeDescriptor(tid, rawDesc)
		if err != nil {
			return nil, err
		}
		tbl, isTbl := desc.(*catalog.Table)
		if !isTbl {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			if cerr := closeTx(); cerr != nil {
				return nil, cerr
			}
			msg := "target table no longer exists"
			if tid != dmlSpec.TargetTableID {
				msg = "source table no longer exists"
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, msg, opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
		res, hasRes := tbl.DMLReservation.Get()
		if !hasRes || res.JobID != task.JobID || res.Paused || res.StopSeq != task.StopSeq {
			return DMLChunkStopped{}, nil
		}
		if tid == dmlSpec.TargetTableID && len(tbl.OnDeleteEmits) > 0 {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			if cerr := closeTx(); cerr != nil {
				return nil, cerr
			}
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
		}
	}

	rawProg, hasProg, err := tx.Get(nil, progKey)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}
	afterPK := opt.None[[]byte]()
	var (
		hadCursor  bool
		tenantDone uint64
	)
	if resuming {
		if !hasProg {
			return DMLChunkConflict{}, nil
		}
		prog, derr := jobfmt.DecodeJobProgress(rawProg)
		if derr != nil {
			return nil, derr
		}
		curAR, ok := prog.Cursor.(jobfmt.CursorAfterRow)
		if !ok {
			return DMLChunkConflict{}, nil
		}
		bucketProcessed = prog.ProcessedRows
		rawCursor, foundCursor, gerr := tx.Get(nil, cursorKey)
		if gerr != nil {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			finishDMLChunkAccum(&accum, p.stats, tn, gerr, maxRows)
			return classifyCrossDMLChunkErr(ctx, c, task, ftRef, gerr, maxRows, hooks.BeforeBarrier)
		}
		legacyPK, _ := legacyPKOpt.Get()
		if !foundCursor && len(curAR.PrimaryKey) == 0 && len(legacyPK) == 0 {
			// Purged mid-job: skip without checking the tenant fence.
			return putAndCommitCrossProgress(c, ctx, p, tx, closeTx, task, ftRef, progKey, bucketProcessed, bucketProcessed, jobfmt.CursorAfterTenant{TenantID: tenantID}, false, hooks.BeforeBarrier)
		}
		if foundCursor {
			cur, decErr := jobfmt.DecodeJobRowCursor(rawCursor)
			if decErr != nil {
				return nil, decErr
			}
			afterPK = opt.Some(cur.PrimaryKey)
			tenantDone = cur.ProcessedRows
			hadCursor = true
		} else {
			if len(curAR.PrimaryKey) > 0 {
				afterPK = opt.Some(curAR.PrimaryKey)
			} else {
				afterPK = opt.Some(legacyPK)
			}
		}
	} else {
		if hasProg {
			prog, derr := jobfmt.DecodeJobProgress(rawProg)
			if derr != nil {
				return nil, derr
			}
			bucketProcessed = prog.ProcessedRows
		}
		if found, rerr := checkEmptySpanInTx(tx, gapStart, gapEnd); rerr != nil {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			finishDMLChunkAccum(&accum, p.stats, tn, rerr, maxRows)
			return classifyCrossDMLChunkErr(ctx, c, task, ftRef, rerr, maxRows, hooks.BeforeBarrier)
		} else if found {
			return DMLChunkConflict{}, nil
		}
	}

	// Fence check runs strictly AFTER confirming the tenant was not purged.
	// Both build-time and commit-time TENANT_FENCED rejections happen after
	// beginAdmitted and record TenantTxAborted.
	fencePre := &commitrequest.FencePrecondition{Token: fencetoken.Digest{}}
	curFence, fenced, ferr := interactive.FenceAt(tx.Lookup, tn)
	if ferr != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, ferr, maxRows)
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, ferr, maxRows, hooks.BeforeBarrier)
	}
	if _, derr := commitrequest.DecideFence(curFence, fenced, *fencePre, commitrequest.FenceTransition{}); derr != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		if cerr := closeTx(); cerr != nil {
			return nil, cerr
		}
		fe := p.fenceError(tn, derr)
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.TenantFenced, fe.Error(), ftRef, hooks.BeforeBarrier)
	}

	cp, err := p.plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tn)}, nil)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		cerr := closeTx()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}
	boundTargetID, boundSourceID, boundRefIDs, idErr := dmlJobTableIDs(cp.Bound.Plan)
	if idErr != nil {
		return nil, errors.Join(idErr, closeTx())
	}
	if boundTargetID != dmlSpec.TargetTableID {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		if cerr := closeTx(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "target table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	if boundSourceID != dmlSpecSourceID(dmlSpec) {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		if cerr := closeTx(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "source table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	if !slices.Equal(boundRefIDs, payload.ReferencedTableIDs) {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		if cerr := closeTx(); cerr != nil {
			return nil, cerr
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.ObjectNotFound, "referenced table identity changed since job registration", opt.None[jobfmt.JobTenantRef](), hooks.BeforeBarrier)
	}
	pv, err := boundParamValues(chunkParams)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		cerr := closeTx()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}
	acct := tx.Account().Statement()
	chunkRes, err := exec.ExecuteDMLChunk(tx, acct, cp.Bound.Plan, pv, p.lead, exec.DMLChunkOptions{
		AfterPK:       afterPK,
		MaxRows:       maxRows,
		MaxReadBytes:  DMLChunkTargetReadBytes,
		MaxWriteBytes: DMLChunkTargetWriteBytes,
		FrozenNow:     time.UnixMicro(int64(dmlSpec.FrozenNow)),
	})
	accum.addStep(ss.elapsedSince(chunkStart), acct)
	if err != nil {
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		cerr := closeTx()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}

	// If a freshly discovered tenant vanished before s opened (e.g. concurrent
	// PURGE TENANT or DELETE), advance 0x27 as a progress-only commit without
	// attributing tenant stats.
	progressOnly := !resuming && chunkRes.ReachedEnd && chunkRes.ProcessedRows == 0 && acct.ScannedBytes() == 0

	nextBucketProcessed := bucketProcessed + chunkRes.ProcessedRows
	var nextCursor jobfmt.ProgressCursor
	if chunkRes.ReachedEnd {
		if hadCursor {
			if err := tx.Delete(cursorKey); err != nil {
				if !progressOnly {
					finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
				}
				return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
			}
		}
		nextCursor = jobfmt.CursorAfterTenant{TenantID: tenantID}
	} else {
		pk, hasPK := chunkRes.LastPK.Get()
		if !hasPK {
			return nil, dberr.Internal(errors.New("non-terminal cross-tenant DML chunk returned no primary key cursor"))
		}
		encodedCur, eerr := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
			StopSeq:       task.StopSeq,
			ProcessedRows: tenantDone + chunkRes.ProcessedRows,
			PrimaryKey:    pk,
		})
		if eerr != nil {
			return nil, eerr
		}
		if err := tx.Put(cursorKey, encodedCur); err != nil {
			if !progressOnly {
				finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			}
			return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
		}
		// Zero tenant PK bytes in 0x27: mid-tenant PK lives exclusively in 0x2b.
		nextCursor = jobfmt.CursorAfterRow{TenantID: opt.Some(tenantID), PrimaryKey: nil}
	}
	encodedProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         task.JobID,
		StopSeq:       task.StopSeq,
		ProcessedRows: nextBucketProcessed,
		Cursor:        nextCursor,
	})
	if err != nil {
		return nil, err
	}
	if err := tx.Put(progKey, encodedProg); err != nil {
		if !progressOnly {
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		}
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}

	req, failure, err := tx.Request()
	if err != nil {
		if !progressOnly {
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		}
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}
	if failure != nil {
		if !progressOnly {
			finishDMLChunkAccum(&accum, p.stats, tn, failure, maxRows)
		}
		cerr := closeTx()
		out, ferr := classifyCrossDMLChunkErr(ctx, c, task, ftRef, failure, maxRows, hooks.BeforeBarrier)
		return out, errors.Join(ferr, cerr)
	}
	req.Tenant = sharedrefs.RefTenant(tn)
	req.FencePrecondition = fencePre
	req.DiskFullPolicy = commitrequest.DiskFullRejectClient
	txAcct := tx.Account()
	if err := closeTx(); err != nil {
		return nil, err
	}
	ans, err := p.adj.Commit(ctx, req)
	if err != nil {
		if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
			if !progressOnly {
				accum.finishOutcome(p.stats, tn, TenantTxAborted)
			}
			fe := p.fenceError(tn, err)
			return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, reasons.TenantFenced, fe.Error(), ftRef, hooks.BeforeBarrier)
		}
		if !progressOnly {
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		}
		return classifyCrossDMLChunkErr(ctx, c, task, ftRef, err, maxRows, hooks.BeforeBarrier)
	}
	switch ans.Kind {
	case commitrequest.Aborted:
		if !progressOnly {
			accum.addConflict()
			accum.finishOutcome(p.stats, tn, TenantTxRetry)
		}
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.BuildAgain:
		if !progressOnly {
			accum.addConflict()
			accum.finishOutcome(p.stats, tn, TenantTxRetry)
		}
		return DMLChunkConflict{LastLSN: ans.Catalog}, nil
	case commitrequest.Unknown:
		if !progressOnly {
			accum.finishOutcome(p.stats, tn, TenantTxRetry)
		}
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.Committed:
		if !progressOnly {
			accum.setCommitted(commitResult{
				commitTime: ans.CommitTime,
				writeBytes: uint64(max(0, txAcct.Writes())),
			})
			accum.finishOutcome(p.stats, tn, TenantTxCommitted)
		}
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return nil, err
		}
		return DMLChunkAdvanced{ProcessedRows: nextBucketProcessed, Done: false}, nil
	default:
		if !progressOnly {
			accum.finishOutcome(p.stats, tn, TenantTxRetry)
		}
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	}
}

var crossDMLGlobalFailure = reasons.NewTable(reasons.Cases[bool]{
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  false,
	CheckViolation:        false,
	NotNullViolation:      false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          false,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	SqlSyntax:             false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	InvalidRequest:        false,
	InvalidValue:          false,
	ValueOutOfRange:       false,
	DivisionByZero:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              true,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	SizeLimitExceeded:     false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      true,
	Unauthenticated:       false,
	Unimplemented:         true,
	Internal:              false,
})

func classifyCrossDMLChunkErr(ctx context.Context, c *JobCoordinator, task CrossTenantDMLTask, failedTenant opt.Val[jobfmt.JobTenantRef], err error, maxRows int, beforeBarrier func() context.Context) (DMLChunkOutcome, error) {
	cl := classifyDMLError(err, maxRows)
	switch cl.class {
	case dmlErrInterrupted, dmlErrUnclassified:
		return nil, err
	case dmlErrNotLeader:
		return DMLChunkNotLeader{}, nil
	case dmlErrRetryConflict, dmlErrRetryNoConflict:
		return DMLChunkConflict{LastLSN: cl.lastLSN}, nil
	case dmlErrTooLarge:
		return DMLChunkTooLarge{}, nil
	case dmlErrPermanent:
		ft := failedTenant
		if crossDMLGlobalFailure.Get(cl.reason) {
			ft = opt.None[jobfmt.JobTenantRef]()
		}
		return failCrossTenantDMLJobWithBarrier(c, ctx, task.JobID, task.StopSeq, cl.reason, cl.message, ft, beforeBarrier)
	}
	return nil, err
}
