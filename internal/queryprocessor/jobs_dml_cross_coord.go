package queryprocessor

import (
	"context"
	"errors"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func (c *JobCoordinator) FailCrossTenantDMLJob(
	ctx context.Context,
	jobID ids.JobID,
	chunkStopSeq uint64,
	reason reasons.Error,
	message string,
	failedTenant opt.Val[jobfmt.JobTenantRef],
) (DMLChunkOutcome, error) {
	return failCrossTenantDMLJobWithBarrier(c, ctx, jobID, chunkStopSeq, reason, message, failedTenant, nil)
}

func failCrossTenantDMLJobWithBarrier(
	c *JobCoordinator,
	ctx context.Context,
	jobID ids.JobID,
	chunkStopSeq uint64,
	reason reasons.Error,
	message string,
	failedTenant opt.Val[jobfmt.JobTenantRef],
	beforeBarrier func() context.Context,
) (DMLChunkOutcome, error) {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		newSeq, catVer, applied, err := failCrossTenantDMLJobOnce(c, ctx, jobID, chunkStopSeq, reason, message, failedTenant, seen)
		if cf, isConflict := errors.AsType[conflictError](err); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			if isLeaderLost(err) {
				return DMLChunkNotLeader{}, nil
			}
			return nil, err
		}
		if !applied {
			return DMLChunkStopped{}, nil
		}
		barrierCtx := ctx
		if beforeBarrier != nil {
			barrierCtx = inflight.WithoutHandle(beforeBarrier())
		}
		if err := c.meta.router.AwaitJobStopBarrier(barrierCtx, StopOneJob{JobID: jobID, StopSeq: newSeq}, catVer); err != nil {
			if isLeaderLost(err) {
				return DMLChunkNotLeader{}, nil
			}
			return nil, err
		}
		return DMLChunkFailed{Reason: reason}, nil
	}
}

func failCrossTenantDMLJobOnce(
	c *JobCoordinator,
	ctx context.Context,
	jobID ids.JobID,
	chunkStopSeq uint64,
	reason reasons.Error,
	message string,
	failedTenant opt.Val[jobfmt.JobTenantRef],
	seen logentry.LSN,
) (newSeq uint64, catVer logentry.LSN, applied bool, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, 0, false, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	rec, found, err := readMetaJobInTx(tx, jobID)
	if err != nil || !found {
		return 0, 0, false, err
	}
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != chunkStopSeq {
		return 0, 0, false, nil
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return 0, 0, false, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return 0, 0, false, nil
	}
	newSeq = rec.StopSeq
	if newSeq < math.MaxUint64 {
		newSeq++
	}
	var tt ids.TenantTypeID
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(dmlSpec.TargetTableID))
	if err != nil {
		return 0, 0, false, err
	}
	if foundDesc {
		desc, derr := catalog.DecodeDescriptor(dmlSpec.TargetTableID, rawDesc)
		if derr != nil {
			return 0, 0, false, derr
		}
		if tbl, isTbl := desc.(*catalog.Table); isTbl {
			tt = tbl.TenantTypeID()
			if res, hasRes := tbl.DMLReservation.Get(); hasRes && res.JobID == jobID {
				cloned := tbl.Clone()
				cloned.DMLReservation = opt.Some(catalog.DMLSlotReservation{
					JobID:   jobID,
					StopSeq: newSeq,
					Paused:  true,
				})
				descBytes, eerr := catalog.EncodeDescriptor(cloned)
				if eerr != nil {
					return 0, 0, false, eerr
				}
				if perr := tx.Put(keyspace.DescriptorKey(tbl.ID), descBytes); perr != nil {
					return 0, 0, false, perr
				}
			}
		}
	}
	if tt != ids.NoTenantType {
		if sum, serr := sumCrossTenantProgress(c, ctx, tt, jobID); serr == nil && sum > rec.ProcessedRows {
			rec.ProcessedRows = sum
		}
	}
	safeMsg := truncateUTF8(message, jobfmt.MaxFailureMessageBytes)
	if safeMsg == "" {
		safeMsg = "job failed"
	}
	storedReason := reason
	if storedReason != (reasons.Error{}) && storedReason.Reason() == "" {
		storedReason = reasons.Error{}
	}
	rec.StopSeq = newSeq
	rec.Status = jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: storedReason, Message: safeMsg},
		FailedTenant: failedTenant,
	}
	encoded, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return 0, 0, false, err
	}
	if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
		return 0, 0, false, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, jobFailedEvent{id: jobID, kind: jobfmt.JobKindDML})
	if err != nil {
		return 0, 0, false, err
	}
	ver := s.Catalog().Version()
	if cr.committed {
		ver = cr.catalogVersion
	}
	return newSeq, ver, true, nil
}

// FinalizeCrossTenantDMLJob atomically folds processedRows into Meta 0x06
// StatusSucceeded, deletes 0x2b(NoTenant, 0x01 || jobID), and clears 0x08
// DMLReservation so callers may wake SweepOrphanProgress strictly afterwards.
func (c *JobCoordinator) FinalizeCrossTenantDMLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (StageTransitionResult, error) {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		res, err := finalizeCrossTenantDMLJobOnce(c, ctx, jobID, tableID, processedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return res, err
	}
}

func finalizeCrossTenantDMLJobOnce(c *JobCoordinator, ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64, seen logentry.LSN) (res StageTransitionResult, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return StageTransitionResult{}, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	ctrl, err := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }).ControlState()
	if err != nil {
		return StageTransitionResult{}, err
	}
	if ctrl.BackgroundPaused {
		return StageTransitionResult{BackgroundOff: true}, nil
	}
	rec, found, err := readMetaJobInTx(tx, jobID)
	if err != nil || !found {
		return StageTransitionResult{NotFound: !found}, err
	}
	if rec.State().IsTerminal(rec.Spec.Kind()) {
		return StageTransitionResult{Done: true}, nil
	}
	if rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed {
		return StageTransitionResult{Paused: true}, nil
	}
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tableID))
	if err != nil {
		return StageTransitionResult{}, err
	}
	if foundDesc {
		desc, derr := catalog.DecodeDescriptor(tableID, rawDesc)
		if derr != nil {
			return StageTransitionResult{}, derr
		}
		if tbl, isTbl := desc.(*catalog.Table); isTbl {
			if slot, hasRes := tbl.DMLReservation.Get(); hasRes && slot.JobID == jobID {
				if slot.Paused || slot.StopSeq != rec.StopSeq {
					return StageTransitionResult{Paused: true}, nil
				}
				cloned := tbl.Clone()
				cloned.DMLReservation = opt.None[catalog.DMLSlotReservation]()
				descBytes, eerr := catalog.EncodeDescriptor(cloned)
				if eerr != nil {
					return StageTransitionResult{}, eerr
				}
				if perr := tx.Put(keyspace.DescriptorKey(tbl.ID), descBytes); perr != nil {
					return StageTransitionResult{}, perr
				}
			}
		}
	}
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if err := tx.Delete(payloadKey); err != nil {
		return StageTransitionResult{}, err
	}
	rec.ProcessedRows = max(rec.ProcessedRows, processedRows)
	rec.Status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(math.MaxInt64)}
	jobKey := keyspace.JobKey(jobID)
	placeholder, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if err := tx.Put(jobKey, placeholder); err != nil {
		return StageTransitionResult{}, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, stampJobSend(c.meta.adj.Commit, jobKey, func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
		r := rec
		r.Status = jobfmt.StatusSucceeded{FinishedAt: at}
		return r, nil
	}), commitrequest.DiskFullAllowInternal, nil, jobStateChangedEvent{id: jobID, kind: jobfmt.JobKindDML, state: jobfmt.JobStateSucceeded})
	if err != nil {
		return StageTransitionResult{}, err
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion, Done: true}, nil
}

func sumCrossTenantProgress(c *JobCoordinator, ctx context.Context, tt ids.TenantTypeID, jobID ids.JobID) (uint64, error) {
	if tt == ids.NoTenantType {
		return 0, nil
	}
	var shardIDs []ids.ShardID
	if !c.meta.sharedRefs.IsMultiShard() {
		shardIDs = []ids.ShardID{shardmap.GlobalID}
	} else {
		for _, sh := range c.meta.router.DataShards() {
			if sh.ID() != shardmap.GlobalID {
				shardIDs = append(shardIDs, sh.ID())
			}
		}
	}
	var total uint64
	for _, sid := range shardIDs {
		p, ok := c.processorFor(sid)
		if !ok {
			return 0, dberr.New(reasons.LeaderUnavailable, "a data shard leader is unavailable while summing job progress")
		}
		lsn, err := p.readLSN(ctx)
		if err != nil {
			return 0, err
		}
		if err := p.waitApplied(ctx, lsn); err != nil {
			return 0, err
		}
		v, err := p.storage.View()
		if err != nil {
			return 0, snapshots.StateStopped()
		}
		entries, eerr := scanJobProgressOnView(v.Scan, tt, jobID)
		if cerr := v.Close(); cerr != nil {
			return 0, errors.Join(eerr, cerr)
		}
		if eerr != nil {
			return 0, eerr
		}
		for _, e := range entries {
			total += e.prog.ProcessedRows
		}
	}
	return total, nil
}

func setCrossTenantDMLReservation(tx *txn.Tx, tableID ids.ObjectID, jobID ids.JobID, paused bool, stopSeq uint64) (ids.TenantTypeID, error) {
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tableID))
	if err != nil || !foundDesc {
		return 0, err
	}
	desc, err := catalog.DecodeDescriptor(tableID, rawDesc)
	if err != nil {
		return 0, err
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl {
		return 0, nil
	}
	tt := tbl.TenantTypeID()
	if res, hasRes := tbl.DMLReservation.Get(); hasRes && res.JobID == jobID {
		cloned := tbl.Clone()
		cloned.DMLReservation = opt.Some(catalog.DMLSlotReservation{
			JobID:   jobID,
			StopSeq: stopSeq,
			Paused:  paused,
		})
		descBytes, eerr := catalog.EncodeDescriptor(cloned)
		if eerr != nil {
			return 0, eerr
		}
		if perr := tx.Put(keyspace.DescriptorKey(tableID), descBytes); perr != nil {
			return 0, perr
		}
	}
	return tt, nil
}

func clearCrossTenantDMLReservation(tx *txn.Tx, tableID ids.ObjectID, jobID ids.JobID) (ids.TenantTypeID, error) {
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tableID))
	if err != nil || !foundDesc {
		return 0, err
	}
	desc, err := catalog.DecodeDescriptor(tableID, rawDesc)
	if err != nil {
		return 0, err
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl {
		return 0, nil
	}
	tt := tbl.TenantTypeID()
	if res, hasRes := tbl.DMLReservation.Get(); hasRes && res.JobID == jobID {
		cloned := tbl.Clone()
		cloned.DMLReservation = opt.None[catalog.DMLSlotReservation]()
		descBytes, eerr := catalog.EncodeDescriptor(cloned)
		if eerr != nil {
			return 0, eerr
		}
		if perr := tx.Put(keyspace.DescriptorKey(tableID), descBytes); perr != nil {
			return 0, perr
		}
	}
	return tt, nil
}

// pauseAndFoldCrossTenantDML pauses jobID (setting both 0x06 and 0x08
// DMLReservation Paused=true with StopSeq++), waits for AwaitJobStopBarrier
// across all Data Shards without waking orphan sweep, and returns the exact
// summed 0x27 ProcessedRows across all Data Shards.
func pauseAndFoldCrossTenantDML(c *JobCoordinator, ctx context.Context, jobID ids.JobID) (uint64, error) {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		stopSeq, barrierLSN, tt, found, err := pauseCrossTenantDMLOnce(c, ctx, jobID, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, nil
		}
		if err := c.meta.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: stopSeq}, barrierLSN); err != nil {
			return 0, err
		}
		return sumCrossTenantProgress(c, ctx, tt, jobID)
	}
}

func pauseCrossTenantDMLOnce(c *JobCoordinator, ctx context.Context, jobID ids.JobID, seen logentry.LSN) (stopSeq uint64, barrierLSN logentry.LSN, tt ids.TenantTypeID, found bool, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, 0, 0, false, err
	}
	snapVer := s.Catalog().Version()
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	rec, exists, err := readMetaJobInTx(tx, jobID)
	if err != nil || !exists {
		return 0, 0, 0, false, err
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return 0, 0, 0, false, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return 0, 0, 0, false, nil
	}
	if rec.State().IsTerminal(jobfmt.JobKindDML) {
		return 0, 0, 0, false, nil
	}
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(dmlSpec.TargetTableID))
	if err != nil {
		return 0, 0, 0, false, err
	}
	var tbl *catalog.Table
	if foundDesc {
		desc, derr := catalog.DecodeDescriptor(dmlSpec.TargetTableID, rawDesc)
		if derr != nil {
			return 0, 0, 0, false, derr
		}
		if t, isTbl := desc.(*catalog.Table); isTbl {
			tbl = t
			tt = t.TenantTypeID()
		}
	}
	if rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed {
		stopSeq = rec.StopSeq
		if tbl != nil {
			if res, hasRes := tbl.DMLReservation.Get(); hasRes && res.JobID == jobID && res.Paused {
				if res.StopSeq > stopSeq {
					stopSeq = res.StopSeq
				}
				return stopSeq, snapVer, tt, true, nil
			}
		} else {
			return stopSeq, snapVer, tt, true, nil
		}
	}
	newSeq := rec.StopSeq
	if newSeq < math.MaxUint64 {
		newSeq++
	}
	if _, err := setCrossTenantDMLReservation(tx, dmlSpec.TargetTableID, jobID, true, newSeq); err != nil {
		return 0, 0, 0, false, err
	}
	rec.StopSeq = newSeq
	if rec.State() == jobfmt.JobStateRunning {
		rec.Status = jobfmt.StatusPaused{}
	}
	encoded, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return 0, 0, 0, false, err
	}
	if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
		return 0, 0, 0, false, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAdmitClient, nil)
	if err != nil {
		return 0, 0, 0, false, err
	}
	ver := snapVer
	if cr.committed {
		ver = cr.catalogVersion
	}
	return newSeq, ver, tt, true, nil
}

// finalizeKillCrossTenantDML commits Step 2 of KILL JOB for a cross-tenant DML
// job after pauseAndFoldCrossTenantDML has already stopped all Data Shards and
// summed their 0x27 ProcessedRows. It atomically folds foldedRows into Meta
// 0x06 KILLED, deletes 0x2b(NoTenant, 0x01 || jobID), clears 0x08
// DMLReservation, and then wakes SweepOrphanProgress via AwaitJobStopBarrier
// with StopSeq=math.MaxUint64.
func finalizeKillCrossTenantDML(
	ctx context.Context,
	owner *Processor,
	parsed *syntax.Parsed,
	tn tenant.Key,
	cap auth.JobCap,
	jobID ids.JobID,
	privs []idempotency.PrivilegeEntry,
	canSeeJobs bool,
	foldedRows uint64,
) (ControlJobResult, bool, error) {
	var seen logentry.LSN
	for {
		res, found, err := finalizeKillCrossTenantDMLOnce(ctx, owner, parsed, tn, cap, jobID, privs, canSeeJobs, foldedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return res, found, err
	}
}

func finalizeKillCrossTenantDMLOnce(
	ctx context.Context,
	owner *Processor,
	parsed *syntax.Parsed,
	tn tenant.Key,
	cap auth.JobCap,
	jobID ids.JobID,
	privs []idempotency.PrivilegeEntry,
	canSeeJobs bool,
	foldedRows uint64,
	seen logentry.LSN,
) (res ControlJobResult, found bool, retErr error) {
	s, err := owner.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlJobResult{}, false, err
	}
	snapCatalog := s.Catalog().Version()
	tx := owner.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	rec, exists, err := readMetaJobInTx(tx, jobID)
	if err != nil || !exists {
		return ControlJobResult{}, exists, err
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return ControlJobResult{}, false, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return ControlJobResult{}, false, nil
	}
	if rec.State() == jobfmt.JobStateKilled {
		if err := tx.Close(); err != nil {
			return ControlJobResult{}, true, err
		}
		txOpen = false
		if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, snapCatalog); err != nil {
			return ControlJobResult{}, true, err
		}
		return ControlJobResult{State: jobfmt.JobStateKilled.String(), Changed: false}, true, nil
	}
	if rec.State() == jobfmt.JobStateSucceeded {
		return ControlJobResult{}, true, invalidJobStateErr(syntax.JobControlKill, jobID, rec.State())
	}
	if _, err := clearCrossTenantDMLReservation(tx, dmlSpec.TargetTableID, jobID); err != nil {
		return ControlJobResult{}, true, err
	}
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return ControlJobResult{}, true, dberr.Internal(err)
	}
	if err := tx.Delete(payloadKey); err != nil {
		return ControlJobResult{}, true, err
	}
	if rec.StopSeq < math.MaxUint64 {
		rec.StopSeq++
	}
	rec.ProcessedRows = max(rec.ProcessedRows, foldedRows)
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
		isCatalog:  true,
		privileges: privs,
		audits:     audits,
	}
	txOpen = false
	cr, err := owner.commitCatalog(ctx, tx, stampJobSend(owner.adj.Commit, jobKey, func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
		r := rec
		r.Status = jobfmt.StatusKilled{FinishedAt: at}
		return r, nil
	}), commitrequest.DiskFullAdmitClient, ca, jobStateChangedEvent{id: jobID, kind: jobfmt.JobKindDML, state: jobfmt.JobStateKilled})
	if err != nil {
		return ControlJobResult{}, true, hideRevokedJobErr(err, canSeeJobs, jobID)
	}
	barrierLSN := snapCatalog
	if cr.committed {
		barrierLSN = cr.catalogVersion
	}
	if err := owner.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: math.MaxUint64}, barrierLSN); err != nil {
		return ControlJobResult{}, true, err
	}
	return ControlJobResult{State: jobfmt.JobStateKilled.String(), Changed: true}, true, nil
}

// crossTenantDropStopError signals runBatch that a DROP TABLE/SCHEMA CASCADE
// encountered one or more cross-tenant DML jobs that must be stopped and
// folded across all Data Shards before retrying the DROP commit.
type crossTenantDropStopError struct {
	jobIDs []ids.JobID
}

func (e *crossTenantDropStopError) Error() string {
	return "cross-tenant DML job must stop and fold progress before DROP CASCADE"
}
