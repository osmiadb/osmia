package queryprocessor

import (
	"context"
	"errors"
	"fmt"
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

// failCrossTenantDMLJob transitions a RUNNING cross-tenant DML job on Meta to
// FAILED iff its stored StopSeq equals chunkStopSeq. It atomically sets
// 0x06 StatusFailed (StopSeq++, FailedTenant set only for in-tenant chunk
// errors) and 0x08 DMLReservation{Paused: true, StopSeq: newSeq}, then runs
// AwaitJobStopBarrier across all Data Shards before returning.
func (c *JobCoordinator) failCrossTenantDMLJob(
	ctx context.Context,
	jobID ids.JobID,
	chunkStopSeq uint64,
	reason reasons.Error,
	message string,
	failedTenant opt.Val[jobfmt.JobTenantRef],
) (DMLChunkOutcome, error) {
	return failCrossTenantDMLJobWithBarrier(c, ctx, jobID, chunkStopSeq, reason, message, failedTenant, nil)
}

type crossFailStatus uint8

const (
	crossFailNotApplied crossFailStatus = iota
	crossFailBackgroundPaused
	crossFailApplied
)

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
		newSeq, catVer, status, err := failCrossTenantDMLJobOnce(c, ctx, jobID, chunkStopSeq, reason, message, failedTenant, seen)
		if cf, isConflict := errors.AsType[conflictError](err); isConflict {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			if isLeaderLost(err) {
				return DMLChunkNotLeader{}, nil
			}
			return nil, err
		}
		switch status {
		case crossFailBackgroundPaused:
			return DMLChunkBackgroundPaused{}, nil
		case crossFailNotApplied:
			return DMLChunkStopped{}, nil
		case crossFailApplied:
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
) (newSeq uint64, catVer logentry.LSN, status crossFailStatus, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, 0, crossFailNotApplied, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	// Reading ControlState through tx adds ControlStateKey to req.Reads so
	// a concurrent pause aborts commitCatalog instead of rebuilding in place.
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	if err != nil {
		return 0, 0, crossFailNotApplied, err
	}
	if ctrl.BackgroundPaused {
		return 0, 0, crossFailBackgroundPaused, nil
	}
	rec, found, err := readMetaJobInTx(tx, jobID)
	if err != nil || !found {
		return 0, 0, crossFailNotApplied, err
	}
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != chunkStopSeq {
		return 0, 0, crossFailNotApplied, nil
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return 0, 0, crossFailNotApplied, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return 0, 0, crossFailNotApplied, nil
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.FailCrossTenantDML{
		Reason:        reason,
		Message:       message,
		FailedTenant:  failedTenant,
		ProcessedRows: opt.None[uint64](),
	})
	if err != nil {
		return 0, 0, crossFailNotApplied, dberr.Internal(err)
	}
	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return 0, 0, crossFailNotApplied, dberr.Internal(serr)
	}
	tt, err := applyCrossTenantReservationEffect(tx, slotTables, jobID, eff.Reservation)
	if err != nil {
		return 0, 0, crossFailNotApplied, err
	}
	if tt != ids.NoTenantType {
		sum, serr := sumCrossTenantProgress(c, ctx, tt, jobID)
		if serr != nil {
			return 0, 0, crossFailNotApplied, serr
		}
		if sum > nextRec.ProcessedRows {
			nextRec, eff, err = jobfmt.Next(rec, jobfmt.FailCrossTenantDML{
				Reason:        reason,
				Message:       message,
				FailedTenant:  failedTenant,
				ProcessedRows: opt.Some(sum),
			})
			if err != nil {
				return 0, 0, crossFailNotApplied, dberr.Internal(err)
			}
		}
	}
	newSeq = nextRec.StopSeq
	if eff.WriteRecord {
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return 0, 0, crossFailNotApplied, dberr.Internal(err)
		}
		if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
			return 0, 0, crossFailNotApplied, err
		}
	}
	evs, err := mapJobEvent(eff.Event)
	if err != nil {
		return 0, 0, crossFailNotApplied, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{events: evs})
	if err != nil {
		return 0, 0, crossFailNotApplied, err
	}
	ver := s.Catalog().Version()
	if cr.committed {
		ver = cr.catalogVersion
	}
	return newSeq, ver, crossFailApplied, nil
}

// FinalizeCrossTenantDMLJob atomically folds processedRows into Meta 0x06
// StatusSucceeded, deletes 0x2b(NoTenant, 0x01 || jobID), and clears 0x08
// DMLReservation so callers may wake SweepOrphanProgress strictly afterwards.
func (c *JobCoordinator) FinalizeCrossTenantDMLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (StageTransitionResult, error) {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		res, err := finalizeCrossTenantDMLJobOnce(c, ctx, jobID, tableID, processedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok {
			if ctx.Err() != nil {
				return StageTransitionResult{}, ctx.Err()
			}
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
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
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
	slotTables := []ids.ObjectID{tableID}
	if dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
		var serr error
		slotTables, serr = dmlSpec.SlotTableIDs()
		if serr != nil {
			return StageTransitionResult{}, dberr.Internal(serr)
		}
	}
	paused, err := clearCrossTenantDMLReservationsIfActive(tx, slotTables, jobID, rec.StopSeq)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if paused {
		return StageTransitionResult{Paused: true}, nil
	}
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if err := tx.Delete(payloadKey); err != nil {
		return StageTransitionResult{}, err
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.Succeed{
		FinishedAt:    jobfmt.PlaceholderCommitTime,
		ProcessedRows: max(rec.ProcessedRows, processedRows),
	})
	if err != nil {
		return StageTransitionResult{}, dberr.Internal(err)
	}
	jobKey := keyspace.JobKey(jobID)
	placeholder, err := jobfmt.EncodeJobRecord(nextRec)
	if err != nil {
		return StageTransitionResult{}, dberr.Internal(err)
	}
	if err := tx.Put(jobKey, placeholder); err != nil {
		return StageTransitionResult{}, err
	}
	evs, err := mapJobEvent(eff.Event)
	if err != nil {
		return StageTransitionResult{}, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, withJobCommitTime(c.meta.adj.Commit, jobKey, nextRec, eff.CommitTimeFill), commitrequest.DiskFullAllowInternal, nil, commitEffects{events: evs})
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
		entries, eerr := scanJobProgressOnView(sid, v.Scan, tt, jobID)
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

func updateCrossTenantDMLReservation(
	tx *txn.Tx,
	tableID ids.ObjectID,
	jobID ids.JobID,
	fn func(slot catalog.DMLSlotReservation) (next opt.Val[catalog.DMLSlotReservation], reject bool),
) (tt ids.TenantTypeID, rejected bool, err error) {
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tableID))
	if err != nil || !foundDesc {
		return 0, false, err
	}
	desc, err := catalog.DecodeDescriptor(tableID, rawDesc)
	if err != nil {
		return 0, false, unreadableTableDescriptor(shardmap.MetaID, tableID, err)
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl {
		return 0, false, nil
	}
	tt = tbl.TenantTypeID()
	slot, hasRes := tbl.DMLReservation.Get()
	if !hasRes || slot.JobID != jobID {
		return tt, false, nil
	}
	next, reject := fn(slot)
	if reject {
		return tt, true, nil
	}
	cloned := tbl.Clone()
	cloned.DMLReservation = next
	descBytes, eerr := catalog.EncodeDescriptor(cloned)
	if eerr != nil {
		return 0, false, eerr
	}
	if perr := tx.Put(keyspace.DescriptorKey(tableID), descBytes); perr != nil {
		return 0, false, perr
	}
	return tt, false, nil
}

func applyCrossTenantReservationEffect(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID, eff jobfmt.ReservationEffect) (ids.TenantTypeID, error) {
	switch r := eff.(type) {
	case jobfmt.NoReservationEffect:
		return ids.NoTenantType, nil
	case jobfmt.SetReservation:
		return setCrossTenantDMLReservations(tx, tableIDs, jobID, r.Paused, r.StopSeq)
	case jobfmt.ClearReservation:
		return ids.NoTenantType, clearCrossTenantDMLReservationsForJob(tx, tableIDs, jobID)
	default:
		return ids.NoTenantType, dberr.Internal(fmt.Errorf("unexpected reservation effect %T", eff))
	}
}

func setCrossTenantDMLReservations(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID, paused bool, stopSeq uint64) (ids.TenantTypeID, error) {
	var tt ids.TenantTypeID
	for _, tableID := range tableIDs {
		got, _, err := updateCrossTenantDMLReservation(tx, tableID, jobID, func(catalog.DMLSlotReservation) (opt.Val[catalog.DMLSlotReservation], bool) {
			return opt.Some(catalog.DMLSlotReservation{
				JobID:   jobID,
				StopSeq: stopSeq,
				Paused:  paused,
			}), false
		})
		if err != nil {
			return 0, err
		}
		if tt == ids.NoTenantType && got != ids.NoTenantType {
			tt = got
		}
	}
	return tt, nil
}

func clearCrossTenantDMLReservationsIf(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID, wantPaused bool, stopSeq uint64) (bool, error) {
	type matchedTable struct {
		id  ids.ObjectID
		tbl *catalog.Table
	}
	var toClear []matchedTable
	for _, tableID := range tableIDs {
		rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tableID))
		if err != nil {
			return false, err
		}
		if !foundDesc {
			continue
		}
		desc, err := catalog.DecodeDescriptor(tableID, rawDesc)
		if err != nil {
			return false, unreadableTableDescriptor(shardmap.MetaID, tableID, err)
		}
		tbl, isTbl := desc.(*catalog.Table)
		if !isTbl {
			continue
		}
		slot, hasRes := tbl.DMLReservation.Get()
		if !hasRes || slot.JobID != jobID {
			continue
		}
		if slot.Paused != wantPaused || slot.StopSeq != stopSeq {
			return true, nil
		}
		toClear = append(toClear, matchedTable{id: tableID, tbl: tbl})
	}
	for _, m := range toClear {
		cloned := m.tbl.Clone()
		cloned.DMLReservation = opt.None[catalog.DMLSlotReservation]()
		descBytes, err := catalog.EncodeDescriptor(cloned)
		if err != nil {
			return false, err
		}
		if err := tx.Put(keyspace.DescriptorKey(m.id), descBytes); err != nil {
			return false, err
		}
	}
	return false, nil
}

func clearCrossTenantDMLReservationsIfActive(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID, stopSeq uint64) (bool, error) {
	return clearCrossTenantDMLReservationsIf(tx, tableIDs, jobID, false, stopSeq)
}

func clearCrossTenantDMLReservationsIfPaused(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID, stopSeq uint64) (bool, error) {
	return clearCrossTenantDMLReservationsIf(tx, tableIDs, jobID, true, stopSeq)
}

func clearCrossTenantDMLReservationsForJob(tx *txn.Tx, tableIDs []ids.ObjectID, jobID ids.JobID) error {
	for _, tableID := range tableIDs {
		if _, _, err := updateCrossTenantDMLReservation(tx, tableID, jobID, func(catalog.DMLSlotReservation) (opt.Val[catalog.DMLSlotReservation], bool) {
			return opt.None[catalog.DMLSlotReservation](), false
		}); err != nil {
			return err
		}
	}
	return nil
}

var errCrossTenantStopChanged = errors.New("cross-tenant DML job stop state changed before finalize")

// crossTenantFoldResult holds the summed 0x27 progress and the StopSeq at
// which the cross-tenant DML job was confirmed paused (or failed) across all
// Data Shards.
type crossTenantFoldResult struct {
	processed     uint64
	stopSeq       uint64
	pausedByBatch bool
	found         bool
}

// pauseAndFoldCrossTenantDML stops jobID via StopCrossTenantDML (pausing
// RUNNING with StopSeq++, bumping PAUSED with StopSeq++ when a slot needs
// repair, or repairing unpaused/lower-sequence matching reservations on FAILED
// without writing 0x06 or changing StopSeq), waits for AwaitJobStopBarrier
// across all Data Shards without waking orphan sweep, and returns the exact
// summed 0x27 ProcessedRows across all Data Shards along with the stopped
// StopSeq. Once committed, it returns found=true with stopSeq and
// pausedByBatch even if the stop barrier or progress sum subsequently fails.
func pauseAndFoldCrossTenantDML(c *JobCoordinator, ctx context.Context, jobID ids.JobID) (crossTenantFoldResult, error) {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		stopSeq, barrierLSN, tt, pausedFromRunning, found, err := pauseCrossTenantDMLOnce(c, ctx, jobID, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return crossTenantFoldResult{}, err
		}
		if !found {
			return crossTenantFoldResult{}, nil
		}
		paused := crossTenantFoldResult{
			stopSeq:       stopSeq,
			pausedByBatch: pausedFromRunning,
			found:         true,
		}
		if err := ctx.Err(); err != nil {
			return paused, err
		}
		if err := c.meta.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: jobID, StopSeq: stopSeq}, barrierLSN); err != nil {
			return paused, err
		}
		sum, err := sumCrossTenantProgress(c, ctx, tt, jobID)
		if err != nil {
			return paused, err
		}
		paused.processed = sum
		return paused, nil
	}
}

func pauseCrossTenantDMLOnce(c *JobCoordinator, ctx context.Context, jobID ids.JobID, seen logentry.LSN) (stopSeq uint64, barrierLSN logentry.LSN, tt ids.TenantTypeID, pausedFromRunning bool, found bool, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, 0, 0, false, false, err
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
		return 0, 0, 0, false, false, err
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return 0, 0, 0, false, false, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return 0, 0, 0, false, false, nil
	}
	if rec.State().IsTerminal(jobfmt.JobKindDML) {
		return 0, 0, 0, false, false, nil
	}
	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return 0, 0, 0, false, false, dberr.Internal(serr)
	}
	allPaused := true
	sawTable := false
	for _, tid := range slotTables {
		rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tid))
		if err != nil {
			return 0, 0, 0, false, false, err
		}
		if !foundDesc {
			continue
		}
		desc, derr := catalog.DecodeDescriptor(tid, rawDesc)
		if derr != nil {
			return 0, 0, 0, false, false, unreadableTableDescriptor(shardmap.MetaID, tid, derr)
		}
		t, isTbl := desc.(*catalog.Table)
		if !isTbl {
			continue
		}
		sawTable = true
		if tt == ids.NoTenantType {
			tt = t.TenantTypeID()
		}
		res, hasRes := t.DMLReservation.Get()
		if !hasRes || res.JobID != jobID {
			allPaused = false
			continue
		}
		if res.StopSeq > rec.StopSeq {
			return 0, 0, 0, false, false, dberr.Internal(fmt.Errorf("job %s table %d has reservation stop_seq %d above record stop_seq %d", jobID, tid, res.StopSeq, rec.StopSeq))
		}
		if !res.Paused || res.StopSeq != rec.StopSeq {
			allPaused = false
		}
	}
	if rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed {
		if !sawTable || allPaused {
			return rec.StopSeq, snapVer, tt, false, true, nil
		}
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.StopCrossTenantDML{})
	if err != nil {
		return 0, 0, 0, false, false, dberr.Internal(err)
	}
	if _, err := applyCrossTenantReservationEffect(tx, slotTables, jobID, eff.Reservation); err != nil {
		return 0, 0, 0, false, false, err
	}
	if eff.WriteRecord {
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return 0, 0, 0, false, false, dberr.Internal(err)
		}
		if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
			return 0, 0, 0, false, false, err
		}
	}
	evs, err := mapJobEvent(eff.Event)
	if err != nil {
		return 0, 0, 0, false, false, err
	}
	if c.meta.onClientWrite != nil {
		if merr := c.meta.onClientWrite(); merr != nil {
			return 0, 0, 0, false, false, merr
		}
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(context.WithoutCancel(ctx), tx, c.meta.adj.Commit, commitrequest.DiskFullAdmitClient, nil, commitEffects{events: evs})
	if err != nil {
		return 0, 0, 0, false, false, err
	}
	ver := snapVer
	if cr.committed {
		ver = cr.catalogVersion
	}
	return nextRec.StopSeq, ver, tt, eff.StateChanged, true, nil
}

// resumeCrossTenantDMLIfAtStopSeq resumes jobID back to RUNNING only if it is
// still PAUSED at stopSeq.
func resumeCrossTenantDMLIfAtStopSeq(c *JobCoordinator, ctx context.Context, jobID ids.JobID, stopSeq uint64) error {
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		catVer, committed, err := resumeCrossTenantDMLIfAtStopSeqOnce(c, ctx, jobID, stopSeq, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return err
		}
		if committed && c.meta.sharedRefs.IsMultiShard() {
			return c.meta.router.CatchUpCatalog(ctx, catVer, c.meta.allDataShards()...)
		}
		return nil
	}
}

func resumeCrossTenantDMLInTx(tx *txn.Tx, jobID ids.JobID, stopSeq uint64) ([]jobEvent, bool, error) {
	rec, exists, err := readMetaJobInTx(tx, jobID)
	if err != nil || !exists {
		return nil, false, err
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return nil, false, nil
	}
	if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
		return nil, false, nil
	}
	if rec.State() != jobfmt.JobStatePaused || rec.StopSeq != stopSeq {
		return nil, false, nil
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.ResumeCrossTenantDML{})
	if err != nil {
		return nil, false, dberr.Internal(err)
	}
	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return nil, false, dberr.Internal(serr)
	}
	if _, err := applyCrossTenantReservationEffect(tx, slotTables, jobID, eff.Reservation); err != nil {
		return nil, false, err
	}
	if eff.WriteRecord {
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return nil, false, dberr.Internal(err)
		}
		if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
			return nil, false, err
		}
	}
	evs, err := mapJobEvent(eff.Event)
	if err != nil {
		return nil, false, err
	}
	return evs, eff.WriteRecord, nil
}

type stoppedCrossJob struct {
	jobID         ids.JobID
	processed     uint64
	stopSeq       uint64
	pausedByBatch bool
}

func lookupStoppedCrossJob(list []stoppedCrossJob, jobID ids.JobID) (stoppedCrossJob, bool) {
	for _, e := range list {
		if e.jobID == jobID {
			return e, true
		}
	}
	return stoppedCrossJob{}, false
}

func setStoppedCrossJob(list []stoppedCrossJob, jobID ids.JobID, folded crossTenantFoldResult) []stoppedCrossJob {
	for i := range list {
		if list[i].jobID == jobID {
			list[i].processed = folded.processed
			list[i].stopSeq = folded.stopSeq
			list[i].pausedByBatch = folded.pausedByBatch
			return list
		}
	}
	return append(list, stoppedCrossJob{
		jobID:         jobID,
		processed:     folded.processed,
		stopSeq:       folded.stopSeq,
		pausedByBatch: folded.pausedByBatch,
	})
}

// prepareBatchCommitEvents collects job state-change events for the final
// transaction of a batch and writes the resume of any unkilled cross-tenant DML
// job paused by this batch directly into tx so the resume commits atomically
// with the batch. Killed jobs already carry StatusKilled in tx's buffered
// writes, so resumeCrossTenantDMLInTx skips them automatically.
func prepareBatchCommitEvents(tx *txn.Tx, b *batchRun) ([]jobEvent, error) {
	evs, err := killedJobEvents(b.killedJobs)
	if err != nil {
		return nil, err
	}
	for _, s := range b.stoppedCrossJobs {
		if !s.pausedByBatch {
			continue
		}
		ev, _, err := resumeCrossTenantDMLInTx(tx, s.jobID, s.stopSeq)
		if err != nil {
			return nil, err
		}
		evs = append(evs, ev...)
	}
	return evs, nil
}

func resumeCrossTenantDMLIfAtStopSeqOnce(c *JobCoordinator, ctx context.Context, jobID ids.JobID, stopSeq uint64, seen logentry.LSN) (catVer logentry.LSN, committed bool, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, false, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	ev, resumed, err := resumeCrossTenantDMLInTx(tx, jobID, stopSeq)
	if err != nil || !resumed {
		return 0, false, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullRejectClient, nil, commitEffects{events: ev})
	if err != nil {
		return 0, false, err
	}
	return cr.catalogVersion, cr.committed, nil
}

// finalizeKillCrossTenantDML commits Step 2 of KILL JOB for a cross-tenant DML
// job after pauseAndFoldCrossTenantDML has already stopped all Data Shards and
// summed their 0x27 ProcessedRows. If a concurrent RESUME changed the job's
// state or StopSeq after folded was captured, it repeats pause, barrier, and
// fold before finalizing. It atomically folds folded.processed into Meta 0x06
// KILLED, deletes 0x2b(NoTenant, 0x01 || jobID), clears 0x08 DMLReservation,
// and then wakes SweepOrphanProgress via AwaitJobStopBarrier with
// StopSeq=math.MaxUint64.
func finalizeKillCrossTenantDML(
	ctx context.Context,
	owner *Processor,
	parsed *syntax.Parsed,
	tn tenant.Key,
	cap auth.JobCap,
	jobID ids.JobID,
	privs []idempotency.PrivilegeEntry,
	canSeeJobs bool,
	folded crossTenantFoldResult,
) (ControlJobResult, bool, error) {
	var seen logentry.LSN
	for {
		res, found, err := finalizeKillCrossTenantDMLOnce(ctx, owner, parsed, tn, cap, jobID, privs, canSeeJobs, folded, seen)
		if errors.Is(err, errCrossTenantStopChanged) && ctx.Err() == nil {
			refolded, ferr := pauseAndFoldCrossTenantDML(NewJobCoordinator(owner), ctx, jobID)
			if ferr != nil {
				return ControlJobResult{}, false, ferr
			}
			folded = refolded
			seen = 0
			continue
		}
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
	folded crossTenantFoldResult,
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
	if !folded.found || (rec.State() != jobfmt.JobStatePaused && rec.State() != jobfmt.JobStateFailed) || rec.StopSeq != folded.stopSeq {
		return ControlJobResult{}, true, errCrossTenantStopChanged
	}
	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return ControlJobResult{}, true, dberr.Internal(serr)
	}
	rejected, err := clearCrossTenantDMLReservationsIfPaused(tx, slotTables, jobID, folded.stopSeq)
	if err != nil {
		return ControlJobResult{}, true, err
	}
	if rejected {
		return ControlJobResult{}, true, errCrossTenantStopChanged
	}
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return ControlJobResult{}, true, dberr.Internal(err)
	}
	if err := tx.Delete(payloadKey); err != nil {
		return ControlJobResult{}, true, err
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.Kill{
		FinishedAt:    jobfmt.PlaceholderCommitTime,
		ProcessedRows: opt.Some(max(rec.ProcessedRows, folded.processed)),
	})
	if err != nil {
		return ControlJobResult{}, true, dberr.Internal(err)
	}
	jobKey := keyspace.JobKey(jobID)
	placeholder, err := jobfmt.EncodeJobRecord(nextRec)
	if err != nil {
		return ControlJobResult{}, true, dberr.Internal(err)
	}
	if err := tx.Put(jobKey, placeholder); err != nil {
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
		isCatalog:  true,
		privileges: privs,
		audits:     audits,
	}
	txOpen = false
	cr, err := owner.commitCatalog(ctx, tx, withJobCommitTime(owner.adj.Commit, jobKey, nextRec, eff.CommitTimeFill), commitrequest.DiskFullAdmitClient, ca, commitEffects{events: evs})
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
	return ControlJobResult{State: nextRec.State().String(), Changed: eff.StateChanged}, true, nil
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
