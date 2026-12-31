package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// KilledJob identifies one active_dml_job (0x2a) killed during catalog drop
// sync together with its slot table IDs and state-change event.
type KilledJob = joblease.KilledJob

// DropKillPlan carries the conflict reads, write ranges, staged deletions,
// CommitTime finalizer, and killed-job metadata returned by
// PlanDropTableKills.
type DropKillPlan = joblease.DropKillPlan

// PlanDropTableKills inspects v for unfinished single-partition DML jobs
// (0x2a) referencing any table in dropped and builds the Data-Shard drop-sync
// kill plan.
func PlanDropTableKills(v joblease.View, isGlobal bool, dropped []ids.ObjectID) (DropKillPlan, error) {
	return joblease.PlanDropTableKills(v, isGlobal, dropped)
}

// ResetTableJobLeases marks proc's table_job_lease tracker unreconciled and
// clears its in-memory slots. Call it on every leader term transition so the
// next registration rebuilds from 0x2a before acquiring or releasing leases.
func ResetTableJobLeases(proc *Processor) {
	if proc != nil && proc.leases != nil {
		proc.leases.Reset()
	}
}

// openLeaseView opens a shard view after running the shard's read barrier
// (readLSN and waitApplied). Passing it to Tracker.Reconcile ensures the
// barrier runs strictly after touch recording begins.
func openLeaseView(p *Processor) func(context.Context) (joblease.View, error) {
	return func(ctx context.Context) (joblease.View, error) {
		lsn, err := p.readLSN(ctx)
		if err != nil {
			return nil, err
		}
		if err := p.waitApplied(ctx, lsn); err != nil {
			return nil, err
		}
		v, verr := p.storage.View()
		if verr != nil {
			return nil, snapshots.StateStopped()
		}
		return closeOnReturnView{View: v}, nil
	}
}

// NotifyDropKills informs proc's table_job_lease tracker of single-partition
// DML jobs killed by a committed catalog drop sync so surviving partner tables
// of INSERT ... SELECT jobs release their 0x29 leases when idle.
func NotifyDropKills(ctx context.Context, proc *Processor, killed []KilledJob, dropped []ids.ObjectID) error {
	if proc == nil || proc.leases == nil || len(killed) == 0 {
		return nil
	}
	droppedSet := make(map[ids.ObjectID]bool, len(dropped))
	for _, id := range dropped {
		if id != 0 {
			droppedSet[id] = true
		}
	}
	var errs []error
	for _, kj := range killed {
		errs = append(errs, proc.leases.ReleaseJob(ctx, kj.JobID, kj.TableIDs, droppedSet))
	}
	return errors.Join(errs...)
}

// NoteDropKillsLeft removes each killed job from proc's local table lease
// tracker without issuing Meta I/O and wakes background settlement when no
// foreground peer is active. It is a no-op when proc or its tracker is nil.
func NoteDropKillsLeft(proc *Processor, killed []KilledJob) {
	if proc == nil || proc.leases == nil || len(killed) == 0 {
		return
	}
	for _, kj := range killed {
		proc.leases.NoteJobLeft(kj.JobID, kj.TableIDs)
	}
}

// EmitDropKillEvents emits the committed job events for single-partition DML
// jobs killed by a catalog drop sync. It is a no-op when proc or its logger is
// nil.
func EmitDropKillEvents(ctx context.Context, proc *Processor, killed []KilledJob) {
	if proc == nil || proc.logger == nil || len(killed) == 0 {
		return
	}
	eventCtx := context.WithoutCancel(ctx)
	for _, kj := range killed {
		switch e := kj.Event.(type) {
		case jobfmt.NoJobEvent, nil:
		case jobfmt.EventStateChanged:
			emitJobStateChanged(eventCtx, proc.logger, e.ID, e.Kind, e.State)
		case jobfmt.EventFailed:
			emitJobFailed(eventCtx, proc.logger, e.ID, e.Kind)
		}
	}
}

type metaLeaseClient struct {
	router ShardRouter
}

func (m metaLeaseClient) metaCoordinator() (*JobCoordinator, error) {
	if m.router == nil || m.router.Meta() == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
	}
	metaProc, ok := m.router.Meta().Processor()
	if !ok {
		return nil, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
	}
	return NewJobCoordinator(metaProc), nil
}

func (m metaLeaseClient) Acquire(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error) {
	coord, err := m.metaCoordinator()
	if err != nil {
		return 0, err
	}
	return coord.AcquireTableJobLease(ctx, tableID, shardID)
}

func (m metaLeaseClient) Release(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, expectedEpoch ids.LeaseEpoch) error {
	coord, err := m.metaCoordinator()
	if err != nil {
		return err
	}
	return coord.ReleaseTableJobLease(ctx, tableID, shardID, expectedEpoch)
}

func (m metaLeaseClient) ReadBound(ctx context.Context) (ids.LeaseEpoch, error) {
	coord, err := m.metaCoordinator()
	if err != nil {
		return 0, err
	}
	lsn, err := coord.meta.readLSN(ctx)
	if err != nil {
		return 0, err
	}
	return ids.LeaseEpoch(lsn), nil
}

func (m metaLeaseClient) Sync(ctx context.Context, shardID ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode joblease.SyncMode) error {
	coord, err := m.metaCoordinator()
	if err != nil {
		return err
	}
	_, err = coord.SyncShardTableJobLeases(ctx, shardID, bound, active, protected, mode)
	return err
}

// AcquireTableJobLease acquires or refreshes table_job_lease (0x29) for
// (tableID, shardID) on Meta. It rejects missing tables with OBJECT_NOT_FOUND
// and tables carrying a DMLReservation with JOB_IN_PROGRESS; PendingDDL is not
// checked. It always writes a new LeaseEpoch equal to CommitPos.LSN even when
// a lease key already exists so an out-of-order release for an older epoch is
// a no-op.
func (c *JobCoordinator) AcquireTableJobLease(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error) {
	if tableID == 0 {
		return 0, errors.New("acquire table job lease: table ID is zero")
	}
	if shardID == "" {
		return 0, errors.New("acquire table job lease: shard ID is empty")
	}
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		ep, err := c.acquireTableJobLeaseOnce(ctx, tableID, shardID, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return ep, err
	}
}

func (c *JobCoordinator) acquireTableJobLeaseOnce(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, seen logentry.LSN) (ep ids.LeaseEpoch, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()

	d, found, err := readJobDescriptor(shardmap.MetaID, catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }), tableID)
	if err != nil {
		return 0, err
	}
	tbl, isTbl := d.(*catalog.Table)
	if !found || !isTbl {
		return 0, dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %d does not exist", uint64(tableID)),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldUint(reasons.MetadataObjectName, uint64(tableID)))
	}
	if res, hasRes := tbl.DMLReservation.Get(); hasRes {
		jid := dberr.IdentOf(res.JobID)
		return 0, dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by active DML job %s; wait for the job to finish or kill it before starting another", uint64(tableID), jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}

	leaseKey := keyspace.TableJobLeaseKey(tableID, shardID)
	placeholder, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(1))
	if err != nil {
		return 0, dberr.Internal(err)
	}
	if err := tx.Put(leaseKey, placeholder); err != nil {
		return 0, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, stampLeaseSend(c.meta.adj.Commit, leaseKey), commitrequest.DiskFullRejectClient, nil, commitEffects{})
	if err != nil {
		return 0, err
	}
	return ids.LeaseEpoch(cr.ansLSN), nil
}

func stampLeaseSend(next send, leaseKey []byte) send {
	return func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		prev := req.Finalize
		req.Finalize = func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
			var more []logentry.Mutation
			if prev != nil {
				var err error
				if more, err = prev(f); err != nil {
					return nil, err
				}
			}
			val, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(f.CommitPos.LSN))
			if err != nil {
				return nil, err
			}
			return append(more, logentry.TablePut{Key: leaseKey, Value: val}), nil
		}
		return next(ctx, req)
	}
}

// ReleaseTableJobLease deletes table_job_lease (0x29) for (tableID, shardID)
// iff the stored LeaseEpoch equals expectedEpoch. Missing keys and mismatched
// epochs are no-ops.
func (c *JobCoordinator) ReleaseTableJobLease(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, expectedEpoch ids.LeaseEpoch) error {
	if tableID == 0 {
		return errors.New("release table job lease: table ID is zero")
	}
	if shardID == "" {
		return errors.New("release table job lease: shard ID is empty")
	}
	if expectedEpoch == 0 {
		return errors.New("release table job lease: expected epoch is zero")
	}
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		err := c.releaseTableJobLeaseOnce(ctx, tableID, shardID, expectedEpoch, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return err
	}
}

func (c *JobCoordinator) releaseTableJobLeaseOnce(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, expectedEpoch ids.LeaseEpoch, seen logentry.LSN) (retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()
	leaseKey := keyspace.TableJobLeaseKey(tableID, shardID)
	raw, found, err := tx.Get(nil, leaseKey)
	if err != nil || !found {
		return err
	}
	curEpoch, err := keyspace.DecodeTableJobLeaseEpoch(raw)
	if err != nil {
		return err
	}
	if curEpoch != expectedEpoch {
		return nil
	}
	if err := tx.Delete(leaseKey); err != nil {
		return err
	}
	txOpen = false
	_, err = c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
	return err
}

// SyncShardTableJobLeases reconciles Meta's table_job_lease (0x29) keys for
// shardID against active (live 0x2a tableID -> epoch) and protected (in-flight
// registrations without an epoch yet). Existing leases for live tables whose
// stored epoch is > bound are left untouched so a lease acquired after the
// shard captured its snapshot bound is never deleted or downgraded; missing
// active entries with epoch > bound are likewise not inserted. Under
// joblease.SyncBackground, ControlState is read through tx.Get and
// joblease.ErrBackgroundPaused is returned without committing when
// BackgroundPaused holds.
func (c *JobCoordinator) SyncShardTableJobLeases(ctx context.Context, shardID ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode joblease.SyncMode) (deleted int, err error) {
	if shardID == "" {
		return 0, errors.New("sync shard table job leases: shard ID is empty")
	}
	for tableID, ep := range active {
		if tableID == 0 {
			return 0, errors.New("sync shard table job leases: active table ID is zero")
		}
		if ep == 0 {
			return 0, fmt.Errorf("sync shard table job leases: table %d has zero lease epoch", tableID)
		}
	}
	protectedSet := make(map[ids.ObjectID]bool, len(protected))
	for _, id := range protected {
		if id != 0 {
			protectedSet[id] = true
		}
	}
	ctx = inflight.WithoutHandle(ctx)
	var seen logentry.LSN
	for {
		n, serr := c.syncShardTableJobLeasesOnce(ctx, shardID, bound, active, protectedSet, mode, seen)
		if cf, ok := errors.AsType[conflictError](serr); ok {
			if cerr := ctx.Err(); cerr != nil {
				return 0, cerr
			}
			seen = max(seen, cf.last)
			continue
		}
		return n, serr
	}
}

func (c *JobCoordinator) syncShardTableJobLeasesOnce(ctx context.Context, shardID ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected map[ids.ObjectID]bool, mode joblease.SyncMode, seen logentry.LSN) (deleted int, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return 0, err
	}
	tx := c.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	txOpen := true
	defer func() {
		if txOpen {
			retErr = errors.Join(retErr, tx.Close())
		}
	}()

	if mode == joblease.SyncBackground {
		ctrl, cerr := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
		if cerr != nil {
			return 0, cerr
		}
		if ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
			return 0, joblease.ErrBackgroundPaused
		}
	}

	type existingLease struct {
		tableID ids.ObjectID
		key     []byte
		epoch   ids.LeaseEpoch
	}
	var existing []existingLease
	if err := tx.Scan(nil, keys.TableJobLease.Tag(), keys.TableJobLease.End(), func(key, value []byte) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		tableID, sid, derr := keyspace.DecodeTableJobLeaseKey(key)
		if derr != nil {
			return unreadableTableJobLeaseKey(shardID, derr)
		}
		if sid != shardID {
			return nil
		}
		ep, derr := keyspace.DecodeTableJobLeaseEpoch(value)
		if derr != nil {
			return unreadableTableJobLease(shardID, tableID, derr)
		}
		existing = append(existing, existingLease{
			tableID: tableID,
			key:     bytes.Clone(key),
			epoch:   ep,
		})
		return nil
	}); err != nil {
		return 0, err
	}

	cat := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	handled := make(map[ids.ObjectID]bool, len(existing))
	changed := false

	for _, ex := range existing {
		handled[ex.tableID] = true
		d, found, derr := readJobDescriptor(shardmap.MetaID, cat, ex.tableID)
		if derr != nil {
			return 0, derr
		}
		_, isTbl := d.(*catalog.Table)
		if !found || !isTbl {
			if err := tx.Delete(ex.key); err != nil {
				return 0, err
			}
			deleted++
			changed = true
			continue
		}
		if ex.epoch > bound {
			continue
		}
		if wantEp, isActive := active[ex.tableID]; isActive {
			if ex.epoch != wantEp {
				encoded, eerr := keyspace.EncodeTableJobLeaseEpoch(wantEp)
				if eerr != nil {
					return 0, dberr.Internal(eerr)
				}
				if err := tx.Put(ex.key, encoded); err != nil {
					return 0, err
				}
				changed = true
			}
			continue
		}
		if protected[ex.tableID] {
			continue
		}
		if err := tx.Delete(ex.key); err != nil {
			return 0, err
		}
		deleted++
		changed = true
	}

	for _, tableID := range slices.Sorted(maps.Keys(active)) {
		if handled[tableID] {
			continue
		}
		if active[tableID] > bound {
			continue
		}
		d, found, derr := readJobDescriptor(shardmap.MetaID, cat, tableID)
		if derr != nil {
			return 0, derr
		}
		_, isTbl := d.(*catalog.Table)
		if !found || !isTbl {
			continue
		}
		encoded, eerr := keyspace.EncodeTableJobLeaseEpoch(active[tableID])
		if eerr != nil {
			return 0, dberr.Internal(eerr)
		}
		if err := tx.Put(keyspace.TableJobLeaseKey(tableID, shardID), encoded); err != nil {
			return 0, err
		}
		changed = true
	}

	if !changed {
		return 0, nil
	}
	txOpen = false
	if _, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		return 0, err
	}
	return deleted, nil
}

// mapLeaseErr translates lease sentinels per leaf across errors.Join trees
// and single-unwrap chains without collapsing sibling fatal or unreadable
// branches. Direct node checks are used instead of errors.Is/errors.AsType
// because matching at a join root would drop sibling errors.
func mapLeaseErr(shardID ids.ShardID, err error) error {
	_, out, _ := mapLeaseErrForShard(shardID, err, false)
	return out
}

func unreadableActiveDML(shardID ids.ShardID, ce *joblease.CorruptRecordError) error {
	if jid, hasJob := ce.JobID.Get(); hasJob {
		return unreadableJobRecord(shardID, keys.ActiveDmlJob, opt.Some(jid), ce.Err)
	}
	return unreadableKey(shardID, keys.ActiveDmlJob, ce.Err)
}

func hasDirectDefectOrFatalMark(parent, child error) bool {
	return (errors.Is(parent, diskerr.ErrDefect) && !errors.Is(child, diskerr.ErrDefect)) ||
		(errors.Is(parent, diskerr.ErrWriteFailed) && !errors.Is(child, diskerr.ErrWriteFailed)) ||
		(errors.Is(parent, diskerr.ErrDataCorrupted) && !errors.Is(child, diskerr.ErrDataCorrupted)) ||
		(errors.Is(parent, vfs.ErrStalled) && !errors.Is(child, vfs.ErrStalled))
}

func mapLeaseErrForShard(shardID ids.ShardID, err error, stripPaused bool) (paused bool, out error, changed bool) {
	if err == nil {
		return false, nil, false
	}
	var children []error
	hasChildren := dberr.VisitChildren(err, func(c error) {
		children = append(children, c)
	})
	if hasChildren {
		if len(children) == 1 && hasDirectDefectOrFatalMark(err, children[0]) {
			// Keep typed defect or fatal parent wrappers intact rather than
			// rewriting or dropping their inner sentinel.
			return false, err, false
		}
		var kept []error
		anyChanged := false
		for _, c := range children {
			cp, mc, cc := mapLeaseErrForShard(shardID, c, stripPaused)
			if cp {
				paused = true
			}
			if cc {
				anyChanged = true
			}
			if mc != nil {
				kept = append(kept, mc)
			}
		}
		if !anyChanged {
			if ce, ok := errors.AsType[*joblease.CorruptRecordError](err); ok && len(children) == 1 {
				return false, unreadableActiveDML(shardID, ce), true
			}
			return paused, err, false
		}
		if len(kept) == 0 {
			return paused, nil, true
		}
		if len(children) == 1 {
			return paused, kept[0], true
		}
		return paused, errors.Join(kept...), true
	}
	if stripPaused && errors.Is(err, joblease.ErrBackgroundPaused) {
		return true, nil, true
	}
	if ce, ok := errors.AsType[*joblease.CorruptRecordError](err); ok {
		return false, unreadableActiveDML(shardID, ce), true
	}
	if errors.Is(err, joblease.ErrTrackerReset) {
		return false, dberr.New(reasons.LeaderUnavailable, "the shard leader term changed during table job lease coordination; send the request to the leader"), true
	}
	return false, err, false
}

// ReconcileShardTableJobLeases rebuilds shardID's in-memory lease tracker
// from its locally applied 0x2a records (running the read barrier inside
// Tracker.Reconcile after touch recording begins) and reconciles Meta's 0x29
// entries for shardID bounded by Meta's pre-snapshot LSN.
func (c *JobCoordinator) ReconcileShardTableJobLeases(ctx context.Context, shardID ids.ShardID) (joblease.ReconcileResult, error) {
	p, ok := c.processorFor(shardID)
	if !ok || shardID == shardmap.MetaID {
		return joblease.ReconcileResult{}, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	if p.leases == nil {
		return joblease.ReconcileResult{SmallestJobID: nil, Active: nil, Protected: nil}, nil
	}
	res, err := p.leases.Reconcile(ctx)
	return res, mapLeaseErr(shardID, err)
}

// SettleShardTableJobLeases runs one cooperative, 2-second bounded background
// lease settlement pass for shardID. It translates lease sentinels per branch
// without dropping fatal or unreadable branches, reports paused=true when Meta
// ControlState.BackgroundPaused skipped the sync, and returns stillOwed=true
// when another settlement pass is required.
func (c *JobCoordinator) SettleShardTableJobLeases(ctx context.Context, shardID ids.ShardID) (stillOwed, paused bool, err error) {
	p, ok := c.processorFor(shardID)
	if !ok || shardID == shardmap.MetaID {
		return false, false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	if p.leases == nil {
		return false, false, nil
	}
	settleCtx, cancel := context.WithTimeout(ctx, purgeLeaseSyncTimeout)
	defer cancel()
	stillOwed, err = p.leases.Settle(settleCtx)
	if err == nil {
		return stillOwed, false, nil
	}
	paused, mapped, _ := mapLeaseErrForShard(shardID, err, true)
	return stillOwed, paused, mapped
}

type closeOnReturnView struct {
	View
}

func (v closeOnReturnView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	err := v.View.Scan(lower, upper, fn)
	return errors.Join(err, v.Close())
}

// CrossTenantDMLSlotError reports that a cross-tenant DML registration found
// one or more table_job_lease (0x29) keys on TableID inside its transaction.
// Callers reconcile each holding shard once and retry the registration
// transaction, or return WithJobIDs when a live job remains.
//
//exhaustruct:enforce
type CrossTenantDMLSlotError struct {
	TableID    ids.ObjectID
	Shards     []ids.ShardID
	HolderJobs []ids.JobID
}

func (e *CrossTenantDMLSlotError) Error() string { return e.Unwrap().Error() }

// Unwrap returns the JOB_IN_PROGRESS error corresponding to e.
func (e *CrossTenantDMLSlotError) Unwrap() error { return e.WithJobIDs(nil) }

// WithJobIDs returns a JOB_IN_PROGRESS error naming the smallest job ID across
// e.HolderJobs and extra.
func (e *CrossTenantDMLSlotError) WithJobIDs(extra []ids.JobID) error {
	if minJob, ok := ids.MinJobID(e.HolderJobs, extra); ok {
		jid := dberr.IdentOf(minJob)
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by active DML job %s; wait for the job to finish or kill it before starting a cross-tenant DML job", uint64(e.TableID), jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}
	return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by an active DML job; wait for the job to finish or kill it before starting a cross-tenant DML job", uint64(e.TableID)))
}

// CheckCrossTenantDMLSlot checks inside tx that tableID has no DMLReservation
// and no table_job_lease (0x29) keys. Scanning TableJobLeaseGroupSpan records
// [0x29(tableID), ...) in tx's read set so a concurrent AcquireTableJobLease
// conflicts deterministically at commit time. When 0x29 keys exist it returns
// *CrossTenantDMLSlotError so the caller reconciles each holding shard once
// and retries.
func CheckCrossTenantDMLSlot(tx *txn.Tx, tableID ids.ObjectID) error {
	var holders []ids.JobID
	d, found, err := readJobDescriptor(shardmap.MetaID, catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }), tableID)
	if err != nil {
		return err
	}
	if tbl, isTbl := d.(*catalog.Table); found && isTbl {
		if res, hasRes := tbl.DMLReservation.Get(); hasRes {
			holders = append(holders, res.JobID)
		}
	}
	var shards []ids.ShardID
	sp := keyspace.TableJobLeaseGroupSpan(tableID)
	if err := tx.Scan(nil, sp.Start, sp.End, func(key, _ []byte) error {
		_, sid, derr := keyspace.DecodeTableJobLeaseKey(key)
		if derr != nil {
			return derr
		}
		shards = append(shards, sid)
		return nil
	}); err != nil {
		return err
	}
	if len(shards) > 0 {
		slices.Sort(shards)
		shards = slices.Compact(shards)
		return &CrossTenantDMLSlotError{
			TableID:    tableID,
			Shards:     shards,
			HolderJobs: holders,
		}
	}
	if minJob, ok := ids.MinJobID(holders); ok {
		jid := dberr.IdentOf(minJob)
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by active DML job %s; wait for the job to finish or kill it before starting a cross-tenant DML job", uint64(tableID), jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}
	return nil
}

// reconcileLeaseShards reconciles each shard in shards at most once per
// (tableID, shardID), returning retry=true when reconciliation ran and left no
// live holder in holderJobs or on any reconciled shard.
func (c *JobCoordinator) reconcileLeaseShards(ctx context.Context, tableID ids.ObjectID, shards []ids.ShardID, holderJobs []ids.JobID, reconciled map[leaseTableShard]bool) (retry bool, shardJobs []ids.JobID, err error) {
	didAny := false
	if c.meta.sharedRefs.IsMultiShard() {
		for _, sid := range shards {
			key := leaseTableShard{tableID: tableID, shardID: sid}
			if reconciled[key] {
				continue
			}
			reconciled[key] = true
			didAny = true
			res, rerr := c.ReconcileShardTableJobLeases(ctx, sid)
			if rerr != nil {
				return false, nil, rerr
			}
			if jid, found := res.SmallestJobID[tableID]; found {
				shardJobs = append(shardJobs, jid)
			}
		}
	}
	if didAny && len(holderJobs) == 0 && len(shardJobs) == 0 {
		return true, nil, nil
	}
	return false, shardJobs, nil
}

func finishDropCascade(ctx context.Context, p *Processor, b *batchRun, commitLSN logentry.LSN) error {
	if err := finishKilledJobs(ctx, p, b.killedJobs, commitLSN); err != nil {
		return err
	}
	if !b.hasDDL || len(b.killedJobs) > 0 || !p.sharedRefs.IsMultiShard() || !batchHasDropCascade(b.parsed) {
		return nil
	}
	return p.router.CatchUpCatalog(ctx, commitLSN, p.allDataShards()...)
}
