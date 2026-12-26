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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// DropKillPlan carries the conflict reads, write ranges, staged deletions,
// CommitTime finalizer, and killed-job metadata returned by
// PlanDropTableKills.
//
//exhaustruct:enforce
type DropKillPlan struct {
	Reads     []commitrequest.Range
	Writes    []commitrequest.Range
	Mutations []logentry.Mutation
	Finalize  func(fin commitrequest.Finalized) ([]logentry.Mutation, error)
	Killed    []joblease.KilledJob
}

// PlanDropTableKills inspects v for unfinished single-partition DML jobs
// (0x2a) referencing any table in dropped and builds the Data-Shard drop-sync
// kill plan.
func PlanDropTableKills(v joblease.View, isGlobal bool, dropped []ids.ObjectID) (DropKillPlan, error) {
	p, err := joblease.PlanDropTableKills(v, isGlobal, dropped)
	if err != nil {
		return DropKillPlan{}, err
	}
	return DropKillPlan{
		Reads:     p.Reads,
		Writes:    p.Writes,
		Mutations: p.Mutations,
		Finalize:  p.Finalize,
		Killed:    p.Killed,
	}, nil
}

// NotifyDropKills informs proc's table_job_lease tracker of single-partition
// DML jobs killed by a committed catalog drop sync so surviving partner tables
// of INSERT ... SELECT jobs release their 0x29 leases when idle.
func NotifyDropKills(ctx context.Context, proc *Processor, killed []joblease.KilledJob, dropped []ids.ObjectID) error {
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

func (m metaLeaseClient) Sync(ctx context.Context, shardID ids.ShardID, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID) error {
	coord, err := m.metaCoordinator()
	if err != nil {
		return err
	}
	_, err = coord.SyncShardTableJobLeases(ctx, shardID, active, protected)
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

	d, found, err := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }).Descriptor(tableID)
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
	cr, err := c.meta.commitCatalog(ctx, tx, stampLeaseSend(c.meta.adj.Commit, leaseKey), commitrequest.DiskFullRejectClient, nil)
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
	_, err = c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
	return err
}

// SyncShardTableJobLeases reconciles Meta's table_job_lease (0x29) keys for
// shardID against active (live 0x2a tableID -> epoch) and protected (in-flight
// registrations without an epoch yet). Orphans not in active or protected are
// deleted, mismatched epochs are replaced, and missing entries for existing
// tables are inserted.
func (c *JobCoordinator) SyncShardTableJobLeases(ctx context.Context, shardID ids.ShardID, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID) (deleted int, err error) {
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
		n, serr := c.syncShardTableJobLeasesOnce(ctx, shardID, active, protectedSet, seen)
		if cf, ok := errors.AsType[conflictError](serr); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return n, serr
	}
}

func (c *JobCoordinator) syncShardTableJobLeasesOnce(ctx context.Context, shardID ids.ShardID, active map[ids.ObjectID]ids.LeaseEpoch, protected map[ids.ObjectID]bool, seen logentry.LSN) (deleted int, retErr error) {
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

	type existingLease struct {
		tableID ids.ObjectID
		key     []byte
		epoch   ids.LeaseEpoch
	}
	var existing []existingLease
	if err := tx.Scan(nil, keys.TableJobLease.Tag(), keys.TableJobLease.End(), func(key, value []byte) error {
		tableID, sid, derr := keyspace.DecodeTableJobLeaseKey(key)
		if derr != nil {
			return derr
		}
		if sid != shardID {
			return nil
		}
		ep, derr := keyspace.DecodeTableJobLeaseEpoch(value)
		if derr != nil {
			return derr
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
		d, found, derr := cat.Descriptor(ex.tableID)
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
		d, found, derr := cat.Descriptor(tableID)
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
	if _, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil); err != nil {
		return 0, err
	}
	return deleted, nil
}

// ReconcileShardTableJobLeases rebuilds shardID's in-memory lease tracker
// from its locally applied 0x2a records (after confirming leadership and apply
// state) and reconciles Meta's 0x29 entries for shardID.
func (c *JobCoordinator) ReconcileShardTableJobLeases(ctx context.Context, shardID ids.ShardID) (joblease.ReconcileResult, error) {
	p, ok := c.processorFor(shardID)
	if !ok || shardID == shardmap.MetaID {
		return joblease.ReconcileResult{}, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	if p.leases == nil {
		return joblease.ReconcileResult{SmallestJobID: nil, Active: nil, Protected: nil}, nil
	}
	lsn, err := p.readLSN(ctx)
	if err != nil {
		return joblease.ReconcileResult{}, err
	}
	if err := p.waitApplied(ctx, lsn); err != nil {
		return joblease.ReconcileResult{}, err
	}
	return p.leases.Reconcile(ctx, func() (joblease.View, error) {
		v, verr := p.storage.View()
		if verr != nil {
			return nil, snapshots.StateStopped()
		}
		return closeOnReturnView{View: v}, nil
	})
}

type closeOnReturnView struct {
	View
}

func (v closeOnReturnView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	err := v.View.Scan(lower, upper, fn)
	return errors.Join(err, v.Close())
}

// CheckCrossTenantDMLSlot rejects tableID with JOB_IN_PROGRESS when a
// DMLReservation or any live 0x29 table_job_lease holds it. Before reporting
// JOB_IN_PROGRESS for a 0x29 key, it reconciles each holding shard once and
// reports the smallest holding job ID across all live holders.
func (c *JobCoordinator) CheckCrossTenantDMLSlot(ctx context.Context, tableID ids.ObjectID) error {
	holders, shards, err := c.readTableLeaseHolders(ctx, tableID)
	if err != nil {
		return err
	}
	if len(shards) == 0 && len(holders) == 0 {
		return nil
	}
	if len(shards) > 0 {
		var shardJobs []ids.JobID
		for _, sid := range shards {
			res, rerr := c.ReconcileShardTableJobLeases(ctx, sid)
			if rerr != nil {
				return rerr
			}
			if jid, found := res.SmallestJobID[tableID]; found {
				shardJobs = append(shardJobs, jid)
			}
		}
		holders, shards, err = c.readTableLeaseHolders(ctx, tableID)
		if err != nil {
			return err
		}
		if len(shards) == 0 && len(holders) == 0 {
			return nil
		}
		holders = append(holders, shardJobs...)
	}
	if minJob, ok := joblease.MinJobID(holders).Get(); ok {
		jid := dberr.IdentOf(minJob)
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by active DML job %s; wait for the job to finish or kill it before starting a cross-tenant DML job", uint64(tableID), jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}
	return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %d is held by an active DML job; wait for the job to finish or kill it before starting a cross-tenant DML job", uint64(tableID)))
}

func (c *JobCoordinator) readTableLeaseHolders(ctx context.Context, tableID ids.ObjectID) (holders []ids.JobID, shards []ids.ShardID, retErr error) {
	lsn, err := c.meta.readLSN(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := c.meta.waitApplied(ctx, lsn); err != nil {
		return nil, nil, err
	}
	v, err := c.meta.storage.View()
	if err != nil {
		return nil, nil, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	d, found, err := catalog.Get(v.Get).Descriptor(tableID)
	if err != nil {
		return nil, nil, err
	}
	if tbl, isTbl := d.(*catalog.Table); found && isTbl {
		if res, hasRes := tbl.DMLReservation.Get(); hasRes {
			holders = append(holders, res.JobID)
		}
	}
	sp := keyspace.TableJobLeaseGroupSpan(tableID)
	if err := v.Scan(sp.Start, sp.End, func(key, _ []byte) error {
		_, sid, derr := keyspace.DecodeTableJobLeaseKey(key)
		if derr != nil {
			return derr
		}
		shards = append(shards, sid)
		return nil
	}); err != nil {
		return nil, nil, err
	}
	slices.Sort(shards)
	shards = slices.Compact(shards)
	return holders, shards, nil
}

func finishDropCascade(ctx context.Context, p *Processor, b *batchRun, commitLSN logentry.LSN) error {
	if err := finishKilledJobs(ctx, p, b.killedJobs, commitLSN); err != nil {
		return err
	}
	if !b.hasDDL || len(b.killedJobs) > 0 || !p.sharedRefs.IsMultiShard() || !batchHasDropCascade(b.parsed) {
		return nil
	}
	shards := p.router.DataShards()
	if len(shards) == 0 {
		return nil
	}
	shardIDs := make([]ids.ShardID, len(shards))
	for i, sh := range shards {
		shardIDs[i] = sh.ID()
	}
	return p.router.CatchUpCatalog(ctx, commitLSN, shardIDs...)
}
