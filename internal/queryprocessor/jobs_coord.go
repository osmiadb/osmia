package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// PendingDDLTarget is the sealed set of Data Shard backfill targets.
type PendingDDLTarget interface {
	pendingDDLTarget()
}

// BackfillIndexTarget backfills a single-column bitmap index (ADD INDEX or
// REBUILD INDEX shadow).
type BackfillIndexTarget struct {
	IndexID ids.IndexID
}

// BackfillUniqueTarget backfills a UNIQUE constraint (ADD CONSTRAINT UNIQUE or
// REBUILD CONSTRAINT shadow).
type BackfillUniqueTarget struct {
	ConstraintID ids.ConstraintID
}

func (BackfillIndexTarget) pendingDDLTarget()  {}
func (BackfillUniqueTarget) pendingDDLTarget() {}

// PendingDDLTask describes one runnable StageWriteOnly DDL backfill job owned
// by a specific Data Shard.
type PendingDDLTask struct {
	TableID      ids.ObjectID
	TenantTypeID ids.TenantTypeID
	JobID        ids.JobID
	Target       PendingDDLTarget
	Expected     catalog.PendingDDLHeader
}

// StageTransitionResult describes the outcome of a Meta DDL stage transition,
// finalization, or abort.
type StageTransitionResult struct {
	CatalogVersion logentry.LSN
	Paused         bool
	Done           bool
	NotFound       bool
	BackgroundOff  bool
}

// JobCoordinator exposes background job coordination operations over the Meta
// Shard and its Data Shards without adding methods to *Processor.
type JobCoordinator struct {
	meta *Processor
}

// NewJobCoordinator constructs a JobCoordinator rooted at the Meta Shard
// processor meta.
func NewJobCoordinator(meta *Processor) *JobCoordinator {
	return &JobCoordinator{meta: meta}
}

func (c *JobCoordinator) processorFor(shardID ids.ShardID) (*Processor, bool) {
	if shardID == shardmap.MetaID {
		return c.meta, true
	}
	if shardID == shardmap.GlobalID {
		if !c.meta.sharedRefs.IsMultiShard() {
			return c.meta, true
		}
		if g := c.meta.router.Global(); g != nil {
			return g.Processor()
		}
		return nil, false
	}
	for _, sh := range c.meta.router.DataShards() {
		if sh.ID() == shardID {
			return sh.Processor()
		}
	}
	return nil, false
}

// ForegroundCount returns the active foreground slot count on shardID.
func (c *JobCoordinator) ForegroundCount(shardID ids.ShardID) int {
	p, ok := c.processorFor(shardID)
	if !ok {
		return 0
	}
	return p.slots.Counted()
}

// IsDiskFull reports whether disk space is currently below the write-stop
// threshold.
func (c *JobCoordinator) IsDiskFull() bool {
	return diskfull.IsFull(c.meta.diskFull)
}

// IsBackgroundPaused reports whether ControlState.BackgroundPaused is set on
// the Meta Shard's locally applied state without opening a foreground snapshot.
func (c *JobCoordinator) IsBackgroundPaused(_ context.Context) (paused bool, retErr error) {
	v, err := c.meta.storage.View()
	if err != nil {
		return false, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	state, err := catalog.Get(v.Get).ControlState()
	return state.BackgroundPaused, err
}

// MetaDDLJob bundles a Meta DDL job record (0x06) with the current table
// ownership and PendingDDL header observed in the same snapshot.
type MetaDDLJob struct {
	Record             jobfmt.JobRecord
	Spec               jobfmt.DDLJobSpec
	MetaCatalogVersion logentry.LSN
	TenantTypeID       ids.TenantTypeID
	// HasTenant is absent when the snapshot has no descriptor of the table,
	// so the owning shards of the table are unknown.
	HasTenant opt.Val[bool]
	Header    opt.Val[catalog.PendingDDLHeader]
}

// ListActiveMetaDDLJobs returns the non-terminal DDL job records (0x06) on the
// Meta Shard paired with their target table's current PendingDDL header,
// reading locally applied state without opening a foreground snapshot. It does
// not fully decode finished records.
func (c *JobCoordinator) ListActiveMetaDDLJobs(_ context.Context) (out []MetaDDLJob, retErr error) {
	v, err := c.meta.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	catVer := v.CatalogVersion()
	cv := c.meta.catalogs.Take(catVer)
	defer c.meta.catalogs.Release(cv)
	cat := cv.Reader(v.Get)
	err = v.Scan(keys.Job.Tag(), keys.Job.End(), func(_, value []byte) error {
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return derr
		}
		if sum.State.IsTerminal(sum.Kind) {
			return nil
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		spec, isDDL := rec.Spec.(jobfmt.DDLJobSpec)
		if !isDDL {
			return nil
		}
		entry, derr := metaDDLJobOf(cat, catVer, rec, spec)
		if derr != nil {
			return derr
		}
		out = append(out, entry)
		return nil
	})
	return out, err
}

// metaDDLJobOf pairs rec with the table ownership and PendingDDL header that
// cat holds at catalog version catVer.
func metaDDLJobOf(cat catalog.Reader, catVer logentry.LSN, rec jobfmt.JobRecord, spec jobfmt.DDLJobSpec) (MetaDDLJob, error) {
	entry := MetaDDLJob{Record: rec, Spec: spec, MetaCatalogVersion: catVer}
	d, found, err := cat.Descriptor(spec.TableID)
	if err != nil || !found {
		return entry, err
	}
	if tbl, isTbl := d.(*catalog.Table); isTbl {
		entry.TenantTypeID = tbl.TenantTypeID()
		entry.HasTenant = opt.Some(tbl.HasTenant())
		if hdr, ok := findPendingHeader(tbl, rec.ID); ok {
			entry.Header = opt.Some(hdr)
		}
	}
	return entry, nil
}

func (c *JobCoordinator) activeDDLJobSpec(jobID ids.JobID) (spec opt.Val[jobfmt.DDLJobSpec], retErr error) {
	v, err := c.meta.storage.View()
	if err != nil {
		return opt.None[jobfmt.DDLJobSpec](), snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	raw, found, err := v.Get(keyspace.JobKey(jobID))
	if err != nil || !found {
		return opt.None[jobfmt.DDLJobSpec](), err
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		return opt.None[jobfmt.DDLJobSpec](), err
	}
	ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec)
	if !isDDL || rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused {
		return opt.None[jobfmt.DDLJobSpec](), nil
	}
	return opt.Some(ddlSpec), nil
}

// ListShardPendingDDL returns runnable StageWriteOnly index and UNIQUE
// backfill tasks whose table data lives on shardID, sorted by
// (TableID, JobID), reading locally applied state without opening a foreground
// snapshot.
func (c *JobCoordinator) ListShardPendingDDL(_ context.Context, shardID ids.ShardID) (out []PendingDDLTask, retErr error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	v, err := p.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	tables, err := catalog.ListObjects[*catalog.Table](v.Scan, v.Get)
	if err != nil {
		return nil, errors.Join(err, v.Close())
	}
	isGlobal := shardID == shardmap.GlobalID
	type matchedTarget struct {
		target PendingDDLTarget
		ok     bool
	}
	for _, named := range tables {
		tbl := named.Def
		if tbl.HasTenant() == isGlobal {
			continue
		}
		for _, pending := range tbl.PendingDDL {
			if pending == nil {
				continue
			}
			hdr := pending.DDLHeader()
			if hdr.Paused || hdr.Stage != catalog.StageWriteOnly {
				continue
			}
			mt := catalog.MatchPendingDDL(pending, catalog.PendingDDLCases[matchedTarget]{
				AddIndex: func(op catalog.PendingAddIndex) matchedTarget {
					return matchedTarget{target: BackfillIndexTarget{IndexID: op.IndexID}, ok: true}
				},
				AddUnique: func(op catalog.PendingAddUnique) matchedTarget {
					return matchedTarget{target: BackfillUniqueTarget{ConstraintID: op.ConstraintID}, ok: true}
				},
				RebuildKey: func(op catalog.PendingRebuildKey) matchedTarget {
					if op.Target == nil {
						return matchedTarget{}
					}
					return catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[matchedTarget]{
						Index: func(rt catalog.RebuildIndexTarget) matchedTarget {
							return matchedTarget{target: BackfillIndexTarget{IndexID: rt.IndexID}, ok: true}
						},
						Unique: func(rt catalog.RebuildUniqueTarget) matchedTarget {
							return matchedTarget{target: BackfillUniqueTarget{ConstraintID: rt.ConstraintID}, ok: true}
						},
					})
				},
				AddCheck:            func(catalog.PendingAddCheck) matchedTarget { return matchedTarget{} },
				AddLink:             func(catalog.PendingAddLink) matchedTarget { return matchedTarget{} },
				SetNotNull:          func(catalog.PendingSetNotNull) matchedTarget { return matchedTarget{} },
				SetColumnTenantType: func(catalog.PendingSetColumnTenantType) matchedTarget { return matchedTarget{} },
				BackfillColumn:      func(catalog.PendingBackfillColumn) matchedTarget { return matchedTarget{} },
			})
			if !mt.ok {
				continue
			}
			raw, found, gerr := v.Get(keyspace.JobProgressKey(tbl.TenantTypeID(), 0, hdr.JobID))
			if gerr != nil {
				return nil, errors.Join(gerr, v.Close())
			}
			if found {
				prog, derr := jobfmt.DecodeJobProgress(raw)
				if derr != nil {
					return nil, errors.Join(derr, v.Close())
				}
				if cur, done := prog.Cursor.(jobfmt.CursorBucketDone); done && cur.ThroughBucket >= keyspace.BucketCount-1 {
					continue
				}
			}
			out = append(out, PendingDDLTask{
				TableID:      tbl.ID,
				TenantTypeID: tbl.TenantTypeID(),
				JobID:        hdr.JobID,
				Target:       mt.target,
				Expected:     hdr,
			})
		}
	}
	if cerr := v.Close(); cerr != nil {
		return nil, cerr
	}
	slices.SortFunc(out, func(a, b PendingDDLTask) int {
		if n := cmp.Compare(a.TableID, b.TableID); n != 0 {
			return n
		}
		return a.JobID.Compare(b.JobID)
	})
	return out, nil
}

// ReadShardProgress returns the decoded 0x27 progress record for jobID on
// shardID, or found=false when none exists yet, reading locally applied state
// without opening a foreground snapshot.
func (c *JobCoordinator) ReadShardProgress(_ context.Context, shardID ids.ShardID, tenantTypeID ids.TenantTypeID, jobID ids.JobID) (jobfmt.JobProgress, bool, error) {
	var zero jobfmt.JobProgress
	p, ok := c.processorFor(shardID)
	if !ok {
		return zero, false, nil
	}
	v, err := p.storage.View()
	if err != nil {
		return zero, false, snapshots.StateStopped()
	}
	raw, found, err := v.Get(keyspace.JobProgressKey(tenantTypeID, 0, jobID))
	if cerr := v.Close(); cerr != nil {
		return zero, false, errors.Join(err, cerr)
	}
	if err != nil || !found {
		return zero, false, err
	}
	prog, err := jobfmt.DecodeJobProgress(raw)
	if err != nil {
		return zero, false, err
	}
	return prog, true, nil
}

// CheckDDLJobPrivilege verifies that owner still holds ALTER on spec's schema
// against the live Meta AuthSnapshot, checking RoleRecord.RoleID for every
// user-defined role.
func (c *JobCoordinator) CheckDDLJobPrivilege(ctx context.Context, spec jobfmt.DDLJobSpec, owner jobfmt.JobOwner) (allowed bool, retErr error) {
	s, err := c.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
	if err != nil {
		return false, err
	}
	defer func() { retErr = errors.Join(retErr, s.Close()) }()
	cache := catalog.NewNameCache(s.Scan)
	schemaName, found, err := cache.Schema(spec.NamespaceID)
	if err != nil || !found {
		return false, err
	}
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
	req := authz.RequiredPrivilege{
		Privilege: authz.PrivAlter,
		Target:    authz.SchemaTarget(schemaName),
	}
	return authSnap.HasRolesPrivilege(roles, req), nil
}

// PromoteDDLJob promotes jobID on tableID from expectedStage (StageDeleteOnly)
// to StageWriteOnly on the Meta Shard. It refuses to promote when
// BackgroundPaused is set or when the PendingDDL header is paused.
func (c *JobCoordinator) PromoteDDLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, expectedStage catalog.SchemaStage) (StageTransitionResult, error) {
	var seen logentry.LSN
	for {
		res, err := c.promoteDDLJobOnce(ctx, jobID, tableID, expectedStage, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return res, err
	}
}

func (c *JobCoordinator) promoteDDLJobOnce(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, expectedStage catalog.SchemaStage, seen logentry.LSN) (res StageTransitionResult, retErr error) {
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
	if rec.State() == jobfmt.JobStatePaused {
		return StageTransitionResult{Paused: true}, nil
	}
	descKey := catalog.DescriptorKey(tableID)
	oldDescBytes, found, err := tx.Get(nil, descKey)
	if err != nil || !found {
		return StageTransitionResult{NotFound: !found}, err
	}
	oldDesc, err := catalog.DecodeDescriptor(tableID, oldDescBytes)
	if err != nil {
		return StageTransitionResult{}, err
	}
	oldTbl, ok := oldDesc.(*catalog.Table)
	if !ok {
		return StageTransitionResult{}, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", tableID, oldDesc))
	}
	hdr, found := findPendingHeader(oldTbl, jobID)
	if !found {
		return StageTransitionResult{NotFound: true}, nil
	}
	if hdr.Paused {
		return StageTransitionResult{Paused: true}, nil
	}
	if hdr.Stage != expectedStage {
		return StageTransitionResult{CatalogVersion: s.Catalog().Version()}, nil
	}
	newTbl, err := catalog.PromoteToWriteOnly(oldTbl, jobID)
	if err != nil {
		return StageTransitionResult{}, err
	}
	newDescBytes, err := catalog.EncodeDescriptor(newTbl)
	if err != nil {
		return StageTransitionResult{}, err
	}
	tblIdent, _ := resolveTableIdent(func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}, rec.Spec.(jobfmt.DDLJobSpec).NamespaceID, tableID)
	if err := catalog.CheckDefinition(newTbl, tblIdent, newDescBytes); err != nil {
		return StageTransitionResult{}, err
	}
	beforeBytes, err := tx.CatalogBytes()
	if err != nil {
		return StageTransitionResult{}, err
	}
	if err := catalog.CheckGrowth(beforeBytes, beforeBytes+int64(len(newDescBytes)-len(oldDescBytes))); err != nil {
		return StageTransitionResult{}, err
	}
	if err := tx.Put(descKey, newDescBytes); err != nil {
		return StageTransitionResult{}, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
	if err != nil {
		return StageTransitionResult{}, err
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion}, nil
}

// FinalizeDDLJob promotes jobID on tableID from StageWriteOnly to StagePublic
// and marks the Meta job record SUCCEEDED atomically. It refuses to finalize
// when BackgroundPaused is set or when the PendingDDL header is paused.
func (c *JobCoordinator) FinalizeDDLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (StageTransitionResult, error) {
	var seen logentry.LSN
	for {
		res, err := c.finalizeDDLJobOnce(ctx, jobID, tableID, processedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return res, err
	}
}

func (c *JobCoordinator) finalizeDDLJobOnce(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64, seen logentry.LSN) (res StageTransitionResult, retErr error) {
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
	if rec.State() == jobfmt.JobStatePaused {
		return StageTransitionResult{Paused: true}, nil
	}
	descKey := catalog.DescriptorKey(tableID)
	oldDescBytes, found, err := tx.Get(nil, descKey)
	if err != nil || !found {
		return StageTransitionResult{NotFound: !found}, err
	}
	oldDesc, err := catalog.DecodeDescriptor(tableID, oldDescBytes)
	if err != nil {
		return StageTransitionResult{}, err
	}
	oldTbl, ok := oldDesc.(*catalog.Table)
	if !ok {
		return StageTransitionResult{}, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", tableID, oldDesc))
	}
	hdr, found := findPendingHeader(oldTbl, jobID)
	if !found {
		return StageTransitionResult{NotFound: true}, nil
	}
	if hdr.Paused {
		return StageTransitionResult{Paused: true}, nil
	}
	if hdr.Stage != catalog.StageWriteOnly {
		return StageTransitionResult{CatalogVersion: s.Catalog().Version()}, nil
	}
	peers, err := loadOnlineDDLPeersInTx(tx, oldTbl, jobID)
	if err != nil {
		return StageTransitionResult{}, err
	}
	newTbl, updatedPeers, err := catalog.FinalizeOnlineDDL(oldTbl, jobID, peers, opt.None[types.NominalTarget]())
	if err != nil {
		return StageTransitionResult{}, err
	}
	newDescBytes, err := catalog.EncodeDescriptor(newTbl)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if err := tx.Put(descKey, newDescBytes); err != nil {
		return StageTransitionResult{}, err
	}
	if err := putUpdatedPeersInTx(tx, updatedPeers); err != nil {
		return StageTransitionResult{}, err
	}
	spans, err := catalog.DroppedSpans(oldTbl, newTbl)
	if err != nil {
		return StageTransitionResult{}, err
	}
	for _, sp := range spans {
		if err := tx.DeleteRange(sp.Start, opt.Some(sp.End)); err != nil {
			return StageTransitionResult{}, err
		}
	}
	rec.ProcessedRows = processedRows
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
	}), commitrequest.DiskFullAllowInternal, nil, jobStateChangedEvent{id: jobID, kind: rec.Spec.Kind(), state: jobfmt.JobStateSucceeded})
	if err != nil {
		return StageTransitionResult{}, err
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion, Done: true}, nil
}

// FailDDLJob aborts jobID on tableID, emits TableDeleteRange mutations for
// catalog.DroppedSpans, and marks the Meta job record FAILED atomically.
func (c *JobCoordinator) FailDDLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, message string) (StageTransitionResult, error) {
	var seen logentry.LSN
	for {
		res, err := c.failDDLJobOnce(ctx, jobID, tableID, reason, message, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return res, err
	}
}

func (c *JobCoordinator) failDDLJobOnce(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, message string, seen logentry.LSN) (res StageTransitionResult, retErr error) {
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
	if err := abortPendingDDLInTx(tx, tableID, jobID); err != nil {
		return StageTransitionResult{}, err
	}
	var recReason reasons.Error
	if reason.Reason() != "" {
		recReason = reason
	}
	safeMsg := truncateUTF8(message, jobfmt.MaxFailureMessageBytes)
	if safeMsg == "" {
		safeMsg = "job failed"
	}
	rec.Status = jobfmt.StatusFailed{
		FinishedAt: opt.Some(ids.EpochMicros(math.MaxInt64)),
		Failure:    jobfmt.JobFailure{Reason: recReason, Message: safeMsg},
	}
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
		r.Status = jobfmt.StatusFailed{
			FinishedAt: opt.Some(at),
			Failure:    jobfmt.JobFailure{Reason: recReason, Message: safeMsg},
		}
		return r, nil
	}), commitrequest.DiskFullAllowInternal, nil, jobFailedEvent{id: jobID, kind: rec.Spec.Kind()})
	if err != nil {
		return StageTransitionResult{}, err
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion, Done: true}, nil
}

// UpdateJobProgress updates the aggregated ProcessedRows count on a
// non-terminal, non-paused Meta job record.
func (c *JobCoordinator) UpdateJobProgress(ctx context.Context, jobID ids.JobID, processedRows uint64) error {
	var seen logentry.LSN
	for {
		err := c.updateJobProgressOnce(ctx, jobID, processedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		return err
	}
}

func (c *JobCoordinator) updateJobProgressOnce(ctx context.Context, jobID ids.JobID, processedRows uint64, seen logentry.LSN) (retErr error) {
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
	ctrl, err := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }).ControlState()
	if err != nil || ctrl.BackgroundPaused {
		return err
	}
	rec, found, err := readMetaJobInTx(tx, jobID)
	if err != nil || !found || rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused {
		return err
	}
	if rec.ProcessedRows >= processedRows {
		return nil
	}
	rec.ProcessedRows = processedRows
	encoded, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return err
	}
	if err := tx.Put(keyspace.JobKey(jobID), encoded); err != nil {
		return err
	}
	txOpen = false
	_, err = c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
	return err
}

// SweepOrphanProgress deletes 0x27 progress keys on shardID whose Meta job
// record (0x06) is missing or terminal. It confirms Meta leadership and
// applied state and re-reads all non-terminal 0x06 records on every retry
// iteration. It returns the number of keys that it deleted, or no value when it
// did not sweep: BackgroundPaused is set, or it has no processor for shardID.
func (c *JobCoordinator) SweepOrphanProgress(ctx context.Context, shardID ids.ShardID) (opt.Val[int], error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return opt.None[int](), nil
	}
	var seen logentry.LSN
	for {
		metaLSN, err := c.meta.readLSN(ctx)
		if err != nil {
			return opt.None[int](), err
		}
		if err := c.meta.waitApplied(ctx, metaLSN); err != nil {
			return opt.None[int](), err
		}
		mv, err := c.meta.storage.View()
		if err != nil {
			return opt.None[int](), snapshots.StateStopped()
		}
		ctrl, err := catalog.Get(mv.Get).ControlState()
		active := make(map[ids.JobID]struct{})
		if err == nil && !ctrl.BackgroundPaused {
			err = mv.Scan(keys.Job.Tag(), keys.Job.End(), func(_, value []byte) error {
				rec, derr := jobfmt.DecodeJobRecord(value)
				if derr != nil {
					return derr
				}
				if rec.Spec == nil || !rec.State().IsTerminal(rec.Spec.Kind()) {
					active[rec.ID] = struct{}{}
				}
				return nil
			})
		}
		if cerr := mv.Close(); cerr != nil {
			return opt.None[int](), errors.Join(err, cerr)
		}
		if err != nil {
			return opt.None[int](), err
		}
		if ctrl.BackgroundPaused {
			return opt.None[int](), nil
		}
		var orphans [][]byte
		if seen == 0 {
			v, err := p.storage.View()
			if err != nil {
				return opt.None[int](), snapshots.StateStopped()
			}
			err = v.Scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(key, _ []byte) error {
				_, _, jid, derr := keyspace.DecodeJobProgressKey(key)
				if derr != nil {
					return derr
				}
				if _, ok := active[jid]; !ok {
					orphans = append(orphans, append([]byte(nil), key...))
				}
				return nil
			})
			if cerr := v.Close(); cerr != nil {
				return opt.None[int](), errors.Join(err, cerr)
			}
			if err != nil {
				return opt.None[int](), err
			}
		} else {
			s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
			if err != nil {
				return opt.None[int](), err
			}
			err = s.Scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(key, _ []byte) error {
				_, _, jid, derr := keyspace.DecodeJobProgressKey(key)
				if derr != nil {
					return derr
				}
				if _, ok := active[jid]; !ok {
					orphans = append(orphans, append([]byte(nil), key...))
				}
				return nil
			})
			if cerr := s.Close(); cerr != nil {
				return opt.None[int](), errors.Join(err, cerr)
			}
			if err != nil {
				return opt.None[int](), err
			}
		}
		if len(orphans) == 0 {
			return opt.Some(0), nil
		}
		s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
		if err != nil {
			return opt.None[int](), err
		}
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		for _, k := range orphans {
			if _, _, gerr := tx.Get(nil, k); gerr != nil {
				return opt.None[int](), abort(tx, gerr)
			}
			if derr := tx.Delete(k); derr != nil {
				return opt.None[int](), abort(tx, derr)
			}
		}
		_, err = p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
		if cf, isConflict := errors.AsType[conflictError](err); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return opt.None[int](), err
		}
		return opt.Some(len(orphans)), nil
	}
}

func readMetaJobInTx(tx *txn.Tx, jobID ids.JobID) (jobfmt.JobRecord, bool, error) {
	raw, found, err := tx.Get(nil, keyspace.JobKey(jobID))
	if err != nil || !found {
		return jobfmt.JobRecord{}, false, err
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		return jobfmt.JobRecord{}, false, err
	}
	return rec, true, nil
}

func findPendingHeader(t *catalog.Table, jobID ids.JobID) (catalog.PendingDDLHeader, bool) {
	for _, p := range t.PendingDDL {
		if p != nil && p.DDLHeader().JobID == jobID {
			return p.DDLHeader(), true
		}
	}
	return catalog.PendingDDLHeader{}, false
}

func loadOnlineDDLPeersInTx(tx interface {
	Get(catalog.ReadSource, []byte) ([]byte, bool, error)
}, t *catalog.Table, jobID ids.JobID) ([]catalog.Descriptor, error) {
	var pending catalog.PendingDDL
	for _, p := range t.PendingDDL {
		if p != nil && p.DDLHeader().JobID == jobID {
			pending = p
			break
		}
	}
	if pending == nil {
		return nil, nil
	}
	var peerIDs []catalog.ObjectID
	addPeer := func(id catalog.ObjectID) {
		if id == 0 || id == t.ID || slices.Contains(peerIDs, id) {
			return
		}
		peerIDs = append(peerIDs, id)
	}
	catalog.MatchPendingDDL(pending, catalog.PendingDDLCases[struct{}]{
		AddIndex:            func(catalog.PendingAddIndex) struct{} { return struct{}{} },
		AddUnique:           func(catalog.PendingAddUnique) struct{} { return struct{}{} },
		AddCheck:            func(catalog.PendingAddCheck) struct{} { return struct{}{} },
		SetNotNull:          func(catalog.PendingSetNotNull) struct{} { return struct{}{} },
		SetColumnTenantType: func(catalog.PendingSetColumnTenantType) struct{} { return struct{}{} },
		BackfillColumn:      func(catalog.PendingBackfillColumn) struct{} { return struct{}{} },
		AddLink: func(op catalog.PendingAddLink) struct{} {
			for _, l := range t.Links {
				if l.ID == op.LinkID {
					addPeer(l.TargetTable)
					break
				}
			}
			return struct{}{}
		},
		RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
			if op.Target == nil {
				return struct{}{}
			}
			catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
				Index: func(catalog.RebuildIndexTarget) struct{} { return struct{}{} },
				Unique: func(rt catalog.RebuildUniqueTarget) struct{} {
					oldID, ok := rebuildOldUniqueID(t, rt.ConstraintID)
					if !ok {
						return struct{}{}
					}
					for _, in := range t.IncomingTableLinks {
						if in.TargetUnique == oldID {
							addPeer(in.Table)
						}
					}
					return struct{}{}
				},
			})
			return struct{}{}
		},
	})
	if len(peerIDs) == 0 {
		return nil, nil
	}
	peers := make([]catalog.Descriptor, 0, len(peerIDs))
	for _, id := range peerIDs {
		raw, found, err := tx.Get(nil, catalog.DescriptorKey(id))
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, dberr.Internal(fmt.Errorf("online DDL peer descriptor %d for table %d job %s not found", id, t.ID, jobID))
		}
		d, err := catalog.DecodeDescriptor(id, raw)
		if err != nil {
			return nil, err
		}
		peers = append(peers, d)
	}
	return peers, nil
}

func putUpdatedPeersInTx(tx interface {
	Put([]byte, []byte) error
}, peers []catalog.Descriptor) error {
	for _, peer := range peers {
		encoded, err := catalog.EncodeDescriptor(peer)
		if err != nil {
			return err
		}
		if err := tx.Put(catalog.DescriptorKey(peer.Object().ID), encoded); err != nil {
			return err
		}
	}
	return nil
}

func rebuildOldUniqueID(t *catalog.Table, shadowID catalog.ConstraintID) (catalog.ConstraintID, bool) {
	si := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.ID == shadowID })
	if si < 0 {
		return 0, false
	}
	shadow := t.Uniques[si]
	oi := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool {
		return u.ID != shadow.ID && u.Stage == catalog.StagePublic && u.Name == shadow.Name && slices.Equal(u.Columns, shadow.Columns)
	})
	if oi < 0 {
		return 0, false
	}
	return t.Uniques[oi].ID, true
}

func resolveTableIdent(scan catalog.Scan, schemaID, tableID ids.ObjectID) (dberr.Ident, bool) {
	sn, on, _, found, err := catalog.NewNameCache(scan).Object(schemaID, tableID, catalog.KindTable)
	if err != nil || !found {
		return dberr.Ident{}, false
	}
	return dberr.Qualified(dberr.IdentOf(sn), dberr.IdentOf(on)), true
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

// FinishedJobInfo carries the metadata needed to evaluate finished-job
// retention for one terminal 0x06 job record.
type FinishedJobInfo struct {
	ID         ids.JobID
	FinishedAt ids.EpochMicros
	Bytes      int64
}

// JobShardCounts holds per-state job counts and total encoded 0x06 record
// bytes (key + value) for one shard.
type JobShardCounts struct {
	ShardID     ids.ShardID
	Running     uint64
	Paused      uint64
	Succeeded   uint64
	Failed      uint64
	Killed      uint64
	RecordBytes uint64
}

// JobShardSnapshot bundles a shard's job counts, terminal records, and the
// shard leader wall-clock timestamp observed alongside them.
type JobShardSnapshot struct {
	Counts    JobShardCounts
	Finished  []FinishedJobInfo
	LeaderNow ids.EpochMicros
}

// JobScanChunk is the maximum number of 0x06 job records scanned in one
// retention step.
const JobScanChunk = 1000

// JobShardSnapshotChunk holds one bounded chunk of persisted 0x06 job records
// scanned from a shard. Next is present when additional records remain at or
// after Next.
type JobShardSnapshotChunk struct {
	Counts    JobShardCounts
	Finished  []FinishedJobInfo
	LeaderNow ids.EpochMicros
	Next      opt.Val[ids.JobID]
}

var errJobChunkFull = errors.New("job snapshot chunk limit reached")

// ReadShardJobSnapshot reads all persisted 0x06 job records on shardID from
// locally applied state without opening a foreground snapshot, pairing them
// with the shard leader's current wall-clock timestamp.
func (c *JobCoordinator) ReadShardJobSnapshot(_ context.Context, shardID ids.ShardID) (JobShardSnapshot, error) {
	chunk, err := c.readShardJobSnapshot(shardID, opt.None[ids.JobID](), opt.None[int]())
	if err != nil {
		return JobShardSnapshot{}, err
	}
	return JobShardSnapshot{
		Counts:    chunk.Counts,
		Finished:  chunk.Finished,
		LeaderNow: chunk.LeaderNow,
	}, nil
}

// ReadShardJobSnapshotChunk reads at most limit persisted 0x06 job records on
// shardID starting at startFrom (or the beginning of keys.Job when absent),
// returning Next when more records remain.
func (c *JobCoordinator) ReadShardJobSnapshotChunk(_ context.Context, shardID ids.ShardID, startFrom opt.Val[ids.JobID], limit int) (JobShardSnapshotChunk, error) {
	if limit <= 0 {
		return JobShardSnapshotChunk{}, fmt.Errorf("job snapshot chunk limit %d must be positive", limit)
	}
	return c.readShardJobSnapshot(shardID, startFrom, opt.Some(limit))
}

func (c *JobCoordinator) readShardJobSnapshot(shardID ids.ShardID, startFrom opt.Val[ids.JobID], limit opt.Val[int]) (JobShardSnapshotChunk, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return JobShardSnapshotChunk{}, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	v, err := p.storage.View()
	if err != nil {
		return JobShardSnapshotChunk{}, snapshots.StateStopped()
	}
	lower := keys.Job.Tag()
	if startID, hasStart := startFrom.Get(); hasStart {
		lower = keyspace.JobKey(startID)
	}
	maxRecords, bounded := limit.Get()
	chunk := JobShardSnapshotChunk{
		Counts:    JobShardCounts{ShardID: shardID},
		LeaderNow: ids.EpochMicrosOf(p.adj.LeaderTime().Truncate(time.Microsecond)),
	}
	read := 0
	scanErr := v.Scan(lower, keys.Job.End(), func(key, value []byte) error {
		if bounded && read == maxRecords {
			nextID, derr := keyspace.DecodeJobKey(key)
			if derr != nil {
				return derr
			}
			chunk.Next = opt.Some(nextID)
			return errJobChunkFull
		}
		read++
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return derr
		}
		sz := int64(len(key) + len(value))
		chunk.Counts.RecordBytes += uint64(sz)
		switch sum.State {
		case jobfmt.JobStateRunning:
			chunk.Counts.Running++
		case jobfmt.JobStatePaused:
			chunk.Counts.Paused++
		case jobfmt.JobStateSucceeded:
			chunk.Counts.Succeeded++
		case jobfmt.JobStateFailed:
			chunk.Counts.Failed++
		case jobfmt.JobStateKilled:
			chunk.Counts.Killed++
		}
		if sum.State.IsTerminal(sum.Kind) {
			if fin, hasFin := sum.FinishedAt.Get(); hasFin {
				chunk.Finished = append(chunk.Finished, FinishedJobInfo{
					ID:         sum.ID,
					FinishedAt: fin,
					Bytes:      sz,
				})
			}
		}
		return nil
	})
	if errors.Is(scanErr, errJobChunkFull) {
		scanErr = nil
	}
	if cerr := v.Close(); cerr != nil {
		return JobShardSnapshotChunk{}, errors.Join(scanErr, cerr)
	}
	if scanErr != nil {
		return JobShardSnapshotChunk{}, scanErr
	}
	return chunk, nil
}

// DeleteShardJobs transactionally deletes terminal 0x06 job records named by
// jobIDs on shardID. It skips records that are missing or no longer terminal,
// quiesces silently when ControlState.BackgroundPaused is true, and commits
// with DiskFullAllowInternal because deletions reclaim space.
func (c *JobCoordinator) DeleteShardJobs(ctx context.Context, shardID ids.ShardID, jobIDs []ids.JobID) (deleted int, backgroundOff bool, err error) {
	if len(jobIDs) == 0 {
		return 0, false, nil
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return 0, false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	var seen logentry.LSN
	for {
		paused, perr := c.IsBackgroundPaused(ctx)
		if perr != nil {
			return 0, false, perr
		}
		if paused {
			return 0, true, nil
		}
		s, serr := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
		if serr != nil {
			return 0, false, serr
		}
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		if shardID == shardmap.MetaID {
			ctrl, cerr := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }).ControlState()
			if cerr != nil {
				return 0, false, abort(tx, cerr)
			}
			if ctrl.BackgroundPaused {
				return 0, true, tx.Close()
			}
		}
		var n int
		for _, jid := range jobIDs {
			rec, found, rerr := readMetaJobInTx(tx, jid)
			if rerr != nil {
				return 0, false, abort(tx, rerr)
			}
			if !found || rec.Spec == nil || !rec.State().IsTerminal(rec.Spec.Kind()) {
				continue
			}
			if derr := tx.Delete(keyspace.JobKey(jid)); derr != nil {
				return 0, false, abort(tx, derr)
			}
			n++
		}
		if n == 0 {
			return 0, false, tx.Close()
		}
		_, cerr := p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
		if cf, isConflict := errors.AsType[conflictError](cerr); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if cerr != nil {
			return 0, false, cerr
		}
		return n, false, nil
	}
}
