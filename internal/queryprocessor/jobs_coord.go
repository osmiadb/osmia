package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"slices"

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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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

// ValidateCheckTarget validates a StageWriteOnly CHECK constraint across all
// live rows without rewriting row bytes.
type ValidateCheckTarget struct {
	ConstraintID ids.ConstraintID
}

// ValidateNotNullTarget validates a column for NOT NULL across all live rows
// without rewriting row bytes.
type ValidateNotNullTarget struct {
	ColumnID catalog.ColumnID
}

// ValidateColumnTenantTypeTarget validates a STRING column against a
// STRING-backed tenant type (and optional nullability change) without
// rewriting row bytes.
type ValidateColumnTenantTypeTarget struct {
	ColumnID     catalog.ColumnID
	TenantTypeID ids.TenantTypeID
}

// BackfillColumnTarget backfills a StageWriteOnly ADD COLUMN (volatile DEFAULT,
// generated expression, or AUTO_INCREMENT) on rows omitting ColumnID.
type BackfillColumnTarget struct {
	ColumnID catalog.ColumnID
}

// ValidateLinkTarget validates a StageWriteOnly ENFORCED LINK across live rows
// where all constituent columns are non-NULL without rewriting row bytes.
type ValidateLinkTarget struct {
	LinkID ids.LinkID
}

// ValidateOnDeleteTarget validates a StageWriteOnly ON DELETE EMIT INTO hook
// across all live rows without rewriting row bytes.
type ValidateOnDeleteTarget struct {
	HookID ids.DeleteHookID
}

func (BackfillIndexTarget) pendingDDLTarget()            {}
func (BackfillUniqueTarget) pendingDDLTarget()           {}
func (ValidateCheckTarget) pendingDDLTarget()            {}
func (ValidateNotNullTarget) pendingDDLTarget()          {}
func (ValidateColumnTenantTypeTarget) pendingDDLTarget() {}
func (BackfillColumnTarget) pendingDDLTarget()           {}
func (ValidateLinkTarget) pendingDDLTarget()             {}
func (ValidateOnDeleteTarget) pendingDDLTarget()         {}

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
func (c *JobCoordinator) IsBackgroundPaused(ctx context.Context) (paused bool, retErr error) {
	return c.IsShardBackgroundPaused(ctx, shardmap.MetaID)
}

// IsShardBackgroundPaused reports whether ControlState.BackgroundPaused is set
// on shardID's locally applied state without opening a foreground snapshot.
func (c *JobCoordinator) IsShardBackgroundPaused(_ context.Context, shardID ids.ShardID) (paused bool, retErr error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	v, err := p.storage.View()
	if err != nil {
		return false, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	state, err := readControlState(shardID, v.Get)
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
	err = v.Scan(keys.Job.Tag(), keys.Job.End(), func(key, value []byte) error {
		jid, kerr := keyspace.DecodeJobKey(key)
		if kerr != nil {
			return unreadableKey(shardmap.MetaID, keys.Job, kerr)
		}
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return unreadableJobRecord(shardmap.MetaID, keys.Job, opt.Some(jid), derr)
		}
		if sum.State.IsTerminal(sum.Kind) {
			return nil
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return unreadableJobRecord(shardmap.MetaID, keys.Job, opt.Some(jid), derr)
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
	d, found, err := readJobDescriptor(shardmap.MetaID, cat, spec.TableID)
	if err != nil || !found {
		return entry, err
	}
	if tbl, isTbl := d.(*catalog.Table); isTbl {
		entry.TenantTypeID = tbl.TenantTypeID()
		entry.HasTenant = opt.Some(tbl.HasTenant())
		if hdr, ok := tbl.PendingHeader(rec.ID); ok {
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
		return opt.None[jobfmt.DDLJobSpec](), unreadableJobRecord(shardmap.MetaID, keys.Job, opt.Some(jobID), err)
	}
	ddlSpec, isDDL := rec.Spec.(jobfmt.DDLJobSpec)
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
	if !isDDL || (!ignoreStopFence && (rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused)) {
		return opt.None[jobfmt.DDLJobSpec](), nil
	}
	return opt.Some(ddlSpec), nil
}

// ListShardPendingDDL returns runnable StageWriteOnly backfill (index,
// UNIQUE, and key rebuild) and online validation (CHECK, NOT NULL, and tenant
// type) tasks whose table data lives on shardID, sorted by (TableID, JobID),
// reading locally applied state without opening a foreground snapshot.
func (c *JobCoordinator) ListShardPendingDDL(ctx context.Context, shardID ids.ShardID) (out []PendingDDLTask, retErr error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	candidates, v, err := p.tableProj.PendingDDLTables(ctx, p.storage)
	if err != nil {
		return nil, wrapTableProjReadErr(shardID, err)
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
		if retErr != nil {
			out = nil
		}
	}()
	isGlobal := shardID == shardmap.GlobalID
	type matchedTarget struct {
		target PendingDDLTarget
		ok     bool
	}
	var smLoaded bool
	var sm shardmap.Map
	for _, cand := range candidates {
		if cand.HasTenant == isGlobal {
			continue
		}
		for _, pending := range cand.Ops {
			if pending == nil {
				continue
			}
			hdr := pending.DDLHeader()
			ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
			if (!ignoreStopFence && hdr.Paused) || hdr.Stage != catalog.StageWriteOnly {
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
				AddCheck: func(op catalog.PendingAddCheck) matchedTarget {
					return matchedTarget{target: ValidateCheckTarget{ConstraintID: op.ConstraintID}, ok: true}
				},
				AddLink: func(op catalog.PendingAddLink) matchedTarget {
					return matchedTarget{target: ValidateLinkTarget{LinkID: op.LinkID}, ok: true}
				},
				AddOnDelete: func(op catalog.PendingAddOnDelete) matchedTarget {
					return matchedTarget{target: ValidateOnDeleteTarget{HookID: op.HookID}, ok: true}
				},
				SetNotNull: func(op catalog.PendingSetNotNull) matchedTarget {
					return matchedTarget{target: ValidateNotNullTarget{ColumnID: op.ColumnID}, ok: true}
				},
				SetColumnTenantType: func(op catalog.PendingSetColumnTenantType) matchedTarget {
					return matchedTarget{target: ValidateColumnTenantTypeTarget{ColumnID: op.ColumnID, TenantTypeID: op.TenantTypeID}, ok: true}
				},
				BackfillColumn: func(op catalog.PendingBackfillColumn) matchedTarget {
					return matchedTarget{target: BackfillColumnTarget{ColumnID: op.ColumnID}, ok: true}
				},
			})
			if !mt.ok {
				continue
			}
			if cand.HasTenant {
				if !smLoaded {
					var serr error
					sm, serr = shardMapOf(c.meta)
					if serr != nil {
						return nil, serr
					}
					smLoaded = true
				}
				owned := ownedBuckets(c.meta.sharedRefs.IsMultiShard(), sm, shardID, cand.TenantTypeID)
				entries, eerr := scanJobProgressOnView(shardID, v.Scan, cand.TenantTypeID, hdr.JobID)
				if eerr != nil {
					return nil, eerr
				}
				if _, allDone, _, _ := summarizeShardProgress(owned, entries); allDone {
					continue
				}
			} else {
				raw, found, gerr := v.Get(keyspace.JobProgressKey(cand.TenantTypeID, 0, hdr.JobID))
				if gerr != nil {
					return nil, gerr
				}
				if found {
					prog, derr := jobfmt.DecodeJobProgress(raw)
					if derr != nil {
						return nil, unreadableJobProgress(shardID, cand.TenantTypeID, 0, hdr.JobID, derr)
					}
					if cur, done := prog.Cursor.(jobfmt.CursorBucketDone); done && cur.ThroughBucket >= keyspace.BucketCount-1 {
						continue
					}
				}
			}
			out = append(out, PendingDDLTask{
				TableID:      cand.TableID,
				TenantTypeID: cand.TenantTypeID,
				JobID:        hdr.JobID,
				Target:       mt.target,
				Expected:     hdr,
			})
		}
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
// shardID (aggregating across all owned virtual buckets when tenantTypeID is
// non-zero), or found=false when none exists yet, reading locally applied
// state without opening a foreground snapshot.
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
	if tenantTypeID != ids.NoTenantType {
		sm, serr := shardMapOf(c.meta)
		if serr != nil {
			return zero, false, errors.Join(serr, v.Close())
		}
		owned := ownedBuckets(c.meta.sharedRefs.IsMultiShard(), sm, shardID, tenantTypeID)
		entries, eerr := scanJobProgressOnView(shardID, v.Scan, tenantTypeID, jobID)
		if cerr := v.Close(); cerr != nil {
			return zero, false, errors.Join(eerr, cerr)
		}
		if eerr != nil {
			return zero, false, eerr
		}
		total, allDone, cur, anyFound := summarizeShardProgress(owned, entries)
		if allDone {
			return jobfmt.JobProgress{
				JobID:         jobID,
				StopSeq:       0,
				ProcessedRows: total,
				Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
			}, true, nil
		}
		if !anyFound {
			return zero, false, nil
		}
		return jobfmt.JobProgress{
			JobID:         jobID,
			StopSeq:       0,
			ProcessedRows: total,
			Cursor:        cur,
		}, true, nil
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
		return zero, false, unreadableJobProgress(shardID, tenantTypeID, 0, jobID, err)
	}
	return prog, true, nil
}

// CheckDDLJobPrivilege verifies that owner still holds ALTER on spec's schema
// (and, for PendingAddLink, ALTER on the target table's schema; for
// PendingAddOnDelete, EMIT on the target Stream or Queue) against the live
// Meta AuthSnapshot, checking RoleRecord.RoleID for every user-defined role.
func (c *JobCoordinator) CheckDDLJobPrivilege(ctx context.Context, jobID ids.JobID, spec jobfmt.DDLJobSpec, owner jobfmt.JobOwner) (allowed bool, retErr error) {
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
	if !authSnap.HasRolesPrivilege(roles, req) {
		return false, nil
	}
	if !jobID.IsZero() {
		d, dfound, derr := readJobDescriptor(shardmap.MetaID, s.Catalog().Reader(s.Get), spec.TableID)
		if derr != nil {
			return false, derr
		}
		if dfound {
			if tbl, isTbl := d.(*catalog.Table); isTbl {
				for _, p := range tbl.PendingDDL {
					switch op := p.(type) {
					case catalog.PendingAddLink:
						if op.Header.JobID != jobID {
							continue
						}
						l, lfound := tbl.LinkByID(op.LinkID)
						if !lfound {
							return false, nil
						}
						if l.TargetSchema != schemaName.String() {
							targetSchema, serr := l.TargetSchemaValidName()
							if serr != nil {
								return false, serr
							}
							tReq := authz.RequiredPrivilege{
								Privilege: authz.PrivAlter,
								Target:    authz.SchemaTarget(targetSchema),
							}
							if !authSnap.HasRolesPrivilege(roles, tReq) {
								return false, nil
							}
						}
					case catalog.PendingAddOnDelete:
						if op.Header.JobID != jobID {
							continue
						}
						hi := slices.IndexFunc(tbl.OnDeleteEmits, func(h catalog.OnDeleteEmit) bool { return h.ID == op.HookID })
						if hi < 0 {
							return false, nil
						}
						kind, targetID, ok := catalog.OnDeleteEmitTargetID(tbl.OnDeleteEmits[hi].Target)
						if !ok {
							return false, nil
						}
						_, tSchema, tObj, foundLoc, lerr := catalog.Scan(s.Scan).ObjectLocationByID(kind, targetID)
						if lerr != nil {
							return false, lerr
						}
						if !foundLoc {
							return false, nil
						}
						tTarget := authz.StreamTarget(tSchema, tObj)
						if kind == catalog.KindQueue {
							tTarget = authz.QueueTarget(tSchema, tObj)
						}
						if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivEmit, Target: tTarget}) {
							return false, nil
						}
					}
				}
			}
		}
	}
	return true, nil
}

// PromoteDDLJob promotes jobID on tableID from expectedStage (StageDeleteOnly)
// to StageWriteOnly on the Meta Shard. It refuses to promote when
// BackgroundPaused is set or when the PendingDDL header is paused.
func (c *JobCoordinator) PromoteDDLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, expectedStage catalog.SchemaStage) (StageTransitionResult, error) {
	var seen logentry.LSN
	for {
		res, err := c.promoteDDLJobOnce(ctx, jobID, tableID, expectedStage, seen)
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
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	if err != nil {
		return StageTransitionResult{}, err
	}
	if ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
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
	oldTbl, found, err := readJobTable(shardmap.MetaID, tx, tableID)
	if err != nil || !found {
		return StageTransitionResult{NotFound: !found}, err
	}
	hdr, found := oldTbl.PendingHeader(jobID)
	if !found {
		return StageTransitionResult{NotFound: true}, nil
	}
	if hdr.Paused {
		return StageTransitionResult{Paused: true}, nil
	}
	if hdr.Stage != expectedStage {
		return StageTransitionResult{CatalogVersion: s.Catalog().Version()}, nil
	}
	tblIdent, _ := resolveTableIdent(func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}, rec.Spec.(jobfmt.DDLJobSpec).NamespaceID, tableID)
	if err := exec.PromoteOnlineDDL(tx, oldTbl, jobID, tblIdent); err != nil {
		return StageTransitionResult{}, err
	}
	txOpen = false
	cr, err := c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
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
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	if err != nil {
		return StageTransitionResult{}, err
	}
	if ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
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
	oldTbl, found, err := readJobTable(shardmap.MetaID, tx, tableID)
	if err != nil || !found {
		return StageTransitionResult{NotFound: !found}, err
	}
	hdr, found := oldTbl.PendingHeader(jobID)
	if !found {
		return StageTransitionResult{NotFound: true}, nil
	}
	if hdr.Paused {
		return StageTransitionResult{Paused: true}, nil
	}
	if hdr.Stage != catalog.StageWriteOnly {
		return StageTransitionResult{CatalogVersion: s.Catalog().Version()}, nil
	}
	if err := exec.FinalizeOnlineDDL(tx, oldTbl, jobID); err != nil {
		return StageTransitionResult{}, err
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.Succeed{
		FinishedAt:    jobfmt.PlaceholderCommitTime,
		ProcessedRows: processedRows,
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
	if cr.committed && testport.Enabled {
		testport.Scene(testport.JobDDLCompleted)
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion, Done: true}, nil
}

// FailDDLJob aborts jobID on tableID, emits TableDeleteRange mutations for
// catalog.DroppedSpans, and marks the Meta job record FAILED atomically. It
// refuses to fail when BackgroundPaused is set or when the job or its
// PendingDDL header is paused.
func (c *JobCoordinator) FailDDLJob(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, message string) (StageTransitionResult, error) {
	var seen logentry.LSN
	for {
		res, err := c.failDDLJobOnce(ctx, jobID, tableID, reason, message, seen)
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
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	if err != nil {
		return StageTransitionResult{}, err
	}
	if ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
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
	oldTbl, foundTbl, err := readJobTable(shardmap.MetaID, tx, tableID)
	if err != nil {
		return StageTransitionResult{}, err
	}
	if foundTbl {
		if hdr, hasPending := oldTbl.PendingHeader(jobID); hasPending && hdr.Paused {
			return StageTransitionResult{Paused: true}, nil
		}
	}
	if err := exec.AbortOnlineDDL(tx, tableID, jobID); err != nil {
		return StageTransitionResult{}, err
	}
	nextRec, eff, err := jobfmt.Next(rec, jobfmt.FailDDL{
		FinishedAt: jobfmt.PlaceholderCommitTime,
		Reason:     reason,
		Message:    message,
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
	if cr.committed && testport.Enabled {
		testport.Scene(testport.JobDDLAborted)
	}
	return StageTransitionResult{CatalogVersion: cr.catalogVersion, Done: true}, nil
}

// UpdateJobProgress updates the aggregated ProcessedRows count on a
// non-terminal, non-paused Meta job record.
func (c *JobCoordinator) UpdateJobProgress(ctx context.Context, jobID ids.JobID, processedRows uint64) error {
	var seen logentry.LSN
	for {
		err := c.updateJobProgressOnce(ctx, jobID, processedRows, seen)
		if cf, ok := errors.AsType[conflictError](err); ok {
			if ctx.Err() != nil {
				return ctx.Err()
			}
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
	ctrl, err := readControlState(shardmap.MetaID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
	if err != nil || (ctrl.BackgroundPaused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused))) {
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
	_, err = c.meta.commitCatalog(ctx, tx, c.meta.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
	return err
}

// SweepOrphanProgress deletes 0x27 progress keys and stale 0x2b subkey 0x02
// row cursors on shardID whose Meta job record (0x06) is missing or terminal
// (never deleting 0x2b cursors belonging to live local 0x2a single-partition
// DML jobs). It confirms Meta leadership and applied state and re-reads all
// non-terminal 0x06 records on every retry iteration. It returns the number
// of keys that it deleted, or no value when it did not sweep: BackgroundPaused
// is set, or it has no processor for shardID.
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
		ctrl, err := readControlState(shardmap.MetaID, mv.Get)
		active := make(map[ids.JobID]struct{})
		if err == nil && !ctrl.BackgroundPaused {
			err = mv.Scan(keys.Job.Tag(), keys.Job.End(), func(key, value []byte) error {
				jid, kerr := keyspace.DecodeJobKey(key)
				if kerr != nil {
					return unreadableKey(shardmap.MetaID, keys.Job, kerr)
				}
				rec, derr := jobfmt.DecodeJobRecord(value)
				if derr != nil {
					return unreadableJobRecord(shardmap.MetaID, keys.Job, opt.Some(jid), derr)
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
		if shardID != shardmap.MetaID {
			shardPaused, perr := c.IsShardBackgroundPaused(ctx, shardID)
			if perr != nil {
				return opt.None[int](), perr
			}
			if shardPaused {
				return opt.None[int](), nil
			}
		}
		type orphanCursor struct {
			key       []byte
			activeKey []byte
		}
		var orphanProg [][]byte
		var orphanCursors []orphanCursor
		collectOrphans := func(scan func(lower, upper []byte, fn func(key, value []byte) error) error, get func(key []byte) ([]byte, bool, error)) error {
			if serr := scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(key, _ []byte) error {
				_, _, jid, derr := keyspace.DecodeJobProgressKey(key)
				if derr != nil {
					return unreadableKey(shardID, keys.JobProgress, derr)
				}
				if _, ok := active[jid]; !ok {
					orphanProg = append(orphanProg, append([]byte(nil), key...))
				}
				return nil
			}); serr != nil {
				return serr
			}
			return scan(keys.JobData.Tag(), keys.JobData.End(), func(key, _ []byte) error {
				ktn, jid, derr := keyspace.DecodeJobRowCursorKey(key)
				if derr != nil {
					return nil
				}
				if _, ok := active[jid]; ok {
					return nil
				}
				activeKey, kerr := keyspace.ActiveDmlJobKey(ktn, jid)
				if kerr != nil {
					return kerr
				}
				if _, hasLocal, gerr := get(activeKey); gerr != nil {
					return gerr
				} else if hasLocal {
					return nil
				}
				orphanCursors = append(orphanCursors, orphanCursor{
					key:       append([]byte(nil), key...),
					activeKey: activeKey,
				})
				return nil
			})
		}
		if seen == 0 {
			v, err := p.storage.View()
			if err != nil {
				return opt.None[int](), snapshots.StateStopped()
			}
			err = collectOrphans(v.Scan, v.Get)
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
			err = collectOrphans(s.Scan, s.Get)
			if cerr := s.Close(); cerr != nil {
				return opt.None[int](), errors.Join(err, cerr)
			}
			if err != nil {
				return opt.None[int](), err
			}
		}
		if len(orphanProg) == 0 && len(orphanCursors) == 0 {
			return opt.Some(0), nil
		}
		s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
		if err != nil {
			return opt.None[int](), err
		}
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		// Reading ControlState through tx adds ControlStateKey to req.Reads so
		// a concurrent pause aborts commitCatalog instead of rebuilding in place.
		ctrl, err = readControlState(shardID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
		if err != nil {
			return opt.None[int](), abort(tx, err)
		}
		if ctrl.BackgroundPaused {
			return opt.None[int](), tx.Close()
		}
		deleted := 0
		for _, k := range orphanProg {
			if _, _, gerr := tx.Get(nil, k); gerr != nil {
				return opt.None[int](), abort(tx, gerr)
			}
			if derr := tx.Delete(k); derr != nil {
				return opt.None[int](), abort(tx, derr)
			}
			deleted++
		}
		for _, oc := range orphanCursors {
			if _, hasLocal, gerr := tx.Get(nil, oc.activeKey); gerr != nil {
				return opt.None[int](), abort(tx, gerr)
			} else if hasLocal {
				continue
			}
			if _, found, gerr := tx.Get(nil, oc.key); gerr != nil {
				return opt.None[int](), abort(tx, gerr)
			} else if !found {
				continue
			}
			if derr := tx.Delete(oc.key); derr != nil {
				return opt.None[int](), abort(tx, derr)
			}
			deleted++
		}
		if deleted == 0 {
			if cerr := tx.Close(); cerr != nil {
				return opt.None[int](), cerr
			}
			return opt.Some(0), nil
		}
		_, err = p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if cf, isConflict := errors.AsType[conflictError](err); isConflict {
			if ctx.Err() != nil {
				return opt.None[int](), ctx.Err()
			}
			seen = max(seen, cf.last)
			continue
		}
		if err != nil {
			return opt.None[int](), err
		}
		return opt.Some(deleted), nil
	}
}

func readMetaJobInTx(tx *txn.Tx, jobID ids.JobID) (jobfmt.JobRecord, bool, error) {
	raw, found, err := tx.Get(nil, keyspace.JobKey(jobID))
	if err != nil || !found {
		return jobfmt.JobRecord{}, false, err
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		return jobfmt.JobRecord{}, false, unreadableJobRecord(shardmap.MetaID, keys.Job, opt.Some(jobID), err)
	}
	return rec, true, nil
}

func resolveTableIdent(scan catalog.Scan, schemaID, tableID ids.ObjectID) (dberr.Ident, bool) {
	sn, on, _, found, err := catalog.NewNameCache(scan).Object(schemaID, tableID, catalog.KindTable)
	if err != nil || !found {
		return dberr.Ident{}, false
	}
	return dberr.Qualified(dberr.IdentOf(sn), dberr.IdentOf(on)), true
}
