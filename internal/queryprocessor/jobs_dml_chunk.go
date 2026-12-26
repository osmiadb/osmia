package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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

// ActiveDMLTask describes one runnable single-partition DML job (0x2a) owned
// by a Data Shard. Tenant holds opt.Some(kt) for single-tenant jobs and
// opt.None for Global Shard non-tenant jobs.
//
//exhaustruct:enforce
type ActiveDMLTask struct {
	TableID ids.ObjectID
	JobID   ids.JobID
	Tenant  opt.Val[keyspace.Tenant]
	StopSeq uint64
}

// DMLChunkOutcome is the sealed outcome of executing one single-partition DML
// job chunk.
type DMLChunkOutcome interface {
	dmlChunkOutcome()
}

// DMLChunkAdvanced reports that a chunk committed (Done=true when the job
// transitioned to SUCCEEDED).
type DMLChunkAdvanced struct {
	ProcessedRows uint64
	Done          bool
}

// DMLChunkConflict reports a retryable OCC conflict during chunk commit.
type DMLChunkConflict struct {
	LastLSN logentry.LSN
}

// DMLChunkTooLarge reports TX_TOO_LARGE so the worker halves maxRows.
type DMLChunkTooLarge struct{}

// DMLChunkStopped reports that the job is no longer RUNNING under StopSeq.
type DMLChunkStopped struct{}

// DMLChunkFailed reports that the job was transitioned to FAILED on 0x2a.
type DMLChunkFailed struct {
	Reason reasons.Error
}

// DMLChunkBackgroundPaused reports that BackgroundPaused is enabled.
type DMLChunkBackgroundPaused struct{}

// DMLChunkNotLeader reports that the shard is not currently leading.
type DMLChunkNotLeader struct{}

func (DMLChunkAdvanced) dmlChunkOutcome()         {}
func (DMLChunkConflict) dmlChunkOutcome()         {}
func (DMLChunkTooLarge) dmlChunkOutcome()         {}
func (DMLChunkStopped) dmlChunkOutcome()          {}
func (DMLChunkFailed) dmlChunkOutcome()           {}
func (DMLChunkBackgroundPaused) dmlChunkOutcome() {}
func (DMLChunkNotLeader) dmlChunkOutcome()        {}

// ListShardActiveDMLJobs returns all RUNNING single-partition DML jobs (0x2a)
// on shardID, sorted by (TableID, JobID), reading locally applied state
// without opening a foreground snapshot.
func (c *JobCoordinator) ListShardActiveDMLJobs(_ context.Context, shardID ids.ShardID) ([]ActiveDMLTask, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	v, err := p.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	var out []ActiveDMLTask
	scanErr := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		ktn, jid, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return derr
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		if rec.State() != jobfmt.JobStateRunning {
			return nil
		}
		dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
		if !isDML {
			return nil
		}
		tnOpt := opt.None[keyspace.Tenant]()
		if ktn.HasTenant() {
			tnOpt = opt.Some(ktn)
		}
		out = append(out, ActiveDMLTask{
			TableID: dmlSpec.TargetTableID,
			JobID:   jid,
			Tenant:  tnOpt,
			StopSeq: rec.StopSeq,
		})
		return nil
	})
	if cerr := v.Close(); cerr != nil {
		return nil, errors.Join(scanErr, cerr)
	}
	if scanErr != nil {
		return nil, scanErr
	}
	slices.SortFunc(out, func(a, b ActiveDMLTask) int {
		if n := cmp.Compare(a.TableID, b.TableID); n != 0 {
			return n
		}
		return a.JobID.Compare(b.JobID)
	})
	return out, nil
}

// ExecuteDMLChunk executes at most one primary-key-ordered chunk of task on
// shardID. On terminal SUCCEEDED it atomically deletes 0x2a and 0x2b(0x01,0x02),
// retains 0x2b(0x03), writes the SUCCEEDED summary to 0x28 (Tenant Shard) or
// 0x06 (Global Shard), emits job_state_changed, and releases 0x29 when 1->0.
// On DISK_FULL, TENANT_FENCED, revoked privilege, or domain error it
// transitions 0x2a to FAILED with StopSeq++.
func (c *JobCoordinator) ExecuteDMLChunk(ctx context.Context, shardID ids.ShardID, task ActiveDMLTask, maxRows int) (out DMLChunkOutcome, retErr error) {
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
		return c.failDMLJob(ctx, p, task, reasons.DiskFull, "disk space is below disk_write_stop_bytes; free disk space before resuming the job")
	}

	ktn := keyspace.NoTenant()
	var tn tenant.Key
	if tk, hasTn := task.Tenant.Get(); hasTn {
		ktn = tk
		idStr, _ := tk.ID()
		var terr error
		tn, terr = tenant.Parse(tk.TypeID(), idStr, "the tenant ID of the DML job")
		if terr != nil {
			return nil, terr
		}
	}
	activeKey, err := keyspace.ActiveDmlJobKey(ktn, task.JobID)
	if err != nil {
		return nil, err
	}
	payloadKey, err := keyspace.JobPayloadKey(ktn, task.JobID)
	if err != nil {
		return nil, err
	}
	cursorKey, err := keyspace.JobRowCursorKey(ktn, task.JobID)
	if err != nil {
		return nil, err
	}

	ss := stmtStatsOf(p)
	chunkStart := ss.startTime()
	s, err := p.sharedRefs.TenantSnapshot(ctx, tn, 0)
	if err != nil {
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	var accum tenantTxAccum
	accum.beginAdmitted(s.LSN(), s.Taken())
	tx := p.newTxWithShared(s, nil, newRequest(ctx, tn))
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

	// Always record Point(0x2a) so concurrent PAUSE/KILL/FENCE/UNFENCE/DROP/PURGE
	// conflicts deterministically at commit time.
	rawActive, foundActive, err := tx.Get(nil, activeKey)
	if err != nil {
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if !foundActive {
		return DMLChunkStopped{}, nil
	}
	rec, err := jobfmt.DecodeJobRecord(rawActive)
	if err != nil {
		return nil, err
	}
	if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != task.StopSeq {
		return DMLChunkStopped{}, nil
	}
	dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
	if !isDML {
		return nil, fmt.Errorf("active DML job %s has spec %T", task.JobID, rec.Spec)
	}

	// Point-read DescriptorKey(T) so concurrent DROP/DMLReservation/alter
	// conflicts deterministically with this chunk.
	rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(dmlSpec.TargetTableID))
	if err != nil {
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if !foundDesc {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table no longer exists")
	}
	desc, err := catalog.DecodeDescriptor(dmlSpec.TargetTableID, rawDesc)
	if err != nil {
		return nil, err
	}
	tbl, isTbl := desc.(*catalog.Table)
	if !isTbl {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table no longer exists")
	}
	if len(tbl.OnDeleteEmits) > 0 {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
	}

	// Fence check: an unbound or superseded-token job for a fenced tenant
	// writes no row and moves to FAILED with TENANT_FENCED.
	var fencePre *commitrequest.FencePrecondition
	if sc, isSingle := dmlSpec.Scope.(jobfmt.DMLSingleTenant); isSingle {
		var tok fencetoken.Digest
		if bound, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound {
			tok = fencetoken.DigestFromSum(bound.FenceTokenSHA256)
		}
		pre := commitrequest.FencePrecondition{Token: tok}
		fencePre = &pre
		cur, fenced, ferr := interactive.FenceAt(tx.Lookup, tn)
		if ferr != nil {
			return classifyDMLChunkErr(ctx, c, p, task, ferr, maxRows)
		}
		if _, derr := commitrequest.DecideFence(cur, fenced, pre, commitrequest.FenceTransition{}); derr != nil {
			_ = closeTx()
			fe := p.fenceError(tn, derr)
			return c.failDMLJob(ctx, p, task, reasons.TenantFenced, fe.Error())
		}
	}

	// Read 0x2b(0x01) payload and optional 0x2b(0x02) cursor.
	rawPayload, foundPayload, err := tx.Get(nil, payloadKey)
	if err != nil {
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if !foundPayload {
		return DMLChunkStopped{}, nil
	}
	payload, err := jobfmt.DecodeDMLExecPayload(rawPayload)
	if err != nil {
		return nil, err
	}
	var processedRows uint64
	afterPK := opt.None[[]byte]()
	rawCursor, foundCursor, err := tx.Get(nil, cursorKey)
	if err != nil {
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if foundCursor {
		cur, derr := jobfmt.DecodeJobRowCursor(rawCursor)
		if derr != nil {
			return nil, derr
		}
		processedRows = cur.ProcessedRows
		afterPK = opt.Some(cur.PrimaryKey)
	}

	chunkParams, err := decodeDMLJobParams(payload.Params)
	if err != nil {
		return nil, err
	}
	parsed, err := parse(payload.RawSQL, statements.RpcExecuteTx, tn, chunkParams, false)
	if err != nil {
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	cp, err := p.plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tn)}, nil)
	if err != nil {
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	// Verify every resolved table ID matches registration so a rename-and-recreate
	// swap can never redirect reads or writes onto an unrelated table.
	boundTargetID, boundRefIDs, idErr := dmlJobTableIDs(cp.Bound.Plan)
	if idErr != nil {
		_ = closeTx()
		return nil, idErr
	}
	if boundTargetID != dmlSpec.TargetTableID {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table identity changed since job registration")
	}
	if !slices.Equal(boundRefIDs, payload.ReferencedTableIDs) {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "referenced table identity changed since job registration")
	}
	// Privilege re-check against live Meta AuthSnapshot: every privilege required
	// by the bound statement (including SELECT on target, subquery, WITH, and LINK
	// tables), DML + JOB on target table, and ANY TENANT iff CredentialTenantBound
	// is false.
	allowed, privErr := c.checkDMLJobPrivilege(ctx, dmlSpec, rec.Owner, cp.Bound.Privileges)
	if privErr != nil {
		return classifyDMLChunkErr(ctx, c, p, task, privErr, maxRows)
	}
	if !allowed {
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.PermissionDenied, "job owner no longer holds required privileges")
	}
	pv, err := boundParamValues(chunkParams)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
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
		accum.finish(p.stats, tn, false)
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}

	nextProcessed := processedRows + chunkRes.ProcessedRows
	var (
		termKey  []byte
		finished = chunkRes.ReachedEnd
	)
	if finished {
		if err := tx.Delete(activeKey); err != nil {
			accum.finish(p.stats, tn, false)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
		if err := tx.Delete(payloadKey); err != nil {
			accum.finish(p.stats, tn, false)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
		if foundCursor {
			if err := tx.Delete(cursorKey); err != nil {
				accum.finish(p.stats, tn, false)
				return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
			}
		}
		if ktn.HasTenant() {
			termKey, err = keyspace.TenantJobKey(ktn, task.JobID)
		} else {
			termKey = keyspace.JobKey(task.JobID)
		}
		if err != nil {
			return nil, err
		}
		rec.ProcessedRows = nextProcessed
		rec.Status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(math.MaxInt64)}
		placeholder, eerr := jobfmt.EncodeJobRecord(rec)
		if eerr != nil {
			return nil, eerr
		}
		if err := tx.Put(termKey, placeholder); err != nil {
			accum.finish(p.stats, tn, false)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	} else {
		pk, hasPK := chunkRes.LastPK.Get()
		if !hasPK {
			return nil, dberr.Internal(errors.New("non-terminal DML chunk returned no primary key cursor"))
		}
		encodedCur, eerr := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
			StopSeq:       rec.StopSeq,
			ProcessedRows: nextProcessed,
			PrimaryKey:    pk,
		})
		if eerr != nil {
			return nil, eerr
		}
		if err := tx.Put(cursorKey, encodedCur); err != nil {
			accum.finish(p.stats, tn, false)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	}

	req, failure, err := tx.Request()
	if err != nil {
		accum.finish(p.stats, tn, false)
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if failure != nil {
		accum.finish(p.stats, tn, false)
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, failure, maxRows)
	}
	req.Tenant = sharedrefs.RefTenant(tn)
	req.FencePrecondition = fencePre
	req.DiskFullPolicy = commitrequest.DiskFullRejectClient
	if finished {
		recCopy := rec
		prev := req.Finalize
		req.Finalize = func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
			var more []logentry.Mutation
			if prev != nil {
				var ferr error
				if more, ferr = prev(f); ferr != nil {
					return nil, ferr
				}
			}
			recCopy.Status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicrosOf(f.CommitTime)}
			encoded, eerr := jobfmt.EncodeJobRecord(recCopy)
			if eerr != nil {
				return nil, eerr
			}
			return append(more, logentry.TablePut{Key: termKey, Value: encoded}), nil
		}
	}
	if p.holdsShared() {
		if err := ComputeSharedDataDelta(&req, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			accum.finish(p.stats, tn, false)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	}
	txAcct := tx.Account()
	if err := closeTx(); err != nil {
		return nil, err
	}

	ans, err := p.adj.Commit(ctx, req)
	if err != nil {
		accum.finish(p.stats, tn, false)
		if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
			fe := p.fenceError(tn, err)
			return c.failDMLJob(ctx, p, task, reasons.TenantFenced, fe.Error())
		}
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	switch ans.Kind {
	case commitrequest.Aborted:
		accum.addConflict()
		accum.finish(p.stats, tn, false)
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.BuildAgain:
		accum.addConflict()
		accum.finish(p.stats, tn, false)
		return DMLChunkConflict{LastLSN: ans.Catalog}, nil
	case commitrequest.Unknown:
		accum.finish(p.stats, tn, false)
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.Committed:
		accum.setCommitted(commitResult{
			commitTime: ans.CommitTime,
			writeBytes: uint64(max(0, txAcct.Writes())),
		})
		accum.finish(p.stats, tn, true)
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return nil, err
		}
		if finished {
			emitJobStateChanged(ctx, p.logger, task.JobID, jobfmt.JobKindDML, jobfmt.JobStateSucceeded)
			if p.leases != nil {
				if lerr := p.leases.ReleaseJob(context.WithoutCancel(ctx), task.JobID, []ids.ObjectID{dmlSpec.TargetTableID}, nil); lerr != nil && p.logger != nil {
					p.logger.Debug(ctx, "table job lease release failed after DML job completion",
						slog.Any("job_id", dberr.IdentOf(task.JobID)),
						slog.Any("error", leaseSyncErrMsg(lerr)))
				}
			}
		}
		return DMLChunkAdvanced{ProcessedRows: nextProcessed, Done: finished}, nil
	default:
		accum.finish(p.stats, tn, false)
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	}
}

func (c *JobCoordinator) checkDMLJobPrivilege(ctx context.Context, spec jobfmt.DMLJobSpec, owner jobfmt.JobOwner, boundPrivs []authz.RequiredPrivilege) (allowed bool, retErr error) {
	meta := c.meta
	if meta == nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the meta shard leader is unavailable")
	}
	s, err := meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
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
	if sc, isSingle := spec.Scope.(jobfmt.DMLSingleTenant); isSingle && !sc.CredentialTenantBound {
		if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{
			Privilege: authz.PrivAnyTenant,
			Target:    authz.TenantTypeTarget(sc.Tenant.TypeID),
		}) {
			return false, nil
		}
	}
	d, found, err := s.Catalog().Reader(s.Get).Descriptor(spec.TargetTableID)
	if err != nil || !found {
		return false, err
	}
	_, isTbl := d.(*catalog.Table)
	if !isTbl {
		return false, nil
	}
	nsID, hasNS := spec.TargetNamespaceID.Get()
	if !hasNS {
		return false, nil
	}
	schemaName, objName, _, ok, err := catalog.NewNameCache(s.Scan).Object(nsID, spec.TargetTableID, catalog.KindTable)
	if err != nil || !ok {
		return false, err
	}
	target := authz.TableTarget(schemaName, objName)
	dmlPriv := authz.PrivUpdate
	if _, isDel := spec.Statement.(jobfmt.DMLDelete); isDel {
		dmlPriv = authz.PrivDelete
	}
	if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: dmlPriv, Target: target}) {
		return false, nil
	}
	if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivJob, Target: target}) {
		return false, nil
	}
	for _, req := range boundPrivs {
		lookupReq := req
		lookupReq.LinkPath = opt.None[authz.LinkPath]()
		if !authSnap.HasRolesPrivilege(roles, lookupReq) {
			return false, nil
		}
	}
	return true, nil
}

type dmlChunkErrClass uint8

const (
	dmlChunkErrPermanent dmlChunkErrClass = iota
	dmlChunkErrNotLeader
	dmlChunkErrConflict
	dmlChunkErrTooLarge
	dmlChunkErrSizeLimit
)

var dmlChunkErrClasses = reasons.NewTable(reasons.Cases[dmlChunkErrClass]{
	TxConflict:            dmlChunkErrConflict,
	LeaderUnavailable:     dmlChunkErrNotLeader,
	IssuerKeysUnavailable: dmlChunkErrPermanent,
	CommitResultUnknown:   dmlChunkErrConflict,
	QueryKilled:           dmlChunkErrPermanent,
	AssertionFailed:       dmlChunkErrPermanent,
	ReceiptInvalid:        dmlChunkErrPermanent,
	WatermarkInvalid:      dmlChunkErrPermanent,
	IdempotencyKeyReused:  dmlChunkErrPermanent,
	CheckViolation:        dmlChunkErrPermanent,
	NotNullViolation:      dmlChunkErrPermanent,
	ReferenceViolation:    dmlChunkErrPermanent,
	DependentsExist:       dmlChunkErrPermanent,
	JobInProgress:         dmlChunkErrPermanent,
	InvalidState:          dmlChunkErrPermanent,
	TenantNotDrained:      dmlChunkErrPermanent,
	TenantFenced:          dmlChunkErrPermanent,
	UniqueViolation:       dmlChunkErrPermanent,
	NamedEventExists:      dmlChunkErrPermanent,
	ObjectAlreadyExists:   dmlChunkErrPermanent,
	ObjectNotFound:        dmlChunkErrPermanent,
	SqlSyntax:             dmlChunkErrPermanent,
	TypeMismatch:          dmlChunkErrPermanent,
	TenantMismatch:        dmlChunkErrPermanent,
	InvalidRequest:        dmlChunkErrPermanent,
	InvalidValue:          dmlChunkErrPermanent,
	ValueOutOfRange:       dmlChunkErrPermanent,
	DivisionByZero:        dmlChunkErrPermanent,
	BufferFull:            dmlChunkErrConflict,
	TenantQuotaExceeded:   dmlChunkErrConflict,
	DiskFull:              dmlChunkErrPermanent,
	TxTooLarge:            dmlChunkErrTooLarge,
	SnapshotExpired:       dmlChunkErrConflict,
	SizeLimitExceeded:     dmlChunkErrSizeLimit,
	ServerBusy:            dmlChunkErrConflict,
	DeadlineExceeded:      dmlChunkErrPermanent,
	Cancelled:             dmlChunkErrPermanent,
	PermissionDenied:      dmlChunkErrPermanent,
	Unauthenticated:       dmlChunkErrPermanent,
	Unimplemented:         dmlChunkErrPermanent,
	Internal:              dmlChunkErrPermanent,
})

func classifyDMLChunkErr(ctx context.Context, c *JobCoordinator, p *Processor, task ActiveDMLTask, err error, maxRows int) (DMLChunkOutcome, error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	if isLeaderLost(err) {
		return DMLChunkNotLeader{}, nil
	}
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return DMLChunkConflict{}, nil
	}
	if cf, isConflict := errors.AsType[conflictError](err); isConflict {
		return DMLChunkConflict{LastLSN: cf.last}, nil
	}
	if _, defChanged := errors.AsType[txn.DefinitionChanged](err); defChanged {
		return DMLChunkConflict{}, nil
	}
	if de, isDB := errors.AsType[*dberr.Error](err); isDB {
		switch dmlChunkErrClasses.Get(de.Reason()) {
		case dmlChunkErrNotLeader:
			return DMLChunkNotLeader{}, nil
		case dmlChunkErrConflict:
			return DMLChunkConflict{}, nil
		case dmlChunkErrTooLarge:
			if maxRows > 1 {
				return DMLChunkTooLarge{}, nil
			}
			return c.failDMLJob(ctx, p, task, de.Reason(), de.Error())
		case dmlChunkErrSizeLimit:
			if lim, ok := de.Value(reasons.MetadataLimit); ok && lim == "statement_memory" && maxRows > 1 {
				return DMLChunkTooLarge{}, nil
			}
			return c.failDMLJob(ctx, p, task, de.Reason(), de.Error())
		case dmlChunkErrPermanent:
			return c.failDMLJob(ctx, p, task, de.Reason(), de.Error())
		}
	}
	return nil, err
}

func (c *JobCoordinator) failDMLJob(ctx context.Context, p *Processor, task ActiveDMLTask, reason reasons.Error, message string) (DMLChunkOutcome, error) {
	ktn := keyspace.NoTenant()
	if tk, hasTn := task.Tenant.Get(); hasTn {
		ktn = tk
	}
	activeKey, err := keyspace.ActiveDmlJobKey(ktn, task.JobID)
	if err != nil {
		return nil, err
	}
	cursorKey, err := keyspace.JobRowCursorKey(ktn, task.JobID)
	if err != nil {
		return nil, err
	}
	var seen logentry.LSN
	for {
		s, serr := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
		if serr != nil {
			if isLeaderLost(serr) {
				return DMLChunkNotLeader{}, nil
			}
			return nil, serr
		}
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		raw, found, gerr := tx.Get(nil, activeKey)
		if gerr != nil {
			return nil, abort(tx, gerr)
		}
		if !found {
			return DMLChunkStopped{}, tx.Close()
		}
		rec, derr := jobfmt.DecodeJobRecord(raw)
		if derr != nil {
			return nil, abort(tx, derr)
		}
		if rec.State() != jobfmt.JobStateRunning || rec.StopSeq != task.StopSeq {
			return DMLChunkStopped{}, tx.Close()
		}
		if rawCur, hasCur, cerr := tx.Get(nil, cursorKey); cerr != nil {
			return nil, abort(tx, cerr)
		} else if hasCur {
			cur, decErr := jobfmt.DecodeJobRowCursor(rawCur)
			if decErr != nil {
				return nil, abort(tx, decErr)
			}
			rec.ProcessedRows = cur.ProcessedRows
		}
		if rec.StopSeq < math.MaxUint64 {
			rec.StopSeq++
		}
		safeMsg := truncateUTF8(message, jobfmt.MaxFailureMessageBytes)
		if safeMsg == "" {
			safeMsg = "job failed"
		}
		storedReason := reason
		if storedReason != (reasons.Error{}) && storedReason.Reason() == "" {
			storedReason = reasons.Error{}
		}
		rec.Status = jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: storedReason, Message: safeMsg},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
		}
		encoded, eerr := jobfmt.EncodeJobRecord(rec)
		if eerr != nil {
			return nil, abort(tx, eerr)
		}
		if perr := tx.Put(activeKey, encoded); perr != nil {
			return nil, abort(tx, perr)
		}
		_, cerr := p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, jobFailedEvent{id: task.JobID, kind: jobfmt.JobKindDML})
		if cf, isConflict := errors.AsType[conflictError](cerr); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if cerr != nil {
			if isLeaderLost(cerr) {
				return DMLChunkNotLeader{}, nil
			}
			return nil, cerr
		}
		return DMLChunkFailed{Reason: reason}, nil
	}
}
