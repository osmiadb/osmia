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
	var shared *snapshots.Handle
	if p.sharedRefs.IsTenantShard() {
		rawPrePayload, foundPre, gerr := s.Get(payloadKey)
		if gerr != nil {
			cerr := s.Close()
			out, ferr := classifyDMLChunkErr(ctx, c, p, task, gerr, maxRows)
			return out, errors.Join(ferr, cerr)
		}
		if !foundPre {
			return DMLChunkStopped{}, s.Close()
		}
		prePayload, derr := jobfmt.DecodeDMLExecPayload(rawPrePayload)
		if derr != nil {
			return nil, errors.Join(derr, s.Close())
		}
		preParams, derr := decodeDMLJobParams(prePayload.Params)
		if derr != nil {
			return nil, errors.Join(derr, s.Close())
		}
		preParsed, perr := parse(prePayload.RawSQL, statements.RpcExecuteTx, tn, preParams, false)
		if perr != nil {
			cerr := s.Close()
			out, ferr := classifyDMLChunkErr(ctx, c, p, task, perr, maxRows)
			return out, errors.Join(ferr, cerr)
		}
		s, shared, err = p.sharedRefs.Align(ctx, tn, s, 0, func(sn *snapshots.Handle) (bool, error) {
			return sharedrefs.StmtReferences(preParsed.Statement, sn)
		})
		if err != nil {
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	}
	var accum tenantTxAccum
	accum.beginAdmitted(s.LSN(), s.Taken())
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

	// Always record Point(0x2a) so concurrent PAUSE/KILL/FENCE/UNFENCE/DROP/PURGE
	// conflicts deterministically at commit time.
	rawActive, foundActive, err := tx.Get(nil, activeKey)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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

	// Point-read DescriptorKey for every slot table so concurrent
	// DROP/DMLReservation/alter conflicts deterministically with this chunk.
	slotTables, serr := dmlSpec.SlotTableIDs()
	if serr != nil {
		return nil, dberr.Internal(serr)
	}
	for _, tid := range slotTables {
		rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tid))
		if err != nil {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
		if !foundDesc {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			_ = closeTx()
			if tid == dmlSpec.TargetTableID {
				return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table no longer exists")
			}
			return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "source table no longer exists")
		}
		desc, err := catalog.DecodeDescriptor(tid, rawDesc)
		if err != nil {
			return nil, err
		}
		tbl, isTbl := desc.(*catalog.Table)
		if !isTbl {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			_ = closeTx()
			if tid == dmlSpec.TargetTableID {
				return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table no longer exists")
			}
			return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "source table no longer exists")
		}
		if tid == dmlSpec.TargetTableID && len(tbl.OnDeleteEmits) > 0 {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			_ = closeTx()
			return c.failDMLJob(ctx, p, task, reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
		}
	}

	// Fence check: an unbound or superseded-token job for a fenced tenant
	// writes no row and moves to FAILED with TENANT_FENCED. Both build-time
	// and commit-time TENANT_FENCED rejections happen after beginAdmitted and
	// record TenantTxAborted.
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
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			finishDMLChunkAccum(&accum, p.stats, tn, ferr, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, ferr, maxRows)
		}
		if _, derr := commitrequest.DecideFence(cur, fenced, pre, commitrequest.FenceTransition{}); derr != nil {
			accum.addStep(ss.elapsedSince(chunkStart), nil)
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			_ = closeTx()
			fe := p.fenceError(tn, derr)
			return c.failDMLJob(ctx, p, task, reasons.TenantFenced, fe.Error())
		}
	}

	// Read 0x2b(0x01) payload and optional 0x2b(0x02) cursor.
	rawPayload, foundPayload, err := tx.Get(nil, payloadKey)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	cp, err := p.plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tn)}, nil)
	if err != nil {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		_ = closeTx()
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	// Verify every resolved table ID matches registration so a rename-and-recreate
	// swap can never redirect reads or writes onto an unrelated table.
	boundTargetID, boundSourceID, boundRefIDs, idErr := dmlJobTableIDs(cp.Bound.Plan)
	if idErr != nil {
		_ = closeTx()
		return nil, idErr
	}
	if boundTargetID != dmlSpec.TargetTableID {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "target table identity changed since job registration")
	}
	if boundSourceID != dmlSpecSourceID(dmlSpec) {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "source table identity changed since job registration")
	}
	if !slices.Equal(boundRefIDs, payload.ReferencedTableIDs) {
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		accum.finishOutcome(p.stats, tn, TenantTxAborted)
		_ = closeTx()
		return c.failDMLJob(ctx, p, task, reasons.ObjectNotFound, "referenced table identity changed since job registration")
	}
	// Privilege re-check against live Meta AuthSnapshot: every privilege required
	// by the bound statement (including SELECT on target, subquery, WITH, and LINK
	// tables), DML + JOB on target table, and ANY TENANT iff CredentialTenantBound
	// is false. Privilege checks mirror cross-tenant pre-flight auth: neither a
	// revoked privilege nor a Meta auth lookup error records a tenant transaction
	// outcome.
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
		accum.addStep(ss.elapsedSince(chunkStart), nil)
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
		if err := tx.Delete(payloadKey); err != nil {
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
		if foundCursor {
			if err := tx.Delete(cursorKey); err != nil {
				finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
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
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	}

	req, failure, err := tx.Request()
	if err != nil {
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	if failure != nil {
		finishDMLChunkAccum(&accum, p.stats, tn, failure, maxRows)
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
			finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
			return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
		}
	}
	txAcct := tx.Account()
	if err := closeTx(); err != nil {
		return nil, err
	}

	ans, err := p.adj.Commit(ctx, req)
	if err != nil {
		if _, isFence := errors.AsType[*commitrequest.FenceRejected](err); isFence {
			accum.finishOutcome(p.stats, tn, TenantTxAborted)
			fe := p.fenceError(tn, err)
			return c.failDMLJob(ctx, p, task, reasons.TenantFenced, fe.Error())
		}
		finishDMLChunkAccum(&accum, p.stats, tn, err, maxRows)
		return classifyDMLChunkErr(ctx, c, p, task, err, maxRows)
	}
	switch ans.Kind {
	case commitrequest.Aborted:
		accum.addConflict()
		accum.finishOutcome(p.stats, tn, TenantTxRetry)
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.BuildAgain:
		accum.addConflict()
		accum.finishOutcome(p.stats, tn, TenantTxRetry)
		return DMLChunkConflict{LastLSN: ans.Catalog}, nil
	case commitrequest.Unknown:
		accum.finishOutcome(p.stats, tn, TenantTxRetry)
		return DMLChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.Committed:
		accum.setCommitted(commitResult{
			commitTime: ans.CommitTime,
			writeBytes: uint64(max(0, txAcct.Writes())),
		})
		accum.finishOutcome(p.stats, tn, TenantTxCommitted)
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return nil, err
		}
		if finished {
			emitJobStateChanged(ctx, p.logger, task.JobID, jobfmt.JobKindDML, jobfmt.JobStateSucceeded)
			if p.leases != nil {
				if lerr := p.leases.ReleaseJob(context.WithoutCancel(ctx), task.JobID, slotTables, nil); lerr != nil && p.logger != nil {
					p.logger.Debug(ctx, "table job lease release failed after DML job completion",
						slog.Any("job_id", dberr.IdentOf(task.JobID)),
						slog.Any("error", leaseSyncErrMsg(lerr)))
				}
			}
		}
		return DMLChunkAdvanced{ProcessedRows: nextProcessed, Done: finished}, nil
	default:
		accum.finishOutcome(p.stats, tn, TenantTxRetry)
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
	return checkDMLSlotPrivileges(s, authSnap, roles, spec, boundPrivs)
}

func checkDMLSlotPrivileges(s *snapshots.Handle, authSnap catalog.AuthSnapshot, roles []catalog.RoleIdentity, spec jobfmt.DMLJobSpec, boundPrivs []authz.RequiredPrivilege) (bool, error) {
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
	dmlPriv, perr := dmlJobPrivilege(spec.Statement)
	if perr != nil {
		return false, perr
	}
	if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: dmlPriv, Target: target}) {
		return false, nil
	}
	if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivJob, Target: target}) {
		return false, nil
	}
	if ins, isIns := spec.Statement.(jobfmt.DMLInsertSelect); isIns {
		if ins.HasConflictUpdate && !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivUpdate, Target: target}) {
			return false, nil
		}
		sd, sfound, serr := s.Catalog().Reader(s.Get).Descriptor(ins.Source)
		if serr != nil || !sfound {
			return false, serr
		}
		if _, isSrcTbl := sd.(*catalog.Table); !isSrcTbl {
			return false, nil
		}
		_, srcSchema, srcObj, sok, serr := catalog.Scan(s.Scan).ObjectLocationByID(catalog.KindTable, ins.Source)
		if serr != nil || !sok {
			return false, serr
		}
		srcTarget := authz.TableTarget(srcSchema, srcObj)
		if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: srcTarget}) {
			return false, nil
		}
		if !authSnap.HasRolesPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivJob, Target: srcTarget}) {
			return false, nil
		}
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

type dmlChunkReasonClass uint8

const (
	dmlChunkErrPermanent dmlChunkReasonClass = iota
	dmlChunkErrNotLeader
	dmlChunkErrConflict
	dmlChunkErrTooLarge
	dmlChunkErrSizeLimit
)

var dmlChunkErrClasses = reasons.NewTable(reasons.Cases[dmlChunkReasonClass]{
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
	Unimplemented:         dmlChunkErrPermanent,
	Unauthenticated:       dmlChunkErrPermanent,
	Internal:              dmlChunkErrPermanent,
})

type dmlChunkErrClass uint8

const (
	dmlErrRetryConflict dmlChunkErrClass = iota
	dmlErrRetryNoConflict
	dmlErrTooLarge
	dmlErrNotLeader
	dmlErrInterrupted
	dmlErrPermanent
	dmlErrUnclassified
)

type classifiedDMLErr struct {
	class   dmlChunkErrClass
	lastLSN logentry.LSN
	reason  reasons.Error
	message string
}

func classifyDMLError(err error, maxRows int) classifiedDMLErr {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return classifiedDMLErr{class: dmlErrInterrupted}
	}
	if isLeaderLost(err) {
		return classifiedDMLErr{class: dmlErrNotLeader}
	}
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return classifiedDMLErr{class: dmlErrRetryConflict}
	}
	if cf, isConflict := errors.AsType[conflictError](err); isConflict {
		return classifiedDMLErr{class: dmlErrRetryConflict, lastLSN: cf.last}
	}
	if _, defChanged := errors.AsType[txn.DefinitionChanged](err); defChanged {
		return classifiedDMLErr{class: dmlErrRetryConflict}
	}
	if de, isDB := errors.AsType[*dberr.Error](err); isDB {
		switch dmlChunkErrClasses.Get(de.Reason()) {
		case dmlChunkErrNotLeader:
			return classifiedDMLErr{class: dmlErrNotLeader}
		case dmlChunkErrConflict:
			if de.Reason() == reasons.TxConflict {
				return classifiedDMLErr{class: dmlErrRetryConflict}
			}
			return classifiedDMLErr{class: dmlErrRetryNoConflict}
		case dmlChunkErrTooLarge:
			if maxRows > 1 {
				return classifiedDMLErr{class: dmlErrTooLarge}
			}
			return classifiedDMLErr{class: dmlErrPermanent, reason: de.Reason(), message: de.Error()}
		case dmlChunkErrSizeLimit:
			if lim, ok := de.Value(reasons.MetadataLimit); ok && lim == "statement_memory" && maxRows > 1 {
				return classifiedDMLErr{class: dmlErrTooLarge}
			}
			return classifiedDMLErr{class: dmlErrPermanent, reason: de.Reason(), message: de.Error()}
		case dmlChunkErrPermanent:
			return classifiedDMLErr{class: dmlErrPermanent, reason: de.Reason(), message: de.Error()}
		}
	}
	return classifiedDMLErr{class: dmlErrUnclassified}
}

func dmlChunkStatsOutcome(class dmlChunkErrClass) (opt.Val[TenantTxOutcome], bool) {
	switch class {
	case dmlErrRetryConflict:
		return opt.Some(TenantTxRetry), true
	case dmlErrRetryNoConflict, dmlErrTooLarge, dmlErrNotLeader, dmlErrUnclassified:
		return opt.Some(TenantTxRetry), false
	case dmlErrInterrupted:
		return opt.None[TenantTxOutcome](), false
	case dmlErrPermanent:
		return opt.Some(TenantTxAborted), false
	}
	return opt.None[TenantTxOutcome](), false
}

func finishDMLChunkAccum(accum *tenantTxAccum, rec StatsRecorder, tn tenant.Key, err error, maxRows int) {
	cl := classifyDMLError(err, maxRows)
	outcome, conflict := dmlChunkStatsOutcome(cl.class)
	if conflict {
		accum.addConflict()
	}
	if out, ok := outcome.Get(); ok {
		accum.finishOutcome(rec, tn, out)
	}
}

func classifyDMLChunkErr(ctx context.Context, c *JobCoordinator, p *Processor, task ActiveDMLTask, err error, maxRows int) (DMLChunkOutcome, error) {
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
		return c.failDMLJob(ctx, p, task, cl.reason, cl.message)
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
