package jobrunner

import (
	"cmp"
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func (r *Runner) metaDMLStep(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	catSyncBlocked *bool,
	stepSyncedVer *logentry.LSN,
	now time.Duration,
) (anyActive, anyDiskFull bool, stopNext background.Next, stopErr error, done bool) {
	if cfg.ListActiveMetaDMLJobs == nil || cfg.FinalizeCrossTenantDMLJob == nil {
		return false, false, background.Next{}, nil, false
	}
	if !r.metaScope.due(listBackoff{kind: listMetaDML}, now) {
		return false, false, background.Next{}, nil, false
	}
	jobs, err := cfg.ListActiveMetaDMLJobs(ctx)
	if err != nil {
		_, action, next, sErr := r.metaScope.handleErr(ctx, cfg, gen, listBackoff{kind: listMetaDML}, "ListActiveMetaDMLJobs", opt.None[ids.JobID](), err, false, true)
		if action == errStop {
			return false, false, next, sErr, true
		}
		return false, action == errDiskFull, background.Next{}, nil, false
	}
	keep := make(map[ids.JobID]struct{}, len(jobs))
	for _, j := range jobs {
		st := j.Record.State()
		if !st.IsTerminal(j.Record.Spec.Kind()) && st != jobfmt.JobStatePaused && st != jobfmt.JobStateFailed {
			keep[j.Record.ID] = struct{}{}
		}
	}
	r.metaScope.pruneJobs(gen, listMetaDML, keep)

	for _, job := range jobs {
		rec := job.Record
		if rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed {
			continue
		}
		if res, hasRes := job.Reservation.Get(); hasRes && res.Paused {
			continue
		}
		jb := jobBackoff{kind: listMetaDML, ID: rec.ID}
		if !r.metaScope.due(jb, now) {
			continue
		}
		jidOpt := opt.Some(rec.ID)
		if job.MetaCatalogVersion > 0 {
			okSync, next, sErr, stop := r.metaScope.syncCat(ctx, cfg, gen, job.MetaCatalogVersion, jidOpt, catSyncBlocked, stepSyncedVer, now)
			if stop {
				return false, false, next, sErr, true
			}
			if !okSync {
				continue
			}
		}
		owners := r.tenantShardIDs()
		allDone := true
		var (
			totalProcessed uint64
			jobCL          classifiedErr
		)
		for _, sid := range owners {
			prog, found, perr := cfg.ReadShardProgress(ctx, sid, job.TenantTypeID, rec.ID)
			if perr != nil {
				cl, action, next, sErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "ReadShardProgress", jidOpt, perr, false, false)
				if action == errStop {
					return false, false, next, sErr, true
				}
				allDone = false
				considerErr(&jobCL, cl)
				continue
			}
			totalProcessed += prog.ProcessedRows
			shardDone := false
			if found {
				if cur, ok := prog.Cursor.(jobfmt.CursorBucketDone); ok && cur.ThroughBucket >= keyspace.BucketCount-1 {
					shardDone = true
				}
			}
			if !shardDone {
				allDone = false
				r.WakeShard(sid, false)
			}
		}
		if !allDone {
			if totalProcessed > rec.ProcessedRows && !cfg.IsDiskFull() {
				if uerr := cfg.UpdateJobProgress(ctx, rec.ID, totalProcessed); uerr != nil {
					cl, action, next, sErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "UpdateJobProgress", jidOpt, uerr, false, false)
					if action == errStop {
						return false, false, next, sErr, true
					}
					considerErr(&jobCL, cl)
				}
			}
			switch jobCL.sev {
			case sevNone:
				r.metaScope.clear(gen, jb)
				anyActive = true
			case sevDiskFull:
				anyDiskFull = true
			case sevLeader, sevRetry, sevJob, sevDefect, sevUnreadable, sevFatal:
				if !r.metaScope.recordExp(ctx, cfg, gen, jb, "metaDMLProgress", jidOpt, jobCL.err, false) {
					return false, false, background.Now(), nil, true
				}
				anyActive = true
			}
			continue
		}
		// Fold exact ProcessedRows into Meta 0x06 SUCCEEDED and clear 0x08/0x2b(0x01)
		// strictly BEFORE waking SweepOrphanProgress on the tenant Data Shards.
		res, err := cfg.FinalizeCrossTenantDMLJob(ctx, rec.ID, job.Spec.TargetTableID, totalProcessed)
		if err != nil {
			cl, action, next, sErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "FinalizeCrossTenantDMLJob", jidOpt, err, false, false)
			switch action {
			case errStop:
				return false, false, next, sErr, true
			case errDiskFull:
				anyDiskFull = true
			case errJob, errRetry:
				if !r.metaScope.recordExp(ctx, cfg, gen, jb, "FinalizeCrossTenantDMLJob", jidOpt, cl.err, false) {
					return false, false, background.Now(), nil, true
				}
			}
			continue
		}
		if res.BackgroundOff {
			return false, false, background.Idle(), nil, true
		}
		if res.Paused {
			continue
		}
		if res.NotFound {
			r.metaScope.clear(gen, jb)
			continue
		}
		for _, sid := range owners {
			r.WakeShard(sid, true)
		}
		if res.CatalogVersion > 0 {
			okSync, next, sErr, stop := r.metaScope.syncCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, catSyncBlocked, stepSyncedVer, now)
			if stop {
				return false, false, next, sErr, true
			}
			if !okSync {
				continue
			}
		}
		if jobCL.sev == sevNone {
			r.metaScope.clear(gen, jb)
		}
	}
	return anyActive, anyDiskFull, background.Next{}, nil, false
}

func (r *Runner) tenantShardIDs() []ids.ShardID {
	if len(r.dataShardIDs) == 1 && r.dataShardIDs[0] == shardmap.GlobalID {
		return []ids.ShardID{shardmap.GlobalID}
	}
	var out []ids.ShardID
	for _, sid := range r.dataShardIDs {
		if sid != shardmap.GlobalID {
			out = append(out, sid)
		}
	}
	return out
}

func (r *Runner) runCrossTenantDMLTask(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	gen uint64,
	task queryprocessor.CrossTenantDMLTask,
	hasOtherEligible bool,
	now time.Duration,
) (background.Next, error) {
	w.mu.Lock()
	maxRows := w.crossDMLChunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.DMLChunkMaxRows
	}
	w.mu.Unlock()

	jb := jobBackoff{kind: listShardCrossDML, ID: task.JobID}
	jidOpt := opt.Some(task.JobID)
	nextOrIdle := func() background.Next {
		if hasOtherEligible {
			return background.Now()
		}
		return w.scope.nextIdle(now)
	}

	chunkCtx, attachTenant, doneChunk := r.chunks.beginWithTenant(ctx, task.JobID, task.StopSeq)
	outcome, err := cfg.ExecuteCrossTenantDMLChunk(chunkCtx, w.shardID, task, maxRows, queryprocessor.CrossTenantChunkHooks{
		AttachTenant: attachTenant,
		BeforeBarrier: func() context.Context {
			doneChunk()
			return ctx
		},
	})
	doneChunk()
	if err != nil {
		next, stopped, done, stopErr := w.scope.handleChunkErr(ctx, chunkCtx, cfg, gen, jb, "ExecuteCrossTenantDMLChunk", task.JobID, err)
		if stopped {
			w.advanceCrossDML(task)
			w.clearCrossDMLJob(gen, task.JobID)
			return next, stopErr
		}
		if done {
			return next, stopErr
		}
		w.advanceCrossDML(task)
		return nextOrIdle(), nil
	}
	switch out := outcome.(type) {
	case queryprocessor.DMLChunkAdvanced:
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		delete(w.crossDMLSingleConflicts, task.JobID)
		if out.Done {
			delete(w.crossDMLChunkSizes, task.JobID)
		} else {
			w.crossDMLChunkSizes[task.JobID] = min(queryprocessor.DMLChunkMaxRows, max(maxRows+1, maxRows+min(maxRows/2, 512)))
		}
		w.mu.Unlock()
		w.scope.clear(gen, jb)
		r.WakeMeta()
		if out.Done && !hasOtherEligible {
			return w.scope.nextIdle(now), nil
		}
		return background.Now(), nil
	case queryprocessor.DMLChunkConflict:
		var escalate bool
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		if maxRows > 1 {
			w.crossDMLChunkSizes[task.JobID] = max(1, maxRows/2)
			w.crossDMLSingleConflicts[task.JobID] = 0
		} else {
			w.crossDMLSingleConflicts[task.JobID]++
			escalate = w.crossDMLSingleConflicts[task.JobID] > aloneConflictThreshold
		}
		w.mu.Unlock()
		if escalate {
			if !w.scope.recordExp(ctx, cfg, gen, jb, "DMLChunkConflict", jidOpt, nil, false) {
				return background.Now(), nil
			}
		} else if !w.scope.recordFixed(gen, jb, conflictBackoffInterval) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	case queryprocessor.DMLChunkTooLarge:
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.crossDMLChunkSizes[task.JobID] = max(1, maxRows/2)
		w.crossDMLSingleConflicts[task.JobID] = 0
		w.mu.Unlock()
		return background.Now(), nil
	case queryprocessor.DMLChunkStopped, queryprocessor.DMLChunkFailed:
		w.advanceCrossDML(task)
		w.clearCrossDMLJob(gen, task.JobID)
		r.WakeMeta()
		return nextOrIdle(), nil
	case queryprocessor.DMLChunkBackgroundPaused:
		return background.Idle(), nil
	case queryprocessor.DMLChunkNotLeader:
		if !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advanceCrossDML(task)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "DMLChunkNotLeader", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	default:
		w.advanceCrossDML(task)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ExecuteCrossTenantDMLChunk", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	}
}

func (w *shardWorker) advanceCrossDML(task queryprocessor.CrossTenantDMLTask) {
	w.mu.Lock()
	w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearCrossDMLJob(gen uint64, jobID ids.JobID) {
	w.mu.Lock()
	delete(w.crossDMLChunkSizes, jobID)
	delete(w.crossDMLSingleConflicts, jobID)
	w.mu.Unlock()
	w.scope.clear(gen, jobBackoff{kind: listShardCrossDML, ID: jobID})
}

func pickCrossDMLRoundRobin(tasks []queryprocessor.CrossTenantDMLTask, last taskCursor) queryprocessor.CrossTenantDMLTask {
	for _, t := range tasks {
		if n := cmp.Compare(t.TableID, last.tableID); n > 0 || (n == 0 && t.JobID.Compare(last.jobID) > 0) {
			return t
		}
	}
	return tasks[0]
}
