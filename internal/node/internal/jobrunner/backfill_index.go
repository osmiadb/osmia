package jobrunner

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (r *Runner) handleShardErr(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	gen uint64,
	key backoffKey,
	scope dberr.ConstMsg,
	jobID opt.Val[ids.JobID],
	err error,
) (cl classifiedErr, next background.Next, stopErr error, done bool) {
	cl = classifyError(err, false)
	if cl.sev >= sevDefect {
		return cl, background.Idle(), attachJobID(cl, jobID), true
	}
	if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
		return cl, background.Idle(), nil, true
	}
	if !r.shardRecordExp(ctx, cfg, w, gen, key, scope, jobID, cl.err, false) {
		return cl, background.Now(), nil, true
	}
	return cl, background.Next{}, nil, false
}

func (r *Runner) syncShardCat(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	gen uint64,
	ver logentry.LSN,
	jobID opt.Val[ids.JobID],
	catSyncBlocked *bool,
	stepSyncedVer *logentry.LSN,
	now time.Duration,
) (ok bool, next background.Next, stopErr error, done bool) {
	if ver > 0 && ver <= *stepSyncedVer {
		return true, background.Next{}, nil, false
	}
	w.mu.Lock()
	if ver > 0 {
		w.backoff.raiseCatSync(ver)
	}
	target := w.backoff.pendingCatSyncVer
	stale := w.backoff.gen != gen
	due := w.backoff.due(catSyncBackoff{}, now)
	w.mu.Unlock()
	if stale {
		return false, background.Now(), nil, true
	}
	if target == 0 || target <= *stepSyncedVer {
		return true, background.Next{}, nil, false
	}
	if *catSyncBlocked || !due {
		return false, background.Next{}, nil, false
	}
	if err := cfg.SyncAllTo(ctx, target); err != nil {
		cl := classifyError(err, false)
		if cl.sev >= sevDefect {
			return false, background.Idle(), attachJobID(cl, jobID), true
		}
		if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
			return false, background.Idle(), nil, true
		}
		if !r.shardRecordExp(ctx, cfg, w, gen, catSyncBackoff{}, "SyncAllTo", jobID, cl.err, false) {
			return false, background.Now(), nil, true
		}
		*catSyncBlocked = true
		return false, background.Next{}, nil, false
	}
	w.mu.Lock()
	w.backoff.clearCatSyncIfReached(gen, target)
	w.mu.Unlock()
	*stepSyncedVer = max(*stepSyncedVer, target)
	return true, background.Next{}, nil, false
}

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	now := r.executor.Elapsed()
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Idle(), nil
	}
	w.mu.Lock()
	gen := w.backoff.gen
	pauseDue := w.backoff.due(pauseBackoff{}, now)
	w.mu.Unlock()
	if !pauseDue {
		return r.shardIdle(w, now), nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err == nil && !paused {
		paused, err = cfg.IsShardBackgroundPaused(ctx, w.shardID)
	}
	if err != nil {
		_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, pauseBackoff{}, "IsBackgroundPaused", opt.None[ids.JobID](), err)
		if done {
			return next, stopErr
		}
		return r.shardIdle(w, now), nil
	}
	w.mu.Lock()
	w.backoff.clear(gen, pauseBackoff{})
	w.mu.Unlock()
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Idle(), nil
	}

	w.mu.Lock()
	sweepDue := w.backoff.due(sweepBackoff{}, now)
	w.mu.Unlock()
	if sweepDue && w.sweepNeeded.Swap(false) {
		swept, serr := cfg.SweepOrphanProgress(ctx, w.shardID)
		if serr != nil {
			w.sweepNeeded.Store(true)
			_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, sweepBackoff{}, "SweepOrphanProgress", opt.None[ids.JobID](), serr)
			if done {
				return next, stopErr
			}
		} else if !swept.IsSome() {
			w.sweepNeeded.Store(true)
			if !r.shardRecordExp(ctx, cfg, w, gen, sweepBackoff{}, "SweepOrphanProgress", opt.None[ids.JobID](), nil, false) {
				return background.Now(), nil
			}
		} else {
			w.mu.Lock()
			w.backoff.clear(gen, sweepBackoff{})
			w.mu.Unlock()
		}
	}

	var (
		catSyncBlocked bool
		stepSyncedVer  logentry.LSN
	)
	if _, next, stopErr, done := r.syncShardCat(ctx, cfg, w, gen, 0, opt.None[ids.JobID](), &catSyncBlocked, &stepSyncedVer, now); done {
		return next, stopErr
	}

	var dmlTasks []queryprocessor.ActiveDMLTask
	if cfg.ListShardActiveDMLJobs != nil && cfg.ExecuteDMLChunk != nil {
		w.mu.Lock()
		due := w.backoff.due(listBackoff{kind: listShardActiveDML}, now)
		w.mu.Unlock()
		if due {
			dmlTasks, err = cfg.ListShardActiveDMLJobs(ctx, w.shardID)
			if err != nil {
				_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, listBackoff{kind: listShardActiveDML}, "ListShardActiveDMLJobs", opt.None[ids.JobID](), err)
				if done {
					return next, stopErr
				}
			} else {
				keep := make(map[ids.JobID]struct{}, len(dmlTasks))
				for _, t := range dmlTasks {
					keep[t.JobID] = struct{}{}
				}
				w.mu.Lock()
				w.backoff.clear(gen, listBackoff{kind: listShardActiveDML})
				w.backoff.pruneJobs(gen, listShardActiveDML, keep)
				pruneJobMap(w.dmlChunkSizes, keep)
				pruneJobMap(w.dmlSingleConflicts, keep)
				w.mu.Unlock()
			}
		}
	}

	var crossTasks []queryprocessor.CrossTenantDMLTask
	if cfg.ListShardCrossTenantDMLJobs != nil && cfg.ExecuteCrossTenantDMLChunk != nil {
		w.mu.Lock()
		due := w.backoff.due(listBackoff{kind: listShardCrossDML}, now)
		w.mu.Unlock()
		if due {
			crossTasks, err = cfg.ListShardCrossTenantDMLJobs(ctx, w.shardID)
			if err != nil {
				_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, listBackoff{kind: listShardCrossDML}, "ListShardCrossTenantDMLJobs", opt.None[ids.JobID](), err)
				if done {
					return next, stopErr
				}
			} else {
				keep := make(map[ids.JobID]struct{}, len(crossTasks))
				for _, t := range crossTasks {
					keep[t.JobID] = struct{}{}
				}
				w.mu.Lock()
				w.backoff.clear(gen, listBackoff{kind: listShardCrossDML})
				w.backoff.pruneJobs(gen, listShardCrossDML, keep)
				pruneJobMap(w.crossDMLChunkSizes, keep)
				pruneJobMap(w.crossDMLSingleConflicts, keep)
				w.mu.Unlock()
			}
		}
	}

	var (
		eligDML   []queryprocessor.ActiveDMLTask
		eligCross []queryprocessor.CrossTenantDMLTask
	)
	w.mu.Lock()
	for _, t := range dmlTasks {
		if w.backoff.due(jobBackoff{kind: listShardActiveDML, ID: t.JobID}, now) {
			eligDML = append(eligDML, t)
		}
	}
	for _, t := range crossTasks {
		if w.backoff.due(jobBackoff{kind: listShardCrossDML, ID: t.JobID}, now) {
			eligCross = append(eligCross, t)
		}
	}
	w.mu.Unlock()

	if cfg.IsDiskFull() {
		// Do not list or prune DDL tasks while DISK_FULL skips them.
		if len(eligDML) > 0 {
			w.mu.Lock()
			task := pickDMLRoundRobin(eligDML, w.lastDML)
			w.mu.Unlock()
			return r.runDMLTask(ctx, cfg, w, gen, task, len(eligDML) > 1 || len(eligCross) > 0, now)
		}
		if len(eligCross) > 0 {
			w.mu.Lock()
			task := pickCrossDMLRoundRobin(eligCross, w.lastCrossDML)
			w.mu.Unlock()
			return r.runCrossTenantDMLTask(ctx, cfg, w, gen, task, len(eligCross) > 1, now)
		}
		return r.shardAfter(w, diskFullWaitInterval, now), nil
	}

	var tasks []queryprocessor.PendingDDLTask
	w.mu.Lock()
	ddlListDue := w.backoff.due(listBackoff{kind: listShardPendingDDL}, now)
	metaDDLListDue := w.backoff.due(listBackoff{kind: listMetaDDL}, now)
	w.mu.Unlock()
	if ddlListDue {
		tasks, err = cfg.ListShardPendingDDL(ctx, w.shardID)
		if err != nil {
			_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, listBackoff{kind: listShardPendingDDL}, "ListShardPendingDDL", opt.None[ids.JobID](), err)
			if done {
				return next, stopErr
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(tasks))
			for _, t := range tasks {
				keep[t.JobID] = struct{}{}
			}
			w.mu.Lock()
			w.backoff.clear(gen, listBackoff{kind: listShardPendingDDL})
			w.backoff.pruneJobs(gen, listShardPendingDDL, keep)
			pruneJobMap(w.chunkSizes, keep)
			pruneJobMap(w.singleConflicts, keep)
			w.mu.Unlock()
		}
	}

	var eligDDL []queryprocessor.PendingDDLTask
	if metaDDLListDue {
		w.mu.Lock()
		for _, t := range tasks {
			if w.backoff.due(jobBackoff{kind: listShardPendingDDL, ID: t.JobID}, now) {
				eligDDL = append(eligDDL, t)
			}
		}
		w.mu.Unlock()
	}
	if len(eligDDL) == 0 && len(eligDML) == 0 && len(eligCross) == 0 {
		return r.shardIdle(w, now), nil
	}

	w.mu.Lock()
	if cfg.ForegroundCount(w.shardID) > 0 && w.consecutiveYields < maxConsecutiveYields {
		w.consecutiveYields++
		w.mu.Unlock()
		return r.shardAfter(w, foregroundYieldInterval, now), nil
	}
	w.consecutiveYields = 0
	const (
		pickDDL uint8 = iota
		pickDML
		pickCross
	)
	chosen := pickDDL
	for range uint8(3) {
		cand := w.turnKind % 3
		w.turnKind = (w.turnKind + 1) % 3
		if cand == pickDDL && len(eligDDL) > 0 {
			chosen = pickDDL
			break
		}
		if cand == pickDML && len(eligDML) > 0 {
			chosen = pickDML
			break
		}
		if cand == pickCross && len(eligCross) > 0 {
			chosen = pickCross
			break
		}
	}
	totalOther := len(eligDDL) + len(eligDML) + len(eligCross) - 1
	switch chosen {
	case pickDML:
		dmlTask := pickDMLRoundRobin(eligDML, w.lastDML)
		w.mu.Unlock()
		return r.runDMLTask(ctx, cfg, w, gen, dmlTask, totalOther > 0, now)
	case pickCross:
		crossTask := pickCrossDMLRoundRobin(eligCross, w.lastCrossDML)
		w.mu.Unlock()
		return r.runCrossTenantDMLTask(ctx, cfg, w, gen, crossTask, totalOther > 0, now)
	}
	task := pickRoundRobin(eligDDL, w.last)
	maxRows := w.chunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.BackfillMaxRows
	}
	useAlone := w.singleConflicts[task.JobID] >= aloneConflictThreshold
	w.mu.Unlock()

	jb := jobBackoff{kind: listShardPendingDDL, ID: task.JobID}
	jidOpt := opt.Some(task.JobID)
	nextOrIdle := func() background.Next {
		if totalOther > 0 {
			return background.Now()
		}
		return r.shardIdle(w, now)
	}

	metaJobs, err := cfg.ListActiveMetaDDLJobs(ctx)
	if err != nil {
		_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, listBackoff{kind: listMetaDDL}, "ListActiveMetaDDLJobs", opt.None[ids.JobID](), err)
		if done {
			return next, stopErr
		}
		if len(eligDML) > 0 || len(eligCross) > 0 {
			return background.Now(), nil
		}
		return r.shardIdle(w, now), nil
	}
	w.mu.Lock()
	w.backoff.clear(gen, listBackoff{kind: listMetaDDL})
	w.mu.Unlock()

	i := slices.IndexFunc(metaJobs, func(j queryprocessor.MetaDDLJob) bool { return j.Record.ID == task.JobID })
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
	if i < 0 || (!ignoreStopFence && (metaJobs[i].Record.State().IsTerminal(metaJobs[i].Record.Spec.Kind()) || metaJobs[i].Record.State() == jobfmt.JobStatePaused)) {
		w.advance(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ListActiveMetaDDLJobs", jidOpt, nil, false) {
			return background.Now(), nil
		}
		r.WakeMeta()
		return nextOrIdle(), nil
	}
	job := metaJobs[i]

	chunkCtx, doneChunk := r.chunks.begin(ctx, task.JobID, opt.None[keyspace.Tenant](), task.Expected.StopSeq)
	outcome, err := cfg.ExecuteDDLChunk(chunkCtx, w.shardID, task, job.Record.Owner, maxRows, useAlone)
	doneChunk()
	if err != nil {
		cl := classifyError(err, false)
		if cl.sev >= sevDefect {
			return background.Idle(), attachJobID(cl, jidOpt)
		}
		if errors.Is(context.Cause(chunkCtx), errChunkStopped) {
			w.advance(task)
			w.clearJob(gen, task.JobID)
			return background.Now(), nil
		}
		if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advance(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ExecuteDDLChunk", jidOpt, cl.err, true) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	}
	switch out := outcome.(type) {
	case queryprocessor.ChunkAdvanced:
		w.mu.Lock()
		w.last = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.chunkSizes[task.JobID] = queryprocessor.BackfillMaxRows
		w.singleConflicts[task.JobID] = 0
		if out.Done {
			delete(w.chunkSizes, task.JobID)
			delete(w.singleConflicts, task.JobID)
		}
		w.backoff.clear(gen, jb)
		w.mu.Unlock()
		if out.Done {
			r.WakeMeta()
			if totalOther == 0 {
				return r.shardIdle(w, now), nil
			}
		}
		return background.Now(), nil
	case queryprocessor.ChunkConflict:
		var escalate bool
		w.mu.Lock()
		w.last = taskCursor{tableID: task.TableID, jobID: task.JobID}
		if maxRows > 1 {
			w.chunkSizes[task.JobID] = max(1, maxRows/2)
			w.singleConflicts[task.JobID] = 0
		} else {
			w.singleConflicts[task.JobID]++
			escalate = w.singleConflicts[task.JobID] > aloneConflictThreshold
		}
		w.mu.Unlock()
		if escalate {
			if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ChunkConflict", jidOpt, nil, false) {
				return background.Now(), nil
			}
		} else if !r.shardRecordFixed(w, gen, jb, conflictBackoffInterval) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	case queryprocessor.ChunkFenceChanged:
		w.advance(task)
		w.clearJob(gen, task.JobID)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ChunkFenceChanged", jidOpt, nil, false) {
			return background.Now(), nil
		}
		r.WakeMeta()
		return nextOrIdle(), nil
	case queryprocessor.ChunkFailed:
		w.advance(task)
		w.clearJob(gen, task.JobID)
		res, ferr := cfg.FailDDLJob(ctx, task.JobID, task.TableID, out.Reason, out.Message)
		if ferr != nil {
			_, next, stopErr, done := r.handleShardErr(ctx, cfg, w, gen, jb, "FailDDLJob", jidOpt, ferr)
			if done {
				return next, stopErr
			}
			return nextOrIdle(), nil
		}
		if res.BackgroundOff {
			return background.Idle(), nil
		}
		if res.Paused {
			if !r.shardRecordExp(ctx, cfg, w, gen, jb, "FailDDLJob", jidOpt, nil, false) {
				return background.Now(), nil
			}
			return nextOrIdle(), nil
		}
		r.requestOrphanSweep(job)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ChunkFailed", jidOpt, nil, false) {
			return background.Now(), nil
		}
		if res.CatalogVersion > 0 {
			if _, next, stopErr, done := r.syncShardCat(ctx, cfg, w, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now); done {
				return next, stopErr
			}
		}
		r.WakeMeta()
		return nextOrIdle(), nil
	case queryprocessor.ChunkDiskFull:
		return r.shardAfter(w, diskFullWaitInterval, now), nil
	case queryprocessor.ChunkBackgroundPaused:
		return background.Idle(), nil
	case queryprocessor.ChunkNotLeader:
		if !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advance(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ChunkNotLeader", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	default:
		w.advance(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ExecuteDDLChunk", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	}
}

func pruneJobMap[V any](m map[ids.JobID]V, keep map[ids.JobID]struct{}) {
	maps.DeleteFunc(m, func(id ids.JobID, _ V) bool {
		_, ok := keep[id]
		return !ok
	})
}

func (w *shardWorker) advance(task queryprocessor.PendingDDLTask) {
	w.mu.Lock()
	w.last = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearJob(gen uint64, jobID ids.JobID) {
	w.mu.Lock()
	delete(w.chunkSizes, jobID)
	delete(w.singleConflicts, jobID)
	w.backoff.clear(gen, jobBackoff{kind: listShardPendingDDL, ID: jobID})
	w.mu.Unlock()
}

func pickRoundRobin(tasks []queryprocessor.PendingDDLTask, last taskCursor) queryprocessor.PendingDDLTask {
	for _, t := range tasks {
		if n := cmp.Compare(t.TableID, last.tableID); n > 0 || (n == 0 && t.JobID.Compare(last.jobID) > 0) {
			return t
		}
	}
	return tasks[0]
}
