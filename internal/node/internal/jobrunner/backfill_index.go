package jobrunner

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	now := r.executor.Elapsed()
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Idle(), nil
	}
	gen := w.scope.gen()
	if !w.scope.due(pauseBackoff{}, now) {
		return w.scope.nextIdle(now), nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err == nil && !paused {
		paused, err = cfg.IsShardBackgroundPaused(ctx, w.shardID)
	}
	if err != nil {
		_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, pauseBackoff{}, "IsBackgroundPaused", opt.None[ids.JobID](), err, false, true)
		if action == errStop {
			return next, stopErr
		}
		return w.scope.nextIdle(now), nil
	}
	w.scope.clear(gen, pauseBackoff{})
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Idle(), nil
	}

	if w.scope.due(settlementBackoff{}, now) {
		stillOwed, settledPaused, serr := cfg.SettleShardTableJobLeases(ctx, w.shardID)
		switch {
		case serr != nil:
			if settledPaused {
				cl := classifyError(serr, false)
				if cl.sev >= sevDefect {
					return background.Idle(), attachJobID(cl, opt.None[ids.JobID]())
				}
				return background.Idle(), nil
			}
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, settlementBackoff{}, "SettleShardTableJobLeases", opt.None[ids.JobID](), serr, false, true)
			if action == errStop {
				return next, stopErr
			}
		case settledPaused:
			return background.Idle(), nil
		case stillOwed:
			if !w.scope.recordFixed(gen, settlementBackoff{}, retryInterval) {
				return background.Now(), nil
			}
		default:
			w.scope.clear(gen, settlementBackoff{})
		}
	}

	if w.scope.due(sweepBackoff{}, now) && w.sweepNeeded.Swap(false) {
		swept, serr := cfg.SweepOrphanProgress(ctx, w.shardID)
		if serr != nil {
			w.sweepNeeded.Store(true)
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, sweepBackoff{}, "SweepOrphanProgress", opt.None[ids.JobID](), serr, false, true)
			if action == errStop {
				return next, stopErr
			}
		} else if !swept.IsSome() {
			w.sweepNeeded.Store(true)
			if !w.scope.recordExp(ctx, cfg, gen, sweepBackoff{}, "SweepOrphanProgress", opt.None[ids.JobID](), nil, false) {
				return background.Now(), nil
			}
		} else {
			w.scope.clear(gen, sweepBackoff{})
		}
	}

	var (
		catSyncBlocked bool
		stepSyncedVer  logentry.LSN
	)
	if _, next, stopErr, done := w.scope.syncCat(ctx, cfg, gen, 0, opt.None[ids.JobID](), &catSyncBlocked, &stepSyncedVer, now); done {
		return next, stopErr
	}

	var dmlTasks []queryprocessor.ActiveDMLTask
	if w.scope.due(listBackoff{kind: listShardActiveDML}, now) {
		dmlTasks, err = cfg.ListShardActiveDMLJobs(ctx, w.shardID)
		if err != nil {
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, listBackoff{kind: listShardActiveDML}, "ListShardActiveDMLJobs", opt.None[ids.JobID](), err, false, true)
			if action == errStop {
				return next, stopErr
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(dmlTasks))
			for _, t := range dmlTasks {
				keep[t.JobID] = struct{}{}
			}
			w.scope.pruneJobs(gen, listShardActiveDML, keep)
			w.mu.Lock()
			pruneJobMap(w.dmlChunkSizes, keep)
			pruneJobMap(w.dmlSingleConflicts, keep)
			w.mu.Unlock()
		}
	}

	var crossTasks []queryprocessor.CrossTenantDMLTask
	if w.scope.due(listBackoff{kind: listShardCrossDML}, now) {
		crossTasks, err = cfg.ListShardCrossTenantDMLJobs(ctx, w.shardID)
		if err != nil {
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, listBackoff{kind: listShardCrossDML}, "ListShardCrossTenantDMLJobs", opt.None[ids.JobID](), err, false, true)
			if action == errStop {
				return next, stopErr
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(crossTasks))
			for _, t := range crossTasks {
				keep[t.JobID] = struct{}{}
			}
			w.scope.pruneJobs(gen, listShardCrossDML, keep)
			w.mu.Lock()
			pruneJobMap(w.crossDMLChunkSizes, keep)
			pruneJobMap(w.crossDMLSingleConflicts, keep)
			w.mu.Unlock()
		}
	}

	var (
		eligDML   []queryprocessor.ActiveDMLTask
		eligCross []queryprocessor.CrossTenantDMLTask
	)
	w.scope.mu.Lock()
	for _, t := range dmlTasks {
		if w.scope.backoff.due(jobBackoff{kind: listShardActiveDML, ID: t.JobID}, now) {
			eligDML = append(eligDML, t)
		}
	}
	for _, t := range crossTasks {
		if w.scope.backoff.due(jobBackoff{kind: listShardCrossDML, ID: t.JobID}, now) {
			eligCross = append(eligCross, t)
		}
	}
	w.scope.mu.Unlock()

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
		return w.scope.nextAfter(diskFullWaitInterval, now), nil
	}

	var tasks []queryprocessor.PendingDDLTask
	w.scope.mu.Lock()
	ddlListDue := w.scope.backoff.due(listBackoff{kind: listShardPendingDDL}, now)
	metaDDLListDue := w.scope.backoff.due(listBackoff{kind: listMetaDDL}, now)
	w.scope.mu.Unlock()
	if ddlListDue {
		tasks, err = cfg.ListShardPendingDDL(ctx, w.shardID)
		if err != nil {
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, listBackoff{kind: listShardPendingDDL}, "ListShardPendingDDL", opt.None[ids.JobID](), err, false, true)
			if action == errStop {
				return next, stopErr
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(tasks))
			for _, t := range tasks {
				keep[t.JobID] = struct{}{}
			}
			w.scope.pruneJobs(gen, listShardPendingDDL, keep)
			w.mu.Lock()
			pruneJobMap(w.chunkSizes, keep)
			pruneJobMap(w.singleConflicts, keep)
			w.mu.Unlock()
		}
	}

	var eligDDL []queryprocessor.PendingDDLTask
	if metaDDLListDue {
		w.scope.mu.Lock()
		for _, t := range tasks {
			if w.scope.backoff.due(jobBackoff{kind: listShardPendingDDL, ID: t.JobID}, now) {
				eligDDL = append(eligDDL, t)
			}
		}
		w.scope.mu.Unlock()
	}
	if len(eligDDL) == 0 && len(eligDML) == 0 && len(eligCross) == 0 {
		return w.scope.nextIdle(now), nil
	}

	w.mu.Lock()
	if cfg.ForegroundCount(w.shardID) > 0 && w.consecutiveYields < maxConsecutiveYields {
		w.consecutiveYields++
		w.mu.Unlock()
		return w.scope.nextAfter(foregroundYieldInterval, now), nil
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
		return w.scope.nextIdle(now)
	}

	metaJobs, err := cfg.ListActiveMetaDDLJobs(ctx)
	if err != nil {
		_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, listBackoff{kind: listMetaDDL}, "ListActiveMetaDDLJobs", opt.None[ids.JobID](), err, false, true)
		if action == errStop {
			return next, stopErr
		}
		if len(eligDML) > 0 || len(eligCross) > 0 {
			return background.Now(), nil
		}
		return w.scope.nextIdle(now), nil
	}
	w.scope.clear(gen, listBackoff{kind: listMetaDDL})

	i := slices.IndexFunc(metaJobs, func(j queryprocessor.MetaDDLJob) bool { return j.Record.ID == task.JobID })
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
	if i < 0 || (!ignoreStopFence && (metaJobs[i].Record.State().IsTerminal(metaJobs[i].Record.Spec.Kind()) || metaJobs[i].Record.State() == jobfmt.JobStatePaused)) {
		w.advance(task)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ListActiveMetaDDLJobs", jidOpt, nil, false) {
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
		action, next, stopErr := w.scope.handleChunkErr(ctx, chunkCtx, cfg, gen, jb, "ExecuteDDLChunk", task.JobID, err)
		switch action {
		case chunkErrStop:
			w.advance(task)
			w.clearJob(gen, task.JobID)
			return next, stopErr
		case chunkErrReturn:
			return next, stopErr
		case chunkErrRetry:
			w.advance(task)
			return nextOrIdle(), nil
		}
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
		w.mu.Unlock()
		w.scope.clear(gen, jb)
		if out.Done {
			r.WakeMeta()
			if totalOther == 0 {
				return w.scope.nextIdle(now), nil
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
			if !w.scope.recordExp(ctx, cfg, gen, jb, "ChunkConflict", jidOpt, nil, false) {
				return background.Now(), nil
			}
		} else if !w.scope.recordFixed(gen, jb, conflictBackoffInterval) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	case queryprocessor.ChunkFenceChanged:
		w.advance(task)
		w.clearJobSizing(task.JobID)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ChunkFenceChanged", jidOpt, nil, false) {
			return background.Now(), nil
		}
		r.WakeMeta()
		return nextOrIdle(), nil
	case queryprocessor.ChunkFailed:
		w.advance(task)
		w.clearJobSizing(task.JobID)
		res, ferr := cfg.FailDDLJob(ctx, task.JobID, task.TableID, out.Reason, out.Message)
		if ferr != nil {
			_, action, next, stopErr := w.scope.handleErr(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, ferr, false, true)
			if action == errStop {
				return next, stopErr
			}
			return nextOrIdle(), nil
		}
		if res.BackgroundOff {
			return background.Idle(), nil
		}
		if res.Paused {
			if !w.scope.recordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, nil, false) {
				return background.Now(), nil
			}
			return nextOrIdle(), nil
		}
		r.requestOrphanSweep(job)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ChunkFailed", jidOpt, nil, false) {
			return background.Now(), nil
		}
		if res.CatalogVersion > 0 {
			if _, next, stopErr, done := w.scope.syncCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now); done {
				return next, stopErr
			}
		}
		r.WakeMeta()
		return nextOrIdle(), nil
	case queryprocessor.ChunkDiskFull:
		return w.scope.nextAfter(diskFullWaitInterval, now), nil
	case queryprocessor.ChunkBackgroundPaused:
		return background.Idle(), nil
	case queryprocessor.ChunkNotLeader:
		if !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advance(task)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ChunkNotLeader", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	default:
		w.advance(task)
		if !w.scope.recordExp(ctx, cfg, gen, jb, "ExecuteDDLChunk", jidOpt, nil, false) {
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

func (w *shardWorker) clearJobSizing(jobID ids.JobID) {
	w.mu.Lock()
	delete(w.chunkSizes, jobID)
	delete(w.singleConflicts, jobID)
	w.mu.Unlock()
}

func (w *shardWorker) clearJob(gen uint64, jobID ids.JobID) {
	w.clearJobSizing(jobID)
	w.scope.clear(gen, jobBackoff{kind: listShardPendingDDL, ID: jobID})
}

func pickRoundRobin(tasks []queryprocessor.PendingDDLTask, last taskCursor) queryprocessor.PendingDDLTask {
	for _, t := range tasks {
		if n := cmp.Compare(t.TableID, last.tableID); n > 0 || (n == 0 && t.JobID.Compare(last.jobID) > 0) {
			return t
		}
	}
	return tasks[0]
}
