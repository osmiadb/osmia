package jobrunner

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Next{}, nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err == nil && !paused {
		paused, err = cfg.IsShardBackgroundPaused(ctx, w.shardID)
	}
	if err != nil {
		if isLeaderLost(err) {
			if cfg.ShardLeading(w.shardID) {
				return background.Next{After: retryInterval}, nil
			}
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Next{}, nil
	}
	if w.sweepNeeded.Swap(false) {
		swept, err := cfg.SweepOrphanProgress(ctx, w.shardID)
		if err != nil {
			w.sweepNeeded.Store(true)
			if isLeaderLost(err) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
		if !swept.IsSome() {
			w.sweepNeeded.Store(true)
			return background.Next{After: retryInterval}, nil
		}
	}
	var dmlTasks []queryprocessor.ActiveDMLTask
	if cfg.ListShardActiveDMLJobs != nil {
		dmlTasks, err = cfg.ListShardActiveDMLJobs(ctx, w.shardID)
		if err != nil {
			if isLeaderLost(err) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
	}
	var crossTasks []queryprocessor.CrossTenantDMLTask
	if cfg.ListShardCrossTenantDMLJobs != nil {
		crossTasks, err = cfg.ListShardCrossTenantDMLJobs(ctx, w.shardID)
		if err != nil {
			if isLeaderLost(err) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
	}
	if cfg.IsDiskFull() {
		if len(dmlTasks) > 0 && cfg.ExecuteDMLChunk != nil {
			w.mu.Lock()
			task := pickDMLRoundRobin(dmlTasks, w.lastDML)
			w.mu.Unlock()
			return r.runDMLTask(ctx, cfg, w, task, len(dmlTasks) > 1 || len(crossTasks) > 0)
		}
		if len(crossTasks) > 0 && cfg.ExecuteCrossTenantDMLChunk != nil {
			w.mu.Lock()
			task := pickCrossDMLRoundRobin(crossTasks, w.lastCrossDML)
			w.mu.Unlock()
			return r.runCrossTenantDMLTask(ctx, cfg, w, task, len(crossTasks) > 1)
		}
		return background.Next{After: diskFullWaitInterval}, nil
	}
	tasks, err := cfg.ListShardPendingDDL(ctx, w.shardID)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	if len(tasks) == 0 && len(dmlTasks) == 0 && len(crossTasks) == 0 {
		return background.Next{}, nil
	}

	w.mu.Lock()
	if cfg.ForegroundCount(w.shardID) > 0 && w.consecutiveYields < maxConsecutiveYields {
		w.consecutiveYields++
		w.mu.Unlock()
		return background.Next{After: foregroundYieldInterval}, nil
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
		if cand == pickDDL && len(tasks) > 0 {
			chosen = pickDDL
			break
		}
		if cand == pickDML && len(dmlTasks) > 0 {
			chosen = pickDML
			break
		}
		if cand == pickCross && len(crossTasks) > 0 {
			chosen = pickCross
			break
		}
	}
	totalOther := len(tasks) + len(dmlTasks) + len(crossTasks) - 1
	switch chosen {
	case pickDML:
		dmlTask := pickDMLRoundRobin(dmlTasks, w.lastDML)
		w.mu.Unlock()
		if cfg.ExecuteDMLChunk == nil {
			return background.Next{}, nil
		}
		return r.runDMLTask(ctx, cfg, w, dmlTask, totalOther > 0)
	case pickCross:
		crossTask := pickCrossDMLRoundRobin(crossTasks, w.lastCrossDML)
		w.mu.Unlock()
		if cfg.ExecuteCrossTenantDMLChunk == nil {
			return background.Next{}, nil
		}
		return r.runCrossTenantDMLTask(ctx, cfg, w, crossTask, totalOther > 0)
	}
	task := pickRoundRobin(tasks, w.last)
	maxRows := w.chunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.BackfillMaxRows
	}
	useAlone := w.singleConflicts[task.JobID] >= aloneConflictThreshold
	w.mu.Unlock()

	metaJobs, err := cfg.ListActiveMetaDDLJobs(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	i := slices.IndexFunc(metaJobs, func(j queryprocessor.MetaDDLJob) bool { return j.Record.ID == task.JobID })
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
	if i < 0 || (!ignoreStopFence && (metaJobs[i].Record.State().IsTerminal(metaJobs[i].Record.Spec.Kind()) || metaJobs[i].Record.State() == jobfmt.JobStatePaused)) {
		w.advance(task)
		r.WakeMeta()
		return background.Next{After: retryInterval}, nil
	}
	job := metaJobs[i]

	chunkCtx, doneChunk := r.chunks.begin(ctx, task.JobID, opt.None[keyspace.Tenant](), task.Expected.StopSeq)
	outcome, err := cfg.ExecuteDDLChunk(chunkCtx, w.shardID, task, job.Record.Owner, maxRows, useAlone)
	doneChunk()
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			w.advance(task)
			w.clearJob(task.JobID)
			return background.Next{More: true}, nil
		}
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		w.advance(task)
		cfg.ReportChunkError(ctx, w.shardID, task.JobID, err)
		return background.Next{After: retryInterval}, nil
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
		if out.Done {
			r.WakeMeta()
			if len(tasks) == 1 && len(dmlTasks) == 0 && len(crossTasks) == 0 {
				return background.Next{}, nil
			}
		}
		return background.Next{More: true}, nil
	case queryprocessor.ChunkConflict:
		w.mu.Lock()
		if maxRows > 1 {
			w.chunkSizes[task.JobID] = max(1, maxRows/2)
		} else {
			w.singleConflicts[task.JobID]++
		}
		w.mu.Unlock()
		return background.Next{After: conflictBackoffInterval}, nil
	case queryprocessor.ChunkFenceChanged:
		w.advance(task)
		w.clearJob(task.JobID)
		r.WakeMeta()
		return background.Next{After: retryInterval}, nil
	case queryprocessor.ChunkFailed:
		w.advance(task)
		w.clearJob(task.JobID)
		res, ferr := cfg.FailDDLJob(ctx, task.JobID, task.TableID, out.Reason, out.Message)
		if ferr != nil {
			if isLeaderLost(ferr) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
		if res.BackgroundOff || res.Paused {
			return background.Next{}, nil
		}
		r.requestOrphanSweep(job)
		if res.CatalogVersion > 0 {
			if serr := cfg.SyncAllTo(ctx, res.CatalogVersion); serr != nil {
				if isLeaderLost(serr) {
					return background.Next{}, nil
				}
				return background.Next{After: retryInterval}, nil
			}
		}
		r.WakeMeta()
		return background.Next{After: retryInterval}, nil
	case queryprocessor.ChunkDiskFull:
		return background.Next{After: diskFullWaitInterval}, nil
	case queryprocessor.ChunkBackgroundPaused, queryprocessor.ChunkNotLeader:
		return background.Next{}, nil
	default:
		return background.Next{After: retryInterval}, nil
	}
}

func (w *shardWorker) advance(task queryprocessor.PendingDDLTask) {
	w.mu.Lock()
	w.last = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearJob(jobID ids.JobID) {
	w.mu.Lock()
	delete(w.chunkSizes, jobID)
	delete(w.singleConflicts, jobID)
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

func isLeaderLost(err error) bool {
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return de.Reason() == reasons.LeaderUnavailable
	}
	return false
}
