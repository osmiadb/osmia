package jobrunner

import (
	"cmp"
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Next{}, nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	if paused {
		return background.Next{}, nil
	}
	if w.sweepNeeded.Load() {
		if _, err := cfg.SweepOrphanProgress(ctx, w.shardID); err != nil {
			if isLeaderLost(err) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
		w.sweepNeeded.Store(false)
	}
	if cfg.IsDiskFull() {
		return background.Next{After: diskFullWaitInterval}, nil
	}
	tasks, err := cfg.ListShardPendingAddIndex(ctx, w.shardID)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	if len(tasks) == 0 {
		return background.Next{}, nil
	}

	w.mu.Lock()
	if cfg.ForegroundCount(w.shardID) > 0 && w.consecutiveYields < maxConsecutiveYields {
		w.consecutiveYields++
		w.mu.Unlock()
		return background.Next{After: foregroundYieldInterval}, nil
	}
	w.consecutiveYields = 0
	task := pickRoundRobin(tasks, w.last)
	maxRows := w.chunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.BackfillMaxRows
	}
	useAlone := w.singleConflicts[task.JobID] >= aloneConflictThreshold
	w.mu.Unlock()

	metaJobs, err := cfg.ListMetaDDLJobs(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	var owner jobfmt.JobOwner
	found := false
	for _, job := range metaJobs {
		if job.Record.ID == task.JobID {
			if job.Record.State().IsTerminal(job.Record.Spec.Kind()) || job.Record.State() == jobfmt.JobStatePaused {
				w.advance(task)
				r.WakeMeta()
				return background.Next{After: retryInterval}, nil
			}
			owner = job.Record.Owner
			found = true
			break
		}
	}
	if !found {
		w.advance(task)
		r.WakeMeta()
		return background.Next{After: retryInterval}, nil
	}

	outcome, err := cfg.ExecuteAddIndexChunk(ctx, w.shardID, task, owner, maxRows, useAlone)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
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
			if len(tasks) == 1 {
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
		if res.CatalogVersion > 0 {
			if serr := cfg.SyncAllTo(ctx, res.CatalogVersion); serr != nil {
				if isLeaderLost(serr) {
					return background.Next{}, nil
				}
				return background.Next{After: retryInterval}, nil
			}
		}
		w.sweepNeeded.Store(true)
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

func (w *shardWorker) advance(task queryprocessor.PendingAddIndexTask) {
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

func pickRoundRobin(tasks []queryprocessor.PendingAddIndexTask, last taskCursor) queryprocessor.PendingAddIndexTask {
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
