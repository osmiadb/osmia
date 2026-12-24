package jobrunner

import (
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
	task := pickRoundRobin(tasks, w.lastJobID)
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
				r.WakeMeta()
				return background.Next{More: true}, nil
			}
			owner = job.Record.Owner
			found = true
			break
		}
	}
	if !found {
		r.WakeMeta()
		return background.Next{More: true}, nil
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
		w.lastJobID = task.JobID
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
		w.clearJob(task.JobID)
		r.WakeMeta()
		return background.Next{More: true}, nil
	case queryprocessor.ChunkFailed:
		w.clearJob(task.JobID)
		if _, ferr := cfg.FailDDLJob(ctx, task.JobID, task.TableID, out.Reason, out.Message); ferr != nil {
			if isLeaderLost(ferr) {
				return background.Next{}, nil
			}
			return background.Next{After: retryInterval}, nil
		}
		r.WakeMeta()
		return background.Next{More: true}, nil
	case queryprocessor.ChunkDiskFull:
		return background.Next{After: diskFullWaitInterval}, nil
	case queryprocessor.ChunkBackgroundPaused, queryprocessor.ChunkNotLeader:
		return background.Next{}, nil
	default:
		return background.Next{After: retryInterval}, nil
	}
}

func (w *shardWorker) clearJob(jobID ids.JobID) {
	w.mu.Lock()
	delete(w.chunkSizes, jobID)
	delete(w.singleConflicts, jobID)
	w.mu.Unlock()
}

func pickRoundRobin(tasks []queryprocessor.PendingAddIndexTask, lastJobID ids.JobID) queryprocessor.PendingAddIndexTask {
	for _, t := range tasks {
		if t.JobID.Compare(lastJobID) > 0 {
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
