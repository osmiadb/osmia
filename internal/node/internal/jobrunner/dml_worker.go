package jobrunner

import (
	"cmp"
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func (r *Runner) runDMLTask(ctx context.Context, cfg *Config, w *shardWorker, task queryprocessor.ActiveDMLTask, hasMore bool) (background.Next, error) {
	w.mu.Lock()
	maxRows := w.dmlChunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.DMLChunkMaxRows
	}
	w.mu.Unlock()

	// Pass task.Tenant (opt.Some(kt) for single-tenant DML jobs) so
	// StopTenantJobs cancels and drains in-flight chunks on FENCE/PURGE.
	chunkCtx, doneChunk := r.chunks.begin(ctx, task.JobID, task.Tenant, task.StopSeq)
	outcome, err := cfg.ExecuteDMLChunk(chunkCtx, w.shardID, task, maxRows)
	doneChunk()
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			w.advanceDML(task)
			w.clearDMLJob(task.JobID)
			return background.Next{More: true}, nil
		}
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		w.advanceDML(task)
		cfg.ReportChunkError(ctx, w.shardID, task.JobID, err)
		return background.Next{After: retryInterval}, nil
	}
	switch out := outcome.(type) {
	case queryprocessor.DMLChunkAdvanced:
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		if out.Done {
			delete(w.dmlChunkSizes, task.JobID)
		} else {
			w.dmlChunkSizes[task.JobID] = min(queryprocessor.DMLChunkMaxRows, max(maxRows+1, maxRows+min(maxRows/2, 512)))
		}
		w.mu.Unlock()
		if out.Done && !hasMore {
			return background.Next{}, nil
		}
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkConflict:
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.dmlChunkSizes[task.JobID] = max(1, maxRows/2)
		w.mu.Unlock()
		return background.Next{After: conflictBackoffInterval}, nil
	case queryprocessor.DMLChunkTooLarge:
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.dmlChunkSizes[task.JobID] = max(1, maxRows/2)
		w.mu.Unlock()
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkStopped, queryprocessor.DMLChunkFailed:
		w.advanceDML(task)
		w.clearDMLJob(task.JobID)
		if !hasMore {
			return background.Next{}, nil
		}
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkBackgroundPaused:
		return background.Next{}, nil
	case queryprocessor.DMLChunkNotLeader:
		if cfg.ShardLeading(w.shardID) {
			// The Data Shard itself still leads; Meta or a dependency was
			// unavailable, so retry instead of sleeping without a timer.
			return background.Next{After: retryInterval}, nil
		}
		return background.Next{}, nil
	default:
		return background.Next{After: retryInterval}, nil
	}
}

func (w *shardWorker) advanceDML(task queryprocessor.ActiveDMLTask) {
	w.mu.Lock()
	w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearDMLJob(jobID ids.JobID) {
	w.mu.Lock()
	delete(w.dmlChunkSizes, jobID)
	w.mu.Unlock()
}

func pickDMLRoundRobin(tasks []queryprocessor.ActiveDMLTask, last taskCursor) queryprocessor.ActiveDMLTask {
	for _, t := range tasks {
		if n := cmp.Compare(t.TableID, last.tableID); n > 0 || (n == 0 && t.JobID.Compare(last.jobID) > 0) {
			return t
		}
	}
	return tasks[0]
}
