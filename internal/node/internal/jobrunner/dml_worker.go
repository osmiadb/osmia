package jobrunner

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func (r *Runner) runDMLTask(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	gen uint64,
	task queryprocessor.ActiveDMLTask,
	hasOtherEligible bool,
	now time.Duration,
) (background.Next, error) {
	w.mu.Lock()
	maxRows := w.dmlChunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.DMLChunkMaxRows
	}
	w.mu.Unlock()

	jb := jobBackoff{kind: listShardActiveDML, ID: task.JobID}
	jidOpt := opt.Some(task.JobID)
	nextOrIdle := func() background.Next {
		if hasOtherEligible {
			return background.Now()
		}
		return r.shardIdle(w, now)
	}

	// Pass task.Tenant (opt.Some(kt) for single-tenant DML jobs) so
	// StopTenantJobs cancels and drains in-flight chunks on FENCE/PURGE.
	chunkCtx, doneChunk := r.chunks.begin(ctx, task.JobID, task.Tenant, task.StopSeq)
	outcome, err := cfg.ExecuteDMLChunk(chunkCtx, w.shardID, task, maxRows)
	doneChunk()
	if err != nil {
		cl := classifyError(err, false)
		if cl.sev >= sevDefect {
			return background.Idle(), attachJobID(cl, jidOpt)
		}
		if errors.Is(context.Cause(chunkCtx), errChunkStopped) {
			w.advanceDML(task)
			w.clearDMLJob(gen, task.JobID)
			return background.Now(), nil
		}
		if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advanceDML(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ExecuteDMLChunk", jidOpt, cl.err, true) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	}
	switch out := outcome.(type) {
	case queryprocessor.DMLChunkAdvanced:
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		delete(w.dmlSingleConflicts, task.JobID)
		if out.Done {
			delete(w.dmlChunkSizes, task.JobID)
		} else {
			w.dmlChunkSizes[task.JobID] = min(queryprocessor.DMLChunkMaxRows, max(maxRows+1, maxRows+min(maxRows/2, 512)))
		}
		w.backoff.clear(gen, jb)
		w.mu.Unlock()
		if out.Done && !hasOtherEligible {
			return r.shardIdle(w, now), nil
		}
		return background.Now(), nil
	case queryprocessor.DMLChunkConflict:
		var escalate bool
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		if maxRows > 1 {
			w.dmlChunkSizes[task.JobID] = max(1, maxRows/2)
			w.dmlSingleConflicts[task.JobID] = 0
		} else {
			w.dmlSingleConflicts[task.JobID]++
			escalate = w.dmlSingleConflicts[task.JobID] > aloneConflictThreshold
		}
		w.mu.Unlock()
		if escalate {
			if !r.shardRecordExp(ctx, cfg, w, gen, jb, "DMLChunkConflict", jidOpt, nil, false) {
				return background.Now(), nil
			}
		} else if !r.shardRecordFixed(w, gen, jb, conflictBackoffInterval) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	case queryprocessor.DMLChunkTooLarge:
		w.mu.Lock()
		w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.dmlChunkSizes[task.JobID] = max(1, maxRows/2)
		w.dmlSingleConflicts[task.JobID] = 0
		w.mu.Unlock()
		return background.Now(), nil
	case queryprocessor.DMLChunkStopped, queryprocessor.DMLChunkFailed:
		w.advanceDML(task)
		w.clearDMLJob(gen, task.JobID)
		return nextOrIdle(), nil
	case queryprocessor.DMLChunkBackgroundPaused:
		return background.Idle(), nil
	case queryprocessor.DMLChunkNotLeader:
		if !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		w.advanceDML(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "DMLChunkNotLeader", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	default:
		w.advanceDML(task)
		if !r.shardRecordExp(ctx, cfg, w, gen, jb, "ExecuteDMLChunk", jidOpt, nil, false) {
			return background.Now(), nil
		}
		return nextOrIdle(), nil
	}
}

func (w *shardWorker) advanceDML(task queryprocessor.ActiveDMLTask) {
	w.mu.Lock()
	w.lastDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearDMLJob(gen uint64, jobID ids.JobID) {
	w.mu.Lock()
	delete(w.dmlChunkSizes, jobID)
	delete(w.dmlSingleConflicts, jobID)
	w.backoff.clear(gen, jobBackoff{kind: listShardActiveDML, ID: jobID})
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
