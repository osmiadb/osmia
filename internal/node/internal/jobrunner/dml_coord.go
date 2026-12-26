package jobrunner

import (
	"cmp"
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func (r *Runner) metaDMLStep(ctx context.Context, cfg *Config) (anyActive, anyRetry bool) {
	if cfg.ListActiveMetaDMLJobs == nil || cfg.FinalizeCrossTenantDMLJob == nil {
		return false, false
	}
	jobs, err := cfg.ListActiveMetaDMLJobs(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return false, false
		}
		return false, true
	}
	for _, job := range jobs {
		rec := job.Record
		if rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed {
			continue
		}
		if res, hasRes := job.Reservation.Get(); hasRes && res.Paused {
			continue
		}
		if job.MetaCatalogVersion > 0 {
			if err := cfg.SyncAllTo(ctx, job.MetaCatalogVersion); err != nil {
				if isLeaderLost(err) {
					return false, false
				}
				anyRetry = true
				continue
			}
		}
		owners := r.tenantShardIDs()
		allDone := true
		var totalProcessed uint64
		for _, sid := range owners {
			prog, found, perr := cfg.ReadShardProgress(ctx, sid, job.TenantTypeID, rec.ID)
			if perr != nil {
				if isLeaderLost(perr) {
					return false, false
				}
				allDone = false
				anyRetry = true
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
					if isLeaderLost(uerr) {
						return false, false
					}
					anyRetry = true
				}
			}
			anyActive = true
			continue
		}
		// Fold exact ProcessedRows into Meta 0x06 SUCCEEDED and clear 0x08/0x2b(0x01)
		// strictly BEFORE waking SweepOrphanProgress on the tenant Data Shards.
		res, err := cfg.FinalizeCrossTenantDMLJob(ctx, rec.ID, job.Spec.TargetTableID, totalProcessed)
		if err != nil {
			if isLeaderLost(err) {
				return false, false
			}
			anyRetry = true
			continue
		}
		if res.BackgroundOff || res.Paused || res.NotFound {
			continue
		}
		for _, sid := range owners {
			r.WakeShard(sid, true)
		}
		if res.CatalogVersion > 0 {
			if err := cfg.SyncAllTo(ctx, res.CatalogVersion); err != nil {
				if isLeaderLost(err) {
					return false, false
				}
				anyRetry = true
				continue
			}
		}
	}
	return anyActive, anyRetry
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

func (r *Runner) runCrossTenantDMLTask(ctx context.Context, cfg *Config, w *shardWorker, task queryprocessor.CrossTenantDMLTask, hasMore bool) (background.Next, error) {
	w.mu.Lock()
	maxRows := w.crossDMLChunkSizes[task.JobID]
	if maxRows <= 0 {
		maxRows = queryprocessor.DMLChunkMaxRows
	}
	w.mu.Unlock()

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
		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			w.advanceCrossDML(task)
			w.clearCrossDMLJob(task.JobID)
			return background.Next{More: true}, nil
		}
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		w.advanceCrossDML(task)
		cfg.ReportChunkError(ctx, w.shardID, task.JobID, err)
		return background.Next{After: retryInterval}, nil
	}
	switch out := outcome.(type) {
	case queryprocessor.DMLChunkAdvanced:
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		if out.Done {
			delete(w.crossDMLChunkSizes, task.JobID)
		} else {
			w.crossDMLChunkSizes[task.JobID] = min(queryprocessor.DMLChunkMaxRows, max(maxRows+1, maxRows+min(maxRows/2, 512)))
		}
		w.mu.Unlock()
		r.WakeMeta()
		if out.Done && !hasMore {
			return background.Next{}, nil
		}
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkConflict:
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.crossDMLChunkSizes[task.JobID] = max(1, maxRows/2)
		w.mu.Unlock()
		return background.Next{After: conflictBackoffInterval}, nil
	case queryprocessor.DMLChunkTooLarge:
		w.mu.Lock()
		w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
		w.crossDMLChunkSizes[task.JobID] = max(1, maxRows/2)
		w.mu.Unlock()
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkStopped, queryprocessor.DMLChunkFailed:
		w.advanceCrossDML(task)
		w.clearCrossDMLJob(task.JobID)
		r.WakeMeta()
		if !hasMore {
			return background.Next{}, nil
		}
		return background.Next{More: true}, nil
	case queryprocessor.DMLChunkBackgroundPaused:
		return background.Next{}, nil
	case queryprocessor.DMLChunkNotLeader:
		if cfg.ShardLeading(w.shardID) {
			return background.Next{After: retryInterval}, nil
		}
		return background.Next{}, nil
	default:
		return background.Next{After: retryInterval}, nil
	}
}

func (w *shardWorker) advanceCrossDML(task queryprocessor.CrossTenantDMLTask) {
	w.mu.Lock()
	w.lastCrossDML = taskCursor{tableID: task.TableID, jobID: task.JobID}
	w.mu.Unlock()
}

func (w *shardWorker) clearCrossDMLJob(jobID ids.JobID) {
	w.mu.Lock()
	delete(w.crossDMLChunkSizes, jobID)
	w.mu.Unlock()
}

func pickCrossDMLRoundRobin(tasks []queryprocessor.CrossTenantDMLTask, last taskCursor) queryprocessor.CrossTenantDMLTask {
	for _, t := range tasks {
		if n := cmp.Compare(t.TableID, last.tableID); n > 0 || (n == 0 && t.JobID.Compare(last.jobID) > 0) {
			return t
		}
	}
	return tasks[0]
}
