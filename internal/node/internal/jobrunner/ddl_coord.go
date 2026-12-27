package jobrunner

import (
	"context"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (r *Runner) metaStep(ctx context.Context) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.MetaLeading() {
		return background.Next{}, nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Next{}, nil
	}
	jobs, err := cfg.ListActiveMetaDDLJobs(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return background.Next{}, nil
		}
		return background.Next{After: retryInterval}, nil
	}
	var anyDiskFull, anyActive, anyRetry bool
	for _, job := range jobs {
		rec := job.Record
		if rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused {
			continue
		}
		hdr, hasHdr := job.Header.Get()
		if !hasHdr {
			res, ferr := cfg.FailDDLJob(ctx, rec.ID, job.Spec.TableID, reasons.ObjectNotFound, "target table no longer exists")
			if ferr != nil {
				if isLeaderLost(ferr) {
					return background.Next{}, nil
				}
				anyRetry = true
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				if serr := cfg.SyncAllTo(ctx, res.CatalogVersion); serr != nil {
					if isLeaderLost(serr) {
						return background.Next{}, nil
					}
					anyRetry = true
					continue
				}
			}
			continue
		}
		// PromoteToWriteOnly and FinalizeOnlineDDL accept paused headers, so
		// the stage driver explicitly guards !hdr.Paused before every advance.
		if hdr.Paused {
			continue
		}
		switch hdr.Stage {
		case catalog.StageDeleteOnly:
			if cfg.IsDiskFull() {
				anyDiskFull = true
				continue
			}
			if err := cfg.SyncAllTo(ctx, job.MetaCatalogVersion); err != nil {
				if isLeaderLost(err) {
					return background.Next{}, nil
				}
				anyRetry = true
				continue
			}
			res, err := cfg.PromoteDDLJob(ctx, rec.ID, job.Spec.TableID, catalog.StageDeleteOnly)
			if err != nil {
				if isLeaderLost(err) {
					return background.Next{}, nil
				}
				anyRetry = true
				continue
			}
			if res.BackgroundOff || res.Paused || res.Done || res.NotFound {
				continue
			}
			if res.CatalogVersion > 0 {
				if err := cfg.SyncAllTo(ctx, res.CatalogVersion); err != nil {
					if isLeaderLost(err) {
						return background.Next{}, nil
					}
					anyRetry = true
					continue
				}
			}
			for _, sid := range r.owningShards(job) {
				r.WakeShard(sid, false)
			}
			anyActive = true
		case catalog.StageWriteOnly:
			if err := cfg.SyncAllTo(ctx, job.MetaCatalogVersion); err != nil {
				if isLeaderLost(err) {
					return background.Next{}, nil
				}
				anyRetry = true
				continue
			}
			owners := r.owningShards(job)
			allDone := true
			var totalProcessed uint64
			for _, sid := range owners {
				prog, found, perr := cfg.ReadShardProgress(ctx, sid, job.TenantTypeID, rec.ID)
				if perr != nil {
					if isLeaderLost(perr) {
						return background.Next{}, nil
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
			if !allDone && testport.Enabled && testport.Defect(testport.DefectJobPromotesPublicBeforeBackfill) {
				allDone = true
			}
			if !allDone {
				if totalProcessed > rec.ProcessedRows && !cfg.IsDiskFull() {
					if uerr := cfg.UpdateJobProgress(ctx, rec.ID, totalProcessed); uerr != nil {
						if isLeaderLost(uerr) {
							return background.Next{}, nil
						}
						anyRetry = true
					}
				}
				anyActive = true
				continue
			}
			if cfg.IsDiskFull() {
				anyDiskFull = true
				continue
			}
			if testport.Enabled {
				testport.Stall(testport.Disk, testport.JobFinalizeHold)
			}
			res, err := cfg.FinalizeDDLJob(ctx, rec.ID, job.Spec.TableID, totalProcessed)
			if err != nil {
				if isLeaderLost(err) {
					return background.Next{}, nil
				}
				anyRetry = true
				continue
			}
			if res.BackgroundOff || res.Paused || res.NotFound {
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				if err := cfg.SyncAllTo(ctx, logentry.LSN(res.CatalogVersion)); err != nil {
					if isLeaderLost(err) {
						return background.Next{}, nil
					}
					anyRetry = true
					continue
				}
			}
		case catalog.StagePublic:
		}
	}
	dmlActive, dmlRetry := r.metaDMLStep(ctx, cfg)
	if dmlActive {
		anyActive = true
	}
	if dmlRetry {
		anyRetry = true
	}
	switch {
	case anyRetry:
		return background.Next{After: retryInterval}, nil
	case anyActive:
		return background.Next{After: metaPollInterval}, nil
	case anyDiskFull:
		return background.Next{After: diskFullWaitInterval}, nil
	default:
		return background.Next{}, nil
	}
}

// requestOrphanSweep asks every shard that owns the table of job to delete the
// progress of ended jobs.
func (r *Runner) requestOrphanSweep(job queryprocessor.MetaDDLJob) {
	for _, sid := range r.owningShards(job) {
		r.WakeShard(sid, true)
	}
}

// owningShards returns the shards that can hold the data of the table of job.
// When the tenancy of the table is unknown, every data shard can hold it.
func (r *Runner) owningShards(job queryprocessor.MetaDDLJob) []ids.ShardID {
	hasTenant, known := job.HasTenant.Get()
	if !known {
		return slices.Clone(r.dataShardIDs)
	}
	if !hasTenant {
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
