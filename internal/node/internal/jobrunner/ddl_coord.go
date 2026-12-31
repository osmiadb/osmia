package jobrunner

import (
	"context"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (r *Runner) metaStep(ctx context.Context) (background.Next, error) {
	now := r.executor.Elapsed()
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.MetaLeading() {
		return background.Idle(), nil
	}
	gen := r.metaScope.gen()
	if !r.metaScope.due(pauseBackoff{}, now) {
		return r.metaScope.nextIdle(now), nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err != nil {
		_, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, pauseBackoff{}, "IsBackgroundPaused", opt.None[ids.JobID](), err, false, true)
		if action == errStop {
			return next, stopErr
		}
		return r.metaScope.nextIdle(now), nil
	}
	r.metaScope.clear(gen, pauseBackoff{})
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Idle(), nil
	}

	var (
		catSyncBlocked bool
		stepSyncedVer  logentry.LSN
	)
	if _, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, 0, opt.None[ids.JobID](), &catSyncBlocked, &stepSyncedVer, now); done {
		return next, stopErr
	}

	var anyDiskFull, anyActive bool
	var jobs []queryprocessor.MetaDDLJob
	if r.metaScope.due(listBackoff{kind: listMetaDDL}, now) {
		jobs, err = cfg.ListActiveMetaDDLJobs(ctx)
		if err != nil {
			_, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, listBackoff{kind: listMetaDDL}, "ListActiveMetaDDLJobs", opt.None[ids.JobID](), err, false, true)
			if action == errStop {
				return next, stopErr
			}
			if action == errDiskFull {
				anyDiskFull = true
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(jobs))
			for _, j := range jobs {
				if !j.Record.State().IsTerminal(j.Record.Spec.Kind()) && j.Record.State() != jobfmt.JobStatePaused {
					keep[j.Record.ID] = struct{}{}
				}
			}
			r.metaScope.pruneJobs(gen, listMetaDDL, keep)
		}
	}

	for _, job := range jobs {
		rec := job.Record
		if rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused {
			continue
		}
		jb := jobBackoff{kind: listMetaDDL, ID: rec.ID}
		if !r.metaScope.due(jb, now) {
			continue
		}
		jidOpt := opt.Some(rec.ID)
		hdr, hasHdr := job.Header.Get()
		if !hasHdr {
			res, ferr := cfg.FailDDLJob(ctx, rec.ID, job.Spec.TableID, reasons.ObjectNotFound, "target table no longer exists")
			if ferr != nil {
				_, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, ferr, false, true)
				if action == errStop {
					return next, stopErr
				}
				if action == errDiskFull {
					anyDiskFull = true
				}
				continue
			}
			if res.BackgroundOff {
				return background.Idle(), nil
			}
			if res.Paused {
				if !r.metaScope.recordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, dberr.New(reasons.InvalidState, "DDL job is paused during abort"), false) {
					return background.Now(), nil
				}
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
				if done {
					return next, stopErr
				}
				if !okSync {
					continue
				}
			}
			r.metaScope.clear(gen, jb)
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
			okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, job.MetaCatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
			if done {
				return next, stopErr
			}
			if !okSync {
				continue
			}
			res, err := cfg.PromoteDDLJob(ctx, rec.ID, job.Spec.TableID, catalog.StageDeleteOnly)
			if err != nil {
				cl, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "PromoteDDLJob", jidOpt, err, true, false)
				switch action {
				case errStop:
					return next, stopErr
				case errJob:
					fnext, fdone, fDiskFull, fstopErr := r.failDDLJobFromStage(ctx, cfg, gen, job, cl.dbErr, &catSyncBlocked, &stepSyncedVer, now)
					if fdone {
						return fnext, fstopErr
					}
					if fDiskFull {
						anyDiskFull = true
					}
				case errDiskFull:
					anyDiskFull = true
				case errRetry:
					if !r.metaScope.recordExp(ctx, cfg, gen, jb, "PromoteDDLJob", jidOpt, cl.err, false) {
						return background.Now(), nil
					}
				}
				continue
			}
			if res.BackgroundOff {
				return background.Idle(), nil
			}
			if res.Paused {
				continue
			}
			if res.Done || res.NotFound {
				r.metaScope.clear(gen, jb)
				continue
			}
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
				if done {
					return next, stopErr
				}
				if !okSync {
					continue
				}
			}
			for _, sid := range r.owningShards(job) {
				r.WakeShard(sid, false)
			}
			r.metaScope.clear(gen, jb)
			anyActive = true
		case catalog.StageWriteOnly:
			okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, job.MetaCatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
			if done {
				return next, stopErr
			}
			if !okSync {
				continue
			}
			owners := r.owningShards(job)
			allDone := true
			var (
				totalProcessed uint64
				jobCL          classifiedErr
			)
			for _, sid := range owners {
				prog, found, perr := cfg.ReadShardProgress(ctx, sid, job.TenantTypeID, rec.ID)
				if perr != nil {
					cl, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "ReadShardProgress", jidOpt, perr, false, false)
					if action == errStop {
						return next, stopErr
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
			if !allDone && testport.Enabled && testport.Defect(testport.DefectJobPromotesPublicBeforeBackfill) {
				allDone = true
			}
			if !allDone {
				if totalProcessed > rec.ProcessedRows && !cfg.IsDiskFull() {
					if uerr := cfg.UpdateJobProgress(ctx, rec.ID, totalProcessed); uerr != nil {
						cl, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "UpdateJobProgress", jidOpt, uerr, false, false)
						if action == errStop {
							return next, stopErr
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
					if !r.metaScope.recordExp(ctx, cfg, gen, jb, "StageWriteOnly", jidOpt, jobCL.err, false) {
						return background.Now(), nil
					}
					anyActive = true
				}
				continue
			}
			if cfg.IsDiskFull() {
				if jobCL.sev != sevNone && jobCL.sev != sevDiskFull {
					if !r.metaScope.recordExp(ctx, cfg, gen, jb, "ReadShardProgress", jidOpt, jobCL.err, false) {
						return background.Now(), nil
					}
				}
				anyDiskFull = true
				continue
			}
			if testport.Enabled {
				testport.Stall(testport.Disk, testport.JobFinalizeHold)
			}
			res, err := cfg.FinalizeDDLJob(ctx, rec.ID, job.Spec.TableID, totalProcessed)
			if err != nil {
				cl, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "FinalizeDDLJob", jidOpt, err, true, false)
				switch action {
				case errStop:
					return next, stopErr
				case errJob:
					fnext, fdone, fDiskFull, fstopErr := r.failDDLJobFromStage(ctx, cfg, gen, job, cl.dbErr, &catSyncBlocked, &stepSyncedVer, now)
					if fdone {
						return fnext, fstopErr
					}
					if fDiskFull {
						anyDiskFull = true
					}
				case errDiskFull:
					anyDiskFull = true
				case errRetry:
					if !r.metaScope.recordExp(ctx, cfg, gen, jb, "FinalizeDDLJob", jidOpt, cl.err, false) {
						return background.Now(), nil
					}
				}
				continue
			}
			if res.BackgroundOff {
				return background.Idle(), nil
			}
			if res.Paused {
				continue
			}
			if res.NotFound {
				r.metaScope.clear(gen, jb)
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
				if done {
					return next, stopErr
				}
				if !okSync {
					continue
				}
			}
			if jobCL.sev == sevNone {
				r.metaScope.clear(gen, jb)
			}
		case catalog.StagePublic:
		}
	}

	dmlActive, dmlDiskFull, dmlStopNext, dmlStopErr, dmlDone := r.metaDMLStep(ctx, cfg, gen, &catSyncBlocked, &stepSyncedVer, now)
	if dmlDone {
		return dmlStopNext, dmlStopErr
	}
	if dmlActive {
		anyActive = true
	}
	if dmlDiskFull {
		anyDiskFull = true
	}
	switch {
	case anyActive:
		return r.metaScope.nextAfter(metaPollInterval, now), nil
	case anyDiskFull:
		return r.metaScope.nextAfter(diskFullWaitInterval, now), nil
	default:
		return r.metaScope.nextIdle(now), nil
	}
}

func (r *Runner) failDDLJobFromStage(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	job queryprocessor.MetaDDLJob,
	dbErr *dberr.Error,
	catSyncBlocked *bool,
	stepSyncedVer *logentry.LSN,
	now time.Duration,
) (next background.Next, done bool, diskFull bool, stopErr error) {
	jb := jobBackoff{kind: listMetaDDL, ID: job.Record.ID}
	jidOpt := opt.Some(job.Record.ID)
	fres, ferr := cfg.FailDDLJob(ctx, job.Record.ID, job.Spec.TableID, dbErr.Reason(), dbErr.Error())
	if ferr != nil {
		// Classify FailDDLJob's error with allowJobFail=false so failure
		// handling never recurses.
		cl, action, next, stopErr := r.metaScope.handleErr(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, ferr, false, false)
		switch action {
		case errStop:
			return next, true, false, stopErr
		case errDiskFull:
			return background.Next{}, false, true, nil
		case errJob, errRetry:
			if !r.metaScope.recordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, cl.err, false) {
				return background.Now(), true, false, nil
			}
		}
		return background.Next{}, false, false, nil
	}
	if fres.BackgroundOff {
		return background.Idle(), true, false, nil
	}
	if fres.Paused {
		if !r.metaScope.recordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, dberr.New(reasons.InvalidState, "DDL job is paused during abort"), false) {
			return background.Now(), true, false, nil
		}
		return background.Next{}, false, false, nil
	}
	r.requestOrphanSweep(job)
	if fres.CatalogVersion > 0 {
		okSync, next, stopErr, done := r.metaScope.syncCat(ctx, cfg, gen, fres.CatalogVersion, jidOpt, catSyncBlocked, stepSyncedVer, now)
		if done {
			return next, true, false, stopErr
		}
		if !okSync {
			return background.Next{}, false, false, nil
		}
	}
	r.metaScope.clear(gen, jb)
	return background.Next{}, false, false, nil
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
