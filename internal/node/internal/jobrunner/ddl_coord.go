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

func (r *Runner) handleMetaErr(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	key backoffKey,
	scope dberr.ConstMsg,
	jobID opt.Val[ids.JobID],
	err error,
	allowJobFail bool,
	record bool,
) (cl classifiedErr, next background.Next, stopErr error, done bool) {
	cl = classifyError(err, allowJobFail)
	if cl.sev >= sevDefect {
		return cl, background.Idle(), attachJobID(cl, jobID), true
	}
	if ctx.Err() != nil || !cfg.MetaLeading() {
		return cl, background.Idle(), nil, true
	}
	if cl.sev == sevJob || cl.sev == sevDiskFull {
		return cl, background.Next{}, nil, false
	}
	if record {
		if !r.metaRecordExp(ctx, cfg, gen, key, scope, jobID, cl.err) {
			return cl, background.Now(), nil, true
		}
	}
	return cl, background.Next{}, nil, false
}

func (r *Runner) syncMetaCat(
	ctx context.Context,
	cfg *Config,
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
	r.metaMu.Lock()
	if ver > 0 {
		r.metaBackoff.raiseCatSync(ver)
	}
	target := r.metaBackoff.pendingCatSyncVer
	stale := r.metaBackoff.gen != gen
	due := r.metaBackoff.due(catSyncBackoff{}, now)
	r.metaMu.Unlock()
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
		if ctx.Err() != nil || !cfg.MetaLeading() {
			return false, background.Idle(), nil, true
		}
		if !r.metaRecordExp(ctx, cfg, gen, catSyncBackoff{}, "SyncAllTo", jobID, cl.err) {
			return false, background.Now(), nil, true
		}
		*catSyncBlocked = true
		return false, background.Next{}, nil, false
	}
	r.metaMu.Lock()
	r.metaBackoff.clearCatSyncIfReached(gen, target)
	r.metaMu.Unlock()
	*stepSyncedVer = max(*stepSyncedVer, target)
	return true, background.Next{}, nil, false
}

func (r *Runner) metaStep(ctx context.Context) (background.Next, error) {
	now := r.executor.Elapsed()
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.MetaLeading() {
		return background.Idle(), nil
	}
	gen := r.metaGen()
	if !r.metaDue(pauseBackoff{}, now) {
		return r.metaIdle(now), nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err != nil {
		_, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, pauseBackoff{}, "IsBackgroundPaused", opt.None[ids.JobID](), err, false, true)
		if done {
			return next, stopErr
		}
		return r.metaIdle(now), nil
	}
	r.metaClear(gen, pauseBackoff{})
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return background.Idle(), nil
	}

	// Seed pendingCatSyncVer once per Meta term so committed catalog changes
	// from before takeover finish syncing even after terminal jobs disappear.
	r.metaMu.Lock()
	needSeed := r.metaBackoff.gen == gen && !r.metaBackoff.catSyncSeeded
	r.metaMu.Unlock()
	if needSeed && cfg.MetaCatalogVersion != nil {
		curVer := cfg.MetaCatalogVersion()
		r.metaMu.Lock()
		if r.metaBackoff.gen == gen {
			r.metaBackoff.raiseCatSync(curVer)
			r.metaBackoff.catSyncSeeded = true
		}
		r.metaMu.Unlock()
	}

	var (
		catSyncBlocked bool
		stepSyncedVer  logentry.LSN
	)
	if _, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, 0, opt.None[ids.JobID](), &catSyncBlocked, &stepSyncedVer, now); done {
		return next, stopErr
	}

	var anyDiskFull, anyActive bool
	var jobs []queryprocessor.MetaDDLJob
	if r.metaDue(listBackoff{kind: listMetaDDL}, now) {
		jobs, err = cfg.ListActiveMetaDDLJobs(ctx)
		if err != nil {
			_, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, listBackoff{kind: listMetaDDL}, "ListActiveMetaDDLJobs", opt.None[ids.JobID](), err, false, true)
			if done {
				return next, stopErr
			}
		} else {
			keep := make(map[ids.JobID]struct{}, len(jobs))
			for _, j := range jobs {
				if !j.Record.State().IsTerminal(j.Record.Spec.Kind()) && j.Record.State() != jobfmt.JobStatePaused {
					keep[j.Record.ID] = struct{}{}
				}
			}
			r.metaMu.Lock()
			r.metaBackoff.clear(gen, listBackoff{kind: listMetaDDL})
			r.metaBackoff.pruneJobs(gen, listMetaDDL, keep)
			r.metaMu.Unlock()
		}
	}

	for _, job := range jobs {
		rec := job.Record
		if rec.State().IsTerminal(rec.Spec.Kind()) || rec.State() == jobfmt.JobStatePaused {
			continue
		}
		jb := jobBackoff{kind: listMetaDDL, ID: rec.ID}
		if !r.metaDue(jb, now) {
			continue
		}
		jidOpt := opt.Some(rec.ID)
		hdr, hasHdr := job.Header.Get()
		if !hasHdr {
			res, ferr := cfg.FailDDLJob(ctx, rec.ID, job.Spec.TableID, reasons.ObjectNotFound, "target table no longer exists")
			if ferr != nil {
				_, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, ferr, false, true)
				if done {
					return next, stopErr
				}
				continue
			}
			if res.BackgroundOff {
				return background.Idle(), nil
			}
			if res.Paused {
				if !r.metaRecordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, dberr.New(reasons.InvalidState, "DDL job is paused during abort")) {
					return background.Now(), nil
				}
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
				if done {
					return next, stopErr
				}
				if !okSync {
					continue
				}
			}
			r.metaClear(gen, jb)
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
			okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, job.MetaCatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
			if done {
				return next, stopErr
			}
			if !okSync {
				continue
			}
			res, err := cfg.PromoteDDLJob(ctx, rec.ID, job.Spec.TableID, catalog.StageDeleteOnly)
			if err != nil {
				cl, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "PromoteDDLJob", jidOpt, err, true, false)
				if done {
					return next, stopErr
				}
				switch cl.sev {
				case sevJob:
					fnext, fdone, fDiskFull, fstopErr := r.failDDLJobFromStage(ctx, cfg, gen, job, cl.dbErr, &catSyncBlocked, &stepSyncedVer, now)
					if fdone {
						return fnext, fstopErr
					}
					if fDiskFull {
						anyDiskFull = true
					}
				case sevDiskFull:
					anyDiskFull = true
				case sevNone, sevLeader, sevRetry, sevDefect, sevUnreadable, sevFatal:
					if !r.metaRecordExp(ctx, cfg, gen, jb, "PromoteDDLJob", jidOpt, cl.err) {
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
				r.metaClear(gen, jb)
				continue
			}
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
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
			r.metaClear(gen, jb)
			anyActive = true
		case catalog.StageWriteOnly:
			okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, job.MetaCatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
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
				jobErr         error
			)
			for _, sid := range owners {
				prog, found, perr := cfg.ReadShardProgress(ctx, sid, job.TenantTypeID, rec.ID)
				if perr != nil {
					cl, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "ReadShardProgress", jidOpt, perr, false, false)
					if done {
						return next, stopErr
					}
					allDone = false
					if jobErr == nil {
						jobErr = cl.err
					}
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
						cl, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "UpdateJobProgress", jidOpt, uerr, false, false)
						if done {
							return next, stopErr
						}
						if jobErr == nil {
							jobErr = cl.err
						}
					}
				}
				if jobErr != nil {
					if !r.metaRecordExp(ctx, cfg, gen, jb, "StageWriteOnly", jidOpt, jobErr) {
						return background.Now(), nil
					}
				} else {
					r.metaClear(gen, jb)
				}
				anyActive = true
				continue
			}
			if cfg.IsDiskFull() {
				if jobErr != nil {
					if !r.metaRecordExp(ctx, cfg, gen, jb, "ReadShardProgress", jidOpt, jobErr) {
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
				cl, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "FinalizeDDLJob", jidOpt, err, true, false)
				if done {
					return next, stopErr
				}
				switch cl.sev {
				case sevJob:
					fnext, fdone, fDiskFull, fstopErr := r.failDDLJobFromStage(ctx, cfg, gen, job, cl.dbErr, &catSyncBlocked, &stepSyncedVer, now)
					if fdone {
						return fnext, fstopErr
					}
					if fDiskFull {
						anyDiskFull = true
					}
				case sevDiskFull:
					anyDiskFull = true
				case sevNone, sevLeader, sevRetry, sevDefect, sevUnreadable, sevFatal:
					if !r.metaRecordExp(ctx, cfg, gen, jb, "FinalizeDDLJob", jidOpt, cl.err) {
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
				r.metaClear(gen, jb)
				continue
			}
			r.requestOrphanSweep(job)
			if res.CatalogVersion > 0 {
				okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, res.CatalogVersion, jidOpt, &catSyncBlocked, &stepSyncedVer, now)
				if done {
					return next, stopErr
				}
				if !okSync {
					continue
				}
			}
			if jobErr == nil {
				r.metaClear(gen, jb)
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
		return r.metaAfter(metaPollInterval, now), nil
	case anyDiskFull:
		return r.metaAfter(diskFullWaitInterval, now), nil
	default:
		return r.metaIdle(now), nil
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
		cl, next, stopErr, done := r.handleMetaErr(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, ferr, false, false)
		if done {
			return next, true, false, stopErr
		}
		if cl.sev == sevDiskFull {
			return background.Next{}, false, true, nil
		}
		if !r.metaRecordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, cl.err) {
			return background.Now(), true, false, nil
		}
		return background.Next{}, false, false, nil
	}
	if fres.BackgroundOff {
		return background.Idle(), true, false, nil
	}
	if fres.Paused {
		if !r.metaRecordExp(ctx, cfg, gen, jb, "FailDDLJob", jidOpt, dberr.New(reasons.InvalidState, "DDL job is paused during abort")) {
			return background.Now(), true, false, nil
		}
		return background.Next{}, false, false, nil
	}
	r.requestOrphanSweep(job)
	if fres.CatalogVersion > 0 {
		okSync, next, stopErr, done := r.syncMetaCat(ctx, cfg, gen, fres.CatalogVersion, jidOpt, catSyncBlocked, stepSyncedVer, now)
		if done {
			return next, true, false, stopErr
		}
		if !okSync {
			return background.Next{}, false, false, nil
		}
	}
	r.metaClear(gen, jb)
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
