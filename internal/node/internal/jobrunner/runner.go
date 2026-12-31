// Package jobrunner drives background DDL job stage transitions on the Meta
// Shard and executes one round-robin worker per Data Shard for DDL backfill
// and single-partition DML job chunks.
//
// Invariants:
//   - Every pacing, backoff, and yield delay uses background.After
//     (monotonic clock in free mode, executor clock in stepped mode), never
//     wall-clock deadlines.
//   - Each Data Shard runs at most one worker task at a time, alternating
//     between DDL backfill and single-partition DML chunks and selecting
//     runnable jobs round-robin by sorted (TableID, JobID).
//   - DML chunks advance the round-robin cursor on Advanced, Conflict,
//     TooLarge, Stopped, and Failed, halve maxRows on Conflict and TooLarge,
//     and grow maxRows gradually after successful chunks.
//   - Single-tenant DML chunks register task.Tenant with chunkTracker so
//     StopTenantJobs cancels and drains them on FENCE/PURGE.
//   - When Meta acquires leadership (WakeShard(meta, true)), every Data Shard
//     worker is woken so DML workers stalled on Meta unavailability resume
//     immediately; when a Data Shard still leads and receives NotLeader from a
//     Meta dependency, it retries with exponential backoff per retry scope.
//   - Every step classifies nested error trees in severity order
//     (sevFatal > sevUnreadable > sevDefect > sevJob > sevDiskFull > sevRetry >
//     sevLeader), stopping the process on fatal, unreadable, and defect errors
//     with the winning branch. Job-class reasons convert to sevRetry outside
//     PromoteDDLJob and FinalizeDDLJob.
//   - Retries are isolated across pauseBackoff, listBackoff, sweepBackoff,
//     catSyncBackoff (paired with monotonic pendingCatSyncVer),
//     settlementBackoff, and jobBackoff, using monotonic executor time.
//     ResetTerm increments backoffGen and clears backoff deadlines without
//     zeroing pendingCatSyncVer; stale in-flight completions drop their
//     backoff update and return background.Now().
//   - Intentional chunk stop cancellation uses context.WithCancelCause with
//     errChunkStopped; bare remote context.Canceled backs off.
//   - While ControlState.BackgroundPaused is true, both the Meta stage driver
//     and every Data Shard worker quiesce silently without errors, logs, or
//     orphan progress deletes.
//   - While DISK_FULL holds, DDL stage transitions and backfill chunks wait
//     without failing or aborting the job; single-partition DML jobs run their
//     chunk entrypoint so they transition to FAILED with DISK_FULL.
//   - Every Data Shard worker checks its orphan 0x27 sweep flag on startup and
//     after every leadership acquisition.
//   - When a job ends, every shard that owns its table is asked to sweep, as
//     soon as the Meta Shard holds the end of the job and whether or not the
//     catalog reaches the other shards: the stage driver never visits an ended
//     job again.
//   - A sweep flag is cleared before its sweep starts, and set again when the
//     sweep fails or is skipped, so a request that arrives during a sweep is
//     kept.
//   - A chunk that fails with an unclassified error is reported, and the worker
//     moves to the next job.
//   - Finished job records (0x06 on Meta and Global Shards, 0x28 on Tenant
//     Shards) are evicted per shard once leader wall-clock age exceeds 14 days
//     or total finished record bytes (including each evicted DML job's
//     0x2b(0x03) statement) exceed 128 MiB (oldest (FinishedAt, ID) first),
//     deleting the 0x2b(0x03) statement atomically in the same commit.
//     Unfinished records (0x06 and 0x2a RUNNING, PAUSED, non-terminal DML
//     FAILED) are never evicted. Job metrics (osmia_jobs and
//     osmia_job_records_bytes) count records across 0x06, 0x2a, and 0x28 and
//     total encoded bytes across 0x06, 0x2a, 0x28, and 0x2b. Retention
//     respects ControlState.BackgroundPaused silent quiescence and shard
//     leadership, and continues deleting under DISK_FULL to reclaim space.
//   - Retention uses monotonic time (background.After) solely for loop
//     pacing and uses leader wall clock against FinishedAt for the 14-day age
//     check.
//   - AwaitStopBarrier coordinates with chunkTracker in three steps: cancel
//     and wait for every active chunk that its target names, call SyncAllTo at
//     commitLSN so every Data Shard observes the committed state, and cancel
//     and wait once more for any straggler chunk that started against
//     pre-commitLSN state. When the target ends its jobs, AwaitStopBarrier
//     also wakes every Data Shard with sweepNeeded set to clean up orphan 0x27
//     progress keys.
package jobrunner

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

const (
	diskFullWaitInterval    = 5 * time.Second
	foregroundYieldInterval = 10 * time.Millisecond
	conflictBackoffInterval = 10 * time.Millisecond
	retryInterval           = 100 * time.Millisecond
	metaPollInterval        = 250 * time.Millisecond
	maxConsecutiveYields    = 5
	aloneConflictThreshold  = 2
)

// Config supplies narrow shard, catalog-sync, and coordinator callbacks for
// Runner. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	WaitFor                 func(ids.EpochMicros) time.Duration
	SyncAllTo               func(ctx context.Context, version logentry.LSN) error
	MetaCatalogVersion      func() logentry.LSN
	MetaLeading             func() bool
	ShardLeading            func(shardID ids.ShardID) bool
	IsBackgroundPaused      func(ctx context.Context) (bool, error)
	IsShardBackgroundPaused func(ctx context.Context, shardID ids.ShardID) (bool, error)
	IsDiskFull              func() bool
	ForegroundCount         func(shardID ids.ShardID) int
	ListActiveMetaDDLJobs   func(ctx context.Context) ([]queryprocessor.MetaDDLJob, error)
	ListShardPendingDDL     func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.PendingDDLTask, error)
	ReadShardProgress       func(ctx context.Context, shardID ids.ShardID, tenantTypeID ids.TenantTypeID, jobID ids.JobID) (jobfmt.JobProgress, bool, error)
	// SweepOrphanProgress returns the number of keys that it deleted, or no
	// value when it did not sweep.
	SweepOrphanProgress func(ctx context.Context, shardID ids.ShardID) (opt.Val[int], error)
	PromoteDDLJob       func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, expectedStage catalog.SchemaStage) (queryprocessor.StageTransitionResult, error)
	FinalizeDDLJob      func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (queryprocessor.StageTransitionResult, error)
	FailDDLJob          func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, message string) (queryprocessor.StageTransitionResult, error)
	UpdateJobProgress   func(ctx context.Context, jobID ids.JobID, processedRows uint64) error
	ExecuteDDLChunk     func(ctx context.Context, shardID ids.ShardID, task queryprocessor.PendingDDLTask, owner jobfmt.JobOwner, maxRows int, useAlone bool) (queryprocessor.ChunkOutcome, error)
	// ReportChunkError records an error of ExecuteDDLChunk that the
	// worker retries.
	ReportChunkError func(ctx context.Context, shardID ids.ShardID, jobID ids.JobID, err error)
	// ReportRetentionError records a non-LEADER_UNAVAILABLE error of a
	// retention step that retries with backoff.
	ReportRetentionError func(ctx context.Context, shardID ids.ShardID, err error)
	// ReportRetryError records an operational error that retries with backoff
	// under scope.
	ReportRetryError            func(ctx context.Context, shardID ids.ShardID, scope dberr.ConstMsg, jobID opt.Val[ids.JobID], delay time.Duration, err error)
	ReadShardJobSnapshot        func(ctx context.Context, shardID ids.ShardID) (queryprocessor.JobShardSnapshot, error)
	ReadShardJobSnapshotChunk   func(ctx context.Context, shardID ids.ShardID, startFrom opt.Val[queryprocessor.JobScanCursor], limit int) (queryprocessor.JobShardSnapshotChunk, error)
	DeleteShardJobs             func(ctx context.Context, shardID ids.ShardID, jobs []queryprocessor.FinishedJobRef) (deleted int, backgroundOff bool, err error)
	ListShardActiveDMLJobs      func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.ActiveDMLTask, error)
	ExecuteDMLChunk             func(ctx context.Context, shardID ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error)
	ListActiveMetaDMLJobs       func(ctx context.Context) ([]queryprocessor.MetaDMLJob, error)
	ListShardCrossTenantDMLJobs func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.CrossTenantDMLTask, error)
	ExecuteCrossTenantDMLChunk  func(ctx context.Context, shardID ids.ShardID, task queryprocessor.CrossTenantDMLTask, maxRows int, hooks queryprocessor.CrossTenantChunkHooks) (queryprocessor.DMLChunkOutcome, error)
	FinalizeCrossTenantDMLJob   func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (queryprocessor.StageTransitionResult, error)
}

type taskCursor struct {
	tableID ids.ObjectID
	jobID   ids.JobID
}

type shardWorker struct {
	shardID     ids.ShardID
	task        atomic.Pointer[background.Task]
	retention   *retentionWorker
	sweepNeeded atomic.Bool

	mu                      sync.Mutex
	backoff                 backoffState
	last                    taskCursor
	lastDML                 taskCursor
	lastCrossDML            taskCursor
	turnKind                uint8
	chunkSizes              map[ids.JobID]int
	dmlChunkSizes           map[ids.JobID]int
	crossDMLChunkSizes      map[ids.JobID]int
	singleConflicts         map[ids.JobID]int
	dmlSingleConflicts      map[ids.JobID]int
	crossDMLSingleConflicts map[ids.JobID]int
	consecutiveYields       int
}

// Runner owns the Meta DDL stage driver, per-shard single-worker round-robin
// backfill tasks, and per-shard finished-job retention tasks and metric cache.
type Runner struct {
	executor      *background.Executor
	dataShardIDs  []ids.ShardID
	stopOnFailure func(error)
	cfg           atomic.Pointer[Config]
	metaTask      atomic.Pointer[background.Task]
	metaMu        sync.Mutex
	metaBackoff   backoffState
	metaRetention *retentionWorker
	workers       []*shardWorker
	byID          map[ids.ShardID]*shardWorker
	chunks        chunkTracker
	policy        retentionPolicy
}

// New constructs a Runner shell without registering background tasks.
// WakeMeta, WakeShard, WakeRetention, InvalidateJobMetrics, ResetTerm, WakeAll,
// and Close are safe no-ops before Start.
func New(executor *background.Executor, dataShardIDs []ids.ShardID, stopOnFailure func(error)) *Runner {
	idsCopy := slices.Clone(dataShardIDs)
	workers := make([]*shardWorker, len(idsCopy))
	byID := make(map[ids.ShardID]*shardWorker, len(idsCopy))
	for i, sid := range idsCopy {
		w := &shardWorker{
			shardID:                 sid,
			retention:               newRetentionWorker(sid),
			backoff:                 newBackoffState(),
			chunkSizes:              map[ids.JobID]int{},
			dmlChunkSizes:           map[ids.JobID]int{},
			crossDMLChunkSizes:      map[ids.JobID]int{},
			singleConflicts:         map[ids.JobID]int{},
			dmlSingleConflicts:      map[ids.JobID]int{},
			crossDMLSingleConflicts: map[ids.JobID]int{},
		}
		w.sweepNeeded.Store(true)
		workers[i] = w
		byID[sid] = w
	}
	return &Runner{
		executor:      executor,
		dataShardIDs:  idsCopy,
		stopOnFailure: stopOnFailure,
		metaBackoff:   newBackoffState(),
		metaRetention: newRetentionWorker(shardmap.MetaID),
		workers:       workers,
		byID:          byID,
		policy:        defaultRetentionPolicy(),
	}
}

// Start binds cfg, registers the Meta DDL stage driver, per-shard backfill
// tasks, and per-shard retention tasks, and wakes them for initial discovery
// and cleanup.
func (r *Runner) Start(cfg Config) {
	r.cfg.Store(&cfg)
	r.metaTask.Store(r.executor.Register("job ddl coordinator", background.Autonomous, r.metaStep, r.stopOnFailure))
	r.metaRetention.task.Store(r.executor.Register("job retention "+string(r.metaRetention.shardID), background.Maintenance, func(ctx context.Context) (background.Next, error) {
		return r.retentionStep(ctx, r.metaRetention)
	}, r.stopOnFailure))
	for _, w := range r.workers {
		w.task.Store(r.executor.Register("job worker "+string(w.shardID), background.Autonomous, func(ctx context.Context) (background.Next, error) {
			return r.shardStep(ctx, w)
		}, r.stopOnFailure))
		w.retention.task.Store(r.executor.Register("job retention "+string(w.shardID), background.Maintenance, func(ctx context.Context) (background.Next, error) {
			return r.retentionStep(ctx, w.retention)
		}, r.stopOnFailure))
	}
	r.WakeAll()
}

// ResetTerm increments backoffGen and clears backoff deadlines for shardID
// (Meta plus every Data Shard worker for shardmap.MetaID, or that Data Shard
// worker alone) while preserving pendingCatSyncVer. It is a no-op on a nil
// Runner.
func (r *Runner) ResetTerm(shardID ids.ShardID) {
	if r == nil {
		return
	}
	if shardID == shardmap.MetaID {
		r.metaMu.Lock()
		r.metaBackoff.resetTerm()
		r.metaMu.Unlock()
		for _, w := range r.workers {
			w.mu.Lock()
			w.backoff.resetTerm()
			w.mu.Unlock()
		}
		return
	}
	if w, ok := r.byID[shardID]; ok {
		w.mu.Lock()
		w.backoff.resetTerm()
		w.mu.Unlock()
	}
}

func (r *Runner) nextAfterLocked(b *backoffState, d, now time.Duration) background.Next {
	if at, ok := b.earliestAfter(now); ok && at-r.executor.Elapsed() < d {
		return background.Until(at)
	}
	return background.After(d)
}

func (r *Runner) nextIdleLocked(b *backoffState, now time.Duration) background.Next {
	if at, ok := b.earliestAfter(now); ok {
		return background.Until(at)
	}
	return background.Idle()
}

func (r *Runner) metaIdle(now time.Duration) background.Next {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.nextIdleLocked(&r.metaBackoff, now)
}

func (r *Runner) metaAfter(d, now time.Duration) background.Next {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.nextAfterLocked(&r.metaBackoff, d, now)
}

func (r *Runner) shardIdle(w *shardWorker, now time.Duration) background.Next {
	w.mu.Lock()
	defer w.mu.Unlock()
	return r.nextIdleLocked(&w.backoff, now)
}

func (r *Runner) shardAfter(w *shardWorker, d, now time.Duration) background.Next {
	w.mu.Lock()
	defer w.mu.Unlock()
	return r.nextAfterLocked(&w.backoff, d, now)
}

func (r *Runner) metaGen() uint64 {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.metaBackoff.gen
}

func (r *Runner) metaDue(key backoffKey, now time.Duration) bool {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return r.metaBackoff.due(key, now)
}

func (r *Runner) metaClear(gen uint64, key backoffKey) {
	r.metaMu.Lock()
	r.metaBackoff.clear(gen, key)
	r.metaMu.Unlock()
}

func (r *Runner) metaRecordExp(ctx context.Context, cfg *Config, gen uint64, key backoffKey, scope dberr.ConstMsg, jobID opt.Val[ids.JobID], err error) (applied bool) {
	at := r.executor.Elapsed()
	r.metaMu.Lock()
	delay, applied := r.metaBackoff.recordExp(gen, key, at)
	r.metaMu.Unlock()
	if applied && cfg.ReportRetryError != nil {
		cfg.ReportRetryError(ctx, shardmap.MetaID, scope, jobID, delay, err)
	}
	return applied
}

func (r *Runner) shardRecordExp(ctx context.Context, cfg *Config, w *shardWorker, gen uint64, key backoffKey, scope dberr.ConstMsg, jobID opt.Val[ids.JobID], err error, reportChunk bool) (applied bool) {
	at := r.executor.Elapsed()
	w.mu.Lock()
	delay, applied := w.backoff.recordExp(gen, key, at)
	w.mu.Unlock()
	if !applied {
		return false
	}
	if reportChunk {
		if jid, ok := jobID.Get(); ok && cfg.ReportChunkError != nil {
			cfg.ReportChunkError(ctx, w.shardID, jid, err)
		}
		return true
	}
	if cfg.ReportRetryError != nil {
		cfg.ReportRetryError(ctx, w.shardID, scope, jobID, delay, err)
	}
	return true
}

func (r *Runner) shardRecordFixed(w *shardWorker, gen uint64, key backoffKey, delay time.Duration) bool {
	at := r.executor.Elapsed()
	w.mu.Lock()
	applied := w.backoff.recordFixed(gen, key, at, delay)
	w.mu.Unlock()
	return applied
}

// WakeMeta wakes the Meta DDL stage driver without invalidating or waking
// Meta's finished-job retention task.
func (r *Runner) WakeMeta() {
	if r == nil {
		return
	}
	if t := r.metaTask.Load(); t != nil {
		t.Wake()
	}
}

// WakeShard wakes the backfill worker of shardID (or the Meta stage driver if
// shardID is not a Data Shard). When sweepOrphans is true, the worker sweeps
// orphan 0x27 progress keys before processing backfill chunks and the shard's
// retention task is invalidated and woken (covering leadership start); for the
// Meta Shard, every Data Shard worker is also woken without setting its sweep
// flag so DML workers stalled on Meta unavailability resume immediately.
func (r *Runner) WakeShard(shardID ids.ShardID, sweepOrphans bool) {
	if r == nil {
		return
	}
	w, ok := r.byID[shardID]
	if !ok {
		if sweepOrphans {
			r.metaRetention.invalidate()
		}
		r.WakeMeta()
		if sweepOrphans {
			for _, dw := range r.workers {
				if t := dw.task.Load(); t != nil {
					t.Wake()
				}
			}
		}
		return
	}
	if sweepOrphans {
		w.sweepNeeded.Store(true)
		w.retention.invalidate()
	}
	if t := w.task.Load(); t != nil {
		t.Wake()
	}
}

// WakeRetention invalidates shardID's cached job metrics and wakes its
// finished-job retention task.
func (r *Runner) WakeRetention(shardID ids.ShardID) {
	if r == nil {
		return
	}
	if rw := r.retentionFor(shardID); rw != nil {
		rw.invalidate()
	}
}

// InvalidateJobMetrics invalidates shardID's cached job metrics without waking
// or restarting its finished-job retention scan.
func (r *Runner) InvalidateJobMetrics(shardID ids.ShardID) {
	if r == nil {
		return
	}
	if rw := r.retentionFor(shardID); rw != nil {
		rw.invalidateMetrics()
	}
}

// WakeAll wakes the Meta stage driver, every Data Shard worker, and every
// shard retention task.
func (r *Runner) WakeAll() {
	if r == nil {
		return
	}
	r.metaRetention.invalidate()
	r.WakeMeta()
	for _, w := range r.workers {
		w.retention.invalidate()
		if t := w.task.Load(); t != nil {
			t.Wake()
		}
	}
}

// Close stops the Meta stage driver, every Data Shard worker, and every shard
// retention task.
func (r *Runner) Close() error {
	if r == nil {
		return nil
	}
	var err error
	closeTask := func(t *background.Task) {
		if t == nil {
			return
		}
		if terr := t.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = errors.Join(err, terr)
		}
	}
	closeTask(r.metaTask.Load())
	closeTask(r.metaRetention.task.Load())
	for _, w := range r.workers {
		closeTask(w.task.Load())
		closeTask(w.retention.task.Load())
	}
	return err
}
