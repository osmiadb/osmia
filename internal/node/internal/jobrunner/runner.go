// Package jobrunner drives background DDL job stage transitions on the Meta
// Shard and executes one round-robin backfill worker per Data Shard.
//
// Invariants:
//   - Every pacing, backoff, and yield delay uses background.Next.After
//     (monotonic clock in free mode, executor clock in stepped mode), never
//     wall-clock deadlines.
//   - Each Data Shard runs at most one backfill worker task at a time,
//     selecting runnable jobs round-robin by sorted (TableID, JobID).
//   - While ControlState.BackgroundPaused is true, both the Meta stage driver
//     and every Data Shard worker quiesce silently without errors, logs, or
//     orphan progress deletes.
//   - While DISK_FULL holds, DDL stage transitions and backfill chunks wait
//     without failing or aborting the job.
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
//   - AwaitStopBarrier coordinates with chunkTracker in three steps: cancel
//     and wait for every active chunk whose StopSeq is strictly less than the
//     target stopSeq (across all jobs when jobID is zero, as on DROP CASCADE
//     replay), call SyncAllTo at commitLSN so every Data Shard observes the
//     committed state, and cancel and wait once more for any straggler chunk
//     that started against pre-commitLSN state. When stopSeq is
//     math.MaxUint64, AwaitStopBarrier also wakes every Data Shard with
//     sweepNeeded set to clean up orphan 0x27 progress keys.
package jobrunner

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	SyncAllTo                func(ctx context.Context, version logentry.LSN) error
	MetaLeading              func() bool
	ShardLeading             func(shardID ids.ShardID) bool
	IsBackgroundPaused       func(ctx context.Context) (bool, error)
	IsDiskFull               func() bool
	ForegroundCount          func(shardID ids.ShardID) int
	ListMetaDDLJobs          func(ctx context.Context) ([]queryprocessor.MetaDDLJob, error)
	ListShardPendingAddIndex func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.PendingAddIndexTask, error)
	ReadShardProgress        func(ctx context.Context, shardID ids.ShardID, tenantTypeID ids.TenantTypeID, jobID ids.JobID) (jobfmt.JobProgress, bool, error)
	// SweepOrphanProgress returns the number of keys that it deleted, or no
	// value when it did not sweep.
	SweepOrphanProgress  func(ctx context.Context, shardID ids.ShardID) (opt.Val[int], error)
	PromoteDDLJob        func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, expectedStage catalog.SchemaStage) (queryprocessor.StageTransitionResult, error)
	FinalizeDDLJob       func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, processedRows uint64) (queryprocessor.StageTransitionResult, error)
	FailDDLJob           func(ctx context.Context, jobID ids.JobID, tableID ids.ObjectID, reason reasons.Error, message string) (queryprocessor.StageTransitionResult, error)
	UpdateJobProgress    func(ctx context.Context, jobID ids.JobID, processedRows uint64) error
	ExecuteAddIndexChunk func(ctx context.Context, shardID ids.ShardID, task queryprocessor.PendingAddIndexTask, owner jobfmt.JobOwner, maxRows int, useAlone bool) (queryprocessor.ChunkOutcome, error)
	// ReportChunkError records an error of ExecuteAddIndexChunk that the
	// worker retries.
	ReportChunkError func(ctx context.Context, shardID ids.ShardID, jobID ids.JobID, err error)
}

type taskCursor struct {
	tableID ids.ObjectID
	jobID   ids.JobID
}

type shardWorker struct {
	shardID     ids.ShardID
	task        atomic.Pointer[background.Task]
	sweepNeeded atomic.Bool

	mu                sync.Mutex
	last              taskCursor
	chunkSizes        map[ids.JobID]int
	singleConflicts   map[ids.JobID]int
	consecutiveYields int
}

// Runner owns the Meta DDL stage driver and the per-shard single-worker
// round-robin backfill tasks.
type Runner struct {
	executor      *background.Executor
	dataShardIDs  []ids.ShardID
	stopOnFailure func(error)
	cfg           atomic.Pointer[Config]
	metaTask      atomic.Pointer[background.Task]
	workers       []*shardWorker
	byID          map[ids.ShardID]*shardWorker
	chunks        chunkTracker
}

// New constructs a Runner shell without registering background tasks.
// WakeMeta, WakeShard, WakeAll, and Close are safe no-ops before Start.
func New(executor *background.Executor, dataShardIDs []ids.ShardID, stopOnFailure func(error)) *Runner {
	idsCopy := slices.Clone(dataShardIDs)
	workers := make([]*shardWorker, len(idsCopy))
	byID := make(map[ids.ShardID]*shardWorker, len(idsCopy))
	for i, sid := range idsCopy {
		w := &shardWorker{
			shardID:         sid,
			chunkSizes:      map[ids.JobID]int{},
			singleConflicts: map[ids.JobID]int{},
		}
		w.sweepNeeded.Store(true)
		workers[i] = w
		byID[sid] = w
	}
	return &Runner{
		executor:      executor,
		dataShardIDs:  idsCopy,
		stopOnFailure: stopOnFailure,
		workers:       workers,
		byID:          byID,
	}
}

// Start binds cfg, registers the Meta DDL stage driver and per-shard backfill
// tasks, and wakes them for initial discovery and orphan cleanup.
func (r *Runner) Start(cfg Config) {
	r.cfg.Store(&cfg)
	r.metaTask.Store(r.executor.Register("job ddl coordinator", background.Autonomous, r.metaStep, r.stopOnFailure))
	for _, w := range r.workers {
		w.task.Store(r.executor.Register("job worker "+string(w.shardID), background.Autonomous, func(ctx context.Context) (background.Next, error) {
			return r.shardStep(ctx, w)
		}, r.stopOnFailure))
	}
	r.WakeAll()
}

// WakeMeta wakes the Meta DDL stage driver.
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
// orphan 0x27 progress keys before processing backfill chunks.
func (r *Runner) WakeShard(shardID ids.ShardID, sweepOrphans bool) {
	if r == nil {
		return
	}
	w, ok := r.byID[shardID]
	if !ok {
		r.WakeMeta()
		return
	}
	if sweepOrphans {
		w.sweepNeeded.Store(true)
	}
	if t := w.task.Load(); t != nil {
		t.Wake()
	}
}

// WakeAll wakes the Meta stage driver and every Data Shard worker.
func (r *Runner) WakeAll() {
	if r == nil {
		return
	}
	r.WakeMeta()
	for _, w := range r.workers {
		if t := w.task.Load(); t != nil {
			t.Wake()
		}
	}
}

// Close stops the Meta stage driver and every Data Shard worker.
func (r *Runner) Close() error {
	if r == nil {
		return nil
	}
	var err error
	if t := r.metaTask.Load(); t != nil {
		if terr := t.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = errors.Join(err, terr)
		}
	}
	for _, w := range r.workers {
		t := w.task.Load()
		if t == nil {
			continue
		}
		if terr := t.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = errors.Join(err, terr)
		}
	}
	return err
}
