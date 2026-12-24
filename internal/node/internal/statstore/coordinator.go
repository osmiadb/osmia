// Package statstore accumulates per-shard statement_stats (0x07) deltas in
// memory, flushes them in bounded chunks via shardcommit every minute,
// atomically hides evicting periods behind minVisiblePeriod before chunked
// deletion, and streams merged persisted+unsaved views in O(shards) memory.
//
// # Invariants
//
//   - s.mu is strictly a leaf lock: no KV read, commit, DiskState read,
//     testport hook, or external callback runs while s.mu is held.
//   - All leadership-scoped state lives inside opt.Val[leaderTerm] tagged with
//     a monotonic termID. Stale load, flush, and eviction completions from an
//     ended term fail the termID check and never mutate a newer term.
//   - Each shard runs at most one serialized background.Maintenance task, so
//     at most one flush chunk is active per shard at any instant. Every active
//     chunk transitions atomically under s.mu through the sealed chunkState
//     variants (swapped -> chunkBuilding -> chunkInFlight -> retired), so
//     concurrent readers never observe a visibility gap.
//   - PreApplyEntry moves a matching chunkInFlight flush into retired tagged
//     with its exact applied entry LSN before the State Machine applies that
//     entry. retired lives outside leaderTerm so reader pins survive
//     OnSteppedDown. Readers register a floor pin before opening a State
//     Machine View and capture pending, swapped, chunk, and every retired
//     batch whose appliedLSN is strictly greater than view.LSN(), guaranteeing
//     zero double-counts and zero gaps across every LSN boundary.
//   - Each period's known and persisted pair sets live in one periodPairs
//     record with one shared lifetime (at most the current and previous period,
//     plus any period that currently holds unsaved deltas).
//   - Each leadership term performs one read-only load on its first step so
//     idle shards enforce 14-day expiry, resume deletions below
//     minVisiblePeriod, and report persisted osmia_statement_stats_bytes
//     without waiting for new traffic. Subsequent idle ticks perform zero KV
//     reads and zero commits and sleep until nextFlush.
//   - pending swaps into swapped only when nextFlush has elapsed, so
//     continuous traffic cannot starve eviction or spin tiny flushes.
//   - Flush and eviction commits absorb only DISK_FULL, LEADER_UNAVAILABLE,
//     and COMMIT_RESULT_UNKNOWN. Unknown outcomes retain chunkInFlight until
//     PreApplyEntry or OnSteppedDown instead of merging back into pending.
//     Unexpected errors propagate to StopOnFailure.
//   - DISK_FULL state has one owner: the newest diskmon.TransitionGen seen by
//     the shard (from cfg.DiskState in onBecameLeader, and from
//     OnDiskTransition) together with diskFullPeriod. An older or repeated
//     TransitionGen is ignored, so callbacks that arrive out of order cannot
//     leave the shard in DISK_FULL. RecordStatement, flushStep,
//     restoreBuildingToSwapped, and transitionBuildingToInFlight read that
//     state under s.mu without polling cfg.DiskState. While the state is
//     DISK_FULL, finished periods (< currentPeriod) are discarded from memory
//     once per period (O(1) once curPeriod <= diskFullCut) and nothing is
//     flushed; the ongoing currentPeriod remains visible in memory until it
//     ends or DiskFull clears. A failed flush with DISK_FULL discards finished
//     periods (< currentPeriod) without modifying the TransitionGen or
//     diskFullPeriod.
//   - Eviction always commits an updated minVisiblePeriod key alone and waits
//     until applied before deleting any row keys below that period in chunks
//     of at most EvictMaxKeys keys.
//   - Flushes and evictions never set CatalogChange, so CatalogVersion is
//     unchanged.
package statstore

import (
	"errors"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

const (
	// FlushInterval is the interval between periodic statement_stats flushes.
	FlushInterval = time.Minute
	// FlushMaxKeys bounds the number of keys written in one flush commit.
	FlushMaxKeys = 512
	// FlushMaxBytes bounds the encoded key+value bytes written in one flush commit.
	FlushMaxBytes = 2 << 20
	// EvictMaxKeys bounds the number of keys deleted in one eviction commit.
	EvictMaxKeys = 4096
	// MaxPairsPerPeriod bounds distinct (tag, fingerprint) pairs recorded per
	// shard per 10-minute period before overflowing into the "other" row.
	MaxPairsPerPeriod = 5000
	// RetentionPeriod is the maximum age of persisted statement_stats periods.
	RetentionPeriod = 14 * 24 * time.Hour
	// MaxBytesPerShard is the per-shard capacity cap for persisted
	// statement_stats keys and values.
	MaxBytesPerShard = 128 << 20
)

// View is the State Machine snapshot interface read by statstore.
type View interface {
	LSN() logentry.LSN
	CatalogVersion() logentry.LSN
	Get(key []byte) (value []byte, found bool, err error)
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	Cursor() (cursor.RangeCursor, error)
	Close() error
}

// ShardConfig wires one shard into a Coordinator.
//
//exhaustruct:enforce
type ShardConfig struct {
	ID           ids.ShardID
	OpenView     func() (View, error)
	AppliedLSN   func() (logentry.LSN, error)
	WaitApplied  func(lsn logentry.LSN) <-chan struct{}
	Leading      func() (shardcommit.Leader, error)
	LeaderTime   func() time.Time
	Stopped      func() <-chan struct{}
	BeforeCommit func(*commitrequest.Request)
}

// Config configures a Coordinator.
//
//exhaustruct:enforce
type Config struct {
	Clock         clock.Clock
	Executor      *background.Executor
	DiskState     func() diskmon.TransitionGen
	StopOnFailure func(error)
	Shards        []ShardConfig
}

// Coordinator owns statement_stats accumulators, background flush tasks, and
// streaming readers for all shards on a node.
type Coordinator struct {
	clk           clock.Clock
	executor      *background.Executor
	diskState     func() diskmon.TransitionGen
	stopOnFailure func(error)
	order         []ids.ShardID
	shards        map[ids.ShardID]*shardState

	taskMu sync.Mutex
	tasks  map[ids.ShardID]*background.Task
}

// New constructs a Coordinator for cfg.Shards without registering background
// tasks yet; call StartShard once a shard is ready to run maintenance.
func New(cfg Config) *Coordinator {
	diskState := cfg.DiskState
	if diskState == nil {
		diskState = func() diskmon.TransitionGen { return 0 }
	}
	stop := cfg.StopOnFailure
	if stop == nil {
		stop = func(error) {}
	}
	order := make([]ids.ShardID, len(cfg.Shards))
	shards := make(map[ids.ShardID]*shardState, len(cfg.Shards))
	for i, sc := range cfg.Shards {
		order[i] = sc.ID
		shards[sc.ID] = newShardState(sc, cfg.Clock, diskState)
	}
	return &Coordinator{
		clk:           cfg.Clock,
		executor:      cfg.Executor,
		diskState:     diskState,
		stopOnFailure: stop,
		order:         order,
		shards:        shards,
		tasks:         make(map[ids.ShardID]*background.Task, len(cfg.Shards)),
	}
}

// Recorder returns the queryprocessor.StatsRecorder for shardID, or nil if
// shardID is not registered.
func (c *Coordinator) Recorder(shardID ids.ShardID) queryprocessor.StatsRecorder {
	if s, ok := c.shards[shardID]; ok {
		return s
	}
	return nil
}

// StartShard registers shardID's periodic background.Maintenance task. Calling
// StartShard twice for the same shard is a no-op.
func (c *Coordinator) StartShard(shardID ids.ShardID) {
	s, ok := c.shards[shardID]
	if !ok || c.executor == nil {
		return
	}
	c.taskMu.Lock()
	if _, exists := c.tasks[shardID]; exists {
		c.taskMu.Unlock()
		return
	}
	task := c.executor.Register("statement stats "+string(shardID), background.Maintenance, s.flushStep, c.stopOnFailure)
	c.tasks[shardID] = task
	c.taskMu.Unlock()
	task.Wake()
}

// CloseShard stops and removes shardID's background task if running.
func (c *Coordinator) CloseShard(shardID ids.ShardID) error {
	c.taskMu.Lock()
	task, ok := c.tasks[shardID]
	if ok {
		delete(c.tasks, shardID)
	}
	c.taskMu.Unlock()
	if !ok {
		return nil
	}
	return task.Close()
}

// OnBecameLeader starts a fresh leadership term for shardID and wakes its
// maintenance task if registered.
func (c *Coordinator) OnBecameLeader(shardID ids.ShardID) {
	s, ok := c.shards[shardID]
	if !ok {
		return
	}
	s.onBecameLeader()
	c.taskMu.Lock()
	task := c.tasks[shardID]
	c.taskMu.Unlock()
	if task != nil {
		task.Wake()
	}
}

// OnSteppedDown clears shardID's active leadership term and unsaved deltas
// while retaining retired batches pinned by active readers.
func (c *Coordinator) OnSteppedDown(shardID ids.ShardID) {
	if s, ok := c.shards[shardID]; ok {
		s.onSteppedDown()
	}
}

// OnDiskTransition applies the DISK_FULL transition gen to every shard unless a
// shard already holds a newer one. Entering DISK_FULL discards finished periods
// even if the disk recovers before the next flush tick, and leaving it discards
// the periods that ended while it was active.
func (c *Coordinator) OnDiskTransition(gen diskmon.TransitionGen) {
	for _, id := range c.order {
		c.shards[id].onDiskTransition(gen)
	}
}

// HasInFlight reports whether shardID currently has an unapplied flush batch
// waiting for PreApplyEntry.
func (c *Coordinator) HasInFlight(shardID ids.ShardID) bool {
	s, ok := c.shards[shardID]
	if !ok {
		return false
	}
	return s.hasInFlight()
}

// PreApplyEntry notifies shardID before the State Machine applies entry lsn.
// If muts matches the shard's in-flight flush, its deltas move to retired
// tagged with lsn so concurrent readers at lsn-1 include them and readers at
// lsn exclude them.
func (c *Coordinator) PreApplyEntry(shardID ids.ShardID, lsn logentry.LSN, muts []logentry.Mutation) {
	if s, ok := c.shards[shardID]; ok {
		s.preApplyEntry(lsn, muts)
	}
}

// OpenStreams opens ordered per-shard statement_stats streams across all
// registered shards for sysview.MergeStatementStatsStreams.
func (c *Coordinator) OpenStreams() ([]sysview.StatementStatsStream, error) {
	out := make([]sysview.StatementStatsStream, 0, len(c.order))
	for _, id := range c.order {
		st, err := c.shards[id].openStream()
		if err != nil {
			for _, prev := range out {
				err = errors.Join(err, prev.Close())
			}
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

// Metrics returns leader-only osmia_statement_stats_* gauge values for every
// shard currently led by this node.
func (c *Coordinator) Metrics() []metrics.StatementStats {
	out := make([]metrics.StatementStats, 0, len(c.order))
	for _, id := range c.order {
		if st, ok := c.shards[id].metricsSnapshot(); ok {
			out = append(out, st)
		}
	}
	return out
}
