// Package statstore accumulates per-shard statement_stats (0x07) and
// tenant_stats (0x25) deltas in memory, flushes them in bounded chunks via
// shardcommit every minute, atomically hides evicting periods behind
// minVisiblePeriod before chunked deletion, and streams merged
// persisted+unsaved views in O(shards) memory.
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
//     continuous traffic cannot starve eviction or spin tiny flushes. A new
//     term sets nextFlush one FlushInterval ahead, so no flush commit follows
//     OnBecameLeader before that.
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
//     once per period (O(1) once curPeriod == diskFullCut) and nothing is
//     flushed; when curPeriod moves before diskFullCut, diskFullCut moves back
//     to curPeriod so present records stay visible. The ongoing currentPeriod
//     remains visible in memory until it ends or DiskFull clears. A failed
//     flush with DISK_FULL discards finished periods (< currentPeriod) without
//     modifying the TransitionGen or diskFullPeriod.
//   - Eviction always commits an updated minVisiblePeriod key alone and waits
//     until applied before deleting any row keys below that period in chunks
//     of at most EvictMaxKeys keys.
//   - Tenant statistics (0x25) enforce PURGE TENANT non-revival in one term:
//     a new term sets leaderFloorLSN at OnBecameLeader to the higher of
//     AppliedLSN and the LSN of the last entry given to PreApplyEntry, which
//     the shard keeps also without a term, and drops tenant-scoped
//     SnapshotOrigin and CommitOrigin samples strictly below it (Global
//     tenantless rows use SnapshotOrigin{} and are exempt). Purges
//     inside a term record purgedAt[tenant] = purgeLSN for an exact
//     TenantStatsSpan(tenant.Scope()) TableDeleteRange; SnapshotOrigin samples
//     with origin < purgeLSN and CommitOrigin samples with origin <= purgeLSN
//     are dropped. Evicting an oldest purgedAt entry at maxPurgedAtEntries
//     raises leaderFloorLSN to that entry's LSN so bounded memory never
//     revives a purged tenant.
//   - Tenant byte and persisted-tenant accounting updates strictly in LSN
//     order inside PreApplyEntry (for flushes, evictions, and exact
//     TenantStatsSpan purges) by reading the pre-entry state before acquiring
//     s.mu. Zero-byte entries are deleted from periodBytes. Term load carries
//     its view LSN and reloads if the view is before a stats or purge entry
//     that passed PreApplyEntry in the term, or before the last entry that
//     passed it before the term.
//   - openStream hides tenantChunkInFlight deltas of a purged tenant when
//     purgedAt[tenant].lsn > snapLSN and viewLSN >= purgedAt[tenant].lsn (or
//     when snapLSN < leaderFloorLSN and viewLSN >= leaderFloorLSN), keeping
//     puts intact for matchesFlushMutations.
//   - Data shards cap distinct tenants per 10-minute period at
//     MaxTenantsPerPeriod (enforced both at record time and against persisted
//     tenants at flush and term load) and overflow into (NULL, NULL, TRUE).
//     The Global Shard never writes is_other. Eviction seek-jumps over live
//     (tenant, mark, period_start) groups.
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
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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
	MaxPairsPerPeriod      = 5000
	smallMaxPairsPerPeriod = 16
	// RetentionPeriod is the maximum age of persisted statement_stats periods.
	RetentionPeriod = 14 * 24 * time.Hour
	// MaxBytesPerShard is the per-shard capacity cap for persisted
	// statement_stats keys and values.
	MaxBytesPerShard = 128 << 20
)

func maxPairsPerPeriod() int {
	return int(testport.Threshold(MaxPairsPerPeriod, smallMaxPairsPerPeriod))
}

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
	ID                ids.ShardID
	EnableTenantStats bool
	IsGlobal          bool
	OpenView          func() (View, error)
	AppliedLSN        func() (logentry.LSN, error)
	WaitApplied       func(lsn logentry.LSN) <-chan struct{}
	Leading           func() (shardcommit.Leader, error)
	LeaderTime        func() time.Time
	Stopped           func() <-chan struct{}
	BeforeCommit      func(*commitrequest.Request)
}

// Config configures a Coordinator.
//
//exhaustruct:enforce
type Config struct {
	Clock clock.Clock
	// DeletableUpTo returns the cutoff up to which age-based evictions may
	// remove periods (min(W, D)). Required; New panics when nil.
	DeletableUpTo func() ids.EpochMicros
	// Executor is required; New panics when nil.
	Executor      *background.Executor
	DiskState     func() diskmon.TransitionGen
	StopOnFailure func(error)
	Shards        []ShardConfig
}

// Coordinator owns statement_stats and tenant_stats accumulators, background
// flush tasks, and streaming readers for all shards on a node.
type Coordinator struct {
	clk           clock.Clock
	executor      *background.Executor
	diskState     func() diskmon.TransitionGen
	stopOnFailure func(error)
	order         []ids.ShardID
	shards        map[ids.ShardID]*shardState

	taskMu      sync.Mutex
	tasks       map[ids.ShardID]*background.Task
	tenantTasks map[ids.ShardID]*background.Task
}

// New constructs a Coordinator for cfg.Shards without registering background
// tasks yet; call StartShard once a shard is ready to run maintenance.
func New(cfg Config) *Coordinator {
	if cfg.DeletableUpTo == nil {
		panic("statstore.New: DeletableUpTo is required")
	}
	if cfg.Executor == nil {
		panic("statstore.New: Executor is required")
	}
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
		shards[sc.ID] = newShardState(sc, cfg.Clock, cfg.Executor, cfg.DeletableUpTo, diskState)
	}
	return &Coordinator{
		clk:           cfg.Clock,
		executor:      cfg.Executor,
		diskState:     diskState,
		stopOnFailure: stop,
		order:         order,
		shards:        shards,
		tasks:         make(map[ids.ShardID]*background.Task, len(cfg.Shards)),
		tenantTasks:   make(map[ids.ShardID]*background.Task, len(cfg.Shards)),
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

// RecordDelivery records delivered_event_count for a committed Consumer, Queue,
// or Schedule delivery batch on shardID.
func (c *Coordinator) RecordDelivery(shardID ids.ShardID, origin queryprocessor.CommitOrigin, commitTime time.Time, tn keyspace.Tenant, count uint64) {
	if s, ok := c.shards[shardID]; ok && s.tenant != nil {
		s.tenant.recordDelivery(origin, commitTime, tn, count)
	}
}

// RecordScheduleFire records emitted_event_count for an automatic Schedule
// firing on shardID (attributed to the Global tenantless row).
func (c *Coordinator) RecordScheduleFire(shardID ids.ShardID, origin queryprocessor.CommitOrigin, commitTime time.Time, count uint64) {
	if s, ok := c.shards[shardID]; ok && s.tenant != nil {
		s.tenant.recordScheduleFire(origin, commitTime, count)
	}
}

// RecordWatchPhase1Tenant records the initial evaluation elapsed time and
// scanned bytes of a Watch RPC on shardID without incrementing query_count.
func (c *Coordinator) RecordWatchPhase1Tenant(shardID ids.ShardID, origin queryprocessor.SnapshotOrigin, tn keyspace.Tenant, period ids.StatsPeriodStart, elapsedUs, scanBytes uint64) {
	if s, ok := c.shards[shardID]; ok && s.tenant != nil {
		s.tenant.recordWatchPhase1(origin, tn, period, elapsedUs, scanBytes)
	}
}

// RecordTenantTx records a transaction or DML job chunk delta on shardID.
func (c *Coordinator) RecordTenantTx(shardID ids.ShardID, entry TenantTxEntry) {
	if s, ok := c.shards[shardID]; ok && s.tenant != nil {
		s.tenant.recordTx(entry)
	}
}

// StartShard registers shardID's periodic background.Maintenance tasks. Calling
// StartShard twice for the same shard is a no-op.
func (c *Coordinator) StartShard(shardID ids.ShardID) {
	s, ok := c.shards[shardID]
	if !ok {
		return
	}
	var wakeStmt, wakeTenant *background.Task
	c.taskMu.Lock()
	if _, exists := c.tasks[shardID]; !exists {
		t := c.executor.Register("statement stats "+string(shardID), background.Maintenance, s.flushStep, c.stopOnFailure)
		c.tasks[shardID] = t
		wakeStmt = t
	}
	if s.tenant != nil {
		if _, exists := c.tenantTasks[shardID]; !exists {
			t := c.executor.Register("tenant stats "+string(shardID), background.Maintenance, s.tenant.flushStep, c.stopOnFailure)
			c.tenantTasks[shardID] = t
			wakeTenant = t
		}
	}
	c.taskMu.Unlock()
	if wakeStmt != nil {
		wakeStmt.Wake()
	}
	if wakeTenant != nil {
		wakeTenant.Wake()
	}
}

// CloseShard stops and removes shardID's background tasks if running.
func (c *Coordinator) CloseShard(shardID ids.ShardID) error {
	c.taskMu.Lock()
	task, ok := c.tasks[shardID]
	if ok {
		delete(c.tasks, shardID)
	}
	ttask, tok := c.tenantTasks[shardID]
	if tok {
		delete(c.tenantTasks, shardID)
	}
	c.taskMu.Unlock()
	var err error
	if ok {
		err = errors.Join(err, task.Close())
	}
	if tok {
		err = errors.Join(err, ttask.Close())
	}
	return err
}

// OnBecameLeader starts a fresh leadership term for shardID and wakes its
// maintenance tasks if registered.
func (c *Coordinator) OnBecameLeader(shardID ids.ShardID) {
	s, ok := c.shards[shardID]
	if !ok {
		return
	}
	s.onBecameLeader()
	if s.tenant != nil {
		s.tenant.onBecameLeader()
	}
	c.taskMu.Lock()
	task := c.tasks[shardID]
	ttask := c.tenantTasks[shardID]
	c.taskMu.Unlock()
	if task != nil {
		task.Wake()
	}
	if ttask != nil {
		ttask.Wake()
	}
}

// OnSteppedDown clears shardID's active leadership term and unsaved deltas
// while retaining retired batches pinned by active readers.
func (c *Coordinator) OnSteppedDown(shardID ids.ShardID) {
	if s, ok := c.shards[shardID]; ok {
		s.onSteppedDown()
		if s.tenant != nil {
			s.tenant.onSteppedDown()
		}
	}
}

// OnDiskTransition applies the DISK_FULL transition gen to every shard unless a
// shard already holds a newer one. Entering DISK_FULL discards finished periods
// even if the disk recovers before the next flush tick, and leaving it discards
// the periods that ended while it was active.
func (c *Coordinator) OnDiskTransition(gen diskmon.TransitionGen) {
	for _, id := range c.order {
		s := c.shards[id]
		s.onDiskTransition(gen)
		if s.tenant != nil {
			s.tenant.onDiskTransition(gen)
		}
	}
}

// PreApplyEntry notifies shardID before the State Machine applies entry lsn.
// If muts matches the shard's in-flight flush, its deltas move to retired
// tagged with lsn so concurrent readers at lsn-1 include them and readers at
// lsn exclude them. Any PURGE TENANT 0x25 range delete records non-revival
// state and discards pending deltas for that tenant.
func (c *Coordinator) PreApplyEntry(shardID ids.ShardID, lsn logentry.LSN, muts []logentry.Mutation) {
	if s, ok := c.shards[shardID]; ok {
		s.preApplyEntry(lsn, muts)
		if s.tenant != nil {
			s.tenant.preApplyEntry(lsn, muts)
		}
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

// OpenTenantStreams opens ordered per-shard tenant_stats streams across all
// shards with tenant stats enabled, filtered by ownsTenant from one ShardMap
// epoch.
func (c *Coordinator) OpenTenantStreams(ownsTenant func(ids.ShardID, keyspace.Tenant) bool) ([]sysview.TenantStatsStream, error) {
	out := make([]sysview.TenantStatsStream, 0, len(c.order))
	for _, id := range c.order {
		s := c.shards[id]
		if s.tenant == nil {
			continue
		}
		shardID := id
		owns := func(tn keyspace.Tenant) bool {
			return ownsTenant == nil || ownsTenant(shardID, tn)
		}
		st, err := s.tenant.openStream(owns)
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

// TenantMetrics returns leader-only osmia_tenant_stats_* gauge values for
// every data shard currently led by this node.
func (c *Coordinator) TenantMetrics() []metrics.TenantStats {
	out := make([]metrics.TenantStats, 0, len(c.order))
	for _, id := range c.order {
		s := c.shards[id]
		if s.tenant == nil {
			continue
		}
		if st, ok := s.tenant.metricsSnapshot(); ok {
			out = append(out, st)
		}
	}
	return out
}
