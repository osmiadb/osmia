// Package node is the node. It puts the responsibilities together: the
// shared CommitLog, per-shard Journals, Storage, Adjudicators, CatalogSyncer,
// and Query Processors. It starts them, holds the role, and stops them.
//
// A node touches no state of the whole process. Its owner gives it the disk,
// the clock, the registry of the metrics, and the function that stops the
// owner after a failure. So one process can hold several nodes, as a test
// does.
//
// # Shards
//
// A node runs 10 shards: "meta" (catalog, auth, and ShardMap), "global"
// (global shared tables and tenantless events), and "shard_1".."shard_8"
// (tenant Data Shards). All 10 shards share one CommitLog (a mem.Cluster
// for Options.InMemory), one kv.Pool, and one catalog.Versions cache, while
// each shard owns an independent State Machine, Journal, Adjudicator, and
// Query Processor. Options.Journals can
// give the Journal of each shard in place of the CommitLog, such as the
// Journals of a simulated cluster of several nodes. The State Machine of
// "meta" holds no stream and no table with a projection, so it opens with
// statemachine.Options.CatalogOnly: no Stream layer and no Columnar Store.
//
// The KV Stores, the Columnar Stores, the Stream layers, and the snapshots
// of the storage of all the shards read their files through the one pool of
// open files of the kv.Pool, so the node has one bound on the files that it
// keeps open.
//
// # Memory
//
// The node splits Options.MemoryBudget into the pools of a
// memlimit.Budget, which all its shards share: the active and frozen
// memtables of the kv.Pool, the cache of the column chunks, and the caches
// of the Adjudicators. The history of the committed writes of each
// Adjudicator, and of the projection of the SHARED tables, holds its memory
// in the CommitHistory account of the budget, which lowers the limits of the
// pools and drops its oldest segments when all histories together pass the
// history limit of the budget. With no budget, the pools keep their own bounds
// while the accounts of the budget still track live bytes.
//
// # SHARED tables
//
// The node maintains the Global Shard's catalog and SHARED-table projection
// through internal/node/internal/refkv (stored in RefKVDir on disk or in
// memory). On each Global Shard apply, the node projects the entry through
// Store.ApplyEntry before applying it to the State Machine. On each Global
// Shard checkpoint, the node flushes the projection. On each Global Shard
// snapshot install, the node rebuilds the projection and resets the history
// floor.
//
// Tenant Shards read SHARED tables from the projection and commit through
// Source.CommitShared; tenant snapshots wait for the tenant's ref tickets
// first. The Global Shard Adjudicator enforces Options.MaxSharedDataBytes
// (1 GiB by default) using the projection bytes plus appended entries.
//
// # Leadership
//
// The node leads each shard while the Journal of the shard says so, one term
// after another, as leader.go says. A snapshot that the Journal of a shard
// takes or installs goes to the State Machine, as snapshot.go says.
//
// # Checkpoints
//
// When pending WAL bytes in the gate reach Options.CheckpointAmount, or when
// checkpointTime elapses on the clock of the node after the first
// uncheckpointed entry, a background stage cuts the CommitLog, waits for
// shard apply up to the committed LSNs without holding the checkpoint turn,
// flushes every shard whose AppliedLSN() advanced past its saved LSN, updates
// saved under the shard apply lock, and notifies ShardLog.Checkpointed outside
// the apply lock so CommitLog fsyncs and unlinks never block Apply. Direct
// Checkpoint calls run cut, flush, and notify without waiting for apply.
// While pending WAL bytes reach three times Options.CheckpointAmount, new
// appends wait before entering the Journal without delaying apply.
// internal/node/internal/checkpointer owns the triggers, stage, timer task,
// and turn serializing checkpoints with snapshot installs and Close.
//
// # Background work
//
// The background work of the node runs as tasks and stages of the executor of
// Options.Executor, owned by internal/node/internal/checkpointer,
// internal/node/internal/colbuild, internal/node/internal/streamupkeep, and
// internal/outbox.
//
// # Streams over time
//
// Each Data Shard leader runs the transitions of each Stream over time with
// requests to its Adjudicator, in a pass over the Data Shards. A
// StreamPromote makes the scheduled events whose visible_at came visible,
// and a StreamExpire deletes the visible events of a Stream with a max_age
// that have been visible for max_age or longer. Each entry of either changes
// at most commitrequest.MaxPromotedEvents or commitrequest.MaxExpiredEvents
// events, and the pass sends requests until one changes no event and writes
// no entry, one request in each step. So a pass over the shards writes
// nothing when no event became visible or expired. The Adjudicator also
// makes the due events of a Stream visible before it decides any request
// that references the Stream, with the same StreamPromote, so the pass only
// finds the events that no request needed. When the pass leaves a shard, it
// sets the time of the next transition of the shard: the time at which its
// next scheduled event becomes visible, its next event expires, or its
// Consumers change.
//
// A pass of its own, the retirement, retires the positions of the Stream
// layer that TRUNCATE STREAM and PURGE TENANT left: those delete only the
// keys of the events, because the positions of one tenant are scattered.
// The first key of the index of the lowest positions of the live events of
// the tenants of a Stream is the lowest position of a live event, visible
// or scheduled. A scheduled event can be at a lower position than every
// visible event, because it becomes visible after the events emitted after
// it. Every position below the lowest live one is dead, and the retirement
// deletes the ones that are not deleted yet with a StreamDelete, at most the
// retired-range limit of internal/node/internal/streamupkeep in one entry.
// Then the deleted positions below the lowest live event are one run, and the
// segments wholly below it retire.
// The retirement changes no answer, so it runs also while the autonomous
// work is paused.
//
// The pass of the transitions runs at the earliest time of the next
// transition of the shards, at most the sweep interval of
// internal/node/internal/streamupkeep after the start of the
// last pass, on the clock of the node, at once when AdvanceTransitions asks
// for it, and when a snapshot of a Data Shard is taken after the time of
// the next transition of the shard. The last wakes the pass and does not
// wait for it: a snapshot can be taken while a run alone holds the
// Adjudicator, which the pass needs.
//
// The time of the next transition of a shard is the earliest deadline that
// the reads of the last pass on the shard found, or that a commit on the
// shard left since then. The Adjudicator gives the deadline of each
// committed request, the NextDue of its answer, once the Journal committed
// its entry, and the kinds of the deadlines are closed
// (adjudicator.DeadlineKind). A deadline before the time for which the pass
// waits wakes it, and the step that it wakes waits for the new time when
// nothing else woke the pass. So an idle shard runs a pass only at its
// deadlines, and the sweep interval after the last pass, which catches a
// deadline that no commit gave.
//
// A write that leaves work for a pass that no time drives wakes it too: a
// change of the catalog that a Data Shard applies, which can add a Consumer
// or change where it starts, wakes the pass of the transitions, and a
// TRUNCATE STREAM or a PURGE TENANT wakes the retirement. The retirement runs
// only on such
// wakes, at the start of the leader, and after the retry interval of
// internal/node/internal/streamupkeep following an entry that did not commit.
// A commit wakes a pass once the Journal committed its entry, which the shard
// can apply later, so each step of a pass first waits until its shard applied
// every committed entry.
//
// The drop of a Stream on Meta reaches each Data Shard through the
// CatalogSyncer, which adds the deletion of the keys of the events and of
// the counts of the Stream, and its drop from the Stream layer.
//
// # Consumers
//
// The Adjudicator of each Data Shard decides the deliveries and the
// settlements of its events. The node gives it the Consumers of the catalog
// of the shard: their settings, and the Consumers of each Stream, each of
// which takes every event of its Stream. A worker attaches to a Consumer with
// Subscribe and asks for events with credits, and the node asks the shards
// that can have events to deliver for deliveries, in turn, and gives the
// events to the workers with credits. The pass of the transitions runs the
// backfill of the Consumers, the expiry of their deliveries, and the limits
// of their DLQs, and runs again at the next deadline of a delivery. A step
// reads what the Adjudicator holds of the deliveries of a Consumer, under
// its token of serial, only for a Consumer with deliveries on the shard. Each request of a Consumer first catches the
// catalog of its shard up with Meta, so that it takes the last settings of
// the Consumer. A SIGTERM ends the workers through the server, and Close
// closes the dispatchers before the shards.
package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/catobserver"
	"github.com/osmiadb/osmia/internal/node/internal/catsync"
	"github.com/osmiadb/osmia/internal/node/internal/checkpointer"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/dbid"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/eventupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/node/internal/jwks"
	"github.com/osmiadb/osmia/internal/node/internal/nodemetrics"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/statstore"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/tablettl"
	"github.com/osmiadb/osmia/internal/node/internal/termclock"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// DefaultShardID is the default Data Shard identifier used by single-shard
// boundary helpers.
const DefaultShardID = shardmap.GlobalID

// RefKVDir holds the projection of the SHARED tables in the data directory.
const RefKVDir = refkv.Dir

// The directories in the data directory.
const (
	// WALDir holds the node-shared CommitLog.
	WALDir = "wal"
	// ShardsDir holds per-shard State Machine directories (<DataDir>/shards/<shard_id>).
	ShardsDir = "shards"
)

// LSN is the position of an entry in the log of a shard. A catalog version
// and the version of a subscription are LSNs.
type LSN = logentry.LSN

// AllShardIDs returns the canonical 10 shard IDs of a node in deterministic
// order: "meta", "global", "shard_1".."shard_8".
func AllShardIDs() []ids.ShardID {
	data := shardmap.DefaultDataShardIDs()
	shards := make([]ids.ShardID, 0, 2+len(data))
	shards = append(shards, shardmap.MetaID, shardmap.GlobalID)
	shards = append(shards, data...)
	return shards
}

// ShardDir returns the State Machine directory path for shardID under dataDir.
func ShardDir(dataDir string, shardID ids.ShardID) string {
	return filepath.Join(dataDir, ShardsDir, string(shardID))
}

const (
	checkpointAmount      = 64 << 20
	smallCheckpointAmount = 4 << 10
)

// checkpointTime is the longest time from the apply of the first entry after
// a checkpoint to the next checkpoint. An entry that comes while a checkpoint
// flushes keeps the CommitLog segment of the entries before it until the next
// checkpoint. So the bytes of deleted data stay in the CommitLog for at most
// two checkpointTime and the time of two flushes, which must be under an hour.
const checkpointTime = 25 * time.Minute

// Options are the settings of a node.
type Options struct {
	FS               vfs.FS
	Dir              string
	InMemory         bool
	Clock            clock.Clock
	Metrics          *metrics.Registry
	Stop             func(ctx context.Context, err error) error
	CheckpointAmount int64
	SegmentSize      int64
	MemoryBudget     int64
	MemoryLimit      int64
	// Executor is the executor of the background work of the node, of its
	// CommitLog, and of its KV Stores. When it is nil, Open makes one of
	// its own in the free mode, and Close closes it.
	Executor *background.Executor
	// Journals, when it is not nil, holds the Journal of each shard, by the
	// ID of the shard, in place of the shards of a CommitLog that Open
	// opens. It must hold a Journal for each shard. The node closes them.
	Journals map[ids.ShardID]journal.Log
	// MaxSharedDataBytes is the limit of the bytes of the data of the
	// SHARED tables. When it is 0 or less, the limit is 1 GiB.
	MaxSharedDataBytes int64
	// Logger, when it is not nil, gets the events that the node logs.
	Logger *logging.Logger
	// AuthEnabled controls whether Meta auth catalog snapshots report
	// authentication as enabled.
	AuthEnabled bool
	// NodeID identifies this node in node-local system views. When empty,
	// single-node views report "local".
	NodeID string
	// Quiesce persists background_paused = true on Meta before catalog sync,
	// data shard processors, background loops, or RPC serving start.
	Quiesce bool
	// Backup configures WAL and base checkpoint shipping to one destination.
	// When nil, no backup is shipped.
	Backup *backup.Options
	// RetainWALUntilShipped retains closed CommitLog segments until shipped
	// even when Backup is nil, for offline commands that open a data directory
	// with a backup without contacting the destination.
	RetainWALUntilShipped bool
	// HoldForTakeover opens a stopped data directory under wal/LOCK with
	// RetainUntilShipped enabled and without starting background work,
	// checkpointing, updating uptime, or refusing sending/asked takeover state.
	HoldForTakeover bool
	testOptions
}

type termState struct {
	term logentry.Term
	adj  *adjudicator.Adjudicator
}

type shardUnit struct {
	id      ids.ShardID
	log     journal.Log
	machine *statemachine.Machine
	run     *journalRun
	applyMu sync.Mutex
	saved   logentry.LSN
	history *commithistory.CommitHistory
	// state holds the term and Adjudicator that the node leads on the shard,
	// or nil while the node does not lead the shard or is not ready.
	state atomic.Pointer[termState]
	// watch is the stage that watches the leadership of the shard, after
	// Lead.
	watch         *background.Stage
	proc          *queryprocessor.Processor
	pendingAudits *queryprocessor.PendingAudits
}

func (sh *shardUnit) currentAdj() *adjudicator.Adjudicator {
	if cur := sh.state.Load(); cur != nil {
		return cur.adj
	}
	return nil
}

func (sh *shardUnit) catalogVersion() logentry.LSN {
	return sh.machine.Views().CatalogVersion()
}

// clusterLog holds the Journals of the shards of a node: a CommitLog on the
// disk, or a Cluster in memory for --in-memory.
type clusterLog interface {
	// Cut rotates the active segment when it holds entries so entries
	// committed before Cut sit in sealed segments.
	Cut() error
	// ShardIDs returns the shard IDs registered in the log.
	ShardIDs() []ids.ShardID
	// ScanShardRange streams committed entries of shardID in (afterLSN, upToLSN]
	// in LSN order.
	ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error
	// UnshippedBytes returns WAL bytes retained solely for backup shipping.
	UnshippedBytes() int64
	// MarkShipped advances shardID's shipped LSN monotonically to lsn.
	MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error
	// SetCloneFloor pins or advances shardID's clone floor when floor is Some,
	// or releases it when floor is None.
	SetCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error
	// PinnedCloneBytes returns WAL bytes retained by active clone floors.
	PinnedCloneBytes() int64
	// OldestPinnedCloneSegmentAge returns the monotonic age of the oldest
	// closed segment blocked by a clone floor.
	OldestPinnedCloneSegmentAge() opt.Val[time.Duration]
	// OldestSegmentAge returns the monotonic age of the oldest surviving WAL
	// segment.
	OldestSegmentAge() opt.Val[time.Duration]
	// Close stops every Journal of the shards.
	Close() error
}

// Node is a multi-shard node. Open returns it.
type Node struct {
	// cluster holds the Journals of the shards, or is nil when the options
	// give the Journals.
	cluster clusterLog
	pool    *kv.Pool
	// memory is the budget of the memory of the node, which the memtables
	// of the KV Pool, colCache, and the history and the caches of the
	// Adjudicators share. It is never nil: HasLimit reports whether it has a
	// limit.
	memory *memlimit.Budget
	// colCache is the chunk cache that the Columnar Stores of the shards
	// share, and columnar runs their background maintenance tasks.
	colCache *columnar.ChunkCache
	columnar *colbuild.Runner
	catalogs *catalog.Versions
	// inFlight tracks active queries and transactions; watches tracks active Watch streams.
	inFlight   *queryprocessor.InFlightRegistry
	seats      *seats.Pool
	watches    *watchreg.Registry
	holding    atomic.Bool
	shards     []*shardUnit
	byID       map[ids.ShardID]*shardUnit
	meta       *shardUnit
	global     *shardUnit
	dataShards []*shardUnit // global and shard_1..shard_8
	router     *nodeRouter
	syncer     *catsync.Syncer
	metaAdj    *catsync.MetaAdjudicator
	// ref is the projection of the SHARED tables of the Global Shard.
	ref            *refkv.Store
	refSrc         refkv.Source
	histPool       *commithistory.Pool
	uptime         *uptime.Tracker
	catObservers   *catobserver.Registry
	jwks           *jwks.Manager
	tokenUsage     *tokenuse.Tracker
	diskMon        *diskmon.Monitor
	stats          *statstore.Coordinator
	metricsAgg     *nodemetrics.Aggregator
	metricsCol     *nodemetrics.Collector
	checkpointer   *checkpointer.Checkpointer
	streamUpkeep   *streamupkeep.Runner
	eventUpkeep    *eventupkeep.Runner
	consumerUpkeep *consumerupkeep.Runner
	jobs           *jobrunner.Runner
	tableTTL       *tablettl.Runner
	termClock      *termclock.Clock
	dbID           *dbid.Store
	// initialWALShards holds the shard IDs recovered from the CommitLog before
	// Open registered any shard handles.
	initialWALShards []ids.ShardID
	// consumers holds the workers of the Consumers.
	consumers *delivery.Service
	// outboxGate orders the sends of the events of EMIT ASYNC INTO with the
	// discards that must see no send in flight.
	outboxGate *outbox.SendGate
	// outbox sends the events of EMIT ASYNC INTO to their receivers.
	outbox *outbox.Engine
	// records owns <data-dir>/backup-state when durable.
	records *backup.RecordStore
	// shipper ships WAL, watermarks, and base checkpoints when configured.
	shipper *backup.Shipper

	durable   bool
	failed    chan error
	stopOnce  sync.Once
	stopCh    chan struct{}
	stopErrMu sync.Mutex
	stopErr   error
	leader    *queryprocessor.Processor
	o         Options
	// ownExecutor is the executor that Open made, or nil when the options
	// gave one.
	ownExecutor *background.Executor

	// removal removes expired records of idempotency keys. Lead registers it.
	removal *background.Task

	// hooks holds test-only hooks (zero bytes in release builds).
	hooks faultHooks
}

// Open opens the CommitLog, shared KV Pool, and all 10 shard State Machines
// and Journals, and starts passing committed entries to each shard's State
// Machine. It fails with diskerr.ErrDataCorrupted when the state of a shard
// holds an entry after the last committed entry of the WAL of the shard.
func Open(o Options) (*Node, error) {
	if o.Executor != nil {
		return open(o)
	}
	own := background.New(background.Options{Clock: o.Clock})
	o.Executor = own
	n, err := open(o)
	if err != nil {
		if cerr := own.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return nil, err
	}
	n.ownExecutor = own
	return n, nil
}

// open is Open with the executor of o.
func open(o Options) (*Node, error) {
	if o.CheckpointAmount <= 0 {
		o.CheckpointAmount = testport.Threshold(checkpointAmount, smallCheckpointAmount)
	}
	memory := memlimit.NewBudget(o.MemoryBudget)
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: o.MemoryBudget, Budget: memory})
	stop := func(err error) { _ = o.Stop(context.Background(), err) }
	colCache := columnar.NewPooledChunkCache(memory)
	opts := statemachine.Options{
		Tables: kv.Options{
			OnBroken:     stop,
			Clock:        o.Clock,
			MemoryBudget: o.MemoryBudget,
			Pool:         pool,
			Executor:     o.Executor,
		},
		Streams:  stream.Options{OnBroken: stop, Files: pool.Files()},
		Columnar: columnar.Options{Cache: colCache, OnCorrupt: colbuild.OnCorrupt(stop), OnFatalIO: stop, Files: pool.Files(), Budget: memory},
	}

	initMap, err := o.initialShardMap()
	if err != nil {
		colCache.Close()
		return nil, errors.Join(err, pool.Close())
	}
	var cl clusterLog
	var walGate *gate.Gate
	var initialWALShards []ids.ShardID
	var shardLog func(id ids.ShardID) (journal.Log, error)
	if o.Journals == nil {
		walGate = gate.New(gate.Config{
			WALLimit: opt.Some(gate.WALCapFromStart(o.CheckpointAmount)),
			Memory:   pool,
		})
	}
	var records *backup.RecordStore
	if !o.InMemory {
		if err := backup.CheckDataDirReady(o.FS, o.Dir); err != nil {
			colCache.Close()
			return nil, errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), pool.Close())
		}
	}
	switch {
	case o.Journals != nil:
	case o.InMemory:
		c := mem.NewCluster(walGate)
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(id) }
	default:
		if o.HoldForTakeover {
			if err := checkExistingDir(o.FS, o.Dir, "data directory"); err != nil {
				colCache.Close()
				return nil, errors.Join(err, pool.Close())
			}
			if err := checkExistingDir(o.FS, filepath.Join(o.Dir, WALDir), "WAL directory"); err != nil {
				colCache.Close()
				return nil, errors.Join(err, pool.Close())
			}
			if err := checkExistingDir(o.FS, filepath.Join(o.Dir, ShardsDir), "shards directory"); err != nil {
				colCache.Close()
				return nil, errors.Join(err, pool.Close())
			}
		} else {
			if err := makeDataDir(o.FS, o.Dir); err != nil {
				colCache.Close()
				return nil, errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), pool.Close())
			}
		}
		c, err := commitlog.Open(o.FS, filepath.Join(o.Dir, WALDir), commitlog.Options{
			SegmentSize:        o.SegmentSize,
			Clock:              o.Clock,
			Metrics:            o.Metrics,
			Executor:           o.Executor,
			RetainUntilShipped: o.Backup != nil || o.RetainWALUntilShipped || o.HoldForTakeover,
			Gate:               walGate,
		})
		if err != nil {
			colCache.Close()
			return nil, errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), pool.Close())
		}
		initialWALShards = c.ShardIDs()
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(id) }
		if o.Backup != nil {
			records = o.Backup.Records
		}
		if records == nil {
			records = backup.NewRecordStore(backup.NewFileRecord(o.FS, o.Dir))
		}
		if !o.HoldForTakeover {
			if err := backup.CheckRecordForOpen(records, o.Dir); err != nil {
				colCache.Close()
				return nil, errors.Join(err, cl.Close(), pool.Close())
			}
		}
	}
	var tu *tokenuse.Tracker
	closePreShard := func(cause error) error {
		if cl != nil {
			cause = errors.Join(cause, cl.Close())
		}
		if tu != nil {
			cause = errors.Join(cause, tu.Close())
		}
		colCache.Close()
		return errors.Join(cause, pool.Close())
	}
	var scanned scannedShardDirs
	if !o.InMemory {
		scanned, err = scanShardDirs(o.FS, o.Dir)
		if err != nil {
			return nil, closePreShard(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err))
		}
	}
	termClk, err := termclock.Open(o.FS, o.Dir, o.Clock, o.InMemory)
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, closePreShard(err)
	}
	up, err := uptime.Open(o.FS, o.Dir, o.Clock, o.InMemory)
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, closePreShard(err)
	}
	opts.Tables.Timeline = kv.LiveTimeline{
		ID:  kv.TimelineID(up.TimelineID()),
		Now: up.Now,
	}
	tu, err = tokenuse.Open(o.FS, o.Dir, o.InMemory)
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, closePreShard(err)
	}
	var shardIDs []ids.ShardID
	if o.InMemory {
		shardIDs = defaultShardIDs(initMap)
	} else {
		shardIDs, err = resolveShardIDs(scanned, initialWALShards, initMap, filepath.Join(o.Dir, ShardsDir))
		if err != nil {
			return nil, closePreShard(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err))
		}
	}
	for _, id := range shardIDs {
		if o.Journals != nil && o.Journals[id] == nil {
			return nil, closePreShard(fmt.Errorf("open the node: the options give no journal of shard %q", id))
		}
	}
	if !o.InMemory {
		if err := makeShardDirs(o.FS, o.Dir, shardIDs); err != nil {
			return nil, closePreShard(err)
		}
	}

	shards := make([]*shardUnit, 0, len(shardIDs))
	cleanup := func(cause error) error {
		for _, sh := range shards {
			if sh.log != nil {
				if cerr := sh.log.Close(); cerr != nil {
					cause = errors.Join(cause, fmt.Errorf("close shard %q log: %w", sh.id, cerr))
				}
			}
		}
		if cl != nil {
			if cerr := cl.Close(); cerr != nil {
				cause = errors.Join(cause, fmt.Errorf("close the journals of the shards: %w", cerr))
			}
		}
		for _, sh := range shards {
			if sh.machine != nil {
				if cerr := sh.machine.Close(); cerr != nil {
					cause = errors.Join(cause, fmt.Errorf("close shard %q state machine: %w", sh.id, cerr))
				}
			}
		}
		if cerr := tu.Close(); cerr != nil {
			cause = errors.Join(cause, fmt.Errorf("close token usage tracker: %w", cerr))
		}
		colCache.Close()
		if cerr := pool.Close(); cerr != nil {
			cause = errors.Join(cause, fmt.Errorf("close the KV pool: %w", cerr))
		}
		return cause
	}

	rewriteGate := stream.NewRewriteGate()
	var onEraseStamp streamupkeep.EraseNotifier
	var onReclaim streamupkeep.EraseNotifier
	machines := make([]*statemachine.Machine, len(shardIDs))
	openErrs := make([]error, len(shardIDs))
	openMachine := func(i int) {
		so := opts
		so.CatalogOnly = shardIDs[i] == shardmap.MetaID
		if !so.CatalogOnly {
			so.Streams.Timeline = streamTimelineFor(o, up, rewriteGate, shardIDs[i], &onEraseStamp, &onReclaim)
		}
		if o.InMemory {
			machines[i], openErrs[i] = statemachine.Open(vfs.NewMem(), string(shardIDs[i]), so)
		} else {
			machines[i], openErrs[i] = statemachine.Open(o.FS, ShardDir(o.Dir, shardIDs[i]), so)
		}
	}
	background.ForkJoin(len(shardIDs), openMachine)

	logs, err := openShardLogs(shardIDs, o.Journals, shardLog, machines)
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, closePreShard(err)
	}

	var firstErr error
	for i, id := range shardIDs {
		if openErrs[i] == nil && machines[i] != nil && cl != nil {
			openErrs[i] = checkWALEnd(id, machines[i], logs[i])
		}
		if openErrs[i] != nil && firstErr == nil {
			firstErr = openErrs[i]
			if !o.InMemory {
				firstErr = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), firstErr)
			}
		}
		var saved logentry.LSN
		if machines[i] != nil {
			saved = machines[i].AppliedLSN()
		}
		hist := commithistory.NewCommitHistory(saved)
		shards = append(shards, &shardUnit{
			id:            id,
			log:           StopOnFailure(logs[i], o.Stop),
			machine:       machines[i],
			saved:         saved,
			history:       hist,
			pendingAudits: queryprocessor.NewPendingAudits(),
		})
	}
	if firstErr != nil {
		return nil, cleanup(firstErr)
	}
	globalView, err := machines[slices.Index(shardIDs, shardmap.GlobalID)].Views().View()
	if err != nil {
		return nil, cleanup(err)
	}
	refFS, refDir := vfs.FS(vfs.NewMem()), RefKVDir
	if !o.InMemory && !o.HoldForTakeover {
		refFS, refDir = o.FS, filepath.Join(o.Dir, RefKVDir)
		if err := makeDataDir(refFS, refDir); err != nil {
			err = errors.Join(err, globalView.Close())
			return nil, cleanup(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err))
		}
	}
	refOpts := opts.Tables
	refOpts.OwnStepSlot = true
	ref, err := refkv.Open(refFS, refDir, refOpts, globalView)
	if cerr := globalView.Close(); cerr != nil {
		if err == nil {
			err = errors.Join(cerr, ref.Close())
		} else {
			err = errors.Join(err, cerr)
		}
	}
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, cleanup(err)
	}

	if !o.HoldForTakeover {
		if err := up.Save(); err != nil {
			return nil, cleanup(errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), ref.Close()))
		}
	}
	n, err := startNode(cl, walGate, pool, memory, colCache, shards, ref, up, tu, &onEraseStamp, &onReclaim, !o.InMemory, initialWALShards, termClk, initMap, records, o)
	if err != nil {
		return nil, cleanup(errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), ref.Close()))
	}
	return n, nil
}

// RefreshDiskSpace synchronously refreshes the node's disk space monitor.
func (n *Node) RefreshDiskSpace() error {
	return n.diskMon.Refresh()
}

func openShardLogs(shardIDs []ids.ShardID, journals map[ids.ShardID]journal.Log, shardLog func(ids.ShardID) (journal.Log, error), machines []*statemachine.Machine) ([]journal.Log, error) {
	logs := make([]journal.Log, 0, len(shardIDs))
	for _, id := range shardIDs {
		if shardLog == nil {
			logs = append(logs, journals[id])
			continue
		}
		sl, err := shardLog(id)
		if err != nil {
			for _, opened := range logs {
				if cerr := opened.Close(); cerr != nil {
					err = errors.Join(err, cerr)
				}
			}
			for i, m := range machines {
				if m != nil {
					if cerr := m.Close(); cerr != nil {
						err = errors.Join(err, fmt.Errorf("close shard %q state machine: %w", shardIDs[i], cerr))
					}
				}
			}
			return nil, err
		}
		logs = append(logs, sl)
	}
	return logs, nil
}

// checkWALEnd reports a state of the shard id that holds an entry after the
// last committed entry of its WAL in the CommitLog, as data that the disk did not keep: the
// State Machine applies only committed entries, so the WAL lost the entries
// that the state holds, and can never give them again. The Run of the WAL
// refuses a Machine past its end.
func checkWALEnd(id ids.ShardID, m *statemachine.Machine, l journal.Log) error {
	state, committed := m.AppliedLSN(), l.CommittedLSN()
	if state <= committed {
		return nil
	}
	return diskerr.Corrupted(fmt.Errorf("the state of shard %q holds the entries up to LSN %d, and its WAL ends at LSN %d", id, state, committed))
}

func (n *Node) recordFailure(err error) {
	n.stopErrMu.Lock()
	if n.stopErr == nil {
		n.stopErr = err
	}
	n.stopErrMu.Unlock()
	n.stopOnce.Do(func() {
		close(n.stopCh)
	})
	select {
	case n.failed <- err:
	default:
	}
}

func (n *Node) failureErr() error {
	n.stopErrMu.Lock()
	err := n.stopErr
	n.stopErrMu.Unlock()
	if err != nil {
		return err
	}
	return dberr.New(reasons.LeaderUnavailable, "the node stopped")
}

func (n *Node) stopOnFailure(err error) { _ = n.o.Stop(context.Background(), err) }

func closeTask(name string, t *background.Task) error {
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", name, err)
	}
	return nil
}

// AdvanceTransitions runs due stream transitions, position retirement,
// columnar maintenance, outbox delivery/upkeep, and finished-job retention,
// then waits until the executor is quiet.
func (n *Node) AdvanceTransitions(_ context.Context, _ time.Time) error {
	if n.leader == nil {
		return nil
	}
	n.streamUpkeep.WakeTransitions()
	n.streamUpkeep.WakeRetirement()
	n.streamUpkeep.WakeErase()
	n.eventUpkeep.WakeTransitions()
	n.eventUpkeep.WakeRetirement()
	n.columnar.Wake()
	n.outbox.WakeRetry()
	for _, sh := range n.shards {
		n.jobs.WakeRetention(sh.id)
	}
	n.tableTTL.WakeAll()
	n.o.Executor.RunUntilQuiet()
	return nil
}

// Failed receives the error of a stop triggered by a shard Journal or by a
// checkpoint before Close.
func (n *Node) Failed() <-chan error { return n.failed }

// Lead waits until the node leads every shard and is ready, and the State
// Machine of each shard has applied the entries up to the ReadyLSN of its
// term. Then it starts the Adjudicator of the term of each shard,
// initializes or validates ShardMap, catches up any lagging Data Shard
// catalogs, starts the Query Processors, starts the watch of the leadership
// of each shard, and returns the node's entry-point Processor. On a node
// with one replica of each shard, the node leads every shard from Open.
func (n *Node) Lead(ctx context.Context) (*queryprocessor.Processor, error) {
	if n.leader != nil {
		return nil, errors.New("the node leads already")
	}
	states, err := n.waitLeadingAll(ctx)
	if err != nil {
		return nil, err
	}
	if err := n.diskMon.Refresh(); err != nil {
		return nil, err
	}

	var maxLeaderTime opt.Val[ids.Stamp]
	for _, sh := range n.shards {
		if lt, ok := sh.machine.Views().LeaderTime().Get(); ok {
			if cur, has := maxLeaderTime.Get(); !has || lt > cur {
				maxLeaderTime = opt.Some(lt)
			}
		}
	}
	n.termClock.RaiseToFloor(maxLeaderTime)

	// Start the Data Shard Adjudicators first so CatalogSyncer can replicate
	// Meta's catalog (including initial bootstrap) to Data Shards.
	for i, sh := range n.shards {
		if sh != n.meta {
			if err := n.startTerm(sh, states[i]); err != nil {
				return nil, err
			}
		}
	}
	if err := n.startTerm(n.meta, states[0]); err != nil {
		return nil, err
	}
	// A won takeover writes the new identity and, for a restored directory,
	// pauses its unfinished jobs. It runs before the identity is read, so the
	// identity held in memory is the new one.
	if err := applyWonTakeover(ctx, n); err != nil {
		return nil, err
	}
	// Resolve or claim the database identity before queryprocessor.Start can
	// commit catalog bootstrap as Meta LSN 1, so a refused start leaves Meta's
	// WAL untouched.
	metaView, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	if _, err := n.dbID.LoadOrInit(ctx, metaView, dbid.Committer{
		NewID:         n.newDatabaseIdentity,
		NewSigningKey: dbid.RandomSigningKey,
		Leading:       func() (shardcommit.Leader, error) { return n.meta.leading() },
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			return n.waitShardAppliedLSN(ctx, n.meta, ans.LSN)
		},
	}); err != nil {
		return nil, err
	}
	var metaQPM queryprocessor.Metrics
	if sm := n.metricsAgg.ForShard(n.meta.id); sm != nil {
		metaQPM = sm
	}
	n.metaAdj = catsync.NewMetaAdjudicator(termAdjudicator{n: n, sh: n.meta}, n.syncer, metaSyncShard(n))
	metaViews := n.meta.machine.Views()

	metaProc, err := queryprocessor.Start(ctx, queryprocessor.Config{
		Ref:           n.refSrc,
		Storage:       metaStorageViews{stateViews: stateViews{metaViews}, n: n},
		Journal:       n.meta.log,
		Adjudicator:   n.metaAdj,
		Clock:         n.o.Clock,
		Metrics:       metaQPM,
		Server:        n.server(),
		Router:        n.router,
		Catalogs:      n.catalogs,
		ShardID:       shardmap.MetaID,
		Holding:       &n.holding,
		Logger:        n.o.Logger,
		PendingAudits: n.meta.pendingAudits,
		DiskFull:      n.diskMon.IsDiskFull,
		InFlight:      n.inFlight,
		Seats:         n.seats,
		Stats:         n.stats.Recorder(shardmap.MetaID),
		Budget:        n.memory,
		OnClientWrite: n.markLocalChange,
		DeletableUpTo: n.uptime.DeletableUpTo,
	})
	if err != nil {
		return nil, err
	}
	n.meta.proc = metaProc

	sm, err := n.router.initOrLoadShardMap(ctx)
	if err != nil {
		return nil, err
	}
	n.router.setMap(sm)
	if n.o.Quiesce {
		if err := ensureQuiesced(ctx, n); err != nil {
			return nil, err
		}
	}

	if n.shipper != nil {
		if err := n.shipper.VerifyDestinationAtBoot(ctx); err != nil {
			return nil, err
		}
	}

	metaVer, err := n.router.MetaCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	if err := n.syncer.SyncAllTo(ctx, metaVer); err != nil {
		return nil, err
	}

	for _, sh := range n.dataShards {
		var qpM queryprocessor.Metrics
		if sm := n.metricsAgg.ForShard(sh.id); sm != nil {
			qpM = sm
		}
		var ref queryprocessor.Ref
		if sh != n.global {
			ref = n.refSrc
		}
		shID := sh.id
		proc, err := queryprocessor.Start(ctx, queryprocessor.Config{
			Ref: ref,
			Storage: expiringViews{stateViews: stateViews{sh.machine.Views()}, wake: func() {
				n.streamUpkeep.WakeIfDue(shID)
				n.eventUpkeep.WakeIfDue(shID)
			}},
			Journal:       sh.log,
			Adjudicator:   shardAdjudicator{termAdjudicator{n: n, sh: sh}},
			Clock:         n.o.Clock,
			Metrics:       qpM,
			Server:        n.server(),
			Router:        n.router,
			Catalogs:      n.catalogs,
			ShardID:       sh.id,
			SkipBootstrap: true,
			Holding:       &n.holding,
			Logger:        n.o.Logger,
			PendingAudits: sh.pendingAudits,
			DiskFull:      n.diskMon.IsDiskFull,
			InFlight:      n.inFlight,
			Seats:         n.seats,
			Stats:         n.stats.Recorder(sh.id),
			Budget:        n.memory,
			OnClientWrite: n.markLocalChange,
			DeletableUpTo: n.uptime.DeletableUpTo,
			WakeJobLease:  func() { n.jobs.WakeShard(shID, false) },
		})
		if err != nil {
			return nil, err
		}
		sh.proc = proc
	}

	if n.o.Metrics != nil {
		n.o.Metrics.ObserveSnapshots(n.metricsCol.OldestSnapshotAge)
		n.o.Metrics.ObserveCatalog(metaProc.CatalogVersions, metaProc.CatalogBytes)
		n.o.Metrics.ObserveBuffers(n.metricsCol.Buffers)
		n.o.Metrics.ObserveDeliveries(n.metricsCol.Deliveries)
		n.o.Metrics.ObserveSchedules(n.metricsCol.Schedules)
		n.o.Metrics.ObserveOutbox(n.metricsCol.Outbox)
		n.o.Metrics.ObserveBackgroundPaused(n.metricsCol.BackgroundPaused)
		n.o.Metrics.ObserveFencedTenants(n.FencedTenantCount)
	}
	n.leader = metaProc
	r := metaProc.Removal(func() { n.removal.Wake() })
	n.removal = n.o.Executor.Register("idempotency removal", background.Maintenance, r.Step, n.stopOnFailure)
	n.removal.Wake()
	n.streamUpkeep.Start()
	n.eventUpkeep.Start()
	n.jobs.Start(jobRunnerConfig(n, metaProc))
	n.tableTTL.Start(tableTTLConfig(n, metaProc))
	n.outbox.Register()
	n.watchLeaderships()
	if n.shipper != nil {
		n.shipper.Start()
	}
	return metaProc, nil
}

type stateViews struct{ *statemachine.Views }

func (s stateViews) View() (queryprocessor.View, error) {
	v, err := s.Views.View()
	if err != nil {
		return nil, err
	}
	return v, nil
}

// metaStorageViews overrides Applied and Wait on Meta's Query Processor so
// ExecuteCatalogTx waits until Meta's journalRun completes
// detachInvalidSubscriptions and notifyMetaCatalog (not merely State Machine
// publication), and observes stop if the journalRun exits.
type metaStorageViews struct {
	stateViews
	n *Node
}

func (s metaStorageViews) Applied() (logentry.LSN, error) {
	if s.n.meta.run.isClosed() {
		return 0, dberr.New(reasons.LeaderUnavailable, "the meta journal run stopped")
	}
	return s.Views.Applied()
}

func (s metaStorageViews) Wait(lsn logentry.LSN) <-chan struct{} {
	return s.n.meta.run.waitPassed(lsn)
}

type expiringViews struct {
	stateViews
	wake func()
}

func (e expiringViews) View() (queryprocessor.View, error) {
	e.wake()
	return e.stateViews.View()
}

// Close stops the watch of the leadership of each shard, closes the tasks of
// the leader and the dispatchers of the Consumers, drains all shard
// processors, optionally syncs pending catalog
// changes, stops shard Run loops, closes the checkpoint task, optionally
// checkpoints all dirty shards and, when the Journals say that the node leads
// every shard, also before Lead returned, sends the rest of the backup, and
// closes ShardLogs, CommitLog, State Machines, and kv.Pool.
func (n *Node) Close(ctx context.Context, checkpoint bool) error {
	var err error
	if n.watches != nil {
		n.watches.Close()
	}
	if n.shipper != nil {
		err = errors.Join(err, n.shipper.Close())
	}
	for _, sh := range n.shards {
		if sh.watch == nil {
			continue
		}
		if werr := sh.watch.Stop(); !errors.Is(werr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("watch the leadership of shard %q: %w", sh.id, werr))
		}
	}
	if n.leader != nil {
		err = errors.Join(err, closeTask("idempotency removal", n.removal), n.streamUpkeep.Close(), n.eventUpkeep.Close(), n.outbox.Close(), n.consumers.Stop(), closeJobs(n.jobs), closeTableTTL(n.tableTTL))
		if derr := n.leader.Drain(ctx); derr != nil {
			err = errors.Join(err, fmt.Errorf("wait for the transactions and the queries of the leader: %w", derr))
		}
		syncStopped := true
		if adj := n.meta.currentAdj(); adj != nil {
			select {
			case <-adj.Stopped():
			default:
				syncStopped = false
			}
		}
		if err == nil && checkpoint && n.durable && !syncStopped && !defectOn(defectIgnoreMinCatalogVer) {
			if metaVer, merr := n.router.MetaCatalogVersion(ctx); merr == nil {
				if serr := n.syncer.SyncAllTo(ctx, metaVer); serr != nil {
					err = errors.Join(err, serr)
				}
			} else {
				err = errors.Join(err, merr)
			}
		}
	}
	for _, sh := range n.shards {
		if sh.run.stage == nil {
			continue
		}
		rerr := sh.run.stage.Stop()
		if !errors.Is(rerr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("pass the committed entries to the state machine: %w", rerr))
		}
	}
	err = errors.Join(err, n.checkpointer.Close(), n.columnar.Close(), n.diskMon.Close(), n.histPool.Close(), n.uptime.Close(), n.tokenUsage.Close(), n.jwks.Close())
	if err == nil && checkpoint && n.durable {
		if aerr := n.applyCommitted(); aerr != nil {
			err = aerr
		} else {
			err = n.checkpointer.Checkpoint()
		}
		if err == nil {
			if uerr := n.uptime.Save(); uerr != nil {
				err = errors.Join(err, fmt.Errorf("save uptime on close: %w", uerr))
			}
			if terr := n.tokenUsage.Flush(); terr != nil {
				err = errors.Join(err, fmt.Errorf("flush token usage on close: %w", terr))
			}
		}
	}
	if err == nil && checkpoint && n.shipper != nil && n.journalsLead() {
		err = n.shipper.SendRest(ctx, nodeBackupHost{n: n}.closeCutAtStop)
	}
	for _, sh := range n.shards {
		if cur := sh.state.Swap(nil); cur != nil {
			cur.adj.StopWaiting()
		}
		sh.pendingAudits.Discard()
	}
	for _, sh := range n.shards {
		if cerr := sh.log.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("write out and close shard %q journal: %w", sh.id, cerr))
		}
	}
	if n.cluster != nil {
		if cerr := n.cluster.Close(); cerr != nil {
			if halt.Fatal(cerr) {
				cerr = n.o.Stop(context.WithoutCancel(ctx), cerr)
			}
			err = errors.Join(err, fmt.Errorf("close the journals of the shards: %w", cerr))
		}
	}
	closePlanCaches(n.shards)
	for _, sh := range n.shards {
		if cerr := sh.machine.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close shard %q state machine: %w", sh.id, cerr))
		}
	}
	if cerr := n.ref.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	n.colCache.Close()
	if n.pool != nil {
		if cerr := n.pool.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the KV pool: %w", cerr))
		}
	}
	if n.ownExecutor != nil {
		if cerr := n.ownExecutor.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}
	return err
}

// Machine returns Shard 0's State Machine for tests and diagnostics.
func (n *Node) Machine() *statemachine.Machine { return n.global.machine }

// ShardMachine returns the State Machine of shardID, or nil if unknown.
func (n *Node) ShardMachine(shardID ids.ShardID) *statemachine.Machine {
	if sh := n.byID[shardID]; sh != nil {
		return sh.machine
	}
	return nil
}

// Machines returns all shard State Machines in canonical order.
func (n *Node) Machines() []*statemachine.Machine {
	out := make([]*statemachine.Machine, len(n.shards))
	for i, sh := range n.shards {
		out[i] = sh.machine
	}
	return out
}

// Journal returns Shard 0's Journal for tests and diagnostics.
func (n *Node) Journal() journal.Log { return n.global.log }

// ShardJournal returns the Journal of shardID, or nil if unknown.
func (n *Node) ShardJournal(shardID ids.ShardID) journal.Log {
	if sh := n.byID[shardID]; sh != nil {
		return sh.log
	}
	return nil
}
