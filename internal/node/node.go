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
// as a reservation of the budget, which lowers the limits of the pools and
// never drops an entry of a history. With no budget, the pools have no limit
// but their own bounds of each shard.
//
// # SHARED tables
//
// The node keeps a projection of the SHARED tables of the Global Shard
// (refkv.go): a KV Store of its own, in RefKVDir of the data directory or in
// memory, that holds the keys of the catalog and of the data of the SHARED
// tables, and a root with the LSN of the last entry of the Global Shard that
// it holds, the LSN of the last entry that changed its keys, the catalog
// version, and the bytes of the data of the SHARED tables. When the Global
// Shard applies an entry that changes the catalog or the data of a SHARED
// table, including a TRUNCATE and the deletion of the ranges of a dropped
// table or index, the node first adds the ranges of the SHARED tables that
// the entry writes to the history of the projection, then writes those
// changes and the root to the projection in one batch and publishes it, and
// then applies the entry to the State Machine. So a wait for the State
// Machine of the Global Shard at an LSN ends with the projection at that
// LSN too. An entry that changes neither only moves the LSN of the
// projection, in memory. Each entry must follow
// the last one that the projection holds, so the projection never misses
// one. The history keeps the writes of the SHARED tables, up to 128 MiB,
// with the LSN of the projection when the node opened or installed a
// snapshot as its floor. An install sets that floor before the projection
// publishes the installed state.
//
// The checkpoint of the Global Shard writes the root at the LSN of the
// checkpoint, and makes the projection durable. A node that opens on a
// projection whose root is at another state than the State Machine of the
// Global Shard builds the projection again from that state, and so does the
// install of a snapshot of the Global Shard.
//
// A Tenant Shard reads the SHARED tables from the projection. A commit of a
// Tenant Shard that read SHARED tables holds a ticket of its tenant in the
// Adjudicator of the shard, catches the projection up with the Global
// Shard, checks its reads against the history, and only then takes the
// token of serial; it gives the ticket back once the shard applied its
// entry. Each snapshot of a tenant waits for the tickets of the tenant
// first. The Adjudicator of the Global Shard keeps the limit of the bytes of
// the data of the SHARED tables (Options.MaxSharedDataBytes, 1 GiB by
// default) on the bytes of the projection and the changes of the entries
// that it appended after them.
//
// # Leadership
//
// The node leads each shard while the Journal of the shard says so, one term
// after another, as leader.go says. A snapshot that the Journal of a shard
// takes or installs goes to the State Machine, as snapshot.go says.
//
// # Checkpoints
//
// When pending CommitLog bytes reach Options.CheckpointAmount, or when
// checkpointTime elapses on the clock of the node after the first
// uncheckpointed entry, the node checkpoints every shard whose AppliedLSN()
// advanced past its saved LSN and reports each shard's checkpointed LSN to
// its ShardLog so CommitLog reclaims old segments and resets pending WAL
// bytes to 0. A checkpoint holds the lock of the apply of a shard only to
// read its AppliedLSN() and freeze the memtable of its KV Store; the shard
// applies the next entries while the flush syncs. checkpointTurn orders the
// checkpoints with an install of a snapshot and with Close, which replace
// and close the State Machine.
//
// # Background work
//
// The background work of the node runs as tasks of the executor of
// Options.Executor, as tasks.go says.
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
// deletes the ones that are not deleted yet with a StreamDelete, at most
// maxRetiredRanges ranges in one entry. Then the deleted positions below the
// lowest live event are one run, and the segments wholly below it retire.
// The retirement changes no answer, so it runs also while the autonomous
// work is paused.
//
// The pass of the transitions runs at the earliest time of the next
// transition of the shards, at most sweepInterval after the start of the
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
// deadlines, and sweepInterval after the last pass, which catches a
// deadline that no commit gave.
//
// A write that leaves work for a pass that no time drives wakes it too: a
// SEEK that the Query Processor of a Data Shard commits, and a change of the
// catalog that a Data Shard applies, which can add a Consumer or change
// where it starts, wake the pass of the transitions, and a TRUNCATE STREAM
// or a PURGE TENANT wakes the retirement. The retirement runs only on such
// wakes, at the start of the leader, and retryInterval after an entry
// of it that did not commit. A commit wakes a pass once the Journal
// committed its entry, which the shard can apply later, so each step of a
// pass first waits until its shard applied every committed entry.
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
	"io/fs"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// DefaultShardID is the default Data Shard identifier used by single-shard
// boundary helpers.
const DefaultShardID = shardmap.GlobalID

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

// TickManual is the trigger of a tick that TRIGGER SCHEDULE emits.
const TickManual = logentry.TickManual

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
// a checkpoint to the next checkpoint.
const checkpointTime = 30 * time.Minute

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
}

type shardUnit struct {
	id       ids.ShardID
	log      journal.Log
	machine  *statemachine.Machine
	run      *journalRun
	applyMu  sync.Mutex
	saved    logentry.LSN
	syncGate chan struct{}
	// colTurn holds a token while a step of the Columnar Store runs on the
	// shard, from its View to its install, or a snapshot installs. A step
	// waits for the lock of the apply with its View open, and an install of
	// a snapshot waits for the Views to close with that lock, so the install
	// takes the turn before the lock.
	colTurn chan struct{}
	node    *Node
	// adj holds the Adjudicator of the term that the node leads on the
	// shard, or nil while the node does not lead the shard or is not
	// ready.
	adj atomic.Pointer[adjudicator.Adjudicator]
	// term is the term of adj. Only Lead and the watch of the leadership
	// use it.
	term logentry.Term
	// watch is the stage that watches the leadership of the shard, after
	// Lead.
	watch *background.Stage
	proc  *queryprocessor.Processor
	// nextTransition is the time, in microseconds since the Unix epoch, of
	// the next transition of the shard, as the last pass of the transitions
	// saw it, or noTransition. noted is the earliest deadline that a commit
	// on the shard left since the pass last read the shard, or
	// noTransition.
	nextTransition atomic.Int64
	noted          atomic.Int64
	// consumers keeps the Consumers of the catalog of the shard.
	consumers shardConsumers
}

// transitionAt returns the time of the next transition of sh, in
// microseconds since the Unix epoch: the earlier of nextTransition and
// noted.
func (sh *shardUnit) transitionAt() int64 {
	return min(sh.nextTransition.Load(), sh.noted.Load())
}

func (sh *shardUnit) catalogVersion() logentry.LSN {
	return sh.machine.Views().CatalogVersion()
}

// clusterLog holds the Journals of the shards of a node: a CommitLog on the
// disk, or a Cluster in memory for --in-memory.
type clusterLog interface {
	// PendingBytes returns the bytes of the entries that wait for a
	// checkpoint.
	PendingBytes() int64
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
	// Adjudicators share, or nil for no budget.
	memory *memlimit.Budget
	// colCache is the chunk cache that the Columnar Stores of the shards
	// share, and columnar the task of their steps, as columnar.go says.
	colCache   *columnar.ChunkCache
	columnar   columnarSteps
	catalogs   *catalog.Versions
	holding    atomic.Bool
	shards     []*shardUnit
	byID       map[ids.ShardID]*shardUnit
	meta       *shardUnit
	global     *shardUnit
	dataShards []*shardUnit // global and shard_1..shard_8
	router     *nodeRouter
	syncer     *CatalogSyncer
	metaAdj    *metaAdjudicator
	// ref is the projection of the SHARED tables of the Global Shard.
	ref        *refKV
	metricsAgg *nodeMetricsAgg
	// clock is the LeaderClock of the terms of the shards, as termClock
	// gives it.
	clockMu sync.Mutex
	clock   *adjudicator.LeaderClock
	// consumers holds the workers of the Consumers.
	consumers *consumerEngine
	// outboxGate orders the sends of the events of EMIT ASYNC INTO with the
	// discards that must see no send in flight.
	outboxGate *outbox.SendGate
	// outbox sends the events of EMIT ASYNC INTO to their receivers.
	outbox *outbox.Engine

	durable   bool
	amount    int64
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

	// The tasks of the node, as tasks.go says: checkpointTask makes the
	// checkpoint by time, removal removes the expired records of the
	// idempotency keys, and transitions and retirement run the passes of the
	// Streams. Lead registers removal and the passes.
	checkpointTask          *background.Task
	removal                 *background.Task
	transitions, retirement shardPass

	// streamDefs keeps the Streams of the catalog for the passes of the
	// transitions and of the retirement.
	streamDefs streamCatalog

	// checkpointTurn holds a token while a checkpoint runs, or an install
	// of a snapshot replaces the State Machine. It is a channel and not a
	// mutex, so that a test in a bubble of testing/synctest sees a wait for
	// it as durable.
	checkpointTurn chan struct{}
	dueMu          sync.Mutex
	due            time.Time
	afterApply     atomic.Pointer[func(logentry.LSN)]
	// beforeApply, when it is not nil, runs before the State Machine of a
	// shard applies the entry at an LSN. Only tests set it.
	beforeApply atomic.Pointer[func(*shardUnit, logentry.LSN)]
	// beforeTerm, when it is not nil, runs when a term of a shard starts,
	// before its Adjudicator serves it. Only tests set it.
	beforeTerm atomic.Pointer[func(*shardUnit)]
	// afterBuild, when it is not nil, runs after a step of the Columnar
	// Store built its files, before it installs them. Only tests set it.
	afterBuild atomic.Pointer[func(*shardUnit)]
	// beforeView, when it is not nil, runs after a step of the Columnar
	// Store chose its work, before it tracks the table and opens the View
	// of its build. Only tests set it.
	beforeView atomic.Pointer[func(*shardUnit)]
	// beforeOutboxDrop, when it is not nil, runs before DROP OUTBOX commits
	// each of its requests on a shard, with the request, which it can
	// change. Only tests set it.
	beforeOutboxDrop atomic.Pointer[func(*shardUnit, *commitrequest.Request)]
	// beforeConsumerCommit, when it is not nil, runs before the commit of
	// each request of an operation of a Consumer, with the request, which
	// it can change. Only tests set it.
	beforeConsumerCommit atomic.Pointer[func(*shardUnit, *commitrequest.Request)]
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
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: o.MemoryBudget, Memtables: memory.Memtables()})
	stop := func(err error) { _ = o.Stop(context.Background(), err) }
	colCache := columnar.NewPooledChunkCache(memory.Chunks())
	opts := statemachine.Options{
		Tables: kv.Options{
			OnBroken:     stop,
			Clock:        o.Clock,
			MemoryBudget: o.MemoryBudget,
			Pool:         pool,
			Executor:     o.Executor,
		},
		Streams:  stream.Options{OnBroken: stop, Files: pool.Files()},
		Columnar: columnar.Options{Cache: colCache, OnCorrupt: onColumnarCorrupt(stop), OnFatalIO: stop, Files: pool.Files()},
	}

	shardIDs := AllShardIDs()
	for _, id := range shardIDs {
		if o.Journals != nil && o.Journals[id] == nil {
			_ = pool.Close()
			return nil, fmt.Errorf("open the node: the options give no journal of shard %q", id)
		}
	}
	var cl clusterLog
	var shardLog func(id ids.ShardID) (journal.Log, error)
	if !o.InMemory {
		if err := makeDataDir(o.FS, o.Dir); err != nil {
			_ = pool.Close()
			return nil, err
		}
		if err := makeDataDir(o.FS, filepath.Join(o.Dir, ShardsDir)); err != nil {
			_ = pool.Close()
			return nil, err
		}
		if err := makeShardDirs(o.FS, o.Dir, shardIDs); err != nil {
			_ = pool.Close()
			return nil, err
		}
	}
	switch {
	case o.Journals != nil:
	case o.InMemory:
		c := mem.NewCluster()
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(string(id)) }
	default:
		c, err := commitlog.Open(o.FS, filepath.Join(o.Dir, WALDir), commitlog.Options{
			SegmentSize: o.SegmentSize,
			Clock:       o.Clock,
			Metrics:     o.Metrics,
			Executor:    o.Executor,
		})
		if err != nil {
			_ = pool.Close()
			return nil, fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(string(id)) }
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
		if cerr := pool.Close(); cerr != nil {
			cause = errors.Join(cause, fmt.Errorf("close the KV pool: %w", cerr))
		}
		return cause
	}

	logs := make([]journal.Log, 0, len(shardIDs))
	for _, id := range shardIDs {
		if cl == nil {
			logs = append(logs, o.Journals[id])
			continue
		}
		sl, err := shardLog(id)
		if err != nil {
			for _, opened := range logs {
				_ = opened.Close()
			}
			_ = cl.Close()
			_ = pool.Close()
			if !o.InMemory {
				err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
			}
			return nil, err
		}
		logs = append(logs, sl)
	}

	machines := make([]*statemachine.Machine, len(shardIDs))
	openErrs := make([]error, len(shardIDs))
	background.ForkJoin(len(shardIDs), func(i int) {
		so := opts
		so.CatalogOnly = shardIDs[i] == shardmap.MetaID
		if o.InMemory {
			machines[i], openErrs[i] = statemachine.Open(vfs.NewMem(), string(shardIDs[i]), so)
		} else {
			machines[i], openErrs[i] = statemachine.Open(o.FS, ShardDir(o.Dir, shardIDs[i]), so)
		}
	})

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
		shards = append(shards, &shardUnit{
			id:        id,
			log:       StopOnFailure(logs[i], o.Stop),
			machine:   machines[i],
			saved:     saved,
			syncGate:  make(chan struct{}, 1),
			colTurn:   make(chan struct{}, 1),
			consumers: shardConsumers{global: id == shardmap.GlobalID},
		})
	}
	if firstErr != nil {
		return nil, cleanup(firstErr)
	}
	globalView, err := machines[slices.Index(shardIDs, shardmap.GlobalID)].Views().View()
	if err != nil {
		return nil, cleanup(err)
	}
	ref, err := openRefKV(o, opts.Tables, globalView, memory.Reservation())
	if cerr := globalView.Close(); err == nil && cerr != nil {
		err = errors.Join(cerr, ref.close())
	}
	if err != nil {
		if !o.InMemory {
			err = fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
		return nil, cleanup(err)
	}

	n := startNode(cl, pool, memory, colCache, shards, ref, !o.InMemory, o)
	return n, nil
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

// startNode starts the node on the opened parts. It registers the tasks of
// the node that need no leader, and starts the runs of the Journals.
func startNode(cl clusterLog, pool *kv.Pool, memory *memlimit.Budget, colCache *columnar.ChunkCache, shards []*shardUnit, ref *refKV, durable bool, o Options) *Node {
	if o.MaxSharedDataBytes <= 0 {
		o.MaxSharedDataBytes = defaultMaxSharedDataBytes
	}
	byID := make(map[ids.ShardID]*shardUnit, len(shards))
	for _, sh := range shards {
		byID[sh.id] = sh
	}
	failed := make(chan error, len(shards))
	dataShards := make([]*shardUnit, 0, len(shards)-1)
	for _, sh := range shards {
		if sh.id != shardmap.MetaID {
			dataShards = append(dataShards, sh)
		}
	}
	n := &Node{
		cluster:        cl,
		pool:           pool,
		memory:         memory,
		colCache:       colCache,
		catalogs:       catalog.NewVersions(),
		shards:         shards,
		byID:           byID,
		meta:           byID[shardmap.MetaID],
		global:         byID[shardmap.GlobalID],
		ref:            ref,
		dataShards:     dataShards,
		durable:        durable,
		amount:         o.CheckpointAmount,
		failed:         failed,
		stopCh:         make(chan struct{}),
		o:              o,
		transitions:    shardPass{name: "stream transitions"},
		retirement:     shardPass{name: "position retirement"},
		checkpointTurn: make(chan struct{}, 1),
	}
	for _, sh := range shards {
		sh.node = n
		sh.nextTransition.Store(noTransition)
		sh.noted.Store(noTransition)
	}
	n.router = newNodeRouter(n)
	n.consumers = newConsumerEngine(n)
	obShards := make([]outbox.Shard, len(n.dataShards))
	for i, sh := range n.dataShards {
		obShards[i] = outboxShard{sh: sh}
	}
	n.outbox = outbox.New(outbox.Config{
		Shards:        obShards,
		Transport:     localOutboxTransport{n: n},
		Committer:     outboxCommitter{n: n},
		Placement:     outboxPlacement{n: n},
		Executor:      o.Executor,
		Clock:         o.Clock,
		Logger:        o.Logger,
		StopOnFailure: n.stopOnFailure,
	})
	n.outboxGate = n.outbox.Gate()
	n.syncer = newCatalogSyncer(n, n.meta.catalogVersion())
	n.metricsAgg = newNodeMetricsAgg(o.Metrics)
	if o.Metrics != nil {
		o.Metrics.ObserveStorage(n.aggregateStorageStats)
		o.Metrics.ObserveCheckpoint(n.pending)
		o.Metrics.ObserveShards(n.shardMetrics)
		o.Metrics.ObserveColumnar(n.columnarMetrics)
	}
	n.checkpointTask = o.Executor.Register("checkpoint by time", background.Maintenance, n.checkpointStep, n.stopOnFailure)
	n.startColumnar()
	for _, sh := range n.shards {
		sh.run = startJournalRun(n, sh)
	}
	return n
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

// checkpointStep is the step of the checkpoint by time. It makes a
// checkpoint when the time due came, and returns the time due, a time on
// the clock of the node, or no time while no entry waits for a checkpoint.
func (n *Node) checkpointStep(context.Context) (background.Next, error) {
	if due := n.checkpointDue(); due.IsZero() || n.o.Clock.Now().Before(due) {
		return background.Next{At: due}, nil
	}
	if err := n.checkpoint(); err != nil {
		return background.Next{}, err
	}
	return background.Next{At: n.checkpointDue()}, nil
}

// checkpointDue returns the time at which the checkpoint by time is due, or
// the zero time while no entry waits for a checkpoint.
func (n *Node) checkpointDue() time.Time {
	n.dueMu.Lock()
	defer n.dueMu.Unlock()
	return n.due
}

// Failed receives the error of a stop triggered by a shard Journal before Close.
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

	var maxLeaderTime time.Time
	for _, sh := range n.shards {
		if lt := sh.machine.Views().LeaderTime(); lt.After(maxLeaderTime) {
			maxLeaderTime = lt
		}
	}
	n.termClock(maxLeaderTime)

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
	var metaQPM queryprocessor.Metrics
	if sm := n.metricsAgg.forShard(n.meta.id); sm != nil {
		metaQPM = sm
	}
	n.metaAdj = &metaAdjudicator{
		termAdjudicator: termAdjudicator{n: n, sh: n.meta},
		syncer:          n.syncer,
		meta:            n.meta,
		ddlGate:         make(chan struct{}, 1),
	}
	metaViews := n.meta.machine.Views()

	metaProc, err := queryprocessor.Start(ctx, queryprocessor.Config{
		Ref:         refSource{n: n},
		Storage:     stateViews{metaViews},
		Journal:     n.meta.log,
		Adjudicator: n.metaAdj,
		Clock:       n.o.Clock,
		Metrics:     metaQPM,
		Server:      n.server(),
		Router:      n.router,
		Catalogs:    n.catalogs,
		ShardID:     shardmap.MetaID,
		Holding:     &n.holding,
	})
	if err != nil {
		return nil, err
	}
	n.meta.proc = metaProc

	sm, err := n.initOrLoadShardMap(ctx)
	if err != nil {
		return nil, err
	}
	n.router.setMap(sm)

	metaVer, err := n.router.MetaCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	if err := n.syncer.SyncAllTo(ctx, metaVer); err != nil {
		return nil, err
	}

	for _, sh := range n.dataShards {
		var qpM queryprocessor.Metrics
		if sm := n.metricsAgg.forShard(sh.id); sm != nil {
			qpM = sm
		}
		var ref queryprocessor.Ref
		if sh != n.global {
			ref = refSource{n: n}
		}
		proc, err := queryprocessor.Start(ctx, queryprocessor.Config{
			Ref:           ref,
			Storage:       expiringViews{stateViews: stateViews{sh.machine.Views()}, n: n, sh: sh},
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
		})
		if err != nil {
			return nil, err
		}
		sh.proc = proc
	}

	if n.o.Metrics != nil {
		n.o.Metrics.ObserveSnapshots(n.oldestSnapshotAge)
		n.o.Metrics.ObserveCatalog(metaProc.CatalogVersions, metaProc.CatalogBytes)
		n.o.Metrics.ObserveBuffers(n.bufferMetrics)
		n.o.Metrics.ObserveDeliveries(n.deliveryMetrics)
		n.o.Metrics.ObserveSchedules(n.scheduleMetrics)
		n.o.Metrics.ObserveOutbox(n.outboxMetrics)
		n.o.Metrics.ObserveFencedTenants(n.FencedTenantCount)
	}
	n.leader = metaProc
	r := metaProc.Removal(func() { n.removal.Wake() })
	n.removal = n.o.Executor.Register("idempotency removal", background.Maintenance, r.Step, n.stopOnFailure)
	n.removal.Wake()
	n.transitions.register(n, background.Autonomous, n.transitionStep)
	n.retirement.register(n, background.Maintenance, n.retireStep)
	n.outbox.Register()
	n.watchLeaderships()
	return metaProc, nil
}

func (n *Node) initOrLoadShardMap(ctx context.Context) (shardmap.Map, error) {
	view, err := n.meta.machine.Views().View()
	if err != nil {
		return shardmap.Map{}, err
	}
	key := keyspace.ShardMapKey()
	val, found, gerr := view.Get(key)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	if cerr := view.Close(); gerr == nil {
		gerr = cerr
	}
	if gerr != nil {
		return shardmap.Map{}, gerr
	}
	if found {
		sm, err := shardmap.Unmarshal(val)
		if err != nil {
			return shardmap.Map{}, diskerr.Corrupted(fmt.Errorf("decode shard map from meta: %w", err))
		}
		if err := n.validateShardMapOwnership(sm); err != nil {
			return shardmap.Map{}, diskerr.Corrupted(err)
		}
		return sm, nil
	}
	sm := shardmap.Default()
	data, err := shardmap.Marshal(sm)
	if err != nil {
		return shardmap.Map{}, err
	}
	if err := n.validateShardMapOwnership(sm); err != nil {
		return shardmap.Map{}, err
	}
	adj, err := n.meta.leading()
	if err != nil {
		return shardmap.Map{}, err
	}
	ans, err := adj.Commit(ctx, commitrequest.Request{
		Snapshot:           lsn,
		Reads:              []commitrequest.Range{commitrequest.Point(key)},
		Writes:             []commitrequest.Range{commitrequest.Point(key)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: data}},
		BaseCatalogVersion: ids.CatalogVersion(catVer),
	})
	if err != nil {
		return shardmap.Map{}, err
	}
	if ans.Kind != commitrequest.Committed {
		if ans.Err != nil {
			return shardmap.Map{}, ans.Err
		}
		return shardmap.Map{}, fmt.Errorf("persist initial shard map got answer %d", ans.Kind)
	}
	defer adj.Release(ans.Ticket)
	select {
	case <-n.meta.machine.Views().Wait(ans.LSN):
		return sm, nil
	case <-n.stopCh:
		return shardmap.Map{}, n.failureErr()
	case <-ctx.Done():
		return shardmap.Map{}, ctx.Err()
	}
}

func (n *Node) validateShardMapOwnership(sm shardmap.Map) error {
	if err := sm.Validate(); err != nil {
		return err
	}
	for _, r := range sm.Ranges {
		if n.byID[r.ShardID] == nil {
			return fmt.Errorf("shard map range [%d, %d) references missing shard %q", r.Start, r.End, r.ShardID)
		}
	}
	for _, sid := range sm.Pins {
		if n.byID[sid] == nil {
			return fmt.Errorf("shard map pin for a tenant references missing shard %q", sid)
		}
	}
	return nil
}

type stateViews struct{ *statemachine.Views }

func (s stateViews) View() (queryprocessor.View, error) {
	v, err := s.Views.View()
	if err != nil {
		return nil, err
	}
	return v, nil
}

// Close stops the watch of the leadership of each shard, closes the tasks of
// the leader and the dispatchers of the Consumers, drains all shard
// processors, optionally syncs pending catalog
// changes, stops shard Run loops, closes the checkpoint by time, optionally
// checkpoints all dirty shards, and
// closes ShardLogs, CommitLog, State Machines, and kv.Pool.
func (n *Node) Close(ctx context.Context, checkpoint bool) error {
	var err error
	for _, sh := range n.shards {
		if sh.watch == nil {
			continue
		}
		if werr := sh.watch.Stop(); !errors.Is(werr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("watch the leadership of shard %q: %w", sh.id, werr))
		}
	}
	if n.leader != nil {
		err = errors.Join(err, closeTask("idempotency removal", n.removal), n.transitions.close(), n.retirement.close(), n.outbox.Close(), n.consumers.stop())
		if derr := n.leader.Drain(ctx); derr != nil {
			err = errors.Join(err, fmt.Errorf("wait for the transactions and the queries of the leader: %w", derr))
		}
		syncStopped := true
		if adj := n.meta.adj.Load(); adj != nil {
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
		rerr := sh.run.stage.Stop()
		if !errors.Is(rerr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("pass the committed entries to the state machine: %w", rerr))
		}
	}
	err = errors.Join(err, closeTask("checkpoint by time", n.checkpointTask), n.closeColumnar())
	if err == nil && checkpoint && n.durable {
		if aerr := n.applyCommitted(); aerr != nil {
			err = aerr
		} else {
			err = n.checkpoint()
		}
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
	for _, sh := range n.shards {
		if cerr := sh.machine.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close shard %q state machine: %w", sh.id, cerr))
		}
	}
	if cerr := n.ref.close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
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

type shardApplier struct {
	n  *Node
	sh *shardUnit
}

func (a shardApplier) AppliedLSN() logentry.LSN {
	a.sh.applyMu.Lock()
	defer a.sh.applyMu.Unlock()
	return a.sh.machine.AppliedLSN()
}

func (a shardApplier) Apply(lsn logentry.LSN, data []byte) error {
	sh := a.sh
	n := a.n
	var droppedConsumers []ids.ObjectID
	var schedules bool
	if sh.id == shardmap.MetaID {
		e, err := logentry.DecodeEntry(lsn, data)
		if err == nil && slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
			var rerr error
			droppedConsumers, schedules, rerr = n.syncer.recordDelta(lsn, e.Mutations)
			if rerr != nil {
				return fmt.Errorf("record the catalog changes of the entry at LSN %d on shard %q: %w", lsn, sh.id, rerr)
			}
		}
	}
	if fn := n.beforeApply.Load(); fn != nil {
		(*fn)(sh, lsn)
	}
	pendingBefore := n.pending()
	sh.applyMu.Lock()
	catalogBefore := sh.machine.CatalogVersion()
	var err error
	if sh == n.global {
		err = n.applyGlobal(lsn, data)
	} else {
		err = sh.machine.Apply(lsn, data)
	}
	catalogChanged := sh.machine.CatalogVersion() != catalogBefore
	sh.applyMu.Unlock()
	if err != nil {
		return err
	}
	for _, id := range droppedConsumers {
		if err := n.consumers.drop(id); err != nil {
			n.stopOnFailure(err)
		}
	}
	if schedules {
		// The pass of the transitions catches the Global Shard up with the
		// change of a Schedule, which Meta applied now.
		n.transitions.wake()
	}
	if catalogChanged && sh != n.meta {
		if err := n.wakeUnpaused(sh, lsn, data); err != nil {
			return fmt.Errorf("find the Consumers and the Queues that the entry at LSN %d on shard %q puts not paused: %w", lsn, sh.id, err)
		}
	}
	if fn := n.afterApply.Load(); fn != nil {
		(*fn)(lsn)
	}
	if sh != n.meta {
		n.columnarApplied()
	}
	n.setDue()
	if pendingBefore < n.amount || n.pending() < n.amount {
		return nil
	}
	return n.checkpoint()
}

// applyGlobal applies the entry at lsn to the State Machine of the Global
// Shard, and to the projection of the SHARED tables. The history of the
// projection gets the writes of the SHARED tables of the entry before the
// projection publishes it, and the projection publishes it before the State
// Machine does: a wait for the State Machine at lsn then ends with the
// projection at lsn too. The caller holds the lock of the apply of the
// Global Shard.
func (n *Node) applyGlobal(lsn logentry.LSN, data []byte) error {
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return n.global.machine.Apply(lsn, data)
	}
	c, err := n.ref.change(e)
	if err != nil {
		return fmt.Errorf("project the entry at LSN %d of the Global Shard: %w", lsn, err)
	}
	n.ref.history.Add(lsn, c.writes)
	if err := n.ref.apply(lsn, e, c); err != nil {
		return err
	}
	return n.global.machine.Apply(lsn, data)
}

func (n *Node) setDue() {
	n.dueMu.Lock()
	defer n.dueMu.Unlock()
	if !n.due.IsZero() {
		return
	}
	n.due = n.o.Clock.Now().Add(checkpointTime)
	n.checkpointTask.Wake()
}

// checkpoint makes a checkpoint of each shard that applied an entry after
// its last checkpoint, or whose Table / State layer holds a batch that is not
// durable: the batch of an install of the Columnar Store, which lets go of
// the files that it retired at its flush. It holds the lock of the apply of a shard only to read
// the LSN that the shard applied and to freeze its memtable, so the shard
// applies its next entries while the flush syncs. The flush holds that LSN
// or a later one, and the journal of the shard drops the entries up to the
// LSN that the flush made durable. checkpointTurn orders the checkpoints with
// each other, with an install of a snapshot, and with Close.
func (n *Node) checkpoint() error {
	n.checkpointTurn <- struct{}{}
	defer func() { <-n.checkpointTurn }()
	n.dueMu.Lock()
	n.due = time.Time{}
	n.dueMu.Unlock()

	flushed := make([]logentry.LSN, len(n.shards))
	errs := make([]error, len(n.shards))
	background.ForkJoin(len(n.shards), func(i int) {
		sh := n.shards[i]
		flushed[i], errs[i] = n.checkpointShard(sh)
	})
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	pendingCommit := false
	for i, sh := range n.shards {
		sh.applyMu.Lock()
		if flushed[i] > sh.saved {
			if err := sh.log.Checkpointed(flushed[i]); err != nil {
				sh.applyMu.Unlock()
				return fmt.Errorf("pass the checkpoint on shard %q at LSN %d to the journal: %w", sh.id, flushed[i], err)
			}
			sh.saved = flushed[i]
		}
		if sh.log.CommittedLSN() > sh.saved {
			pendingCommit = true
		}
		sh.applyMu.Unlock()
	}
	if pendingCommit {
		n.setDue()
	}
	return nil
}

// checkpointShard makes the checkpoint of the shard sh, as checkpoint says,
// and returns the LSN that the flush made durable, or 0 when the shard needs
// no checkpoint. The caller holds checkpointTurn.
func (n *Node) checkpointShard(sh *shardUnit) (logentry.LSN, error) {
	sh.applyMu.Lock()
	target := sh.machine.AppliedLSN()
	// A flush also lets go of the .cpart files that an install of the
	// Columnar Store retired, whose batch waits for it while no entry
	// comes.
	if target <= sh.saved && !sh.machine.Unflushed() {
		sh.applyMu.Unlock()
		return 0, nil
	}
	c, err := sh.machine.Freeze()
	sh.applyMu.Unlock()
	if err == nil {
		err = c.Wait()
	}
	if err == nil && sh == n.global {
		err = n.ref.flush()
	}
	if err != nil {
		return 0, fmt.Errorf("make a checkpoint on shard %q at LSN %d: %w", sh.id, target, err)
	}
	cp, err := sh.machine.CheckpointLSN()
	if err != nil {
		return 0, fmt.Errorf("read the checkpoint on shard %q at LSN %d: %w", sh.id, target, err)
	}
	return cp, nil
}

func (n *Node) applyCommitted() error {
	for _, sh := range n.shards {
		target := sh.log.CommittedLSN()
		if sh.machine.AppliedLSN() >= target {
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		err := sh.log.Run(ctx, &untilApplied{applier: shardApplier{n: n, sh: sh}, target: target, done: cancel})
		cancel()
		if !errors.Is(err, context.Canceled) || sh.machine.AppliedLSN() < target {
			return fmt.Errorf("pass the committed entries on shard %q up to LSN %d to the state machine before the checkpoint: %w", sh.id, target, err)
		}
	}
	return nil
}

type untilApplied struct {
	applier shardApplier
	target  logentry.LSN
	done    func()
}

func (u *untilApplied) AppliedLSN() logentry.LSN { return u.applier.AppliedLSN() }

func (u *untilApplied) TakeSnapshot() (journal.Snapshot, error) { return u.applier.TakeSnapshot() }

func (u *untilApplied) InstallSnapshot(snap journal.Snapshot) error {
	return u.applier.InstallSnapshot(snap)
}

func (u *untilApplied) Apply(lsn logentry.LSN, data []byte) error {
	err := u.applier.Apply(lsn, data)
	if u.AppliedLSN() >= u.target {
		u.done()
	}
	return err
}

// pending returns the bytes of the Journals of the shards that wait for a
// checkpoint, or 0 when the Journals of the options replace the cluster.
func (n *Node) pending() int64 {
	if n.cluster == nil {
		return 0
	}
	return n.cluster.PendingBytes()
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

func makeShardDirs(fsys vfs.FS, dir string, shardIDs []ids.ShardID) error {
	shardsRoot := filepath.Join(dir, ShardsDir)
	created := false
	for _, id := range shardIDs {
		sdir := ShardDir(dir, id)
		info, err := fsys.Stat(sdir)
		switch {
		case err == nil && !info.IsDir():
			return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", sdir, serverflags.DataDir.Name())
		case err == nil:
			continue
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("read the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
		}
		if err := fsys.Mkdir(sdir); err != nil {
			return fmt.Errorf("make the data directory %s (%s): %w", sdir, serverflags.DataDir.Name(), err)
		}
		created = true
	}
	if !created {
		return nil
	}
	d, err := fsys.OpenDir(shardsRoot)
	if err != nil {
		return fmt.Errorf("open the directory %s to sync the new shard directories: %w", shardsRoot, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return fmt.Errorf("sync the directory %s after it got the new shard directories: %w", shardsRoot, serr)
	}
	if cerr != nil {
		return fmt.Errorf("close the directory %s after its sync: %w", shardsRoot, cerr)
	}
	return nil
}

func makeDataDir(fsys vfs.FS, dir string) error {
	info, err := fsys.Stat(dir)
	switch {
	case err == nil && !info.IsDir():
		return fmt.Errorf("the data directory %s (%s) is a file that is not a directory", dir, serverflags.DataDir.Name())
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("read the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := makeDataDir(fsys, parent); err != nil {
			return err
		}
	}
	if err := fsys.Mkdir(dir); err != nil {
		return fmt.Errorf("make the data directory %s (%s): %w", dir, serverflags.DataDir.Name(), err)
	}
	d, err := fsys.OpenDir(parent)
	if err != nil {
		return fmt.Errorf("open the directory %s to sync the new data directory %s: %w", parent, dir, err)
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return fmt.Errorf("sync the directory %s after it got the data directory %s: %w", parent, dir, serr)
	}
	if cerr != nil {
		return fmt.Errorf("close the directory %s after its sync: %w", parent, cerr)
	}
	return nil
}

func (n *Node) server() sysview.Server {
	s := sysview.Server{InMemory: n.o.InMemory, MemoryLimit: n.o.MemoryLimit, ConsumerWorkers: n.consumerWorkers, OutboxLastError: n.outbox.LastError}
	if !n.o.InMemory {
		fsys, dir := n.o.FS, n.o.Dir
		s.DiskFree = func() (uint64, error) {
			space, err := fsys.Statfs(dir)
			if err != nil {
				return 0, fmt.Errorf("read the free space of the data directory %s: %w", dir, err)
			}
			return space.Avail, nil
		}
	}
	return s
}

// shardAdjudicator is the Adjudicator of a shard as its Query Processor uses
// it: a commit of a Tenant Shard that read SHARED tables checks its reads
// of them against the projection first, as commitShared says, and a commit
// that leaves work for the pass of the transitions wakes it.
type shardAdjudicator struct {
	termAdjudicator
}

// commitShared commits req of the Tenant Shard sh, which read SHARED
// tables, with commit, the commit of adj. adj is the Adjudicator of the term
// of sh that the caller took once: the ticket and the commit belong to the
// same term, also when a new term of sh starts while the projection catches
// up. It holds a ticket of the tenant of req from before
// the check of its reads of SHARED tables until the State Machine of sh
// applied its entry, or until the commit ends without one. The ticket
// outlasts the call when ctx ends after the Journal took the entry. With the
// ticket, it catches the projection up with the Global Shard with catchUp,
// and checks the reads of req against the history of the projection after
// the snapshot of req: a write after it aborts req with SharedConflict.
// Then it commits req with commit. A failure to catch up fails the commit
// before its entry, as ReadLSN does.
//
// Each commit catches up at its own commit, also the commit of a run alone:
// a write of the Global Shard can commit after the run pinned its snapshot
// of the projection, and before a commit of the shard that the run reads.
// No wait for the Global Shard holds the token of serial of the
// Adjudicator: a run alone, which holds that token, catches up with
// Alone.Outside, and checks its reads against the entries of the shard of
// that time when it takes the token again.
func (n *Node) commitShared(ctx context.Context, sh *shardUnit, adj *adjudicator.Adjudicator, req commitrequest.Request, commit func(context.Context, commitrequest.Request) (commitrequest.Answer, error), catchUp func(context.Context) error) (commitrequest.Answer, error) {
	gen := adj.AcquireRefTicket(req.Tenant)
	if err := catchUp(ctx); err != nil {
		adj.ReleaseRefTicket(req.Tenant, gen, false)
		return commitrequest.Answer{}, err
	}
	if reason, read, conflict := n.ref.history.Check(req.SharedSnapshot, req.SharedReads); conflict {
		defer adj.ReleaseRefTicket(req.Tenant, gen, false)
		return n.sharedConflict(ctx, adj, req, reason, read, commit)
	}
	req.RefTicket = gen
	ans, err := commit(ctx, req)
	// An error says that the Journal never commits an entry of req. After
	// an answer, the ticket lasts until the shard applied the entry, also
	// when ctx ends first.
	defer adj.ReleaseRefTicket(req.Tenant, gen, err == nil)
	if err == nil && ans.Kind == commitrequest.Committed && !ans.Ticket.IsZero() {
		//detcheck:allow the ticket of a commit lasts until the shard applied its entry, the end of the term, or the end of its request
		select {
		case <-sh.machine.Views().Wait(ans.LSN):
		case <-adj.Stopped():
		case <-ctx.Done():
		}
	}
	return ans, err
}

// catchUpRef catches the projection of the SHARED tables up with the Global
// Shard, as ReadIndex does.
func (n *Node) catchUpRef(ctx context.Context) error {
	_, err := (refSource{n: n}).ReadIndex(ctx)
	return err
}

// sharedConflict returns the abort of req, whose read of a SHARED table at
// the index read conflicted for reason. The reads of req and its reads of
// SHARED tables share their indexes, so the abort names the first read
// that conflicted of all of them: sharedConflict checks the reads of req on
// the shard too, with commit and a request that writes nothing. An abort
// that is not a conflict comes first, the one of the shard before the one
// of the SHARED tables.
func (n *Node) sharedConflict(ctx context.Context, adj *adjudicator.Adjudicator, req commitrequest.Request, reason commitrequest.Reason, read int, commit func(context.Context, commitrequest.Request) (commitrequest.Answer, error)) (commitrequest.Answer, error) {
	shared := commitrequest.Answer{Kind: commitrequest.Aborted, Reason: reason, LSN: adj.AppendedLSN(), SharedConflict: true}
	if reason == commitrequest.Conflict {
		shared.Read = read
	}
	local, err := commit(ctx, commitrequest.Request{Snapshot: req.Snapshot, Reads: req.Reads})
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if local.Kind != commitrequest.Aborted {
		return shared, nil
	}
	shared.LSN = local.LSN
	switch {
	case local.Reason != commitrequest.Conflict:
		local.Read = 0
		return local, nil
	case reason != commitrequest.Conflict, read < local.Read:
		return shared, nil
	}
	return local, nil
}

func (a shardAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	release, err := a.n.outboxGate.Quiesce(ctx, req)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	defer release()
	var ans commitrequest.Answer
	if len(req.SharedReads) > 0 && a.sh != a.n.global {
		var adj *adjudicator.Adjudicator
		if adj, err = a.sh.leading(); err == nil {
			ans, err = a.n.commitShared(ctx, a.sh, adj, req, adj.Commit, a.n.catchUpRef)
		}
	} else {
		ans, err = a.termAdjudicator.Commit(ctx, req)
	}
	a.n.wakeForWork(a.sh, req, ans, err)
	a.n.outboxGate.InvalidateCommit(req, ans, err)
	return ans, err
}

func (a shardAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return nil, err
	}
	r, err := adj.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return shardAlone{Alone: r, adj: adj, a: a}, nil
}

// shardAlone is a run alone of a shard: its commit checks the reads of
// SHARED tables as a commit of shardAdjudicator does, and its commit that
// leaves work for the pass of the transitions wakes it.
type shardAlone struct {
	*adjudicator.Alone
	// adj is the Adjudicator of the term that began the run.
	adj *adjudicator.Adjudicator
	a   shardAdjudicator
}

func (r shardAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	var ans commitrequest.Answer
	var err error
	if len(req.SharedReads) > 0 && r.a.sh != r.a.n.global {
		catchUp := func(ctx context.Context) error { return r.Outside(ctx, r.a.n.catchUpRef) }
		ans, err = r.a.n.commitShared(ctx, r.a.sh, r.adj, req, r.Alone.Commit, catchUp)
		r.End()
	} else {
		ans, err = r.Alone.Commit(ctx, req)
	}
	r.a.n.wakeForWork(r.a.sh, req, ans, err)
	r.a.n.outboxGate.InvalidateCommit(req, ans, err)
	return ans, err
}
