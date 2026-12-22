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
// When pending CommitLog bytes reach Options.CheckpointAmount, or when
// checkpointTime elapses on the clock of the node after the first
// uncheckpointed entry, the node checkpoints every shard whose AppliedLSN()
// advanced past its saved LSN and reports each shard's checkpointed LSN to
// its ShardLog so CommitLog reclaims old segments and resets pending WAL
// bytes to 0. A checkpoint holds the lock of the apply of a shard only to
// read its AppliedLSN() and freeze the memtable of its KV Store; the shard
// applies the next entries while the flush syncs.
// internal/node/internal/checkpointer owns both triggers and serializes
// checkpoints with snapshot installs and Close.
//
// # Background work
//
// The background work of the node runs as tasks of the executor of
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
// SEEK that the Query Processor of a Data Shard commits, and a change of the
// catalog that a Data Shard applies, which can add a Consumer or change
// where it starts, wake the pass of the transitions, and a TRUNCATE STREAM
// or a PURGE TENANT wakes the retirement. The retirement runs only on such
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
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/catsync"
	"github.com/osmiadb/osmia/internal/node/internal/checkpointer"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/nodemetrics"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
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
	id      ids.ShardID
	log     journal.Log
	machine *statemachine.Machine
	run     *journalRun
	applyMu sync.Mutex
	saved   logentry.LSN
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
	// share, and columnar runs their background maintenance tasks.
	colCache   *columnar.ChunkCache
	columnar   *colbuild.Runner
	catalogs   *catalog.Versions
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
	metricsAgg     *nodemetrics.Aggregator
	metricsCol     *nodemetrics.Collector
	checkpointer   *checkpointer.Checkpointer
	streamUpkeep   *streamupkeep.Runner
	consumerUpkeep *consumerupkeep.Runner
	// clock is the LeaderClock of the terms of the shards, as termClock
	// gives it.
	clockMu sync.Mutex
	clock   *adjudicator.LeaderClock
	// consumers holds the workers of the Consumers.
	consumers *delivery.Service
	// outboxGate orders the sends of the events of EMIT ASYNC INTO with the
	// discards that must see no send in flight.
	outboxGate *outbox.SendGate
	// outbox sends the events of EMIT ASYNC INTO to their receivers.
	outbox *outbox.Engine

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
		Columnar: columnar.Options{Cache: colCache, OnCorrupt: colbuild.OnCorrupt(stop), OnFatalIO: stop, Files: pool.Files()},
	}

	shardIDs := AllShardIDs()
	for _, id := range shardIDs {
		if o.Journals != nil && o.Journals[id] == nil {
			return nil, errors.Join(fmt.Errorf("open the node: the options give no journal of shard %q", id), pool.Close())
		}
	}
	var cl clusterLog
	var shardLog func(id ids.ShardID) (journal.Log, error)
	if !o.InMemory {
		if err := makeDataDir(o.FS, o.Dir); err != nil {
			return nil, errors.Join(err, pool.Close())
		}
		if err := makeDataDir(o.FS, filepath.Join(o.Dir, ShardsDir)); err != nil {
			return nil, errors.Join(err, pool.Close())
		}
		if err := makeShardDirs(o.FS, o.Dir, shardIDs); err != nil {
			return nil, errors.Join(err, pool.Close())
		}
	}
	switch {
	case o.Journals != nil:
	case o.InMemory:
		c := mem.NewCluster()
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(id) }
	default:
		c, err := commitlog.Open(o.FS, filepath.Join(o.Dir, WALDir), commitlog.Options{
			SegmentSize: o.SegmentSize,
			Clock:       o.Clock,
			Metrics:     o.Metrics,
			Executor:    o.Executor,
		})
		if err != nil {
			return nil, errors.Join(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err), pool.Close())
		}
		cl, shardLog = c, func(id ids.ShardID) (journal.Log, error) { return c.Shard(id) }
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
				err = errors.Join(err, opened.Close())
			}
			err = errors.Join(err, cl.Close(), pool.Close())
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
			id:      id,
			log:     StopOnFailure(logs[i], o.Stop),
			machine: machines[i],
			saved:   saved,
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
	if !o.InMemory {
		refFS, refDir = o.FS, filepath.Join(o.Dir, RefKVDir)
		if err := makeDataDir(refFS, refDir); err != nil {
			err = errors.Join(err, globalView.Close())
			return nil, cleanup(fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err))
		}
	}
	ref, err := refkv.Open(refFS, refDir, opts.Tables, globalView, memory.Reservation())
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
func startNode(cl clusterLog, pool *kv.Pool, memory *memlimit.Budget, colCache *columnar.ChunkCache, shards []*shardUnit, ref *refkv.Store, durable bool, o Options) *Node {
	if o.MaxSharedDataBytes <= 0 {
		o.MaxSharedDataBytes = refkv.DefaultMaxSharedDataBytes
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
		cluster:    cl,
		pool:       pool,
		memory:     memory,
		colCache:   colCache,
		catalogs:   catalog.NewVersions(),
		shards:     shards,
		byID:       byID,
		meta:       byID[shardmap.MetaID],
		global:     byID[shardmap.GlobalID],
		ref:        ref,
		dataShards: dataShards,
		durable:    durable,
		failed:     failed,
		stopCh:     make(chan struct{}),
		o:          o,
	}
	n.router = newNodeRouter(n)
	n.consumers = delivery.New(delivery.Config{
		Shards:        newDeliveryAccess(n),
		Executor:      o.Executor,
		StopOnFailure: n.stopOnFailure,
	})
	obShards := make([]outbox.Shard, len(n.dataShards))
	for i, sh := range n.dataShards {
		obShards[i] = outboxShard{n: n, sh: sh}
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
	n.refSrc = refkv.NewSource(refkv.SourceConfig{
		Store: n.ref,
		ReadLSN: func(ctx context.Context) (logentry.LSN, error) {
			target, err := n.global.log.ReadLSN(ctx)
			if err != nil {
				return 0, readLSNError(ctx, n.global, err)
			}
			return target, nil
		},
		AppendedLSN: func() logentry.LSN {
			if adj := n.global.adj.Load(); adj != nil {
				return adj.AppendedLSN()
			}
			return 0
		},
		StopCh:     n.stopCh,
		FailureErr: n.failureErr,
	})
	catShards := make([]catsync.Shard, len(n.dataShards))
	colShards := make([]colbuild.Shard, len(n.dataShards))
	streamShards := make([]streamupkeep.Shard, len(n.dataShards))
	consumerShards := make([]consumerupkeep.Shard, len(n.dataShards))
	metricDataShards := make([]nodemetrics.Shard, len(n.dataShards))
	cpShards := make([]checkpointer.Shard, len(n.shards))
	metricAllShards := make([]nodemetrics.Shard, len(n.shards))
	allMachines := make([]*statemachine.Machine, len(n.shards))
	for i, sh := range n.shards {
		allMachines[i] = sh.machine
		cpShards[i] = checkpointer.Shard{
			ID:           sh.id,
			IsGlobal:     sh == n.global,
			Machine:      sh.machine,
			CommittedLSN: sh.log.CommittedLSN,
			Checkpointed: sh.log.Checkpointed,
			LockApply: func() checkpointer.ApplyGuard {
				sh.applyMu.Lock()
				return shardApplyGuard{sh: sh}
			},
		}
		metricAllShards[i] = nodemetrics.Shard{
			ID:             sh.id,
			Machine:        sh.machine,
			CatalogVersion: sh.catalogVersion,
			OldestSnapshotAge: func() time.Duration {
				if sh.proc == nil {
					return 0
				}
				return sh.proc.Snapshots().OldestAge()
			},
		}
	}
	for i, sh := range n.dataShards {
		catShards[i] = catsync.Shard{
			ID:                 sh.id,
			IsGlobal:           sh == n.global,
			CatalogVersion:     sh.catalogVersion,
			CommittedLSN:       sh.log.CommittedLSN,
			Leading:            func() (shardcommit.Leader, error) { return sh.leading() },
			View:               sh.machine.Views().View,
			WaitCatalogApplied: func(ctx context.Context) error { return n.waitShardCatalogApplied(ctx, sh) },
			WaitAppliedLSN:     func(ctx context.Context, target logentry.LSN) error { return n.waitShardAppliedLSN(ctx, sh, target) },
		}
		streamShards[i] = streamupkeep.Shard{
			ID:           sh.id,
			IsGlobal:     sh == n.global,
			Machine:      sh.machine,
			CommittedLSN: sh.log.CommittedLSN,
			Leading:      func() (shardcommit.Leader, error) { return sh.leading() },
			LeaderTime: func() (time.Time, error) {
				adj, err := sh.leading()
				if err != nil {
					return time.Time{}, err
				}
				return adj.LeaderTime(), nil
			},
			HasLeader:   func() bool { return sh.adj.Load() != nil },
			WaitApplied: func(ctx context.Context) error { return n.waitShardApplied(ctx, sh) },
		}
		consumerShards[i] = consumerupkeep.Shard{
			ID:             sh.id,
			IsGlobal:       sh == n.global,
			Machine:        sh.machine,
			CommittedLSN:   sh.log.CommittedLSN,
			CatalogVersion: sh.catalogVersion,
			Leading:        func() (shardcommit.Leader, error) { return sh.leading() },
			ConsumerState: func(ctx context.Context, id ids.ObjectID) (adjudicator.ConsumerState, error) {
				adj, err := sh.leading()
				if err != nil {
					return adjudicator.ConsumerState{}, err
				}
				return adj.ConsumerState(ctx, id)
			},
			WaitCatalogApplied: func(ctx context.Context) error { return n.waitShardCatalogApplied(ctx, sh) },
		}
		metricDataShards[i] = nodemetrics.Shard{
			ID:             sh.id,
			Machine:        sh.machine,
			CatalogVersion: sh.catalogVersion,
			OldestSnapshotAge: func() time.Duration {
				if sh.proc == nil {
					return 0
				}
				return sh.proc.Snapshots().OldestAge()
			},
		}
		freeSpace := func() (opt.Val[uint64], error) { return opt.None[uint64](), nil }
		if !o.InMemory {
			fsys, dir := o.FS, ShardDir(o.Dir, sh.id)
			freeSpace = func() (opt.Val[uint64], error) {
				space, err := fsys.Statfs(dir)
				if errors.Is(err, errors.ErrUnsupported) {
					return opt.None[uint64](), nil
				}
				if err != nil {
					return opt.None[uint64](), err
				}
				return opt.Some(space.Avail), nil
			}
		}
		colShards[i] = colbuild.Shard{
			ID:      sh.id,
			Machine: sh.machine,
			LockApply: func() func() {
				sh.applyMu.Lock()
				return sh.applyMu.Unlock
			},
			FreeSpace: freeSpace,
		}
	}
	n.consumerUpkeep = consumerupkeep.New(consumerupkeep.Config{
		DataShards: consumerShards,
		CatchUpCatalog: func(ctx context.Context, shardID ids.ShardID) error {
			return n.router.CatchUpCatalog(ctx, 0, shardID)
		},
		ConsumersReady: n.consumers.Ready,
	})
	n.streamUpkeep = streamupkeep.New(streamupkeep.Config{
		Clock:         o.Clock,
		Executor:      o.Executor,
		DataShards:    streamShards,
		StopOnFailure: n.stopOnFailure,
		WakeRoom:      n.outbox.WakeRoom,
		WakeUpkeep:    n.outbox.WakeUpkeep,
		WakeEmit:      n.outbox.WakeEmit,
		SyncSchedules: func(ctx context.Context) error {
			target := n.syncer.ScheduleVersion()
			if n.global.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, n.global.id)
		},
		RunConsumers: n.consumerUpkeep.RunConsumers,
		RunSchedules: n.consumerUpkeep.RunSchedules,
	})
	n.syncer = catsync.New(catsync.Config{
		BaseVersion:     n.meta.catalogVersion(),
		Meta:            metaSyncShard(n),
		DataShards:      catShards,
		WakeTransitions: n.streamUpkeep.WakeTransitions,
		WakeOutboxRetry: n.outbox.WakeRetry,
		ConsumersReady:  n.consumers.Ready,
	})
	n.checkpointer = checkpointer.New(checkpointer.Config{
		Clock:    o.Clock,
		Executor: o.Executor,
		Amount:   o.CheckpointAmount,
		Interval: checkpointTime,
		PendingBytes: func() int64 {
			if n.cluster == nil {
				return 0
			}
			return n.cluster.PendingBytes()
		},
		FlushRef:      n.ref.Flush,
		Shards:        cpShards,
		StopOnFailure: n.stopOnFailure,
	})
	n.columnar = colbuild.New(colbuild.Config{
		Clock:         o.Clock,
		Executor:      o.Executor,
		Pool:          pool,
		Cache:         colCache,
		AllMachines:   allMachines,
		DataShards:    colShards,
		Checkpoint:    n.checkpointer.Checkpoint,
		SetDue:        n.checkpointer.SetDue,
		StopOnFailure: n.stopOnFailure,
	})
	n.metricsAgg = nodemetrics.NewAggregator(o.Metrics)
	n.metricsCol = nodemetrics.NewCollector(nodemetrics.Config{
		Clock:           o.Clock,
		Pool:            pool,
		Meta:            metricAllShards[slices.IndexFunc(n.shards, func(sh *shardUnit) bool { return sh == n.meta })],
		Global:          metricAllShards[slices.IndexFunc(n.shards, func(sh *shardUnit) bool { return sh == n.global })],
		AllShards:       metricAllShards,
		DataShards:      metricDataShards,
		Agg:             n.metricsAgg,
		RouterEpoch:     func() ids.ShardMapEpoch { return n.router.currentMap().Epoch },
		LagVersions:     n.syncer.LagVersions,
		ConsumerWorkers: n.consumers.Workers,
		ScheduleOverdue: consumerupkeep.ScheduleOverdue,
	})
	if o.Metrics != nil {
		o.Metrics.ObserveStorage(n.metricsCol.Storage)
		o.Metrics.ObserveCheckpoint(n.checkpointer.Pending)
		o.Metrics.ObserveShards(n.metricsCol.Shards)
		o.Metrics.ObserveColumnar(n.columnar.Metrics)
	}
	n.columnar.Start()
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

func (n *Node) stopOnFailure(err error) { _ = n.o.Stop(context.Background(), err) }

func closeTask(name string, t *background.Task) error {
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", name, err)
	}
	return nil
}

// AdvanceTransitions runs due stream transitions, position retirement,
// columnar maintenance, and outbox delivery/upkeep, then waits until the
// executor is quiet.
func (n *Node) AdvanceTransitions(_ context.Context, _ time.Time) error {
	if n.leader == nil {
		return nil
	}
	n.streamUpkeep.WakeTransitions()
	n.streamUpkeep.WakeRetirement()
	n.columnar.Wake()
	n.outbox.WakeRetry()
	n.o.Executor.RunUntilQuiet()
	return nil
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
	if sm := n.metricsAgg.ForShard(n.meta.id); sm != nil {
		metaQPM = sm
	}
	n.metaAdj = catsync.NewMetaAdjudicator(termAdjudicator{n: n, sh: n.meta}, n.syncer, metaSyncShard(n))
	metaViews := n.meta.machine.Views()

	metaProc, err := queryprocessor.Start(ctx, queryprocessor.Config{
		Ref:         n.refSrc,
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
		Logger:      n.o.Logger,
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
		if sm := n.metricsAgg.ForShard(sh.id); sm != nil {
			qpM = sm
		}
		var ref queryprocessor.Ref
		if sh != n.global {
			ref = n.refSrc
		}
		shID := sh.id
		proc, err := queryprocessor.Start(ctx, queryprocessor.Config{
			Ref:           ref,
			Storage:       expiringViews{stateViews: stateViews{sh.machine.Views()}, wake: func() { n.streamUpkeep.WakeIfDue(shID) }},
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
		n.o.Metrics.ObserveFencedTenants(n.FencedTenantCount)
	}
	n.leader = metaProc
	r := metaProc.Removal(func() { n.removal.Wake() })
	n.removal = n.o.Executor.Register("idempotency removal", background.Maintenance, r.Step, n.stopOnFailure)
	n.removal.Wake()
	n.streamUpkeep.Start()
	n.outbox.Register()
	n.watchLeaderships()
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
		err = errors.Join(err, closeTask("idempotency removal", n.removal), n.streamUpkeep.Close(), n.outbox.Close(), n.consumers.Stop())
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
	err = errors.Join(err, n.checkpointer.Close(), n.columnar.Close())
	if err == nil && checkpoint && n.durable {
		if aerr := n.applyCommitted(); aerr != nil {
			err = aerr
		} else {
			err = n.checkpointer.Checkpoint()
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
	if cerr := n.ref.Close(); cerr != nil {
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

func (n *Node) server() sysview.Server {
	s := sysview.Server{InMemory: n.o.InMemory, MemoryLimit: n.o.MemoryLimit, ConsumerWorkers: n.consumers.Workers, OutboxLastError: n.outbox.LastError}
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
