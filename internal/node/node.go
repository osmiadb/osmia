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
// A node runs 10 shards: "meta" (catalog, auth, and ShardMap), "shard_0"
// (global shared tables and tenantless events), and "shard_1".."shard_8"
// (tenant Data Shards). All 10 shards share one CommitLog, one kv.Pool, and
// one catalog.Versions cache, while each shard owns an independent State
// Machine, ShardLog, Adjudicator, and Query Processor.
//
// # Checkpoints
//
// When pending CommitLog bytes reach Options.CheckpointAmount, or when
// checkpointTime elapses after the first uncheckpointed entry, the node
// checkpoints every shard whose AppliedLSN() advanced past its saved LSN and
// reports each shard's checkpointed LSN to its ShardLog so CommitLog reclaims
// old segments and resets pending WAL bytes to 0.
//
// # Streams over time
//
// Each Data Shard leader runs the transitions of each Stream over time with
// requests to its Adjudicator. A StreamPromote makes the scheduled events
// whose visible_at came visible, and a StreamExpire deletes the visible
// events of a Stream with a max_age that have been visible for max_age or
// longer. Each entry of either changes at most
// commitrequest.MaxPromotedEvents or commitrequest.MaxExpiredEvents events,
// and the leader sends requests until one changes no event and writes no
// entry. So a pass over the shards writes nothing when no event became
// visible or expired. The Adjudicator also makes the due events of a Stream
// visible before it decides any request that references the Stream, with
// the same StreamPromote, so the pass only finds the events that no request
// needed.
//
// The same pass retires the positions of the Stream layer that TRUNCATE
// STREAM and PURGE TENANT left: those delete only the keys of the events,
// because the positions of one tenant are scattered. The first key of the
// index of the lowest positions of the live events of the tenants of a
// Stream is the lowest position of a live event, visible or scheduled. A
// scheduled event can be at a lower position than every visible event,
// because it becomes visible after the events emitted after it. Every
// position below the lowest live one is dead, and the pass deletes the ones
// that are not deleted yet with a StreamDelete, at most maxRetiredRanges
// ranges in one entry. Then the deleted positions below the lowest live
// event are one run, and the segments wholly below it retire.
//
// The pass runs on a timer every transitionInterval, at once when
// AdvanceTransitions asks for it, and when a snapshot of a Data Shard is
// taken after the time of the next transition of the shard: the time at
// which its next scheduled event becomes visible or its next event expires.
// The last wakes the pass and does not wait for it: a snapshot can be taken
// while a run alone holds the Adjudicator, which the pass needs.
//
// A write that leaves work for the pass that no time drives wakes it too,
// so that the work does not wait for the timer: a SEEK, a TRUNCATE STREAM,
// or a PURGE TENANT that the Query Processor of a Data Shard commits, and a
// change of the catalog that a Data Shard applies, which can add a Consumer
// or change where it starts. A commit wakes the pass once the Journal
// committed its entry, which the shard can apply later, so the pass on each
// shard first waits until the shard applied every committed entry. The
// timer serves the times: the next transition of each shard, and the
// deadlines of the deliveries.
//
// The drop of a Stream on Meta reaches each Data Shard through the
// CatalogSyncer, which adds the deletion of the keys of the events and of
// the counts of the Stream, and its drop from the Stream layer.
//
// # Consumers
//
// The Adjudicator of each Data Shard decides the deliveries and the
// settlements of its events. The node gives it the Consumers of the catalog
// of the shard: their settings, and a tree of their filters on the words
// before their first wildcard, which checks each filter on the path of a
// TYPE with catalog.MatchTopic. A worker attaches to a Consumer with
// Subscribe and asks for events with credits, and the node asks the shards
// that can have events to deliver for deliveries, in turn, and gives the
// events to the workers with credits. The same pass runs the backfill of
// the Consumers, the expiry of their deliveries, and the limits of their
// DLQs, and sleeps until the next deadline of a delivery, at most
// transitionInterval. Each request of a Consumer first catches the catalog
// of its shard up with Meta, so that it takes the last settings of the
// Consumer. A SIGTERM ends the workers through the server, and Close stops
// the dispatchers before the shards.
package node

import (
	"bytes"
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
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/halt"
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

// AllShardIDs returns the canonical 10 shard IDs of a node in deterministic
// order: "meta", "shard_0", "shard_1".."shard_8".
func AllShardIDs() []string {
	data := shardmap.DefaultDataShardIDs()
	ids := make([]string, 0, 2+len(data))
	ids = append(ids, shardmap.MetaID, shardmap.GlobalID)
	ids = append(ids, data...)
	return ids
}

// ShardDir returns the State Machine directory path for shardID under dataDir.
func ShardDir(dataDir, shardID string) string {
	return filepath.Join(dataDir, ShardsDir, shardID)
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
}

type shardUnit struct {
	id       string
	log      journal.Log
	machine  *statemachine.Machine
	applyMu  sync.Mutex
	saved    logentry.LSN
	syncGate chan struct{}
	node     *Node
	adj      *adjudicator.Adjudicator
	proc     *queryprocessor.Processor
	// nextTransition is the time, in microseconds since the Unix epoch, at
	// which the next scheduled event of a Stream on the shard becomes
	// visible, or its next event expires, as the last pass of the
	// transitions saw it, or noTransition.
	nextTransition atomic.Int64
	// leadEnds holds the end of each stream of the Stream layer when the
	// node began to lead.
	leadEnds map[uint64]uint64
	// consumers keeps the Consumers of the catalog of the shard.
	consumers shardConsumers
}

func (sh *shardUnit) catalogVersion() logentry.LSN {
	return sh.machine.Views().CatalogVersion()
}

// Node is a multi-shard node. Open returns it.
type Node struct {
	commitLog  *commitlog.CommitLog
	pool       *kv.Pool
	catalogs   *catalog.Versions
	holding    atomic.Bool
	shards     []*shardUnit
	byID       map[string]*shardUnit
	meta       *shardUnit
	global     *shardUnit
	dataShards []*shardUnit // shard_0 and shard_1..shard_8
	router        *nodeRouter
	syncer        *CatalogSyncer
	metaAdj       *metaAdjudicator
	shard0History *adjudicator.CommitHistory
	metricsAgg    *nodeMetricsAgg
	// consumers holds the workers of the Consumers.
	consumers *consumerEngine

	durable     bool
	amount      int64
	stopRun     context.CancelFunc
	ran         chan error
	failed      chan error
	stopOnce    sync.Once
	stopCh      chan struct{}
	stopErrMu   sync.Mutex
	stopErr     error
	leader      *queryprocessor.Processor
	stopRemoval context.CancelFunc
	removed     chan struct{}
	o           Options
	// ownExecutor is the executor that Open made, or nil when the options
	// gave one.
	ownExecutor *background.Executor

	// streamDefs keeps the Streams of the catalog for the passes of the
	// transitions, which transitionMu makes run one at a time.
	streamDefs      streamCatalog
	transitionMu    sync.Mutex
	transitionWake  chan struct{}
	stopTransitions context.CancelFunc
	transitioned    chan struct{}

	dueSet chan struct{}
	timed  chan struct{}

	// runCtx ends when Close starts to stop the shards. colPool is the
	// Pool of the Columnar Stores of the shards, colWake wakes the loop of
	// the background steps of the Columnar Stores, and colDone is closed
	// when that loop returns. stopExpiry stops the loop of the TTL expiry,
	// expiryDone is closed when it returns, and expiryMu makes the rounds of
	// the TTL expiry run one at a time.
	runCtx     context.Context
	colPool    *columnar.Pool
	colWake    chan struct{}
	colDone    chan struct{}
	stopExpiry context.CancelFunc
	expiryDone chan struct{}
	expiryMu   sync.Mutex

	checkpointMu sync.Mutex
	dueMu        sync.Mutex
	due          time.Time
	onCheckpoint func()
	afterApply   atomic.Pointer[func(logentry.LSN)]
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
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: o.MemoryBudget})
	colPool := columnar.NewPool(columnar.PoolOptions{MemoryBudget: o.MemoryBudget, Clock: o.Clock})
	colWake := make(chan struct{}, 1)
	stop := func(err error) { _ = o.Stop(context.Background(), err) }
	opts := statemachine.Options{
		Tables: kv.Options{
			OnBroken:     stop,
			Clock:        o.Clock,
			MemoryBudget: o.MemoryBudget,
			Pool:         pool,
			Executor:     o.Executor,
		},
		Streams:  stream.Options{OnBroken: stop},
		Columnar: columnar.Options{Pool: colPool, OnBroken: stop, OnChange: func() { signal(colWake) }},
	}

	ids := AllShardIDs()
	var cl *commitlog.CommitLog
	if o.InMemory {
		cl = commitlog.OpenMem()
	} else {
		if err := makeDataDir(o.FS, o.Dir); err != nil {
			_ = pool.Close()
			return nil, err
		}
		if err := makeDataDir(o.FS, filepath.Join(o.Dir, ShardsDir)); err != nil {
			_ = pool.Close()
			return nil, err
		}
		if err := makeShardDirs(o.FS, o.Dir, ids); err != nil {
			_ = pool.Close()
			return nil, err
		}
		var err error
		cl, err = commitlog.Open(o.FS, filepath.Join(o.Dir, WALDir), commitlog.Options{
			SegmentSize: o.SegmentSize,
			Clock:       o.Clock,
			Metrics:     o.Metrics,
			Executor:    o.Executor,
		})
		if err != nil {
			_ = pool.Close()
			return nil, fmt.Errorf("open the data directory %s (%s): %w", o.Dir, serverflags.DataDir.Name(), err)
		}
	}

	shards := make([]*shardUnit, 0, len(ids))
	cleanup := func(cause error) error {
		for _, sh := range shards {
			if sh.log != nil {
				if cerr := sh.log.Close(); cerr != nil {
					cause = errors.Join(cause, fmt.Errorf("close shard %q log: %w", sh.id, cerr))
				}
			}
		}
		if cerr := cl.Close(); cerr != nil {
			cause = errors.Join(cause, fmt.Errorf("close the CommitLog: %w", cerr))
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

	logs := make([]*commitlog.ShardLog, 0, len(ids))
	for _, id := range ids {
		sl, err := cl.Shard(id)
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

	machines := make([]*statemachine.Machine, len(ids))
	openErrs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(idx int, shardID string) {
			defer wg.Done()
			if o.InMemory {
				machines[idx], openErrs[idx] = statemachine.Open(vfs.NewMem(), shardID, opts)
			} else {
				machines[idx], openErrs[idx] = statemachine.Open(o.FS, ShardDir(o.Dir, shardID), opts)
			}
		}(i, id)
	}
	wg.Wait()

	var firstErr error
	for i, id := range ids {
		if openErrs[i] == nil && machines[i] != nil {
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
			id:       id,
			log:      StopOnFailure(logs[i], o.Stop),
			machine:  machines[i],
			saved:    saved,
			syncGate: make(chan struct{}, 1),
		})
	}
	if firstErr != nil {
		return nil, cleanup(firstErr)
	}

	n := startNode(cl, pool, shards, !o.InMemory, o, colPool, colWake)
	return n, nil
}

// checkWALEnd reports a state of the shard id that holds an entry after the
// last committed entry of its WAL, as data that the disk did not keep: the
// State Machine applies only committed entries, so the WAL lost the entries
// that the state holds, and can never give them again. The replay of the
// Columnar Store up to the LSN of the state would never end, and the Run of
// the WAL refuses a Machine past its end.
func checkWALEnd(id string, m *statemachine.Machine, l *commitlog.ShardLog) error {
	state, committed := m.StateLSN(), l.CommittedLSN()
	if state <= committed {
		return nil
	}
	return diskerr.Corrupted(fmt.Errorf("the state of shard %q holds the entries up to LSN %d, and its WAL ends at LSN %d", id, state, committed))
}

func startNode(cl *commitlog.CommitLog, pool *kv.Pool, shards []*shardUnit, durable bool, o Options, colPool *columnar.Pool, colWake chan struct{}) *Node {
	ctx, stopRun := context.WithCancel(context.Background())
	byID := make(map[string]*shardUnit, len(shards))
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
		commitLog:     cl,
		pool:          pool,
		catalogs:      catalog.NewVersions(),
		shards:        shards,
		byID:          byID,
		meta:          byID[shardmap.MetaID],
		global:        byID[shardmap.GlobalID],
		shard0History: adjudicator.NewCommitHistory(byID[shardmap.GlobalID].machine.AppliedLSN()),
		dataShards:    dataShards,
		durable:    durable,
		amount:     o.CheckpointAmount,
		stopRun:    stopRun,
		ran:        make(chan error, len(shards)),
		failed:     failed,
		stopCh:     make(chan struct{}),
		o:          o,
		dueSet:     make(chan struct{}, 1),
		timed:      make(chan struct{}),
		runCtx:     ctx,
		colPool:    colPool,
		colWake:    colWake,
		colDone:    make(chan struct{}),

		transitionWake: make(chan struct{}, 1),
	}
	for _, sh := range shards {
		sh.node = n
		sh.nextTransition.Store(noTransition)
	}
	n.router = newNodeRouter(n)
	n.consumers = newConsumerEngine(n)
	n.syncer = newCatalogSyncer(n, n.meta.catalogVersion())
	n.metricsAgg = newNodeMetricsAgg(o.Metrics)
	if o.Metrics != nil {
		o.Metrics.ObserveStorage(n.aggregateStorageStats)
		o.Metrics.ObserveCheckpoint(n.pending)
		o.Metrics.ObserveShards(n.shardMetrics)
		o.Metrics.ObserveColumnar(n.columnarMetrics)
	}
	for _, sh := range n.shards {
		go func(shard *shardUnit) {
			err := shard.log.Run(ctx, shardApplier{n: n, sh: shard})
			if ctx.Err() == nil {
				n.recordFailure(err)
			}
			n.ran <- err
		}(sh)
	}
	go n.keepTime(ctx)
	go n.runColumnarSteps(ctx)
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

func (n *Node) keepTime(ctx context.Context) {
	defer close(n.timed)
	for {
		n.dueMu.Lock()
		due := n.due
		n.dueMu.Unlock()
		if !n.wait(ctx, due) {
			return
		}
		if err := n.checkpointIfDue(); err != nil {
			_ = n.o.Stop(context.WithoutCancel(ctx), err)
			return
		}
	}
}

func (n *Node) wait(ctx context.Context, due time.Time) bool {
	var at <-chan time.Time
	if !due.IsZero() {
		t := clock.NewTimer(n.o.Clock, due.Sub(n.o.Clock.Now()))
		defer t.Stop()
		at = t.C()
	}
	select {
	case <-ctx.Done():
		return false
	case <-n.dueSet:
	case <-at:
	}
	return true
}

func (n *Node) checkpointIfDue() error {
	n.dueMu.Lock()
	due := n.due
	n.dueMu.Unlock()
	if due.IsZero() || n.o.Clock.Now().Before(due) {
		return nil
	}
	return n.checkpoint()
}

// Failed receives the error of a stop triggered by a shard Journal before Close.
func (n *Node) Failed() <-chan error { return n.failed }

// Lead waits until every shard's State Machine has applied its committed
// entries, initializes or validates ShardMap, catches up any lagging
// Data Shard catalogs, starts per-shard Adjudicators and Query Processors, and
// returns the node's entry-point Processor.
func (n *Node) Lead(ctx context.Context) (*queryprocessor.Processor, error) {
	if n.leader != nil {
		return nil, errors.New("the node leads already")
	}
	for _, sh := range n.shards {
		if err := waitShardApplied(ctx, sh); err != nil {
			return nil, err
		}
	}

	var maxLeaderTime time.Time
	for _, sh := range n.shards {
		if lt := sh.machine.Views().LeaderTime(); lt.After(maxLeaderTime) {
			maxLeaderTime = lt
		}
	}
	sharedClock := adjudicator.NewLeaderClock(n.o.Clock, maxLeaderTime)
	n.recordLeadEnds()

	// Start Data Shard Adjudicators first so CatalogSyncer can replicate
	// Meta's catalog (including initial bootstrap) to Data Shards.
	for _, sh := range n.dataShards {
		views := sh.machine.Views()
		state := stateViews{views}
		highest, err := queryprocessor.HighestObjectID(state)
		if err != nil {
			return nil, err
		}
		var adjM adjudicator.Metrics
		if sm := n.metricsAgg.forShard(sh.id); sm != nil {
			adjM = sm
		}
		var sharedHist *adjudicator.CommitHistory
		if sh.id != shardmap.GlobalID {
			sharedHist = n.shard0History
		}
		sh.adj = adjudicator.Start(adjudicator.Config{
			Journal:        sh.log,
			Closed:         journal.ErrClosed,
			Clock:          n.o.Clock,
			LeaderClock:    sharedClock,
			LeaderTime:     views.LeaderTime(),
			Floor:          sh.log.CommittedLSN(),
			CatalogVersion: sh.catalogVersion(),
			ObjectIDs:      highest,
			Metrics:        adjM,
			ReadChunk:      queryprocessor.ReadChunk(state),
			ReadRange:      readRange(views),
			Consumers:      n.consumerSource(sh),
			ConsumersReady: n.consumersReady(sh),
			SharedHistory:  sharedHist,
		})
	}

	metaViews := n.meta.machine.Views()
	metaState := stateViews{metaViews}
	metaHighest, err := queryprocessor.HighestObjectID(metaState)
	if err != nil {
		return nil, err
	}
	var metaAdjM adjudicator.Metrics
	var metaQPM queryprocessor.Metrics
	if sm := n.metricsAgg.forShard(n.meta.id); sm != nil {
		metaAdjM, metaQPM = sm, sm
	}
	rawMetaAdj := adjudicator.Start(adjudicator.Config{
		Journal:        n.meta.log,
		Closed:         journal.ErrClosed,
		Clock:          n.o.Clock,
		LeaderClock:    sharedClock,
		LeaderTime:     metaViews.LeaderTime(),
		Floor:          n.meta.log.CommittedLSN(),
		CatalogVersion: n.meta.catalogVersion(),
		ObjectIDs:      metaHighest,
		Metrics:        metaAdjM,
		ReadChunk:      queryprocessor.ReadChunk(metaState),
		ReadRange:      readRange(metaViews),
	})
	n.meta.adj = rawMetaAdj
	n.metaAdj = &metaAdjudicator{
		adj:     rawMetaAdj,
		syncer:  n.syncer,
		meta:    n.meta,
		ddlGate: make(chan struct{}, 1),
	}

	metaProc, err := queryprocessor.Start(ctx, queryprocessor.Config{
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
		proc, err := queryprocessor.Start(ctx, queryprocessor.Config{
			Storage:       expiringViews{stateViews: stateViews{sh.machine.Views()}, n: n, sh: sh},
			Journal:       sh.log,
			Adjudicator:   shardAdjudicator{Adjudicator: sh.adj, n: n, sh: sh},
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
		n.o.Metrics.ObserveStreams(n.streamMetrics)
		n.o.Metrics.ObserveConsumers(n.consumerMetrics)
	}
	n.leader = metaProc
	n.removeExpiredRecords(metaProc)
	n.expireColumnarParts()
	n.startTransitions()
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
	ans, err := n.meta.adj.Commit(ctx, commitrequest.Request{
		Snapshot:  lsn,
		Reads:     []commitrequest.Range{commitrequest.Point(key)},
		Writes:    []commitrequest.Range{commitrequest.Point(key)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: data}},
		Catalog:   catVer,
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
	defer n.meta.adj.Release(ans.LSN)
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
	for tid, sid := range sm.Pins {
		if n.byID[sid] == nil {
			return fmt.Errorf("shard map pin for tenant %q references missing shard %q", tid, sid)
		}
	}
	return nil
}

func (n *Node) removeExpiredRecords(lead *queryprocessor.Processor) {
	ctx, stop := context.WithCancel(context.Background())
	n.stopRemoval, n.removed = stop, make(chan struct{})
	go func() {
		defer close(n.removed)
		if err := lead.RemoveExpiredRecords(ctx); err != nil {
			_ = n.o.Stop(context.WithoutCancel(ctx), err)
		}
	}()
}

type stateViews struct{ *statemachine.Views }

func (s stateViews) View() (queryprocessor.View, error) {
	v, err := s.Views.View()
	if err != nil {
		return nil, err
	}
	return v, nil
}

// Close stops expired record removal, the TTL expiry of the Columnar Store,
// and the transitions of the Streams, drains all shard processors, optionally
// syncs pending catalog changes and checkpoints all dirty shards, stops shard
// Run loops, and closes ShardLogs, CommitLog, State Machines, and kv.Pool.
func (n *Node) Close(ctx context.Context, checkpoint bool) error {
	var err error
	if n.leader != nil {
		n.stopRemoval()
		<-n.removed
		n.stopExpiry()
		<-n.expiryDone
		n.stopTransitions()
		<-n.transitioned
		n.consumers.stop()
		if derr := n.leader.Drain(ctx); derr != nil {
			err = fmt.Errorf("wait for the transactions and the queries of the leader: %w", derr)
		}
		syncStopped := false
		if n.meta.adj != nil {
			select {
			case <-n.meta.adj.Stopped():
				syncStopped = true
			default:
			}
		}
		if err == nil && checkpoint && n.durable && !syncStopped && (!testport.Enabled || !testport.Defect(defectIgnoreMinCatalogVer)) {
			if metaVer, merr := n.router.MetaCatalogVersion(ctx); merr == nil {
				if serr := n.syncer.SyncAllTo(ctx, metaVer); serr != nil {
					err = errors.Join(err, serr)
				}
			} else {
				err = errors.Join(err, merr)
			}
		}
	}
	n.stopRun()
	for range n.shards {
		rerr := <-n.ran
		if !errors.Is(rerr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("pass the committed entries to the state machine: %w", rerr))
		}
	}
	<-n.timed
	<-n.colDone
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
	if n.commitLog != nil {
		if cerr := n.commitLog.Close(); cerr != nil {
			if halt.Fatal(cerr) {
				cerr = n.o.Stop(context.WithoutCancel(ctx), cerr)
			}
			err = errors.Join(err, fmt.Errorf("close the CommitLog: %w", cerr))
		}
	}
	for _, sh := range n.shards {
		if cerr := sh.machine.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close shard %q state machine: %w", sh.id, cerr))
		}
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
	var droppedConsumers []uint64
	switch sh.id {
	case shardmap.MetaID:
		e, err := logentry.DecodeEntry(lsn, data)
		if err == nil && slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
			var rerr error
			droppedConsumers, rerr = n.syncer.recordDelta(lsn, e.Mutations)
			if rerr != nil {
				return fmt.Errorf("record the catalog changes of the entry at LSN %d on shard %q: %w", lsn, sh.id, rerr)
			}
		}
	case shardmap.GlobalID:
		if e, err := logentry.DecodeEntry(lsn, data); err == nil {
			if writes := shard0Writes(e.Mutations); len(writes) > 0 {
				n.shard0History.Add(lsn, writes)
			}
		}
	}
	pendingBefore := n.pending()
	sh.applyMu.Lock()
	err := sh.machine.Apply(lsn, data)
	sh.applyMu.Unlock()
	if err != nil {
		return err
	}
	for _, id := range droppedConsumers {
		n.consumers.drop(id)
	}
	if fn := n.afterApply.Load(); fn != nil {
		(*fn)(lsn)
	}
	n.setDue()
	if pendingBefore < n.amount || n.pending() < n.amount {
		return nil
	}
	return n.checkpoint()
}

// shard0Writes extracts non-catalog KV write ranges from a Shard 0 entry for
// recording into Node.shard0History before Views() publishes the LSN.
func shard0Writes(mutations []logentry.Mutation) []commitrequest.Range {
	var writes []commitrequest.Range
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if logentry.ChangesCatalog(m) {
				continue
			}
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			if logentry.ChangesCatalog(m) {
				continue
			}
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			if logentry.ChangesCatalog(m) {
				continue
			}
			writes = append(writes, commitrequest.Range{Lower: bytes.Clone(m.Lower), Upper: bytes.Clone(m.Upper)})
		}
	}
	return writes
}

func (n *Node) setDue() {
	n.dueMu.Lock()
	defer n.dueMu.Unlock()
	if !n.due.IsZero() {
		return
	}
	n.due = n.o.Clock.Now().Add(checkpointTime)
	select {
	case n.dueSet <- struct{}{}:
	default:
	}
}

func (n *Node) checkpoint() error {
	n.checkpointMu.Lock()
	defer n.checkpointMu.Unlock()
	return n.checkpointBody(nil)
}

func (n *Node) checkpointBody(alreadyLocked *shardUnit) error {
	n.dueMu.Lock()
	n.due = time.Time{}
	n.dueMu.Unlock()

	flushed := make([]logentry.LSN, len(n.shards))
	errs := make([]error, len(n.shards))
	var wg sync.WaitGroup
	for i, sh := range n.shards {
		if sh != alreadyLocked {
			sh.applyMu.Lock()
		}
		lsn := sh.machine.AppliedLSN()
		if lsn <= sh.saved {
			if sh != alreadyLocked {
				sh.applyMu.Unlock()
			}
			continue
		}
		wg.Add(1)
		go func(idx int, shard *shardUnit, target logentry.LSN) {
			defer wg.Done()
			defer func() {
				if shard != alreadyLocked {
					shard.applyMu.Unlock()
				}
			}()
			if err := shard.machine.Checkpoint(); err != nil {
				errs[idx] = fmt.Errorf("make a checkpoint on shard %q at LSN %d: %w", shard.id, target, err)
				return
			}
			cp, err := shard.machine.CheckpointLSN()
			if err != nil {
				errs[idx] = fmt.Errorf("read the checkpoint on shard %q at LSN %d: %w", shard.id, target, err)
				return
			}
			flushed[idx] = cp
		}(i, sh, lsn)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	pendingCommit := false
	for i, sh := range n.shards {
		if sh != alreadyLocked {
			sh.applyMu.Lock()
		}
		if flushed[i] > sh.saved {
			if err := sh.log.Checkpointed(flushed[i]); err != nil {
				if sh != alreadyLocked {
					sh.applyMu.Unlock()
				}
				return fmt.Errorf("pass the checkpoint on shard %q at LSN %d to the journal: %w", sh.id, flushed[i], err)
			}
			sh.saved = flushed[i]
		}
		if sh.log.CommittedLSN() > sh.saved {
			pendingCommit = true
		}
		if sh != alreadyLocked {
			sh.applyMu.Unlock()
		}
	}
	if pendingCommit {
		n.setDue()
	}
	if n.onCheckpoint != nil {
		n.onCheckpoint()
	}
	return nil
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

func (u *untilApplied) Apply(lsn logentry.LSN, data []byte) error {
	err := u.applier.Apply(lsn, data)
	if u.AppliedLSN() >= u.target {
		u.done()
	}
	return err
}

func (n *Node) pending() int64 { return n.commitLog.PendingBytes() }

// Machine returns Shard 0's State Machine for tests and diagnostics.
func (n *Node) Machine() *statemachine.Machine { return n.global.machine }

// ShardMachine returns the State Machine of shardID, or nil if unknown.
func (n *Node) ShardMachine(shardID string) *statemachine.Machine {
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
func (n *Node) ShardJournal(shardID string) journal.Log {
	if sh := n.byID[shardID]; sh != nil {
		return sh.log
	}
	return nil
}

func makeShardDirs(fsys vfs.FS, dir string, ids []string) error {
	shardsRoot := filepath.Join(dir, ShardsDir)
	created := false
	for _, id := range ids {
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
	s := sysview.Server{InMemory: n.o.InMemory, MemoryLimit: n.o.MemoryLimit, ConsumerWorkers: n.consumerWorkers}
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
