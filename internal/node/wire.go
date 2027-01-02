package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/catobserver"
	"github.com/osmiadb/osmia/internal/node/internal/catsync"
	"github.com/osmiadb/osmia/internal/node/internal/checkpointer"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/dbid"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/eventupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/jwks"
	"github.com/osmiadb/osmia/internal/node/internal/nodemetrics"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/termclock"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func shardFreeSpace(o Options, shardID ids.ShardID) func() (opt.Val[uint64], error) {
	if o.InMemory {
		return func() (opt.Val[uint64], error) { return opt.None[uint64](), nil }
	}
	fsys, dir := o.FS, ShardDir(o.Dir, shardID)
	return func() (opt.Val[uint64], error) {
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

func streamTimelineFor(o Options, up *uptime.Tracker, gate *stream.RewriteGate, shardID ids.ShardID, onStamp, onReclaim *streamupkeep.EraseNotifier) stream.LiveTimeline {
	var init map[logentry.StreamID]map[ids.StreamPos]time.Duration
	for _, e := range up.Segs() {
		if e.Key.Shard != shardID {
			continue
		}
		if init == nil {
			init = map[logentry.StreamID]map[ids.StreamPos]time.Duration{}
		}
		if init[e.Key.Stream] == nil {
			init[e.Key.Stream] = map[ids.StreamPos]time.Duration{}
		}
		init[e.Key.Stream][e.Key.Pos] = e.DeletedAt
	}
	return stream.LiveTimeline{
		Now:            up.Now,
		InitialDeleted: init,
		Gate:           gate,
		FreeSpace:      shardFreeSpace(o, shardID),
		OnSegmentDeleted: func(sid logentry.StreamID, first ids.StreamPos, deletedAt opt.Val[time.Duration]) {
			if del, ok := deletedAt.Get(); ok {
				up.SetSeg(shardID, sid, first, del)
				onStamp.Notify()
				return
			}
			up.DeleteSeg(shardID, sid, first)
		},
		OnReclaim: onReclaim.Notify,
	}
}

// startNode starts the node on the opened parts. It registers the tasks of
// the node that need no leader, and starts the runs of the Journals.
func startNode(cl clusterLog, walGate *gate.Gate, pool *kv.Pool, memory *memlimit.Budget, colCache *columnar.ChunkCache, shards []*shardUnit, ref *refkv.Store, up *uptime.Tracker, tu *tokenuse.Tracker, onEraseStamp, onReclaim *streamupkeep.EraseNotifier, durable bool, initialWALShards []ids.ShardID, termClk *termclock.Clock, initMap opt.Val[shardmap.Map], records *backup.RecordStore, o Options) (*Node, error) {
	needsStartupCP := false
	if durable {
		var err error
		needsStartupCP, err = startupNeedsCheckpoint(walGate, shards)
		if err != nil {
			return nil, err
		}
	}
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
	seatPool := seats.NewPool(o.Clock, max(1, runtime.GOMAXPROCS(0)/2))
	n := &Node{
		cluster:          cl,
		pool:             pool,
		memory:           memory,
		colCache:         colCache,
		catalogs:         catalog.NewVersions(),
		inFlight:         queryprocessor.NewInFlightRegistry(),
		seats:            seatPool,
		shards:           shards,
		byID:             byID,
		meta:             byID[shardmap.MetaID],
		global:           byID[shardmap.GlobalID],
		ref:              ref,
		uptime:           up,
		catObservers:     catobserver.New(),
		tokenUsage:       tu,
		dataShards:       dataShards,
		durable:          durable,
		failed:           failed,
		stopCh:           make(chan struct{}),
		termClock:        termClk,
		dbID:             dbid.New(),
		records:          records,
		initialWALShards: initialWALShards,
		o:                o,
	}
	poolOpts := []commithistory.PoolOption{commithistory.WithPoolBudget(memory)}
	if capBytes := testport.HistoryPoolCap(0); capBytes > 0 {
		poolOpts = append(poolOpts, commithistory.WithPoolLimit(capBytes), commithistory.WithPoolSegmentFloor(1))
	}
	n.histPool = commithistory.NewPool(o.Clock, n.stopOnFailure, poolOpts...)
	for _, sh := range n.shards {
		n.histPool.Add(sh.history)
	}
	n.histPool.Add(n.ref.History())
	n.jwks = jwks.New(jwks.Config{
		Executor:      o.Executor,
		Clock:         o.Clock,
		Logger:        o.Logger,
		StopOnFailure: n.stopOnFailure,
	})
	// Create every journalRun (with passed initialized from AppliedLSN) before
	// columnar.Start and TriggerAfterReplay so checkpointer.WaitApplied never
	// observes a nil run; start the stage goroutines after TriggerAfterReplay.
	for _, sh := range n.shards {
		sh.run = newJournalRun(n, sh, walGate)
	}
	// Register before any journal apply, replay, or Lead so every catalog
	// version > 0 reaches the JWKS manager.
	n.catObservers.Register(n.jwks)
	n.router = newNodeRouter(n, initMap)
	n.watches = initWatchRegistry(n)
	allMachines := make([]*statemachine.Machine, len(n.shards))
	dataMachines := make([]*statemachine.Machine, len(n.dataShards))
	allKV := make([]*kv.EngineStore, len(n.shards))
	for i, sh := range n.shards {
		allMachines[i] = sh.machine
		allKV[i], _ = sh.machine.Layers()
	}
	for i, sh := range n.dataShards {
		dataMachines[i] = sh.machine
	}
	n.diskMon = diskmon.New(diskmon.Config{
		FS:            o.FS,
		Dir:           o.Dir,
		InMemory:      o.InMemory,
		Clock:         o.Clock,
		Logger:        o.Logger,
		StopOnFailure: n.stopOnFailure,
		KVStores:      allKV,
		RefStepMax:    n.ref.StepBytesMax,
		DataShards:    dataMachines,
	})
	n.stats = newStatsCoordinator(n)
	n.diskMon.OnTransition(n.stats.OnDiskTransition)
	n.consumers = delivery.New(delivery.Config{
		Shards:        newDeliveryAccess(n),
		Executor:      o.Executor,
		StopOnFailure: n.stopOnFailure,
		DiskFull:      n.diskMon.IsDiskFull,
		OnDelivered: func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery) {
			recordDeliveries(n, shardID, origin, commitTime, deliveries)
		},
		OnClientWrite: n.markLocalChange,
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
			if adj := n.global.currentAdj(); adj != nil {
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
	eventShards := make([]eventupkeep.Shard, len(n.dataShards))
	consumerShards := make([]consumerupkeep.Shard, len(n.dataShards))
	metricDataShards := make([]nodemetrics.Shard, len(n.dataShards))
	cpShards := make([]checkpointer.Shard, len(n.shards))
	metricAllShards := make([]nodemetrics.Shard, len(n.shards))
	for i, sh := range n.shards {
		cpShards[i] = checkpointer.Shard{
			ID:           sh.id,
			IsGlobal:     sh == n.global,
			Machine:      sh.machine,
			CommittedLSN: sh.log.CommittedLSN,
			WaitApplied:  sh.run.waitPassed,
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
			ID:             sh.id,
			IsGlobal:       sh == n.global,
			CatalogVersion: sh.catalogVersion,
			CommittedLSN:   sh.log.CommittedLSN,
			Leading:        func() (shardcommit.Leader, error) { return sh.leading() },
			Alone: func(ctx context.Context) (queryprocessor.Alone, error) {
				return termAdjudicator{n: n, sh: sh}.Alone(ctx)
			},
			View:               sh.machine.Views().View,
			WaitCatalogApplied: func(ctx context.Context) error { return n.waitShardCatalogApplied(ctx, sh) },
			WaitAppliedLSN:     func(ctx context.Context, target logentry.LSN) error { return n.waitShardAppliedLSN(ctx, sh, target) },
			StoppedFor: func(term logentry.Term) <-chan struct{} {
				return termAdjudicator{n: n, sh: sh}.StoppedFor(term)
			},
			AddPendingAudit: sh.pendingAudits.Add,
			EmitDropKillEvents: func(killed []queryprocessor.KilledJob) {
				queryprocessor.EmitDropKillEvents(sh.proc, killed)
			},
			NoteDropKillsLeft: func(killed []queryprocessor.KilledJob) {
				queryprocessor.NoteDropKillsLeft(sh.proc, killed)
			},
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
			HasLeader:   func() bool { return sh.currentAdj() != nil },
			WaitApplied: func(ctx context.Context) error { return n.waitShardApplied(ctx, sh) },
		}
		eventShards[i] = eventupkeep.Shard{
			ID:           sh.id,
			Machine:      sh.machine,
			CommittedLSN: sh.log.CommittedLSN,
			Leading:      func() (shardcommit.Leader, error) { return sh.leading() },
			HasLeader:    func() bool { return sh.currentAdj() != nil },
			WaitApplied:  func(ctx context.Context) error { return n.waitShardApplied(ctx, sh) },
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
		colShards[i] = colbuild.Shard{
			ID:      sh.id,
			Machine: sh.machine,
			LockApply: func() func() {
				sh.applyMu.Lock()
				return sh.applyMu.Unlock
			},
		}
	}
	n.consumerUpkeep = consumerupkeep.New(consumerupkeep.Config{
		DataShards: consumerShards,
		CatchUpCatalog: func(ctx context.Context, shardID ids.ShardID) error {
			return n.router.CatchUpCatalog(ctx, 0, shardID)
		},
		ConsumersReady: n.consumers.Ready,
		DiskFull:       n.diskMon.IsDiskFull,
		OnScheduleFired: func(shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, count uint64) {
			recordScheduleFire(n, shardID, origin, commitTime, count)
		},
	})
	n.streamUpkeep = streamupkeep.New(streamupkeep.Config{
		Clock:         o.Clock,
		DeletableUpTo: n.uptime.DeletableUpTo,
		WaitFor:       n.uptime.WaitFor,
		Executor:      o.Executor,
		DataShards:    streamShards,
		StopOnFailure: n.stopOnFailure,
		DiskFull:      n.diskMon.IsDiskFull,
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
		SyncControlState: func(ctx context.Context, shardID ids.ShardID) error {
			target := n.syncer.ControlStateVersion()
			sh := n.byID[shardID]
			if sh == nil || sh.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, shardID)
		},
		SyncDrops: func(ctx context.Context, shardID ids.ShardID) error {
			target := n.syncer.DropVersion()
			sh := n.byID[shardID]
			if sh == nil || sh.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, shardID)
		},
		Checkpoint:   func() error { return n.checkpointer.Checkpoint() },
		RunConsumers: n.consumerUpkeep.RunConsumers,
		RunSchedules: n.consumerUpkeep.RunSchedules,
	})
	n.eventUpkeep = eventupkeep.New(eventupkeep.Config{
		Clock:         o.Clock,
		DeletableUpTo: n.uptime.DeletableUpTo,
		WaitFor:       n.uptime.WaitFor,
		Executor:      o.Executor,
		DataShards:    eventShards,
		StopOnFailure: n.stopOnFailure,
		SyncEvents: func(ctx context.Context, shardID ids.ShardID) error {
			target := n.syncer.EventVersion()
			sh := n.byID[shardID]
			if sh == nil || sh.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, shardID)
		},
		SyncControlState: func(ctx context.Context, shardID ids.ShardID) error {
			target := n.syncer.ControlStateVersion()
			sh := n.byID[shardID]
			if sh == nil || sh.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, shardID)
		},
		SyncDrops: func(ctx context.Context, shardID ids.ShardID) error {
			target := n.syncer.DropVersion()
			sh := n.byID[shardID]
			if sh == nil || sh.catalogVersion() >= target {
				return nil
			}
			return n.syncer.SyncShardsTo(ctx, target, shardID)
		},
	})
	onEraseStamp.Bind(n.streamUpkeep.ScheduleErase)
	onReclaim.Bind(n.diskMon.Wake)
	n.syncer = catsync.New(catsync.Config{
		BaseVersion: n.meta.catalogVersion(),
		Meta:        metaSyncShard(n),
		DataShards:  catShards,
		WakeTransitions: func() {
			n.streamUpkeep.WakeTransitions()
			n.eventUpkeep.WakeTransitions()
		},
		WakeRetirement: func() {
			n.streamUpkeep.WakeRetirement()
			n.eventUpkeep.WakeRetirement()
		},
		WakeOutboxRetry: n.outbox.WakeRetry,
		ConsumersReady:  n.consumers.Ready,
		OnDroppedTables: func(v *statemachine.View, shardID ids.ShardID, dropped []ids.ObjectID) (catsync.DropJobKillPlan, error) {
			plan, err := queryprocessor.PlanDropTableKills(v, shardID == shardmap.GlobalID, dropped)
			if err != nil {
				return catsync.DropJobKillPlan{}, err
			}
			var committed func(context.Context)
			if len(plan.Killed) > 0 {
				sh := n.byID[shardID]
				killed := plan.Killed
				droppedCopy := slices.Clone(dropped)
				committed = func(ctx context.Context) {
					if sh == nil || sh.proc == nil {
						return
					}
					if rerr := queryprocessor.NotifyDropKills(ctx, sh.proc, killed, droppedCopy); rerr != nil && n.o.Logger != nil {
						// Any missed partner 0x29 release is recovered when Meta reconciles before JOB_IN_PROGRESS.
						n.o.Logger.Debug(ctx, "partner table job lease release failed after drop sync",
							slog.Any("shard_id", shardMsg(shardID)),
							slog.Any("error", halt.DetailMsg(rerr)))
					}
				}
			}
			return catsync.DropJobKillPlan{
				Reads:       plan.Reads,
				Writes:      plan.Writes,
				Mutations:   plan.Mutations,
				CommitFills: plan.CommitFills,
				Killed:      plan.Killed,
				Committed:   committed,
			}, nil
		},
	})
	n.checkpointer = checkpointer.New(checkpointer.Config{
		Executor: o.Executor,
		Amount:   o.CheckpointAmount,
		Interval: checkpointTime,
		PendingBytes: func() int64 {
			if walGate == nil {
				return 0
			}
			return walGate.WALBytes()
		},
		Cut: func() error {
			if n.cluster == nil {
				return nil
			}
			return n.cluster.Cut()
		},
		SaveUptime: n.uptime.Save,
		FlushRef:   n.ref.Flush,
		WakeDisk:   n.diskMon.Wake,
		Shards:     cpShards,
		// A checkpoint fails in the same way for the task as for an apply:
		// the run of the Journal records the error of the stop too.
		StopOnFailure: func(err error) { n.recordFailure(n.o.Stop(context.Background(), err)) },
	})
	if walGate != nil {
		walGate.SetOnPress(n.checkpointer.RequestAmount)
	}
	n.columnar = colbuild.New(colbuild.Config{
		Clock:         o.Clock,
		Executor:      o.Executor,
		Pool:          pool,
		Cache:         colCache,
		Uptime:        n.uptime,
		AllMachines:   allMachines,
		DataShards:    colShards,
		DiskFull:      n.diskMon.IsDiskFull,
		FreeBytes:     n.diskMon.FreeBytes,
		WakeDisk:      n.diskMon.Wake,
		Checkpoint:    n.checkpointer.Checkpoint,
		SetDue:        n.checkpointer.SetDue,
		StopOnFailure: n.stopOnFailure,
	})
	n.diskMon.OnRecover(n.streamUpkeep.WakeTransitions)
	n.diskMon.OnRecover(n.eventUpkeep.WakeTransitions)
	n.diskMon.OnRecover(n.consumers.WakeAll)
	n.diskMon.OnRecover(n.columnar.Wake)
	n.jobs = newJobRunnerShell(n)
	n.tableTTL = newTableTTLShell(n)
	n.diskMon.OnRecover(n.outbox.WakeAllDiskRecovered)
	n.diskMon.OnRecover(n.jobs.WakeAll)
	n.diskMon.OnRecover(n.tableTTL.WakeAll)
	n.metricsAgg = nodemetrics.NewAggregator(o.Metrics)
	n.metricsCol = nodemetrics.NewCollector(nodemetrics.Config{
		Clock:           o.Clock,
		Pool:            pool,
		RefStats:        n.ref.TableStats,
		Meta:            metricAllShards[slices.IndexFunc(n.shards, func(sh *shardUnit) bool { return sh == n.meta })],
		Global:          metricAllShards[slices.IndexFunc(n.shards, func(sh *shardUnit) bool { return sh == n.global })],
		AllShards:       metricAllShards,
		DataShards:      metricDataShards,
		Agg:             n.metricsAgg,
		RouterEpoch:     func() ids.ShardMapEpoch { return n.router.currentMap().Epoch },
		LagVersions:     n.syncer.LagVersions,
		ConsumerWorkers: n.consumers.Workers,
		ScheduleOverdue: consumerupkeep.ScheduleOverdue,
		Backup:          func() metrics.Backup { return backupMetricsOf(n) },
	})
	if o.HoldForTakeover {
		return n, nil
	}
	shipper, err := initBackupShipper(n, o)
	if err != nil {
		return nil, errors.Join(err, n.histPool.Close())
	}
	n.shipper = shipper
	if err := n.diskMon.Refresh(); err != nil {
		return nil, errors.Join(err, n.histPool.Close(), closeShipperIfAny(n.shipper))
	}
	if o.Metrics != nil {
		o.Metrics.ObserveStorage(n.metricsCol.Storage)
		o.Metrics.ObserveCheckpoint(n.checkpointer.Pending)
		o.Metrics.ObserveShards(n.metricsCol.Shards)
		o.Metrics.ObserveColumnar(n.columnar.Metrics)
		o.Metrics.ObserveBackup(n.metricsCol.Backup)
		metrics.ObserveWatches(o.Metrics, n.watches.MetricsSnapshot)
		metrics.ObserveMemory(o.Metrics, memory)
		metrics.ObserveStatementStats(o.Metrics, n.stats.Metrics)
		metrics.ObserveTenantStats(o.Metrics, n.stats.TenantMetrics)
		metrics.ObserveJobs(o.Metrics, func() ([]metrics.JobShardStats, error) { return jobMetrics(n) })
		metrics.ObserveTableTTL(o.Metrics, func() ([]metrics.TableTTLStats, error) { return tableTTLMetrics(n) })
		seatPool.SetWaitObserver(func(d time.Duration) {
			metrics.RecordHeavyStatementWait(o.Metrics, d)
		})
		metrics.ObserveHeavyStatements(o.Metrics, func() metrics.HeavyStatements {
			sn := seatPool.Snapshot()
			return metrics.HeavyStatements{
				Seats:   sn.Seats,
				Running: sn.Running,
				Waiting: sn.Waiting,
			}
		})
		registerFree := !o.InMemory && n.diskMon.FreeBytes().IsSome()
		if err := o.Metrics.ObserveDisk(registerFree, func() metrics.Disk {
			sn := n.diskMon.Snapshot()
			var free opt.Val[uint64]
			if b, ok := sn.FreeBytes.Get(); ok {
				free = opt.Some(uint64(b))
			}
			return metrics.Disk{
				FreeBytes:      free,
				WriteStopBytes: uint64(sn.StopBytes),
				SpaceLow:       sn.SpaceLow,
			}
		}); err != nil {
			return nil, errors.Join(fmt.Errorf("register disk metrics: %w", err), n.histPool.Close(), closeShipperIfAny(n.shipper))
		}
	}
	n.columnar.Start()
	n.diskMon.Start(o.Executor)
	n.histPool.Start(o.Executor)
	pendingCol := false
	for _, sh := range n.dataShards {
		sh.applyMu.Lock()
		if n.columnar.StampPending(sh.id, sh.machine.ColumnarParts()) {
			pendingCol = true
		}
		sh.applyMu.Unlock()
	}
	if pendingCol {
		n.columnar.Wake()
	}
	n.uptime.Start(o.Executor, n.stopOnFailure)
	n.tokenUsage.Start(o.Executor, n.stopOnFailure)
	if needsStartupCP {
		n.checkpointer.TriggerAfterReplay()
	}
	n.checkpointer.Start()
	for _, sh := range n.shards {
		sh.run.start(n.checkpointer)
	}
	return n, nil
}

func startupNeedsCheckpoint(walGate *gate.Gate, shards []*shardUnit) (bool, error) {
	if walGate != nil && walGate.WALBytes() > 0 {
		return true, nil
	}
	for _, sh := range shards {
		cp, err := sh.machine.CheckpointLSN()
		if err != nil {
			return false, fmt.Errorf("read the checkpoint LSN of shard %q: %w", sh.id, err)
		}
		if cp > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (n *Node) server() sysview.Server {
	nodeID := cmp.Or(n.o.NodeID, "local")
	s := sysview.Server{
		InMemory:              n.o.InMemory,
		MemoryLimit:           n.o.MemoryLimit,
		DiskWriteStopBytes:    func() uint64 { return uint64(n.diskMon.StopBytes()) },
		DiskSpaceLow:          n.diskMon.DiskSpaceLow,
		ConsumerWorkers:       n.consumers.Workers,
		OutboxLastError:       n.outbox.LastError,
		TokenLastUsed:         n.tokenUsage.LastUsed,
		StatementStatsStreams: n.stats.OpenStreams,
		TenantStatsStreams:    func() ([]sysview.TenantStatsStream, error) { return openTenantStatsStreams(n) },
		Watches:               activeWatches(n.watches, nodeID),
		TokenIssuerStats: func() []sysview.TokenIssuerStat {
			stats := n.jwks.Stats(nodeID)
			out := make([]sysview.TokenIssuerStat, len(stats))
			for i, st := range stats {
				out[i] = sysview.TokenIssuerStat{
					Name:             st.Name.String(),
					NodeID:           st.NodeID,
					JwksFetchFailing: st.JwksFetchFailing,
					JwksFetchedAt:    st.JwksFetchedAt,
				}
			}
			return out
		},
	}
	if n.shipper != nil {
		s.BackupStats = func() sysview.BackupStats { return backupSysviewStatsOf(n.shipper) }
	}
	s.DatabaseHistory = n.DatabaseHistory
	if !n.o.InMemory {
		s.DiskFree = func() (opt.Val[uint64], error) {
			if b, ok := n.diskMon.FreeBytes().Get(); ok {
				return opt.Some(uint64(b)), nil
			}
			return opt.None[uint64](), nil
		}
	}
	return s
}

func closePlanCaches(shards []*shardUnit) {
	for _, sh := range shards {
		queryprocessor.ClosePlanCache(sh.proc)
	}
}
