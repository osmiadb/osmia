package node

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// nodeMetricsAgg aggregates per-shard Adjudicator, QueryProcessor, Storage,
// Snapshot, and Shard metrics into the single node-wide *metrics.Registry.
type nodeMetricsAgg struct {
	reg *metrics.Registry

	mu             sync.Mutex
	historyBytes   map[ids.ShardID]int64
	inProgress     map[ids.ShardID]map[string]int
	idemRecords    map[ids.ShardID]int64
	idemRecordByte map[ids.ShardID]int64
	// consumerCounts holds the counters of each Consumer, by its ID, since
	// the node began to lead.
	consumerCounts map[ids.ObjectID]adjudicator.ConsumerCounts
	// emitted holds the number of the events emitted into each Stream or
	// Queue, by its ID, since the node began to lead.
	emitted map[ids.ObjectID]uint64
	// skipped holds the scheduled times that the firing of each Schedule
	// skipped, by its ID, since the node began to lead.
	skipped map[ids.ObjectID]adjudicator.ScheduleSkips
	// outbox holds the counters of the events of EMIT ASYNC INTO that the
	// entries of each shard removed from its outbox, by the ID of the
	// shard, since the node began to lead it.
	outbox map[ids.ShardID]outboxCounts
}

// outboxCounts are the counters of the events of EMIT ASYNC INTO of the
// outbox of one shard: the events that their receivers stored, and the
// events discarded without delivery, by the cause of the discard.
type outboxCounts struct {
	delivered uint64
	discarded map[string]uint64
}

func newNodeMetricsAgg(reg *metrics.Registry) *nodeMetricsAgg {
	return &nodeMetricsAgg{
		reg:            reg,
		historyBytes:   make(map[ids.ShardID]int64),
		inProgress:     make(map[ids.ShardID]map[string]int),
		idemRecords:    make(map[ids.ShardID]int64),
		idemRecordByte: make(map[ids.ShardID]int64),
		consumerCounts: make(map[ids.ObjectID]adjudicator.ConsumerCounts),
		emitted:        make(map[ids.ObjectID]uint64),
		skipped:        make(map[ids.ObjectID]adjudicator.ScheduleSkips),
		outbox:         make(map[ids.ShardID]outboxCounts),
	}
}

func (a *nodeMetricsAgg) forShard(shardID ids.ShardID) *shardMetrics {
	if a == nil || a.reg == nil {
		return nil
	}
	return &shardMetrics{agg: a, shardID: shardID}
}

type shardMetrics struct {
	agg     *nodeMetricsAgg
	shardID ids.ShardID
}

func (m *shardMetrics) TxCommitted(kind string)      { m.agg.reg.TxCommitted(kind) }
func (m *shardMetrics) TxConflicted(kind string)     { m.agg.reg.TxConflicted(kind) }
func (m *shardMetrics) TxCommitTook(d time.Duration) { m.agg.reg.TxCommitTook(d) }
func (m *shardMetrics) TxHistoryLimitConflicted(kind string) {
	m.agg.reg.TxHistoryLimitConflicted(kind)
}

func (m *shardMetrics) TxHistorySize(bytes int64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	a.historyBytes[m.shardID] = bytes
	var maxBytes int64
	for _, b := range a.historyBytes {
		maxBytes = max(maxBytes, b)
	}
	a.reg.TxHistorySize(maxBytes)
}

func (m *shardMetrics) InProgress(kind string, n int) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	byKind := a.inProgress[m.shardID]
	if byKind == nil {
		byKind = make(map[string]int)
		a.inProgress[m.shardID] = byKind
	}
	byKind[kind] = n
	sum := 0
	for _, shardKinds := range a.inProgress {
		sum += shardKinds[kind]
	}
	a.reg.InProgress(kind, sum)
}

func (m *shardMetrics) IdempotencyRecords(n, bytes int64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	a.idemRecords[m.shardID] = n
	a.idemRecordByte[m.shardID] = bytes
	var sumN, sumBytes int64
	for _, v := range a.idemRecords {
		sumN += v
	}
	for _, v := range a.idemRecordByte {
		sumBytes += v
	}
	a.reg.IdempotencyRecords(sumN, sumBytes)
}

// aggregateStorageStats reads EngineStore.Stats across all shards and Pool.Stats
// once, aggregating per-store and node-wide gauges and counters.
func (n *Node) aggregateStorageStats() (metrics.Storage, error) {
	var agg metrics.Storage
	stepSums := make([]uint64, len(kv.StepKindNames))
	for _, sh := range n.shards {
		tables, _ := sh.machine.Layers()
		st, err := tables.Stats()
		if err != nil {
			return metrics.Storage{}, err
		}
		agg.WriteBufferBytes += st.WriteBufferBytes
		agg.WriteBufferRangeDeletions = max(agg.WriteBufferRangeDeletions, st.WriteBufferRangeDeletions)
		agg.WriteStall += st.WriteStall
		agg.Level0Runs = max(agg.Level0Runs, st.Level0Runs)
		agg.MergePendingBytes += st.MergePendingBytes
		agg.ExtraSlices += st.ExtraSlices
		agg.ManifestBytes += st.ManifestBytes
		for i, b := range st.StepBytes {
			stepSums[i] += b
		}
		agg.PinnedDiskBytes += st.PinnedDiskBytes
		agg.DeletedDataFiles += st.DeletedDataFiles
		agg.DeletedDataOldestAge = max(agg.DeletedDataOldestAge, st.DeletedDataOldestAge)
		agg.ValueGarbageBytes += st.ValueGarbageBytes
		agg.DataFiles += st.DataFiles
		agg.ValueFiles += st.ValueFiles
	}
	poolStats := n.pool.Stats()
	agg.CacheBytes = poolStats.CacheBytes
	agg.OpenFiles = poolStats.OpenFiles
	agg.PinnedMemoryBytes = poolStats.PinnedMemoryBytes

	steps := make([]metrics.StepBytes, len(kv.StepKindNames))
	for i, name := range kv.StepKindNames {
		steps[i] = metrics.StepBytes{Kind: name, Bytes: stepSums[i]}
	}
	agg.StepBytes = steps
	return agg, nil
}

func (n *Node) oldestSnapshotAge() time.Duration {
	var oldest time.Duration
	for _, sh := range n.shards {
		if sh.proc != nil {
			oldest = max(oldest, sh.proc.Snapshots().OldestAge())
		}
	}
	return oldest
}

func (n *Node) shardMetrics() metrics.Shards {
	epoch := n.router.currentMap().Epoch
	metaVer := n.meta.catalogVersion()
	var localVer logentry.LSN
	if len(n.dataShards) > 0 {
		localVer = n.dataShards[0].catalogVersion()
		for _, sh := range n.dataShards[1:] {
			localVer = min(localVer, sh.catalogVersion())
		}
	}
	epochs := make([]metrics.ShardEpoch, len(n.shards))
	for i, sh := range n.shards {
		epochs[i] = metrics.ShardEpoch{ShardID: string(sh.id), Epoch: uint64(epoch)}
	}
	lags := make([]metrics.ShardCatalogLag, len(n.dataShards))
	for i, sh := range n.dataShards {
		lags[i] = metrics.ShardCatalogLag{
			ShardID: string(sh.id),
			Lag:     n.syncer.LagVersions(sh.catalogVersion(), metaVer),
		}
	}
	return metrics.Shards{
		LeaderShards:        len(n.shards),
		FollowerShards:      0,
		LearnerShards:       0,
		SplitInProgress:     0,
		MetaCatalogVersion:  uint64(metaVer),
		LocalCatalogVersion: uint64(localVer),
		ShardEpochs:         epochs,
		CatalogSyncLags:     lags,
	}
}

// bufferMetrics returns the numbers of the metrics of the events that the
// Streams, the Queues, and the Schedules keep, summed over the Data Shards.
// A Queue keeps its events as a Stream of its own ID, and a Schedule its
// ticks that are not settled.
func (n *Node) bufferMetrics() ([]metrics.Buffer, error) {
	// The highest object ID before the catalog: a Stream or a Queue at or
	// below it that the catalog does not have was dropped.
	highest, err := queryprocessor.HighestObjectID(stateViews{n.meta.machine.Views()})
	if err != nil {
		return nil, err
	}
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	streams, err := listStreams(meta)
	var queues []queueDef
	if err == nil {
		queues, err = listQueues(meta)
	}
	var schedules []scheduleDef
	if err == nil {
		schedules, err = listSchedules(meta)
	}
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	out := make([]metrics.Buffer, 0, len(streams)+len(queues)+len(schedules))
	objects := make([]ids.ObjectID, 0, len(streams)+len(queues)+len(schedules))
	for _, d := range streams {
		out = append(out, metrics.Buffer{ObjectType: metrics.ObjectStream, SchemaName: d.schema, ObjectName: d.name, HasMaxSize: d.def.HasMaxSize, MaxSizeBytes: d.def.MaxSizeBytes})
		objects = append(objects, d.def.ID)
	}
	for _, q := range queues {
		out = append(out, metrics.Buffer{ObjectType: metrics.ObjectQueue, SchemaName: q.schema, ObjectName: q.name, HasMaxSize: q.def.HasMaxSize, MaxSizeBytes: q.def.MaxSizeBytes})
		objects = append(objects, q.def.ID)
	}
	for _, d := range schedules {
		out = append(out, metrics.Buffer{ObjectType: metrics.ObjectSchedule, SchemaName: d.schema, ObjectName: d.name, HasMaxSize: true, MaxSizeBytes: d.def.MaxSizeBytes})
		objects = append(objects, d.def.ID)
	}
	n.metricsAgg.forgetDroppedStreams(objects, highest)
	for i, id := range objects {
		out[i].EmittedEvents = n.metricsAgg.emittedInto(id)
	}
	for _, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			return nil, err
		}
		for i, id := range objects {
			stats, err := shardStats(v, id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			count, size := stats.Events()
			out[i].Events += count
			out[i].SizeBytes += size
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// StreamEmitted adds the events that an entry of the shard emitted into the
// Stream or the Queue id to the counters of the node.
func (m *shardMetrics) StreamEmitted(id ids.ObjectID, n uint64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	a.emitted[id] += n
}

// emittedInto returns the number of the events that the entries since the
// node began to lead emitted into the Stream or the Queue id.
func (a *nodeMetricsAgg) emittedInto(id ids.ObjectID) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.emitted[id]
}

// forgetDroppedStreams deletes the counters of each Stream or Queue whose
// ID is at or below highest and that is not among streams, the Streams and the
// Queues of the catalog: the ones that were dropped. So the counters grow
// with the Streams and the Queues that exist.
func (a *nodeMetricsAgg) forgetDroppedStreams(streams []ids.ObjectID, highest ids.ObjectID) {
	live := make(map[ids.ObjectID]bool, len(streams))
	for _, id := range streams {
		live[id] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	forgetDropped(a.emitted, live, highest)
}

// ConsumerCounted adds what an entry of the shard did to the events of the
// Consumer or the Queue id to the counters of the node.
func (m *shardMetrics) ConsumerCounted(id ids.ObjectID, n adjudicator.ConsumerCounts) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.consumerCounts[id]
	c.Delivered += n.Delivered
	c.Acked += n.Acked
	c.Naked += n.Naked
	c.Deferred += n.Deferred
	c.Termed += n.Termed
	c.Expired += n.Expired
	c.DeadLetteredMaxDeliver += n.DeadLetteredMaxDeliver
	c.DeadLetteredMaxDefer += n.DeadLetteredMaxDefer
	c.DeadLetteredTerm += n.DeadLetteredTerm
	a.consumerCounts[id] = c
}

// counted returns what the entries since the node began to lead did to the
// events of the Consumer or the Queue id.
func (a *nodeMetricsAgg) counted(id catalog.ObjectID) adjudicator.ConsumerCounts {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.consumerCounts[id]
}

// forgetDroppedConsumers deletes the counters of each Consumer or Queue
// whose ID is at or below highest and that defs, the Consumers and the
// Queues of the catalog, do not have: the ones that were dropped. So the
// counters grow with the Consumers and the Queues that exist, and not with
// every one that the node counted.
func (a *nodeMetricsAgg) forgetDroppedConsumers(defs []deliveryTarget, highest ids.ObjectID) {
	live := make(map[ids.ObjectID]bool, len(defs))
	for _, d := range defs {
		live[d.id] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	forgetDropped(a.consumerCounts, live, highest)
}

// forgetDropped deletes from counters each object whose ID is at or below
// highest and that live does not have.
func forgetDropped[V any](counters map[ids.ObjectID]V, live map[ids.ObjectID]bool, highest ids.ObjectID) {
	for id := range counters {
		if id <= highest && !live[id] {
			delete(counters, id)
		}
	}
}

// consumerWorkers returns the number of the Consume streams connected to the
// Consumer or the Queue id.
func (n *Node) consumerWorkers(id catalog.ObjectID) uint64 {
	e := n.consumers
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	var workers uint64
	for _, sub := range e.subs[id] {
		workers += uint64(len(sub.workers))
	}
	return workers
}

// deliveryTarget is a Consumer or a Queue of the catalog, whose deliveries
// the metrics show: its object_type, its names, its ID, the ID of the
// Stream that it reads, and whether it is paused. A Queue is its own
// Stream.
type deliveryTarget struct {
	objectType, schema, name string
	id, stream               catalog.ObjectID
	paused                   bool
}

// deliveryTargets returns the Consumers, then the Queues, and then the
// Schedules of the catalog of the Meta Shard. A Schedule is never paused:
// PAUSE SCHEDULE holds no delivery.
func (n *Node) deliveryTargets() ([]deliveryTarget, error) {
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	consumers, err := listConsumers(meta)
	var queues []queueDef
	if err == nil {
		queues, err = listQueues(meta)
	}
	var schedules []scheduleDef
	if err == nil {
		schedules, err = listSchedules(meta)
	}
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	defs := make([]deliveryTarget, 0, len(consumers)+len(queues)+len(schedules))
	for _, d := range consumers {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectConsumer, schema: d.schema, name: d.name, id: d.def.ID, stream: d.def.Stream, paused: d.def.Paused})
	}
	for _, q := range queues {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectQueue, schema: q.schema, name: q.name, id: q.def.ID, stream: q.def.ID, paused: q.def.Paused})
	}
	for _, d := range schedules {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectSchedule, schema: d.schema, name: d.name, id: d.def.ID, stream: d.def.ID})
	}
	return defs, nil
}

// OutboxDelivered adds the events of EMIT ASYNC INTO that an entry removed
// from the outbox of the shard after their receivers stored them to the
// counters of the node.
func (m *shardMetrics) OutboxDelivered(n uint64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.outbox[m.shardID]
	c.delivered += n
	a.outbox[m.shardID] = c
}

// OutboxDiscarded adds the events of EMIT ASYNC INTO that an entry
// discarded from the outbox of the shard for the cause cause to the
// counters of the node.
func (m *shardMetrics) OutboxDiscarded(cause string, n uint64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.outbox[m.shardID]
	if c.discarded == nil {
		c.discarded = map[string]uint64{}
	}
	c.discarded[cause] += n
	a.outbox[m.shardID] = c
}

// outboxOf returns the counters of the outbox of the shard shardID since
// the node began to lead it.
func (a *nodeMetricsAgg) outboxOf(shardID ids.ShardID) (delivered uint64, discarded map[string]uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.outbox[shardID]
	return c.delivered, maps.Clone(c.discarded)
}

// outboxMetrics returns the numbers of the metrics of the outbox: whether
// PAUSE OUTBOX paused it, from the catalog of the Meta Shard, and the events
// that each Data Shard holds for delivery and the counters of its entries.
func (n *Node) outboxMetrics() (metrics.Outbox, error) {
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return metrics.Outbox{}, err
	}
	control, err := catalog.Get(meta.Get).ControlState()
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return metrics.Outbox{}, err
	}
	now := n.o.Clock.Now()
	out := metrics.Outbox{Paused: control.OutboxPaused, Shards: make([]metrics.OutboxShard, len(n.dataShards))}
	for i, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			return metrics.Outbox{}, err
		}
		s, err := outboxPending(v, now)
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return metrics.Outbox{}, err
		}
		s.ShardID = string(sh.id)
		s.Delivered, s.Discarded = n.metricsAgg.outboxOf(sh.id)
		out.Shards[i] = s
	}
	return out, nil
}

// outboxPending returns the events that the state v of a shard holds for
// delivery: their number and their size from the counts of the shard, and
// the time from the commit of the oldest of them to now, from the first
// group in the order of the commit times of their oldest events. With no
// such event, the time is 0.
func outboxPending(v *statemachine.View, now time.Time) (metrics.OutboxShard, error) {
	raw, found, err := v.Get(outboxkey.OutboxShardStatsKey())
	if err != nil || !found {
		return metrics.OutboxShard{}, err
	}
	stats, err := outboxkey.DecodeOutboxStats(raw)
	if err != nil || stats.Count == 0 {
		return metrics.OutboxShard{}, err
	}
	var (
		oldest int64
		groups bool
	)
	span := outboxkey.OutboxGroupAgeSpan()
	err = v.Scan(span.Start, span.End, func(key, _ []byte) error {
		k, err := outboxkey.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return err
		}
		oldest, groups = int64(k.OldestMicros), true
		return errStop
	})
	if err != nil && !errors.Is(err, errStop) {
		return metrics.OutboxShard{}, err
	}
	if !groups {
		return metrics.OutboxShard{}, fmt.Errorf("the outbox of the shard counts %d events, and has no group of events", stats.Count)
	}
	return metrics.OutboxShard{PendingEvents: stats.Count, PendingBytes: stats.Bytes, OldestAge: max(0, now.Sub(time.UnixMicro(oldest)))}, nil
}

// ScheduleSkipped adds the scheduled times that an entry of the shard
// skipped of the firing of the Schedule id to the counters of the node.
func (m *shardMetrics) ScheduleSkipped(id ids.ObjectID, n adjudicator.ScheduleSkips) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.skipped[id]
	s.Missed += n.Missed
	s.StillRunning += n.StillRunning
	a.skipped[id] = s
}

// scheduleMetrics returns the numbers of the metrics of the firing of the
// Schedules: how long each has waited for its next scheduled time, from
// the catalog of the Meta Shard and the state of its firing on the Global
// Shard, and the times that the entries of the node skipped. The counters
// of a Schedule start at 0 when the node starts, and on the node that
// begins to lead the Global Shard, while the state of its firing keeps the
// totals.
func (n *Node) scheduleMetrics() ([]metrics.Schedule, error) {
	highest, err := queryprocessor.HighestObjectID(stateViews{n.meta.machine.Views()})
	if err != nil {
		return nil, err
	}
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	defs, err := listSchedules(meta)
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	live := make(map[ids.ObjectID]bool, len(defs))
	for _, d := range defs {
		live[d.def.ID] = true
	}
	n.metricsAgg.mu.Lock()
	forgetDropped(n.metricsAgg.skipped, live, highest)
	n.metricsAgg.mu.Unlock()
	v, err := n.global.machine.Views().View()
	if err != nil {
		return nil, err
	}
	now := n.o.Clock.Now()
	out := make([]metrics.Schedule, 0, len(defs))
	for _, d := range defs {
		c, err := adjudicatorSchedule(d.def, d.schema+"."+d.name)
		if err != nil {
			return nil, errors.Join(err, v.Close())
		}
		st, err := readScheduleState(v, d.def.ID)
		if err != nil {
			return nil, errors.Join(err, v.Close())
		}
		s := metrics.Schedule{SchemaName: d.schema, ScheduleName: d.name, Overdue: overdue(c, st, now)}
		n.metricsAgg.mu.Lock()
		skips := n.metricsAgg.skipped[d.def.ID]
		n.metricsAgg.mu.Unlock()
		s.SkippedMissed, s.SkippedStillRunning = skips.Missed, skips.StillRunning
		out = append(out, s)
	}
	return out, v.Close()
}

// deliveryMetrics returns the numbers of the metrics of the deliveries of
// the Consumers and the Queues, summed over the Data Shards, with the
// events in process of each shard apart. It takes the events in process in
// each state from the counts of the tenants, as the system views do, so the
// states of a shard sum to its events in process.
func (n *Node) deliveryMetrics() ([]metrics.Delivery, error) {
	// The highest object ID before the catalog: a Consumer or a Queue at or
	// below it that the catalog does not have was dropped. One above it can
	// be newer than the catalog.
	highest, err := queryprocessor.HighestObjectID(stateViews{n.meta.machine.Views()})
	if err != nil {
		return nil, err
	}
	defs, err := n.deliveryTargets()
	if err != nil {
		return nil, err
	}
	n.metricsAgg.forgetDroppedConsumers(defs, highest)
	out := make([]metrics.Delivery, len(defs))
	oldest := make([]ids.EpochMicros, len(defs))
	for i, d := range defs {
		counts := n.metricsAgg.counted(d.id)
		out[i] = metrics.Delivery{
			ObjectType: d.objectType, SchemaName: d.schema, ObjectName: d.name, Paused: d.paused, Workers: n.consumerWorkers(d.id),
			Delivered: counts.Delivered, Acked: counts.Acked, Naked: counts.Naked, Deferred: counts.Deferred, Termed: counts.Termed, Expired: counts.Expired,
			DeadLetteredMaxDeliver: counts.DeadLetteredMaxDeliver, DeadLetteredMaxDefer: counts.DeadLetteredMaxDefer, DeadLetteredTerm: counts.DeadLetteredTerm,
		}
		oldest[i] = math.MaxInt64
	}
	for _, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			return nil, err
		}
		look := access.Look(v.Scan)
		for i, d := range defs {
			t, err := access.ReadConsumerTotals(look, nil, d.id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			c := &out[i]
			c.DeadLetterEvents += t.DLQCount
			c.DeadLetterSizeBytes += t.DLQBytes
			c.DroppedUnconsumed += t.DroppedUnconsumedCount
			c.DeadLetterDropped += t.DLQDroppedCount
			c.Redriven += t.RedrivenCount
			inflight := metrics.ShardInflight{ShardID: string(sh.id)}
			err = access.ReadConsumerTenants(look, nil, d.id, d.stream, tenant.Key{}, func(ct access.ConsumerTenant) error {
				c.PendingEvents += ct.Stats.PendingCount()
				c.BlockedOrderingKeys += ct.Stats.BlockedKeyCount()
				if ct.Stats.PendingCount() > 0 {
					oldest[i] = min(oldest[i], ct.Stats.OldestPendingAt())
				}
				inflight.Delivering += ct.Stats.Of(consumerkey.StateDelivering)
				inflight.RetryWaiting += ct.Stats.Of(consumerkey.StateRetryWaiting)
				inflight.Deferred += ct.Stats.Of(consumerkey.StateDeferred)
				return nil
			})
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			c.Inflight = append(c.Inflight, inflight)
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	now := n.o.Clock.Now()
	for i := range out {
		if oldest[i] != math.MaxInt64 {
			out[i].HasOldestPending = true
			out[i].OldestPendingAge = max(0, now.Sub(oldest[i].Time()))
		}
	}
	return out, nil
}

// namedConsumer is a Consumer of the catalog, with its names.
type namedConsumer struct {
	schema, name string
	def          *catalog.Consumer
}

// listConsumers returns the Consumers of the catalog of v, by namespace and
// then by name.
func listConsumers(v *statemachine.View) ([]namedConsumer, error) {
	names := catalog.Scan(v.Scan)
	get := catalog.Get(v.Get)
	var defs []namedConsumer
	err := names.Names(catalog.NoNamespace, func(schema string, ns catalog.NameTarget) error {
		if ns.Kind != catalog.KindNamespace {
			return nil
		}
		return names.Names(ns.ID, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindConsumer {
				return nil
			}
			d, found, err := get.Descriptor(target.ID)
			if err != nil {
				return err
			}
			c, ok := d.(*catalog.Consumer)
			if !found || !ok {
				return fmt.Errorf("the name of the consumer %d names no definition of a consumer", target.ID)
			}
			defs = append(defs, namedConsumer{schema: schema, name: name, def: c})
			return nil
		})
	})
	return defs, err
}
