// Package nodemetrics aggregates per-shard Adjudicator, QueryProcessor,
// Storage, Snapshot, Outbox, Buffer, Schedule, and Delivery metrics into the
// node's metrics.Registry.
//
// Invariants:
//   - Aggregator owns mu and all in-memory counter maps; counters for dropped
//     Streams, Events, Consumers, Queues, and Schedules at or below the
//     catalog's highest object ID are pruned on scrape so memory stays bounded
//     by live catalog objects.
//   - outboxOf returns a cloned discarded map so callers never observe
//     concurrent mutation after mu unlocks.
//   - TxHistorySize reports the maximum across shards with a recorded leader
//     history size (0 when none), while InProgress and IdempotencyRecords
//     report sums across shards.
package nodemetrics

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

var errStop = errors.New("stop the scan")

// Aggregator accumulates per-shard counters into a node-wide metrics.Registry.
type Aggregator struct {
	reg *metrics.Registry

	mu             sync.Mutex
	historyBytes   map[ids.ShardID]int64
	writeStall     time.Duration
	inProgress     map[ids.ShardID]map[string]int
	idemRecords    map[ids.ShardID]int64
	idemRecordByte map[ids.ShardID]int64
	consumerCounts map[ids.ObjectID]adjudicator.ConsumerCounts
	emitted        map[ids.ObjectID]uint64
	skipped        map[ids.ObjectID]adjudicator.ScheduleSkips
	outbox         map[ids.ShardID]outboxCounts
}

type outboxCounts struct {
	delivered uint64
	discarded map[string]uint64
}

// NewAggregator constructs an Aggregator bound to reg (which may be nil when
// metrics collection is disabled).
func NewAggregator(reg *metrics.Registry) *Aggregator {
	return &Aggregator{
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

// ForShard returns a per-shard sink feeding a, or nil when metrics are disabled.
func (a *Aggregator) ForShard(shardID ids.ShardID) *ShardSink {
	if a == nil || a.reg == nil {
		return nil
	}
	return &ShardSink{agg: a, shardID: shardID}
}

// ShardSink implements per-shard Adjudicator and QueryProcessor metrics hooks.
type ShardSink struct {
	agg     *Aggregator
	shardID ids.ShardID
}

func (m *ShardSink) TxCommitted(kind string)      { m.agg.reg.TxCommitted(kind) }
func (m *ShardSink) TxConflicted(kind string)     { m.agg.reg.TxConflicted(kind) }
func (m *ShardSink) TxCommitTook(d time.Duration) { m.agg.reg.TxCommitTook(d) }
func (m *ShardSink) TxHistoryLimitConflicted(kind string) {
	m.agg.reg.TxHistoryLimitConflicted(kind)
}

func (m *ShardSink) WriteStalled(d time.Duration) {
	if d <= 0 {
		return
	}
	a := m.agg
	a.mu.Lock()
	a.writeStall += d
	a.mu.Unlock()
}

func (a *Aggregator) writeStallTotal() time.Duration {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.writeStall
}

func (m *ShardSink) TxHistorySize(bytes int64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	a.historyBytes[m.shardID] = bytes
	a.publishHistorySizeLocked()
}

// ClearTxHistorySize forgets shardID's recorded history size when the node
// stops leading shardID and republishes the maximum across remaining led
// shards (0 when none remain).
func (a *Aggregator) ClearTxHistorySize(shardID ids.ShardID) {
	if a == nil || a.reg == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.historyBytes, shardID)
	a.publishHistorySizeLocked()
}

func (a *Aggregator) publishHistorySizeLocked() {
	var maxBytes int64
	for _, b := range a.historyBytes {
		maxBytes = max(maxBytes, b)
	}
	a.reg.TxHistorySize(maxBytes)
}

func (m *ShardSink) InProgress(kind string, n int) {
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

func (m *ShardSink) IdempotencyRecords(n, bytes int64) {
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

func (m *ShardSink) StreamEmitted(id ids.ObjectID, n uint64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	a.emitted[id] += n
}

func (m *ShardSink) ConsumerCounted(id ids.ObjectID, n adjudicator.ConsumerCounts) {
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

func (m *ShardSink) OutboxDelivered(n uint64) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.outbox[m.shardID]
	c.delivered += n
	a.outbox[m.shardID] = c
}

func (m *ShardSink) OutboxDiscarded(cause string, n uint64) {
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

func (m *ShardSink) ScheduleSkipped(id ids.ObjectID, n adjudicator.ScheduleSkips) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.skipped[id]
	s.Missed += n.Missed
	s.StillRunning += n.StillRunning
	a.skipped[id] = s
}

func (a *Aggregator) emittedInto(id ids.ObjectID) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.emitted[id]
}

func (a *Aggregator) counted(id catalog.ObjectID) adjudicator.ConsumerCounts {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.consumerCounts[id]
}

func (a *Aggregator) outboxOf(shardID ids.ShardID) (delivered uint64, discarded map[string]uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.outbox[shardID]
	return c.delivered, maps.Clone(c.discarded)
}

func (a *Aggregator) consumerCountLen() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.consumerCounts)
}

func (a *Aggregator) emittedLen() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.emitted)
}

func (a *Aggregator) forgetDroppedStreams(targets []bufferTarget, highest ids.ObjectID) {
	live := make(map[ids.ObjectID]bool, len(targets))
	for _, t := range targets {
		live[t.id] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	forgetDropped(a.emitted, live, highest)
}

func (a *Aggregator) forgetDroppedConsumers(defs []deliveryTarget, highest ids.ObjectID) {
	live := make(map[ids.ObjectID]bool, len(defs))
	for _, d := range defs {
		live[d.id] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	forgetDropped(a.consumerCounts, live, highest)
}

func forgetDropped[V any](counters map[ids.ObjectID]V, live map[ids.ObjectID]bool, highest ids.ObjectID) {
	for id := range counters {
		if id <= highest && !live[id] {
			delete(counters, id)
		}
	}
}

// Shard exposes the per-shard read hooks that Collector needs.
//
//exhaustruct:enforce
type Shard struct {
	ID                ids.ShardID
	Machine           *statemachine.Machine
	CatalogVersion    func() logentry.LSN
	OldestSnapshotAge func() time.Duration
}

// Config configures a Collector. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Clock           clock.Clock
	Pool            *kv.Pool
	RefStats        func() (kv.EngineStats, error)
	Meta            Shard
	Global          Shard
	AllShards       []Shard
	DataShards      []Shard
	Agg             *Aggregator
	RouterEpoch     func() ids.ShardMapEpoch
	LagVersions     func(localVer, metaVer logentry.LSN) uint64
	ConsumerWorkers func(id catalog.ObjectID) uint64
	ScheduleOverdue func(d *catalog.Schedule, name dberr.Ident, v *statemachine.View, now ids.EpochMicros) (time.Duration, error)
	Backup          func() metrics.Backup
}

// Collector reads node-wide metric snapshots from shard State Machines, the
// shared KV Pool, and Aggregator.
type Collector struct {
	clock           clock.Clock
	pool            *kv.Pool
	refStats        func() (kv.EngineStats, error)
	meta            Shard
	global          Shard
	allShards       []Shard
	dataShards      []Shard
	agg             *Aggregator
	routerEpoch     func() ids.ShardMapEpoch
	lagVersions     func(localVer, metaVer logentry.LSN) uint64
	consumerWorkers func(id catalog.ObjectID) uint64
	scheduleOverdue func(d *catalog.Schedule, name dberr.Ident, v *statemachine.View, now ids.EpochMicros) (time.Duration, error)
	backup          func() metrics.Backup
}

// NewCollector constructs a Collector.
func NewCollector(cfg Config) *Collector {
	all := make([]Shard, len(cfg.AllShards))
	copy(all, cfg.AllShards)
	data := make([]Shard, len(cfg.DataShards))
	copy(data, cfg.DataShards)
	return &Collector{
		clock:           cfg.Clock,
		pool:            cfg.Pool,
		refStats:        cfg.RefStats,
		meta:            cfg.Meta,
		global:          cfg.Global,
		allShards:       all,
		dataShards:      data,
		agg:             cfg.Agg,
		routerEpoch:     cfg.RouterEpoch,
		lagVersions:     cfg.LagVersions,
		consumerWorkers: cfg.ConsumerWorkers,
		scheduleOverdue: cfg.ScheduleOverdue,
		backup:          cfg.Backup,
	}
}

// Backup returns backup pending WAL bytes and lag from the configured shipper.
func (c *Collector) Backup() metrics.Backup {
	if c.backup == nil {
		return metrics.Backup{}
	}
	return c.backup()
}

type viewSource struct{ *statemachine.Views }

func (s viewSource) View() (queryprocessor.View, error) {
	v, err := s.Views.View()
	if err != nil {
		return nil, err
	}
	return v, nil
}

// Storage aggregates EngineStore and KV Pool statistics across all shards
// and the local RefKV projection store.
func (c *Collector) Storage() (metrics.Storage, error) {
	var agg metrics.Storage
	stepSums := make([]uint64, len(kv.StepKindNames))
	add := func(st kv.EngineStats) {
		agg.WriteBufferBytes += st.WriteBufferBytes
		agg.WriteBufferRangeDeletions = max(agg.WriteBufferRangeDeletions, st.WriteBufferRangeDeletions)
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
		agg.UnverifiedOldestAge = max(agg.UnverifiedOldestAge, st.UnverifiedOldestAge)
		agg.ValueGarbageBytes += st.ValueGarbageBytes
		agg.DataFiles += st.DataFiles
		agg.ValueFiles += st.ValueFiles
	}
	for _, sh := range c.allShards {
		if sh.Machine == nil {
			continue
		}
		st, err := sh.Machine.TableStats()
		if err != nil {
			return metrics.Storage{}, err
		}
		add(st)
	}
	if c.refStats != nil {
		st, err := c.refStats()
		if err != nil {
			return metrics.Storage{}, err
		}
		add(st)
	}
	poolStats := c.pool.Stats()
	agg.WriteStall = c.agg.writeStallTotal()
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

// OldestSnapshotAge returns the oldest active snapshot age across all shards.
func (c *Collector) OldestSnapshotAge() time.Duration {
	var oldest time.Duration
	for _, sh := range c.allShards {
		oldest = max(oldest, sh.OldestSnapshotAge())
	}
	return oldest
}

// Shards returns shard leadership, epoch, and catalog sync lag metrics.
func (c *Collector) Shards() metrics.Shards {
	epoch := c.routerEpoch()
	metaVer := c.meta.CatalogVersion()
	var localVer logentry.LSN
	if len(c.dataShards) > 0 {
		localVer = c.dataShards[0].CatalogVersion()
		for _, sh := range c.dataShards[1:] {
			localVer = min(localVer, sh.CatalogVersion())
		}
	}
	epochs := make([]metrics.ShardEpoch, len(c.allShards))
	for i, sh := range c.allShards {
		epochs[i] = metrics.ShardEpoch{ShardID: sh.ID, Epoch: epoch}
	}
	lags := make([]metrics.ShardCatalogLag, len(c.dataShards))
	for i, sh := range c.dataShards {
		lags[i] = metrics.ShardCatalogLag{
			ShardID: sh.ID,
			Lag:     c.lagVersions(sh.CatalogVersion(), metaVer),
		}
	}
	return metrics.Shards{
		LeaderShards:        len(c.allShards),
		FollowerShards:      0,
		LearnerShards:       0,
		SplitInProgress:     0,
		MetaCatalogVersion:  ids.CatalogVersion(metaVer),
		LocalCatalogVersion: ids.CatalogVersion(localVer),
		ShardEpochs:         epochs,
		CatalogSyncLags:     lags,
	}
}

// Buffers returns Stream, Event, Queue, and Schedule buffer metrics across Data
// Shards.
func (c *Collector) Buffers() ([]metrics.Buffer, error) {
	highest, err := queryprocessor.HighestObjectID(viewSource{c.meta.Machine.Views()})
	if err != nil {
		return nil, err
	}
	meta, err := c.meta.Machine.Views().View()
	if err != nil {
		return nil, err
	}
	streams, err := catalog.ListObjects[*catalog.Stream](meta.Scan, meta.Get)
	var events []catalog.Named[*catalog.Event]
	if err == nil {
		events, err = catalog.ListObjects[*catalog.Event](meta.Scan, meta.Get)
	}
	var queues []catalog.Named[*catalog.Queue]
	if err == nil {
		queues, err = catalog.ListObjects[*catalog.Queue](meta.Scan, meta.Get)
	}
	var schedules []catalog.Named[*catalog.Schedule]
	if err == nil {
		schedules, err = catalog.ListObjects[*catalog.Schedule](meta.Scan, meta.Get)
	}
	err = errors.Join(err, meta.Close())
	if err != nil {
		return nil, err
	}
	total := len(streams) + len(events) + len(queues) + len(schedules)
	targets := make([]bufferTarget, 0, total)
	for _, d := range streams {
		targets = append(targets, bufferTarget{
			id:    d.Def.ID,
			buf:   metrics.Buffer{ObjectType: metrics.ObjectStream, SchemaName: d.Namespace, ObjectName: d.Name, MaxSizeBytes: d.Def.MaxSize},
			stats: streamShardStats,
		})
	}
	for _, d := range events {
		targets = append(targets, bufferTarget{
			id:    d.Def.ID,
			buf:   metrics.Buffer{ObjectType: metrics.ObjectEvent, SchemaName: d.Namespace, ObjectName: d.Name, MaxSizeBytes: d.Def.MaxSize},
			stats: eventShardStats,
		})
	}
	for _, q := range queues {
		targets = append(targets, bufferTarget{
			id:    q.Def.ID,
			buf:   metrics.Buffer{ObjectType: metrics.ObjectQueue, SchemaName: q.Namespace, ObjectName: q.Name, MaxSizeBytes: q.Def.MaxSize},
			stats: streamShardStats,
		})
	}
	for _, d := range schedules {
		targets = append(targets, bufferTarget{
			id:    d.Def.ID,
			buf:   metrics.Buffer{ObjectType: metrics.ObjectSchedule, SchemaName: d.Namespace, ObjectName: d.Name, MaxSizeBytes: opt.Some(d.Def.MaxSizeBytes)},
			stats: streamShardStats,
		})
	}
	c.agg.forgetDroppedStreams(targets, highest)
	for i := range targets {
		targets[i].buf.EmittedEvents = c.agg.emittedInto(targets[i].id)
	}
	for _, sh := range c.dataShards {
		v, err := sh.Machine.Views().View()
		if err != nil {
			return nil, err
		}
		for i := range targets {
			count, size, err := targets[i].stats(v, targets[i].id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			targets[i].buf.Events += count
			targets[i].buf.SizeBytes += size
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	out := make([]metrics.Buffer, len(targets))
	for i := range targets {
		out[i] = targets[i].buf
	}
	return out, nil
}

type bufferTarget struct {
	id    ids.ObjectID
	buf   metrics.Buffer
	stats func(*statemachine.View, ids.ObjectID) (uint64, uint64, error)
}

func streamShardStats(v *statemachine.View, id ids.ObjectID) (uint64, uint64, error) {
	stats, err := streamupkeep.ShardStats(v, id)
	if err != nil {
		return 0, 0, err
	}
	count, size := stats.Events()
	return count, size, nil
}

func eventShardStats(v *statemachine.View, id ids.ObjectID) (uint64, uint64, error) {
	raw, found, err := v.Get(eventkey.EventShardStatsKey(id))
	if err != nil || !found {
		return 0, 0, err
	}
	stats, err := eventkey.DecodeEventShardStats(raw)
	if err != nil {
		return 0, 0, err
	}
	count, size := stats.Events()
	return count, size, nil
}

type deliveryTarget struct {
	objectType, schema, name string
	id, stream               catalog.ObjectID
	paused                   bool
}

func (c *Collector) deliveryTargets() ([]deliveryTarget, error) {
	meta, err := c.meta.Machine.Views().View()
	if err != nil {
		return nil, err
	}
	consumers, err := catalog.ListObjects[*catalog.Consumer](meta.Scan, meta.Get)
	var queues []catalog.Named[*catalog.Queue]
	if err == nil {
		queues, err = catalog.ListObjects[*catalog.Queue](meta.Scan, meta.Get)
	}
	var schedules []catalog.Named[*catalog.Schedule]
	if err == nil {
		schedules, err = catalog.ListObjects[*catalog.Schedule](meta.Scan, meta.Get)
	}
	err = errors.Join(err, meta.Close())
	if err != nil {
		return nil, err
	}
	defs := make([]deliveryTarget, 0, len(consumers)+len(queues)+len(schedules))
	for _, d := range consumers {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectConsumer, schema: d.Namespace, name: d.Name, id: d.Def.ID, stream: d.Def.Stream, paused: d.Def.PausedAt.IsSome()})
	}
	for _, q := range queues {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectQueue, schema: q.Namespace, name: q.Name, id: q.Def.ID, stream: q.Def.ID, paused: q.Def.PausedAt.IsSome()})
	}
	for _, d := range schedules {
		defs = append(defs, deliveryTarget{objectType: metrics.ObjectSchedule, schema: d.Namespace, name: d.Name, id: d.Def.ID, stream: d.Def.ID})
	}
	return defs, nil
}

// BackgroundPaused reports whether PAUSE BACKGROUND or --quiesce paused the
// background work of the instance at the current Meta view.
func (c *Collector) BackgroundPaused() (bool, error) {
	meta, err := c.meta.Machine.Views().View()
	if err != nil {
		return false, err
	}
	control, err := catalog.Get(meta.Get).ControlState()
	err = errors.Join(err, meta.Close())
	if err != nil {
		return false, err
	}
	return control.BackgroundPaused, nil
}

// Outbox returns pause state and per-shard pending/delivered/discarded counters.
func (c *Collector) Outbox() (metrics.Outbox, error) {
	meta, err := c.meta.Machine.Views().View()
	if err != nil {
		return metrics.Outbox{}, err
	}
	control, err := catalog.Get(meta.Get).ControlState()
	err = errors.Join(err, meta.Close())
	if err != nil {
		return metrics.Outbox{}, err
	}
	now := c.clock.WallNow().EpochMicros()
	out := metrics.Outbox{Paused: control.OutboxPaused, Shards: make([]metrics.OutboxShard, len(c.dataShards))}
	for i, sh := range c.dataShards {
		v, err := sh.Machine.Views().View()
		if err != nil {
			return metrics.Outbox{}, err
		}
		s, err := outboxPending(v, now)
		err = errors.Join(err, v.Close())
		if err != nil {
			return metrics.Outbox{}, err
		}
		s.ShardID = sh.ID
		s.Delivered, s.Discarded = c.agg.outboxOf(sh.ID)
		out.Shards[i] = s
	}
	return out, nil
}

func outboxPending(v *statemachine.View, now ids.EpochMicros) (metrics.OutboxShard, error) {
	raw, found, err := v.Get(outboxkey.OutboxShardStatsKey())
	if err != nil || !found {
		return metrics.OutboxShard{}, err
	}
	stats, err := outboxkey.DecodeOutboxStats(raw)
	if err != nil || stats.Count == 0 {
		return metrics.OutboxShard{}, err
	}
	var (
		group  outboxkey.OutboxGroup
		groups bool
	)
	span := outboxkey.OutboxGroupAgeSpan()
	err = v.Scan(span.Start, span.End, func(key, _ []byte) error {
		k, err := outboxkey.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return err
		}
		group, groups = k.Group, true
		return errStop
	})
	if err != nil && !errors.Is(err, errStop) {
		return metrics.OutboxShard{}, err
	}
	if !groups {
		return metrics.OutboxShard{}, fmt.Errorf("the outbox of the shard counts %d events, and has no group of events", stats.Count)
	}
	oldestDate, err := outboxGroupOldestDate(v, group)
	if err != nil {
		return metrics.OutboxShard{}, err
	}
	age, ok := now.DelaySince(oldestDate).Duration()
	if !ok {
		age = time.Duration(math.MaxInt64)
	}
	return metrics.OutboxShard{
		PendingEvents: stats.Count,
		PendingBytes:  stats.Bytes,
		OldestAge:     age,
	}, nil
}

func outboxGroupOldestDate(v *statemachine.View, g outboxkey.OutboxGroup) (ids.EpochMicros, error) {
	span, err := outboxkey.OutboxEntrySpan(g)
	if err != nil {
		return 0, err
	}
	var (
		pos   outboxkey.OutboxPos
		ent   outboxkey.OutboxEntry
		found bool
	)
	err = v.Scan(span.Start, span.End, func(key, value []byte) error {
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return err
		}
		e, err := outboxkey.DecodeOutboxEntry(value)
		if err != nil {
			return err
		}
		pos, ent, found = k.Pos, e, true
		return errStop
	})
	if err != nil && !errors.Is(err, errStop) {
		return 0, err
	}
	if !found {
		return 0, errors.New("a group of the outbox has no event entry")
	}
	pkey, err := outboxkey.OutboxPayloadKey(ent.EmitHour, g, pos)
	if err != nil {
		return 0, err
	}
	raw, has, err := v.Get(pkey)
	if err != nil {
		return 0, err
	}
	if !has {
		return 0, errors.New("an event of the outbox has no payload")
	}
	p, err := outboxkey.DecodeOutboxPayload(raw)
	if err != nil {
		return 0, err
	}
	return p.Date(), nil
}

// Schedules returns firing overdue times and skip counters for all Schedules.
func (c *Collector) Schedules() ([]metrics.Schedule, error) {
	highest, err := queryprocessor.HighestObjectID(viewSource{c.meta.Machine.Views()})
	if err != nil {
		return nil, err
	}
	meta, err := c.meta.Machine.Views().View()
	if err != nil {
		return nil, err
	}
	defs, err := catalog.ListObjects[*catalog.Schedule](meta.Scan, meta.Get)
	err = errors.Join(err, meta.Close())
	if err != nil {
		return nil, err
	}
	live := make(map[ids.ObjectID]bool, len(defs))
	for _, d := range defs {
		live[d.Def.ID] = true
	}
	c.agg.mu.Lock()
	forgetDropped(c.agg.skipped, live, highest)
	c.agg.mu.Unlock()
	v, err := c.global.Machine.Views().View()
	if err != nil {
		return nil, err
	}
	now := c.clock.WallNow().EpochMicros()
	out := make([]metrics.Schedule, 0, len(defs))
	for _, d := range defs {
		ov, err := c.scheduleOverdue(d.Def, d.NameIdent, v, now)
		if err != nil {
			return nil, errors.Join(err, v.Close())
		}
		s := metrics.Schedule{SchemaName: d.Namespace, ScheduleName: d.Name, Overdue: ov}
		c.agg.mu.Lock()
		skips := c.agg.skipped[d.Def.ID]
		c.agg.mu.Unlock()
		s.SkippedMissed, s.SkippedStillRunning = skips.Missed, skips.StillRunning
		out = append(out, s)
	}
	return out, v.Close()
}

// Deliveries returns delivery counters, inflight counts, and DLQ totals across
// Data Shards.
func (c *Collector) Deliveries() ([]metrics.Delivery, error) {
	highest, err := queryprocessor.HighestObjectID(viewSource{c.meta.Machine.Views()})
	if err != nil {
		return nil, err
	}
	defs, err := c.deliveryTargets()
	if err != nil {
		return nil, err
	}
	c.agg.forgetDroppedConsumers(defs, highest)
	out := make([]metrics.Delivery, len(defs))
	oldest := make([]ids.EpochMicros, len(defs))
	for i, d := range defs {
		counts := c.agg.counted(d.id)
		out[i] = metrics.Delivery{
			ObjectType:             d.objectType,
			SchemaName:             d.schema,
			ObjectName:             d.name,
			Paused:                 d.paused,
			Workers:                c.consumerWorkers(d.id),
			Delivered:              counts.Delivered,
			Acked:                  counts.Acked,
			Naked:                  counts.Naked,
			Deferred:               counts.Deferred,
			Termed:                 counts.Termed,
			Expired:                counts.Expired,
			DeadLetteredMaxDeliver: counts.DeadLetteredMaxDeliver,
			DeadLetteredMaxDefer:   counts.DeadLetteredMaxDefer,
			DeadLetteredTerm:       counts.DeadLetteredTerm,
		}
		oldest[i] = math.MaxInt64
	}
	for _, sh := range c.dataShards {
		v, err := sh.Machine.Views().View()
		if err != nil {
			return nil, err
		}
		look := access.Look(v.Scan)
		for i, d := range defs {
			t, err := access.ReadConsumerTotals(look, nil, d.id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			m := &out[i]
			m.DeadLetterEvents += t.DLQCount
			m.DeadLetterSizeBytes += t.DLQBytes
			m.DroppedUnconsumed += t.DroppedUnconsumedCount
			m.DeadLetterDropped += t.DLQDroppedCount
			m.Redriven += t.RedrivenCount
			inflight := metrics.ShardInflight{
				ShardID: sh.ID,
			}
			err = access.ReadConsumerTenants(look, nil, d.id, d.stream, tenant.Key{}, func(ct access.ConsumerTenant) error {
				m.PendingEvents += ct.Stats.PendingCount()
				m.BlockedOrderingKeys += ct.Stats.BlockedKeyCount()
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
			m.Inflight = append(m.Inflight, inflight)
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	now := c.clock.WallNow().EpochMicros()
	for i := range out {
		if oldest[i] != math.MaxInt64 {
			age, ok := now.DelaySince(oldest[i]).Duration()
			if !ok {
				age = time.Duration(math.MaxInt64)
			}
			out[i].OldestPendingAge = opt.Some(age)
		}
	}
	return out, nil
}
