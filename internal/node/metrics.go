package node

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// nodeMetricsAgg aggregates per-shard Adjudicator, QueryProcessor, Storage,
// Snapshot, and Shard metrics into the single node-wide *metrics.Registry.
type nodeMetricsAgg struct {
	reg *metrics.Registry

	mu             sync.Mutex
	historyBytes   map[string]int64
	inProgress     map[string]map[string]int
	idemRecords    map[string]int64
	idemRecordByte map[string]int64
	// consumerCounts holds the counters of each Consumer, by its ID, since
	// the node began to lead.
	consumerCounts map[uint64]adjudicator.ConsumerCounts
}

func newNodeMetricsAgg(reg *metrics.Registry) *nodeMetricsAgg {
	return &nodeMetricsAgg{
		reg:            reg,
		historyBytes:   make(map[string]int64),
		inProgress:     make(map[string]map[string]int),
		idemRecords:    make(map[string]int64),
		idemRecordByte: make(map[string]int64),
		consumerCounts: make(map[uint64]adjudicator.ConsumerCounts),
	}
}

func (a *nodeMetricsAgg) forShard(shardID string) *shardMetrics {
	if a == nil || a.reg == nil {
		return nil
	}
	return &shardMetrics{agg: a, shardID: shardID}
}

type shardMetrics struct {
	agg     *nodeMetricsAgg
	shardID string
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
		epochs[i] = metrics.ShardEpoch{ShardID: sh.id, Epoch: epoch}
	}
	lags := make([]metrics.ShardCatalogLag, len(n.dataShards))
	for i, sh := range n.dataShards {
		lags[i] = metrics.ShardCatalogLag{
			ShardID: sh.id,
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

// streamMetrics returns the numbers of the metrics of the Streams, summed
// over the Data Shards.
func (n *Node) streamMetrics() ([]metrics.Stream, error) {
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	defs, err := listStreams(meta)
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	out := make([]metrics.Stream, len(defs))
	oldest := make([]int64, len(defs))
	for i, d := range defs {
		out[i] = metrics.Stream{SchemaName: d.schema, StreamName: d.name, HasMaxSize: d.def.HasMaxSize, MaxSizeBytes: d.def.MaxSizeBytes}
		oldest[i] = math.MaxInt64
	}
	for _, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			return nil, err
		}
		_, streams := sh.machine.Layers()
		for i, d := range defs {
			id := uint64(d.def.ID)
			stats, err := shardStats(v, id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			count, size := stats.Events()
			out[i].Events += count
			out[i].SizeBytes += size
			out[i].UnmatchedEvents += stats.UnmatchedCount
			key, _, found, err := firstKey(v, keyspace.StreamShardUnmatchedSpan(id))
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			if found {
				_, at, _, err := keyspace.DecodeStreamShardUnmatchedKey(key)
				if err != nil {
					return nil, errors.Join(err, v.Close())
				}
				oldest[i] = min(oldest[i], at)
			}
			out[i].EmittedEvents += n.emittedSinceLead(sh, streams, id)
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	now := n.o.Clock.Now()
	for i, d := range defs {
		// Only the visible events of a 'WORKQUEUE' Stream count as
		// unmatched.
		if d.def.Retention != catalog.RetentionWorkQueue {
			out[i].UnmatchedEvents = 0
			continue
		}
		if oldest[i] != math.MaxInt64 {
			out[i].HasOldestUnmatched = true
			out[i].OldestUnmatchedAge = max(0, now.Sub(time.UnixMicro(oldest[i])))
		}
	}
	return out, nil
}

// emittedSinceLead returns the number of the events that the stream id of
// the Stream layer streams of sh got since the node began to lead: the end
// of the stream now less its end then.
func (n *Node) emittedSinceLead(sh *shardUnit, streams *stream.Store, id uint64) uint64 {
	end := streams.Len(id)
	var base uint64
	if ends := sh.leadEnds.Load(); ends != nil {
		base = (*ends)[id]
	}
	if end < base {
		return 0
	}
	return end - base
}

// recordLeadEnds records the end of each stream of the Data Shard sh when
// the node begins to lead it, or when sh installed a snapshot, from which
// the counters of the emitted events count.
func (n *Node) recordLeadEnds(sh *shardUnit) {
	_, streams := sh.machine.Layers()
	ends := map[uint64]uint64{}
	for _, id := range streams.Streams() {
		ends[id] = streams.Len(id)
	}
	sh.leadEnds.Store(&ends)
}

// ConsumerCounted adds what an entry of the shard did to the events of the
// Consumer id to the counters of the node.
func (m *shardMetrics) ConsumerCounted(id uint64, n adjudicator.ConsumerCounts) {
	a := m.agg
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.consumerCounts[id]
	c.Delivered += n.Delivered
	c.Acked += n.Acked
	c.Naked += n.Naked
	c.Termed += n.Termed
	c.Expired += n.Expired
	c.DeadLetteredMaxDeliver += n.DeadLetteredMaxDeliver
	c.DeadLetteredTerm += n.DeadLetteredTerm
	a.consumerCounts[id] = c
}

// counted returns what the entries since the node began to lead did to the
// events of the Consumer id.
func (a *nodeMetricsAgg) counted(id catalog.ObjectID) adjudicator.ConsumerCounts {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.consumerCounts[uint64(id)]
}

// forgetDropped deletes the counters of each Consumer whose ID is at or
// below highest and that defs, the Consumers of the catalog, do not have:
// the Consumers that were dropped. So the counters grow with the Consumers
// that exist, and not with every Consumer that the node counted.
func (a *nodeMetricsAgg) forgetDropped(defs []namedConsumer, highest uint64) {
	live := make(map[uint64]bool, len(defs))
	for _, d := range defs {
		live[uint64(d.def.ID)] = true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for id := range a.consumerCounts {
		if id <= highest && !live[id] {
			delete(a.consumerCounts, id)
		}
	}
}

// consumerWorkers returns the number of the Consume streams connected to the
// Consumer id.
func (n *Node) consumerWorkers(id catalog.ObjectID) uint64 {
	e := n.consumers
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if sub, ok := e.subs[uint64(id)]; ok {
		return uint64(len(sub.workers))
	}
	return 0
}

// consumerMetrics returns the numbers of the metrics of the Consumers,
// summed over the Data Shards, with the number of the events in process of
// each shard apart.
func (n *Node) consumerMetrics() ([]metrics.Consumer, error) {
	// The highest object ID before the catalog: a Consumer at or below it
	// that the catalog does not have was dropped. One above it can be newer
	// than the catalog.
	highest, err := queryprocessor.HighestObjectID(stateViews{n.meta.machine.Views()})
	if err != nil {
		return nil, err
	}
	meta, err := n.meta.machine.Views().View()
	if err != nil {
		return nil, err
	}
	defs, err := listConsumers(meta)
	if cerr := meta.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	n.metricsAgg.forgetDropped(defs, highest)
	out := make([]metrics.Consumer, len(defs))
	oldest := make([]int64, len(defs))
	for i, d := range defs {
		counts := n.metricsAgg.counted(d.def.ID)
		out[i] = metrics.Consumer{
			SchemaName: d.schema, ConsumerName: d.name, Workers: n.consumerWorkers(d.def.ID),
			Delivered: counts.Delivered, Acked: counts.Acked, Naked: counts.Naked, Termed: counts.Termed, Expired: counts.Expired,
			DeadLetteredMaxDeliver: counts.DeadLetteredMaxDeliver, DeadLetteredTerm: counts.DeadLetteredTerm,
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
			t, err := access.ReadConsumerTotals(look, nil, d.def.ID)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			c := &out[i]
			c.Inflight = append(c.Inflight, metrics.ShardCount{ShardID: sh.id, N: t.InflightCount})
			c.DeadLetterEvents += t.DLQCount
			c.DeadLetterSizeBytes += t.DLQBytes
			c.DroppedUnconsumed += t.DroppedUnconsumedCount
			c.DeadLetterDropped += t.DLQDroppedCount
			c.Redriven += t.RedrivenCount
			err = access.ReadConsumerTenants(look, nil, d.def, tenant.Key{}, func(ct access.ConsumerTenant) error {
				c.LagEvents += ct.Stats.PendingCount()
				c.BlockedOrderingKeys += ct.Stats.BlockedKeyCount()
				if ct.Stats.PendingCount() > 0 {
					oldest[i] = min(oldest[i], ct.Stats.OldestPendingAt())
				}
				return nil
			})
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	now := n.o.Clock.Now()
	for i := range out {
		if oldest[i] != math.MaxInt64 {
			out[i].HasOldestPending = true
			out[i].OldestPendingAge = max(0, now.Sub(time.UnixMicro(oldest[i])))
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

// SettleFailed counts an action of Settle, of the action action, that failed
// with the reason reason.
func (n *Node) SettleFailed(action, reason string) {
	if n.o.Metrics != nil {
		n.o.Metrics.SettleFailed(action, reason)
	}
}
