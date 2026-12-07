package node

import (
	"errors"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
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
}

func newNodeMetricsAgg(reg *metrics.Registry) *nodeMetricsAgg {
	return &nodeMetricsAgg{
		reg:            reg,
		historyBytes:   make(map[string]int64),
		inProgress:     make(map[string]map[string]int),
		idemRecords:    make(map[string]int64),
		idemRecordByte: make(map[string]int64),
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

func (m *shardMetrics) TxCommitted(kind string)             { m.agg.reg.TxCommitted(kind) }
func (m *shardMetrics) TxConflicted(kind string)            { m.agg.reg.TxConflicted(kind) }
func (m *shardMetrics) TxCommitTook(d time.Duration)        { m.agg.reg.TxCommitTook(d) }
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
	visible := make([]uint64, len(defs))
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
			visible[i] += stats.VisibleCount
			st, err := readStreamTimes(v, id)
			if err != nil {
				return nil, errors.Join(err, v.Close())
			}
			if st.hasOldest {
				oldest[i] = min(oldest[i], st.oldest)
			}
			out[i].EmittedEvents += n.emittedSinceLead(sh, streams, id)
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	now := n.o.Clock.Now()
	for i, d := range defs {
		// No Consumer exists, so each visible event of a 'WORKQUEUE'
		// Stream matches none, and a 'LIMITS' Stream has no such event. A
		// scheduled event is not in a queue until it becomes visible.
		if d.def.Retention != catalog.RetentionWorkQueue || visible[i] == 0 {
			continue
		}
		out[i].UnmatchedEvents = visible[i]
		out[i].HasOldestUnmatched = oldest[i] != math.MaxInt64
		out[i].OldestUnmatchedAge = max(0, now.Sub(time.UnixMicro(oldest[i])))
	}
	return out, nil
}

// emittedSinceLead returns the number of the events that the stream id of
// the Stream layer streams of sh got since the node began to lead: the end
// of the stream now less its end then.
func (n *Node) emittedSinceLead(sh *shardUnit, streams *stream.Store, id uint64) uint64 {
	end := streams.Len(id)
	base := sh.leadEnds[id]
	if end < base {
		return 0
	}
	return end - base
}

// recordLeadEnds records the end of each stream of each Data Shard when the
// node begins to lead, from which the counters of the emitted events count.
func (n *Node) recordLeadEnds() {
	for _, sh := range n.dataShards {
		_, streams := sh.machine.Layers()
		sh.leadEnds = map[uint64]uint64{}
		for _, id := range streams.Streams() {
			sh.leadEnds[id] = streams.Len(id)
		}
	}
}
