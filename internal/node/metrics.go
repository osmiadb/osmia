package node

import (
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/storage/kv"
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
