//go:build osmiatest

package plancache

// DefectCrossesTenants exposes defectCrossesTenants for osmiatest assertions.
const DefectCrossesTenants = defectCrossesTenants

// MaxEntriesPerShard exposes Entries/shards for osmiatest bounds assertions.
const MaxEntriesPerShard = Entries / shards

// MaxBytesPerShard exposes bytesBound/shards for osmiatest bounds assertions.
const MaxBytesPerShard = bytesBound / shards

// Stats reports the cache lookup counters for osmiatest assertions.
type Stats struct {
	Hits     uint64
	Misses   uint64
	Bypasses uint64
	Reuses   uint64
}

// ReadStats returns a snapshot of c's lookup counters.
func (c *Cache) ReadStats() Stats {
	return Stats{
		Hits:     c.hits.Load(),
		Misses:   c.misses.Load(),
		Bypasses: c.bypass.Load(),
		Reuses:   c.reuses.Load(),
	}
}

// ShardStats reports one shard's live entry count, estimated byte size, and LRU
// list length for osmiatest assertions.
type ShardStats struct {
	Entries int
	Bytes   int
	Order   int
}

// ReadShardStats returns per-shard bounds statistics across all shards.
func (c *Cache) ReadShardStats() []ShardStats {
	out := make([]ShardStats, len(c.shards))
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		out[i] = ShardStats{
			Entries: len(sh.entries),
			Bytes:   sh.bytes,
			Order:   sh.order.Len(),
		}
		sh.mu.Unlock()
	}
	return out
}
