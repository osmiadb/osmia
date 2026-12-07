package sysview

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// shardCounts writes the counts of the events of the Stream id on the shard
// of s: n events of size bytes, the oldest of which became visible at
// oldest, of the tenant kt.
func shardCounts(s *state, id catalog.ObjectID, kt keyspace.Tenant, n, size uint64, oldest int64) error {
	s.Put(keyspace.StreamShardStatsKey(uint64(id)), keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{NextSeq: n + 1, VisibleCount: n, VisibleBytes: size}))
	part, err := keyspace.EncodeStreamTenantPart(kt)
	if err != nil {
		return err
	}
	s.Put(keyspace.StreamShardAgeKey(uint64(id), oldest, 1), part)
	s.Put(keyspace.StreamShardMinPosKey(uint64(id), 0, keyspace.StreamOwnerTenant), part)
	key, err := keyspace.StreamTenantStatsKey(uint64(id), kt)
	if err != nil {
		return err
	}
	s.Put(key, keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{VisibleCount: n, VisibleBytes: size, OldestVisibleAt: oldest, OldestVisibleSeq: 1}))
	return nil
}

// system.streams sums the counts of the shards that SystemLookup reads, and
// its utilization_pct is that of the shard closest to max_size, which
// bounds each shard. Each event of a 'WORKQUEUE' Stream counts as unmatched,
// and the oldest of them gives the age, at the time of the statement.
func TestSystemStreamsSumsTheShards(t *testing.T) {
	meta, shard0, shard1 := newState(), newState(), newState()
	def := catalog.NewStream(10)
	def.Retention, def.HasMaxSize, def.MaxSizeBytes = catalog.RetentionWorkQueue, true, 1<<20
	meta.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	meta.object(t, catalog.PublicID, "jobs", def)
	now := time.Unix(1000, 0)
	if err := shardCounts(shard0, def.ID, keyspace.NoTenant(), 2, 1<<18, now.Add(-3*time.Second).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	if err := shardCounts(shard1, def.ID, keyspace.ForTenant("acme"), 3, 1<<19, now.Add(-time.Second).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	c := meta.context(t, "")
	c.Now = now
	c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		if err := shard0.scan(lower, upper, fn); err != nil {
			return err
		}
		return shard1.scan(lower, upper, fn)
	}
	var rows [][]types.Value
	err := Read(systemviews.Streams, c, func(row []types.Value) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("system.streams has %d rows, want 1", len(rows))
	}
	events, size, use, unmatched, age := rows[0][13], rows[0][14], rows[0][15], rows[0][16], rows[0][17]
	if events.AsUint64() != 5 || size.AsUint64() != 1<<18+1<<19 || use.AsFloat64() != 50 ||
		unmatched.AsUint64() != 5 || age.AsInterval().Micros() != 3_000_000 {
		t.Errorf("system.streams gives the counts %v, want 5 events of %d bytes, a use of 50%%, and 5 unmatched events, the oldest 3 s old", rows[0][13:], 1<<18+1<<19)
	}
}
