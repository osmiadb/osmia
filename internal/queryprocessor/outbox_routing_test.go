package queryprocessor

import (
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The SystemShardLookup of a statement on one shard reads its own shard
// with the scan of its statement, and each other shard from a snapshot of
// its own, each once and with its ID.
func TestSystemShardLookupOfOneShardReadsItsShardWithTheStatement(t *testing.T) {
	r := newRouting(t)
	shards := append([]*instrumentedShard{r.e.router.global}, r.e.router.dataShards...)
	for _, sh := range shards {
		r.put(t, sh, outboxkey.OutboxShardStatsKey(), []byte("stored-"+sh.id))
	}
	tn, err := tenant.Parse(ids.TenantTypeID(r.typeID), r.tA, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	local := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return fn(outboxkey.OutboxShardStatsKey(), []byte("local"))
	}
	got := map[ids.ShardID]string{}
	band := outboxkey.OutboxShardMetaSpan()
	if err := multiview.SystemShardLookupFunc(mvRouterAdapter{r: r.e.query.router, admission: SlotCounted}, t.Context(), tn, local, nil)(band.Start, band.End, func(shardID ids.ShardID, _, value []byte) error {
		if _, ok := got[shardID]; ok {
			t.Fatalf("the lookup read the shard %s twice", shardID)
		}
		got[shardID] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := map[ids.ShardID]string{}
	for _, sh := range shards {
		want[ids.ShardID(sh.id)] = "stored-" + sh.id
	}
	want[ids.ShardID(r.shA.id)] = "local"
	if !maps.Equal(got, want) {
		t.Fatalf("the lookup of the shard of tenant-a = %v, want %v", got, want)
	}
}
