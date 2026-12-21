package access

import (
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// shardKeys is the state of one shard: its keys and their values.
type shardKeys map[string][]byte

// putTenant writes the counts of the events of the tenant kt of the stream
// id, and its keys among the oldest visible events, the next scheduled
// events, and the lowest positions, as the Adjudicator writes them.
func (s shardKeys) putTenant(t *testing.T, id uint64, kt keyspace.Tenant, st streamkey.StreamTenantStats) {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(kt)
	if err != nil {
		t.Fatal(err)
	}
	key, err := streamkey.StreamTenantStatsKey(ids.ObjectID(id), kt)
	if err != nil {
		t.Fatal(err)
	}
	s[string(key)] = streamkey.EncodeStreamTenantStats(st)
	if st.VisibleCount > 0 {
		s[string(streamkey.StreamShardAgeKey(ids.ObjectID(id), st.OldestVisibleAt, st.OldestVisibleSeq))] = part
	}
	if st.ScheduledCount > 0 {
		s[string(streamkey.StreamShardSchedKey(ids.ObjectID(id), st.NextScheduledAt, st.NextScheduledSeq))] = part
	}
	s[string(streamkey.StreamShardMinPosKey(ids.ObjectID(id), st.MinLivePos, streamkey.StreamOwnerTenant))] = part
}

// lookShards returns a Look that reads the keys of each shard in turn, as a
// read of every shard does.
func lookShards(shards ...shardKeys) Look {
	return func(lower, upper []byte, fn func(key, value []byte) error) error {
		for _, s := range shards {
			var keys []string
			for k := range s {
				if k >= string(lower) && k < string(upper) {
					keys = append(keys, k)
				}
			}
			slices.Sort(keys)
			for _, k := range keys {
				if err := fn([]byte(k), s[k]); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// The totals of a Stream sum the visible and the scheduled events of the
// shards, and give the oldest visible event and the next scheduled event of
// any tenant. The tenants are each tenant with events, visible or scheduled,
// with the counts of both.
func TestTheTotalsOfAStreamCountTheScheduledEvents(t *testing.T) {
	const id = 7
	a, b, c := keyspace.ForTenant(typestest.TenantTypeID, "a"), keyspace.ForTenant(typestest.TenantTypeID, "b"), keyspace.ForTenant(typestest.TenantTypeID, "c")
	shardA, shardB := shardKeys{}, shardKeys{}
	stA := streamkey.StreamTenantStats{VisibleCount: 2, VisibleBytes: 20, OldestVisibleAt: 100, OldestVisibleSeq: 1, ScheduledCount: 1, ScheduledBytes: 5, NextScheduledAt: 500, NextScheduledSeq: 3}
	stB := streamkey.StreamTenantStats{ScheduledCount: 2, ScheduledBytes: 8, NextScheduledAt: 300, NextScheduledSeq: 4, MinLivePos: 3}
	stC := streamkey.StreamTenantStats{VisibleCount: 1, VisibleBytes: 7, OldestVisibleAt: 50, OldestVisibleSeq: 1}
	shardA.putTenant(t, id, a, stA)
	shardA.putTenant(t, id, b, stB)
	shardB.putTenant(t, id, c, stC)
	shardA[string(streamkey.StreamShardStatsKey(id))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 6, VisibleCount: 2, VisibleBytes: 20, ScheduledCount: 3, ScheduledBytes: 13})
	shardB[string(streamkey.StreamShardStatsKey(id))] = streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: 2, VisibleCount: 1, VisibleBytes: 7})
	look := lookShards(shardA, shardB)

	got, err := ReadStreamTotals(look, pageStatement(t), id)
	want := StreamTotals{EventCount: 6, SizeBytes: 40, MaxShardBytes: 33, ScheduledCount: 3, OldestVisibleAt: opt.Some[ids.EpochMicros](50), NextScheduledAt: opt.Some[ids.EpochMicros](300)}
	if err != nil || got != want {
		t.Errorf("ReadStreamTotals = %+v, %v, want %+v", got, err, want)
	}

	read := func(tn tenant.Key) string {
		t.Helper()
		var out []string
		err := ReadTenantStreamStats(look, pageStatement(t), catalog.ObjectID(id), tn, func(s TenantStreamStats) error {
			out = append(out, fmt.Sprintf("%+v", s))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(out)
		return fmt.Sprint(out)
	}
	of := func(tid string, n, size, scheduled uint64, oldest, next opt.Val[ids.EpochMicros]) string {
		return fmt.Sprintf("%+v", TenantStreamStats{Tenant: opt.Some(keyspace.ForTenant(typestest.TenantTypeID, tid)), EventCount: n, SizeBytes: size, ScheduledCount: scheduled, OldestVisibleAt: oldest, NextScheduledAt: next})
	}
	none := opt.None[ids.EpochMicros]()
	all := []string{of("a", 3, 25, 1, opt.Some[ids.EpochMicros](100), opt.Some[ids.EpochMicros](500)), of("b", 2, 8, 2, none, opt.Some[ids.EpochMicros](300)), of("c", 1, 7, 0, opt.Some[ids.EpochMicros](50), none)}
	slices.Sort(all)
	if got, want := read(tenant.Key{}), fmt.Sprint(all); got != want {
		t.Errorf("the tenants are %s, want %s", got, want)
	}
	pinned, err := tenant.Parse(typestest.TenantTypeID, "b", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := read(pinned), fmt.Sprint([]string{of("b", 2, 8, 2, none, opt.Some[ids.EpochMicros](300))}); got != want {
		t.Errorf("the tenant b is %s, want %s", got, want)
	}
}
