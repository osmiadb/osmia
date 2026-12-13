package sysview

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// consumerViews writes the catalog of the Stream jobs and of its Consumer
// w to s, and the state of w on two shards at the time now: s holds the
// events with no tenant and the tenant acme, and shard holds the counts of
// w on a second shard. With no tenant, w has an event waiting behind the
// ordering key of an event in delivery, and an event waiting for a
// redelivery. For acme, it has an event in its DLQ, whose bytes it holds.
func consumerViews(t *testing.T, s, shard *state, now time.Time) {
	t.Helper()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	stream := catalog.NewStream(10)
	s.object(t, catalog.PublicID, "jobs", stream)
	w := &catalog.Consumer{
		ID: 11, Stream: 10, StreamSchema: "public", StreamName: "jobs", Filter: "#", StartAt: catalog.StartLatest, MaxInflightPerTenant: 4,
		AckWaitMicros: 10_000_000, MaxDeliver: 3, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 60_000_000,
		HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
	}
	s.object(t, catalog.PublicID, "w", w)
	none, acme := keyspace.NoTenant(), keyspace.ForTenant(typestest.TenantTypeID, "acme")
	for _, o := range []struct {
		kt    keyspace.Tenant
		pos   uint64
		owner keyspace.StreamOwner
	}{{none, 1, keyspace.StreamOwnerTenant}, {acme, 2, keyspace.StreamOwnerConsumer(11)}} {
		part, err := keyspace.EncodeStreamTenantPart(o.kt)
		if err != nil {
			t.Fatal(err)
		}
		s.Put(keyspace.StreamShardMinPosKey(10, o.pos, o.owner), part)
	}
	key, err := keyspace.StreamTenantStatsKey(10, none)
	if err != nil {
		t.Fatal(err)
	}
	s.Put(key, keyspace.EncodeStreamTenantStats(keyspace.StreamTenantStats{VisibleCount: 3, MinLivePos: 1}))
	stats := func(kt keyspace.Tenant, st keyspace.ConsumerTenantStats) {
		key, err := keyspace.ConsumerTenantStatsKey(11, kt)
		if err != nil {
			t.Fatal(err)
		}
		s.Put(key, keyspace.EncodeConsumerTenantStats(st))
	}
	stats(none, keyspace.ConsumerTenantStats{LagCount: 1, InflightCount: 2, BlockedKeyCount: 1, OldestPendingAt: now.Add(-3 * time.Second).UnixMicro()})
	stats(acme, keyspace.ConsumerTenantStats{DLQCount: 1, DLQBytes: 7, OldestDLQAt: now.UnixMicro()})
	delivered := now.Add(-2 * time.Second).UnixMicro()
	for i, f := range []keyspace.ConsumerInflight{
		{Event: keyspace.ConsumerEvent{Seq: 1, HasOrderingKey: true, OrderingKey: "k"}, DeliveredAt: delivered, DueAt: delivered + 10_000_000, DeliverCount: 1},
		{Event: keyspace.ConsumerEvent{Seq: 3}, DeliveredAt: delivered, DueAt: delivered + 60_000_000, RetryWaiting: true, DeliverCount: 2},
	} {
		key, err := keyspace.ConsumerInflightKey(11, none, [16]byte{15: byte(i + 1)})
		if err != nil {
			t.Fatal(err)
		}
		s.Put(key, keyspace.EncodeConsumerInflight(f))
	}
	s.Put(keyspace.ConsumerShardMetaKey(11), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardInflightCount: 2, DroppedUnconsumedCount: 1}))
	shard.Put(keyspace.ConsumerShardMetaKey(11), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardDLQCount: 1, ShardDLQBytes: 7, DLQDroppedCount: 2}))
}

// system.consumers sums the counts of the shards that SystemLookup reads,
// and the counts of the tenants, with the number of the workers that the
// server gives. system.consumer_tenants has a row for each tenant with
// events that the Consumer has not finished, and system.inflight a row for
// each event in process. A transaction with a tenant ID sees the rows of
// its tenant alone in the views per tenant.
func TestTheConsumerViewsReadTheStateOfEachShard(t *testing.T) {
	s, shard := newState(), newState()
	now := time.Unix(1000, 0)
	consumerViews(t, s, shard, now)
	ctx := func(tn string) *Context {
		c := s.context(t, tn)
		c.Now = now
		c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
			if err := s.scan(lower, upper, fn); err != nil {
				return err
			}
			return shard.scan(lower, upper, fn)
		}
		c.Server.ConsumerWorkers = func(id catalog.ObjectID) uint64 { return uint64(id) - 9 }
		return c
	}
	want := "'public' | 'w' | 'public' | 'jobs' | '#' | 4 | INTERVAL 10000000 µs | 3 | INTERVAL 1000000 µs | INTERVAL 60000000 µs | NULL | 1048576 | 2 | 1 | 2 | INTERVAL 3000000 µs | 1 | 1 | 1 | 7 | 2 | 'ACTIVE' | NULL"
	for _, tn := range []string{"", "acme"} {
		if got := read(t, systemviews.Consumers, ctx(tn)); !slices.Equal(got, []string{want}) {
			t.Errorf("system.consumers with the tenant %q = %q, want %q", tn, got, want)
		}
	}
	tenants := []string{
		"'public' | 'w' | NULL | 1 | 2 | INTERVAL 3000000 µs | 1 | 0 | 0",
		"'public' | 'w' | 'acme' | 0 | 0 | NULL | 0 | 1 | 7",
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("")); !slices.Equal(got, tenants) {
		t.Errorf("system.consumer_tenants = %q, want %q", got, tenants)
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("acme")); !slices.Equal(got, tenants[1:]) {
		t.Errorf("system.consumer_tenants of acme = %q, want %q", got, tenants[1:])
	}
	at := now.Add(-2 * time.Second).UnixMicro()
	inflight := []string{
		fmt.Sprintf("'public' | 'w' | UUID '00000000-0000-0000-0000-000000000001' | 1 | NULL | 'k' | 1 | TIMESTAMP %d µs | TIMESTAMP %d µs | 'INFLIGHT'", at, at+10_000_000),
		fmt.Sprintf("'public' | 'w' | UUID '00000000-0000-0000-0000-000000000002' | 3 | NULL | NULL | 2 | TIMESTAMP %d µs | TIMESTAMP %d µs | 'RETRY_WAITING'", at, at+60_000_000),
	}
	if got := read(t, systemviews.Inflight, ctx("")); !slices.Equal(got, inflight) {
		t.Errorf("system.inflight = %q, want %q", got, inflight)
	}
	if got := read(t, systemviews.Inflight, ctx("acme")); len(got) != 0 {
		t.Errorf("system.inflight of acme = %q, want no row", got)
	}
}
