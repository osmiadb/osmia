package sysview

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// consumerViews writes the catalog of the Stream jobs and of its Consumer
// w to s, and the state of w on two shards at the time now: s holds the
// events with no tenant and the tenant acme, and shard holds the counts of
// w on a second shard. With no tenant, w has an event waiting behind the
// ordering key of an event in delivery, and an event waiting for a
// redelivery. For acme, it has an event in delivery, and an event in its
// DLQ, whose bytes it holds.
func consumerViews(t *testing.T, s, shard *state, now time.Time) {
	t.Helper()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	stream := catalog.NewStream(10)
	s.object(t, catalog.PublicID, "jobs", stream)
	w := &catalog.Consumer{
		ID: 11, Stream: 10, StreamSchema: "public", StreamName: "jobs", Filter: "#", StartAt: catalog.StartLatest, MaxInflightPerTenant: 4,
		AckWaitMicros: 10_000_000, MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 60_000_000,
		HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 20,
	}
	s.object(t, catalog.PublicID, "w", w)
	s.tenantType(t)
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
	stats(none, keyspace.ConsumerTenantStats{InStream: keyspace.ConsumerBandCounts{PendingCount: 1, DeliveringCount: 1, RetryWaitingCount: 1, BlockedKeyCount: 1, OldestPendingAt: now.Add(-3 * time.Second).UnixMicro()}})
	stats(acme, keyspace.ConsumerTenantStats{InStream: keyspace.ConsumerBandCounts{DeliveringCount: 1}, DLQCount: 1, DLQBytes: 7, OldestDLQAt: now.UnixMicro()})
	delivered := now.Add(-2 * time.Second).UnixMicro()
	for i, f := range []keyspace.ConsumerInflight{
		{Event: keyspace.ConsumerEvent{Seq: 1, HasOrderingKey: true, OrderingKey: "k"}, State: keyspace.StateDelivering, DeliveredAt: delivered, DueAt: delivered + 10_000_000, DeliverCount: 1},
		{Event: keyspace.ConsumerEvent{Seq: 3}, DeliveredAt: delivered, DueAt: delivered + 60_000_000, State: keyspace.StateRetryWaiting, DeliverCount: 2},
	} {
		key, err := keyspace.ConsumerInflightKey(11, none, [16]byte{15: byte(i + 1)})
		if err != nil {
			t.Fatal(err)
		}
		s.Put(key, keyspace.EncodeConsumerInflight(f))
	}
	key, err = keyspace.ConsumerInflightKey(11, acme, [16]byte{15: 3})
	if err != nil {
		t.Fatal(err)
	}
	s.Put(key, keyspace.EncodeConsumerInflight(keyspace.ConsumerInflight{State: keyspace.StateDelivering, Event: keyspace.ConsumerEvent{Seq: 4}, DeliveredAt: delivered, DueAt: delivered + 10_000_000, DeliverCount: 1}))
	s.Put(keyspace.ConsumerShardMetaKey(11), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardInProcessCount: 2, DroppedUnconsumedCount: 1}))
	shard.Put(keyspace.ConsumerShardMetaKey(11), keyspace.EncodeConsumerShardMeta(keyspace.ConsumerShardMeta{ShardInProcessCount: 1, ShardDLQCount: 1, ShardDLQBytes: 7, DLQDroppedCount: 2}))
}

// system.consumers has the settings of each Consumer. system.consumer_stats
// sums the counts of the shards that SystemLookup reads, and the counts of
// the tenants, with the number of the workers that the server gives.
// system.consumer_tenants has a row for each tenant with events that the
// Consumer has not finished in a CROSS TENANT query, with no row for the
// events with no tenant, and system.inflight a row for each event in
// process. A Query with a tenant sees the rows of its tenant alone in the
// views per tenant, and a Query without one the events with no tenant
// alone in system.inflight.
func TestTheConsumerViewsReadTheStateOfEachShard(t *testing.T) {
	s, shard := newState(), newState()
	now := time.Unix(1000, 0)
	consumerViews(t, s, shard, now)
	ctx := func(tn string) *Context {
		var c *Context
		if tn == "*" {
			c = s.crossContext(t)
		} else {
			c = s.context(t, tn)
		}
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
	want := "'public' | 'w' | 'public' | 'jobs' | '#' | 4 | INTERVAL 10000000 µs | 3 | INTERVAL 1000000 µs | INTERVAL 60000000 µs | NULL | 1048576"
	if got := read(t, systemviews.Consumers, ctx("")); !slices.Equal(got, []string{want}) {
		t.Errorf("system.consumers = %q, want %q", got, want)
	}
	stats := "'public' | 'w' | 'public' | 'jobs' | 'ACTIVE' | NULL | 2 | 1 | 3 | INTERVAL 3000000 µs | 1 | 1 | 1 | 7 | 2"
	if got := read(t, systemviews.ConsumerStats, ctx("")); !slices.Equal(got, []string{stats}) {
		t.Errorf("system.consumer_stats = %q, want %q", got, stats)
	}
	tenants := []string{
		"'public' | 'w' | 'public.tk_string' | 'acme' | 0 | 1 | NULL | 0 | 1 | 7",
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("*")); !slices.Equal(got, tenants) {
		t.Errorf("system.consumer_tenants = %q, want %q", got, tenants)
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("acme")); !slices.Equal(got, tenants) {
		t.Errorf("system.consumer_tenants of acme = %q, want %q", got, tenants)
	}
	at := now.Add(-2 * time.Second).UnixMicro()
	inflight := []string{
		fmt.Sprintf("'public' | 'w' | UUID '00000000-0000-0000-0000-000000000001' | 1 | NULL | 'k' | 1 | TIMESTAMP %d µs | TIMESTAMP %d µs | 'INFLIGHT'", at, at+10_000_000),
		fmt.Sprintf("'public' | 'w' | UUID '00000000-0000-0000-0000-000000000002' | 3 | NULL | NULL | 2 | TIMESTAMP %d µs | TIMESTAMP %d µs | 'RETRY_WAITING'", at, at+60_000_000),
	}
	acme := fmt.Sprintf("'public' | 'w' | UUID '00000000-0000-0000-0000-000000000003' | 4 | 'acme' | NULL | 1 | TIMESTAMP %d µs | TIMESTAMP %d µs | 'INFLIGHT'", at, at+10_000_000)
	for tn, want := range map[string][]string{"": inflight, "acme": {acme}, "*": append(slices.Clone(inflight), acme)} {
		if got := read(t, systemviews.Inflight, ctx(tn)); !slices.Equal(got, want) {
			t.Errorf("system.inflight with the tenant %q = %q, want %q", tn, got, want)
		}
	}
	if got := read(t, systemviews.Inflight, ctx("other")); len(got) != 0 {
		t.Errorf("system.inflight of another tenant = %q, want no row", got)
	}
	otherType := ctx("acme")
	var err error
	if otherType.Tenant, err = tenant.Parse(typestest.TenantTypeID+1, "acme", "the tenant ID"); err != nil {
		t.Fatal(err)
	}
	if got := read(t, systemviews.Inflight, otherType); len(got) != 0 {
		t.Errorf("system.inflight of the tenant acme of another tenant type = %q, want no row", got)
	}
}
