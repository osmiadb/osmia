package sysview

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// consumerViews writes the catalog of the Stream jobs and of its Consumer
// w to s, and the state of w on two shards at the time now: s holds the
// events with no tenant and the tenant acme, and shard holds the counts of
// w on a second shard. With no tenant, w has an event waiting behind the
// ordering key of an event in delivery, and an event waiting for a
// redelivery. For acme, it has an event in delivery, a deferred event whose
// bytes it holds, and an event in its DLQ.
func consumerViews(t *testing.T, s, shard *state, now time.Time) {
	t.Helper()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	stream := catalog.NewStream(10)
	stream.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}},
			MaxColumnID:  1,
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	s.object(t, catalog.PublicID, "jobs", stream)
	w := &catalog.Consumer{
		ID: 11, Stream: 10, StreamSchema: "public", StreamName: "jobs", Start: catalog.StartLatest{},
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 10_000_000, MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000,
			DeadLetterMaxSize: opt.Some[uint64](1 << 20),
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](4), DeadLetterMaxSizePerTenant: opt.Some[uint64](2 << 20)},
	}
	s.object(t, catalog.PublicID, "w", w)
	s.tenantType(t)
	none, acme := keyspace.NoTenant(), keyspace.ForTenant(typestest.TenantTypeID, "acme")
	for _, o := range []struct {
		kt    keyspace.Tenant
		pos   uint64
		owner streamkey.StreamOwner
	}{{none, 1, streamkey.StreamOwnerTenant}, {acme, 2, streamkey.StreamOwnerConsumer(11)}} {
		part, err := streamkey.EncodeStreamTenantPart(o.kt)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(streamkey.StreamShardMinPosKey(10, ids.StreamPos(o.pos), o.owner), part); err != nil {
			t.Fatal(err)
		}
	}
	key, err := streamkey.StreamTenantStatsKey(10, none)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(key, streamkey.EncodeStreamTenantStats(streamkey.StreamTenantStats{VisibleCount: 3, MinLivePos: 1})); err != nil {
		t.Fatal(err)
	}
	stats := func(kt keyspace.Tenant, st consumerkey.ConsumerTenantStats) {
		key, err := consumerkey.ConsumerTenantStatsKey(11, kt)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(key, consumerkey.EncodeConsumerTenantStats(st)); err != nil {
			t.Fatal(err)
		}
	}
	stats(none, consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{PendingCount: 1, DeliveringCount: 1, RetryWaitingCount: 1, BlockedKeyCount: 1, OldestPendingAt: ids.EpochMicros(now.Add(-3 * time.Second).UnixMicro())}})
	stats(acme, consumerkey.ConsumerTenantStats{
		InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 1}, OutOfStream: consumerkey.ConsumerBandCounts{DeferredCount: 1},
		DLQCount: 1, DLQBytes: 7, OldestDLQAt: ids.EpochMicros(now.UnixMicro()), InStreamRedrivenBytes: 5, OutOfStreamBytes: 3,
	})
	if err := s.Put(consumerkey.ConsumerShardMetaKey(11), consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardInProcessCount: 2, DroppedUnconsumedCount: 1})); err != nil {
		t.Fatal(err)
	}
	if err := shard.Put(consumerkey.ConsumerShardMetaKey(11), consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardInProcessCount: 2, ShardDLQCount: 1, ShardDLQBytes: 7, DLQDroppedCount: 2,
		ShardInStreamRedrivenBytes: 5, ShardOutOfStreamBytes: 3,
	})); err != nil {
		t.Fatal(err)
	}
}

// system.consumers has the settings of each Consumer, with NULL for the one
// of max_inflight_per_tenant and max_inflight that it does not have.
// dead_letter_held_bytes sums the bytes of the DLQ, of the events that came
// back from it in the Stream, and of the events out of the Stream.
// system.consumer_stats sums the counts of the shards that SystemLookup
// reads, and the counts of the tenants, with the number of the workers that
// the server gives, and its inflight_count is the sum of the events in each
// state. system.consumer_tenants has a row for each tenant with events that
// the Consumer has not finished in a CROSS TENANT query, with no row for
// the events with no tenant. A Query with a tenant sees the row of its
// tenant alone.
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
	want := "'public' | 'w' | 'public' | 'jobs' | 4 | NULL | INTERVAL 10000000 µs | 3 | 100 | INTERVAL 1000000 µs | INTERVAL 60000000 µs | NULL | 1048576 | 2097152 | INTERVAL 86400000000 µs | 67108864"
	if got := read(t, systemviews.Consumers, ctx("")); !slices.Equal(got, []string{want}) {
		t.Errorf("system.consumers = %q, want %q", got, want)
	}
	stats := "'public' | 'w' | 'public' | 'jobs' | 'ACTIVE' | NULL | 2 | 1 | 4 | 2 | 1 | 1 | INTERVAL 3000000 µs | 1 | 1 | 1 | 7 | 15 | 2 | 0 | 0"
	if got := read(t, systemviews.ConsumerStats, ctx("")); !slices.Equal(got, []string{stats}) {
		t.Errorf("system.consumer_stats = %q, want %q", got, stats)
	}
	tenants := []string{
		"'public' | 'w' | 'public.tk_string' | 'acme' | 0 | 2 | 1 | 0 | 1 | NULL | 0 | 1 | 7 | 15 | 0 | 0",
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("*")); !slices.Equal(got, tenants) {
		t.Errorf("system.consumer_tenants = %q, want %q", got, tenants)
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("acme")); !slices.Equal(got, tenants) {
		t.Errorf("system.consumer_tenants of acme = %q, want %q", got, tenants)
	}
	if got := read(t, systemviews.ConsumerTenants, ctx("other")); len(got) != 0 {
		t.Errorf("system.consumer_tenants of another tenant = %q, want no row", got)
	}
}

// A paused Consumer is 'PAUSED' in system.consumer_stats, with the time of
// its PAUSE in paused_at. A paused time outside the range of TIMESTAMP
// fails the read.
func TestTheStatsOfAPausedConsumerHaveItsPausedTime(t *testing.T) {
	s, shard := newState(), newState()
	now := time.Unix(1000, 0)
	consumerViews(t, s, shard, now)
	w := &catalog.Consumer{
		ID:                   11,
		Stream:               10,
		StreamSchema:         "public",
		StreamName:           "jobs",
		Start:                catalog.StartLatest{},
		PausedAt:             opt.Some(ids.EpochMicrosOf(now.Add(-time.Minute))),
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 10_000_000, MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000, DeadLetterMaxSize: opt.Some[uint64](1 << 20)},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](4)},
	}
	s.object(t, catalog.PublicID, "w", w)
	c := s.context(t, "")
	c.Now = now
	got := read(t, systemviews.ConsumerStats, c)
	if len(got) != 1 || !strings.HasPrefix(got[0], "'public' | 'w' | 'public' | 'jobs' | 'PAUSED' | TIMESTAMP 940000000 µs | ") {
		t.Errorf("system.consumer_stats of a paused consumer = %q, want PAUSED at its paused time", got)
	}
	w.PausedAt = opt.Some[ids.EpochMicros](math.MaxInt64)
	s.object(t, catalog.PublicID, "w", w)
	if err := Read(systemviews.ConsumerStats, s.context(t, ""), func([]types.Value) error { return nil }); err == nil {
		t.Error("system.consumer_stats of a consumer paused outside the range of TIMESTAMP has no error")
	}
}
