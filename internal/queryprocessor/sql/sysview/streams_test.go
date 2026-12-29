package sysview

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// events is what a shard holds of the events of one tenant of a Stream:
// visible events of visibleBytes, the oldest of which became visible at
// oldest, and scheduled events of scheduledBytes, the next of which becomes
// visible at next.
type events struct {
	visible, visibleBytes     uint64
	oldest                    int64
	scheduled, scheduledBytes uint64
	next                      int64
}

// putTenant writes the keys of the events e of the tenant kt of the Stream
// id on the shard of s, with pos the lowest position of its events.
func putTenant(s *state, id catalog.ObjectID, kt keyspace.Tenant, pos uint64, e events) error {
	part, err := streamkey.EncodeStreamTenantPart(kt)
	if err != nil {
		return err
	}
	stats := streamkey.StreamTenantStats{
		VisibleCount: e.visible, VisibleBytes: e.visibleBytes,
		ScheduledCount: e.scheduled, ScheduledBytes: e.scheduledBytes, MinLivePos: ids.StreamPos(pos),
	}
	if e.visible > 0 {
		stats.OldestVisibleAt, stats.OldestVisibleSeq = ids.EpochMicros(e.oldest), ids.StreamSeq(pos+1)
		if err := s.Put(streamkey.StreamShardAgeKey(id, ids.EpochMicros(e.oldest), ids.StreamSeq(pos+1)), part); err != nil {
			return err
		}
	}
	if e.scheduled > 0 {
		stats.NextScheduledAt, stats.NextScheduledSeq = ids.EpochMicros(e.next), ids.StreamSeq(pos+2)
		if err := s.Put(streamkey.StreamShardSchedKey(id, ids.EpochMicros(e.next), ids.StreamSeq(pos+2)), part); err != nil {
			return err
		}
	}
	if err := s.Put(streamkey.StreamShardMinPosKey(id, ids.StreamPos(pos), streamkey.StreamOwnerTenant), part); err != nil {
		return err
	}
	key, err := streamkey.StreamTenantStatsKey(id, kt)
	if err != nil {
		return err
	}
	return s.Put(key, streamkey.EncodeStreamTenantStats(stats))
}

// putShard writes the counts of the events e of the Stream id on the shard
// of s.
func putShard(t *testing.T, s *state, id catalog.ObjectID, e events) {
	t.Helper()
	if err := s.Put(streamkey.StreamShardStatsKey(id), streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{
		NextSeq: ids.StreamSeq(e.visible + e.scheduled + 1), VisibleCount: e.visible, VisibleBytes: e.visibleBytes,
		ScheduledCount: e.scheduled, ScheduledBytes: e.scheduledBytes,
	})); err != nil {
		t.Fatal(err)
	}
}

// system.stream_stats sums the counts of the shards that SystemLookup reads, and
// its utilization_pct is that of the shard closest to max_bytes, which
// bounds each shard. event_count and size_bytes count the visible and the
// scheduled events, and scheduled_event_count the scheduled ones, the next
// of which on any shard gives next_scheduled_at.
func TestSystemStreamStatsSumsTheShards(t *testing.T) {
	meta, shard0, shard1 := newState(), newState(), newState()
	def := catalog.NewStream(10)
	def.MaxSize = opt.Some[uint64](1 << 20)
	meta.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	meta.object(t, catalog.PublicID, "jobs", def)
	now := time.Unix(1000, 0)
	none := events{
		visible: 2, visibleBytes: 1<<18 - 1<<10, oldest: now.Add(-3 * time.Second).UnixMicro(),
		scheduled: 1, scheduledBytes: 1 << 10, next: now.Add(5 * time.Second).UnixMicro(),
	}
	acme := events{
		visible: 3, visibleBytes: 1<<19 - 1<<11, oldest: now.Add(-time.Second).UnixMicro(),
		scheduled: 2, scheduledBytes: 1 << 11, next: now.Add(2 * time.Second).UnixMicro(),
	}
	putShard(t, shard0, def.ID, none)
	if err := putTenant(shard0, def.ID, keyspace.NoTenant(), 0, none); err != nil {
		t.Fatal(err)
	}
	putShard(t, shard1, def.ID, acme)
	if err := putTenant(shard1, def.ID, keyspace.ForTenant(typestest.TenantTypeID, "acme"), 0, acme); err != nil {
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
	var rows []systemviews.StreamStatsRow[types.Value]
	err := readStreamStats(c, func(row systemviews.StreamStatsRow[types.Value]) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("system.stream_stats has %d rows, want 1", len(rows))
	}
	r := rows[0]
	if r.EventCount.AsUint64() != 8 || r.SizeBytes.AsUint64() != 1<<18+1<<19 || r.UtilizationPct.AsFloat64() != 50 {
		t.Errorf("system.stream_stats gives %v events of %v bytes and a use of %v%%, want 8 events of %d bytes and a use of 50%%", literal(t, r.EventCount), literal(t, r.SizeBytes), literal(t, r.UtilizationPct), 1<<18+1<<19)
	}
	if r.Scope.AsString() != "GLOBAL" {
		t.Errorf("system.stream_stats gives the scope %v, want 'GLOBAL'", literal(t, r.Scope))
	}
	if r.ScheduledEventCount.AsUint64() != 3 || r.NextScheduledAt.IsNull() || r.NextScheduledAt.AsTimestamp().Micros() != acme.next {
		t.Errorf("system.stream_stats gives %v scheduled events, the next at %v, want 3, the next at %d", literal(t, r.ScheduledEventCount), literal(t, r.NextScheduledAt), acme.next)
	}
}

// system.stream_tenants has a row for each tenant with events, visible or
// scheduled, in a CROSS TENANT query: one row, also when a Consumer holds
// positions of the tenant, with its tenant type, and no row for the events
// with no tenant. A tenant with no scheduled event has a next_scheduled_at
// of NULL. A Query with a tenant sees the row of its
// tenant alone.
func TestSystemStreamTenantsCountsTheScheduledEvents(t *testing.T) {
	s := newState()
	def := catalog.NewStream(10)
	def.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}},
			MaxColumnID:  1,
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.object(t, catalog.PublicID, "jobs", def)
	s.tenantType(t)
	now := time.Unix(1000, 0)
	tenants := []struct {
		kt keyspace.Tenant
		e  events
	}{
		{keyspace.NoTenant(), events{
			visible: 1, visibleBytes: 10, oldest: now.Add(-time.Second).UnixMicro(),
			scheduled: 1, scheduledBytes: 20, next: now.Add(time.Second).UnixMicro(),
		}},
		{keyspace.ForTenant(typestest.TenantTypeID, "a"), events{
			visible: 2, visibleBytes: 30, oldest: now.Add(-2 * time.Second).UnixMicro(),
		}},
		{keyspace.ForTenant(typestest.TenantTypeID, "b"), events{scheduled: 3, scheduledBytes: 40, next: now.Add(4 * time.Second).UnixMicro()}},
	}
	for i, tn := range tenants {
		if err := putTenant(s, def.ID, tn.kt, uint64(i*10), tn.e); err != nil {
			t.Fatal(err)
		}
	}
	held, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(typestest.TenantTypeID, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(streamkey.StreamShardMinPosKey(def.ID, 5, streamkey.StreamOwnerConsumer(77)), held); err != nil {
		t.Fatal(err)
	}
	readAs := func(tn string) map[string]systemviews.StreamTenantsRow[types.Value] {
		t.Helper()
		c := s.context(t, tn)
		if tn == "" {
			c = s.crossContext(t)
		}
		c.Now = now
		got := map[string]systemviews.StreamTenantsRow[types.Value]{}
		err := readStreamTenants(c, func(row systemviews.StreamTenantsRow[types.Value]) error {
			if row.TenantType.AsString() != "public.tk_string" {
				t.Errorf("a row of system.stream_tenants has the tenant type %v, want 'public.tk_string'", literal(t, row.TenantType))
			}
			name := row.Tenant.AsString()
			if _, dup := got[name]; dup {
				t.Errorf("system.stream_tenants has two rows of the tenant %s", name)
			}
			got[name] = row
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	all := readAs("")
	if len(all) != 2 {
		t.Fatalf("system.stream_tenants has the rows %v, want one for each of the 2 tenants with events", all)
	}
	for name, want := range map[string]struct {
		events, scheduled uint64
		next              int64
	}{
		"a": {2, 0, 0},
		"b": {3, 3, tenants[2].e.next},
	} {
		r := all[name]
		if r.EventCount.AsUint64() != want.events || r.ScheduledEventCount.AsUint64() != want.scheduled {
			t.Errorf("the row of %s has %v events and %v scheduled, want %d and %d", name, literal(t, r.EventCount), literal(t, r.ScheduledEventCount), want.events, want.scheduled)
		}
		if want.scheduled == 0 && !r.NextScheduledAt.IsNull() || want.scheduled > 0 && (r.NextScheduledAt.IsNull() || r.NextScheduledAt.AsTimestamp().Micros() != want.next) {
			t.Errorf("the row of %s has a next_scheduled_at of %v, want %d, or NULL with no scheduled event", name, literal(t, r.NextScheduledAt), want.next)
		}
	}
	if one := readAs("b"); len(one) != 1 || one["b"].ScheduledEventCount.AsUint64() != 3 {
		t.Errorf("the tenant b sees the rows %v of system.stream_tenants, want its own row alone", one)
	}
}
