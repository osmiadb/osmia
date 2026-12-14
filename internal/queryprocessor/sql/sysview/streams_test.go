package sysview

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// events is what a shard holds of the events of one tenant of a Stream:
// visible events of visibleBytes, the oldest of which became visible at
// oldest, unmatched of them that no Consumer took, the oldest of which
// became visible at oldestUnmatched, and scheduled events of
// scheduledBytes, the next of which becomes visible at next.
type events struct {
	visible, visibleBytes     uint64
	oldest                    int64
	unmatched                 uint64
	oldestUnmatched           int64
	scheduled, scheduledBytes uint64
	next                      int64
}

// putTenant writes the keys of the events e of the tenant kt of the Stream
// id on the shard of s, with pos the lowest position of its events.
func putTenant(s *state, id catalog.ObjectID, kt keyspace.Tenant, pos uint64, e events) error {
	part, err := keyspace.EncodeStreamTenantPart(kt)
	if err != nil {
		return err
	}
	stats := keyspace.StreamTenantStats{
		VisibleCount: e.visible, VisibleBytes: e.visibleBytes,
		ScheduledCount: e.scheduled, ScheduledBytes: e.scheduledBytes, MinLivePos: pos, UnmatchedCount: e.unmatched,
	}
	if e.unmatched > 0 {
		key, err := keyspace.StreamUnmatchedKey(uint64(id), kt, e.oldestUnmatched, pos+3)
		if err != nil {
			return err
		}
		s.Put(key, nil)
		s.Put(keyspace.StreamShardUnmatchedKey(uint64(id), e.oldestUnmatched, pos+3), part)
	}
	if e.visible > 0 {
		stats.OldestVisibleAt, stats.OldestVisibleSeq = e.oldest, pos+1
		s.Put(keyspace.StreamShardAgeKey(uint64(id), e.oldest, pos+1), part)
	}
	if e.scheduled > 0 {
		stats.NextScheduledAt, stats.NextScheduledSeq = e.next, pos+2
		s.Put(keyspace.StreamShardSchedKey(uint64(id), e.next, pos+2), part)
	}
	s.Put(keyspace.StreamShardMinPosKey(uint64(id), pos, keyspace.StreamOwnerTenant), part)
	key, err := keyspace.StreamTenantStatsKey(uint64(id), kt)
	if err != nil {
		return err
	}
	s.Put(key, keyspace.EncodeStreamTenantStats(stats))
	return nil
}

// putShard writes the counts of the events e of the Stream id on the shard
// of s.
func putShard(s *state, id catalog.ObjectID, e events) {
	s.Put(keyspace.StreamShardStatsKey(uint64(id)), keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{
		NextSeq: e.visible + e.scheduled + 1, VisibleCount: e.visible, VisibleBytes: e.visibleBytes,
		ScheduledCount: e.scheduled, ScheduledBytes: e.scheduledBytes, UnmatchedCount: e.unmatched,
	}))
}

// system.stream_stats sums the counts of the shards that SystemLookup reads, and
// its utilization_pct is that of the shard closest to max_size, which
// bounds each shard. event_count and size_bytes count the visible and the
// scheduled events, and scheduled_event_count the scheduled ones, the next
// of which on any shard gives next_scheduled_at. unmatched_count sums the
// visible events that no Consumer took, and the oldest of them on any shard
// gives the age, at the time of the statement: not the oldest visible
// event, which a Consumer took.
func TestSystemStreamStatsSumsTheShards(t *testing.T) {
	meta, shard0, shard1 := newState(), newState(), newState()
	def := catalog.NewStream(10)
	def.Retention, def.HasMaxSize, def.MaxSizeBytes = catalog.RetentionWorkQueue, true, 1<<20
	meta.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	meta.object(t, catalog.PublicID, "jobs", def)
	now := time.Unix(1000, 0)
	none := events{
		visible: 2, visibleBytes: 1<<18 - 1<<10, oldest: now.Add(-3 * time.Second).UnixMicro(),
		unmatched: 1, oldestUnmatched: now.Add(-2 * time.Second).UnixMicro(),
		scheduled: 1, scheduledBytes: 1 << 10, next: now.Add(5 * time.Second).UnixMicro(),
	}
	acme := events{
		visible: 3, visibleBytes: 1<<19 - 1<<11, oldest: now.Add(-time.Second).UnixMicro(),
		unmatched: 2, oldestUnmatched: now.Add(-time.Second).UnixMicro(),
		scheduled: 2, scheduledBytes: 1 << 11, next: now.Add(2 * time.Second).UnixMicro(),
	}
	putShard(shard0, def.ID, none)
	if err := putTenant(shard0, def.ID, keyspace.NoTenant(), 0, none); err != nil {
		t.Fatal(err)
	}
	putShard(shard1, def.ID, acme)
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
	if r.UnmatchedCount.AsUint64() != 3 || r.OldestUnmatchedAge.AsInterval().Micros() != 2_000_000 {
		t.Errorf("system.stream_stats gives %v unmatched events, the oldest %v old, want 3, the oldest 2 s old", literal(t, r.UnmatchedCount), literal(t, r.OldestUnmatchedAge))
	}
	if r.ScheduledEventCount.AsUint64() != 3 || r.NextScheduledAt.IsNull() || r.NextScheduledAt.AsTimestamp().Micros() != acme.next {
		t.Errorf("system.stream_stats gives %v scheduled events, the next at %v, want 3, the next at %d", literal(t, r.ScheduledEventCount), literal(t, r.NextScheduledAt), acme.next)
	}
}

// system.stream_tenants has a row for each tenant with events, visible or
// scheduled, in a CROSS TENANT query: one row, also when a Consumer holds
// positions of the tenant, with its tenant type, and no row for the events
// with no tenant. A tenant with scheduled events alone has no unmatched
// event and no age, and a tenant with no scheduled event has a
// next_scheduled_at of NULL. A Query with a tenant sees the row of its
// tenant alone.
func TestSystemStreamTenantsCountsTheScheduledEvents(t *testing.T) {
	s := newState()
	def := catalog.NewStream(10)
	def.Retention = catalog.RetentionWorkQueue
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
			unmatched: 1, oldestUnmatched: now.Add(-time.Second).UnixMicro(),
			scheduled: 1, scheduledBytes: 20, next: now.Add(time.Second).UnixMicro(),
		}},
		{keyspace.ForTenant(typestest.TenantTypeID, "a"), events{
			visible: 2, visibleBytes: 30, oldest: now.Add(-2 * time.Second).UnixMicro(),
			unmatched: 1, oldestUnmatched: now.Add(-1500 * time.Millisecond).UnixMicro(),
		}},
		{keyspace.ForTenant(typestest.TenantTypeID, "b"), events{scheduled: 3, scheduledBytes: 40, next: now.Add(4 * time.Second).UnixMicro()}},
	}
	for i, tn := range tenants {
		if err := putTenant(s, def.ID, tn.kt, uint64(i*10), tn.e); err != nil {
			t.Fatal(err)
		}
	}
	held, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant(typestest.TenantTypeID, "a"))
	if err != nil {
		t.Fatal(err)
	}
	s.Put(keyspace.StreamShardMinPosKey(uint64(def.ID), 5, keyspace.StreamOwnerConsumer(77)), held)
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
		events, scheduled, unmatched uint64
		next                         int64
		age                          int64
	}{
		"a": {2, 0, 1, 0, 1_500_000},
		"b": {3, 3, 0, tenants[2].e.next, 0},
	} {
		r := all[name]
		if r.EventCount.AsUint64() != want.events || r.ScheduledEventCount.AsUint64() != want.scheduled || r.UnmatchedCount.AsUint64() != want.unmatched {
			t.Errorf("the row of %s has %v events, %v scheduled, and %v unmatched, want %d, %d, and %d", name, literal(t, r.EventCount), literal(t, r.ScheduledEventCount), literal(t, r.UnmatchedCount), want.events, want.scheduled, want.unmatched)
		}
		if want.scheduled == 0 && !r.NextScheduledAt.IsNull() || want.scheduled > 0 && (r.NextScheduledAt.IsNull() || r.NextScheduledAt.AsTimestamp().Micros() != want.next) {
			t.Errorf("the row of %s has a next_scheduled_at of %v, want %d, or NULL with no scheduled event", name, literal(t, r.NextScheduledAt), want.next)
		}
		if want.unmatched == 0 && !r.OldestUnmatchedAge.IsNull() || want.unmatched > 0 && (r.OldestUnmatchedAge.IsNull() || r.OldestUnmatchedAge.AsInterval().Micros() != want.age) {
			t.Errorf("the row of %s has an oldest_unmatched_age of %v, want %d µs, or NULL with no unmatched event", name, literal(t, r.OldestUnmatchedAge), want.age)
		}
	}
	if one := readAs("b"); len(one) != 1 || one["b"].ScheduledEventCount.AsUint64() != 3 {
		t.Errorf("the tenant b sees the rows %v of system.stream_tenants, want its own row alone", one)
	}
}
