package sysview

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func putEventShard(t *testing.T, s *state, id catalog.ObjectID, count, size uint64) {
	t.Helper()
	if err := s.Put(eventkey.EventShardStatsKey(id), eventkey.EncodeEventShardStats(eventkey.EventShardStats{
		NextSeq: ids.StreamSeq(count + 1),
		Count:   count,
		Bytes:   size,
	})); err != nil {
		t.Fatal(err)
	}
}

func putEventTenant(t *testing.T, s *state, id catalog.ObjectID, kt keyspace.Tenant, pos uint64, count, size uint64) {
	t.Helper()
	mp, err := eventkey.EventShardMinPosKey(id, ids.StreamPos(pos), kt)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(mp, nil); err != nil {
		t.Fatal(err)
	}
	tk, err := eventkey.EventTenantStatsKey(id, kt)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(tk, eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{
		Count:           count,
		Bytes:           size,
		OldestEmittedAt: 1000,
		OldestSeq:       ids.StreamSeq(pos + 1),
		MinLivePos:      ids.StreamPos(pos),
	})); err != nil {
		t.Fatal(err)
	}
}

func TestSystemEventStatsSumsTheShards(t *testing.T) {
	meta, shard0, shard1 := newState(), newState(), newState()
	ev := catalog.NewEvent(21)
	ev.MaxSize = opt.Some[uint64](1 << 20)
	evNoLim := catalog.NewEvent(22)
	meta.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	meta.object(t, catalog.PublicID, "orders", ev)
	meta.object(t, catalog.PublicID, "audit", evNoLim)

	putEventShard(t, shard0, ev.ID, 2, 1<<18)
	putEventShard(t, shard1, ev.ID, 3, 1<<19)
	putEventShard(t, shard0, evNoLim.ID, 5, 500)

	c := meta.context(t, "")
	c.SystemLookup = func(_ *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		if err := shard0.scan(lower, upper, fn); err != nil {
			return err
		}
		return shard1.scan(lower, upper, fn)
	}
	rows := map[string]systemviews.EventStatsRow[types.Value]{}
	if err := readEventStats(c, func(row systemviews.EventStatsRow[types.Value]) error {
		rows[row.EventName.AsString()] = row
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}
	orders := rows["orders"]
	if orders.Scope.AsString() != scopeGlobal || orders.EventCount.AsUint64() != 5 || orders.SizeBytes.AsUint64() != (1<<18)+(1<<19) {
		t.Fatalf("orders row = %+v", orders)
	}
	if orders.UtilizationPct.IsNull() || orders.UtilizationPct.AsFloat64() != 50 {
		t.Fatalf("orders utilization_pct = %v, want 50 (max shard 512KiB / 1MiB)", orders.UtilizationPct)
	}
	audit := rows["audit"]
	if !audit.UtilizationPct.IsNull() || audit.EventCount.AsUint64() != 5 || audit.SizeBytes.AsUint64() != 500 {
		t.Fatalf("audit row = %+v", audit)
	}
}

func TestSystemEventTenantsReadsByMinPos(t *testing.T) {
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)

	ev := catalog.NewEvent(30)
	ev.Columns = []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String)), Stage: catalog.StagePublic}}
	ev.MaxColumnID = 1
	ev.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typestest.TenantTypeID})
	ev.MaxSizePerTenant = opt.Some[uint64](1 << 20)
	s.object(t, catalog.PublicID, "orders", ev)

	globalEv := catalog.NewEvent(31)
	s.object(t, catalog.PublicID, "global_ev", globalEv)

	putEventTenant(t, s, ev.ID, keyspace.ForTenant(typestest.TenantTypeID, "a"), 0, 2, 1<<18)
	putEventTenant(t, s, ev.ID, keyspace.ForTenant(typestest.TenantTypeID, "b"), 10, 4, 1<<19)
	putEventTenant(t, s, globalEv.ID, keyspace.NoTenant(), 0, 9, 900)

	// Mode 3 returns only tenant-scoped events (global event excluded).
	cAll := s.context(t, "")
	cAll.Mode = catalog.ModeCrossTenant
	gotAll := map[string]systemviews.EventTenantsRow[types.Value]{}
	if err := readEventTenants(cAll, func(row systemviews.EventTenantsRow[types.Value]) error {
		gotAll[row.Tenant.AsString()] = row
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotAll) != 2 {
		t.Fatalf("mode 3 got %d rows, want 2: %+v", len(gotAll), gotAll)
	}
	if r := gotAll["a"]; r.EventCount.AsUint64() != 2 || r.SizeBytes.AsUint64() != 1<<18 || r.UtilizationPct.AsFloat64() != 25 {
		t.Fatalf("tenant a = %+v", r)
	}
	if r := gotAll["b"]; r.EventCount.AsUint64() != 4 || r.SizeBytes.AsUint64() != 1<<19 || r.UtilizationPct.AsFloat64() != 50 {
		t.Fatalf("tenant b = %+v", r)
	}

	// Mode 1 returns only the requested tenant.
	cOne := s.context(t, "b")
	var gotOne []systemviews.EventTenantsRow[types.Value]
	if err := readEventTenants(cOne, func(row systemviews.EventTenantsRow[types.Value]) error {
		gotOne = append(gotOne, row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotOne) != 1 || gotOne[0].Tenant.AsString() != "b" || gotOne[0].EventCount.AsUint64() != 4 {
		t.Fatalf("mode 1 got %+v, want tenant b only", gotOne)
	}
}
