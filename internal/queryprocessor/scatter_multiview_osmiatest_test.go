//go:build osmiatest

package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestMultiViewLimitAndCancelStopsSiblingScans(t *testing.T) {
	e := newMultiEnv(t)
	// Insert 2,500 rows per shard (20,000 total) to span multiple 1,024-key chunks per shard.
	const rowsPerShard = 2500
	byShard := populateMultiItems(e, rowsPerShard)

	// LIMIT 5 stops after the first chunk and cancels sibling shard scans early.
	e.resetCounters()
	got := assertSameQuery(t, e, "CROSS TENANT SELECT tn, id FROM items LIMIT 5")
	if len(got.Rows) != 5 {
		t.Fatalf("LIMIT 5 returned %d rows, want 5", len(got.Rows))
	}
	const maxKeysPerShard = int64(2 * (multiview.ChunkKeys + 1))
	var totalKeys int64
	for _, sh := range e.router.dataShards {
		scanned := sh.keysScanned.Load()
		totalKeys += scanned
		if scanned > maxKeysPerShard {
			t.Errorf("LIMIT 5 scanned %d keys on %s, want at most %d", scanned, sh.id, maxKeysPerShard)
		}
	}
	// At most 2 chunks per shard should be read before sibling cancellation stops them.
	if totalKeys >= int64(len(e.router.dataShards)*rowsPerShard) {
		t.Errorf("LIMIT 5 scanned %d keys across shards, expected early cancellation below %d", totalKeys, len(e.router.dataShards)*rowsPerShard)
	}

	// Cancel context mid-stream inside out.Row and verify clean abort.
	qctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stoppedOut := &cancelAfterRows{limit: 3, cancel: cancel}
	err := e.query.Query(qctx, tenant.Key{}, "CROSS TENANT SELECT tn, id FROM items", nil, stoppedOut)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled mid-stream Query = %v, want context.Canceled", err)
	}
	if stoppedOut.count != 3 {
		t.Errorf("canceled Query delivered %d rows, want 3", stoppedOut.count)
	}

	// Byte-bounded chunk check (> 256 KiB per shard in < 1024 keys).
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE wide (tn tk_string, id INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	pad := strings.Repeat("w", 32<<10)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		var b strings.Builder
		b.WriteString("INSERT INTO wide (id, payload) VALUES ")
		params := make([]types.Value, 0, 12)
		for k := 1; k <= 12; k++ {
			if k > 1 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d, $p%d)", k, k)
			params = append(params, types.StringValue(pad))
		}
		e.execTenant(tn, step(b.String(), params...))
	}
	assertSameQuery(t, e, "CROSS TENANT SELECT tn, id FROM wide")
}

func TestMultiViewLimitStopsSiblingScansAtChunkBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMultiEnv(t)
		const rowsPerShard = 2500
		populateMultiItems(e, rowsPerShard)

		e.resetCounters()
		var waited bool
		out := &queryRows{
			Result: exec.Result{Rows: [][]types.Value{}},
			wait: func() {
				if !waited {
					waited = true
					synctest.Wait()
				}
			},
		}
		if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tn, id FROM items LIMIT 5", nil, out); err != nil {
			t.Fatalf("LIMIT 5 query failed: %v", err)
		}
		if len(out.Rows) != 5 {
			t.Fatalf("LIMIT 5 returned %d rows, want 5", len(out.Rows))
		}
		const maxKeysPerShard = int64(2 * (multiview.ChunkKeys + 1))
		var totalKeys int64
		for _, sh := range e.router.dataShards {
			scanned := sh.keysScanned.Load()
			totalKeys += scanned
			if scanned > maxKeysPerShard {
				t.Errorf("LIMIT 5 scanned %d keys on %s, want at most %d", scanned, sh.id, maxKeysPerShard)
			}
		}
		if totalKeys >= int64(len(e.router.dataShards)*rowsPerShard) {
			t.Errorf("LIMIT 5 scanned %d keys across shards, expected early cancellation below %d", totalKeys, len(e.router.dataShards)*rowsPerShard)
		}
	})
}

func (r *routing) multiView(t *testing.T) *multiview.MultiView {
	t.Helper()
	return r.multiViewWith(t, nil)
}

func (r *routing) multiViewWith(t *testing.T, tweak func(*multiview.OpenConfig)) *multiview.MultiView {
	t.Helper()
	e := r.e
	router := mvRouterAdapter{r: e.router, admission: SlotCounted}
	metaSnap, err := multiview.OpenShardSnapshot(t.Context(), router.Meta())
	if err != nil {
		t.Fatal(err)
	}
	globalSnap, err := multiview.OpenShardSnapshot(t.Context(), router.Global())
	if err != nil {
		metaSnap.CloseView(multiview.ErrQueryEnded)
		t.Fatal(err)
	}
	var dataSnaps []*multiview.ShardSnap
	for _, ds := range router.DataShards() {
		sn, err := multiview.OpenShardSnapshot(t.Context(), ds)
		if err != nil {
			metaSnap.CloseView(multiview.ErrQueryEnded)
			globalSnap.CloseView(multiview.ErrQueryEnded)
			for _, open := range dataSnaps {
				open.CloseView(multiview.ErrQueryEnded)
			}
			t.Fatal(err)
		}
		dataSnaps = append(dataSnaps, sn)
	}
	cfg := multiview.OpenConfig{
		Router:   router,
		Meta:     metaSnap,
		Global:   globalSnap,
		Shared:   nil,
		Data:     dataSnaps,
		Cross:    false,
		Taken:    time.Time{},
		Catalogs: e.catalogs,
		Request:  newRequest(t.Context(), tenant.Key{}),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	mv := multiview.Open(t.Context(), cfg)
	t.Cleanup(func() {
		if err := mv.Close(); err != nil {
			t.Errorf("mv.Close: %v", err)
		}
	})
	return mv
}

func TestMultiViewRoutesRowIdCounterAndRowIdMap(t *testing.T) {
	r := newRouting(t)
	e, sharedID, tenantID, tA, tB, shA, shB := r.e, r.sharedID, r.tenantID, r.tA, r.tB, r.shA, r.shB

	// Seed shared_tbl RowIdCounter and RowIdMap on Shard 0.
	sharedCtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(sharedID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	sharedMapKey, err := tablekey.RowIdMapKey(ids.ObjectID(sharedID), keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, e.router.global, sharedCtrKey, []byte{0x08, 0x01})
	r.put(t, e.router.global, sharedMapKey, []byte("pk-shared-1"))

	// Seed tenant_tbl RowIdCounter and RowIdMap on each tenant's owning Data Shard.
	tACtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA))
	if err != nil {
		t.Fatal(err)
	}
	tAMap1, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 1)
	if err != nil {
		t.Fatal(err)
	}
	tAMap2, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 2)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, shA, tACtrKey, []byte{0x08, 0x02})
	r.put(t, shA, tAMap1, []byte("pk-a-1"))
	r.put(t, shA, tAMap2, []byte("pk-a-2"))

	tBCtrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tB))
	if err != nil {
		t.Fatal(err)
	}
	tBMap1, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tB), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, shB, tBCtrKey, []byte{0x08, 0x01})
	r.put(t, shB, tBMap1, []byte("pk-b-1"))

	mv := r.multiView(t)

	// 1. Shared table Get routes strictly to Shard 0.
	e.resetCounters()
	for _, tc := range []struct {
		key  []byte
		want string
	}{
		{sharedCtrKey, "\x08\x01"},
		{sharedMapKey, "pk-shared-1"},
	} {
		val, found, err := mv.SnapshotLookup(tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("shared Get(%x) = %q (%v), %v, want %q", tc.key, val, found, err, tc.want)
		}
	}
	if e.router.global.getsCalled.Load() != 2 {
		t.Fatalf("global getsCalled = %d, want 2", e.router.global.getsCalled.Load())
	}
	for _, ds := range e.router.dataShards {
		if ds.getsCalled.Load() != 0 {
			t.Fatalf("data shard %s unexpectedly got %d Get calls for shared table", ds.id, ds.getsCalled.Load())
		}
	}

	// 2. TENANT KEY Get routes in O(1) strictly to the single owning Data Shard.
	e.resetCounters()
	val, found, err := mv.SnapshotLookup(tACtrKey)
	if err != nil || !found || string(val) != "\x08\x02" {
		t.Fatalf("tA RowIdCounter Get = %x (%v), %v", val, found, err)
	}
	val, found, err = mv.SnapshotLookup(tAMap2)
	if err != nil || !found || string(val) != "pk-a-2" {
		t.Fatalf("tA RowIdMap Get = %q (%v), %v", val, found, err)
	}
	for _, ds := range e.router.dataShards {
		want := int64(0)
		if ids.ShardID(ds.id) == shA.ID() {
			want = 2
		}
		if ds.getsCalled.Load() != want {
			t.Fatalf("data shard %s getsCalled = %d, want %d", ds.id, ds.getsCalled.Load(), want)
		}
	}

	// 3. Tenant-scoped RowIdCounterSpan, RowIdMapSpan, and RowIdMap sub-range route in O(1) to shA only.
	tACtrSpan, err := tablekey.RowIdCounterSpan(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMapSpan, err := tablekey.RowIdMapSpan(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA).Scope())
	if err != nil {
		t.Fatal(err)
	}
	tAMap3, err := tablekey.RowIdMapKey(ids.ObjectID(tenantID), keyspace.ForTenant(ids.TenantTypeID(r.typeID), tA), 3)
	if err != nil {
		t.Fatal(err)
	}

	for _, sc := range []struct {
		name      string
		lo, hi    []byte
		wantCount int
	}{
		{"RowIdCounterSpan(tA)", tACtrSpan.Start, tACtrSpan.End, 1},
		{"RowIdMapSpan(tA)", tAMapSpan.Start, tAMapSpan.End, 2},
		{"RowIdMap subrange [1, 3)", tAMap1, tAMap3, 2},
	} {
		e.resetCounters()
		count := 0
		if err := mv.SnapshotLookupRange(sc.lo, sc.hi, func(_, _ []byte) error {
			count++
			return nil
		}); err != nil {
			t.Fatalf("%s Scan: %v", sc.name, err)
		}
		if count != sc.wantCount {
			t.Fatalf("%s Scan count = %d, want %d", sc.name, count, sc.wantCount)
		}
		for _, ds := range e.router.dataShards {
			wantScans := int64(0)
			if ids.ShardID(ds.id) == shA.ID() {
				wantScans = 1
			}
			if ds.scansCalled.Load() != wantScans {
				t.Fatalf("%s: shard %s scansCalled = %d, want %d", sc.name, ds.id, ds.scansCalled.Load(), wantScans)
			}
		}
	}

	// 4. Cross-tenant RowIdMapGroupSpan scatters across Data Shards and collects both tenants.
	groupSpan := tablekey.RowIdMapGroupSpan(ids.ObjectID(tenantID))
	var vals []string
	if err := mv.SnapshotLookupRange(groupSpan.Start, groupSpan.End, func(_, v []byte) error {
		vals = append(vals, string(v))
		return nil
	}); err != nil {
		t.Fatalf("RowIdMapGroupSpan Scan: %v", err)
	}
	slices.Sort(vals)
	if !slices.Equal(vals, []string{"pk-a-1", "pk-a-2", "pk-b-1"}) {
		t.Fatalf("RowIdMapGroupSpan values = %v, want [pk-a-1 pk-a-2 pk-b-1]", vals)
	}
}

// The key of the fence of a tenant routes to the Data Shard of the tenant,
// also in a scan of the range of one tenant, forward and in reverse. A scan
// of the fences of a tenant type, or of every tenant, reads every Data Shard
// and not Shard 0. A key of a fence with no tenant has no shard.
func TestMultiViewRoutesTheFencesOfTheTenants(t *testing.T) {
	r := newRouting(t)
	a, b := keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB)
	key := func(tn keyspace.Tenant) []byte {
		k, err := keyspace.TenantFenceKey(tn)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	r.put(t, r.shA, key(a), []byte("fence-a"))
	r.put(t, r.shB, key(b), []byte("fence-b"))
	mv := r.multiView(t)
	global := r.e.router.global
	onlyOn := func(what string, sh *instrumentedShard, calls func(*instrumentedShard) int64) {
		t.Helper()
		for _, s := range append([]*instrumentedShard{global}, r.e.router.dataShards...) {
			want := int64(0)
			if s == sh {
				want = 1
			}
			if got := calls(s); got != want {
				t.Fatalf("%s: shard %s got %d calls, want %d", what, s.id, got, want)
			}
		}
	}
	gets := func(s *instrumentedShard) int64 { return s.getsCalled.Load() }
	scans := func(s *instrumentedShard) int64 { return s.scansCalled.Load() }

	r.e.resetCounters()
	if v, found, err := mv.SnapshotLookup(key(b)); err != nil || !found || string(v) != "fence-b" {
		t.Fatalf("Get of the fence of b = %q, %t, %v", v, found, err)
	}
	onlyOn("Get of the fence of b", r.shB, gets)
	if _, _, err := mv.SnapshotLookup(key(keyspace.NoTenant())); err == nil {
		t.Fatal("Get of a fence with no tenant gave no error")
	}

	one, err := keyspace.TenantFenceSpan(a.Scope())
	if err != nil {
		t.Fatal(err)
	}
	for _, reverse := range []bool{false, true} {
		r.e.resetCounters()
		scan := mv.SnapshotLookupRange
		if reverse {
			scan = mv.SnapshotLookupRangeReverse
		}
		var vals []string
		if err := scan(one.Start, one.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil || !slices.Equal(vals, []string{"fence-a"}) {
			t.Fatalf("scan (reverse %t) of the fence of a gave %v, %v", reverse, vals, err)
		}
		// The test views count the forward scans alone. A reverse scan of
		// another shard finds no fence.
		if !reverse {
			onlyOn("Scan of the fence of a", r.shA, scans)
		}
	}

	typeSpan, err := keyspace.TenantFenceTypeSpan(ids.TenantTypeID(r.typeID))
	if err != nil {
		t.Fatal(err)
	}
	all, err := keyspace.TenantFenceSpan(keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range []keyspace.Span{typeSpan, all} {
		r.e.resetCounters()
		var vals []string
		if err := mv.SnapshotLookupRange(sp.Start, sp.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(vals)
		if !slices.Equal(vals, []string{"fence-a", "fence-b"}) {
			t.Fatalf("Scan of [%x, %x) gave %v, want the fences of a and b", sp.Start, sp.End, vals)
		}
		if global.scansCalled.Load() != 0 {
			t.Fatalf("Scan of [%x, %x) read Shard 0", sp.Start, sp.End)
		}
		for _, s := range r.e.router.dataShards {
			if s.scansCalled.Load() != 1 {
				t.Fatalf("Scan of [%x, %x): shard %s got %d scans, want 1", sp.Start, sp.End, s.id, s.scansCalled.Load())
			}
		}
		if err := mv.SnapshotLookupRangeReverse(sp.Start, sp.End, func(_, _ []byte) error { return nil }); err == nil {
			t.Fatalf("ScanReverse of [%x, %x) across the shards gave no error", sp.Start, sp.End)
		}
	}
}

// The counters of a table without a tenant column are on the Global Shard
// alone. A view whose tables without a tenant column read another snapshot,
// the projection of the SHARED tables, reads their rows there, and their
// counters on the Global Shard, forward and in reverse.
func TestMultiViewReadsTheCountersOfATableWithoutTenantOnTheGlobalShard(t *testing.T) {
	r := newRouting(t)
	none := keyspace.NoTenant()
	auto, err := tablekey.AutoIncrementKey(ids.ObjectID(r.sharedID), 1, none)
	if err != nil {
		t.Fatal(err)
	}
	rowID, err := tablekey.RowIdCounterKey(ids.ObjectID(r.sharedID), none)
	if err != nil {
		t.Fatal(err)
	}
	rowMap, err := tablekey.RowIdMapKey(ids.ObjectID(r.sharedID), none, 1)
	if err != nil {
		t.Fatal(err)
	}
	global := r.e.router.global
	// The Data Shard of b stands for the projection of the SHARED tables.
	projection := r.shB
	r.put(t, global, auto, []byte("auto"))
	r.put(t, global, rowID, []byte("row-id"))
	r.put(t, projection, rowMap, []byte("row-map"))
	mv := r.multiViewWith(t, func(cfg *multiview.OpenConfig) {
		for _, sn := range cfg.Data {
			if sn.ID() == ids.ShardID(projection.id) {
				cfg.Shared = sn
				return
			}
		}
		t.Fatal("no snapshot stands for the projection")
	})
	for _, tc := range []struct {
		key  []byte
		on   *instrumentedShard
		want string
	}{{auto, global, "auto"}, {rowID, global, "row-id"}, {rowMap, projection, "row-map"}} {
		r.e.resetCounters()
		if v, found, err := mv.SnapshotLookup(tc.key); err != nil || !found || string(v) != tc.want {
			t.Fatalf("Get(%x) = %q, %t, %v, want %q", tc.key, v, found, err, tc.want)
		}
		if tc.on.getsCalled.Load() != 1 {
			t.Fatalf("Get(%x) did not read shard %s", tc.key, tc.on.id)
		}
	}
	autoSpan, err := tablekey.AutoIncrementSpan(ids.ObjectID(r.sharedID), 1, none.Scope())
	if err != nil {
		t.Fatal(err)
	}
	rowIDSpan, err := tablekey.RowIdCounterSpan(ids.ObjectID(r.sharedID), none.Scope())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		span keyspace.Span
		want string
	}{{autoSpan, "auto"}, {rowIDSpan, "row-id"}} {
		for i, scan := range []func([]byte, []byte, func(key, value []byte) error) error{mv.SnapshotLookupRange, mv.SnapshotLookupRangeReverse} {
			r.e.resetCounters()
			var vals []string
			if err := scan(tc.span.Start, tc.span.End, func(_, v []byte) error {
				vals = append(vals, string(v))
				return nil
			}); err != nil || !slices.Equal(vals, []string{tc.want}) {
				t.Fatalf("scan %d of [%x, %x) gave %v, %v, want [%s]", i, tc.span.Start, tc.span.End, vals, err, tc.want)
			}
			// The test views count the forward scans alone. A reverse scan
			// of the projection finds no counter.
			if i == 0 && (global.scansCalled.Load() != 1 || projection.scansCalled.Load() != 0) {
				t.Fatalf("scan of [%x, %x): Shard 0 got %d scans and the projection %d, want 1 and 0", tc.span.Start, tc.span.End, global.scansCalled.Load(), projection.scansCalled.Load())
			}
		}
	}
}

// The keys of the events of a Stream route by their tenants: the keys of a
// tenant to the Data Shard of the tenant, and the keys of the events with no
// tenant to Shard 0, also in a scan of the range of one of them. A scan of
// the range of the Stream gathers the keys of Shard 0 and of every Data
// Shard. Each of these shards has its own stream_meta keys, so a scan of
// them gathers the keys of each shard, and a Get of one has no shard.
func TestMultiViewRoutesStreamKeys(t *testing.T) {
	r := newRouting(t)
	key := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	span := func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const stream = 40
	a, b, none := keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB), keyspace.NoTenant()
	global := r.e.router.global
	seqA, timeA, statsA := key(streamkey.StreamBySeqKey(stream, a, 1)), key(streamkey.StreamByEmittedAtKey(stream, a, 5, 1)), key(streamkey.StreamTenantStatsKey(stream, a))
	seqB := key(streamkey.StreamBySeqKey(stream, b, 2))
	seqNone, statsNone := key(streamkey.StreamBySeqKey(stream, none, 1)), key(streamkey.StreamTenantStatsKey(stream, none))
	meta := streamkey.StreamShardStatsKey(stream)
	for _, k := range [][]byte{seqA, timeA, statsA, meta} {
		r.put(t, r.shA, k, []byte("a"))
	}
	for _, k := range [][]byte{seqB, meta} {
		r.put(t, r.shB, k, []byte("b"))
	}
	for _, k := range [][]byte{seqNone, statsNone, meta} {
		r.put(t, global, k, []byte("none"))
	}
	mv := r.multiView(t)

	wantCalls := func(what string, on *instrumentedShard, want int64, calls func(*instrumentedShard) int64) {
		t.Helper()
		for _, sh := range append([]*instrumentedShard{global}, r.e.router.dataShards...) {
			n := int64(0)
			if sh == on {
				n = want
			}
			if got := calls(sh); got != n {
				t.Fatalf("%s: the shard %s got %d calls, want %d", what, sh.id, got, n)
			}
		}
	}
	gets := func(sh *instrumentedShard) int64 { return sh.getsCalled.Load() }
	scans := func(sh *instrumentedShard) int64 { return sh.scansCalled.Load() }

	for _, tc := range []struct {
		name string
		key  []byte
		on   *instrumentedShard
		want string
	}{
		{"an event of a tenant by its sequence number", seqA, r.shA, "a"},
		{"an event of a tenant by its time", timeA, r.shA, "a"},
		{"the counts of a tenant", statsA, r.shA, "a"},
		{"an event of another tenant", seqB, r.shB, "b"},
		{"an event with no tenant", seqNone, global, "none"},
		{"the counts of the events with no tenant", statsNone, global, "none"},
	} {
		r.e.resetCounters()
		val, found, err := mv.SnapshotLookup(tc.key)
		if err != nil || !found || string(val) != tc.want {
			t.Fatalf("Get of %s = %q, %v, %v, want %q", tc.name, val, found, err, tc.want)
		}
		wantCalls("Get of "+tc.name, tc.on, 1, gets)
	}
	if _, _, err := mv.SnapshotLookup(meta); err == nil || !strings.Contains(err.Error(), "belongs to each shard") {
		t.Fatalf("Get of the counts of a shard: the error is %v, want one that it belongs to each shard", err)
	}

	for _, tc := range []struct {
		name string
		span keyspace.Span
		on   *instrumentedShard
		want []string
	}{
		{"the events of a tenant", span(streamkey.StreamEventSpan(stream, a.Scope())), r.shA, []string{"a", "a", "a"}},
		{"the index by sequence number of a tenant", span(streamkey.StreamBySeqSpan(stream, a)), r.shA, []string{"a"}},
		{"the events with no tenant", span(streamkey.StreamEventSpan(stream, none.Scope())), global, []string{"none", "none"}},
		{"the events of the Stream", streamkey.StreamEventGroupSpan(stream), nil, []string{"a", "a", "a", "b", "none", "none"}},
		{"the state of the shards", streamkey.StreamMetaGroupSpan(stream), nil, []string{"a", "b", "none"}},
	} {
		r.e.resetCounters()
		var vals []string
		if err := mv.SnapshotLookupRange(tc.span.Start, tc.span.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		}); err != nil {
			t.Fatalf("Scan of %s: %v", tc.name, err)
		}
		slices.Sort(vals)
		if !slices.Equal(vals, tc.want) {
			t.Fatalf("Scan of %s gave %v, want %v", tc.name, vals, tc.want)
		}
		if tc.on != nil {
			wantCalls("Scan of "+tc.name, tc.on, 1, scans)
		} else if global.scansCalled.Load() == 0 || r.shA.scansCalled.Load() == 0 || r.shB.scansCalled.Load() == 0 {
			t.Fatalf("Scan of %s: Shard 0 and the shards of the tenants got %d, %d, and %d scans, want each", tc.name, global.scansCalled.Load(), r.shA.scansCalled.Load(), r.shB.scansCalled.Load())
		}
	}
	tenantSpan := span(streamkey.StreamEventSpan(stream, a.Scope()))
	var reversed []string
	if err := mv.SnapshotLookupRangeReverse(tenantSpan.Start, tenantSpan.End, func(k, _ []byte) error {
		reversed = append(reversed, string(k))
		return nil
	}); err != nil || len(reversed) != 3 {
		t.Fatalf("ScanReverse of the events of a tenant gave %d keys, %v, want 3", len(reversed), err)
	}
	all := streamkey.StreamEventGroupSpan(stream)
	if err := mv.SnapshotLookupRangeReverse(all.Start, all.End, func(_, _ []byte) error { return nil }); err == nil {
		t.Fatal("ScanReverse of the events of the Stream across the shards gave no error")
	}
}

// NoTenant ConsumerState per-tenant subranges (ConsumerTenantStateSpan,
// including ConsumerDLQSpan) live exclusively on shard_0. Reverse scans
// (ORDER BY dead_lettered_at DESC and prev_page_token) when dataShards are
// open must route exclusively to shard_0 instead of failing with INTERNAL,
// and forward scans must not touch shard_1..8.
func TestMultiViewRoutesNoTenantConsumerStateToGlobalOnly(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"),
		step("CREATE CONSUMER worker ON ev"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE STREAM tev (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)"),
		step("CREATE CONSUMER tworker ON tev"),
		step("CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	sids := shardmap.DefaultDataShardIDs()
	t1 := byShard[sids[0]][0]
	e.execTenant(t1, step("INSERT INTO items (id) VALUES (1)"))
	e.execShared(step("EMIT INTO ev (type, payload) VALUES ('ping', X'')"))
	e.seedDLQEvents("ev", "worker", "", 4)
	e.seedDLQEvents("tev", "tworker", t1, 2)

	// 1. Reverse ORDER BY dead_lettered_at DESC with dataShards open via
	//    EXISTS over a Stream (pinnedStreamPage=true opens shard_0 and shard_1..8).
	const descSQL = "SELECT type, _dead_lettered_at FROM dead_letters(worker) WHERE EXISTS (SELECT 1 FROM ev) ORDER BY _dead_lettered_at DESC"
	descRef := &queryRows{}
	refTok1, err := e.ref.QueryPage(t.Context(), tenant.Key{}, descSQL, nil, 2, "", descRef)
	if err != nil {
		t.Fatalf("ref QueryPage DESC failed: %v", err)
	}
	e.resetCounters()
	descGot := &queryRows{}
	gotTok1, err := e.query.QueryPage(t.Context(), tenant.Key{}, descSQL, nil, 2, "", descGot)
	if err != nil {
		t.Fatalf("multi QueryPage DESC (NoTenant dead_letters with dataShards open) failed: %v", err)
	}
	if !reflect.DeepEqual(descGot.Rows, descRef.Rows) {
		t.Fatalf("DESC page 1 rows = %v, want %v", descGot.Rows, descRef.Rows)
	}
	if gotTok1.Next == "" || refTok1.Next == "" {
		t.Fatalf("DESC page 1 next token empty: got=%q ref=%q", gotTok1.Next, refTok1.Next)
	}

	// 2. Forward paginated walk + prev_page_token backward walk (which triggers
	//    ScanReverse on ConsumerDLQSpan(NoTenant)) with dataShards open.
	const ascSQL = "SELECT type, _dead_lettered_at FROM dead_letters(worker) WHERE EXISTS (SELECT 1 FROM ev) ORDER BY _dead_lettered_at ASC"
	p1 := &queryRows{}
	tok1, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, "", p1)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 1 failed: %v", err)
	}
	p2 := &queryRows{}
	tok2, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, tok1.Next, p2)
	if err != nil {
		t.Fatalf("multi QueryPage ASC page 2 failed: %v", err)
	}
	if tok2.Prev == "" {
		t.Fatal("ASC page 2 returned empty prev_page_token")
	}
	pBack := &queryRows{}
	if _, err := e.query.QueryPage(t.Context(), tenant.Key{}, ascSQL, nil, 2, tok2.Prev, pBack); err != nil {
		t.Fatalf("multi QueryPage prev_page_token (NoTenant dead_letters reverse scan) failed: %v", err)
	}
	if !reflect.DeepEqual(pBack.Rows, p1.Rows) {
		t.Fatalf("prev_page_token rows = %v, want page 1 rows %v", pBack.Rows, p1.Rows)
	}

	// 3. Direct MultiView routing: forward and reverse scans of NoTenant
	//    ConsumerState per-tenant submarks (ConsumerTenantStateSpan) must hit
	//    ONLY shard_0 (0 scans on shard_1..8), while shard-wide keys
	//    (ConsumerShardMeta, ConsumerDLQAgeSpan) still fan out across shard_0
	//    and shard_1..8.
	r := newRouting(t)
	global := r.e.router.global
	const consumerID = 77
	none := keyspace.NoTenant()
	dlqSpan, err := consumerkey.ConsumerDLQSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	tenantSpan, err := consumerkey.ConsumerTenantStateSpan(consumerID, none)
	if err != nil {
		t.Fatal(err)
	}
	dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, none, 1000, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	ageKey, err := consumerkey.ConsumerDLQAgeKey(consumerID, 1000, none)
	if err != nil {
		t.Fatal(err)
	}
	r.put(t, global, dlqKey, []byte("g"))
	r.put(t, global, ageKey, []byte("ga"))
	r.put(t, r.shA, ageKey, []byte("aa"))

	mv := r.multiView(t)
	for _, tc := range []struct {
		name string
		span keyspace.Span
	}{
		{"ConsumerDLQSpan(NoTenant)", dlqSpan},
		{"ConsumerTenantStateSpan(NoTenant)", tenantSpan},
	} {
		r.e.resetCounters()
		var got int
		if err := mv.SnapshotLookupRange(tc.span.Start, tc.span.End, func(_, _ []byte) error {
			got++
			return nil
		}); err != nil {
			t.Fatalf("forward Scan %s: %v", tc.name, err)
		}
		if got != 1 {
			t.Fatalf("forward Scan %s got %d keys, want 1", tc.name, got)
		}
		if global.scansCalled.Load() != 1 {
			t.Fatalf("forward Scan %s: shard_0 scansCalled = %d, want 1", tc.name, global.scansCalled.Load())
		}
		for _, sh := range r.e.router.dataShards {
			if n := sh.scansCalled.Load(); n != 0 {
				t.Fatalf("forward Scan %s: %s scansCalled = %d, want 0", tc.name, sh.id, n)
			}
		}

		r.e.resetCounters()
		got = 0
		if err := mv.SnapshotLookupRangeReverse(tc.span.Start, tc.span.End, func(_, _ []byte) error {
			got++
			return nil
		}); err != nil {
			t.Fatalf("ScanReverse %s: %v", tc.name, err)
		}
		if got != 1 {
			t.Fatalf("ScanReverse %s got %d keys, want 1", tc.name, got)
		}
	}

	// Shard-wide ConsumerDLQAgeSpan and ConsumerShardMeta still fan out.
	ageSpan := consumerkey.ConsumerDLQAgeSpan(consumerID)
	r.e.resetCounters()
	var ageCount int
	if err := mv.SnapshotLookupRange(ageSpan.Start, ageSpan.End, func(_, _ []byte) error {
		ageCount++
		return nil
	}); err != nil {
		t.Fatalf("Scan ConsumerDLQAgeSpan: %v", err)
	}
	if ageCount != 2 || global.scansCalled.Load() == 0 || r.shA.scansCalled.Load() == 0 {
		t.Fatalf("Scan ConsumerDLQAgeSpan: count=%d global=%d shA=%d, want 2 and scans on both", ageCount, global.scansCalled.Load(), r.shA.scansCalled.Load())
	}
}

// blobBytes is the size of the value of a row of newBlobsEnv. A merged scan
// leaves a value out of a chunk when the value is larger than
// multiview.ChunkBytes, and blobBytes is four times as large.
const blobBytes = 4 * multiview.ChunkBytes

// midScanBound is the most memory that a merged scan over the blobs of
// newBlobsEnv may hold at one time: one large row and its decoded copies.
// Eager multi-shard prefetch or buffering of the large values of the 8
// shards holds 8 rows or more.
const midScanBound = 13 * blobBytes / 2

// newBlobsEnv stores 2 rows of blobBytes in each of the 8 Data Shards. Each
// shard has its own bytes, so compression cannot hide the memory that a scan
// holds.
func newBlobsEnv(t *testing.T) *multiEnv {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE blobs (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	for i, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		for r := range 2 {
			payload := strings.Repeat(string(byte('a'+i)), blobBytes)
			e.execTenant(tn, step("INSERT INTO blobs (id, body) VALUES ($p1, $p2)", i64(int64(r+1)), types.StringValue(payload)))
		}
	}
	for _, sh := range e.shards {
		if err := sh.machine.Checkpoint(); err != nil {
			t.Fatalf("checkpoint %s before baseline: %v", sh.id, err)
		}
	}
	return e
}

// scanHeldBytes returns the bytes in use whose allocation stack passes through
// the merged scan. The Data Shard stores run steps on their own goroutines
// during the scan, and these steps read large values too. A measure of the
// whole heap counts them; this measure does not. It also leaves out the
// blocks that the storage engine reads for the scan and keeps in its cache
// and its iterators: they are the memory of the store, which has bounds of
// its own. It needs runtime.MemProfileRate = 1, so that the profile records
// every allocation.
func scanHeldBytes(t *testing.T) uint64 {
	t.Helper()
	runtime.GC()
	runtime.GC()
	var recs []runtime.MemProfileRecord
	n, _ := runtime.MemProfile(nil, true)
	for {
		recs = make([]runtime.MemProfileRecord, n+64)
		var ok bool
		if n, ok = runtime.MemProfile(recs, true); ok {
			recs = recs[:n]
			break
		}
	}
	var held uint64
	for i := range recs {
		if b := recs[i].InUseBytes(); b > 0 && underMergedScan(recs[i].Stack()) {
			held += uint64(b)
		}
	}
	return held
}

// underMergedScan reports whether stack passes through the merged scan, and
// the function of this module that made the allocation is not one of the
// storage engine.
func underMergedScan(stack []uintptr) bool {
	frames := runtime.CallersFrames(stack)
	allocator := ""
	for {
		f, more := frames.Next()
		if allocator == "" && strings.HasPrefix(f.Function, "github.com/osmiadb/osmia/") {
			allocator = f.Function
			if strings.HasPrefix(allocator, "github.com/osmiadb/osmia/internal/storage/") {
				return false
			}
		}
		for _, name := range []string{
			"multiview.(*MultiView).scanMerged",
			"multiview.scanChunkFromSnap",
			"multiview.(*shardStream)",
		} {
			if strings.Contains(f.Function, name) {
				return true
			}
		}
		if !more {
			return false
		}
	}
}

// probeMergedScan streams every row of blobs through a multi-shard merged scan
// and returns the peak of scanHeldBytes over rows 1, 4, and 8. onRow runs for
// each row before the probe. Callers must remain non-parallel because
// runtime.MemProfileRate and runtime.MemProfile are process-global.
func probeMergedScan(t *testing.T, e *multiEnv, onRow func(row []types.Value)) (peak uint64, rows int) {
	t.Helper()
	prevRate := runtime.MemProfileRate
	runtime.MemProfileRate = 1
	defer func() { runtime.MemProfileRate = prevRate }()

	baseline := scanHeldBytes(t)
	probe := &callbackRows{
		onRow: func(row []types.Value) error {
			rows++
			onRow(row)
			if rows == 1 || rows == 4 || rows == 8 {
				if cur := scanHeldBytes(t); cur > baseline {
					peak = max(peak, cur-baseline)
				}
			}
			runtime.KeepAlive(row)
			return nil
		},
	}
	if err := e.query.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tn, id, body FROM blobs", nil, probe); err != nil {
		t.Fatalf("streaming Query over the blobs of 8 shards failed: %v", err)
	}
	if want := 2 * len(shardmap.DefaultDataShardIDs()); rows != want {
		t.Fatalf("rows = %d, want %d", rows, want)
	}
	return peak, rows
}

// Layer 2 MidScanProbe for MultiView.scanMerged: streaming large rows across
// all 8 Data Shards must not amplify live heap via eager multi-shard chunk
// prefetching or buffering all 8 large values simultaneously in the merge heap.
// Another goroutine holds the memory of 10 rows during the probes, as the
// steps of the stores can, and the measure must not count it.
func TestMultiViewScanMergedMidScanProbeBoundedHeap(t *testing.T) {
	e := newBlobsEnv(t)

	grow, grown, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	other := testworkers.Start(1, func(int) error {
		<-grow
		held := make([]byte, 10*blobBytes)
		grown <- struct{}{}
		<-release
		runtime.KeepAlive(held)
		return nil
	})
	first := true
	peak, rows := probeMergedScan(t, e, func([]types.Value) {
		if first {
			first = false
			grow <- struct{}{}
			<-grown
		}
	})
	close(release)
	if err := other.Wait(); err != nil {
		t.Fatalf("other goroutine: %v", err)
	}

	t.Logf("MultiView.scanMerged MidScanProbe: rows=%d peakScanHeld=%d KiB (bound=%d KiB)", rows, peak>>10, midScanBound>>10)
	if peak > midScanBound {
		t.Fatalf("MultiView.scanMerged MidScanProbe scan held %d KiB, exceeds bound %d KiB (unbounded multi-shard chunk buffering/prefetch)", peak>>10, midScanBound>>10)
	}
}

// The probe of TestMultiViewScanMergedMidScanProbeBoundedHeap sees a buffer
// that grows without bound under the scan: here the row callback keeps every
// row.
func TestMultiViewScanMergedMidScanProbeSeesUnboundedBuffer(t *testing.T) {
	e := newBlobsEnv(t)
	var kept [][]types.Value
	peak, _ := probeMergedScan(t, e, func(row []types.Value) {
		kept = append(kept, slices.Clone(row))
	})
	runtime.KeepAlive(kept)
	t.Logf("MultiView.scanMerged MidScanProbe with kept rows: peakScanHeld=%d KiB (bound=%d KiB)", peak>>10, midScanBound>>10)
	if peak <= midScanBound {
		t.Fatalf("probe saw %d KiB with every row kept, want more than the bound %d KiB", peak>>10, midScanBound>>10)
	}
}

// Each view of ShardViews has the time of the MultiView that returns it, so
// each shard of a CROSS TENANT query runs at one time.
func TestShardViewsHaveTheTimeOfTheirQuery(t *testing.T) {
	e := newMultiEnv(t)
	router := mvRouterAdapter{r: e.router, admission: SlotCounted}
	var snaps []*multiview.ShardSnap
	for _, sh := range router.DataShards() {
		sn, err := multiview.OpenShardSnapshot(t.Context(), sh)
		if err != nil {
			for _, open := range snaps {
				open.CloseView(multiview.ErrQueryEnded)
			}
			t.Fatal(err)
		}
		snaps = append(snaps, sn)
	}
	mv := multiview.Open(t.Context(), multiview.OpenConfig{
		Router:   router,
		Meta:     nil,
		Global:   nil,
		Shared:   nil,
		Data:     snaps,
		Cross:    true,
		Taken:    t0.Add(time.Hour),
		Catalogs: nil,
		Request:  account.NewRequest(t.Context(), tenant.Key{}, account.User),
	})
	t.Cleanup(func() { _ = mv.Close() })
	views := mv.ShardViews()
	if len(views) != len(snaps) {
		t.Fatalf("ShardViews gives %d views, want %d", len(views), len(snaps))
	}
	for i, v := range views {
		if got := v.Txn.Time(); !got.Equal(mv.Time()) {
			t.Errorf("the view of %s has the time %v, want the time %v of the query", snaps[i].ID(), got, mv.Time())
		}
	}
}

func populateMultiItems(e *multiEnv, rowsPerShard int) map[ids.ShardID][]string {
	e.t.Helper()
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE items (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 1)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		tn := byShard[sid][0]
		for batchStart := 0; batchStart < rowsPerShard; batchStart += 500 {
			var b strings.Builder
			b.WriteString("INSERT INTO items (id, body) VALUES ")
			count := min(500, rowsPerShard-batchStart)
			for k := 0; k < count; k++ {
				if k > 0 {
					b.WriteByte(',')
				}
				id := batchStart + k + 1
				fmt.Fprintf(&b, "(%d, 'row_%04d')", id, id)
			}
			e.execTenant(tn, step(b.String()))
		}
	}
	return byShard
}

type cancelAfterRows struct {
	limit  int
	count  int
	cancel context.CancelFunc
}

func (c *cancelAfterRows) Columns([]exec.Column) error { return nil }
func (c *cancelAfterRows) Row([]types.Value) error {
	c.count++
	if c.count >= c.limit {
		c.cancel()
	}
	return nil
}

type callbackRows struct {
	onRow func([]types.Value) error
}

func (c *callbackRows) Columns([]exec.Column) error { return nil }
func (c *callbackRows) Row(v []types.Value) error   { return c.onRow(v) }
