package queryprocessor

import (
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The keys of EMIT ASYNC INTO route by their parties: the keys of a tenant
// to the Data Shard of the tenant, and the keys with no tenant to the Global
// Shard, also in a scan of the range of one party, forward and in reverse.
// A scan across the parties gathers the Global Shard and every Data Shard.
// The keys of the state of the delivery on a shard, which each shard holds
// under the same bytes, have no one shard: a read of them through the view
// fails, and SystemShardLookup reads them on each shard with its ID.
func TestMultiViewRoutesTheKeysOfTheOutbox(t *testing.T) {
	r := newRouting(t)
	a, b, none := keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB), keyspace.NoTenant()
	global := r.e.router.global
	must := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	pos := outboxkey.OutboxPos{SourceLSN: 4}
	keysOn := []struct {
		key []byte
		on  *instrumentedShard
		val string
	}{
		{must(outboxkey.OutboxSenderStatsKey(a)), r.shA, "stats-a"},
		{must(outboxkey.OutboxEntryKey(outboxkey.OutboxGroup{Src: a, Dst: b, Target: 9}, pos)), r.shA, "entry-a"},
		{must(outboxkey.OutboxSenderStatsKey(none)), global, "stats-global"},
		{must(outboxkey.OutboxGroupKey(outboxkey.OutboxGroup{Src: none, Dst: b, Target: 9})), global, "group-global"},
		{must(outboxkey.OutboxPayloadKey(3, outboxkey.OutboxGroup{Src: b, Dst: a, Target: 9}, pos)), r.shB, "payload-b"},
		{must(outboxkey.OutboxPayloadKey(3, outboxkey.OutboxGroup{Src: none, Dst: a, Target: 9}, pos)), global, "payload-global"},
		{must(outboxkey.InboxDedupEventKey(a, [16]byte{1})), r.shA, "inbox-a"},
		{must(outboxkey.InboxDedupEventKey(none, [16]byte{1})), global, "inbox-global"},
		{must(outboxkey.RetiredDedupKey(5, b, [16]byte{1})), r.shB, "retired-b"},
	}
	for _, k := range keysOn {
		r.put(t, k.on, k.key, []byte(k.val))
	}
	shardState := map[string]*instrumentedShard{"state-global": global, "state-a": r.shA, "state-b": r.shB}
	for v, sh := range shardState {
		r.put(t, sh, outboxkey.OutboxShardStatsKey(), []byte(v))
	}
	mv := r.multiView(t)
	all := append([]*instrumentedShard{global}, r.e.router.dataShards...)
	for _, k := range keysOn {
		r.e.resetCounters()
		if v, found, err := mv.SnapshotLookup(k.key); err != nil || !found || string(v) != k.val {
			t.Fatalf("Get of %s = %q, %t, %v", k.val, v, found, err)
		}
		for _, s := range all {
			if want := map[bool]int64{true: 1}[s == k.on]; s.getsCalled.Load() != want {
				t.Fatalf("Get of %s: shard %s got %d reads, want %d", k.val, s.id, s.getsCalled.Load(), want)
			}
		}
	}
	if _, _, err := mv.SnapshotLookup(outboxkey.OutboxShardStatsKey()); err == nil {
		t.Fatal("Get of a key of the state of the delivery on a shard gave no error")
	}

	scan := func(sp keyspace.Span, reverse bool) ([]string, error) {
		var vals []string
		fn := mv.SnapshotLookupRange
		if reverse {
			fn = mv.SnapshotLookupRangeReverse
		}
		err := fn(sp.Start, sp.End, func(_, v []byte) error {
			vals = append(vals, string(v))
			return nil
		})
		slices.Sort(vals)
		return vals, err
	}
	span := func(sp keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	for _, tc := range []struct {
		span keyspace.Span
		on   *instrumentedShard
		want []string
	}{
		{span(outboxkey.OutboxSenderMetaSpan(a.Scope())), r.shA, []string{"entry-a", "stats-a"}},
		{span(outboxkey.OutboxSenderMetaSpan(none.Scope())), global, []string{"group-global", "stats-global"}},
		{span(outboxkey.OutboxPayloadSpan(3, b.Scope())), r.shB, []string{"payload-b"}},
		{span(outboxkey.InboxDedupSpan(a.Scope())), r.shA, []string{"inbox-a"}},
		{span(outboxkey.RetiredDedupSpan(5, b.Scope())), r.shB, []string{"retired-b"}},
	} {
		for _, reverse := range []bool{false, true} {
			r.e.resetCounters()
			if got, err := scan(tc.span, reverse); err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("scan (reverse %t) of [%x, %x) = %v, %v, want %v", reverse, tc.span.Start, tc.span.End, got, err, tc.want)
			}
			// The test views count the forward scans alone.
			for _, s := range all {
				if want := map[bool]int64{true: 1}[s == tc.on]; !reverse && s.scansCalled.Load() != want {
					t.Fatalf("scan of [%x, %x): shard %s got %d scans, want %d", tc.span.Start, tc.span.End, s.id, s.scansCalled.Load(), want)
				}
			}
		}
	}
	hour := outboxkey.OutboxPayloadGroupSpan(3)
	if got, err := scan(hour, false); err != nil || !slices.Equal(got, []string{"payload-b", "payload-global"}) {
		t.Fatalf("scan of the payloads of the hour 3 = %v, %v, want the payloads of b and of the Global Shard", got, err)
	}
	if _, err := scan(hour, true); err == nil {
		t.Fatal("a reverse scan of the payloads of an hour across the shards gave no error")
	}
	for _, sp := range []keyspace.Span{span(outboxkey.OutboxMetaSpan(keyspace.AllTenants())), outboxkey.OutboxShardMetaSpan(), span(outboxkey.OutboxMetaSpan(none.Scope()))} {
		if _, err := scan(sp, false); err == nil {
			t.Fatalf("a scan of [%x, %x), which reaches the state of the delivery on the shards, gave no error", sp.Start, sp.End)
		}
	}

	got := map[ids.ShardID]string{}
	band := outboxkey.OutboxShardMetaSpan()
	if err := mv.SystemShardLookup(band.Start, band.End, func(shardID ids.ShardID, _, value []byte) error {
		if prev, ok := got[shardID]; ok {
			t.Fatalf("SystemShardLookup gave the shard %s twice: %q and %q", shardID, prev, value)
		}
		got[shardID] = string(value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := map[ids.ShardID]string{}
	for v, sh := range shardState {
		want[ids.ShardID(sh.id)] = v
	}
	if !maps.Equal(got, want) {
		t.Fatalf("SystemShardLookup of the state of the delivery = %v, want %v", got, want)
	}
}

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
	if err := multiview.SystemShardLookupFunc(mvRouterAdapter{r.e.query.router}, t.Context(), tn, local)(band.Start, band.End, func(shardID ids.ShardID, _, value []byte) error {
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
