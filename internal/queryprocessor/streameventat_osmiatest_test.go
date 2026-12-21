//go:build osmiatest

package queryprocessor

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
)

// StreamEventAt of a MultiView reads the event on the shard of the tenant of
// the key, a key of the state of a Consumer or of the events of a Stream:
// the Data Shard of the tenant, or Shard 0 for no tenant.
func TestMultiViewReadsAnEventOnTheShardOfTheKey(t *testing.T) {
	r := newRouting(t)
	const stream = 41
	r.emit(t, r.shA, stream, r.tA, "of a")
	r.emit(t, r.e.router.global, stream, "", "of none")
	mv := r.multiView(t)
	consumerKey := func(tenant keyspace.Tenant) []byte { return dlqKey(t, tenant) }
	eventKey, err := streamkey.StreamBySeqKey(stream, keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  []byte
		want string
	}{
		{"a key of the state of a Consumer for a tenant", consumerKey(keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tA)), "of a"},
		{"a key of the state of a Consumer for no tenant", consumerKey(keyspace.NoTenant()), "of none"},
		{"a key of the events of a tenant", eventKey, "of a"},
	} {
		raw, err := mv.StreamEventAt(stream, tc.key, 0)
		if err != nil {
			t.Fatalf("StreamEventAt with %s: %v", tc.name, err)
		}
		ev, err := logentry.DecodeStreamEvent(raw)
		if err != nil || string(ev.Payload.Bytes()) != tc.want {
			t.Fatalf("StreamEventAt with %s = %q, %v, want %q", tc.name, ev.Payload, err, tc.want)
		}
	}
	if _, err := mv.StreamEventAt(stream, consumerKey(keyspace.ForTenant(ids.TenantTypeID(r.typeID), r.tB)), 0); err == nil {
		t.Fatal("StreamEventAt on a shard with no such event returned no error")
	}
}

// emit commits the emit of an event with payload in the Stream stream on the
// shard sh, for tenant, or for no tenant when tenant is empty, and waits
// until its State Machine applies it.
func (r *routing) emit(t *testing.T, sh *instrumentedShard, stream ids.ObjectID, tenant, payload string) {
	t.Helper()
	ans, err := sh.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(r.catalog),
		StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{Stream: stream, Event: logentry.StreamEvent{
			HasTenant: tenant != "", TenantTypeID: ids.TenantTypeID(r.typeID), Tenant: tenant, Payload: logentry.NewEventBytes([]byte(payload)),
		}}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("emit on %s = %+v, %v", sh.id, ans, err)
	}
	sh.adj.Release(ans.Ticket)
	<-sh.machine.Views().Wait(ans.LSN)
}

// dlqKey returns a key of the state of a Consumer for tenant.
func dlqKey(t *testing.T, tenant keyspace.Tenant) []byte {
	t.Helper()
	k, err := consumerkey.ConsumerDLQByIDKey(7, tenant, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// A view of ShardViews reads the events of the tenants of its shard alone:
// on the view of another shard, a scan of the events of a tenant reads
// nothing, a get of a key of them finds nothing, and a read of an event by
// a key of the tenant fails.
func TestShardViewsReadTheEventsOfTheTenantsOfTheirShardAlone(t *testing.T) {
	r := newRouting(t)
	const stream = 41
	r.emit(t, r.shA, stream, r.tA, "of a")
	r.emit(t, r.shB, stream, r.tB, "of b")
	mv := r.multiViewWith(t, func(cfg *multiview.OpenConfig) { cfg.Cross = true })
	views := mv.ShardViews()
	if len(views) < 2 {
		t.Fatalf("ShardViews gives %d views, want one for each of the Data Shards", len(views))
	}
	for _, tc := range []struct {
		tenant, payload string
		sh              *instrumentedShard
	}{{r.tA, "of a", r.shA}, {r.tB, "of b", r.shB}} {
		kt := keyspace.ForTenant(ids.TenantTypeID(r.typeID), tc.tenant)
		span, err := streamkey.StreamEventSpan(stream, kt.Scope())
		if err != nil {
			t.Fatal(err)
		}
		var all [][]byte
		if err := mv.SnapshotLookupRange(span.Start, span.End, func(key, _ []byte) error {
			all = append(all, bytes.Clone(key))
			return nil
		}); err != nil || len(all) == 0 {
			t.Fatalf("the scan of the events of %s on the query found %d keys, %v", tc.tenant, len(all), err)
		}
		eventKey, err := streamkey.StreamBySeqKey(stream, kt, 1)
		if err != nil {
			t.Fatal(err)
		}
		owners := 0
		for i, v := range views {
			view := v.Txn.(*multiview.MultiView)
			_, mine, err := view.SnapshotLookup(all[0])
			if err != nil {
				t.Fatalf("view %d get failed: %v", i, err)
			}
			if mine {
				owners++
			}
			want := 0
			if mine {
				want = len(all)
			}
			var n, reverse int
			if err := view.SnapshotLookupRange(span.Start, span.End, func(_, _ []byte) error { n++; return nil }); err != nil || n != want {
				t.Errorf("the scan of the events of %s on view %d found %d keys, %v; want %d", tc.tenant, i, n, err, want)
			}
			if err := view.SnapshotLookupRangeReverse(span.Start, span.End, func(_, _ []byte) error { reverse++; return nil }); err != nil || reverse != want {
				t.Errorf("the reverse scan of the events of %s on view %d found %d keys, %v; want %d", tc.tenant, i, reverse, err, want)
			}
			for _, key := range [][]byte{eventKey, dlqKey(t, kt)} {
				raw, err := view.StreamEventAt(stream, key, 0)
				if !mine {
					if err == nil {
						t.Errorf("StreamEventAt with a key of %s on view %d read %q, want a failure", tc.tenant, i, raw)
					}
					continue
				}
				if ev, err2 := logentry.DecodeStreamEvent(raw); err != nil || err2 != nil || string(ev.Payload.Bytes()) != tc.payload {
					t.Errorf("StreamEventAt with a key of %s on view %d = %q, %v, %v; want %q", tc.tenant, i, ev.Payload, err, err2, tc.payload)
				}
			}
		}
		if owners != 1 {
			t.Errorf("events of %s visible on %d shard views, want 1", tc.tenant, owners)
		}
	}
}
