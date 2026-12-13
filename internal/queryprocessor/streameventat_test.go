package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// StreamEventAt of a MultiView reads the event on the shard of the tenant of
// the key, a key of the state of a Consumer or of the events of a Stream:
// the Data Shard of the tenant, or Shard 0 for no tenant.
func TestMultiViewReadsAnEventOnTheShardOfTheKey(t *testing.T) {
	r := newRouting(t)
	const stream = 41
	emit := func(sh *instrumentedShard, tenant, payload string) {
		t.Helper()
		ans, err := sh.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot: sh.log.CommittedLSN(), Catalog: r.catalog,
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{Stream: stream, Event: logentry.StreamEvent{
				Type: "e", HasTenant: tenant != "", TenantTypeID: testTenantType, Tenant: tenant, Payload: []byte(payload),
			}}},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("emit on %s = %+v, %v", sh.id, ans, err)
		}
		sh.adj.Release(ans.Ticket)
		<-sh.machine.Views().Wait(ans.LSN)
	}
	emit(r.shA, r.tA, "of a")
	emit(r.e.router.global, "", "of none")
	mv := r.multiView(t)
	consumerKey := func(tenant keyspace.Tenant) []byte {
		t.Helper()
		k, err := keyspace.ConsumerDLQByIDKey(7, tenant, [16]byte{})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	eventKey, err := keyspace.StreamBySeqKey(stream, keyspace.ForTenant(tenant.BootstrapTypeID, r.tA), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  []byte
		want string
	}{
		{"a key of the state of a Consumer for a tenant", consumerKey(keyspace.ForTenant(tenant.BootstrapTypeID, r.tA)), "of a"},
		{"a key of the state of a Consumer for no tenant", consumerKey(keyspace.NoTenant()), "of none"},
		{"a key of the events of a tenant", eventKey, "of a"},
	} {
		raw, err := mv.StreamEventAt(stream, tc.key, 0)
		if err != nil {
			t.Fatalf("StreamEventAt with %s: %v", tc.name, err)
		}
		ev, err := logentry.DecodeStreamEvent(raw)
		if err != nil || string(ev.Payload) != tc.want {
			t.Fatalf("StreamEventAt with %s = %q, %v, want %q", tc.name, ev.Payload, err, tc.want)
		}
	}
	if _, err := mv.StreamEventAt(stream, consumerKey(keyspace.ForTenant(tenant.BootstrapTypeID, r.tB)), 0); err == nil {
		t.Fatal("StreamEventAt on a shard with no such event returned no error")
	}
}

// testTenantType is the tenant type of the tenants of the tests.
const testTenantType = tenant.BootstrapTypeID
