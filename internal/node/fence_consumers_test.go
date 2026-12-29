package node

import (
	"bytes"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// changeFence commits the fence transition tr of the tenant of
// testTenantType with the token token on its shard of n.
func changeFence(t *testing.T, n *Node, id string, token fencetoken.Digest, tr commitrequest.FenceTransition) {
	t.Helper()
	sh := shardOf(n, id)
	commitOn(t, sh, commitrequest.Request{
		Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		Tenant: keyspace.ForTenant(testTenantType, id), FencePrecondition: &commitrequest.FencePrecondition{Token: token}, FenceTransition: tr,
	})
}

// queued returns the number of the deliveries that w holds and did not
// give, and whether w is closed.
func queued(_ *Node, w *delivery.Worker) (int, bool) {
	return w.Queued(), w.Closed()
}

// A fenced tenant takes no delivery: the worker of the tenant alone stays
// open and gets nothing, and the worker of every tenant gets the events of
// the other tenant of the shard. The commit of an extension of a deadline of
// the fenced tenant fails with the fence. UNFENCE TENANT wakes the workers,
// and the worker of the tenant gets the event that the fence gave back
// again, with one delivery, and the next event.
func TestAWorkerOfAFencedTenantWaitsForTheUnfence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		first, second := sameShardTenants(t)
		emitEvents(t, n, def.ID, *def, first, 2)
		w, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, first), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
		if err != nil {
			t.Fatal(err)
		}
		token, err := fencetoken.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		changeFence(t, n, first, token, commitrequest.FenceTransition{Fence: commitrequest.FencePlain})

		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		sh := shardOf(n, first)
		ext := commitrequest.ConsumerSettle{
			Stream: def.ID, Consumer: r.ObjectID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), first),
			EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleExtend, LatestMicros: testLatestTimestampMicros,
		}
		_, err = n.consumerUpkeep.CommitOf(t.Context(), sh.id, ext, keyspace.ForTenant(testTenantType, first), commitrequest.DiskFullAdmitClient)
		if rejected, ok := errors.AsType[*commitrequest.FenceRejected](err); !ok || !rejected.Fenced {
			t.Fatalf("the commit of an extension of the fenced tenant = %v, want a FenceRejected of the fence", err)
		}

		emitEvents(t, n, def.ID, *def, second, 2)
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if got, closed := queued(n, w); got != 0 || closed {
			t.Fatalf("the worker of the fenced tenant holds %d deliveries, closed %v, want none and open", got, closed)
		}
		all := deliverAll(t, n, "w", tenant.Key{}, 2)
		if _, ok := all[first]; ok || len(all) != 1 {
			t.Fatalf("the worker of every tenant got the events of %v, want those of %s alone", all, second)
		}

		changeFence(t, n, first, token, commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain})
		n.o.Executor.RunUntilQuiet()
		again, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if again.EventID != d.EventID || again.DeliverCount != 1 {
			t.Fatalf("the first delivery after UNFENCE TENANT is %x with %d deliveries, want %x with 1", again.EventID, again.DeliverCount, d.EventID)
		}
		if _, err := w.Next(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
