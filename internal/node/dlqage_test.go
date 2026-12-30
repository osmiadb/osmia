package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Two events in the DLQ of a Consumer pass their dead_letter_max_age of
// 1.5s at T0+1.5s and T0+1.9s. The pass that removes the first at T0+1.5s
// finishes the Consumer, and the clock moves to T0+1.95s before the pass
// reads the shard again: that read finds the second due. The answer of the
// ConsumerExpire left the second deadline, so the pass is due at it, and
// the second event leaves without another move of the clock. The DLQ keeps
// the oldest age of each tenant only, so a read before the removal does not
// see the second age when both events are of one tenant, and sees the
// first only when they are of two tenants.
func TestTheSecondDeadLetterDeadlineThatPassesDuringThePassRuns(t *testing.T) {
	for _, c := range []struct {
		name string
		// tenants returns the tenants of the two events.
		tenants func(t *testing.T) (string, string)
	}{
		{"one tenant", func(*testing.T) (string, string) { return "tenant-a", "tenant-a" }},
		{"two tenants", sameShardTenants},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, hooked := hookedClock()
				n, ex := steppedNode(t, hooked)
				registerTestTenantType(t, n)
				first, second := c.tenants(t)
				sh := shardOf(n, first)
				def := tenantStream()
				def.ID = createStream(t, n, "jobs", *def)
				cdef := consumerDef()
				cdef.DeadLetterMaxAge = opt.Some[ids.DurationMicros](1_500_000)
				id := uint64(createConsumer(t, n, "w", def, "jobs", cdef))
				emitFor(t, sh, def.ID, *def, first, second)
				ds := deliverOn(t, n, sh, def.ID, id, 2)
				term(t, n, ds, first, 0)
				advance(t, clk, 400*time.Millisecond)
				skip := 0
				if second == first {
					skip = 1
				}
				term(t, n, ds, second, skip)
				ex.RunUntilQuiet()
				advance(t, clk, 1100*time.Millisecond+time.Millisecond)
				stepUntil(t, ex, func() bool { return deadLettersOn(t, sh, ids.ObjectID(id)) < 2 })
				if got := deadLettersOn(t, sh, ids.ObjectID(id)); got != 1 {
					t.Fatalf("at T0+1.5s, the DLQ has %d events, want 1: the pass did not remove the first", got)
				}
				advance(t, clk, 450*time.Millisecond)
				ex.RunUntilQuiet()
				n.streamUpkeep.WakeIfDue(sh.id)
				ex.RunUntilQuiet()
				if got := deadLettersOn(t, sh, ids.ObjectID(id)); got != 0 {
					t.Errorf("the second event passed its dead_letter_max_age during the pass, and the DLQ has %d events, want none", got)
				}
			})
		})
	}
}

// emitFor commits one event of each tenant of tenants, all on sh, to the
// stream id, in one request, and waits until sh applied it.
func emitFor(t *testing.T, sh *shardUnit, id catalog.ObjectID, def catalog.Stream, tenants ...string) {
	t.Helper()
	var ops []commitrequest.StreamOp
	for i, tenant := range tenants {
		var eid [16]byte
		eid[0], eid[15] = 0x04, byte(i)
		ops = append(ops, commitrequest.StreamEmit{Stream: logentry.StreamID(id), Limits: consumerupkeep.AdjudicatorLimits(def.Limits()), Event: logentry.StreamEvent{
			EventID: eid, HasTenant: true, TenantTypeID: testTenantType, Tenant: tenant, Payload: logentry.NewEventBytes([]byte("dead")),
		}})
	}
	commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
}

// term ends with TERM the delivery of ds of the tenant, the one that comes
// after skip others of that tenant.
func term(t *testing.T, n *Node, ds []commitrequest.Delivery, of string, skip int) {
	t.Helper()
	for _, d := range ds {
		if tenantID(d.Tenant) != of {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		tn, err := tenant.Parse(d.Tenant.TypeID(), tenantID(d.Tenant), "the tenant of the delivery")
		if err != nil {
			t.Fatal(err)
		}
		if err := settleSQL(t, n, "TERM ON w $p1", d.Receipt, tn); err != nil {
			t.Fatalf("TERM of the delivery of %s: %v", of, err)
		}
		return
	}
	t.Fatalf("no delivery of %s to end", of)
}
