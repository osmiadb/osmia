//go:build osmiatest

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
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// While the clock fault delivery_expiry_hold holds the end of an expired
// delivery, the delivery stays due after the pass ran the expiry of its
// Consumer. Each pass runs that expiry once, and ends. When the fault is
// off, the next pass ends the delivery.
func TestThePassEndsWhileTheFaultHoldsAnExpiry(t *testing.T) {
	testport.SetFault(testport.Clock, "delivery_expiry_hold", true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, "delivery_expiry_hold", false) })
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		stream, id := deliveryConsumer(t, n, 1_000_000, 1, 1)
		deliverOne(t, n, stream, id)
		advance(t, clk, 2*time.Second)
		boundedQuiet(t, ex)
		st, err := n.global.currentAdj().ConsumerState(t.Context(), ids.ObjectID(id))
		if err != nil || !st.Due || deadLetters(t, n, id) != 0 {
			t.Fatalf("while the fault holds the expiry, the state of the deliveries is %+v, %v, and the DLQ has %d events, want a due delivery and none", st, err, deadLetters(t, n, id))
		}
		n.streamUpkeep.WakeTransitions()
		if got := boundedQuiet(t, ex); got != len(n.dataShards)+1 {
			t.Errorf("a pass with a held expiry took %d steps, want %d: one request for the Consumer", got, len(n.dataShards)+1)
		}
		testport.SetFault(testport.Clock, "delivery_expiry_hold", false)
		n.streamUpkeep.WakeTransitions()
		boundedQuiet(t, ex)
		if got := deadLetters(t, n, id); got != 1 {
			t.Errorf("after the fault, the DLQ has %d events, want 1", got)
		}
	})
}

// The pass ends, and runs the work of each Consumer once, when work stays
// due after the pass ran it, when a Consumer leaves the catalog during the
// pass, and when many Consumers share a shard. A pass over the 9 Data
// Shards with no work takes 9 steps, and one more step for each request.
func TestThePassEndsAndRunsTheWorkOfAConsumerOnce(t *testing.T) {
	t.Run("a redelivery that waits for credit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			def := consumerDef()
			stream, id := deliveryConsumer(t, n, def.AckWait, def.MaxDeliver, 1)
			deliverOne(t, n, stream, id)
			advance(t, clk, time.Duration(def.AckWait)*time.Microsecond)
			boundedQuiet(t, ex)
			advance(t, clk, time.Duration(def.RetryDelayMax)*time.Microsecond)
			boundedQuiet(t, ex)
			v, err := n.global.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			waitAt, err := consumerupkeep.WaitDue(v, ids.ObjectID(id))
			_ = v.Close()
			at, waiting := waitAt.Get()
			if err != nil || !waiting || at > ids.EpochMicros(clk.WallNow().Time().UnixMicro()) {
				t.Fatalf("the earliest waiting event of the Consumer is due at %d, %v, %v, want a redelivery that is due", at, waiting, err)
			}
			n.streamUpkeep.WakeTransitions()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass with a due redelivery took %d steps, want %d: no request, the Consumer can deliver", got, len(n.dataShards))
			}
		})
	})
	t.Run("a Consumer that leaves the catalog during the pass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			stream, id := deliveryConsumer(t, n, 1_500_000, 1, 1)
			deliverOne(t, n, stream, id)
			ex.RunUntilQuiet()
			advance(t, clk, time.Second)
			n.streamUpkeep.WakeTransitions()
			stepTo(t, ex, n.streamUpkeep.TransitionsName())
			def := catalog.NewStream(stream)
			commitMetaCatalog(t, n, []logentry.Mutation{
				logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "w")},
				logentry.TableDelete{Key: catalog.DescriptorKey(catalog.ObjectID(id))},
				logentry.TablePut{Key: catalog.DescriptorKey(stream), Value: mustEncode(catalog.EncodeDescriptor(def))},
			})
			if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			advance(t, clk, 600*time.Millisecond)
			boundedQuiet(t, ex)
			n.streamUpkeep.WakeTransitions()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass after the drop of the Consumer took %d steps, want %d: no work", got, len(n.dataShards))
			}
			if got := n.streamUpkeep.NextTransition(n.global.id); got.IsSome() {
				t.Errorf("after the drop of the Consumer, the next transition of the Global Shard is %v, want none", got)
			}
		})
	})
	t.Run("many Consumers on one shard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, hooked := hookedClock()
			n, ex := steppedNode(t, hooked)
			const consumers = 20
			def := testStream()
			def.ID = createStream(t, n, "jobs", *def)
			var consumerIDs []uint64
			for i := range consumers {
				c := consumerDef()
				c.AckWait, c.MaxDeliver = ids.DurationMicros(1_000_000+i*50_000), 1
				consumerIDs = append(consumerIDs, uint64(createConsumer(t, n, "w"+string(rune('a'+i)), def, "jobs", c)))
			}
			emitEvents(t, n, def.ID, *def, "", 1)
			for _, id := range consumerIDs {
				deliverOne(t, n, def.ID, id)
			}
			ex.RunUntilQuiet()
			advance(t, clk, time.Second)
			hooked.afterRead(func() { advance(t, clk, 2*time.Second) })
			boundedQuiet(t, ex)
			for _, id := range consumerIDs {
				if got := deadLetters(t, n, id); got != 1 {
					t.Errorf("the DLQ of the Consumer %d has %d events, want 1", id, got)
				}
			}
			n.streamUpkeep.WakeTransitions()
			if got := boundedQuiet(t, ex); got != len(n.dataShards) {
				t.Errorf("a pass after the expiries took %d steps, want %d: no work runs twice", got, len(n.dataShards))
			}
		})
	})
}

// mustEncode returns b, and panics on err.
func mustEncode(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

// commitMetaCatalog commits the catalog mutations on Meta alone, as a DDL
// does: the Data Shards keep the catalog before it until a sync.
func commitMetaCatalog(t *testing.T, n *Node, muts []logentry.Mutation) {
	t.Helper()
	var writes []commitrequest.Range
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(p.Key))
		}
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
		Snapshot: n.meta.log.CommittedLSN(), Writes: writes, Mutations: muts,
		BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()), CatalogChange: opt.Some(commitrequest.CatalogChange{}), DiskFullPolicy: commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the catalog = %+v, %v", ans, err)
	}
	n.metaAdj.Release(ans.Ticket)
	if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
}
