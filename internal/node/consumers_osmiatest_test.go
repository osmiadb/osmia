//go:build osmiatest

package node

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The pass of the transitions takes the events from before a Consumer that
// starts at the earliest event, and makes a delivery whose ack_wait passed
// come again to a worker that waits.
func TestThePassBackfillsAndExpiresTheDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "tenant-a", 2)
		c := consumerDef()
		c.Start = catalog.StartEarliest{}
		id := createConsumer(t, n, "w", def, "jobs", c)
		sh := shardOf(n, "tenant-a")
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		metaOpt, err := consumerupkeep.ConsumerMeta(v, id)
		err = errors.Join(err, v.Close())
		meta, found := metaOpt.Get()
		if err != nil || !found || !meta.BackfillDone {
			t.Fatalf("after the pass the state of the Consumer on the shard is %+v, %v, %v, want the backfill done", meta, found, err)
		}
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		var first delivery.Delivered
		for i := range 2 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				first = d
			}
		}
		if _, err := clk.Advance(time.Duration(c.AckWait) * time.Microsecond); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		// The deliveries ended at their ack_wait and wait for the backoff of
		// their first delivery, at most retry_delay_min and a quarter of it.
		if _, err := clk.Advance(time.Duration(c.RetryDelayMin+c.RetryDelayMin/4) * time.Microsecond); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		again, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if again.DeliverCount != 2 || again.Receipt == first.Receipt {
			t.Fatalf("after ack_wait the worker got %+v, want a second delivery", again)
		}
		st, err := sh.currentAdj().ConsumerState(t.Context(), id)
		if err != nil || !st.Loaded || !st.NextDue.Mono.IsSome() {
			t.Fatalf("the state of the deliveries is %+v, %v, want loaded with a next monotonic deadline", st, err)
		}
	})
}

// The counters of a Consumer go when the Consumer leaves the catalog: the
// metrics of the Consumers keep an entry for each Consumer that exists, and
// not for each Consumer that the node counted.
func TestTheCountersOfADroppedConsumerGo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := streamNode(t, clk, reg)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		id := createConsumer(t, n, "w", def, "jobs", consumerDef())
		emitEvents(t, n, def.ID, *def, "", 1)
		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if _, err := w.Next(t.Context()); err != nil {
			t.Fatal(err)
		}
		w.Close()
		if _, err := n.metricsCol.Deliveries(); err != nil {
			t.Fatal(err)
		}
		if got := n.metricsAgg.Counted(id); got.Delivered != 1 {
			t.Fatalf("the counters of the Consumer = %+v, want 1 delivery", got)
		}
		def.Consumers = nil
		sdesc, err := catalog.EncodeDescriptor(def)
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "w")},
			logentry.TableDelete{Key: catalog.DescriptorKey(id)},
			logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: sdesc},
		}, nil)
		if _, err := n.metricsCol.Deliveries(); err != nil {
			t.Fatal(err)
		}
		if left := n.metricsAgg.ConsumerCountLen(); left != 0 {
			t.Errorf("after the drop, the node keeps the counters of %d Consumers, want none", left)
		}
	})
}

// The counter of the events emitted into a Stream goes when the Stream
// leaves the catalog, as the counters of a Consumer do.
func TestTheEmittedCounterOfADroppedStreamGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := streamNode(t, clock.NewVirtual(clock.Real{}), reg)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "", 2)
		if _, err := n.metricsCol.Buffers(); err != nil {
			t.Fatal(err)
		}
		if got := n.metricsAgg.EmittedInto(def.ID); got != 2 {
			t.Fatalf("the counter of the emitted events of the Stream = %d, want 2", got)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "jobs")},
			logentry.TableDelete{Key: catalog.DescriptorKey(def.ID)},
		}, nil)
		if _, err := n.metricsCol.Buffers(); err != nil {
			t.Fatal(err)
		}
		if left := n.metricsAgg.EmittedLen(); left != 0 {
			t.Errorf("after the drop, the node keeps the counters of %d Streams, want none", left)
		}
	})
}
