package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// createConsumer creates the Consumer def on the Stream stream with the name
// streamName, under the name name in the namespace public, and returns its
// ID. The Stream def gets the Consumer among its Consumers.
func createConsumer(t *testing.T, n *Node, name string, stream *catalog.Stream, streamName string, def catalog.Consumer) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	def.ID = catalog.ObjectID(id)
	def.Stream, def.StreamSchema, def.StreamName = stream.ID, catalog.PublicName, streamName
	target, err := catalog.EncodeNameTarget(def.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&def)
	if err != nil {
		t.Fatal(err)
	}
	stream.Consumers = append(stream.Consumers, catalog.AttachedConsumer{ID: def.ID, Namespace: catalog.PublicID, Schema: catalog.PublicName, Name: name})
	sdesc, err := catalog.EncodeDescriptor(stream)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: desc},
		logentry.TablePut{Key: catalog.DescriptorKey(stream.ID), Value: sdesc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return def.ID
}

// consumerDef returns a Consumer with the default settings.
func consumerDef() catalog.Consumer {
	return catalog.Consumer{
		StartAt:              catalog.StartLatest,
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
}

// A worker that subscribes gets the events of the Consumer that became
// visible after the Consumer, one for each credit.
func TestAWorkerGetsTheEventsOfItsConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := testStream()
		sid := createStream(t, n, "jobs", *def)
		def.ID = sid
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		emitEvents(t, n, sid, *def, "", 3)
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		for i := range 3 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if string(payloadOf(d)) != fmt.Sprintf("event %d", i) || d.DeliverCount != 1 {
				t.Errorf("delivery %d = %+v", i, d)
			}
		}
	})
}

// The credits of a worker add up to the largest uint64, and a credit past it
// fails with INVALID_REQUEST.
func TestTheCreditsOfAWorkerDoNotOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		w, err := n.Subscribe(t.Context(), "public.w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(math.MaxUint64); err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); !hasReasonOf(err, reasons.InvalidRequest) {
			t.Fatalf("a credit past the largest uint64 = %v, want INVALID_REQUEST", err)
		}
		if _, err := n.Subscribe(t.Context(), "nope.w", tenant.Key{}, 0); !hasReasonOf(err, reasons.ObjectNotFound) {
			t.Fatalf("a subscription of a Consumer in a namespace that does not exist = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}

// A worker that was detached takes no credits: AddCredits does nothing, also
// past the largest uint64, and wakes no dispatcher of the Consumer, which
// another worker keeps.
func TestADetachedWorkerTakesNoCredits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		w1, err := n.Subscribe(t.Context(), "public.w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		w2, err := n.Subscribe(t.Context(), "public.w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		w1.Close()
		n.o.Executor.RunUntilQuiet()
		for _, c := range []uint64{math.MaxUint64, 1} {
			if err := w1.AddCredits(c); err != nil {
				t.Fatalf("AddCredits(%d) of a detached worker = %v, want nil", c, err)
			}
		}
		if got := n.o.Executor.RunUntilQuiet()["dispatcher of the consumer public.w"]; got != 0 {
			t.Errorf("the credits of a detached worker ran %d steps of the dispatcher, want 0", got)
		}
	})
}

// hasReasonOf reports whether err is an error of the DB with the reason r.
func hasReasonOf(err error, r reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == r
}

// The pass of the transitions takes the events from before a Consumer that
// starts at the earliest event, and makes a delivery whose ack_wait passed
// come again to a worker that waits.
func TestThePassBackfillsAndExpiresTheDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "tenant-a", 2)
		c := consumerDef()
		c.StartAt = catalog.StartEarliest
		id := createConsumer(t, n, "w", def, "jobs", c)
		sh := shardOf(n, "tenant-a")
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		meta, found, err := consumerMeta(v, id)
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil || !found || !meta.BackfillDone {
			t.Fatalf("after the pass the state of the Consumer on the shard is %+v, %v, %v, want the backfill done", meta, found, err)
		}
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		var first Delivered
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
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		// The deliveries ended at their ack_wait and wait for the backoff of
		// their first delivery, at most retry_delay_min and a quarter of it.
		if _, err := clk.Advance(time.Duration(c.RetryDelayMin+c.RetryDelayMin/4) * time.Microsecond); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		again, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if again.DeliverCount != 2 || again.Receipt == first.Receipt {
			t.Fatalf("after ack_wait the worker got %+v, want a second delivery", again)
		}
		st, err := sh.adj.Load().ConsumerState(t.Context(), id)
		if err != nil || !st.Loaded || !st.NextDue.IsSome() {
			t.Fatalf("the state of the deliveries is %+v, %v, want loaded with a next deadline", st, err)
		}
	})
}

// A signal that a shard can deliver, which comes while a request of
// deliveries to the shard is in flight, keeps the shard ready after the
// request finds nothing: the signal can come from an entry after the
// decision of the request. The hook emits the event after the request.
func TestASignalDuringARequestKeepsTheShardReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		var hookErr error
		emitted := false
		n.consumers.asked = func(sh *shardUnit, _ commitrequest.Answer) {
			if sh != n.global || emitted {
				return
			}
			emitted = true
			op := commitrequest.StreamEmit{Stream: logentry.StreamID(def.ID), Event: logentry.StreamEvent{EventID: [16]byte{9}, Payload: eventPayload(t, def.Schema, "", []byte("late"))}}
			ans, err := sh.adj.Load().Commit(t.Context(), commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())})
			if err == nil && ans.Kind == commitrequest.Committed {
				sh.adj.Load().Release(ans.Ticket)
			} else {
				hookErr = fmt.Errorf("emit in the hook = %+v: %w", ans, err)
			}
		}
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		n.consumers.mu.Lock()
		queued := len(w.queue)
		n.consumers.mu.Unlock()
		if queued != 1 || hookErr != nil {
			t.Fatalf("when the node is idle, the worker has %d deliveries, %v, want the event of the hook", queued, hookErr)
		}
		if d, err := w.Next(t.Context()); err != nil || string(payloadOf(d)) != "late" {
			t.Fatalf("the worker got %+v, %v, want the event of the hook", d, err)
		}
	})
}

// closedJournal is a Journal that is closed: it takes no entry.
type closedJournal struct{}

func (closedJournal) Append(context.Context, []byte) (logentry.Ticket, error) {
	return logentry.Ticket{}, journal.ErrClosed
}

func (closedJournal) WaitCommitted(context.Context, logentry.Ticket) error { return journal.ErrClosed }

// Extend runs on the shard of the partition of the request alone: on a
// shard that takes no entry it fails with LEADER_UNAVAILABLE, and a lease of
// another partition keeps its shard.
func TestExtendOfAShardThatIsNotAvailableFailsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		tdef := tenantStream()
		tdef.ID = createStream(t, n, "tjobs", *tdef)
		createConsumer(t, n, "tw", tdef, "tjobs", consumerDef())
		emitEvents(t, n, def.ID, *def, "", 1)
		emitEvents(t, n, tdef.ID, *tdef, "tenant-a", 1)
		global := deliverAll(t, n, "w", tenant.Key{}, 1)[""]
		a := deliverAll(t, n, "tw", tenant.Key{}, 1)["tenant-a"]
		sh := shardOf(n, "tenant-a")
		views := sh.machine.Views()
		live := sh.adj.Swap(adjudicator.Start(adjudicator.Config{
			Journal: closedJournal{}, Closed: journal.ErrClosed, Clock: clk, Floor: sh.log.CommittedLSN(), CatalogVersion: sh.catalogVersion(),
			ReadChunk: queryprocessor.ReadChunk(stateViews{views}), ReadState: stateReader(views), Consumers: consumersOnly(n.consumerSource(sh)),
		}))
		t.Cleanup(func() { sh.adj.Store(live) })
		if err := n.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "tw", Tenant: deliveredTenant(t, a), Receipt: a.Receipt}, 0); !hasReasonOf(err, reasons.LeaderUnavailable) {
			t.Fatalf("Extend on the shard that takes no entry = %v, want LEADER_UNAVAILABLE", err)
		}
		if err := n.Extend(t.Context(), Lease{Kind: LeaseDelivery, Target: "w", Receipt: global.Receipt}, 0); err != nil {
			t.Fatalf("Extend on the Global Shard = %v, want nil", err)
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
		w, err := n.Subscribe(t.Context(), "w", tenant.Key{}, 0)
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
		if _, err := n.deliveryMetrics(); err != nil {
			t.Fatal(err)
		}
		if got := n.metricsAgg.counted(id); got.Delivered != 1 {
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
		if _, err := n.deliveryMetrics(); err != nil {
			t.Fatal(err)
		}
		n.metricsAgg.mu.Lock()
		left := len(n.metricsAgg.consumerCounts)
		n.metricsAgg.mu.Unlock()
		if left != 0 {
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
		if _, err := n.bufferMetrics(); err != nil {
			t.Fatal(err)
		}
		if got := n.metricsAgg.emittedInto(def.ID); got != 2 {
			t.Fatalf("the counter of the emitted events of the Stream = %d, want 2", got)
		}
		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "jobs")},
			logentry.TableDelete{Key: catalog.DescriptorKey(def.ID)},
		}, nil)
		if _, err := n.bufferMetrics(); err != nil {
			t.Fatal(err)
		}
		n.metricsAgg.mu.Lock()
		left := len(n.metricsAgg.emitted)
		n.metricsAgg.mu.Unlock()
		if left != 0 {
			t.Errorf("after the drop, the node keeps the counters of %d Streams, want none", left)
		}
	})
}

// queuedOf returns the number of the deliveries that wait for w.
func queuedOf(n *Node, w *Worker) int {
	n.consumers.mu.Lock()
	defer n.consumers.mu.Unlock()
	return len(w.queue)
}

// A paused Consumer gives no event to a worker with credits, whose stream
// stays connected: not the events that EMIT adds, and not a delivery whose
// ack_wait passed, which waits for a redelivery. The RESUME wakes the
// worker at once: it gets the events that waited, with no new event and no
// new credit. The executor runs the tasks of the node only when the test
// asks, so each step of the test sees the node quiet.
func TestPauseHoldsTheDeliveriesAndResumeWakesTheWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNodeOn(t, vfs.NewMem(), manualExecutor)
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Error(err)
			}
			if len(*codes) != 0 {
				t.Errorf("halt codes: %v", *codes)
			}
		}()
		execSQLTenant(t, lead, "",
			"CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))",
			"CREATE CONSUMER c ON s WITH (ack_wait = '10 seconds', retry_delay_min = '1 hour', retry_delay_max = '1 hour')",
		)
		w, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(10); err != nil {
			t.Fatal(err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO s (type) VALUES ('first')")
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(n, w); got != 1 {
			t.Fatalf("before the PAUSE the worker has %d deliveries, want 1", got)
		}
		if res, err := lead.Control(t.Context(), "PAUSE CONSUMER c", nil); err != nil || !res.Changed {
			t.Fatalf("PAUSE CONSUMER = %+v, %v, want a change", res, err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO s (type) VALUES ('second')", "EMIT INTO s (type) VALUES ('third')")
		n.o.Executor.RunUntilQuiet()
		sleepBubble(11 * time.Second)
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(n, w); got != 1 {
			t.Fatalf("while the consumer is paused the worker has %d deliveries, want the 1 from before the PAUSE", got)
		}
		var rows collectRows
		if err := lead.Query(t.Context(), tenant.Key{}, "SELECT state, pending_count, retry_waiting_count FROM system.consumer_stats", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 || rows.rows[0][0].AsString() != "PAUSED" || rows.rows[0][1].AsUint64() != 2 || rows.rows[0][2].AsUint64() != 1 {
			t.Fatalf("system.consumer_stats of the paused consumer = %v, want PAUSED with 2 pending and 1 waiting for a redelivery", rows.rows)
		}
		n.consumers.mu.Lock()
		closed := w.closed
		n.consumers.mu.Unlock()
		if closed {
			t.Fatal("the PAUSE closed the worker")
		}
		pausedMetric := func() bool {
			t.Helper()
			ds, err := n.deliveryMetrics()
			if err != nil || len(ds) != 1 {
				t.Fatalf("deliveryMetrics = %+v, %v, want the consumer", ds, err)
			}
			return ds[0].Paused
		}
		if !pausedMetric() {
			t.Error("the metrics of the paused consumer say that it is not paused")
		}
		if res, err := lead.Control(t.Context(), "RESUME CONSUMER c", nil); err != nil || !res.Changed {
			t.Fatalf("RESUME CONSUMER = %+v, %v, want a change", res, err)
		}
		n.o.Executor.RunUntilQuiet()
		if pausedMetric() {
			t.Error("the metrics of the resumed consumer say that it is paused")
		}
		if got := queuedOf(n, w); got != 3 {
			t.Fatalf("after the RESUME the worker has %d deliveries, want 3: the events that waited", got)
		}
		for _, want := range []string{"first", "second", "third"} {
			d, err := w.Next(t.Context())
			if err != nil || typeOf(d) != want {
				t.Fatalf("the worker got %q, %v, want %q", typeOf(d), err, want)
			}
		}
	})
}

// A RESUME whose caller stops waiting before the Data Shard applies the
// change wakes the worker when the shard applies it. The RESUME that the
// client sends again changes nothing and syncs nothing, and no new event and
// no new credit comes, so only the apply can wake the worker.
func TestResumeWakesTheWorkerAfterItsCallerStoppedWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNodeOn(t, vfs.NewMem(), manualExecutor)
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Error(err)
			}
			if len(*codes) != 0 {
				t.Errorf("halt codes: %v", *codes)
			}
		}()
		execSQLTenant(t, lead, "",
			"CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))",
			"CREATE CONSUMER c ON s",
		)
		w, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(10); err != nil {
			t.Fatal(err)
		}
		if res, err := lead.Control(t.Context(), "PAUSE CONSUMER c", nil); err != nil || !res.Changed {
			t.Fatalf("PAUSE CONSUMER = %+v, %v, want a change", res, err)
		}
		execSQLTenant(t, lead, "", "EMIT INTO s (type) VALUES ('first')", "EMIT INTO s (type) VALUES ('second')")
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(n, w); got != 0 {
			t.Fatalf("while the consumer is paused the worker has %d deliveries, want 0", got)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		hook := func(sh *shardUnit, _ logentry.LSN) {
			if sh != n.meta {
				cancel()
				<-release
			}
		}
		n.beforeApply.Store(&hook)
		if res, err := lead.Control(ctx, "RESUME CONSUMER c", nil); err == nil {
			t.Fatalf("RESUME CONSUMER whose caller stopped waiting = %+v, want an error", res)
		}
		n.beforeApply.Store(nil)
		close(release)
		if res, err := lead.Control(t.Context(), "RESUME CONSUMER c", nil); err != nil || res.Changed {
			t.Fatalf("RESUME CONSUMER sent again = %+v, %v, want no change", res, err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := queuedOf(n, w); got != 2 {
			t.Fatalf("after the RESUME the worker has %d deliveries, want 2: the events that waited", got)
		}
		for _, want := range []string{"first", "second"} {
			d, err := w.Next(t.Context())
			if err != nil || typeOf(d) != want {
				t.Fatalf("the worker got %q, %v, want %q", typeOf(d), err, want)
			}
		}
	})
}

// createSchedule creates the Schedule s with the name name in the namespace
// public, and returns its ID.
func createSchedule(t *testing.T, n *Node, name string, s catalog.Schedule) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	s.ID = catalog.ObjectID(id)
	target, err := catalog.EncodeNameTarget(s.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&s)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(s.ID), Value: desc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return s.ID
}

// pausedScheduleDef returns a Schedule with the default settings whose
// automatic firing PAUSE SCHEDULE stopped.
func pausedScheduleDef() catalog.Schedule {
	return catalog.Schedule{
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   64 << 20,
		Paused:         true,
		PausedAtMicros: 1,
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: 100, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	}
}

// consumerSetOf returns the Consumers of the catalog of sh.
func consumerSetOf(t *testing.T, sh *shardUnit) *consumerSet {
	t.Helper()
	if err := waitShardCatalogApplied(t.Context(), sh); err != nil {
		t.Fatal(err)
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	set, err := sh.consumers.at(v)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// A Schedule is a Queue of ticks of the Global Shard alone, whose
// deliveries PAUSE SCHEDULE does not hold: a worker of a paused Schedule
// gets its tick of TRIGGER SCHEDULE, with its scheduled time and its
// trigger. The drop of the Schedule detaches its workers with
// OBJECT_NOT_FOUND of the Schedule, and the sync of the catalog deletes its
// ticks, their state, and the state of its automatic firing.
func TestAScheduleDeliversItsTicksWhilePausedAndItsDropDeletesThem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		id := createSchedule(t, n, "billing", pausedScheduleDef())
		c, ok := consumerSetOf(t, n.global).Consumer(id)
		if !ok || !c.IsQueue || !c.Limits.IsSchedule || c.Paused || c.Name != "public.billing" {
			t.Fatalf("the Global Shard has the Schedule as %+v, %v, want a Queue of ticks that is not paused", c, ok)
		}
		for _, sh := range n.dataShards {
			if _, ok := consumerSetOf(t, sh).Consumer(id); ok != (sh == n.global) {
				t.Errorf("the shard %q has the Schedule: %v, want it on the Global Shard alone", sh.id, ok)
			}
		}
		if _, err := executeTx(n.leader, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "TRIGGER SCHEDULE billing"}}, nil, nil); err != nil {
			t.Fatal(err)
		}
		state := streamkey.ScheduleStateKey(id)
		sh := n.global
		ans, err := sh.adj.Load().Commit(t.Context(), commitrequest.Request{
			Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			Mutations: []logentry.Mutation{logentry.TablePut{Key: state, Value: streamkey.EncodeScheduleState(streamkey.ScheduleState{})}},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("the write of the state of the automatic firing = %+v, %v", ans, err)
		}
		sh.adj.Load().Release(ans.Ticket)

		w, err := n.Subscribe(t.Context(), "billing", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !d.HasTick || d.Trigger != logentry.TickManual || !d.ScheduledAt.Equal(d.EmittedAt) || d.HasTenant || len(d.Columns) != 0 {
			t.Fatalf("the delivery of the paused Schedule = %+v, want its tick of TRIGGER SCHEDULE at the commit time", d)
		}
		for name, span := range map[string]keyspace.Span{
			"state": consumerkey.ConsumerStateGroupSpan(id), "automatic firing": {Start: state, End: append(bytes.Clone(state), 0)},
		} {
			if got := keysOf(t, n, span); got == 0 {
				t.Fatalf("the Schedule has no keys of its %s before its drop", name)
			}
		}

		changeCatalog(t, n, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "billing")},
			logentry.TableDelete{Key: catalog.DescriptorKey(id)},
		}, nil)
		_, err = w.Next(t.Context())
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ObjectNotFound || !hasValue(e, reasons.MetadataObjectType, catalog.ObjectSchedule) {
			t.Fatalf("the worker of a dropped Schedule gets %v, want OBJECT_NOT_FOUND of the SCHEDULE", err)
		}
		for name, span := range map[string]keyspace.Span{
			"events": streamkey.StreamEventGroupSpan(id), "counts": streamkey.StreamMetaGroupSpan(id),
			"state": consumerkey.ConsumerStateGroupSpan(id), "automatic firing": {Start: state, End: append(bytes.Clone(state), 0)},
		} {
			if got := keysOf(t, n, span); got != 0 {
				t.Errorf("after the drop of the Schedule its %s have %d keys, want none", name, got)
			}
		}
	})
}

// hasValue reports whether e has the value v in its field f.
func hasValue(e *dberr.Error, f reasons.MetadataField, v string) bool {
	got, ok := e.Value(f)
	return ok && got == v
}

// The set of the Consumers of each Data Shard tells whether PAUSE OUTBOX
// paused the delivery at its catalog version: the control_state key of the
// catalog, which no key means is not paused.
func TestTheConsumerSetOfEachDataShardHasThePauseOfTheOutbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		paused := func() map[string]bool {
			got := map[string]bool{}
			for _, sh := range n.dataShards {
				set, err := n.consumerSource(sh)(t.Context(), 0)
				if err != nil {
					t.Fatal(err)
				}
				got[string(sh.id)] = set.OutboxPaused()
			}
			return got
		}
		for id, p := range paused() {
			if p {
				t.Fatalf("the shard %s has the outbox paused with no control_state key", id)
			}
		}
		for _, want := range []bool{true, false} {
			v, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: want})
			if err != nil {
				t.Fatal(err)
			}
			changeCatalog(t, n, []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: v}}, nil)
			for id, p := range paused() {
				if p != want {
					t.Fatalf("after the control_state of the paused outbox %t, the shard %s has the outbox paused %t", want, id, p)
				}
			}
		}
	})
}

// The counters of the outbox of each shard add up what its entries
// delivered and discarded, by the cause of the discard.
func TestTheOutboxCountersAddUpTheEntriesOfEachShard(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	agg := newNodeMetricsAgg(reg)
	one, two := agg.forShard("shard_1"), agg.forShard("global")
	one.OutboxDelivered(2)
	one.OutboxDelivered(3)
	one.OutboxDiscarded("target_dropped", 4)
	one.OutboxDiscarded("manual_drop", 1)
	one.OutboxDiscarded("target_dropped", 1)
	two.OutboxDelivered(7)
	if d, x := agg.outboxOf("shard_1"); d != 5 || !maps.Equal(x, map[string]uint64{"target_dropped": 5, "manual_drop": 1}) {
		t.Errorf("the counters of shard_1 = %d delivered, %v discarded, want 5 and target_dropped 5, manual_drop 1", d, x)
	}
	if d, x := agg.outboxOf("global"); d != 7 || len(x) != 0 {
		t.Errorf("the counters of global = %d delivered, %v discarded, want 7 and none", d, x)
	}
	if d, x := agg.outboxOf("shard_2"); d != 0 || len(x) != 0 {
		t.Errorf("the counters of shard_2, which recorded nothing, = %d delivered, %v discarded, want none", d, x)
	}
}

// consumersOnly returns the ConsumersConfig of source, whose Ready and
// NextDue do nothing.
func consumersOnly(source adjudicator.ConsumerSource) opt.Val[adjudicator.ConsumersConfig] {
	return opt.Some(adjudicator.ConsumersConfig{Source: source, Ready: func([]ids.ObjectID) {}, NextDue: func(ids.EpochMicros) {}})
}
