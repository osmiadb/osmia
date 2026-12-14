package node

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
	stream.Consumers = append(stream.Consumers, catalog.AttachedConsumer{ID: def.ID, Namespace: catalog.PublicID, Schema: catalog.PublicName, Name: name, Filter: def.Filter})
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

// consumerDef returns a Consumer with the default settings and the filter.
func consumerDef(filter string) catalog.Consumer {
	return catalog.Consumer{
		Filter: filter, StartAt: catalog.StartLatest, MaxInflightPerTenant: 16, AckWaitMicros: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 300_000_000,
	}
}

// A worker that subscribes gets the events of the Consumer that became
// visible after the Consumer, one for each credit.
func TestAWorkerGetsTheEventsOfItsConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.NewStream(0)
		sid := createStream(t, n, "jobs", *def)
		def.ID = sid
		createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		emitEvents(t, n, sid, *def, "", 3)
		w, err := n.Subscribe(t.Context(), "w", 0)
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
			if string(d.Payload) != fmt.Sprintf("event %d", i) || d.DeliverCount != 1 {
				t.Errorf("delivery %d = %+v", i, d)
			}
		}
	})
}

// The tree of the filters of a Stream finds the same Consumers as
// catalog.MatchTopic, the rule of the matching, for random filters and
// TYPEs.
func TestTheTopicTreeMatchesAsMatchTopic(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	words := []string{"a", "b", "c", "*", "#"}
	gen := func(wild bool) string {
		n := 1 + rnd.IntN(4)
		segs := make([]string, n)
		for i := range segs {
			w := words[rnd.IntN(len(words))]
			if !wild && (w == "*" || w == "#") {
				w = "x"
			}
			segs[i] = w
		}
		return strings.Join(segs, ".")
	}
	for range 200 {
		var tree topicTree
		filters := map[uint64]string{}
		for id := uint64(1); id <= 8; id++ {
			filters[id] = gen(true)
			tree.add(id, filters[id])
		}
		for range 50 {
			typ := gen(false)
			var want []uint64
			for id := uint64(1); id <= 8; id++ {
				if catalog.MatchTopic(filters[id], typ) {
					want = append(want, id)
				}
			}
			if got := tree.match(typ); !slices.Equal(got, want) {
				t.Fatalf("the tree of %v matches %q with %v, and MatchTopic with %v", filters, typ, got, want)
			}
		}
	}
}

// The credits of a worker add up to the largest uint64, and a credit past it
// fails with INVALID_REQUEST.
func TestTheCreditsOfAWorkerDoNotOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		w, err := n.Subscribe(t.Context(), "public.w", 0)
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
		if _, err := n.Subscribe(t.Context(), "nope.w", 0); !hasReasonOf(err, reasons.ObjectNotFound) {
			t.Fatalf("a subscription of a Consumer in a namespace that does not exist = %v, want OBJECT_NOT_FOUND", err)
		}
	})
}

// hasReasonOf reports whether err is an error of the DB with the reason r.
func hasReasonOf(err error, r reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == r
}

// Settle applies each action in its own entry, and gives each its result:
// an action whose receipt is not valid for it fails alone.
func TestSettleGivesEachActionItsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		emitEvents(t, n, def.ID, *def, "", 2)
		emitEvents(t, n, def.ID, *def, "tenant-a", 1)
		w, err := n.Subscribe(t.Context(), "w", 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		var ds []Delivered
		for range 3 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ds = append(ds, d)
		}
		errs := n.Settle(t.Context(), []SettleAction{
			{Receipt: ds[0].Receipt, Kind: SettleAck},
			{Receipt: ds[0].Receipt, Kind: SettleAck},
			{Receipt: ds[1].Receipt, Kind: SettleCancel},
			{Receipt: "nope", Kind: SettleAck},
			{Receipt: ds[2].Receipt, Kind: SettleNak, HasDelay: true, Delay: 25 * time.Hour},
			{Receipt: ds[2].Receipt, Kind: SettleTerm, HasReason: true, Reason: strings.Repeat("r", 1025)},
			{Receipt: ds[2].Receipt, Kind: SettleTerm, HasReason: true, Reason: "bad"},
		})
		ok := reasons.Error{}
		want := []reasons.Error{ok, reasons.ReceiptInvalid, reasons.ReceiptInvalid, reasons.ReceiptInvalid, reasons.InvalidValue, reasons.InvalidValue, ok}
		for i, err := range errs {
			if (want[i] == ok) != (err == nil) || (err != nil && !hasReasonOf(err, want[i])) {
				t.Errorf("the result %d of Settle = %v, want %v", i, err, want[i].Reason())
			}
		}
	})
}

// The pass of the transitions takes the events from before a Consumer that
// starts at the earliest event, and makes a delivery whose ack_wait passed
// come again to a worker that waits.
func TestThePassBackfillsAndExpiresTheDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "tenant-a", 2)
		c := consumerDef("#")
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
		meta, found, err := consumerMeta(v, uint64(id))
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil || !found || !meta.BackfillDone {
			t.Fatalf("after the pass the state of the Consumer on the shard is %+v, %v, %v, want the backfill done", meta, found, err)
		}
		w, err := n.Subscribe(t.Context(), "w", 0)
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
		if _, err := clk.Advance(time.Duration(c.AckWaitMicros) * time.Microsecond); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
			t.Fatal(err)
		}
		// The deliveries ended at their ack_wait and wait for the backoff of
		// their first delivery, at most retry_delay_min and a quarter of it.
		if _, err := clk.Advance(time.Duration(c.RetryDelayMinMicros+c.RetryDelayMinMicros/4) * time.Microsecond); err != nil {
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
		st, err := sh.adj.Load().ConsumerState(t.Context(), uint64(id))
		if err != nil || !st.Loaded || !st.HasNextDue {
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
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		var hookErr error
		emitted := false
		n.consumers.asked = func(sh *shardUnit, _ commitrequest.Answer) {
			if sh != n.global || emitted {
				return
			}
			emitted = true
			op := commitrequest.StreamEmit{Stream: logentry.StreamID(def.ID), Event: logentry.StreamEvent{EventID: [16]byte{9}, Type: "late", Payload: []byte("late")}}
			ans, err := sh.adj.Load().Commit(t.Context(), commitrequest.Request{Snapshot: sh.log.CommittedLSN(), StreamOps: []commitrequest.StreamOp{op}, Catalog: sh.catalogVersion()})
			if err == nil && ans.Kind == commitrequest.Committed {
				sh.adj.Load().Release(ans.Ticket)
			} else {
				hookErr = fmt.Errorf("emit in the hook = %+v: %w", ans, err)
			}
		}
		w, err := n.Subscribe(t.Context(), "w", 0)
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
		if d, err := w.Next(t.Context()); err != nil || d.Type != "late" {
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

// Settle gives LEADER_UNAVAILABLE to the actions on a shard that takes no
// entry, and the actions on the other shards take effect.
func TestSettleOfAShardThatIsNotAvailableFailsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		emitEvents(t, n, def.ID, *def, "", 1)
		emitEvents(t, n, def.ID, *def, "tenant-a", 1)
		w, err := n.Subscribe(t.Context(), "w", 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		byTenant := map[string]Delivered{}
		for range 2 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			byTenant[d.Tenant] = d
		}
		w.Close()
		sh := shardOf(n, "tenant-a")
		views := sh.machine.Views()
		live := sh.adj.Swap(adjudicator.Start(adjudicator.Config{
			Journal: closedJournal{}, Closed: journal.ErrClosed, Clock: clk, Floor: sh.log.CommittedLSN(), CatalogVersion: sh.catalogVersion(),
			ReadChunk: queryprocessor.ReadChunk(stateViews{views}), ReadRange: readRange(views), Consumers: n.consumerSource(sh),
		}))
		t.Cleanup(func() { sh.adj.Store(live) })
		errs := n.Settle(t.Context(), []SettleAction{
			{Receipt: byTenant["tenant-a"].Receipt, Kind: SettleAck},
			{Receipt: byTenant[""].Receipt, Kind: SettleAck},
		})
		if !hasReasonOf(errs[0], reasons.LeaderUnavailable) || errs[1] != nil {
			t.Fatalf("Settle with one shard that takes no entry = %v, want LEADER_UNAVAILABLE for its action alone", errs)
		}
		if errs := n.Settle(t.Context(), []SettleAction{{Receipt: byTenant[""].Receipt, Kind: SettleAck}}); !hasReasonOf(errs[0], reasons.ReceiptInvalid) {
			t.Fatalf("a second ACK on the shard that took the first = %v, want RECEIPT_INVALID", errs[0])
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
		def := catalog.NewStream(0)
		def.ID = createStream(t, n, "jobs", *def)
		id := createConsumer(t, n, "w", def, "jobs", consumerDef("#"))
		emitEvents(t, n, def.ID, *def, "", 1)
		w, err := n.Subscribe(t.Context(), "w", 0)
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
		if _, err := n.consumerMetrics(); err != nil {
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
		if _, err := n.consumerMetrics(); err != nil {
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
