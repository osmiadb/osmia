package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// sleepBubble advances virtual time inside a testing/synctest bubble by d.
func sleepBubble(d time.Duration) {
	tm := clock.NewTimer(clock.Real{}, d)
	defer tm.Stop()
	<-tm.C()
}

func openMemNode(t *testing.T, mem vfs.FS) (*Node, *queryprocessor.Processor, *[]int, *bytes.Buffer) {
	t.Helper()
	return openMemNodeOn(t, mem, withExecutor)
}

// manualExecutor returns o with an executor in the stepped mode also with
// the flag -background-free: the background tasks of the node run only
// when the test asks for quiet, such as with AdvanceTransitions, so the test
// sees the state of the node before its first pass.
func manualExecutor(t testing.TB, o Options) Options {
	t.Helper()
	o.Executor = background.New(background.Options{Clock: o.Clock, Stepped: true})
	t.Cleanup(func() {
		if err := o.Executor.Close(); err != nil {
			t.Error(err)
		}
	})
	return o
}

// openMemNodeOn opens and leads a node on mem with the executor that
// executor gives it.
func openMemNodeOn(t *testing.T, mem vfs.FS, executor func(testing.TB, Options) Options) (*Node, *queryprocessor.Processor, *[]int, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	var codes []int
	h := halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) })
	n, err := Open(executor(t, Options{
		FS:    mem,
		Dir:   "data",
		Clock: clock.Real{},
		Stop:  h.Stop,
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	return n, lead, &codes, &buf
}

func execSQLTenant(t *testing.T, lead *queryprocessor.Processor, tn string, sql ...string) {
	t.Helper()
	var tid tenant.Key
	if tn != "" {
		tid = tkTenant(t, lead, tn)
	}
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := executeTx(lead, t.Context(), tid, steps, nil, nil); err != nil {
		t.Fatalf("ExecuteTx(%q, %v): %v", tn, sql, err)
	}
}

func wantObjectNotFound(t *testing.T, what string, err error, wantType, wantName string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.ObjectNotFound {
		t.Fatalf("%s: got %v, want OBJECT_NOT_FOUND", what, err)
	}
	ce := e.Wire("test")
	if len(ce.Details()) != 1 {
		t.Fatalf("%s: error %v has %d details, want 1", what, e, len(ce.Details()))
	}
	m, uerr := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if uerr != nil {
		t.Fatalf("%s: unmarshal detail: %v", what, uerr)
	}
	meta := m.(*errdetails.ErrorInfo).GetMetadata()
	if meta[reasons.MetadataObjectType.Name()] != wantType || meta[reasons.MetadataObjectName.Name()] != wantName {
		t.Fatalf("%s: metadata = %v, want objectType=%q objectName=%q", what, meta, wantType, wantName)
	}
}

// typeOf returns the value of the column type of the delivered event d, or
// "" when d has no such column or NULL in it.
func typeOf(d Delivered) string {
	for i, c := range d.Columns {
		if c.Name == "type" && !d.Values[i].IsNull() {
			return d.Values[i].AsString()
		}
	}
	return ""
}

// typedStream is the definition of the Stream s of the tests: its events
// have a type and a payload, and no tenant.
const typedStream = "CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"

// pickDistinctShardTenants returns n tenant names that map to distinct
// Data Shards (excluding the Global Shard).
func pickDistinctShardTenants(n *Node, count int) []string {
	seen := map[string]bool{}
	var out []string
	for i := 0; len(out) < count; i++ {
		name := fmt.Sprintf("tenant-%d", i)
		sh := shardOf(n, name)
		if !seen[string(sh.id)] {
			seen[string(sh.id)] = true
			out = append(out, name)
		}
	}
	return out
}

// C1: Multi-worker x multi-Data-Shard credit round-robin, followed by
// DROP CONSUMER and DROP STREAM CASCADE waking idle waiting workers
// immediately with OBJECT_NOT_FOUND, followed by recreating a Consumer of the
// same name and delivering under its new ObjectID.
func TestConsumerLifecycleDropRecreateAndMultiShardRoundRobin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt exit codes: %v", *codes)
			}
		}()

		execSQLTenant(t, lead, "",
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE STREAM s (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)",
			"CREATE CONSUMER c ON s",
		)

		// Emit 2 events on each of 4 distinct tenant shards = 8 events.
		tenants := pickDistinctShardTenants(n, 4)
		for _, tn := range tenants {
			execSQLTenant(t, lead, tn,
				"EMIT INTO s (type, payload) VALUES ('v1.a', X'01')",
				"EMIT INTO s (type, payload) VALUES ('v1.b', X'02')",
			)
		}

		w1, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatalf("Subscribe w1: %v", err)
		}
		defer w1.Close()
		w2, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatalf("Subscribe w2: %v", err)
		}
		defer w2.Close()

		if err := w1.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		if err := w2.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		gotByWorker := [2]int{}
		seenEvents := map[[16]byte]bool{}
		seenTenants := map[string]int{}
		for idx, w := range []*Worker{w1, w2} {
			for range 4 {
				d, err := w.Next(t.Context())
				if err != nil {
					t.Fatalf("worker %d Next: %v", idx, err)
				}
				if seenEvents[d.EventID] {
					t.Fatalf("duplicate delivery of event %x", d.EventID)
				}
				seenEvents[d.EventID] = true
				seenTenants[d.Tenant]++
				gotByWorker[idx]++
			}
		}
		if gotByWorker[0] != 4 || gotByWorker[1] != 4 || len(seenEvents) != 8 {
			t.Fatalf("gotByWorker=%v seenEvents=%d, want [4 4] and 8", gotByWorker, len(seenEvents))
		}
		for _, tn := range tenants {
			if seenTenants[tn] != 2 {
				t.Fatalf("tenant %q delivered %d events, want 2", tn, seenTenants[tn])
			}
		}

		// Both workers now wait idly for more events.
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		if err := w2.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		err1Ch, err2Ch := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := w1.Next(t.Context())
			err1Ch <- err
		}()
		go func() {
			_, err := w2.Next(t.Context())
			err2Ch <- err
		}()
		synctest.Wait()
		if len(err1Ch) != 0 || len(err2Ch) != 0 {
			t.Fatal("idle workers woke before DROP CONSUMER")
		}

		// DROP CONSUMER must wake both idle workers immediately with OBJECT_NOT_FOUND
		// and remove the subscription cleanly.
		clk := clock.Real{}
		beforeDrop := clk.Now()
		execSQLTenant(t, lead, "", "DROP CONSUMER c")
		wantObjectNotFound(t, "w1 after DROP CONSUMER", <-err1Ch, "CONSUMER", "public.c")
		wantObjectNotFound(t, "w2 after DROP CONSUMER", <-err2Ch, "CONSUMER", "public.c")
		if elapsed := clk.Now().Sub(beforeDrop); elapsed != 0 {
			t.Fatalf("DROP CONSUMER took %v virtual time to wake workers, want 0", elapsed)
		}
		n.o.Executor.RunUntilQuiet()
		n.consumers.mu.Lock()
		remainingSubs := len(n.consumers.subs)
		n.consumers.mu.Unlock()
		if remainingSubs != 0 {
			t.Fatalf("consumerEngine still holds %d subscriptions after DROP CONSUMER", remainingSubs)
		}

		// Recreate Consumer of the same name (new ObjectID), which starts at
		// the latest event.
		execSQLTenant(t, lead, "", "CREATE CONSUMER c ON s")
		w3, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatalf("Subscribe recreated consumer: %v", err)
		}
		defer w3.Close()
		if err := w3.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		execSQLTenant(t, lead, tenants[0],
			"EMIT INTO s (type, payload) VALUES ('v2.hit', X'22')",
		)
		n.o.Executor.RunUntilQuiet()
		d, err := w3.Next(t.Context())
		if err != nil {
			t.Fatalf("recreated consumer Next: %v", err)
		}
		if typeOf(d) != "v2.hit" || d.Tenant != tenants[0] {
			t.Fatalf("recreated consumer delivered %+v, want v2.hit", d)
		}

		// Put w3 into idle wait and verify DROP STREAM CASCADE wakes it immediately.
		err3Ch := make(chan error, 1)
		go func() {
			_, err := w3.Next(t.Context())
			err3Ch <- err
		}()
		synctest.Wait()
		if len(err3Ch) != 0 {
			t.Fatal("w3 woke before DROP STREAM CASCADE")
		}
		execSQLTenant(t, lead, "", "DROP STREAM s CASCADE")
		wantObjectNotFound(t, "w3 after DROP STREAM CASCADE", <-err3Ch, "CONSUMER", "public.c")
		n.o.Executor.RunUntilQuiet()
		n.consumers.mu.Lock()
		remainingSubs = len(n.consumers.subs)
		n.consumers.mu.Unlock()
		if remainingSubs != 0 {
			t.Fatalf("consumerEngine still holds %d subscriptions after DROP STREAM CASCADE", remainingSubs)
		}
	})
}

// C2: Orphan delivery when a worker disconnects in the window after
// ConsumerDeliver commits to WAL and before give / client read: zero
// redelivery at ack_wait - 1ns; at ack_wait the deliveries end and wait for
// the backoff of retry_delay_min, so still zero redelivery; after the
// backoff, redelivery (DeliverCount == 2, new receipt, stale receipt
// rejected with RECEIPT_INVALID).
func TestConsumerLifecycleOrphanDeliveryAckWaitBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt exit codes: %v", *codes)
			}
		}()

		const ackWait = 10 * time.Second
		execSQLTenant(t, lead, "",
			typedStream,
			"CREATE CONSUMER c ON s WITH (ack_wait = '10 seconds', max_deliver = 3)",
		)
		target, err := n.eventTarget("c", catalog.ObjectConsumer, catalog.KindConsumer)
		if err != nil {
			t.Fatal(err)
		}
		cid := target.id

		// Emit 2 events:
		//  - Event 1 disconnects in the dispatcher hook (after ConsumerDeliver commits, before sub.give).
		//  - Event 2 disconnects after sub.give queues it, before client reads Next, giving us a real stale receipt.
		execSQLTenant(t, lead, "", "EMIT INTO s (type, payload) VALUES ('e1', X'01')")

		w1, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		// The hook runs in the step of the dispatcher, which Close would wait
		// for: it detaches w1 as the Close of another goroutine does before
		// that wait, and the test closes the dispatcher after the step.
		detached, last := false, false
		n.consumers.asked = func(sh *shardUnit, ans commitrequest.Answer) {
			if sh != n.global || len(ans.Deliveries) == 0 || detached {
				return
			}
			detached = true
			last = w1.detach()
		}
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		n.consumers.asked = nil
		if !last {
			t.Fatal("w1 was not the last worker of the Consumer")
		}
		if err := w1.sub.closeDispatcher(); err != nil {
			t.Fatal(err)
		}
		if !detached {
			t.Fatal("the dispatcher got no delivery of the event")
		}

		// Verify w1 received nothing in its queue yet the delivery committed as inflight.
		n.consumers.mu.Lock()
		w1Queued := len(w1.queue)
		n.consumers.mu.Unlock()
		if w1Queued != 0 {
			t.Fatalf("w1 queued %d deliveries, want 0 (closed before give)", w1Queued)
		}
		v, err := n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		meta, found, err := consumerMeta(v, cid)
		_ = v.Close()
		if err != nil || !found || meta.ShardInProcessCount != 1 {
			t.Fatalf("after orphan before give: meta=%+v found=%v err=%v, want ShardInProcessCount=1", meta, found, err)
		}

		// Also create an orphan after give / before client read, capturing its stale receipt.
		execSQLTenant(t, lead, "", "EMIT INTO s (type, payload) VALUES ('e2', X'02')")
		w2, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := w2.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		// Run the dispatcher, whose sub.give places Event 2 into w2.queue, then detach w2 without calling Next.
		n.o.Executor.RunUntilQuiet()
		n.consumers.mu.Lock()
		if len(w2.queue) != 1 {
			n.consumers.mu.Unlock()
			t.Fatalf("w2 queue len = %d, want 1", len(w2.queue))
		}
		staleReceipt := w2.queue[0].Receipt
		n.consumers.mu.Unlock()
		w2.Close()

		// Attach w3 to wait for both redeliveries.
		w3, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w3.Close()
		if err := w3.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		deliveredCh := make(chan Delivered, 2)
		errCh := make(chan error, 1)
		go func() {
			for range 2 {
				d, err := w3.Next(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				deliveredCh <- d
			}
			errCh <- nil
		}()

		// Advance to ack_wait - 1ns: zero redeliveries.
		sleepBubble(ackWait - time.Nanosecond)
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(deliveredCh) != 0 {
			t.Fatalf("redelivered %d events at ack_wait - 1ns, want 0", len(deliveredCh))
		}

		// Advance the final 1ns to exact ack_wait: both deliveries end, and
		// wait for the backoff of their first delivery.
		sleepBubble(time.Nanosecond)
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(deliveredCh) != 0 {
			t.Fatalf("redelivered %d events at ack_wait, want 0 before the backoff", len(deliveredCh))
		}
		// After the backoff (retry_delay_min of 1 second with a jitter of a
		// quarter of it), both events redeliver with DeliverCount == 2.
		sleepBubble(1250 * time.Millisecond)
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := <-errCh; err != nil {
			t.Fatalf("w3.Next: %v", err)
		}
		d1, d2 := <-deliveredCh, <-deliveredCh
		for _, d := range []Delivered{d1, d2} {
			if d.DeliverCount != 2 {
				t.Fatalf("redelivered %s has DeliverCount=%d, want 2", typeOf(d), d.DeliverCount)
			}
			if d.Receipt == staleReceipt {
				t.Fatalf("redelivered %s reused stale receipt", typeOf(d))
			}
		}

		// Stale receipt is rejected with RECEIPT_INVALID; fresh receipts ACK cleanly.
		if err := settleSQL(t, n, "ACK ON c $p1", staleReceipt, tenant.Key{}); reasonOf(err) != reasons.ReceiptInvalid {
			t.Fatalf("ACK of the stale receipt = %v, want RECEIPT_INVALID", err)
		}
		for _, d := range []Delivered{d1, d2} {
			if err := settleSQL(t, n, "ACK ON c $p1", d.Receipt, deliveredTenant(t, d)); err != nil {
				t.Fatalf("ACK of the fresh receipt of %s = %v, want nil", typeOf(d), err)
			}
		}
	})
}

// C3: Cold-start restart (Close -> Open + Lead with Loaded == false &&
// ShardDeliveringCount > 0 and DLQ items) rebuilds expiry timers and DLQ
// age/size eviction accurately. The node of the restart runs its background
// tasks only when the test asks for them, also with -background-free, so
// that the Adjudicator has not loaded the Consumer before the first pass:
// a pass on a goroutine could load it before the first read of the test.
func TestConsumerLifecycleColdStartRestartRebuildsTimersAndDLQ(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		const ackWait = 10 * time.Second
		const dlqMaxAge = 30 * time.Second

		// Session 1: emit 4 events:
		//  - e1: delivered and left inflight across restart
		//  - e2: delivered and TERMed -> DLQ (will expire by dead_letter_max_age)
		//  - Consumer c2 (size-bounded DLQ): 2 TERMed events, then ALTER CONSUMER shrinks dead_letter_max_size before restart.
		var cid1, cid2 ids.ObjectID
		func() {
			n1, lead1, codes1, _ := openMemNode(t, mem)
			closed1 := false
			defer func() {
				if !closed1 {
					_ = n1.Close(context.Background(), false)
				}
			}()
			execSQLTenant(t, lead1, "",
				"CREATE STREAM sa (type Nullable(STRING), payload Nullable(BYTES))",
				"CREATE STREAM sb (type Nullable(STRING), payload Nullable(BYTES))",
				"CREATE CONSUMER c1 ON sa WITH (ack_wait = '10 seconds', max_deliver = 3, dead_letter_max_age = '30 seconds')",
				"CREATE CONSUMER c2 ON sb WITH (ack_wait = '10 seconds', max_deliver = 3, dead_letter_max_size = '2 MiB')",
			)
			d1t, err := n1.eventTarget("c1", catalog.ObjectConsumer, catalog.KindConsumer)
			if err != nil {
				t.Fatal(err)
			}
			d2t, err := n1.eventTarget("c2", catalog.ObjectConsumer, catalog.KindConsumer)
			if err != nil {
				t.Fatal(err)
			}
			cid1, cid2 = d1t.id, d2t.id

			emit := func(typ string, payload []byte) queryprocessor.Step {
				return queryprocessor.Step{SQL: "EMIT INTO s" + typ[:1] + " (type, payload) VALUES ('" + typ + "', $p1)", Params: paramsOf(types.BytesValue(string(payload)))}
			}
			if _, _, err := lead1.ExecuteBatch(t.Context(), queryprocessor.Batch{
				Steps: []queryprocessor.Step{
					emit("a.inflight", []byte{1, 2}),
					emit("a.dlq", []byte{3, 4}),
					emit("b.dlq1", bytes.Repeat([]byte("x"), 700<<10)),
					emit("b.dlq2", bytes.Repeat([]byte("y"), 700<<10)),
				},
			}); err != nil {
				t.Fatalf("ExecuteBatch emits: %v", err)
			}

			w1, err := n1.Subscribe(t.Context(), "c1", tenant.Key{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := w1.AddCredits(2); err != nil {
				t.Fatal(err)
			}
			n1.o.Executor.RunUntilQuiet()
			byType := map[string]Delivered{}
			for range 2 {
				d, err := w1.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				byType[typeOf(d)] = d
			}
			w1.Close()
			if err := settleSQL(t, n1, "TERM ON c1 $p1", byType["a.dlq"].Receipt, deliveredTenant(t, byType["a.dlq"])); err != nil {
				t.Fatalf("TERM a.dlq: %v", err)
			}

			w2, err := n1.Subscribe(t.Context(), "c2", tenant.Key{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := w2.AddCredits(2); err != nil {
				t.Fatal(err)
			}
			n1.o.Executor.RunUntilQuiet()
			var bDelivered []Delivered
			for range 2 {
				d, err := w2.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				bDelivered = append(bDelivered, d)
			}
			w2.Close()
			for i, d := range bDelivered {
				if err := settleSQL(t, n1, "TERM ON c2 $p1", d.Receipt, deliveredTenant(t, d)); err != nil {
					t.Fatalf("TERM c2[%d]: %v", i, err)
				}
			}

			// Shrink c2 dead_letter_max_size so 1 of its 2 DLQ items (~1.4 MiB) must be evicted on cold restart.
			execSQLTenant(t, lead1, "", "ALTER CONSUMER c2 SET (dead_letter_max_size = '1 MiB')")

			closed1 = true
			if err := n1.Close(context.Background(), true); err != nil {
				t.Fatalf("Close session 1: %v", err)
			}
			if len(*codes1) != 0 {
				t.Fatalf("session 1 halt codes: %v", *codes1)
			}
		}()

		// Session 2: cold restart from the same VFS.
		n2, _, codes2, _ := openMemNodeOn(t, mem, manualExecutor)
		defer func() {
			if err := n2.Close(context.Background(), true); err != nil {
				t.Errorf("Close session 2: %v", err)
			}
			if len(*codes2) != 0 {
				t.Errorf("session 2 halt codes: %v", *codes2)
			}
		}()

		// Confirm cold-start Adjudicator starts with Loaded == false before transitions run,
		// and ShardDeliveringCount == 1 in KV.
		stBefore, err := n2.global.adj.Load().ConsumerState(t.Context(), cid1)
		if err != nil {
			t.Fatal(err)
		}
		if stBefore.Loaded {
			t.Fatalf("cold-start ConsumerState.Loaded = true immediately after Lead, want false")
		}

		// Run transitions once: this must load inflight deadlines (Loaded == true, HasNextDue == true)
		// and enforce c2's dead_letter_max_size immediately.
		if err := n2.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		stAfter, err := n2.global.adj.Load().ConsumerState(t.Context(), cid1)
		if err != nil {
			t.Fatal(err)
		}
		if !stAfter.Loaded || !stAfter.HasNextDue {
			t.Fatalf("after cold-start transition: ConsumerState = %+v, want Loaded && HasNextDue", stAfter)
		}

		readMeta := func(id ids.ObjectID) consumerkey.ConsumerShardMeta {
			t.Helper()
			v, err := n2.global.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			m, found, err := consumerMeta(v, id)
			_ = v.Close()
			if err != nil || !found {
				t.Fatalf("consumerMeta(%d) = %+v, %v, %v", id, m, found, err)
			}
			return m
		}

		// c2's DLQ must have evicted 1 item to fit <= 1 MiB.
		m2 := readMeta(cid2)
		if m2.ShardDLQBytes > 1<<20 || m2.ShardDLQCount != 1 {
			t.Fatalf("c2 DLQ after cold-start size eviction: count=%d bytes=%d, want count=1 bytes<=1MiB", m2.ShardDLQCount, m2.ShardDLQBytes)
		}
		// c1's DLQ item is not yet expired (0s < 30s).
		if m1 := readMeta(cid1); m1.ShardDLQCount != 1 || m1.ShardDeliveringCount != 1 || m1.ShardInProcessCount != 1 {
			t.Fatalf("c1 meta right after cold start: %+v, want inflight=1 dlq=1", m1)
		}

		// Attach worker to c1 and verify that the inflight event expires at
		// exact ack_wait, and redelivers after the backoff of its delivery.
		w, err := n2.Subscribe(t.Context(), "c1", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		delCh := make(chan Delivered, 1)
		go func() {
			if d, err := w.Next(t.Context()); err == nil {
				delCh <- d
			}
		}()

		sleepBubble(ackWait - time.Nanosecond)
		if err := n2.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(delCh) != 0 {
			t.Fatal("c1 redelivered inflight event before ack_wait after cold restart")
		}
		sleepBubble(time.Nanosecond)
		if err := n2.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if m1 := readMeta(cid1); len(delCh) != 0 || m1.ShardDeliveringCount != 0 || m1.ShardInProcessCount != 1 {
			t.Fatalf("c1 at ack_wait after cold restart: %d deliveries and the meta %+v, want the delivery ended and waiting for its backoff", len(delCh), m1)
		}
		sleepBubble(1250 * time.Millisecond)
		if err := n2.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		d := <-delCh
		if typeOf(d) != "a.inflight" || d.DeliverCount != 2 {
			t.Fatalf("c1 cold-restart redelivery = %+v, want a.inflight DeliverCount=2", d)
		}
		if err := settleSQL(t, n2, "ACK ON c1 $p1", d.Receipt, deliveredTenant(t, d)); err != nil {
			t.Fatalf("ACK redelivered a.inflight: %v", err)
		}

		// Advance past dead_letter_max_age (30s total since TERM) and verify c1's DLQ item is evicted.
		sleepBubble(dlqMaxAge - ackWait)
		if err := n2.AdvanceTransitions(t.Context(), clock.Real{}.Now()); err != nil {
			t.Fatal(err)
		}
		if m1 := readMeta(cid1); m1.ShardDLQCount != 0 || m1.ShardDLQBytes != 0 {
			t.Fatalf("c1 DLQ after dead_letter_max_age: count=%d bytes=%d, want 0, 0", m1.ShardDLQCount, m1.ShardDLQBytes)
		}
	})
}

// C4: Metadata corruption during delivery/transition fires Halter.Stop once
// and detaches all waiting workers immediately with LEADER_UNAVAILABLE.
func TestConsumerLifecycleCorruptionHaltsOnceAndDetachesWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, lead, codes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			_ = n.Close(context.Background(), false)
		}()

		execSQLTenant(t, lead, "",
			typedStream,
			"CREATE CONSUMER c ON s",
		)
		target, err := n.eventTarget("c", catalog.ObjectConsumer, catalog.KindConsumer)
		if err != nil {
			t.Fatal(err)
		}
		cid := target.id

		// Attach 2 workers before injecting corruption so both are subscribed.
		w1, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w1.Close()
		w2, err := n.Subscribe(t.Context(), "c", tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()

		err1Ch, err2Ch := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := w1.Next(t.Context())
			err1Ch <- err
		}()
		go func() {
			_, err := w2.Next(t.Context())
			err2Ch <- err
		}()
		synctest.Wait()

		// Corrupt ConsumerShardMetaKey in the Global Shard KV so delivery and transitions fail to decode metadata.
		corruptKey := consumerkey.ConsumerShardMetaKey(cid)
		ans, err := n.global.adj.Load().Commit(t.Context(), commitrequest.Request{
			Snapshot:           n.global.log.CommittedLSN(),
			Writes:             []commitrequest.Range{commitrequest.Point(corruptKey)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: corruptKey, Value: []byte{0xff}}},
			BaseCatalogVersion: ids.CatalogVersion(n.global.catalogVersion()),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("inject corrupt consumer meta: ans=%+v err=%v", ans, err)
		}
		n.global.adj.Load().Release(ans.Ticket)
		if err := waitShardAppliedLSN(t.Context(), n.global, ans.LSN); err != nil {
			t.Fatal(err)
		}

		// Trigger both delivery (by giving credits + signaling ready) and transitions.
		n.consumers.ready(n.global, []ids.ObjectID{cid})
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		// Also trigger transitions pass to verify Halter.Stop still fires exit code 1 exactly once.
		_ = n.AdvanceTransitions(t.Context(), clock.Real{}.Now())

		if got := reasonOf(<-err1Ch); got != reasons.LeaderUnavailable {
			t.Fatalf("w1 after corruption = %v, want LEADER_UNAVAILABLE", got)
		}
		if got := reasonOf(<-err2Ch); got != reasons.LeaderUnavailable {
			t.Fatalf("w2 after corruption = %v, want LEADER_UNAVAILABLE", got)
		}
		if len(*codes) != 1 || (*codes)[0] != 1 {
			t.Fatalf("Halter exit codes = %v, want [1] (exactly once)", *codes)
		}
	})
}
