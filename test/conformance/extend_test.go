package conformance

import (
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// extendWith calls Extend with req and the x-osmia-min-catalog-version
// minVersion, or none for "".
func (c *client) extendWith(t *testing.T, req *osmiav1.ExtendRequest, minVersion string) outcome {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	if minVersion != "" {
		info.RequestHeader().Add(minCatalogVersionHeader, minVersion)
	}
	res, err := c.db.Extend(ctx, req)
	return record(t, "Extend", res, err)
}

// Extend of a delivery moves its deadline to ack_wait after the Extend, on
// every entry point: the receipt stays valid past its first deadline, while
// a delivery that no Extend moved passes its deadline. A delivery of a tenant
// takes the tenant on the request: Extend with another tenant fails with
// TENANT_MISMATCH, and a request whose tenant is not in the partition of the
// Consumer with INVALID_REQUEST. Extend takes x-osmia-min-catalog-version,
// and a version that the catalog has not reached fails with INVALID_VALUE.
func TestExtendMovesTheDeadlineOfADelivery(t *testing.T) {
	parallel(t)
	runScenario(t, settleClockScenario(BatchOnly("Extend is no transaction"), func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time) {
		const settings = " WITH (ack_wait = '10 seconds', max_deliver = 5, retry_delay_min = '1 hour', retry_delay_max = '1 hour')"
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+globalEvents), sqlStep("CREATE CONSUMER w ON jobs"+settings),
			sqlStep("CREATE STREAM tjobs "+tenantEvents), sqlStep("CREATE CONSUMER tw ON tjobs"+settings))
		cl.emitIn(t, "", emitStep("a"), emitStep("b"))
		cl.emitIn(t, "acme", sqlStep("EMIT INTO tjobs (type, payload) VALUES ('t', X'')"))
		cs := worker.consume(t, "w")
		cs.credit(t, 2)
		got := byType(t, cs.take(t, 2))
		ts := worker.consume(t, "tw")
		ts.credit(t, 1)
		got["t"] = ts.next(t)
		a, b, tn := got["a"].GetReceipt(), got["b"].GetReceipt(), got["t"].GetReceipt()
		delivery := &osmiav1.ExtendRequest_Delivery{Delivery: "w"}
		tenantDelivery := &osmiav1.ExtendRequest_Delivery{Delivery: "tw"}
		adv(6 * time.Second)
		mismatch := failure{connect.CodeInvalidArgument, "TENANT_MISMATCH", map[string]string{}}
		partition := failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}}
		checkFailure(t, "Extend of a delivery of a tenant with another tenant", cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("beta"), Receipt: tn, Target: tenantDelivery}), mismatch)
		checkFailure(t, "Extend of a delivery of a tenant without the tenant", cl.extend(t, &osmiav1.ExtendRequest{Receipt: tn, Target: tenantDelivery}), partition)
		checkFailure(t, "Extend of a delivery with no tenant with a tenant", cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("acme"), Receipt: a, Target: delivery}), partition)
		checkFailure(t, "Extend with a catalog version that the catalog has not reached",
			cl.extendWith(t, &osmiav1.ExtendRequest{Receipt: a, Target: delivery}, strconv.FormatUint(1<<62, 10)), failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
		if got := cl.extendWith(t, &osmiav1.ExtendRequest{Receipt: a, Target: delivery}, "1"); got.code != 0 {
			t.Fatalf("Extend of the delivery with no tenant = %v, want a response", got)
		}
		if got := cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("acme"), Receipt: tn, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.tw"}}); got.code != 0 {
			t.Fatalf("Extend of the delivery of the tenant = %v, want a response", got)
		}
		adv(6 * time.Second)
		var lastDelivering []*osmiav1.Row
		if !procrunner.Until(consumePatience, func() bool {
			lastDelivering = cl.queryNotRecorded(t, "", "SELECT delivering_count FROM system.consumer_stats WHERE consumer_name = 'w'")
			return len(lastDelivering) == 1 && lastDelivering[0].GetValues()[0].GetUint64Value() == 1
		}) {
			t.Fatalf("delivering_count did not reach 1 after ack_wait: last rows=%v", lastDelivering)
		}
		if r := cl.settleReasons(t, ackAction(a).onLease("w", ""), ackAction(tn).onLease("tw", "acme"), ackAction(b).onLease("w", "")); r[0] != "" || r[1] != "" || r[2] != "RECEIPT_INVALID" {
			t.Errorf("the ACKs after expiry committed = %q, want the extended deliveries in progress and the other expired", r)
		}
		checkFailure(t, "Extend of the expired delivery", cl.extend(t, &osmiav1.ExtendRequest{Receipt: b, Target: delivery}),
			failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}})
	}))
}

// DEFER makes the delivery wait for the period of its DELAY, and then
// delivers the event again with the same deliver_count, in a batch and in
// an interactive transaction. A DEFER when the event has max_defer DEFERs moves
// it to the DLQ with the reason MAX_DEFER. A DEFER of a NULL DELAY fails
// with INVALID_VALUE before the statement reads the receipt.
func TestDeferDeliversTheEventAgainWithItsDeliverCount(t *testing.T) {
	parallel(t)
	runScenario(t, consumeClockScenario(func(t *testing.T, cl *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (max_defer = 2)"))
		cl.emitIn(t, "", emitStep("d"))
		cs := cl.consume(t, "w")
		cs.credit(t, 1)
		first := cs.next(t)
		cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("DEFER ON w 'no receipt' DELAY NULL"))
		cl.batch(t, sqlStep("DEFER ON w $p1 DELAY INTERVAL '5 seconds' REASON 'rate limited'", stringValue(first.GetReceipt())))
		cs.credit(t, 1)
		cs.quiet(t)
		adv(5 * time.Second)
		second := cs.next(t)
		if typeOf(second) != "d" || second.GetDeliverCount() != first.GetDeliverCount() {
			t.Fatalf("after DEFER, the stream got %v, want the event again with the deliver_count %d", second, first.GetDeliverCount())
		}
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("DEFER ON w $p1 DELAY INTERVAL '0 seconds'", stringValue(second.GetReceipt())))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after a DEFER = %v, want committed", got)
		}
		cs.credit(t, 1)
		third := cs.next(t)
		if third.GetDeliverCount() != first.GetDeliverCount() {
			t.Fatalf("after the second DEFER, the stream got %v, want the deliver_count %d", third, first.GetDeliverCount())
		}
		cl.batch(t, sqlStep("DEFER ON w $p1 DELAY INTERVAL '0 seconds'", stringValue(third.GetReceipt())))
		cs.credit(t, 1)
		cs.quiet(t)
		cl.checkTx(t, "", "SELECT type, _dead_letter_reason, _last_error FROM dead_letters(w)",
			[]*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}, {Name: "_dead_letter_reason", Type: "STRING"}, {Name: "_last_error", Type: "Nullable(STRING)"}},
			[]*osmiav1.Row{{Values: []*osmiav1.Value{stringValue("d"), stringValue("MAX_DEFER"), stringValue("rate limited")}}}, true)
	}))
}

// A stream of Consume with a tenant in SubscribeInit takes the events of
// that tenant alone, and one with no tenant the events of every tenant. A
// stream with no tenant opens also on a Consumer of a Stream with TENANT KEY
// and on a Queue with TENANT KEY.
// The target of SubscribeInit is a Consumer or a Queue: another name fails
// with OBJECT_NOT_FOUND. A tenant that is not in the partition of the
// target fails with INVALID_REQUEST: a target with TENANT KEY takes a
// tenant of its tenant type, and a global typed target none.
func TestASubscriptionOfOneTenantTakesTheEventsOfItsTenant(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE QUEUE tq (ws tk_string, a INT64) TENANT KEY (ws)"), sqlStep("CREATE QUEUE gq (a INT64)"),
			sqlStep("CREATE STREAM ts (ws tk_string, a INT64) TENANT KEY (ws)"), sqlStep("CREATE CONSUMER tw ON ts"),
			sqlStep("CREATE STREAM gs (a INT64)"), sqlStep("CREATE CONSUMER gw ON gs"))
		cl.emitIn(t, "beta", emitStep("beta1"), emitStep("beta2"))
		cl.emitIn(t, "acme", emitStep("acme1"), emitStep("acme2"))
		cs := cl.consumeFor(t, "w", "acme")
		cs.credit(t, 4)
		got := cs.take(t, 2)
		if types := eventTypes(got); types[0] != "acme1" || types[1] != "acme2" {
			t.Fatalf("the stream of acme got %v, want the events of acme", types)
		}
		cs.quiet(t)
		all := cl.consume(t, "w")
		all.credit(t, 2)
		if types := eventTypes(all.take(t, 2)); len(types) != 2 || types[0] == types[1] {
			t.Fatalf("the stream of every tenant got %v, want the events that the stream of acme left", types)
		}
		cl.consumeFor(t, "tq", "acme").quiet(t)
		for _, tc := range []struct {
			target, tenant, reason string
		}{
			{"jobs", "", "OBJECT_NOT_FOUND"},
			{"missing", "acme", "OBJECT_NOT_FOUND"},
			{"tq", ofType("tk_int64", "1"), "INVALID_REQUEST"},
			{"tw", ofType("tk_int64", "1"), "INVALID_REQUEST"},
			{"gq", "acme", "INVALID_REQUEST"},
			{"gw", "acme", "INVALID_REQUEST"},
		} {
			err := cl.consumeFor(t, tc.target, tc.tenant).end(t)
			if got := outcomeOf(t, "Consume", nil, err); got.reason != tc.reason {
				t.Errorf("Consume of %s with the tenant %q = %v, want %s", tc.target, tc.tenant, got, tc.reason)
			}
		}
		for _, target := range []string{"tq", "tw"} {
			every := cl.consume(t, target)
			every.credit(t, 1)
			every.quiet(t)
			every.mu.Lock()
			ended, err := every.ended, every.err
			every.mu.Unlock()
			if ended {
				t.Errorf("Consume of %s with no tenant ended with %v, want the stream of every tenant", target, err)
			}
		}
	}))
}

// A node opens at most 10,000 streams of Consume, over any number of
// connections: the next stream fails at once with SERVER_BUSY and the limit
// consume_streams_in_progress, and osmia_consume_streams_active shows the
// open streams. The end of a stream frees its place.
func TestTheNodeOpensAtMost10000StreamsOfConsume(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: InMemoryOnly("the limit counts the streams of the node, whatever keeps its data"),
		send:   NoTransactions("the test opens streams of Consume alone"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			const limit, conns = 10_000, 50
			clients := make([]*client, conns)
			for i := range clients {
				clients[i] = newClient(t, s, c.entryPoint)
			}
			open := func(cl *client) osmiav1connect.DatabaseServiceConsumeClientStream {
				t.Helper()
				stream, err := cl.db.Consume(t.Context())
				if err != nil {
					t.Fatalf("open a stream of Consume: %v", err)
				}
				if err := stream.SendHeaders(); err != nil {
					t.Fatalf("send the headers of a stream of Consume: %v", err)
				}
				t.Cleanup(func() { _ = stream.Close() })
				return stream
			}
			active := func(want float64) {
				t.Helper()
				var got float64
				if !procrunner.Until(consumePatience, func() bool {
					got = consumerSeries(endpointsScrape(t, s), "osmia_consume_streams_active", nil)[""]
					return got == want
				}) {
					t.Fatalf("osmia_consume_streams_active = %v, want %v", got, want)
				}
			}
			streams := make([]osmiav1connect.DatabaseServiceConsumeClientStream, 0, limit)
			for i := range limit {
				streams = append(streams, open(clients[i%conns]))
			}
			active(limit)
			_, err := open(clients[0]).Receive()
			got := outcomeOf(t, "Consume", nil, err)
			if got.code != connect.CodeResourceExhausted || got.reason != "SERVER_BUSY" || got.metadata["limit"] != "consume_streams_in_progress" {
				t.Fatalf("the stream past the limit = %v, want SERVER_BUSY with the limit consume_streams_in_progress", got)
			}
			active(limit)
			if err := streams[0].Close(); err != nil {
				t.Fatalf("close a stream of Consume: %v", err)
			}
			active(limit - 1)
			open(clients[1])
			active(limit)
		},
	})
}

// FreezeClock stops the virtual clock, and AdvanceClock by exactly ack_wait
// ends the running delivery before AdvanceClock returns.
func TestFreezeAndAdvanceByExactAckWaitEndsDelivery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: InMemoryOnly("FreezeClock and AdvanceClock are served only with --in-memory"),
		send:   BatchOnly("Consume and TestService are not interactive transactions"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM jobs "+globalEvents),
				sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 3, retry_delay_min = '1 minute', retry_delay_max = '1 minute')"),
			)
			freezeClock(t, cl)
			cl.emitIn(t, "", emitStep("job"))
			cs := cl.consume(t, "w")
			cs.credit(t, 1)
			_ = cs.next(t)

			advance := func(d time.Duration) {
				t.Helper()
				res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(d)})
				if got := outcomeOf(t, "AdvanceClock", res, err); got.code != 0 {
					t.Fatalf("AdvanceClock(%s) = %v, want ok", d, got)
				}
			}
			stateOf := func() string {
				t.Helper()
				rows := cl.queryNotRecorded(t, "", "SELECT _state FROM unsettled_events(w)")
				if len(rows) != 1 {
					t.Fatalf("unsettled_events(w) returned %d rows, want 1", len(rows))
				}
				return rows[0].GetValues()[0].GetStringValue()
			}

			advance(10*time.Second - time.Nanosecond)
			if got := stateOf(); got != "INFLIGHT" {
				t.Fatalf("at ack_wait-1ns, state = %q, want INFLIGHT", got)
			}
			advance(time.Nanosecond)
			if got := stateOf(); got != "RETRY_WAITING" {
				t.Fatalf("immediately after AdvanceClock to exact ack_wait, state = %q, want RETRY_WAITING", got)
			}
		},
	})
}
