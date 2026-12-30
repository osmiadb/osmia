package conformance

import (
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file pause and resume Consumers and Queues with Control.
// They stop the clock of the server, so the times of the pauses are the
// same in each run.

// pausedObject is a Consumer or a Queue of the tests: the keyword of its
// kind, its name, and the view that has its state.
type pausedObject struct {
	kind, name, view, column string
}

// pauseState returns the state and the paused_at of o in its view.
func pauseState(t *testing.T, cl *client, o pausedObject) (string, *osmiav1.Value) {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT state, paused_at FROM "+o.view+" WHERE "+o.column+" = '"+o.name+"'")
	if len(rows) != 1 {
		t.Fatalf("%s has %d rows of %s, want 1", o.view, len(rows), o.name)
	}
	return rows[0].GetValues()[0].GetStringValue(), rows[0].GetValues()[1]
}

// controlled calls Control with sql, and fails the test unless it succeeds
// with no count and with changed.
func controlled(t *testing.T, cl *client, sql string, changed bool) {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	res, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: sql})
	if got := record(t, "Control", res, err); got.code != 0 || res.GetCount() != 0 || res.GetChanged() != changed {
		t.Fatalf("%s = %v, want a response with changed %t", sql, got, changed)
	}
	if v := info.ResponseHeader().Values(catalogVersionHeader); len(v) != 0 {
		t.Errorf("the response of %s has %s %v, want none", sql, catalogVersionHeader, v)
	}
}

// PAUSE stops a Consumer or a Queue with or without TENANT KEY at the commit
// time of the PAUSE, which system.consumer_stats and system.queue_stats
// show, and osmia_delivery_paused with 1. A PAUSE of a paused object and a
// RESUME of an active one succeed with changed false, and keep paused_at.
// ALTER and SEEK CONSUMER keep the pause. RESUME makes the object ACTIVE
// with no paused_at, and DROP takes its series of osmia_delivery_paused
// away.
func TestConsumerPauseChangesTheStateOfConsumersAndQueues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString))
			cl.execDDL(t,
				sqlStep("CREATE STREAM g "+globalEvents), sqlStep("CREATE CONSUMER gw ON g"),
				sqlStep("CREATE STREAM te "+tenantEvents), sqlStep("CREATE CONSUMER tw ON te"),
				sqlStep("CREATE QUEUE gq "+globalEvents), sqlStep("CREATE QUEUE tq "+tenantEvents),
			)
			advance := stopClock(t, c.configuration, cl, control)
			start, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			consumer := func(name string) pausedObject {
				return pausedObject{"CONSUMER", name, "system.consumer_stats", "consumer_name"}
			}
			queue := func(name string) pausedObject {
				return pausedObject{"QUEUE", name, "system.queue_stats", "queue_name"}
			}
			for i, o := range []pausedObject{consumer("gw"), consumer("tw"), queue("gq"), queue("tq")} {
				advance(time.Second)
				wantAt := start.Add(time.Duration(2*i+1) * time.Second)
				controlled(t, cl, "PAUSE "+o.kind+" "+o.name, true)
				state, pausedAt := pauseState(t, cl, o)
				// TODO(#2429): revert to exact equality with wantAt once wall-clock date is separated from stamp.
				gotTS := pausedAt.GetTimestampValue()
				if state != "PAUSED" || gotTS == nil || gotTS.AsTime().Before(wantAt) || gotTS.AsTime().Sub(wantAt) >= time.Millisecond {
					t.Errorf("after PAUSE %s %s it is %s at %v, want PAUSED within [0, 1ms) of %v", o.kind, o.name, state, pausedAt, wantAt)
				}
				advance(time.Second)
				controlled(t, cl, "PAUSE "+o.kind+" "+o.name, false)
				alter := "ALTER " + o.kind + " " + o.name + " SET max_deliver = 7"
				cl.execDDL(t, sqlStep(alter))
				if o.kind == "CONSUMER" {
					cl.batchIn(t, "", sqlStep("SEEK CONSUMER "+o.name+" TO LATEST"))
				}
				if state, gotAfter := pauseState(t, cl, o); state != "PAUSED" || !proto.Equal(gotAfter, pausedAt) {
					t.Errorf("after a second PAUSE and %s, %s is %s at %v, want PAUSED at %v", alter, o.name, state, gotAfter, pausedAt)
				}
			}
			paused := func(name string) map[string]float64 {
				t.Helper()
				return consumerSeries(endpointsScrape(t, s), "osmia_delivery_paused", map[string]string{"schema_name": "public", "object_name": name})
			}
			if got := paused("gw"); !mapsEqual(got, map[string]float64{"object_type=CONSUMER;": 1}) {
				t.Errorf("osmia_delivery_paused of the paused gw = %v, want 1", got)
			}
			controlled(t, cl, "RESUME CONSUMER gw", true)
			if state, pausedAt := pauseState(t, cl, consumer("gw")); state != "ACTIVE" || !proto.Equal(pausedAt, nullValue()) {
				t.Errorf("after RESUME gw is %s at %v, want ACTIVE at NULL", state, pausedAt)
			}
			controlled(t, cl, "RESUME CONSUMER gw", false)
			if got := paused("gw"); !mapsEqual(got, map[string]float64{"object_type=CONSUMER;": 0}) {
				t.Errorf("osmia_delivery_paused of the resumed gw = %v, want 0", got)
			}
			cl.execDDL(t, sqlStep("DROP QUEUE tq"))
			if got := paused("tq"); len(got) != 0 {
				t.Errorf("osmia_delivery_paused of the dropped tq = %v, want no series", got)
			}
		},
	})
}

// PAUSE and RESUME name an object of their kind: a Queue for PAUSE CONSUMER,
// a Consumer for PAUSE QUEUE, and a name of nothing fail with
// OBJECT_NOT_FOUND. They go through Control alone: ExecuteTx,
// ExecuteCatalogTx, Query, and ControlJob refuse them with INVALID_REQUEST.
// A catalog version that the catalog has not reached fails with
// INVALID_VALUE.
func TestConsumerPauseNamesItsObjectAndGoesThroughControl(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM g "+globalEvents), sqlStep("CREATE CONSUMER gw ON g"), sqlStep("CREATE QUEUE gq "+globalEvents))
			for _, tc := range []struct{ sql, objectType, name string }{
				{"PAUSE CONSUMER gq", "CONSUMER", "public.gq"},
				{"RESUME QUEUE gw", "QUEUE", "public.gw"},
				{"PAUSE CONSUMER none", "CONSUMER", "public.none"},
			} {
				wantError(t, tc.sql, cl.control(t, &osmiav1.ControlRequest{Sql: tc.sql}), connect.CodeNotFound, "OBJECT_NOT_FOUND",
					map[string]string{"objectType": tc.objectType, "objectName": tc.name})
			}
			invalid := func(what string, got outcome) {
				t.Helper()
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%s = %v, want INVALID_ARGUMENT with INVALID_REQUEST", what, got)
				}
			}
			invalid("ExecuteTx of PAUSE CONSUMER", cl.executeTx(t, sqlBatch("PAUSE CONSUMER gw")))
			catalogTx, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("RESUME QUEUE gq")})
			invalid("ExecuteCatalogTx of RESUME QUEUE", record(t, "ExecuteCatalogTx", catalogTx, err))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "PAUSE QUEUE gq"})
			invalid("Query of PAUSE QUEUE", got)
			job, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE CONSUMER gw"})
			invalid("ControlJob of PAUSE CONSUMER", record(t, "ControlJob", job, err))
			invalid("Control of a parameter of PAUSE CONSUMER", cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER gw", Params: map[string]*osmiav1.Value{"p": int64Value(1)}}))
			ctx, info := connect.NewClientContext(t.Context())
			info.RequestHeader().Add(minCatalogVersionHeader, strconv.FormatUint(1<<62, 10))
			res, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER gw"})
			wantError(t, "PAUSE CONSUMER with a catalog version ahead of the catalog", record(t, "Control", res, err), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{})
			rows := cl.queryNotRecorded(t, "", "SELECT state FROM system.consumer_stats WHERE consumer_name = 'gw'")
			if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "ACTIVE" {
				t.Errorf("after the failures gw is %v, want ACTIVE", rows)
			}
		},
	})
}

// A paused Consumer gives no event to the connected worker, whose stream
// stays open. Its deliveries in process take ACK and Extend. A delivery
// whose ack_wait passes ends: at max_deliver, its event moves to the DLQ,
// and REDRIVE moves it back, to wait. EMIT adds events that wait. RESUME
// gives the waiting events to the worker at once, with no new credit and
// no new event.
func TestConsumerPauseHoldsTheDeliveriesUntilResume(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs "+globalEvents), sqlStep("CREATE CONSUMER w ON jobs SET ack_wait = 10s, max_deliver = 1"))
		cs := g.consume(t, "w")
		cs.credit(t, 10)
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type) VALUES ('e1')"), sqlStep("EMIT INTO jobs (type) VALUES ('e2')"), sqlStep("EMIT INTO jobs (type) VALUES ('e3')"))
		got := byType(t, cs.take(t, 3))
		controlled(t, cl, "PAUSE CONSUMER w", true)
		g.settleOK(t, ackAction(got["e1"].GetReceipt()))
		if res := cl.extend(t, &osmiav1.ExtendRequest{Receipt: got["e2"].GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "w"}}); res.code != 0 {
			t.Fatalf("Extend of a delivery of the paused consumer = %v, want a response", res)
		}
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type) VALUES ('e4')"))
		advance(11 * time.Second)
		var rows []*osmiav1.Row
		if !procrunner.Until(streamPatience, func() bool {
			rows = cl.queryNotRecorded(t, "", "SELECT dead_letter_count FROM system.consumer_stats")
			return len(rows) == 1 && rows[0].GetValues()[0].GetUint64Value() == 2
		}) {
			t.Fatalf("after ack_wait the DLQ of the paused consumer has %v, want the 2 events in process", rows)
		}
		cl.batchIn(t, "", sqlStep("REDRIVE FROM dead_letters(w)"))
		cs.quiet(t)
		stats := cl.queryNotRecorded(t, "", "SELECT state, pending_count, inflight_count, dead_letter_count FROM system.consumer_stats")
		want := values(stringValue("PAUSED"), uint64Value(3), uint64Value(0), uint64Value(0))
		if len(stats) != 1 || !proto.Equal(stats[0], want) {
			t.Fatalf("system.consumer_stats of the paused consumer = %v, want %v", stats, want)
		}
		controlled(t, cl, "RESUME CONSUMER w", true)
		got = byType(t, cs.take(t, 3))
		for _, typ := range []string{"e2", "e3", "e4"} {
			if got[typ] == nil {
				t.Errorf("after RESUME the worker got %v, want e2, e3, and e4", got)
			}
		}
	}))
}
