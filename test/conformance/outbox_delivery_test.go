package conformance

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file send EMIT ASYNC INTO and check what the receivers
// store: Consumers of the target Streams and the target Queues take the
// events. The delivery runs after the commit of the sender, so a test waits
// for the events as a worker does, or checks the outbox while PAUSE OUTBOX
// or a fence holds the events.

// deliveryTargets are the statements that create the targets of the tests
// of the delivery, and a Consumer of each Stream: shop_events and jobs have
// TENANT KEY of two tenant types, and global_events and gq have none.
var deliveryTargets = []*osmiav1.SqlStep{
	sqlStep(createTKString), sqlStep(createTKInt64),
	sqlStep("CREATE STREAM shop_events (ws tk_string, n INT64) TENANT KEY (ws)"),
	sqlStep("CREATE QUEUE jobs (k tk_int64, n INT64) TENANT KEY (k)"),
	sqlStep("CREATE STREAM global_events (n INT64)"),
	sqlStep("CREATE QUEUE gq (n INT64)"),
	sqlStep("CREATE CONSUMER se ON shop_events"),
	sqlStep("CREATE CONSUMER ge ON global_events"),
}

// takeEvents takes n events from the Consumer or the Queue name through a
// new stream of Consume, and returns them as "<tenant>:<n>" in the order of
// their seq.
func (c *client) takeEvents(t *testing.T, name string, n int) ([]string, []*osmiav1.DeliveredMessage) {
	t.Helper()
	cs := c.consume(t, name)
	cs.credit(t, uint32(n+1))
	got := cs.take(t, n)
	slices.SortFunc(got, func(a, b *osmiav1.DeliveredMessage) int {
		if a.GetTenant().GetId() != b.GetTenant().GetId() {
			return strings.Compare(a.GetTenant().GetId(), b.GetTenant().GetId())
		}
		return cmp.Compare(a.GetSeq(), b.GetSeq())
	})
	var out []string
	for _, m := range got {
		out = append(out, fmt.Sprintf("%s:%d", m.GetTenant().GetId(), deliveredValue(m, "n").GetInt64Value()))
	}
	cs.quiet(t)
	cs.close(t)
	return out, got
}

// EMIT ASYNC INTO from a tenant of each tenant type and from the Global
// Shard reaches each Stream and Queue of each partition once: with the
// event ID and the commit time of the sender, after that commit time, and
// with the ordering key and the headers of the emit. The events of one
// sender for one receiver and one target come in the order of their emits,
// across the rows of FROM in the order of ORDER BY. A transaction that
// fails emits nothing, and the steps of CommitTx emit at its commit.
func TestEmitAsyncDeliversToEveryPartition(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, append(slices.Clone(deliveryTargets),
			sqlStep("CREATE TABLE holders (ws tk_string, id INT64, shop tk_string, PRIMARY KEY (ws, id)) TENANT KEY (ws)"))...)
		cl.batchIn(t, "acme", sqlStep("INSERT INTO holders (id, shop) VALUES (11, 'beta'), (10, 'beta')"))
		first := cl.emitIn(t, "acme",
			sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', 1) ORDERING KEY 'o' HEADERS MAP['h' => 'v'] RETURNING _event_id, _emitted_at"),
			sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', 2)"),
			sqlStep("EMIT ASYNC INTO jobs (k, n) VALUES (7, 3)"),
			sqlStep("EMIT ASYNC INTO global_events (n) VALUES (4)"),
			sqlStep("EMIT ASYNC INTO gq (n) VALUES (5)"),
			sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES (h.shop, h.id) FROM holders AS h ORDER BY h.id"),
		)
		cl.emitIn(t, ofType("tk_int64", "7"), sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 6)"))
		cl.emitIn(t, "",
			sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 7)"),
			sqlStep("EMIT ASYNC INTO jobs (k, n) VALUES (8, 8)"),
			sqlStep("EMIT ASYNC INTO global_events (n) VALUES (9)"),
		)
		failed := cl.executeTx(t, inTenant("acme",
			sqlStep("EMIT ASYNC INTO global_events (n) VALUES (100)"),
			sqlStep("INSERT INTO holders (id, shop) VALUES (10, 'x')")))
		if failed.code == 0 {
			t.Fatalf("a batch with a duplicate key = %v, want a failure", failed)
		}
		tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("acme")})
		if got, _ := tx.commitWithSteps(t, sqlStep("EMIT ASYNC INTO global_events (n) VALUES (12)")); got.code != 0 {
			t.Fatalf("CommitTx with an EMIT ASYNC INTO in its steps = %v, want a commit", got)
		}

		shop, msgs := cl.takeEvents(t, "se", 6)
		if want := []string{"acme:6", "acme:7", "beta:1", "beta:2", "beta:10", "beta:11"}; !slices.Equal(shop, want) && !slices.Equal(shop, []string{"acme:7", "acme:6", "beta:1", "beta:2", "beta:10", "beta:11"}) {
			t.Errorf("the Consumer of shop_events took %v, want %v", shop, want)
		}
		for _, m := range msgs {
			if deliveredValue(m, "n").GetInt64Value() != 1 {
				continue
			}
			ret := first[0].GetRows().GetRows()[0].GetValues()
			if m.GetEventId() != ret[0].GetUuidValue() || !m.GetEmittedAt().AsTime().Equal(ret[1].GetTimestampValue().AsTime()) ||
				m.GetOrderingKey() != "o" || !maps.Equal(m.GetHeaders(), map[string]string{"h": "v"}) {
				t.Errorf("the first event of acme for beta is %v, want the event ID and the commit time %v of its RETURNING, the ordering key o, and the header h", m, ret)
			}
		}
		global, _ := cl.takeEvents(t, "ge", 3)
		if want := []string{":4", ":9", ":12"}; !sameElements(global, want) {
			t.Errorf("the Consumer of global_events took %v, want %v", global, want)
		}
		queued, _ := cl.takeEvents(t, "jobs", 2)
		if want := []string{"7:3", "8:8"}; !slices.Equal(queued, want) {
			t.Errorf("the Queue jobs took %v, want %v", queued, want)
		}
		gq, _ := cl.takeEvents(t, "gq", 1)
		if want := []string{":5"}; !slices.Equal(gq, want) {
			t.Errorf("the Queue gq took %v, want %v", gq, want)
		}
	}))
}

// sameElements reports whether a and b hold the same strings, in any order.
func sameElements(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// outboxRows returns the rows of system.outbox of a CROSS TENANT query,
// without shard_id and oldest_emitted_at, as text in the order of the
// senders, the targets, and the receivers.
func outboxRows(t *testing.T, cl *client) []string {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT source_tenant_type, source_tenant, target_type, target_schema, target_name, target_tenant_type, target_tenant, pending_count, last_error_reason FROM system.outbox")
	var out []string
	for _, r := range rows {
		var parts []string
		for _, v := range r.GetValues() {
			switch v.GetKind().(type) {
			case *osmiav1.Value_Null:
				parts = append(parts, "NULL")
			case *osmiav1.Value_Uint64Value:
				parts = append(parts, fmt.Sprint(v.GetUint64Value()))
			default:
				parts = append(parts, v.GetStringValue())
			}
		}
		out = append(out, strings.Join(parts, " "))
	}
	slices.Sort(out)
	return out
}

// eventually calls done until it reports true, and fails the test when
// consumePatience passes first. The delivery of the outbox runs after the
// commit of the sender, so a test waits for its result on real time.
func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := osClock.Now().Add(consumePatience)
	for !done() {
		if osClock.Now().After(deadline) {
			t.Fatalf("%s did not happen in %s", what, consumePatience)
		}
		pause(t, 5*time.Millisecond)
	}
}

// A fenced receiver holds its events in the outbox of the sender, which
// system.outbox shows with the reason TENANT_FENCED once a try waited, and
// the events of the same sender for another receiver go. UNFENCE TENANT
// lets the held events go, with none lost, in the order of their emits.
func TestEmitAsyncWaitsForAFencedReceiver(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, deliveryTargets...)
		token := fenceToken("beta")
		cl.fenceOf(t, "FENCE TENANT", "beta", token, sqlStep("FENCE TENANT"))
		cl.emitIn(t, "acme",
			sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', 1), ('gamma', 2), ('beta', 3)"),
			sqlStep("EMIT ASYNC INTO gq (n) VALUES (4)"))
		gamma, _ := cl.takeEvents(t, "se", 1)
		if !slices.Equal(gamma, []string{"gamma:2"}) {
			t.Fatalf("the Consumer of shop_events took %v while beta is fenced, want gamma:2", gamma)
		}
		if gq, _ := cl.takeEvents(t, "gq", 1); !slices.Equal(gq, []string{":4"}) {
			t.Fatalf("the Queue gq took %v while beta is fenced, want :4", gq)
		}
		want := "public.tk_string acme STREAM public shop_events public.tk_string beta 2 TENANT_FENCED"
		eventually(t, "the reason TENANT_FENCED in system.outbox", func() bool {
			return slices.Equal(outboxRows(t, cl), []string{want})
		})
		cl.fenceOf(t, "UNFENCE TENANT", "beta", token, sqlStep("UNFENCE TENANT"))
		if beta, _ := cl.takeEvents(t, "se", 2); !slices.Equal(beta, []string{"beta:1", "beta:3"}) {
			t.Errorf("after the unfence the Consumer of shop_events took %v, want beta:1 and beta:3", beta)
		}
		eventually(t, "the empty system.outbox", func() bool { return len(outboxRows(t, cl)) == 0 })
	}))
}

// While PAUSE OUTBOX pauses the delivery, a sender commits its events,
// which wait, and ALTER STREAM adds a column with a default to the target.
// RESUME OUTBOX delivers the events, with the default of the column that
// they did not have, and with the values that they had.
func TestEmitAsyncAfterAnAlterOfThePausedTarget(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, deliveryTargets...)
		controlled(t, cl, "PAUSE OUTBOX", true)
		cl.emitIn(t, "acme", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', 1), ('beta', 2)"))
		if got := outboxRows(t, cl); !slices.Equal(got, []string{"public.tk_string acme STREAM public shop_events public.tk_string beta 2 NULL"}) {
			t.Errorf("system.outbox while the outbox is paused = %q, want the two events for beta without a reason", got)
		}
		cl.execDDL(t, sqlStep("ALTER STREAM shop_events ADD COLUMN note STRING DEFAULT 'none'"))
		controlled(t, cl, "RESUME OUTBOX", true)
		_, got := cl.takeEvents(t, "se", 2)
		for i, m := range got {
			if deliveredValue(m, "n").GetInt64Value() != int64(i+1) || deliveredValue(m, "note").GetStringValue() != "none" {
				t.Errorf("the event %d after RESUME OUTBOX is %v, want n %d and the note of the default none", i, m, i+1)
			}
		}
	}))
}

// The drop of the target of the events in the outbox discards them: the
// server logs outbox_event_discarded with the target and the cause
// target_dropped, for a Stream and for a Queue, counts them in
// osmia_outbox_discarded_events_total of the cause target_dropped, and
// system.outbox has no row of them. A Stream and a Queue of the same names,
// which the drop did not delete, get none of them.
func TestTheDropOfTheTargetDiscardsTheEventsOfEmitAsync(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, deliveryTargets...)
		controlled(t, cl, "PAUSE OUTBOX", true)
		cl.emitIn(t, "acme", sqlStep("EMIT ASYNC INTO global_events (n) VALUES (1), (2)"), sqlStep("EMIT ASYNC INTO gq (n) VALUES (3)"))
		cl.execDDL(t, sqlStep("DROP CONSUMER ge"), sqlStep("DROP STREAM global_events"), sqlStep("DROP QUEUE gq"),
			sqlStep("CREATE STREAM global_events (n INT64)"), sqlStep("CREATE CONSUMER ge ON global_events"), sqlStep("CREATE QUEUE gq (n INT64)"))
		controlled(t, cl, "RESUME OUTBOX", true)
		logged := func(lines []outputLine, typ, name string) bool {
			return slices.ContainsFunc(lines, func(l outputLine) bool {
				return l.fields["event"] == "outbox_event_discarded" && l.fields["target_type"] == typ && l.fields["target_schema"] == "public" &&
					l.fields["target_name"] == name && l.fields["cause"] == "target_dropped" && l.fields["level"] == "warn"
			})
		}
		cl.srv.p.await(t, "the log lines of outbox_event_discarded", func(lines []outputLine) bool {
			return logged(lines, "STREAM", "global_events") && logged(lines, "QUEUE", "gq")
		})
		eventually(t, "the empty system.outbox", func() bool { return len(outboxRows(t, cl)) == 0 })
		discarded := consumerSeries(endpointsScrape(t, cl.srv), "osmia_outbox_discarded_events_total", map[string]string{"cause": "target_dropped"})
		var sum float64
		for _, v := range discarded {
			sum += v
		}
		if sum != 3 {
			t.Errorf("osmia_outbox_discarded_events_total with the cause target_dropped = %v, want 3 in all", discarded)
		}
		for _, name := range []string{"ge", "gq"} {
			cs := cl.consume(t, name)
			cs.credit(t, 2)
			cs.quiet(t)
		}
	}))
}

// The outbox of a sender holds a limited amount of events that are not
// delivered for each group of one receiver and one target, and for the
// sender in all. A full group fails an EMIT ASYNC INTO into it with
// TENANT_QUOTA_EXCEEDED, and leaves the sender room for other groups. A
// sender tenant then stops at its own limit with TENANT_QUOTA_EXCEEDED, and
// the Global Shard at its own limit with BUFFER_FULL, each with the limit
// outbox and no object, while another sender still emits. Each limit stops
// an EMIT ASYNC INTO in ExecuteTx, in a dry run, and in a statement of an
// interactive transaction. PAUSE OUTBOX holds the events, so that none is
// delivered. The server runs with the small thresholds of the test-only
// build, so that kilobytes of events reach the limits.
func TestEmitAsyncStopsAtTheLimitsOfTheGroupAndOfTheSender(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the limits of the outbox do not depend on the entry point"),
		config: AllConfigs(),
		send:   BatchOnly("dry_run and a statement of an interactive transaction are in ExecuteTx and Transaction"),
		run: func(t *testing.T, c combination) {
			s, _ := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, asyncTargets...)
			controlled(t, cl, "PAUSE OUTBOX", true)
			note := strings.Repeat("p", 1000)
			emit := func(rcv string) *osmiav1.SqlStep {
				return sqlStep("EMIT ASYNC INTO shop_events (ws, n, note) VALUES ('"+rcv+"', 1, $p1)", stringValue(note))
			}
			// fill emits one event at a time from the sender from to the
			// receiver rcv until an emit fails, and returns the number of
			// the events that it emitted and the failure.
			const most = 64
			fill := func(from, rcv string) (int, outcome) {
				t.Helper()
				for n := range most {
					if got := cl.executeTx(t, inTenant(from, emit(rcv))); got.code != 0 {
						return n, got
					}
				}
				t.Fatalf("the outbox of the sender %q took %d events of 1,000 bytes for the receiver %s, more than the small thresholds hold", from, most, rcv)
				return 0, outcome{}
			}
			quota := failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"limit": "outbox", "stepIndex": "0"}}
			full := failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"limit": "outbox", "stepIndex": "0"}}
			// stopped checks that an emit from the sender from to the
			// receiver rcv fails with want in a dry run, and in a statement
			// of an interactive transaction, whose failure has no step
			// index.
			stopped := func(what, from, rcv string, want failure) {
				t.Helper()
				dry := inTenant(from, emit(rcv))
				dry.DryRun = true
				checkFailure(t, "a dry run of "+what, cl.executeTx(t, dry), want)
				got, _ := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(from)}).execute(t, emit(rcv))
				checkFailure(t, what+" in an interactive transaction", got, failure{code: want.code, reason: want.reason, metadata: map[string]string{"limit": "outbox"}})
			}

			n, got := fill("acme", "r0")
			if n == 0 {
				t.Fatalf("the outbox of acme took no event for r0, and failed with %v", got)
			}
			checkFailure(t, "an EMIT ASYNC INTO into a full group", got, quota)
			stopped("an EMIT ASYNC INTO into a full group", "acme", "r0", quota)
			for k := 1; ; k++ {
				if k == most {
					t.Fatalf("the outbox of acme took events for %d receivers, more than the small thresholds hold", k)
				}
				n, got := fill("acme", fmt.Sprintf("r%d", k))
				if n > 0 {
					checkFailure(t, "an EMIT ASYNC INTO into a full group", got, quota)
					continue
				}
				if k == 1 {
					t.Fatalf("a full group of acme left no room for another receiver: %v", got)
				}
				checkFailure(t, "an EMIT ASYNC INTO of a sender tenant over its limit", got, quota)
				stopped("an EMIT ASYNC INTO of a sender tenant over its limit", "acme", fmt.Sprintf("r%d", k), quota)
				break
			}
			cl.emitIn(t, "beta", emit("r0"))

			for k := 0; ; k++ {
				if k == most {
					t.Fatalf("the outbox of the Global Shard took events for %d receivers, more than the small thresholds hold", k)
				}
				n, got := fill("", fmt.Sprintf("g%d", k))
				if got.reason == quota.reason {
					checkFailure(t, "an EMIT ASYNC INTO of the Global Shard into a full group", got, quota)
					continue
				}
				if k == 0 && n == 0 {
					t.Fatalf("the outbox of the Global Shard took no event: %v", got)
				}
				checkFailure(t, "an EMIT ASYNC INTO of the Global Shard over its limit", got, full)
				break
			}
			checkFailure(t, "an EMIT ASYNC INTO of the Global Shard over its limit", cl.executeTx(t, inTenant("", emit("fresh"))), full)
			stopped("an EMIT ASYNC INTO of the Global Shard over its limit", "", "fresh", full)
			cl.emitIn(t, "gamma", emit("g0"))
		},
	})
}
