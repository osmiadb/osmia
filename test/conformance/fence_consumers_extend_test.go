package conformance

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file fence a tenant while a Consumer or a Queue
// delivers its events, and check what the fence does to the deliveries:
// FENCE TENANT gives back the events of the tenant in delivery, the other
// tenants of the shard take their turns while the tenant is fenced, and
// UNFENCE TENANT lets the deliveries of the tenant go on.

// fenceOf sends the statements as one transaction of the tenant with the
// fence_token token, and fails the test unless they commit.
func (c *client) fenceOf(t *testing.T, what, tenant, token string, steps ...*osmiav1.SqlStep) {
	t.Helper()
	res, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tenant), FenceToken: token, Steps: steps})
	if got := outcomeOf(t, "ExecuteTx", res, err); got.code != 0 {
		t.Fatalf("%s = %v, want a commit", what, got)
	}
}

// fenceIDOf returns the fence ID of the fenced tenant, from the
// TENANT_FENCED of a transaction of the tenant without a fence_token.
func (c *client) fenceIDOf(t *testing.T, tenant string) string {
	t.Helper()
	res, err := c.db.ExecuteTx(t.Context(), inTenant(tenant, sqlStep("SELECT 1")))
	got := outcomeOf(t, "ExecuteTx", res, err)
	if got.reason != "TENANT_FENCED" || got.metadata["fenceId"] == "" {
		t.Fatalf("a transaction of the fenced tenant %s without a fence_token = %v, want TENANT_FENCED with the fence ID", tenant, got)
	}
	return got.metadata["fenceId"]
}

// wantTenantFenced fails the test unless got is TENANT_FENCED of the tenant
// of tk_string with the fence ID fenceID.
func wantTenantFenced(t *testing.T, what string, got outcome, tenant, fenceID string) {
	t.Helper()
	if got.code != connect.CodeFailedPrecondition || got.reason != "TENANT_FENCED" || got.metadata["tenantType"] != "public.tk_string" ||
		got.metadata["tenant"] != tenant || got.metadata["fenceId"] != fenceID {
		t.Fatalf("%s = %v, want TENANT_FENCED of the tenant public.tk_string %s with the fence ID %s", what, got, tenant, fenceID)
	}
}

// FENCE TENANT gives back the events of the tenant in delivery of a
// Consumer: each waits for a delivery again with one delivery less, its
// ordering key is free, and its receipt names no delivery, also in a
// transaction with the fence_token. The stream of Consume of the tenant
// alone stays open and gets nothing while the tenant is fenced, and an
// event of the tenant whose DEFER ends during the fence waits too. The other
// tenants of the shard take their turns, and a DEFER of one of them ends
// on time. UNFENCE TENANT lets the stream of the tenant go on without a new
// stream: it gets the given back event with its deliver_count and the
// deferred event. The fences use up no max_deliver: an event at its
// max_deliver comes again after each fence, also after FENCE TENANT FORCE
// takes a fence over.
func TestFenceConsumersGivesBackTheDeliveriesOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
			sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 2, max_inflight_per_tenant = 100)"))
		ts := probeSameShardTenants(t, cl.srv, cl, 3)
		a := ts[0]
		cl.batchIn(t, a,
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('k1', X'') ORDERING KEY 'k'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('k2', X'') ORDERING KEY 'k'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('f', X'')"))
		cl.emitN(t, ts[1], "jobs", ts[1], 4)
		cl.emitN(t, ts[2], "jobs", ts[2], 3)
		mine := cl.consumeFor(t, "w", a)
		mine.credit(t, 10)
		first := mine.take(t, 2)
		byType := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range first {
			byType[typeOf(m)] = m
		}
		if byType["k1"] == nil || byType["f"] == nil {
			t.Fatalf("the first deliveries of %s are %v, want k1 and f", a, eventTypes(first))
		}
		cl.settleOK(t, nakAction(byType["k1"].GetReceipt(), durationpb.New(0), ""))
		k1 := mine.next(t)
		if typeOf(k1) != "k1" || k1.GetDeliverCount() != 2 {
			t.Fatalf("the delivery after the NAK is %v, want k1 with deliver_count 2", k1)
		}
		cl.settleOK(t, &settleAction{kind: "DEFER", receipt: byType["f"].GetReceipt(), delay: durationpb.New(time.Second)})

		ta := fenceToken("a")
		cl.fenceOf(t, "FENCE TENANT", a, ta, sqlStep("FENCE TENANT"))
		fenceID := cl.fenceIDOf(t, a)
		res, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey(a), FenceToken: ta, Steps: []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", stringValue(k1.GetReceipt()))}})
		wantFailure(t, "an ACK with the fence_token of a delivery before the fence", outcomeOf(t, "ExecuteTx", res, err), connect.CodeFailedPrecondition, "RECEIPT_INVALID")
		_, err = cl.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tenantKey(a), Receipt: k1.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "w"}})
		wantTenantFenced(t, "Extend of a delivery of the fenced tenant", outcomeOf(t, "Extend", nil, err), a, fenceID)

		all := cl.consume(t, "w")
		count := map[string]int{}
		var deferred *osmiav1.DeliveredMessage
		for range 7 {
			all.credit(t, 1)
			m := all.next(t)
			tn := m.GetTenant().GetId()
			if tn == a {
				t.Fatalf("the stream of every tenant got %v of the fenced tenant", m)
			}
			count[tn]++
			if deferred == nil && tn == ts[1] {
				deferred = m
			}
			if count[ts[1]] < 4 && count[ts[2]] < 3 && max(count[ts[1]]-count[ts[2]], count[ts[2]]-count[ts[1]]) > 1 {
				t.Fatalf("the tenants that are not fenced have %v deliveries, want a difference of 1 at most", count)
			}
		}
		cl.settleOK(t, &settleAction{kind: "DEFER", receipt: deferred.GetReceipt(), delay: durationpb.New(time.Second)})
		all.credit(t, 1)
		if m := all.next(t); m.GetEventId() != deferred.GetEventId() || m.GetDeferCount() != 1 {
			t.Fatalf("the delivery after the DEFER of %s is %v, want the deferred event", ts[1], m)
		}
		mine.quiet(t)

		cl.fenceOf(t, "UNFENCE TENANT", a, ta, sqlStep("UNFENCE TENANT"))
		got := mine.take(t, 2)
		slices.SortFunc(got, func(x, y *osmiav1.DeliveredMessage) int { return int(x.GetSeq()) - int(y.GetSeq()) })
		if typeOf(got[0]) != "k1" || got[0].GetDeliverCount() != 2 || typeOf(got[1]) != "f" || got[1].GetDeferCount() != 1 {
			t.Fatalf("the deliveries after UNFENCE TENANT are %v, want k1 with deliver_count 2 and f with defer_count 1", got)
		}
		cl.settleOK(t, ackAction(got[1].GetReceipt()))
		k1 = got[0]
		for i, seed := range []string{"b", "c"} {
			token := fenceToken(seed)
			cl.fenceOf(t, "FENCE TENANT", a, ta, sqlStep("FENCE TENANT"))
			cl.fenceOf(t, "FENCE TENANT FORCE with another fence_token", a, token, sqlStep("FENCE TENANT FORCE"))
			cl.fenceOf(t, "UNFENCE TENANT", a, token, sqlStep("UNFENCE TENANT"))
			k1 = mine.next(t)
			if typeOf(k1) != "k1" || k1.GetDeliverCount() != 2 {
				t.Fatalf("the delivery after fence %d is %v, want k1 with deliver_count 2", i, k1)
			}
		}
		cl.settleOK(t, ackAction(k1.GetReceipt()))
		if m := mine.next(t); typeOf(m) != "k2" || m.GetDeliverCount() != 1 {
			t.Fatalf("the delivery after the ACK of k1 is %v, want k2", m)
		}
	}))
}

// FENCE TENANT gives back the events of the tenant in delivery of a Queue,
// and UNFENCE TENANT delivers them again with their deliver_count. The fence
// and the unfence in one transaction give them back too.
func TestFenceQueuesGivesBackTheDeliveriesOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE QUEUE q "+tenantEvents+" WITH (max_deliver = 1)"))
		cl.emitN(t, "a", "q", "e", 1)
		mine := cl.consumeFor(t, "q", "a")
		mine.credit(t, 10)
		first := mine.next(t)
		ta := fenceToken("a")
		cl.fenceOf(t, "FENCE TENANT", "a", ta, sqlStep("FENCE TENANT"))
		mine.quiet(t)
		if got := cl.settleReasons(t, ackAction(first.GetReceipt())); got[0] != "TENANT_FENCED" {
			t.Fatalf("an ACK without the fence_token = %s, want TENANT_FENCED", got[0])
		}
		cl.fenceOf(t, "UNFENCE TENANT", "a", ta, sqlStep("UNFENCE TENANT"))
		again := mine.next(t)
		if again.GetEventId() != first.GetEventId() || again.GetDeliverCount() != 1 {
			t.Fatalf("the delivery after UNFENCE TENANT is %v, want the event again with deliver_count 1", again)
		}
		cl.fenceOf(t, "FENCE TENANT and UNFENCE TENANT", "a", fenceToken("b"), sqlStep("FENCE TENANT"), sqlStep("UNFENCE TENANT"))
		third := mine.next(t)
		if third.GetEventId() != first.GetEventId() || third.GetDeliverCount() != 1 {
			t.Fatalf("the delivery after FENCE TENANT and UNFENCE TENANT is %v, want the event again with deliver_count 1", third)
		}
		if got := cl.settleReasons(t, ackAction(again.GetReceipt()), ackAction(third.GetReceipt())); !slices.Equal(got, []string{"RECEIPT_INVALID", ""}) {
			t.Fatalf("the ACKs of the deliveries before and after the last fence = %q, want RECEIPT_INVALID and success", got)
		}
		mine.quiet(t)
	}))
}

// Extend of a lease of a fenced tenant fails with TENANT_FENCED, with the
// fence ID, whatever the receipt: a delivery, a scheduled event, and a
// string that is no receipt. CANCEL of the scheduled event in a transaction
// with the fence_token takes effect, and another tenant extends its leases.
func TestFenceExtendRejectsTheLeasesOfAFencedTenant(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"))
		receipts := map[string]string{}
		for _, tn := range []string{"a", "b"} {
			res := cl.batchIn(t, tn,
				sqlStep("EMIT INTO jobs (type, payload) VALUES ('now', X'')"),
				sqlStep("EMIT INTO jobs (type, payload) VALUES ('later', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"))
			receipts[tn] = receiptOf(t, res[1]).GetStringValue()
		}
		delivered := map[string]string{}
		for _, tn := range []string{"a", "b"} {
			s := cl.consumeFor(t, "w", tn)
			s.credit(t, 1)
			delivered[tn] = s.next(t).GetReceipt()
		}
		ta := fenceToken("a")
		cl.fenceOf(t, "FENCE TENANT", "a", ta, sqlStep("FENCE TENANT"))
		fenceID := cl.fenceIDOf(t, "a")
		for _, c := range []struct {
			name string
			req  *osmiav1.ExtendRequest
		}{
			{"the delivery", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: delivered["a"], Target: &osmiav1.ExtendRequest_Delivery{Delivery: "w"}}},
			{"the scheduled event", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: receipts["a"], Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "jobs"}}},
			{"a string that is no receipt", &osmiav1.ExtendRequest{Tenant: tenantKey("a"), Receipt: "nope", Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "jobs"}}},
		} {
			res, err := cl.db.Extend(t.Context(), c.req)
			wantTenantFenced(t, "Extend of "+c.name+" of the fenced tenant", outcomeOf(t, "Extend", res, err), "a", fenceID)
		}
		cl.settleOK(t, extendAction(delivered["b"]), extendScheduled(receipts["b"], "jobs", "b"))
		cl.fenceOf(t, "CANCEL with the fence_token", "a", ta, sqlStep("CANCEL ON jobs RECEIPT $p1", stringValue(receipts["a"])))
		cl.fenceOf(t, "UNFENCE TENANT", "a", ta, sqlStep("UNFENCE TENANT"))
		if got := cl.settleReasons(t, extendScheduled(receipts["a"], "jobs", "a"), extendAction(delivered["a"])); !slices.Equal(got, []string{"RECEIPT_INVALID", "RECEIPT_INVALID"}) {
			t.Fatalf("Extend after UNFENCE TENANT of the canceled event and of the given back delivery = %q, want RECEIPT_INVALID", got)
		}
	}))
}
