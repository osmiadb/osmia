package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file settle deliveries in transactions: with the
// statements ACK, NAK, and TERM, and with the structured settlements of
// ExecuteTx. A worker takes the deliveries with Consume, which is a gRPC
// stream, so each test has a second client on the gRPC entry point for the
// worker, on the same server as the client of the transactions.

// settleScenario is the scenario of a test of the settlements in
// transactions: cl sends the transactions through the entry point and in
// the send mode of the combination, and worker takes the deliveries.
func settleScenario(cfg ConfigAxis, send SendAxis, run func(t *testing.T, cl, worker *client)) scenario {
	return scenario{
		entry:  AllEntryPoints(),
		config: cfg,
		send:   send,
		run: func(t *testing.T, c combination) {
			srv := startIn(t, c.configuration)
			run(t, newClient(t, srv, c.entryPoint), newClient(t, srv, entryGRPC))
		},
	}
}

func settleClockScenario(send SendAxis, run func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time)) scenario {
	return scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   send,
		run: func(t *testing.T, c combination) {
			srv, _, adv := startClockControlledIn(t, c.configuration)
			run(t, newClient(t, srv, c.entryPoint), newClient(t, srv, entryGRPC), adv)
		},
	}
}

// emitStep returns the statement that emits an event of the TYPE typ to the
// Stream jobs.
func emitStep(typ string) *osmiav1.SqlStep {
	return sqlStep("EMIT INTO jobs TYPE '" + typ + "' PAYLOAD X''")
}

// byType returns the deliveries ms by the TYPE of their events. It fails the
// test when two have the same TYPE.
func byType(t *testing.T, ms []*osmiav1.DeliveredMessage) map[string]*osmiav1.DeliveredMessage {
	t.Helper()
	out := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range ms {
		if _, ok := out[m.GetType()]; ok {
			t.Fatalf("two deliveries of the TYPE %s in %v", m.GetType(), ms)
		}
		out[m.GetType()] = m
	}
	return out
}

// countOf returns the number of the rows of from, a FROM item, that a
// transaction with no tenant ID reads.
func (c *client) countOf(t *testing.T, from string) int64 {
	t.Helper()
	r := c.batch(t, sqlStep("SELECT count(*) AS n FROM "+from))[0]
	return r.GetRows().GetRows()[0].GetValues()[0].GetInt64Value()
}

// scheduledReceipt emits an event of the TYPE typ to the Stream jobs that
// becomes visible in an hour, with the name name or none for "", and
// returns its receipt.
func (c *client) scheduledReceipt(t *testing.T, typ, name string) string {
	t.Helper()
	sql := "EMIT INTO jobs TYPE '" + typ + "' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour'"
	if name != "" {
		sql += " NAMED '" + name + "'"
	}
	res := c.sendNotRecorded(t, inTenant("", sqlStep(sql+" RETURNING receipt")))
	return receiptOf(t, res.GetResults()[0]).GetStringValue()
}

// The structured settlements of ExecuteTx.
func ackSettlement(receipt string) *osmiav1.Settlement {
	return &osmiav1.Settlement{Receipt: receipt, Action: &osmiav1.Settlement_Ack{Ack: &osmiav1.Ack{}}}
}

func nakSettlement(receipt string, delay *durationpb.Duration, reason string) *osmiav1.Settlement {
	return &osmiav1.Settlement{Receipt: receipt, Action: &osmiav1.Settlement_Nak{Nak: &osmiav1.Nak{Delay: delay, Reason: reason}}}
}

func termSettlement(receipt, reason string) *osmiav1.Settlement {
	return &osmiav1.Settlement{Receipt: receipt, Action: &osmiav1.Settlement_Term{Term: &osmiav1.Term{Reason: reason}}}
}

func cancelSettlement(receipt string) *osmiav1.Settlement {
	return &osmiav1.Settlement{Receipt: receipt, Action: &osmiav1.Settlement_Cancel{Cancel: &osmiav1.Cancel{}}}
}

// wantAll fails the test unless each of got is want.
func wantAll(t *testing.T, what string, got []string, want string) {
	t.Helper()
	for i, g := range got {
		if g != want {
			t.Errorf("%s: the result %d is %q, want %q in each of %q", what, i, g, want, got)
		}
	}
}

// nakDelayMax is the longest DELAY of a NAK, 24 hours.
const nakDelayMax = 24 * time.Hour

// ACK, NAK, and TERM in a transaction commit with its table writes and its
// EMITs, and settle the deliveries at the commit: an ACK and a TERM end the
// delivery, so the event does not come again, and a NAK with a DELAY of 0
// makes it come again at once. A transaction with a tenant ID settles the
// events of its tenant. A receipt that a transaction settled is no longer
// valid. A transaction with an idempotency key that settled, sent again,
// gets its first response and settles nothing more.
func TestSettlementsCommitWithTheWritesOfTheirTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, settleScenario(AllConfigs(), EachSendMode(), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs"), sqlStep("CREATE STREAM out"), sqlStep("CREATE CONSUMER w ON jobs (max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", emitStep("ack"), emitStep("nak"), emitStep("term"))
		cl.emitIn(t, "acme", emitStep("tenant"))
		cs := worker.consume(t, "w")
		cs.credit(t, 4)
		got := byType(t, cs.take(t, 4))
		receipt := func(typ string) *osmiav1.Value { return stringValue(got[typ].GetReceipt()) }
		cl.emitIn(t, "", sqlStep("INSERT INTO done (id) VALUES (1)"), sqlStep("EMIT INTO out TYPE 'done' PAYLOAD X''"), sqlStep("ACK ?", receipt("ack")))
		cl.batch(t, sqlStep("INSERT INTO done (id) VALUES (2)"), sqlStep("NAK ? DELAY INTERVAL '0 seconds' REASON 'retry'", receipt("nak")))
		cl.batch(t, sqlStep("TERM ? REASON 'invalid'", receipt("term")), sqlStep("INSERT INTO done (id) VALUES (3)"))
		cl.batchIn(t, "acme", sqlStep("ACK ?", receipt("tenant")))
		if n := cl.countOf(t, "done"); n != 3 {
			t.Errorf("the table has %d rows after the transactions that settled, want 3", n)
		}
		if n := cl.countOf(t, "out"); n != 1 {
			t.Errorf("the Stream out has %d events after the transaction that acked, want 1", n)
		}
		wantAll(t, "Settle of the receipts that the transactions settled", worker.settleReasons(t,
			ackAction(got["ack"].GetReceipt()), ackAction(got["nak"].GetReceipt()), ackAction(got["term"].GetReceipt()), ackAction(got["tenant"].GetReceipt()),
		), "RECEIPT_INVALID")
		cs.credit(t, 1)
		again := cs.next(t)
		if again.GetType() != "nak" || again.GetDeliverCount() != 2 {
			t.Fatalf("after the NAK, the stream got %v, want the second delivery of nak", again)
		}

		req := &osmiav1.ExecuteTxRequest{IdempotencyKey: "settle-once", Statements: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO done (id) VALUES (4)"), sqlStep("ACK ?", stringValue(again.GetReceipt())),
		}}
		// A resend of an interactive transaction gets its first commit
		// alone, and a resend of a batch the results of its statements too,
		// so the calls are not recorded.
		if res := cl.sendNotRecorded(t, req); res.GetReplayed() {
			t.Fatalf("the transaction with an idempotency key = %v, want its first commit", res)
		}
		if res := cl.sendNotRecorded(t, req); !res.GetReplayed() {
			t.Errorf("the transaction with the idempotency key sent again = %v, want the first commit, replayed", res)
		}
		if n := cl.countOf(t, "done"); n != 4 {
			t.Errorf("the table has %d rows after the transaction sent twice, want 4", n)
		}
		cs.credit(t, 4)
		cs.quiet(t)
	}))
}

// A transaction that fails settles nothing: each delivery stays in
// progress. A statement fails at once when it breaks a rule of its parts: a
// NULL receipt with INVALID_VALUE, a receipt of another type than STRING
// with TYPE_MISMATCH, a string that is not the receipt of a delivery with
// RECEIPT_INVALID, the receipt of an event of another tenant than the
// transaction with TENANT_MISMATCH, a DELAY outside the range from 0 to 24
// hours and a REASON longer than 1 KiB with INVALID_VALUE, and a second use
// of a receipt in the transaction with INVALID_REQUEST. A DELAY of 0 and of
// 24 hours, a REASON of 1 KiB, and a NULL DELAY and REASON commit.
func TestATransactionThatFailsSettlesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, settleScenario(AllConfigs(), EachSendMode(), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs"), sqlStep("CREATE CONSUMER w ON jobs (max_deliver = 5)"))
		cl.emitIn(t, "", emitStep("a"), emitStep("b"), emitStep("c"))
		cl.emitIn(t, "acme", emitStep("t"))
		scheduled := stringValue(cl.scheduledReceipt(t, "s", ""))
		cs := worker.consume(t, "w")
		cs.credit(t, 4)
		got := byType(t, cs.take(t, 4))
		a, b, c, ta := stringValue(got["a"].GetReceipt()), stringValue(got["b"].GetReceipt()), stringValue(got["c"].GetReceipt()), stringValue(got["t"].GetReceipt())
		long := stringValue(strings.Repeat("r", 1025))
		invalid := func(reason string, step int, extra ...string) failure {
			meta := map[string]string{"stepIndex": strconv.Itoa(step)}
			for i := 0; i < len(extra); i += 2 {
				meta[extra[i]] = extra[i+1]
			}
			code := connect.CodeInvalidArgument
			if reason == "RECEIPT_INVALID" || reason == "ASSERTION_FAILED" {
				code = connect.CodeFailedPrecondition
			}
			return failure{code, reason, meta}
		}
		for _, f := range []struct {
			name   string
			tenant string
			steps  []*osmiav1.SqlStep
			want   failure
		}{
			{"a statement whose assert fails after an ACK", "", []*osmiav1.SqlStep{sqlStep("ACK ?", a), {Sql: "SELECT * FROM jobs", Assert: countEq(0)}}, invalid("ASSERTION_FAILED", 1)},
			{"an ACK of NULL after an ACK", "", []*osmiav1.SqlStep{sqlStep("ACK ?", a), sqlStep("ACK NULL")}, invalid("INVALID_VALUE", 1)},
			{"a NAK of a NULL parameter", "", []*osmiav1.SqlStep{sqlStep("NAK ?", nullValue())}, invalid("INVALID_VALUE", 0)},
			{"an ACK of an INT64", "", []*osmiav1.SqlStep{sqlStep("ACK 1")}, invalid("TYPE_MISMATCH", 0, "sqlOffset", "4")},
			{"a NAK with a DELAY of a STRING", "", []*osmiav1.SqlStep{sqlStep("NAK ? DELAY '1 minute'", a)}, invalid("TYPE_MISMATCH", 0, "sqlOffset", "12")},
			{"an ACK of a string that is no receipt", "", []*osmiav1.SqlStep{sqlStep("ACK 'receipt'")}, invalid("RECEIPT_INVALID", 0)},
			{"an ACK of the receipt of a scheduled event", "", []*osmiav1.SqlStep{sqlStep("ACK ?", scheduled)}, invalid("RECEIPT_INVALID", 0)},
			{"a CANCEL of the receipt of a delivery", "", []*osmiav1.SqlStep{sqlStep("CANCEL ?", a)}, invalid("RECEIPT_INVALID", 0)},
			{"an ACK of an event of a tenant with no tenant ID", "", []*osmiav1.SqlStep{sqlStep("ACK ?", ta)}, invalid("TENANT_MISMATCH", 0)},
			{"an ACK of an event with no tenant with a tenant ID", "acme", []*osmiav1.SqlStep{sqlStep("ACK ?", a)}, invalid("TENANT_MISMATCH", 0)},
			{"an ACK of an event of another tenant", "other", []*osmiav1.SqlStep{sqlStep("ACK ?", ta)}, invalid("TENANT_MISMATCH", 0)},
			{"a NAK with a DELAY of -1 microsecond", "", []*osmiav1.SqlStep{sqlStep("NAK ? DELAY ?", a, intervalValue(0, -1000))}, invalid("INVALID_VALUE", 0)},
			{"a NAK with a DELAY of 24 hours and 1 microsecond", "", []*osmiav1.SqlStep{sqlStep("NAK ? DELAY ?", a, intervalValue(int64(nakDelayMax/time.Second), 1000))}, invalid("INVALID_VALUE", 0)},
			{"a NAK with a REASON of 1025 bytes", "", []*osmiav1.SqlStep{sqlStep("NAK ? REASON ?", a, long)}, invalid("INVALID_VALUE", 0)},
			{"a TERM with a REASON of 1025 bytes", "", []*osmiav1.SqlStep{sqlStep("TERM ? REASON ?", a, long)}, invalid("INVALID_VALUE", 0)},
			{"two ACKs of one receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ?", a), sqlStep("ACK ?", a)}, invalid("INVALID_REQUEST", 1)},
			{"an ACK and a TERM of one receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ?", a), sqlStep("TERM ?", a)}, invalid("INVALID_REQUEST", 1)},
		} {
			checkFailure(t, f.name, cl.executeTx(t, inTenant(f.tenant, f.steps...)), f.want)
		}
		if r := worker.settleReasons(t, extendAction(a.GetStringValue()), extendAction(ta.GetStringValue())); !slices.Equal(r, []string{"", ""}) {
			t.Fatalf("EXTEND of the deliveries after the transactions that failed = %q, want each in progress", r)
		}
		cl.batch(t, sqlStep("NAK ? DELAY ? REASON ?", a, intervalValue(int64(nakDelayMax/time.Second), 0), stringValue(strings.Repeat("r", 1024))))
		cl.batch(t, sqlStep("NAK ? DELAY INTERVAL '0 seconds'", b))
		cl.batch(t, sqlStep("NAK ? DELAY NULL REASON NULL", c))
		cl.batchIn(t, "acme", sqlStep("TERM ? REASON NULL", ta))
		wantAll(t, "Settle of the receipts that the transactions settled", worker.settleReasons(t,
			ackAction(a.GetStringValue()), ackAction(b.GetStringValue()), ackAction(c.GetStringValue()), ackAction(ta.GetStringValue()),
		), "RECEIPT_INVALID")
		cs.credit(t, 1)
		if again := cs.next(t); again.GetType() != "b" || again.GetDeliverCount() != 2 {
			t.Errorf("after the NAK with a DELAY of 0, the stream got %v, want the second delivery of b", again)
		}
	}))
}

// The structured settlements of ExecuteTx run after its statements, its
// appends, and its emits, each in their order, and commit with them: Ack,
// Nak, and Term settle a delivery as ACK, NAK, and TERM do, and Cancel
// cancels a scheduled event as CANCEL does. A batch can have settlements
// alone. An error of a settlement has its index in settlementIndex, and a
// failure leaves each delivery in progress. One transaction names a receipt
// once across its statements and its settlements. A batch with DDL takes no
// settlement. A structured emit of a name that a scheduled event holds fails
// before the Cancel of that event runs. A batch with an idempotency key sent
// again settles nothing more.
func TestTheStructuredSettlementsOfABatch(t *testing.T) {
	parallel(t)
	reason := "the settlements of the request are fields of ExecuteTx, which an interactive transaction does not send"
	runScenario(t, settleScenario(AllConfigs(), BatchOnly(reason), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs"), sqlStep("CREATE CONSUMER w ON jobs (max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", emitStep("ack"), emitStep("nak"), emitStep("term"), emitStep("later"))
		cl.emitIn(t, "acme", emitStep("tenant"))
		named := cl.scheduledReceipt(t, "named", "n")
		other := cl.scheduledReceipt(t, "other", "")
		cs := worker.consume(t, "w")
		cs.credit(t, 5)
		got := byType(t, cs.take(t, 5))
		ack, nak, term, later, tenant := got["ack"].GetReceipt(), got["nak"].GetReceipt(), got["term"].GetReceipt(), got["later"].GetReceipt(), got["tenant"].GetReceipt()
		at := func(field string, i int) map[string]string { return map[string]string{field: strconv.Itoa(i)} }
		emitNamed := &osmiav1.EmitMutation{Stream: "jobs", Type: "named", Name: "n", Visibility: &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: durationpb.New(time.Hour)}}
		for _, f := range []struct {
			name string
			req  *osmiav1.ExecuteTxRequest
			want failure
		}{
			{"an ACK and a structured Nak of one receipt",
				&osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("ACK ?", stringValue(ack))}, Settlements: []*osmiav1.Settlement{nakSettlement(ack, nil, "")}},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at("settlementIndex", 0)}},
			{"two structured settlements of one receipt",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{ackSettlement(nak), ackSettlement(ack), termSettlement(ack, "")}},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at("settlementIndex", 2)}},
			{"a CANCEL and a structured Cancel of one receipt",
				&osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CANCEL ?", stringValue(other))}, Settlements: []*osmiav1.Settlement{cancelSettlement(other)}},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at("settlementIndex", 0)}},
			{"a structured Emit of a name, and a structured Cancel of the event with the name",
				&osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{emitNamed}, Settlements: []*osmiav1.Settlement{cancelSettlement(named)}},
				failure{connect.CodeAlreadyExists, "NAMED_EVENT_EXISTS", at("emitIndex", 0)}},
			{"a structured Ack of the receipt of a scheduled event",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{ackSettlement(ack), ackSettlement(named)}},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", at("settlementIndex", 1)}},
			{"a structured Cancel of the receipt of a delivery",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{cancelSettlement(ack)}},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", at("settlementIndex", 0)}},
			{"a structured Ack of an empty receipt",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{ackSettlement("")}},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", at("settlementIndex", 0)}},
			{"a structured Ack of an event of a tenant with no tenant ID",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{ackSettlement(tenant)}},
				failure{connect.CodeInvalidArgument, "TENANT_MISMATCH", at("settlementIndex", 0)}},
			{"a settlement with no action",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{ackSettlement(ack), {Receipt: nak}}},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at("settlementIndex", 1)}},
			{"a structured Nak with a delay of -1 microsecond",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{nakSettlement(nak, durationpb.New(-time.Microsecond), "")}},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at("settlementIndex", 0)}},
			{"a structured Nak with a delay of 24 hours and 1 microsecond",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{nakSettlement(nak, durationpb.New(nakDelayMax+time.Microsecond), "")}},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at("settlementIndex", 0)}},
			{"a structured Term with a reason of 1025 bytes",
				&osmiav1.ExecuteTxRequest{Settlements: []*osmiav1.Settlement{termSettlement(term, strings.Repeat("r", 1025))}},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at("settlementIndex", 0)}},
			{"a structured settlement with DDL",
				&osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE more (id INT64, PRIMARY KEY (id))")}, Settlements: []*osmiav1.Settlement{ackSettlement(ack)}},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at("settlementIndex", 0)}},
		} {
			checkFailure(t, f.name, cl.executeTx(t, f.req), f.want)
		}
		if r := worker.settleReasons(t, extendAction(ack), extendAction(nak), extendAction(term), extendAction(tenant)); !slices.Equal(r, []string{"", "", "", ""}) {
			t.Fatalf("EXTEND of the deliveries after the batches that failed = %q, want each in progress", r)
		}

		req := &osmiav1.ExecuteTxRequest{
			IdempotencyKey: "settle-once",
			Statements:     []*osmiav1.SqlStep{sqlStep("INSERT INTO done (id) VALUES (1)")},
			Settlements: []*osmiav1.Settlement{
				ackSettlement(ack), nakSettlement(nak, durationpb.New(0), "retry"), termSettlement(term, strings.Repeat("r", 1024)),
				nakSettlement(later, durationpb.New(nakDelayMax), ""), cancelSettlement(other),
			},
		}
		first, res := cl.executeTxResponse(t, req)
		if first.code != 0 || res.GetReplayed() {
			t.Fatalf("the batch of the settlements = %v, want its commit", first)
		}
		second, res := cl.executeTxResponse(t, req)
		if second.code != 0 || !res.GetReplayed() {
			t.Errorf("the batch of the settlements sent again = %v, want the first response, replayed", second)
		}
		if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: "acme", Settlements: []*osmiav1.Settlement{ackSettlement(tenant)}}); got.code != 0 {
			t.Errorf("a batch of a structured Ack alone with the tenant of the event = %v, want its commit", got)
		}
		if n := cl.countOf(t, "done"); n != 1 {
			t.Errorf("the table has %d rows after the batch sent twice, want 1", n)
		}
		if n := cl.countOf(t, "scheduled_events(jobs)"); n != 1 {
			t.Errorf("the Stream has %d scheduled events after the Cancel, want 1: the event with the name", n)
		}
		wantAll(t, "Settle of the receipts that the batches settled", worker.settleReasons(t,
			ackAction(ack), ackAction(nak), ackAction(term), ackAction(later), ackAction(tenant),
		), "RECEIPT_INVALID")
		cl.emitIn(t, "", sqlStep("CANCEL ?", stringValue(named)), sqlStep("EMIT INTO jobs TYPE 'named' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"))
		cs.credit(t, 1)
		if again := cs.next(t); again.GetType() != "nak" || again.GetDeliverCount() != 2 {
			t.Errorf("after the Nak with a delay of 0, the stream got %v, want the second delivery of nak", again)
		}
		cs.credit(t, 4)
		cs.quiet(t)
	}))
}

// The commit checks that each receipt is still valid, on the state of the
// commit. A delivery whose ack_wait passed is no longer in progress at the
// commit time of its deadline, and a delivery that a worker settled is no
// longer in progress: the whole transaction fails with RECEIPT_INVALID, and
// its table writes take no effect. A receipt of a Consumer that was dropped
// fails with RECEIPT_INVALID too.
func TestTheCommitChecksTheReceiptsOfItsSettlements(t *testing.T) {
	parallel(t)
	runScenario(t, settleClockScenario(EachSendMode(), func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs"), sqlStep("CREATE CONSUMER w ON jobs (ack_wait = '10 seconds', max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", emitStep("a"))
		cs := worker.consume(t, "w")
		cs.credit(t, 1)
		first := cs.next(t)
		adv(10 * time.Second)
		stale := failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{}}
		got := cl.executeTx(t, inTenant("", sqlStep("INSERT INTO done (id) VALUES (1)"), sqlStep("ACK ?", stringValue(first.GetReceipt()))))
		checkFailure(t, "a transaction that acks a delivery at its deadline", got, stale)
		cs.credit(t, 1)
		second := cs.next(t)
		if second.GetDeliverCount() != 2 {
			t.Fatalf("after ack_wait, the stream got %v, want the second delivery", second)
		}
		worker.settleOK(t, ackAction(second.GetReceipt()))
		got = cl.executeTx(t, inTenant("", sqlStep("INSERT INTO done (id) VALUES (2)"), sqlStep("TERM ?", stringValue(second.GetReceipt()))))
		checkFailure(t, "a transaction that terms a delivery that a worker acked", got, stale)
		if n := cl.countOf(t, "done"); n != 0 {
			t.Errorf("the table has %d rows after the transactions with invalid receipts, want none", n)
		}

		cl.emitIn(t, "", emitStep("b"))
		cs.credit(t, 1)
		third := cs.next(t)
		cl.execDDL(t, sqlStep("DROP CONSUMER w"))
		got = cl.executeTx(t, inTenant("", sqlStep("NAK ?", stringValue(third.GetReceipt()))))
		checkFailure(t, "a NAK of a delivery of a dropped Consumer", got, failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"stepIndex": "0"}})
	}))
}

// An interactive transaction that ends with no commit settles nothing: a
// RollbackTx, the end of its stream before CommitTx, and a commit that
// fails with TX_CONFLICT leave the delivery in progress. One transaction
// can EMIT a scheduled event, CANCEL it by the receipt that RETURNING gave,
// and ACK a delivery.
func TestAnInteractiveTransactionWithNoCommitSettlesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs"), sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", emitStep("a"), sqlStep("INSERT INTO done (id) VALUES (1)"))
		cs := cl.consume(t, "w")
		cs.credit(t, 1)
		receipt := stringValue(cs.next(t).GetReceipt())
		inProgress := func(after string) {
			t.Helper()
			if r := cl.settleReasons(t, extendAction(receipt.GetStringValue())); r[0] != "" {
				t.Fatalf("EXTEND of the delivery after %s = %s, want the delivery in progress", after, r[0])
			}
		}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("ACK ?", receipt))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 || got.response != endOfStream {
			t.Errorf("RollbackTx = %v, want the end of the stream", got)
		}
		inProgress("RollbackTx")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("ACK ?", receipt))
		if err := tx.stream.Close(); err != nil {
			t.Fatalf("close the stream of Transaction: %v", err)
		}
		awaitNoInteractive(t, s)
		inProgress("the end of the stream before CommitTx")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("SELECT * FROM done WHERE id = 1"))
		tx.run(t, sqlStep("ACK ?", receipt))
		cl.batch(t, sqlStep("DELETE FROM done WHERE id = 1"))
		tx.run(t, sqlStep("INSERT INTO done (id) VALUES (2)"))
		if got := tx.commit(t); got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
			t.Errorf("CommitTx after a conflicting commit = %v, want TX_CONFLICT", got)
		}
		inProgress("a commit that conflicted")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		emitted := tx.run(t, sqlStep("EMIT INTO jobs TYPE 's' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt"))
		tx.run(t, sqlStep("CANCEL ?", receiptOf(t, emitted)))
		tx.run(t, sqlStep("ACK ?", receipt))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of an EMIT, its CANCEL, and an ACK = %v, want committed", got)
		}
		if r := cl.settleReasons(t, ackAction(receipt.GetStringValue())); r[0] != "RECEIPT_INVALID" {
			t.Errorf("Settle of the receipt that the transaction acked = %s, want RECEIPT_INVALID", r[0])
		}
		if n := cl.countOf(t, "scheduled_events(jobs)"); n != 0 {
			t.Errorf("the Stream has %d scheduled events after the CANCEL, want none", n)
		}
		cs.credit(t, 1)
		cs.quiet(t)
	}))
}
