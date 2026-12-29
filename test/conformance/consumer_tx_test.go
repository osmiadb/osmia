package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"google.golang.org/protobuf/proto"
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
	return sqlStep("EMIT INTO jobs (type, payload) VALUES ('" + typ + "', X'')")
}

// byType returns the deliveries ms by the TYPE of their events. It fails the
// test when two have the same TYPE.
func byType(t *testing.T, ms []*osmiav1.DeliveredMessage) map[string]*osmiav1.DeliveredMessage {
	t.Helper()
	out := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range ms {
		if _, ok := out[typeOf(m)]; ok {
			t.Fatalf("two deliveries of the TYPE %s in %v", typeOf(m), ms)
		}
		out[typeOf(m)] = m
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
	sql := "EMIT INTO jobs (type, payload) VALUES ('" + typ + "', X'') VISIBLE AFTER INTERVAL '1 hour'"
	if name != "" {
		sql += " NAMED '" + name + "'"
	}
	res := c.sendNotRecorded(t, inTenant("", sqlStep(sql+" RETURNING _receipt")))
	return receiptOf(t, res.GetResults()[0]).GetStringValue()
}

// tenantJobs are the statements that create the Stream tjobs with TENANT
// KEY and its Consumer tw with the settings settings, or none for "".
func tenantJobs(settings string) []*osmiav1.SqlStep {
	return []*osmiav1.SqlStep{sqlStep(createTKString), sqlStep("CREATE STREAM tjobs " + tenantEvents), sqlStep("CREATE CONSUMER tw ON tjobs" + settings)}
}

// tenantEmitStep returns the EMIT of an event of the TYPE typ to tjobs.
func tenantEmitStep(typ string) *osmiav1.SqlStep {
	return sqlStep("EMIT INTO tjobs (type, payload) VALUES ('" + typ + "', X'')")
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
		cl.execDDL(t, append(tenantJobs(""), sqlStep("CREATE STREAM jobs "+globalEvents), sqlStep("CREATE STREAM out "+globalEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))...)
		cl.emitIn(t, "", emitStep("ack"), emitStep("nak"), emitStep("term"))
		cl.emitIn(t, "acme", tenantEmitStep("tenant"))
		cs := worker.consume(t, "w")
		cs.credit(t, 3)
		got := byType(t, cs.take(t, 3))
		ts := worker.consume(t, "tw")
		ts.credit(t, 1)
		got["tenant"] = ts.next(t)
		receipt := func(typ string) *osmiav1.Value { return stringValue(got[typ].GetReceipt()) }
		cl.emitIn(t, "", sqlStep("INSERT INTO done (id) VALUES (1)"), sqlStep("EMIT INTO out (type, payload) VALUES ('done', X'')"), sqlStep("ACK ON w $p1", receipt("ack")))
		cl.batch(t, sqlStep("INSERT INTO done (id) VALUES (2)"), sqlStep("NAK ON w $p1 DELAY INTERVAL '0 seconds' REASON 'retry'", receipt("nak")))
		cl.batch(t, sqlStep("TERM ON w $p1 REASON 'invalid'", receipt("term")), sqlStep("INSERT INTO done (id) VALUES (3)"))
		cl.batchIn(t, "acme", sqlStep("ACK ON tw $p1", receipt("tenant")))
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
		if typeOf(again) != "nak" || again.GetDeliverCount() != 2 {
			t.Fatalf("after the NAK, the stream got %v, want the second delivery of nak", again)
		}

		req := &osmiav1.ExecuteTxRequest{IdempotencyKey: "settle-once", Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO done (id) VALUES (4)"), sqlStep("ACK ON w $p1", stringValue(again.GetReceipt())),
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
// of a receipt in the transaction with INVALID_REQUEST, by a settlement or by
// a CANCEL. A DELAY of 0 and of
// 24 hours, a REASON of 1 KiB, and a NULL DELAY and REASON commit.
func TestATransactionThatFailsSettlesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, settleScenario(AllConfigs(), EachSendMode(), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, append(tenantJobs(" WITH (max_deliver = 5)"), sqlStep("CREATE STREAM jobs "+globalEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 5)"))...)
		cl.emitIn(t, "", emitStep("a"), emitStep("b"), emitStep("c"))
		cl.emitIn(t, "acme", tenantEmitStep("t"))
		scheduled := stringValue(cl.scheduledReceipt(t, "s", ""))
		cs := worker.consume(t, "w")
		cs.credit(t, 3)
		got := byType(t, cs.take(t, 3))
		ts := worker.consume(t, "tw")
		ts.credit(t, 1)
		got["t"] = ts.next(t)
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
			{"a statement whose assert fails after an ACK", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", a), {Sql: "SELECT * FROM jobs", Assert: matchedEq(0)}}, invalid("ASSERTION_FAILED", 1, "matchedCount", "3")},
			{"an ACK of NULL after an ACK", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", a), sqlStep("ACK ON w NULL")}, invalid("INVALID_VALUE", 1)},
			{"a NAK of a NULL parameter", "", []*osmiav1.SqlStep{sqlStep("NAK ON w $p1", nullValue())}, invalid("INVALID_VALUE", 0)},
			{"an ACK of an INT64", "", []*osmiav1.SqlStep{sqlStep("ACK ON w 1")}, invalid("TYPE_MISMATCH", 0, "sqlOffset", "9")},
			{"a NAK with a DELAY of a STRING", "", []*osmiav1.SqlStep{sqlStep("NAK ON w $p1 DELAY '1 minute'", a)}, invalid("TYPE_MISMATCH", 0, "sqlOffset", "19")},
			{"an ACK of a string that is no receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ON w 'receipt'")}, invalid("RECEIPT_INVALID", 0, "objectType", "CONSUMER", "objectName", "public.w")},
			{"an ACK of the receipt of a scheduled event", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", scheduled)}, invalid("RECEIPT_INVALID", 0, "objectType", "CONSUMER", "objectName", "public.w")},
			{"a CANCEL of the receipt of a delivery", "", []*osmiav1.SqlStep{sqlStep("CANCEL ON jobs RECEIPT $p1", a)}, invalid("RECEIPT_INVALID", 0, "objectType", "STREAM", "objectName", "public.jobs")},
			{"an ACK of an event of a tenant with no tenant ID", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", ta)}, invalid("TENANT_MISMATCH", 0)},
			{"an ACK of an event with no tenant with a tenant ID", "acme", []*osmiav1.SqlStep{sqlStep("ACK ON tw $p1", a)}, invalid("TENANT_MISMATCH", 0)},
			{"an ACK of an event of another tenant", "other", []*osmiav1.SqlStep{sqlStep("ACK ON tw $p1", ta)}, invalid("TENANT_MISMATCH", 0)},
			{"an ACK with a tenant ID on a Consumer without TENANT KEY", "acme", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", ta)}, invalid("INVALID_REQUEST", 0)},
			{"a NAK with a DELAY of -1 microsecond", "", []*osmiav1.SqlStep{sqlStep("NAK ON w $p1 DELAY $p2", a, intervalValue(0, -1000))}, invalid("INVALID_VALUE", 0)},
			{"a NAK with a DELAY of 24 hours and 1 microsecond", "", []*osmiav1.SqlStep{sqlStep("NAK ON w $p1 DELAY $p2", a, intervalValue(int64(nakDelayMax/time.Second), 1000))}, invalid("INVALID_VALUE", 0)},
			{"a NAK with a REASON of 1025 bytes", "", []*osmiav1.SqlStep{sqlStep("NAK ON w $p1 REASON $p2", a, long)}, invalid("INVALID_VALUE", 0)},
			{"a TERM with a REASON of 1025 bytes", "", []*osmiav1.SqlStep{sqlStep("TERM ON w $p1 REASON $p2", a, long)}, invalid("INVALID_VALUE", 0)},
			{"two ACKs of one receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", a), sqlStep("ACK ON w $p1", a)}, invalid("INVALID_REQUEST", 1)},
			{"an ACK and a TERM of one receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", a), sqlStep("TERM ON w $p1", a)}, invalid("INVALID_REQUEST", 1)},
			{"an ACK and a CANCEL of one receipt", "", []*osmiav1.SqlStep{sqlStep("ACK ON w $p1", a), sqlStep("CANCEL ON jobs RECEIPT $p1", a)}, invalid("INVALID_REQUEST", 1)},
			{"a CANCEL and an ACK of one receipt", "", []*osmiav1.SqlStep{sqlStep("CANCEL ON jobs RECEIPT $p1", scheduled), sqlStep("ACK ON w $p1", scheduled)}, invalid("INVALID_REQUEST", 1)},
		} {
			checkFailure(t, f.name, cl.executeTx(t, inTenant(f.tenant, f.steps...)), f.want)
		}
		if r := worker.settleReasons(t, extendAction(a.GetStringValue()), extendAction(ta.GetStringValue())); !slices.Equal(r, []string{"", ""}) {
			t.Fatalf("EXTEND of the deliveries after the transactions that failed = %q, want each in progress", r)
		}
		cl.batch(t, sqlStep("NAK ON w $p1 DELAY $p2 REASON $p3", a, intervalValue(int64(nakDelayMax/time.Second), 0), stringValue(strings.Repeat("r", 1024))))
		cl.batch(t, sqlStep("NAK ON w $p1 DELAY INTERVAL '0 seconds'", b))
		cl.batch(t, sqlStep("NAK ON w $p1 DELAY NULL REASON NULL", c))
		cl.batchIn(t, "acme", sqlStep("TERM ON tw $p1 REASON NULL", ta))
		wantAll(t, "Settle of the receipts that the transactions settled", worker.settleReasons(t,
			ackAction(a.GetStringValue()), ackAction(b.GetStringValue()), ackAction(c.GetStringValue()), ackAction(ta.GetStringValue()),
		), "RECEIPT_INVALID")
		cs.credit(t, 1)
		if again := cs.next(t); typeOf(again) != "b" || again.GetDeliverCount() != 2 {
			t.Errorf("after the NAK with a DELAY of 0, the stream got %v, want the second delivery of b", again)
		}
	}))
}

// The statements of an interactive transaction name a receipt once: a
// settlement and a CANCEL of one receipt fail with INVALID_REQUEST in either
// order, with no stepIndex, and settle nothing.
func TestAnInteractiveTransactionNamesAReceiptOnce(t *testing.T) {
	parallel(t)
	runScenario(t, settleScenario(AllConfigs(), InteractiveOnly("this test opens interactive transactions"), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		cl.emitIn(t, "", emitStep("a"))
		scheduled := stringValue(cl.scheduledReceipt(t, "s", ""))
		cs := worker.consume(t, "w")
		cs.credit(t, 1)
		a := stringValue(cs.next(t).GetReceipt())
		ack := func(r *osmiav1.Value) *osmiav1.SqlStep { return sqlStep("ACK ON w $p1", r) }
		cancel := func(r *osmiav1.Value) *osmiav1.SqlStep { return sqlStep("CANCEL ON jobs RECEIPT $p1", r) }
		for _, f := range []struct {
			name   string
			first  *osmiav1.SqlStep
			second *osmiav1.SqlStep
		}{
			{"an ACK and a CANCEL of one receipt", ack(a), cancel(a)},
			{"a CANCEL and an ACK of one receipt", cancel(scheduled), ack(scheduled)},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, f.first)
			got, _ := tx.execute(t, f.second)
			checkFailure(t, "execute with "+f.name, got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		}
		if r := worker.settleReasons(t, extendAction(a.GetStringValue())); !slices.Equal(r, []string{""}) {
			t.Fatalf("EXTEND of the delivery after the transactions that failed = %q, want it in progress", r)
		}
	}))
}

// The ACK, NAK, TERM, and CANCEL statements of a batch commit with its other
// statements, in their order, and a batch can have settlements alone. An
// error of a settlement has the index of its statement in stepIndex, and a
// failure leaves each delivery in progress. One transaction names a receipt
// once across its statements. An EMIT of a name that a scheduled event holds
// fails before a later CANCEL of that event runs. A batch with an
// idempotency key sent again settles nothing more.
func TestTheSettlementStatementsOfABatch(t *testing.T) {
	parallel(t)
	reason := "the batch with an idempotency key is sent twice, and its replay is a response of ExecuteTx"
	runScenario(t, settleScenario(AllConfigs(), BatchOnly(reason), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, append(tenantJobs(""), sqlStep("CREATE STREAM jobs "+globalEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))...)
		cl.emitIn(t, "", emitStep("ack"), emitStep("nak"), emitStep("term"), emitStep("later"))
		cl.emitIn(t, "acme", tenantEmitStep("tenant"))
		named := cl.scheduledReceipt(t, "named", "n")
		other := cl.scheduledReceipt(t, "other", "")
		cs := worker.consume(t, "w")
		cs.credit(t, 4)
		got := byType(t, cs.take(t, 4))
		ts := worker.consume(t, "tw")
		ts.credit(t, 1)
		got["tenant"] = ts.next(t)
		ack, nak, term, later, tenant := got["ack"].GetReceipt(), got["nak"].GetReceipt(), got["term"].GetReceipt(), got["later"].GetReceipt(), got["tenant"].GetReceipt()
		at := func(i int) map[string]string { return map[string]string{"stepIndex": strconv.Itoa(i)} }
		ackOf := func(r string) *osmiav1.SqlStep { return sqlStep("ACK ON w $p1", stringValue(r)) }
		nakOf := func(r string, delay *osmiav1.Value, reason string) *osmiav1.SqlStep {
			return sqlStep("NAK ON w $p1 DELAY $p2 REASON $p3", stringValue(r), delay, stringValue(reason))
		}
		termOf := func(r, reason string) *osmiav1.SqlStep {
			return sqlStep("TERM ON w $p1 REASON $p2", stringValue(r), stringValue(reason))
		}
		cancelOf := func(r string) *osmiav1.SqlStep { return sqlStep("CANCEL ON jobs RECEIPT $p1", stringValue(r)) }
		emitNamed := sqlStep("EMIT INTO jobs (type, payload) VALUES ('named', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'")
		micros := func(d time.Duration) *osmiav1.Value { return intervalValue(int64(d/time.Second), int32(d%time.Second)) }
		for _, f := range []struct {
			name  string
			steps []*osmiav1.SqlStep
			want  failure
		}{
			{"an ACK and a NAK of one receipt", []*osmiav1.SqlStep{ackOf(ack), nakOf(ack, nullValue(), "")},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at(1)}},
			{"three settlements, two of one receipt", []*osmiav1.SqlStep{ackOf(nak), ackOf(ack), termOf(ack, "")},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at(2)}},
			{"two CANCELs of one receipt", []*osmiav1.SqlStep{cancelOf(other), cancelOf(other)},
				failure{connect.CodeInvalidArgument, "INVALID_REQUEST", at(1)}},
			{"an EMIT of a name, and a CANCEL of the event with the name", []*osmiav1.SqlStep{emitNamed, cancelOf(named)},
				failure{connect.CodeAlreadyExists, "NAMED_EVENT_EXISTS", withField(withField(at(0), "objectType", "STREAM"), "objectName", "public.jobs")}},
			{"an ACK of the receipt of a scheduled event", []*osmiav1.SqlStep{ackOf(ack), ackOf(named)},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", withField(withField(at(1), "objectType", "CONSUMER"), "objectName", "public.w")}},
			{"a CANCEL of the receipt of a delivery", []*osmiav1.SqlStep{cancelOf(ack)},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", withField(withField(at(0), "objectType", "STREAM"), "objectName", "public.jobs")}},
			{"an ACK of an empty receipt", []*osmiav1.SqlStep{ackOf("")},
				failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", withField(withField(at(0), "objectType", "CONSUMER"), "objectName", "public.w")}},
			{"an ACK of an event of a tenant with no tenant ID", []*osmiav1.SqlStep{ackOf(tenant)},
				failure{connect.CodeInvalidArgument, "TENANT_MISMATCH", at(0)}},
			{"a NAK with a DELAY of -1 microsecond", []*osmiav1.SqlStep{nakOf(nak, micros(-time.Microsecond), "")},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at(0)}},
			{"a NAK with a DELAY of 24 hours and 1 microsecond", []*osmiav1.SqlStep{nakOf(nak, micros(nakDelayMax+time.Microsecond), "")},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at(0)}},
			{"a TERM with a REASON of 1025 bytes", []*osmiav1.SqlStep{termOf(term, strings.Repeat("r", 1025))},
				failure{connect.CodeInvalidArgument, "INVALID_VALUE", at(0)}},
		} {
			checkFailure(t, f.name, cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: f.steps}), f.want)
		}
		if r := worker.settleReasons(t, extendAction(ack), extendAction(nak), extendAction(term), extendAction(tenant)); !slices.Equal(r, []string{"", "", "", ""}) {
			t.Fatalf("EXTEND of the deliveries after the batches that failed = %q, want each in progress", r)
		}

		req := &osmiav1.ExecuteTxRequest{
			IdempotencyKey: "settle-once",
			Steps: []*osmiav1.SqlStep{
				sqlStep("INSERT INTO done (id) VALUES (1)"),
				ackOf(ack), nakOf(nak, micros(0), "retry"), termOf(term, strings.Repeat("r", 1024)),
				nakOf(later, micros(nakDelayMax), ""), cancelOf(other),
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
		if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), Steps: []*osmiav1.SqlStep{sqlStep("ACK ON tw $p1", stringValue(tenant))}}); got.code != 0 {
			t.Errorf("a batch of an ACK alone with the tenant of the event = %v, want its commit", got)
		}
		if n := cl.countOf(t, "done"); n != 1 {
			t.Errorf("the table has %d rows after the batch sent twice, want 1", n)
		}
		if n := cl.countOf(t, "scheduled_events(jobs)"); n != 1 {
			t.Errorf("the Stream has %d scheduled events after the CANCEL, want 1: the event with the name", n)
		}
		wantAll(t, "Settle of the receipts that the batches settled", worker.settleReasons(t,
			ackAction(ack), ackAction(nak), ackAction(term), ackAction(later), ackAction(tenant),
		), "RECEIPT_INVALID")
		cl.emitIn(t, "", sqlStep("CANCEL ON jobs RECEIPT $p1", stringValue(named)), sqlStep("EMIT INTO jobs (type, payload) VALUES ('named', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"))
		cs.credit(t, 1)
		if again := cs.next(t); typeOf(again) != "nak" || again.GetDeliverCount() != 2 {
			t.Errorf("after the Nak with a delay of 0, the stream got %v, want the second delivery of nak", again)
		}
		cs.credit(t, 3)
		cs.quiet(t)
	}))
}

// The commit checks that each receipt is still valid, on the state of the
// commit. A delivery whose ack_wait passed is no longer in progress at the
// commit time of its deadline, and a delivery that a worker settled is no
// longer in progress: the whole transaction fails with RECEIPT_INVALID, and
// its table writes take no effect. A settlement on a Consumer that was
// dropped fails with OBJECT_NOT_FOUND, and a receipt of a dropped Consumer
// on a new Consumer of the same name with RECEIPT_INVALID.
func TestTheCommitChecksTheReceiptsOfItsSettlements(t *testing.T) {
	parallel(t)
	runScenario(t, settleClockScenario(EachSendMode(), func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 5)"),
			sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", emitStep("a"))
		cs := worker.consume(t, "w")
		cs.credit(t, 1)
		first := cs.next(t)
		adv(10 * time.Second)
		var lastDelivering []*osmiav1.Row
		if !procrunner.Until(consumePatience, func() bool {
			lastDelivering = cl.queryNotRecorded(t, "", "SELECT delivering_count FROM system.consumer_stats WHERE consumer_name = 'w'")
			return len(lastDelivering) == 1 && lastDelivering[0].GetValues()[0].GetUint64Value() == 0
		}) {
			t.Fatalf("delivering_count did not reach 0 after ack_wait: last rows=%v", lastDelivering)
		}
		stale := failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}}
		got := cl.executeTx(t, inTenant("", sqlStep("INSERT INTO done (id) VALUES (1)"), sqlStep("ACK ON w $p1", stringValue(first.GetReceipt()))))
		checkFailure(t, "a transaction that acks a delivery after expiry committed", got, stale)
		// The expired delivery waits for the backoff of retry_delay_min, 1
		// second, with a jitter of a quarter of it.
		adv(1250 * time.Millisecond)
		cs.credit(t, 1)
		second := cs.next(t)
		if second.GetDeliverCount() != 2 {
			t.Fatalf("after ack_wait, the stream got %v, want the second delivery", second)
		}
		worker.settleOK(t, ackAction(second.GetReceipt()))
		got = cl.executeTx(t, inTenant("", sqlStep("INSERT INTO done (id) VALUES (2)"), sqlStep("TERM ON w $p1", stringValue(second.GetReceipt()))))
		checkFailure(t, "a transaction that terms a delivery that a worker acked", got, stale)
		if n := cl.countOf(t, "done"); n != 0 {
			t.Errorf("the table has %d rows after the transactions with invalid receipts, want none", n)
		}

		cl.emitIn(t, "", emitStep("b"))
		cs.credit(t, 1)
		third := cs.next(t)
		cl.execDDL(t, sqlStep("DROP CONSUMER w"))
		got = cl.executeTx(t, inTenant("", sqlStep("NAK ON w $p1", stringValue(third.GetReceipt()))))
		checkFailure(t, "a NAK on a dropped Consumer", got, failure{connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"stepIndex": "0", "objectType": "CONSUMER", "objectName": "public.w"}})
		cl.execDDL(t, sqlStep("CREATE CONSUMER w ON jobs"))
		got = cl.executeTx(t, inTenant("", sqlStep("NAK ON w $p1", stringValue(third.GetReceipt()))))
		checkFailure(t, "a NAK of a delivery of a dropped Consumer on a new Consumer of its name", got, failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"stepIndex": "0", "objectType": "CONSUMER", "objectName": "public.w"}})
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
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE TABLE done (id INT64, PRIMARY KEY (id))"))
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
		tx.run(t, sqlStep("ACK ON w $p1", receipt))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 || got.response != endOfStream {
			t.Errorf("RollbackTx = %v, want the end of the stream", got)
		}
		inProgress("RollbackTx")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("ACK ON w $p1", receipt))
		if err := tx.stream.Close(); err != nil {
			t.Fatalf("close the stream of Transaction: %v", err)
		}
		awaitNoInteractive(t, s)
		inProgress("the end of the stream before CommitTx")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("SELECT * FROM done WHERE id = 1"))
		tx.run(t, sqlStep("ACK ON w $p1", receipt))
		cl.batch(t, sqlStep("DELETE FROM done WHERE id = 1"))
		tx.run(t, sqlStep("INSERT INTO done (id) VALUES (2)"))
		if got := tx.commit(t); got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
			t.Errorf("CommitTx after a conflicting commit = %v, want TX_CONFLICT", got)
		}
		inProgress("a commit that conflicted")

		tx = cl.begin(t, &osmiav1.BeginTx{})
		emitted := tx.run(t, sqlStep("EMIT INTO jobs (type, payload) VALUES ('s', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"))
		tx.run(t, sqlStep("CANCEL ON jobs RECEIPT $p1", receiptOf(t, emitted)))
		tx.run(t, sqlStep("ACK ON w $p1", receipt))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of an EMIT, its CANCEL, and an ACK = %v, want committed", got)
		}
		if r := cl.settleReasons(t, ackAction(receipt.GetStringValue())); r[0] != "RECEIPT_INVALID" {
			t.Errorf("an ACK of the receipt that the transaction acked = %s, want RECEIPT_INVALID", r[0])
		}
		if n := cl.countOf(t, "scheduled_events(jobs)"); n != 0 {
			t.Errorf("the Stream has %d scheduled events after the CANCEL, want none", n)
		}
		cs.credit(t, 1)
		cs.quiet(t)
	}))
}

// A delivery names its tenant by the tenant type and the tenant ID, and so
// does its receipt: a transaction of the same tenant ID of another tenant
// type that settles it with ACK, NAK, or TERM, or that cancels a scheduled
// event with CANCEL, on a Consumer or a Stream of its own tenant type, fails
// with TENANT_MISMATCH and settles nothing. A transaction of another tenant
// type than the one of the Consumer fails with INVALID_REQUEST. The
// transaction of its own tenant settles it, and Extend with its own tenant
// extends it.
func TestAReceiptBelongsToTheTenantTypeOfItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, settleScenario(AllConfigs(), EachSendMode(), func(t *testing.T, cl, worker *client) {
		cl.execDDL(t, sqlStep(createWorkspaceID), sqlStep(createCustomerID),
			sqlStep("CREATE STREAM wjobs (ws workspace_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"), sqlStep("CREATE CONSUMER w ON wjobs"),
			sqlStep("CREATE STREAM cjobs (cu customer_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (cu)"), sqlStep("CREATE CONSUMER cw ON cjobs"))
		ws, cu := ofType("workspace_id", "42"), ofType("customer_id", "42")
		cl.emitIn(t, ws, sqlStep("EMIT INTO wjobs (type, payload) VALUES ('w', X'')"))
		cl.emitIn(t, cu, sqlStep("EMIT INTO cjobs (type, payload) VALUES ('c', X'')"))
		res := cl.sendNotRecorded(t, inTenant(ws, sqlStep("EMIT INTO wjobs (type, payload) VALUES ('s', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt")))
		scheduled := receiptOf(t, res.GetResults()[0])
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, consumer := range []string{"w", "cw"} {
			cs := worker.consume(t, consumer)
			cs.credit(t, 1)
			m := cs.next(t)
			got[typeOf(m)] = m
		}
		for typ, want := range map[string]*osmiav1.TenantKey{"w": {Type: "public.workspace_id", Id: "42"}, "c": {Type: "public.customer_id", Id: "42"}} {
			if !proto.Equal(got[typ].GetTenant(), want) {
				t.Errorf("the delivery of %s has the tenant %v, want %v", typ, got[typ].GetTenant(), want)
			}
		}
		w, c := stringValue(got["w"].GetReceipt()), stringValue(got["c"].GetReceipt())
		mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}
		for _, f := range []struct {
			tenant string
			step   *osmiav1.SqlStep
		}{
			{cu, sqlStep("ACK ON cw $p1", w)},
			{cu, sqlStep("NAK ON cw $p1", w)},
			{cu, sqlStep("TERM ON cw $p1", w)},
			{cu, sqlStep("CANCEL ON cjobs RECEIPT $p1", scheduled)},
			{ws, sqlStep("ACK ON w $p1", c)},
		} {
			cl.failsIn(t, f.tenant, mismatch, f.step)
		}
		cl.failsIn(t, cu, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("ACK ON w $p1", w))
		if r := worker.settleReasons(t, extendAction(w.GetStringValue()), extendAction(c.GetStringValue())); !slices.Equal(r, []string{"", ""}) {
			t.Fatalf("EXTEND of the deliveries after the transactions that failed = %q, want each in progress", r)
		}
		cl.batchIn(t, ws, sqlStep("ACK ON w $p1", w), sqlStep("CANCEL ON wjobs RECEIPT $p1", scheduled))
		worker.settleOK(t, ackAction(c.GetStringValue()))
		wantAll(t, "Settle of the receipts that were settled", worker.settleReasons(t,
			ackAction(w.GetStringValue()), ackAction(c.GetStringValue()), cancelAction(scheduled.GetStringValue(), "wjobs", ws),
		), "RECEIPT_INVALID")
	}))
}
