package conformance

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file emit events with the columns of their Stream or
// Queue, read them with the system columns and LINK, and take them with
// Consume and Extend.

// failsWithin runs the statement st in one batch with the tenant ID tenant,
// and fails the test unless it fails with the code and the reason, and with
// metadata that holds each pair of want.
func (c *client) failsWithin(t *testing.T, tenant string, st *osmiav1.SqlStep, code connect.Code, reason string, want map[string]string) {
	t.Helper()
	got := c.executeTx(t, inTenant(tenant, st))
	match := got.code == code && got.reason == reason
	for k, v := range want {
		match = match && got.metadata[k] == v
	}
	if !match {
		t.Errorf("ExecuteTx of %s with the tenant %q = %+v, want the code %s, the reason %s, and the metadata %v", st.GetSql(), tenant, got, code, reason, want)
	}
}

// An EMIT gives each column of the event the value of its VALUES, or the
// DEFAULT of the column, or NULL, and computes the STORED columns. A Stream
// with TENANT KEY takes the events of the tenant of the request, of its
// tenant type, which fills the column of TENANT KEY; a Stream without it,
// also one with no column, the events of a request without a tenant ID. A
// NULL in a column that does not allow NULL fails with NOT_NULL_VIOLATION,
// a value that breaks a CHECK with CHECK_VIOLATION, another tenant in the
// column of TENANT KEY with TENANT_MISMATCH, and a request of another
// partition with INVALID_REQUEST. An EMIT without (<column>, ...) VALUES
// needs a default for each column. VALUES without the columns, the TYPE and
// PAYLOAD of an untyped Stream, and FROM with two rows of VALUES are not an
// EMIT, and an EMIT ASYNC INTO writes the column of TENANT KEY, which it
// does not fill. The RETURNING of a batch gives
// _caused_by, which the commit gives, as an empty Array.
func TestATypedEmitGivesTheColumnsOfItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the RETURNING of _caused_by needs the commit of a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64),
				sqlStep("CREATE STREAM orders (ws tk_string, id INT64, amount INT64 DEFAULT 10, doubled INT64 AS (amount * 2) STORED, note Nullable(STRING), CONSTRAINT amount_ok CHECK (amount >= 0)) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM numbered (k tk_int64, v INT64) TENANT KEY (k)"),
				sqlStep("CREATE STREAM counts (n INT64)"),
				sqlStep("CREATE STREAM pings"),
				sqlStep("CREATE TABLE src (id INT64, PRIMARY KEY (id))"),
			)
			ret := cl.emitIn(t, "acme",
				sqlStep("EMIT INTO orders (id) VALUES (1)"),
				sqlStep("EMIT INTO orders (id, amount, note) VALUES (2, 3, 'n'), (3, 4, NULL) RETURNING ws, id, doubled, _caused_by"),
			)
			checkResult(t, "the RETURNING of an EMIT of two rows", ret[1], []*osmiav1.Column{
				{Name: "ws", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "doubled", Type: "INT64"}, {Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(stringValue("acme"), int64Value(2), int64Value(6), arrayValue()),
				values(stringValue("acme"), int64Value(3), int64Value(8), arrayValue()),
			}, true)
			cl.checkQueryIn(t, "acme", "SELECT ws, id, amount, doubled, note FROM orders ORDER BY _seq", []*osmiav1.Column{
				{Name: "ws", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "doubled", Type: "INT64"}, {Name: "note", Type: "Nullable(STRING)"},
			}, []*osmiav1.Row{
				values(stringValue("acme"), int64Value(1), int64Value(10), int64Value(20), nullValue()),
				values(stringValue("acme"), int64Value(2), int64Value(3), int64Value(6), stringValue("n")),
				values(stringValue("acme"), int64Value(3), int64Value(4), int64Value(8), nullValue()),
			}, true)
			seven := ofType("tk_int64", "7")
			cl.emitIn(t, seven, sqlStep("EMIT INTO numbered (v) VALUES (1)"))
			cl.checkQueryIn(t, seven, "SELECT k, v FROM numbered", []*osmiav1.Column{{Name: "k", Type: "public.tk_int64"}, {Name: "v", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(7), int64Value(1))}, true)
			cl.emitIn(t, "", sqlStep("EMIT INTO counts (n) VALUES (5)"), sqlStep("EMIT INTO pings"))
			cl.checkQueryIn(t, "", "SELECT count(*) FROM pings", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, true)

			withStream := func(kv ...string) map[string]string {
				m := map[string]string{"objectType": "STREAM", "objectName": "public.orders"}
				for i := 0; i < len(kv); i += 2 {
					m[kv[i]] = kv[i+1]
				}
				return m
			}
			invalid := map[string]string{}
			for _, f := range []struct {
				tenant string
				sql    string
				code   connect.Code
				reason string
				meta   map[string]string
			}{
				{"acme", "EMIT INTO orders (amount) VALUES (1)", connect.CodeFailedPrecondition, "NOT_NULL_VIOLATION", withStream("column", "id")},
				{"acme", "EMIT INTO orders (ws, id) VALUES (NULL, 5)", connect.CodeFailedPrecondition, "NOT_NULL_VIOLATION", withStream("column", "ws")},
				{"acme", "EMIT INTO orders (id, amount) VALUES (5, -1)", connect.CodeFailedPrecondition, "CHECK_VIOLATION", withStream("constraint", "amount_ok")},
				{"acme", "EMIT INTO orders (id, amount) VALUES (5, 1), (6, -1)", connect.CodeFailedPrecondition, "CHECK_VIOLATION", withStream("constraint", "amount_ok", "rowIndex", "1")},
				{"acme", "EMIT INTO orders (ws, id) VALUES ('beta', 5)", connect.CodeInvalidArgument, "TENANT_MISMATCH", invalid},
				{"", "EMIT INTO orders (id) VALUES (5)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{seven, "EMIT INTO orders (id) VALUES (5)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT INTO counts (n) VALUES (1)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT INTO pings", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT INTO orders", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"", "EMIT INTO counts VALUES (1)", connect.CodeInvalidArgument, "SQL_SYNTAX", invalid},
				{"", "EMIT INTO counts TYPE 'e' PAYLOAD X''", connect.CodeInvalidArgument, "SQL_SYNTAX", invalid},
				{"", "EMIT INTO counts (n) VALUES (1), (2) FROM src", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO orders (id) VALUES (5)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
			} {
				cl.failsWithin(t, f.tenant, sqlStep(f.sql), f.code, f.reason, f.meta)
			}
			cl.checkQueryIn(t, "acme", "SELECT count(*) FROM orders", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(3))}, true)
		},
	})
}

// The steps of CommitTx return _caused_by, which the commit gives, as an
// empty Array.
func TestCommitTxStepsReturnTheCauseOfAnEvent(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM counts (n INT64)"))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, res := tx.commitWithSteps(t, sqlStep("EMIT INTO counts (n) VALUES (1) RETURNING n, _caused_by"))
		if got.code != 0 || res == nil {
			t.Fatalf("CommitTx with an EMIT in its steps = %v, want committed", got)
		}
		checkResult(t, "the RETURNING of an EMIT of CommitTx", res.GetResults()[0], []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "_caused_by", Type: "Array(UUID)"}},
			[]*osmiav1.Row{values(int64Value(1), arrayValue())}, true)
	}))
}

// FROM names a Stream, and not a Queue or a Consumer, whose events a
// statement reads with unsettled_events() or dead_letters(): such a FROM
// fails with INVALID_REQUEST, which names the object.
func TestFromOfAQueueOrAConsumerFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE QUEUE q (job STRING)"), sqlStep("CREATE STREAM ev (n INT64)"), sqlStep("CREATE CONSUMER w ON ev"))
			cl.failsWithin(t, "", sqlStep("SELECT * FROM q"), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"objectType": "QUEUE", "objectName": "public.q"})
			cl.failsWithin(t, "", sqlStep("SELECT * FROM w"), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"})
		},
	})
}

// A read of the events of a Stream, of its scheduled events, and of the DLQ
// of its Consumer follows the LINKs of the Stream to a table with TENANT
// KEY, by the column of TENANT KEY and another, and to a SHARED table. A
// link to a row that does not exist gives NULL.
func TestTheReadsOfEventsFollowTheLinksOfTheirStream(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString),
			sqlStep("CREATE TABLE shops (ws tk_string, id INT64, name STRING, PRIMARY KEY (ws, id)) TENANT KEY (ws)"),
			sqlStep("CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED"),
			sqlStep("CREATE STREAM sales (ws tk_string, shop INT64, plan INT64, LINK sh (ws, shop) TO shops, LINK pl (plan) TO plans) TENANT KEY (ws)"),
			sqlStep("CREATE CONSUMER w ON sales"),
		)
		cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
		cl.batchIn(t, "acme", sqlStep("INSERT INTO shops (id, name) VALUES (1, 'main')"))
		cl.emitIn(t, "acme",
			sqlStep("EMIT INTO sales (shop, plan) VALUES (1, 1)"),
			sqlStep("EMIT INTO sales (shop, plan) VALUES (2, 1)"),
			sqlStep("EMIT INTO sales (shop, plan) VALUES (1, 9) VISIBLE AFTER INTERVAL '1 hour'"),
		)
		cs := cl.consumeFor(t, "w", "acme")
		cs.credit(t, 1)
		cl.settleOK(t, termAction(cs.next(t).GetReceipt(), ""))
		cols := []*osmiav1.Column{{Name: "shop", Type: "Nullable(STRING)"}, {Name: "plan", Type: "Nullable(STRING)"}}
		cl.checkQueryIn(t, "acme", "SELECT s.sh.name AS shop, s.pl.name AS plan FROM sales AS s ORDER BY s._seq", cols, []*osmiav1.Row{
			values(stringValue("main"), stringValue("basic")),
			values(nullValue(), stringValue("basic")),
		}, true)
		cl.checkQueryIn(t, "acme", "SELECT s.sh.name AS shop, s.pl.name AS plan FROM scheduled_events(sales) AS s", cols, []*osmiav1.Row{
			values(stringValue("main"), nullValue()),
		}, true)
		cl.checkQueryIn(t, "acme", "SELECT d.sh.name AS shop, d.pl.name AS plan FROM dead_letters(w) AS d", cols, []*osmiav1.Row{
			values(stringValue("main"), stringValue("basic")),
		}, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT s.sh.name AS shop FROM sales AS s WHERE s.ws = 'acme' AND s._seq = 1", cols[:1], []*osmiav1.Row{
			values(stringValue("main")),
		}, true)

		// Without AS, the name of the object of the argument names the item.
		cl.checkQueryIn(t, "acme", "SELECT sales.sh.name AS shop, sales.pl.name AS plan FROM scheduled_events(sales)", cols, []*osmiav1.Row{
			values(stringValue("main"), nullValue()),
		}, true)
		cl.checkQueryIn(t, "acme", "SELECT w.sh.name AS shop, w.pl.name AS plan FROM dead_letters(w)", cols, []*osmiav1.Row{
			values(stringValue("main"), stringValue("basic")),
		}, true)
		cl.checkQueryIn(t, "acme", "EXPLAIN SELECT w.pl.name FROM dead_letters(w)", explainColumns, []*osmiav1.Row{
			dlqRead("w", "w"), readAs("w.pl", "plans", "id"),
		}, true)

		// A REDRIVE and a DELETE FROM dead_letters() of a tenant follow the
		// LINK to the SHARED table in WHERE and in RETURNING.
		counted(t, "the REDRIVE of the events of the plan basic", cl.emitIn(t, "acme", sqlStep("REDRIVE FROM dead_letters(w) WHERE w.pl.name = 'basic'")), 1)
		cs.credit(t, 2)
		for _, m := range cs.take(t, 2) {
			cl.settleOK(t, termAction(m.GetReceipt(), ""))
		}
		cl.checkTx(t, "acme", "DELETE FROM dead_letters(w) WHERE w.pl.name = 'basic' AND w.sh.name IS NULL RETURNING w.sh.name AS shop, w.pl.name AS plan", cols, []*osmiav1.Row{
			values(nullValue(), stringValue("basic")),
		}, true)
		cl.checkTx(t, "acme", "DELETE FROM dead_letters(w) WHERE w.pl.name = 'basic' RETURNING w.sh.name AS shop, w.pl.name AS plan", cols, []*osmiav1.Row{
			values(stringValue("main"), stringValue("basic")),
		}, true)
		cl.checkQueryIn(t, "acme", "SELECT w.sh.name AS shop FROM dead_letters(w)", cols[:1], nil, true)
	}))
}

// ALTER STREAM ADD COLUMN changes no event that the Stream holds: a read of
// an earlier event, visible, scheduled, or in a DLQ, and its next delivery
// give the new column its DEFAULT. A delivery has the columns of the
// events, by their names, their values, _caused_by, and the number of the
// DEFERs of the event.
func TestAnAddedColumnGivesEarlierEventsItsDefault(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev (ws tk_string, a INT64) TENANT KEY (ws)"), sqlStep("CREATE CONSUMER w ON ev"))
		cl.emitIn(t, "acme",
			sqlStep("EMIT INTO ev (a) VALUES (1)"),
			sqlStep("EMIT INTO ev (a) VALUES (2)"),
			sqlStep("EMIT INTO ev (a) VALUES (3) VISIBLE AFTER INTERVAL '1 hour'"),
		)
		cs := cl.consumeFor(t, "w", "acme")
		cs.credit(t, 2)
		got := cs.take(t, 2)
		first, second := got[0], got[1]
		if names := deliveredNames(first); len(names) != 2 || names[0] != "ws" || names[1] != "a" {
			t.Fatalf("the first delivery has the columns %v, want ws and a", names)
		}
		if v := deliveredValue(first, "a").GetInt64Value(); v != 1 || deliveredValue(first, "ws").GetStringValue() != "acme" || len(first.GetCausedBy()) != 0 || first.GetDeferCount() != 0 {
			t.Fatalf("the first delivery = %v, want the event of a = 1 of acme with no cause and no DEFER", first)
		}
		cl.settleOK(t, termAction(second.GetReceipt(), ""))
		cl.execDDL(t, sqlStep("ALTER STREAM ev ADD COLUMN b INT64 DEFAULT 7"))
		ab := []*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}}
		cl.checkQueryIn(t, "acme", "SELECT a, b FROM ev ORDER BY _seq", ab, []*osmiav1.Row{values(int64Value(1), int64Value(7)), values(int64Value(2), int64Value(7))}, true)
		cl.checkQueryIn(t, "acme", "SELECT a, b FROM scheduled_events(ev)", ab, []*osmiav1.Row{values(int64Value(3), int64Value(7))}, true)
		cl.checkQueryIn(t, "acme", "SELECT a, b FROM dead_letters(w)", ab, []*osmiav1.Row{values(int64Value(2), int64Value(7))}, true)
		cl.batchIn(t, "acme", sqlStep("DEFER ON w $p1 DELAY INTERVAL '0 seconds'", stringValue(first.GetReceipt())))
		cs.credit(t, 1)
		again := cs.next(t)
		if names := deliveredNames(again); len(names) != 3 || names[2] != "b" || deliveredValue(again, "b").GetInt64Value() != 7 || again.GetDeferCount() != 1 || again.GetDeliverCount() != first.GetDeliverCount() {
			t.Errorf("the delivery after the ALTER and a DEFER = %v, want the columns ws, a, and b with b = 7, one DEFER, and the deliver_count %d", again, first.GetDeliverCount())
		}
	}))
}

// deliveredNames returns the names of the columns of the delivery m.
func deliveredNames(m *osmiav1.DeliveredMessage) []string {
	var out []string
	for _, c := range m.GetColumns() {
		out = append(out, c.GetName())
	}
	return out
}

// A Queue takes the events that EMIT INTO gives it. A stream of Consume of a
// Queue with TENANT KEY with no tenant in SubscribeInit takes the events of
// every tenant, and one with a tenant those of its tenant; a global Queue
// takes a stream with no tenant. Extend of a delivery of a Queue moves its
// deadline on each entry point, DEFER ON the Queue delivers the event again
// with the same deliver_count, and Extend and CANCEL ON the Queue of the
// receipt of a scheduled event move its time and delete it.
func TestAQueueTakesTypedEventsWithItsLeases(t *testing.T) {
	parallel(t)
	runScenario(t, settleClockScenario(BatchOnly("Extend is no transaction, and the settlements go in batches"), func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t, sqlStep(createTKString),
			sqlStep("CREATE QUEUE tq (ws tk_string, job STRING) TENANT KEY (ws) WITH (ack_wait = '10 seconds', max_deliver = 5)"),
			sqlStep("CREATE QUEUE gq (job STRING) WITH (ack_wait = '10 seconds')"),
		)
		cl.emitIn(t, "acme", sqlStep("EMIT INTO tq (job) VALUES ('a1')"))
		cl.emitIn(t, "beta", sqlStep("EMIT INTO tq (job) VALUES ('b1')"))
		cl.emitIn(t, "", sqlStep("EMIT INTO gq (job) VALUES ('g1')"))

		every := worker.consume(t, "tq")
		every.credit(t, 2)
		byTenant := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range every.take(t, 2) {
			byTenant[m.GetTenant().GetId()] = m
		}
		if deliveredValue(byTenant["acme"], "job").GetStringValue() != "a1" || deliveredValue(byTenant["beta"], "job").GetStringValue() != "b1" {
			t.Fatalf("the stream of every tenant of tq got %v, want a1 of acme and b1 of beta", byTenant)
		}
		global := worker.consume(t, "gq")
		global.credit(t, 1)
		g1 := global.next(t)
		if deliveredValue(g1, "job").GetStringValue() != "g1" || g1.GetTenant() != nil {
			t.Fatalf("the stream of gq got %v, want g1 with no tenant", g1)
		}

		a1 := byTenant["acme"]
		adv(6 * time.Second)
		if got := cl.extend(t, &osmiav1.ExtendRequest{Tenant: tenantKey("acme"), Receipt: a1.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "tq"}}); got.code != 0 {
			t.Fatalf("Extend of a delivery of tq = %v, want a response", got)
		}
		if got := cl.extend(t, &osmiav1.ExtendRequest{Receipt: g1.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "gq"}}); got.code != 0 {
			t.Fatalf("Extend of a delivery of gq = %v, want a response", got)
		}
		adv(6 * time.Second)
		if r := cl.settleReasons(t, ackAction(g1.GetReceipt()).onLease("gq", ""), ackAction(byTenant["beta"].GetReceipt()).onLease("tq", "beta")); r[0] != "" || r[1] != "RECEIPT_INVALID" {
			t.Errorf("the ACKs after the first deadline = %q, want the extended delivery in progress and the other expired", r)
		}
		cl.batchIn(t, "acme", sqlStep("DEFER ON tq $p1 DELAY INTERVAL '0 seconds'", stringValue(a1.GetReceipt())))
		mine := worker.consumeFor(t, "tq", "acme")
		mine.credit(t, 1)
		again := mine.next(t)
		if deliveredValue(again, "job").GetStringValue() != "a1" || again.GetDeferCount() != 1 || again.GetDeliverCount() != a1.GetDeliverCount() {
			t.Fatalf("after DEFER ON tq, the stream of acme got %v, want a1 again with one DEFER and the deliver_count %d", again, a1.GetDeliverCount())
		}
		worker.settleOK(t, ackAction(again.GetReceipt()))

		res := cl.sendNotRecorded(t, inTenant("acme",
			sqlStep("EMIT INTO tq (job) VALUES ('later') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
			sqlStep("EMIT INTO tq (job) VALUES ('canceled') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
		)).GetResults()
		later, canceled := receiptOf(t, res[0]).GetStringValue(), receiptOf(t, res[1]).GetStringValue()
		adv(30 * time.Minute)
		if got := cl.settleReasons(t, extendScheduled(later, "tq", "acme"), cancelAction(canceled, "tq", "acme")); got[0] != "" || got[1] != "" {
			t.Fatalf("Extend and CANCEL ON tq of scheduled events = %q, want both to take effect", got)
		}
		cl.checkQueryIn(t, "acme", "SELECT job, _visible_at - _emitted_at > INTERVAL '1 hour' AS moved FROM scheduled_events(tq)", []*osmiav1.Column{{Name: "job", Type: "STRING"}, {Name: "moved", Type: "BOOL"}},
			[]*osmiav1.Row{values(stringValue("later"), boolValue(true))}, true)
		mine.quiet(t)
	}))
}

// osmia sql sends EXTEND ON a Queue with Extend: DELIVERY extends a delivery
// of the Queue, and SCHEDULED a scheduled event of the Queue, with the
// tenant of --tenant.
func TestSQLCLIExtendsTheLeasesOfAQueue(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString+"; CREATE QUEUE tq (ws tk_string, job STRING) TENANT KEY (ws)").wantExit(t, 0)
	cl := newClient(t, s, entryGRPC)
	res := cl.sendNotRecorded(t, inTenant("acme",
		sqlStep("EMIT INTO tq (job) VALUES ('now')"),
		sqlStep("EMIT INTO tq (job) VALUES ('later') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
	)).GetResults()
	scheduled := receiptOf(t, res[1]).GetStringValue()
	cs := cl.consumeFor(t, "tq", "acme")
	cs.credit(t, 1)
	delivery := cs.next(t).GetReceipt()
	sqlCLI(t, s, "", "--tenant", "tk_string:acme", "-c", "EXTEND ON tq DELIVERY '"+delivery+"'").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:acme", "-c", "EXTEND ON tq SCHEDULED '"+scheduled+"'").wantExit(t, 0)
	sqlCLI(t, s, "", "-c", "EXTEND ON tq DELIVERY '"+delivery+"'").wantExit(t, 1)
	if r := cl.settleReasons(t, ackAction(delivery)); r[0] != "" {
		t.Errorf("the ACK of the extended delivery = %s, want the delivery in progress", r[0])
	}
}
