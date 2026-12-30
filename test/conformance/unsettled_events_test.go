package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file read unsettled_events(<consumer|queue>) while a
// stream of Consume on the gRPC entry point takes deliveries and settles
// them. Each test stops the clock of the server and moves it between the
// steps, so that the times of the deliveries are the same in each run. They
// select the columns that do not differ from run to run: the times as
// intervals from _emitted_at.

// unsettledColumns are the columns of unsettled_events() of a Consumer of a
// Stream of tenantEvents: the eight system columns of an event, the seven of
// the state of the delivery, and the columns of the events.
var unsettledColumns = slices.Concat(streamColumns[:8], []*osmiav1.Column{
	{Name: "_state", Type: "STRING"},
	{Name: "_delivered_at", Type: "Nullable(TIMESTAMP)"},
	{Name: "_due_at", Type: "Nullable(TIMESTAMP)"},
	{Name: "_deliver_count", Type: "UINT64"},
	{Name: "_defer_count", Type: "UINT64"},
	{Name: "_redrive_count", Type: "UINT64"},
	{Name: "_last_error", Type: "Nullable(STRING)"},
	wsColumn,
}, streamColumns[8:])

// unsettledFacts are the columns of an unsettled event that do not differ
// from run to run, with the times of its delivery from its commit.
const unsettledFacts = "type, _state, _delivered_at - _emitted_at AS delivered, _due_at - _emitted_at AS due, _deliver_count, _defer_count, _redrive_count, _last_error"

// unsettledFactsOf are the columns of a query of unsettledFacts.
var unsettledFactsOf = []*osmiav1.Column{
	streamColumns[8], unsettledColumns[8],
	{Name: "delivered", Type: "Nullable(INTERVAL)"}, {Name: "due", Type: "Nullable(INTERVAL)"},
	unsettledColumns[11], unsettledColumns[12], unsettledColumns[13], unsettledColumns[14],
}

// unsettledFact returns a row of unsettledFacts. A negative delivered or
// due is NULL, and an empty lastError is NULL.
func unsettledFact(typ, state string, delivered, due time.Duration, deliverCount, deferCount, redriveCount uint64, lastError string) *osmiav1.Row {
	interval := func(d time.Duration) *osmiav1.Value {
		if d < 0 {
			return nullValue()
		}
		return intervalValue(int64(d/time.Second), 0)
	}
	last := nullValue()
	if lastError != "" {
		last = stringValue(lastError)
	}
	return values(stringValue(typ), stringValue(state), interval(delivered), interval(due), uint64Value(deliverCount), uint64Value(deferCount), uint64Value(redriveCount), last)
}

// unsettledScenario is the scenario of a test of unsettled_events(): each
// entry point and each configuration with a disk and in memory.
func unsettledScenario(send SendAxis, run func(t *testing.T, c combination)) scenario {
	return scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   send,
		run:    run,
	}
}

// deferStep returns the DEFER of the receipt on the Consumer or the Queue
// target, for the period of seconds, with the reason reason.
func deferStep(target, receipt string, seconds int, reason string) *osmiav1.SqlStep {
	return sqlStep("DEFER ON "+target+" $p1 DELAY "+strconv.Itoa(seconds)+"s REASON $p2", stringValue(receipt), stringValue(reason))
}

// readOnlyIn returns the batch of the steps with the tenant ID tenant, with
// read_only.
func readOnlyIn(tenant string, steps ...*osmiav1.SqlStep) *osmiav1.ExecuteTxRequest {
	req := inTenant(tenant, steps...)
	req.ReadOnly = true
	return req
}

// checkUnsettledIn runs the query sql with Query, and in a read-only batch,
// both with the tenant ID tenant, and fails the test when either does not
// return the columns and the rows want, in their order.
func (c *client) checkUnsettledIn(t *testing.T, tenant, sql string, columns []*osmiav1.Column, want []*osmiav1.Row) {
	t.Helper()
	c.checkQueryIn(t, tenant, sql, columns, want, true)
	got, res := c.executeTxResponse(t, readOnlyIn(tenant, sqlStep(sql)))
	if got.code != 0 || len(res.GetResults()) != 1 {
		t.Fatalf("the read-only ExecuteTx of %s with the tenant %q = %v, want its result", sql, tenant, got)
	}
	checkResult(t, "the read-only ExecuteTx of "+sql, res.GetResults()[0], columns, want, true)
}

// checkUnsettledNear checks Query and read-only ExecuteTx results identically
// to checkUnsettledIn except that INTERVAL values may differ from want by less
// than tol.
// TODO(#2429): remove this helper and revert callers to checkUnsettledIn once wall-clock date is separated from stamp.
func (c *client) checkUnsettledNear(t *testing.T, tenant, sql string, columns []*osmiav1.Column, want []*osmiav1.Row, tol time.Duration) {
	t.Helper()
	check := func(what string, gotCols []*osmiav1.Column, gotRows []*osmiav1.Row) {
		t.Helper()
		if len(gotCols) != len(columns) {
			t.Fatalf("%s has columns %v, want %v", what, gotCols, columns)
		}
		for i := range gotCols {
			if gotCols[i].GetName() != columns[i].GetName() || gotCols[i].GetType() != columns[i].GetType() {
				t.Fatalf("%s has columns %v, want %v", what, gotCols, columns)
			}
		}
		if len(gotRows) != len(want) {
			t.Fatalf("%s has %d rows (%v), want %d (%v)", what, len(gotRows), gotRows, len(want), want)
		}
		for i := range want {
			gv, wv := gotRows[i].GetValues(), want[i].GetValues()
			if len(gv) != len(wv) {
				t.Fatalf("%s row %d has %d values, want %d", what, i, len(gv), len(wv))
			}
			for j := range wv {
				if wi, ok := wv[j].GetKind().(*osmiav1.Value_IntervalValue); ok {
					gi, gok := gv[j].GetKind().(*osmiav1.Value_IntervalValue)
					if !gok {
						t.Fatalf("%s row %d col %d = %v, want interval %v", what, i, j, gv[j], wv[j])
					}
					diff := gi.IntervalValue.AsDuration() - wi.IntervalValue.AsDuration()
					if diff < 0 {
						diff = -diff
					}
					if diff >= tol {
						t.Fatalf("%s row %d col %d = %v, want within %v of %v (diff %v)", what, i, j, gi.IntervalValue.AsDuration(), tol, wi.IntervalValue.AsDuration(), diff)
					}
					continue
				}
				if !proto.Equal(gv[j], wv[j]) {
					t.Fatalf("%s row %d col %d = %v, want %v", what, i, j, gv[j], wv[j])
				}
			}
		}
	}
	outcome, qres := c.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tenant), Sql: sql})
	if outcome.code != 0 {
		t.Fatalf("Query of %s with the tenant %q = %v, want its result", sql, tenant, outcome)
	}
	check("Query of "+sql, qres.GetColumns(), qres.GetRows())
	got, txres := c.executeTxResponse(t, readOnlyIn(tenant, sqlStep(sql)))
	if got.code != 0 || len(txres.GetResults()) != 1 {
		t.Fatalf("the read-only ExecuteTx of %s with the tenant %q = %v, want its result", sql, tenant, got)
	}
	r := txres.GetResults()[0]
	if cnt := max(r.GetMatchedCount(), r.GetChangedCount()); cnt != uint64(len(want)) {
		t.Errorf("the read-only ExecuteTx of %s has counts (matched=%d changed=%d), want %d", sql, r.GetMatchedCount(), r.GetChangedCount(), len(want))
	}
	check("the read-only ExecuteTx of "+sql, r.GetRows().GetColumns(), r.GetRows().GetRows())
}

// unsettled_events(<consumer>) gives each visible event of the Consumer that
// is not settled, with the state of its delivery: 'PENDING' before its
// first delivery, 'INFLIGHT' in a delivery, whose _due_at an EXTEND moves
// while its _delivered_at stays, 'RETRY_WAITING' after a NAK, and
// 'DEFERRED' after a DEFER, each with its counts and its last reason. An
// event that an ACK settled, or that a TERM moved to the DLQ, is not there.
// A request reads the events of its tenant, and a CROSS TENANT query the
// events of every tenant, or of one tenant with <tenant key> = <value>.
func TestUnsettledEventsReadsTheStateOfEachEvent(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test reads with Query and read-only batches"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs SET ack_wait = 1m"))
		var steps []*osmiav1.SqlStep
		for _, typ := range []string{"inflight", "retry", "deferred", "acked", "termed"} {
			steps = append(steps, sqlStep("EMIT INTO jobs (type, payload) VALUES ('"+typ+"', X'01')"))
		}
		cl.emitIn(t, "beta", steps...)
		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('other', X'02')"))
		cs := g.consumeFor(t, "w", "beta")
		cs.credit(t, 5)
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range cs.take(t, 5) {
			got[typeOf(m)] = m
		}
		cl.emitIn(t, "beta", sqlStep("EMIT INTO jobs (type, payload) VALUES ('pending', X'03')"))
		advance(time.Second)
		g.settleOK(t, nakAction(got["retry"].GetReceipt(), durationpb.New(10*time.Second), "busy"))
		cl.batchIn(t, "beta", deferStep("w", got["deferred"].GetReceipt(), 20, "later"))
		g.settleOK(t, ackAction(got["acked"].GetReceipt()), termAction(got["termed"].GetReceipt(), "bad"))
		advance(2 * time.Second)
		g.settleOK(t, extendAction(got["inflight"].GetReceipt()))

		want := []*osmiav1.Row{
			unsettledFact("inflight", "INFLIGHT", 0, 63*time.Second, 1, 0, 0, ""),
			unsettledFact("retry", "RETRY_WAITING", 0, 11*time.Second, 1, 0, 0, "busy"),
			unsettledFact("deferred", "DEFERRED", 0, 21*time.Second, 1, 1, 0, "later"),
			unsettledFact("pending", "PENDING", -1, -1, 0, 0, 0, ""),
		}
		// TODO(#2429): revert to checkUnsettledIn once wall-clock date is separated from stamp.
		cl.checkUnsettledNear(t, "beta", "SELECT "+unsettledFacts+" FROM unsettled_events(w) ORDER BY _seq", unsettledFactsOf, want, time.Millisecond)
		cl.checkUnsettledIn(t, "beta", "SELECT * FROM unsettled_events(w) WHERE _seq = 0", unsettledColumns, nil)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT ws, type FROM unsettled_events(w) ORDER BY ws, _seq", []*osmiav1.Column{wsColumn, streamColumns[8]},
			[]*osmiav1.Row{
				values(stringValue("acme"), stringValue("other")),
				values(stringValue("beta"), stringValue("inflight")), values(stringValue("beta"), stringValue("retry")),
				values(stringValue("beta"), stringValue("deferred")), values(stringValue("beta"), stringValue("pending")),
			}, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM unsettled_events(w) WHERE ws = 'acme'", []*osmiav1.Column{streamColumns[8]}, typeRows("other"), true)
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) AS u WHERE u._state = 'RETRY_WAITING'", []*osmiav1.Column{streamColumns[8]}, typeRows("retry"))
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) WHERE _state <> 'PENDING' ORDER BY _due_at", []*osmiav1.Column{streamColumns[8]}, typeRows("retry", "deferred", "inflight"))
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) WHERE _state IN ('PENDING', 'DEFERRED') ORDER BY _seq DESC", []*osmiav1.Column{streamColumns[8]}, typeRows("pending", "deferred"))
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) WHERE has(ARRAY['INFLIGHT', 'PENDING'], _state) AND _seq > 0 ORDER BY _seq", []*osmiav1.Column{streamColumns[8]}, typeRows("inflight", "pending"))
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) WHERE _due_at > _emitted_at + 15s ORDER BY _due_at DESC", []*osmiav1.Column{streamColumns[8]}, typeRows("inflight", "deferred"))
		cl.checkUnsettledIn(t, "beta", "SELECT type FROM unsettled_events(w) WHERE _state = 'PENDING' AND _state != 'PENDING'", []*osmiav1.Column{streamColumns[8]}, nil)
	}))
}

// unsettled_events(<consumer>) gives the events that a REDRIVE moved back
// from the DLQ, with their number of redrives and their last reason. A
// SEEK CONSUMER gives again the events of the Stream with no redrive, and
// keeps an event that the DLQ took with no delivery and that a REDRIVE
// moved back: its delivery, its state, and its counts are those of an event
// of the Consumer. An ACK settles it.
func TestUnsettledEventsKeepsTheRedrivenEventsOutOfTheStream(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test reads with Query and read-only batches"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs SET ack_wait = 1m"))
		cl.emitIn(t, "", sqlStep("INSERT INTO dead_letters(w) (type, payload, _last_error) VALUES ('inserted', X'', 'imported')"))
		cl.emitIn(t, "", emitStep("e1"), emitStep("e2"))
		cs := g.consume(t, "w")
		terminate(t, g, cs, advance, 2, "bad")
		counted(t, "the REDRIVE", cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(w)")), 3)
		cols := []*osmiav1.Column{streamColumns[8], unsettledColumns[8], unsettledColumns[11], unsettledColumns[13], unsettledColumns[14]}
		fact := func(typ, state string, deliverCount, redriveCount uint64, lastError string) *osmiav1.Row {
			last := nullValue()
			if lastError != "" {
				last = stringValue(lastError)
			}
			return values(stringValue(typ), stringValue(state), uint64Value(deliverCount), uint64Value(redriveCount), last)
		}
		const sql = "SELECT type, _state, _deliver_count, _redrive_count, _last_error FROM unsettled_events(w) ORDER BY _seq"
		cl.checkUnsettledIn(t, "", sql, cols, []*osmiav1.Row{
			fact("inserted", "PENDING", 0, 1, "imported"), fact("e1", "PENDING", 0, 1, "bad"), fact("e2", "PENDING", 0, 1, "bad"),
		})
		cl.emitIn(t, "", sqlStep("SEEK CONSUMER w TO LATEST"))
		cl.checkUnsettledIn(t, "", sql, cols, []*osmiav1.Row{fact("inserted", "PENDING", 0, 1, "imported")})
		cs.credit(t, 1)
		m := cs.next(t)
		cl.checkUnsettledIn(t, "", sql, cols, []*osmiav1.Row{fact("inserted", "INFLIGHT", 1, 1, "imported")})
		cl.checkUnsettledIn(t, "", "SELECT type, _state, _deliver_count, _redrive_count, _last_error FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _due_at", cols, []*osmiav1.Row{fact("inserted", "INFLIGHT", 1, 1, "imported")})
		g.settleOK(t, ackAction(m.GetReceipt()))
		cl.checkUnsettledIn(t, "", sql, cols, nil)
	}))
}

// unsettled_events(<queue>) reads the unsettled events of a Queue with the
// same columns as for a Consumer, and the default name of the item is the
// name of the Queue. A read follows the LINKs of the events, to a table
// with TENANT KEY and to a SHARED table, with AS and without it.
func TestUnsettledEventsOfAQueueFollowTheLinksOfItsEvents(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test reads with Query and read-only batches"), func(t *testing.T, c combination) {
		cl, g, _ := dlqServer(t, c)
		cl.execDDL(t, sqlStep(createTKString),
			sqlStep("CREATE TABLE shops (ws tk_string, id INT64, name STRING, PRIMARY KEY (ws, id)) TENANT KEY (ws)"),
			sqlStep("CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED"),
			sqlStep("CREATE QUEUE tasks (ws tk_string, shop INT64, plan INT64, LINK sh (ws, shop) TO shops, LINK pl (plan) TO plans) TENANT KEY (ws)"),
			sqlStep("CREATE STREAM sales (ws tk_string, shop INT64, plan INT64, LINK sh (ws, shop) TO shops, LINK pl (plan) TO plans) TENANT KEY (ws)"),
			sqlStep("CREATE CONSUMER w ON sales"),
		)
		cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
		cl.batchIn(t, "acme", sqlStep("INSERT INTO shops (id, name) VALUES (1, 'main')"))
		cl.emitIn(t, "acme",
			sqlStep("EMIT INTO tasks (shop, plan) VALUES (1, 1)"), sqlStep("EMIT INTO tasks (shop, plan) VALUES (2, 1)"),
			sqlStep("EMIT INTO sales (shop, plan) VALUES (1, 9)"),
		)
		cs := g.consumeFor(t, "tasks", "acme")
		cs.credit(t, 1)
		cs.next(t)
		cols := []*osmiav1.Column{unsettledColumns[8], {Name: "shop", Type: "Nullable(STRING)"}, {Name: "plan", Type: "Nullable(STRING)"}}
		cl.checkUnsettledIn(t, "acme", "SELECT _state, tasks.sh.name AS shop, tasks.pl.name AS plan FROM unsettled_events(tasks) ORDER BY _seq", cols, []*osmiav1.Row{
			values(stringValue("INFLIGHT"), stringValue("main"), stringValue("basic")),
			values(stringValue("PENDING"), nullValue(), stringValue("basic")),
		})
		cl.checkUnsettledIn(t, "acme", "SELECT q._state, q.sh.name AS shop, q.pl.name AS plan FROM unsettled_events(public.tasks) AS q WHERE q.pl.name = 'basic' AND q._state = 'PENDING'", cols, []*osmiav1.Row{
			values(stringValue("PENDING"), nullValue(), stringValue("basic")),
		})
		cl.checkUnsettledIn(t, "acme", "SELECT _state, w.sh.name AS shop, w.pl.name AS plan FROM unsettled_events(w)", cols, []*osmiav1.Row{
			values(stringValue("PENDING"), stringValue("main"), nullValue()),
		})
		queueColumns := slices.Concat(unsettledColumns[:16], []*osmiav1.Column{{Name: "shop", Type: "INT64"}, {Name: "plan", Type: "INT64"}})
		cl.checkUnsettledIn(t, "acme", "SELECT * FROM unsettled_events(tasks) WHERE _seq = 0", queueColumns, nil)
	}))
}

// Only a request that commits nothing reads unsettled_events(): Query, and
// a read-only batch. A statement of a batch that may write, or of a dry
// run, that reads it fails with INVALID_REQUEST, in the FROM of the
// statement, of a subquery, of a WITH, of INSERT ... SELECT, or of EMIT ...
// FROM, and in EXPLAIN. EXPLAIN of a statement that writes and reads it
// fails with INVALID_REQUEST in Query and in a read-only batch too. The name of an object that is not a Consumer or a
// Queue fails with OBJECT_NOT_FOUND, and a request out of the partition of
// the events with INVALID_REQUEST.
func TestUnsettledEventsIsForReadOnlyRequests(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("read_only and dry_run are fields of ExecuteTxRequest; the interactive form has its own test"), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE TABLE t (id INT64, v Nullable(INT64), PRIMARY KEY (id))"), sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE STREAM tev "+tenantEvents), sqlStep("CREATE CONSUMER tw ON tev"))
		cl.emitIn(t, "", emitStep("e1"))
		reads := []string{
			"SELECT count(*) FROM unsettled_events(w)",
			"SELECT id FROM t WHERE id IN (SELECT 1 FROM unsettled_events(w))",
			"WITH u AS (SELECT _seq FROM unsettled_events(w)) SELECT count(*) FROM u",
			"EXPLAIN SELECT count(*) FROM unsettled_events(w)",
		}
		for _, sql := range append(slices.Clone(reads),
			"INSERT INTO t (id) SELECT count(*) FROM unsettled_events(w)",
			"EMIT INTO jobs (type, payload) VALUES (type, X'') FROM unsettled_events(w)",
		) {
			for _, tc := range []struct {
				what string
				req  *osmiav1.ExecuteTxRequest
			}{
				{"a batch", sqlBatch("SELECT id FROM t", sql)},
				{"a dry run", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", sql), DryRun: true}},
			} {
				checkFailure(t, tc.what+" with "+sql, cl.executeTx(t, tc.req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"}})
			}
		}
		for _, sql := range []string{
			"INSERT INTO t (id) SELECT count(*) FROM unsettled_events(w)",
			"UPDATE t SET v = 1 WHERE id IN (SELECT 1 FROM unsettled_events(w))",
			"DELETE FROM t WHERE id IN (SELECT 1 FROM unsettled_events(w))",
			"EMIT INTO jobs (type, payload) VALUES (type, X'') FROM unsettled_events(w)",
		} {
			cl.queryFailsIn(t, "", "EXPLAIN "+sql, invalidRequest)
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", "EXPLAIN "+sql), ReadOnly: true})
			checkFailure(t, "the read-only batch of EXPLAIN "+sql, got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"}})
		}
		for _, sql := range reads {
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql}); got.code != 0 {
				t.Errorf("Query of %s = %v, want its rows", sql, got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", sql), ReadOnly: true}); got.code != 0 {
				t.Errorf("the read-only batch of %s = %v, want its results", sql, got)
			}
		}
		cl.checkQueryIn(t, "", "SELECT type FROM unsettled_events(w)", []*osmiav1.Column{streamColumns[8]}, typeRows("e1"), true)
		for _, name := range []string{"jobs", "t", "nothing"} {
			cl.queryFailsIn(t, "", "SELECT * FROM unsettled_events("+name+")", notFoundOf("CONSUMER", "public."+name))
		}
		cl.queryFailsIn(t, "", "SELECT * FROM unsettled_events(tw)", invalidRequest)
		cl.queryFailsIn(t, "acme", "SELECT * FROM unsettled_events(w)", invalidRequest)
		cl.queryFailsIn(t, "", "CROSS TENANT SELECT * FROM unsettled_events(w)", invalidRequest)
		cl.queryFailsIn(t, "", "SELECT * FROM unsettled_events('w')", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "31"}})
	}))
}

// An interactive transaction that may write cannot read unsettled_events():
// a statement fails with INVALID_REQUEST. A read-only interactive transaction reads them at its
// snapshot, while the deliveries and the settlements of a worker go on and
// commit, and then it commits.
func TestAnInteractiveTransactionReadsUnsettledEventsOnlyWhenReadOnly(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		cl.emitIn(t, "", emitStep("e1"), emitStep("e2"))
		const sql = "SELECT type, _state FROM unsettled_events(w) ORDER BY _seq"
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, sqlStep(sql))
		checkFailure(t, "a statement of a transaction that may write", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

		tx = cl.begin(t, &osmiav1.BeginTx{ReadOnly: true})
		cols := []*osmiav1.Column{streamColumns[8], unsettledColumns[8]}
		pending := []*osmiav1.Row{values(stringValue("e1"), stringValue("PENDING")), values(stringValue("e2"), stringValue("PENDING"))}
		checkResult(t, "the read-only transaction", tx.run(t, sqlStep(sql)), cols, pending, true)
		cs := cl.consume(t, "w")
		cs.credit(t, 2)
		ms := cs.take(t, 2)
		cl.settleOK(t, ackAction(ms[0].GetReceipt()), extendAction(ms[1].GetReceipt()))
		checkResult(t, "the read-only transaction after the settlement", tx.run(t, sqlStep(sql)), cols, pending, true)
		tx.run(t, sqlStep("EXPLAIN "+sql))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit of the read-only transaction = %v, want committed", got)
		}
		cl.checkQueryIn(t, "", sql, cols, []*osmiav1.Row{values(stringValue("e2"), stringValue("INFLIGHT"))}, true)
	}))
}

// unsettledRead returns the row of EXPLAIN of a read of the unsettled
// events of the Consumer or the Queue public.name, of the type objectType,
// by the path path, with the key keyType, whose range the columns cols
// narrow.
func unsettledRead(objectType, path, name, keyType string, cols ...string) *osmiav1.Row {
	names := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		names[i] = stringValue(c)
	}
	return explainRow(stringValue(objectType), stringValue("public"), stringValue(name), stringValue(keyType), nullValue(), arrayValue(names...), stringValue(path))
}

// EXPLAIN shows a row for each read of unsettled_events(), also in a
// subquery, with the key that the terms of WHERE choose from the text of the
// statement: ORDERING_KEY for a term of _ordering_key with =, IN, or has(),
// then DELIVERY_STATE for a term of _state with =, IN, or has(), a term
// _state != 'PENDING', or a term that compares _due_at, and EVENT_SEQ
// otherwise. The range columns are the columns of the terms that narrow the
// read, and of the column of TENANT KEY in a CROSS TENANT query. With
// page_size, key_ordered is true for ORDER BY _seq, other than with
// _ordering_key IN a list, and for ORDER BY _due_at when the literals of the
// statement leave no event that waits for a delivery.
func TestExplainShowsTheReadOfUnsettledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(NoTransactions("the test sends EXPLAIN with Query, also with page_size"), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE STREAM tev "+tenantEvents), sqlStep("CREATE CONSUMER tw ON tev"), sqlStep("CREATE QUEUE q (a INT64)"))
		w := func(path, keyType string, cols ...string) *osmiav1.Row {
			return unsettledRead("CONSUMER", path, "w", keyType, cols...)
		}
		for _, tc := range []struct {
			tenant, sql string
			want        []*osmiav1.Row
		}{
			{"", "SELECT * FROM unsettled_events(w)", []*osmiav1.Row{w("w", "EVENT_SEQ")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE _seq > 3 AND _state <> 'INFLIGHT'", []*osmiav1.Row{w("w", "EVENT_SEQ", "_seq")}},
			{"", "SELECT * FROM unsettled_events(w) AS u WHERE u._ordering_key = 'k'", []*osmiav1.Row{w("u", "ORDERING_KEY", "_ordering_key")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE _ordering_key IN ('a', 'b') AND _seq < 9 AND _state = 'PENDING'", []*osmiav1.Row{w("w", "ORDERING_KEY", "_ordering_key", "_seq")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE has(ARRAY['a'], _ordering_key)", []*osmiav1.Row{w("w", "ORDERING_KEY", "_ordering_key")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE _state = 'INFLIGHT'", []*osmiav1.Row{w("w", "DELIVERY_STATE", "_state")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE has(ARRAY['DEFERRED'], _state)", []*osmiav1.Row{w("w", "DELIVERY_STATE", "_state")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE _state != 'PENDING' AND _due_at < NOW() AND _seq >= 2", []*osmiav1.Row{w("w", "DELIVERY_STATE", "_state", "_due_at", "_seq")}},
			{"", "SELECT * FROM unsettled_events(w) WHERE _due_at BETWEEN NOW() AND NOW()", []*osmiav1.Row{w("w", "DELIVERY_STATE", "_due_at")}},
			{"", "SELECT type FROM jobs WHERE _seq IN (SELECT _seq FROM unsettled_events(w) AS u WHERE u._state = 'DEFERRED')", []*osmiav1.Row{streamRead("jobs", "jobs"), w("u", "DELIVERY_STATE", "_state")}},
			{"", "SELECT * FROM unsettled_events(q) WHERE _state = 'PENDING'", []*osmiav1.Row{unsettledRead("QUEUE", "q", "q", "DELIVERY_STATE", "_state")}},
			{"acme", "SELECT * FROM unsettled_events(tw)", []*osmiav1.Row{unsettledRead("CONSUMER", "tw", "tw", "EVENT_SEQ")}},
			{"", "CROSS TENANT SELECT * FROM unsettled_events(tw) WHERE ws = 'acme' AND _ordering_key = 'k'", []*osmiav1.Row{unsettledRead("CONSUMER", "tw", "tw", "ORDERING_KEY", "ws", "_ordering_key")}},
		} {
			cl.checkQueryIn(t, tc.tenant, "EXPLAIN "+tc.sql, explainColumns, tc.want, true)
		}
		for _, tc := range []struct {
			sql     string
			keyType string
			cols    []string
			ordered bool
		}{
			{"SELECT type FROM unsettled_events(w) ORDER BY _seq", "EVENT_SEQ", nil, true},
			{"SELECT type FROM unsettled_events(w) ORDER BY _seq DESC", "EVENT_SEQ", nil, true},
			{"SELECT type FROM unsettled_events(w) ORDER BY type", "EVENT_SEQ", nil, false},
			{"SELECT type FROM unsettled_events(w) ORDER BY lower(type), _seq", "EVENT_SEQ", nil, false},
			{"SELECT type FROM unsettled_events(w) ORDER BY -CAST(_deliver_count AS INT64), _seq DESC", "EVENT_SEQ", nil, false},
			{"SELECT type FROM unsettled_events(w) ORDER BY _due_at", "EVENT_SEQ", nil, false},
			{"SELECT type FROM unsettled_events(w) WHERE _ordering_key = 'k' ORDER BY _seq DESC", "ORDERING_KEY", []string{"_ordering_key"}, true},
			{"SELECT type FROM unsettled_events(w) WHERE _ordering_key IN ('k', 'j') ORDER BY _seq", "ORDERING_KEY", []string{"_ordering_key"}, false},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'RETRY_WAITING' ORDER BY _seq", "DELIVERY_STATE", []string{"_state"}, true},
			{"SELECT type FROM unsettled_events(w) WHERE _state IN ('INFLIGHT', 'DEFERRED') ORDER BY _due_at", "DELIVERY_STATE", []string{"_state"}, true},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY _due_at DESC", "DELIVERY_STATE", []string{"_state"}, true},
			{"SELECT type FROM unsettled_events(w) WHERE _due_at < NOW() ORDER BY _due_at", "DELIVERY_STATE", []string{"_due_at"}, true},
			{"SELECT type FROM unsettled_events(w) WHERE _state IN ('INFLIGHT', 'PENDING') ORDER BY _due_at", "DELIVERY_STATE", []string{"_state"}, false},
			{"SELECT type FROM unsettled_events(w) WHERE _state = $s ORDER BY _due_at", "DELIVERY_STATE", []string{"_state"}, false},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _due_at, type", "DELIVERY_STATE", []string{"_state"}, false},
		} {
			req := &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, PageSize: 1}
			if strings.Contains(tc.sql, "$s") {
				req.Params = map[string]*osmiav1.Value{"s": stringValue("INFLIGHT")}
			}
			out, res := queryPage(t, cl, req)
			if out.code != 0 {
				t.Fatalf("EXPLAIN %s with page_size = 1 = %+v", tc.sql, out)
			}
			checkRowSet(t, "EXPLAIN "+tc.sql+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, []*osmiav1.Row{paged(w("w", tc.keyType, tc.cols...), tc.ordered)}, true)
		}
	}))
}

// unsettledWalk walks the pages of the paginated SELECT sql with Query and
// the tenant ID tenant, with size rows in each page, forward to the last
// page, and then back to the first.
func unsettledWalk(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tenant), PageSize: size, PageToken: tok})
		return res.GetRows(), res.GetNextPageToken(), res.GetPrevPageToken()
	})
}

// unsettledWalkTx walks the pages of sql as unsettledWalk does, in a
// read-only batch with the tenant ID tenant for each page.
func unsettledWalkTx(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res, err := cl.rawTx(t.Context(), readOnlyIn(tenant, pageStep(sql, size, tok)))
		if err != nil {
			t.Fatalf("the read-only ExecuteTx of %s with the page_token %q: %v", sql, tok, err)
		}
		r := res.GetResults()[0]
		return r.GetRows().GetRows(), r.GetNextPageToken(), r.GetPrevPageToken()
	})
}

// A paginated SELECT of unsettled_events() reads the events of one tenant in
// the order of ORDER BY with _seq after it, in the direction of its last
// item, forward and backward: in the order of the keys for ORDER BY _seq,
// also by one ordering key or by state, and for ORDER BY _due_at of the
// events in process, and with every event for each page for another ORDER
// BY. The terms of WHERE narrow the pages in both directions.
func TestUnsettledEventsPagination(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the pages of a read-only batch and of a Query read the same events"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs SET ack_wait = 1h"))
		var steps []*osmiav1.SqlStep
		for i := 1; i <= 8; i++ {
			key := "odd"
			if i%2 == 0 {
				key = "even"
			}
			steps = append(steps, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e"+strconv.Itoa(i)+"', X'') ORDERING KEY '"+key+"'"))
		}
		cl.emitIn(t, "beta", steps...)
		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('a1', X'')"))
		cs := g.consumeFor(t, "w", "beta")
		// Each ordering key has one event in process at a time: e1 and e2.
		cs.credit(t, 2)
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range cs.take(t, 2) {
			got[typeOf(m)] = m
		}
		g.settleOK(t, ackAction(got["e1"].GetReceipt()), ackAction(got["e2"].GetReceipt()))
		// e3 and e4 next: e4 waits 30 seconds, and e3 is deferred for 10.
		cs.credit(t, 2)
		for _, m := range cs.take(t, 2) {
			got[typeOf(m)] = m
		}
		advance(time.Second)
		g.settleOK(t, nakAction(got["e4"].GetReceipt(), durationpb.New(30*time.Second), ""))
		cl.batchIn(t, "beta", deferStep("w", got["e3"].GetReceipt(), 10, ""))
		// By _due_at: e3 at 11 s, e4 at 31 s; e5 to e8 wait.
		for _, q := range []struct {
			sql  string
			want []string
		}{
			{"SELECT type FROM unsettled_events(w) ORDER BY _seq", []string{"e3", "e4", "e5", "e6", "e7", "e8"}},
			{"SELECT type FROM unsettled_events(w) ORDER BY _seq DESC", []string{"e8", "e7", "e6", "e5", "e4", "e3"}},
			{"SELECT type FROM unsettled_events(w) WHERE _seq > 3 AND _seq <= 7 ORDER BY _seq DESC", []string{"e7", "e6", "e5", "e4"}},
			{"SELECT type FROM unsettled_events(w) WHERE _ordering_key = 'odd' ORDER BY _seq", []string{"e3", "e5", "e7"}},
			{"SELECT type FROM unsettled_events(w) WHERE _ordering_key = 'even' AND _seq < 8 ORDER BY _seq DESC", []string{"e6", "e4"}},
			{"SELECT type FROM unsettled_events(w) WHERE _ordering_key IN ('even', 'odd') ORDER BY _seq", []string{"e3", "e4", "e5", "e6", "e7", "e8"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'PENDING' ORDER BY _seq DESC", []string{"e8", "e7", "e6", "e5"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY _due_at", []string{"e3", "e4"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state IN ('RETRY_WAITING', 'DEFERRED') ORDER BY _due_at DESC", []string{"e4", "e3"}},
			{"SELECT type FROM unsettled_events(w) WHERE _due_at > _emitted_at + 20s ORDER BY _due_at", []string{"e4"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY _seq", []string{"e3", "e4"}},
			{"SELECT type FROM unsettled_events(w) ORDER BY type DESC", []string{"e8", "e7", "e6", "e5", "e4", "e3"}},
		} {
			unsettledWalk(t, cl, "beta", q.sql, 2).check(t, "Query of "+q.sql, q.want)
			unsettledWalkTx(t, cl, "beta", q.sql, 3).check(t, "a read-only batch of "+q.sql, q.want)
		}
		unsettledWalk(t, cl, "acme", "SELECT type FROM unsettled_events(w) ORDER BY _seq", 1).check(t, "the page of acme", []string{"a1"})
		if out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT type FROM unsettled_events(w) ORDER BY _seq", PageSize: 2}); out.reason != "INVALID_REQUEST" {
			t.Errorf("a paginated CROSS TENANT query = %v, want INVALID_REQUEST", out)
		}
	}))
}

// The pages of a paginated SELECT of unsettled_events() go on past a long
// run of events that its WHERE drops, forward and backward: events that
// wait for a delivery after and between the events in process in the order
// of _seq, and an event in process before a lower bound of _seq in the
// order of _due_at.
func TestUnsettledEventsPagesGoOnPastTheEventsThatWhereDrops(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the pages of a read-only batch and of a Query read the same events"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs SET ack_wait = 1h"))
		for i := 0; i < 150; i += 50 {
			var steps []*osmiav1.SqlStep
			for j := i + 1; j <= i+50; j++ {
				steps = append(steps, emitStep(fmt.Sprintf("e%03d", j)))
			}
			cl.emitIn(t, "", steps...)
		}
		cs := g.consume(t, "w")
		cs.credit(t, 3)
		ms := byType(t, cs.take(t, 3))
		advance(time.Second)
		cl.batchIn(t, "", deferStep("w", ms["e002"].GetReceipt(), 10, ""))
		// e001 and e003 are in process until 1 hour, e002 is deferred for 10
		// seconds, and e004 to e150 wait.
		for _, q := range []struct {
			sql  string
			want []string
		}{
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq", []string{"e001", "e003"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY _seq DESC", []string{"e003", "e001"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'INFLIGHT' AND type <> 'e001' ORDER BY _seq", []string{"e003"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state = 'INFLIGHT' ORDER BY lower(type) DESC, _seq", []string{"e003", "e001"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' ORDER BY type || '' DESC, _due_at", []string{"e003", "e002", "e001"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' AND _seq >= 2 ORDER BY _due_at", []string{"e002", "e003"}},
			{"SELECT type FROM unsettled_events(w) WHERE _state != 'PENDING' AND _seq >= 2 ORDER BY _due_at DESC", []string{"e003", "e002"}},
		} {
			for _, size := range []uint32{1, 2} {
				unsettledWalk(t, cl, "", q.sql, size).check(t, fmt.Sprintf("Query of %s with page_size = %d", q.sql, size), q.want)
				unsettledWalkTx(t, cl, "", q.sql, size).check(t, fmt.Sprintf("a read-only batch of %s with page_size = %d", q.sql, size), q.want)
			}
		}
	}))
}

// A page of unsettled_events() in the order of _seq, and of the events in
// process in the order of _due_at, ends when the bytes of the columns and
// the headers of the events that it read reach 64 MiB: before the event that
// would take them past 64 MiB. The page then has the events that it found
// up to there, also none, and a page_token that goes on after the last
// event that it read. Each event here has a little less than 1 MiB of
// columns and headers, so a page reads 64 events.
func TestUnsettledEventsPaginationEndsAPageAt64MiBOfEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test reads the pages with Query and read-only batches"),
		large:  true,
		run: func(t *testing.T, c combination) {
			cl, g, _ := dlqServer(t, c)
			cl.execDDL(t, sqlStep("CREATE STREAM big (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON big SET max_delivering = 100, ack_wait = 1h"))
			const headerBytes = 16 << 10
			hdrExpr := "(" + sqlRepeatQuery('v', headerBytes-1) + ")"
			payExpr := "CAST((" + sqlRepeatQuery('p', 1<<20-headerBytes-64) + ") AS BYTES)"
			for i := 1; i <= 66; i += 11 {
				var steps []*osmiav1.SqlStep
				for j := i; j < i+11 && j <= 66; j++ {
					typ := "skip"
					if j == 64 || j == 65 {
						typ = "k" + strings.Repeat("x", j-63)
					}
					steps = append(steps, sqlStep("EMIT INTO big (type, payload) VALUES ('"+typ+"', "+payExpr+") HEADERS MAP['h' => "+hdrExpr+"]"))
				}
				cl.emitIn(t, "", steps...)
			}
			pages := func(sql string) {
				for _, q := range []struct {
					what string
					page func(tok string) ([]string, string, string)
				}{
					{"a read-only batch", func(tok string) ([]string, string, string) {
						res, err := cl.rawTx(t.Context(), readOnlyIn("", pageStep(sql, 10, tok)))
						if err != nil {
							t.Fatalf("the read-only batch of %s: %v", sql, err)
						}
						r := res.GetResults()[0]
						return rowStrings(r.GetRows().GetRows(), 0), r.GetNextPageToken(), r.GetPrevPageToken()
					}},
					{"Query", func(tok string) ([]string, string, string) {
						res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
						return rowStrings(res.GetRows(), 0), res.GetNextPageToken(), res.GetPrevPageToken()
					}},
				} {
					rows, next, _ := q.page("")
					if !slices.Equal(rows, []string{"kx"}) || next == "" {
						t.Fatalf("the first page of %s of %s = %v with the next_page_token %q, want [kx] and a token", q.what, sql, rows, next)
					}
					rows, last, prev := q.page(next)
					if !slices.Equal(rows, []string{"kxx"}) || last != "" || prev == "" {
						t.Errorf("the second page of %s of %s = %v with the tokens %q and %q, want [kxx], no next_page_token, and a prev_page_token", q.what, sql, rows, last, prev)
					}
					rows, _, first := q.page(prev)
					if !slices.Equal(rows, []string{"kx"}) || first != "" {
						t.Errorf("the page of %s of %s back from the second = %v with the prev_page_token %q, want [kx] and no token", q.what, sql, rows, first)
					}
				}
			}
			pages("SELECT type FROM unsettled_events(w) WHERE type <> 'skip' ORDER BY _seq")
			cs := g.consume(t, "w")
			cs.credit(t, 66)
			cs.take(t, 66)
			pages("SELECT type FROM unsettled_events(w) WHERE type <> 'skip' AND _state = 'INFLIGHT' ORDER BY _due_at")
		},
	})
}

// unsettled_events() reads an event with the columns of the events as the
// statement sees them: a column that ALTER added after the event has its
// DEFAULT, and a column that ALTER dropped is not there, for a Consumer and
// for a Queue, waiting and in a delivery.
func TestUnsettledEventsReadsTheColumnsAfterAlter(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test reads with Query and read-only batches"), func(t *testing.T, c combination) {
		cl, g, _ := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (a INT64, gone Nullable(STRING))"), sqlStep("CREATE CONSUMER w ON ev"), sqlStep("CREATE QUEUE q (a INT64, gone Nullable(STRING))"))
		cl.emitIn(t, "", sqlStep("EMIT INTO ev (a, gone) VALUES (1, 'x')"), sqlStep("EMIT INTO ev (a, gone) VALUES (2, 'y')"), sqlStep("EMIT INTO q (a, gone) VALUES (3, 'z')"))
		cs := g.consume(t, "w")
		cs.credit(t, 1)
		cs.next(t)
		cl.execDDL(t, sqlStep("ALTER STREAM ev ADD COLUMN b INT64 DEFAULT 7"), sqlStep("ALTER STREAM ev DROP COLUMN gone"),
			sqlStep("ALTER QUEUE q ADD COLUMN b INT64 DEFAULT 8"), sqlStep("ALTER QUEUE q DROP COLUMN gone"))
		ab := []*osmiav1.Column{unsettledColumns[8], {Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}}
		cl.checkUnsettledIn(t, "", "SELECT _state, a, b FROM unsettled_events(w) ORDER BY _seq", ab, []*osmiav1.Row{
			values(stringValue("INFLIGHT"), int64Value(1), int64Value(7)), values(stringValue("PENDING"), int64Value(2), int64Value(7)),
		})
		cl.checkUnsettledIn(t, "", "SELECT _state, a, b FROM unsettled_events(q)", ab, []*osmiav1.Row{values(stringValue("PENDING"), int64Value(3), int64Value(8))})
		all := slices.Concat(unsettledColumns[:15], []*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}})
		cl.checkUnsettledIn(t, "", "SELECT * FROM unsettled_events(q) WHERE _seq = 0", all, nil)
	}))
}

// DatabaseService.Extend leaves _delivered_at unchanged while advancing
// _due_at on unsettled_events(<queue>) and unsettled_events(<schedule>).
func TestUnsettledEventsExtendPreservesDeliveredAtForQueueAndSchedule(t *testing.T) {
	parallel(t)
	runScenario(t, unsettledScenario(BatchOnly("the test reads with Query and read-only batches"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE QUEUE tasks (type Nullable(STRING), payload Nullable(BYTES)) SET ack_wait = 1m"),
			sqlStep("CREATE SCHEDULE billing SET cron = '0 9 * * *', max_delivering = 2, max_deliver = 2, ack_wait = 1m"),
		)
		cl.emitIn(t, "", sqlStep("EMIT INTO tasks (type, payload) VALUES ('q1', X'01')"), sqlStep("TRIGGER SCHEDULE billing"))
		qcs := g.consume(t, "tasks")
		qcs.credit(t, 1)
		qMsg := qcs.next(t)
		scs := g.consume(t, "billing")
		scs.credit(t, 1)
		sMsg := scs.next(t)

		advance(2 * time.Second)
		g.settleOK(t, extendAction(qMsg.GetReceipt()), extendAction(sMsg.GetReceipt()))

		cols := []*osmiav1.Column{
			unsettledColumns[8],
			{Name: "delivered", Type: "Nullable(INTERVAL)"},
			{Name: "due", Type: "Nullable(INTERVAL)"},
			unsettledColumns[11],
		}
		want := []*osmiav1.Row{
			values(stringValue("INFLIGHT"), intervalValue(0, 0), intervalValue(62, 0), uint64Value(1)),
		}
		// TODO(#2429): revert to checkUnsettledIn once wall-clock date is separated from stamp.
		cl.checkUnsettledNear(t, "", "SELECT _state, _delivered_at - _emitted_at AS delivered, _due_at - _emitted_at AS due, _deliver_count FROM unsettled_events(tasks)", cols, want, time.Millisecond)
		cl.checkUnsettledNear(t, "", "SELECT _state, _delivered_at - _emitted_at AS delivered, _due_at - _emitted_at AS due, _deliver_count FROM unsettled_events(billing)", cols, want, time.Millisecond)
	}))
}
