package conformance

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file move a Consumer with SEEK CONSUMER on each entry
// point and in each send mode, and consume and settle on the gRPC entry
// point, as the tests of the DLQ do. Each test stops the clock of the
// server, so the times of the events are the same in each run.

// seekWorker is a stream of Consume of a Consumer that keeps one credit
// unused, so that a check finds a delivery that comes when none should.
type seekWorker struct {
	cs *consumeStream
	g  *client
}

// newSeekWorker subscribes to the Consumer name through g.
func newSeekWorker(t *testing.T, g *client, name string) *seekWorker {
	t.Helper()
	w := &seekWorker{cs: g.consume(t, name), g: g}
	w.cs.credit(t, 1)
	return w
}

// take waits for the deliveries of the types want, in their order, and
// returns them. Then no other delivery comes.
func (w *seekWorker) take(t *testing.T, want ...string) []*osmiav1.DeliveredMessage {
	t.Helper()
	if len(want) > 0 {
		w.cs.credit(t, uint32(len(want)))
	}
	got := w.cs.take(t, len(want))
	if types := eventTypes(got); !slices.Equal(types, want) {
		t.Fatalf("the deliveries are %v, want %v", types, want)
	}
	w.cs.quiet(t)
	return got
}

// ack takes the deliveries of the types want as take does, and acks them.
func (w *seekWorker) ack(t *testing.T, want ...string) {
	t.Helper()
	var actions []*settleAction
	for _, m := range w.take(t, want...) {
		actions = append(actions, ackAction(m.GetReceipt()))
	}
	for chunk := range slices.Chunk(actions, 100) {
		w.g.settleOK(t, chunk...)
	}
}

// valuesOf returns the values of the first row of the query sql in a batch
// with no tenant ID.
func valuesOf(t *testing.T, cl *client, sql string) []*osmiav1.Value {
	t.Helper()
	rows := cl.batch(t, sqlStep(sql))[0].GetRows().GetRows()
	if len(rows) == 0 {
		t.Fatalf("%s gave no row", sql)
	}
	return rows[0].GetValues()
}

// SEEK CONSUMER TO EARLIEST gives again every event that the Stream keeps,
// in the order in which the events became visible, also the events that the
// Consumer completed. TO LATEST skips the visible events. TO TIMESTAMP gives
// again the events whose _visible_at is the time or after it, and TO SEQ the
// events whose _seq is the number or more, from the exact bound. A place
// after the visible events skips the events before it that become visible
// later, a scheduled event among them, and takes the events at the place
// and after it.
func TestASeekGivesTheEventsFromItsPlace(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		for _, typ := range []string{"e1", "e2", "e3"} {
			cl.emitIn(t, "", emitStep(typ))
			advance(time.Second)
		}
		w := newSeekWorker(t, g, "w")
		w.ack(t, "e1", "e2", "e3")
		e2 := valuesOf(t, cl, "SELECT _visible_at, _seq FROM jobs WHERE type = 'e2'")
		for _, s := range []struct {
			step *osmiav1.SqlStep
			want []string
		}{
			{sqlStep("SEEK CONSUMER w TO EARLIEST"), []string{"e1", "e2", "e3"}},
			{sqlStep("SEEK CONSUMER w TO LATEST"), nil},
			{sqlStep("SEEK CONSUMER w TO TIMESTAMP $p1", e2[0]), []string{"e2", "e3"}},
			{sqlStep("SEEK CONSUMER w TO TIMESTAMP NOW() - INTERVAL '1 hour'"), []string{"e1", "e2", "e3"}},
			{sqlStep("SEEK CONSUMER w TO SEQ $p1", e2[1]), []string{"e2", "e3"}},
			{sqlStep("SEEK CONSUMER public.w TO SEQ 0"), []string{"e1", "e2", "e3"}},
		} {
			cl.emitIn(t, "", s.step)
			w.ack(t, s.want...)
		}

		// A time after the visible events: an event of the commit and a
		// scheduled event before it are skipped, and the events at the time
		// and after it are taken.
		last := valuesOf(t, cl, "SELECT _visible_at FROM jobs WHERE type = 'e3'")[0].GetTimestampValue().AsTime()
		place := last.Add(time.Hour)
		at := func(d time.Duration) *osmiav1.Value {
			ts := place.Add(d)
			return timestampValue(ts.Unix(), int32(ts.Nanosecond()))
		}
		cl.emitIn(t, "",
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('s1', X'') VISIBLE AT $p1", at(-30*time.Minute)),
			sqlStep("SEEK CONSUMER w TO TIMESTAMP $p1", at(0)),
			emitStep("n1"),
		)
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('f1', X'') VISIBLE AT $p1", at(0)))
		w.take(t)
		advance(2 * time.Hour)
		cl.emitIn(t, "", emitStep("n2"))
		w.ack(t, "f1", "n2")

		// A sequence number after the visible events: the scheduled event
		// emitted before the SEEK is below it.
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('s2', X'') VISIBLE AFTER INTERVAL '10 minutes'"), emitStep("n3"))
		w.ack(t, "n3")
		cl.emitIn(t, "", sqlStep("SEEK CONSUMER w TO SEQ (SELECT max(_seq) FROM jobs WHERE type = 'n3') + 1"))
		cl.emitIn(t, "", emitStep("n4"))
		w.ack(t, "n4")
		advance(20 * time.Minute)
		cl.emitIn(t, "", emitStep("n5"))
		w.ack(t, "n5")
		cl.checkTx(t, "", "SELECT type FROM jobs WHERE type = 's2'", typeColumn, typeRows("s2"), true)
	}))
}

// A SEEK makes the receipts of the deliveries of its tenant invalid at
// once: ACK, NAK, and TERM in a transaction, and Extend, fail with
// RECEIPT_INVALID. Its events in process leave
// max_inflight_per_tenant at once, so the tenant takes a delivery again
// before their ack_wait passes. The deliveries of the other tenants stay
// valid.
func TestASeekMakesTheReceiptsOfItsTenantInvalid(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, _ := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs WITH (max_inflight_per_tenant = 1, ack_wait = '1 hour')"))
		cl.emitIn(t, "acme", emitStep("a1"), emitStep("a2"))
		cl.emitIn(t, "beta", emitStep("b1"), emitStep("b2"))
		w := newSeekWorker(t, g, "w")
		w.cs.credit(t, 2)
		got := byType(t, w.cs.take(t, 2))
		w.cs.quiet(t)
		a1, b1 := got["a1"].GetReceipt(), got["b1"].GetReceipt()

		cl.emitIn(t, "acme", sqlStep("SEEK CONSUMER w TO EARLIEST"))
		wantAll(t, "Settle of a receipt from before the SEEK", g.settleReasons(t,
			ackAction(a1), nakAction(a1, nil, "x"), termAction(a1, "x"), extendAction(a1),
		), "RECEIPT_INVALID")
		stale := failure{connect.CodeFailedPrecondition, "RECEIPT_INVALID", map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}}
		for _, sql := range []string{"ACK ON w $p1", "NAK ON w $p1", "TERM ON w $p1"} {
			checkFailure(t, sql+" in a transaction of a receipt from before the SEEK", cl.executeTx(t, inTenant("acme", sqlStep(sql, stringValue(a1)))), stale)
		}
		again := w.take(t, "a1")[0]
		if again.GetDeliverCount() != 1 {
			t.Errorf("the delivery after the SEEK has %d deliveries, want 1", again.GetDeliverCount())
		}
		g.settleOK(t, extendAction(b1))

		cl.emitIn(t, "beta", sqlStep("SEEK CONSUMER w TO LATEST"))
		wantAll(t, "Settle of a receipt of the other tenant from before its SEEK", g.settleReasons(t, ackAction(b1)), "RECEIPT_INVALID")
		g.settleOK(t, ackAction(again.GetReceipt()))
		w.ack(t, "a2")
	}))
}

// A SEEK does not change the DLQ: an event in it is not given again, and
// stays in it. An event that DELETE FROM dead_letters() removed from the
// DLQ, and that the Stream keeps, is given again. An event that a REDRIVE
// before the SEEK moved back is given again as an event of the Stream, with
// no redrive.
func TestASeekKeepsTheDLQ(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		cl.emitIn(t, "", emitStep("d1"), emitStep("d2"), emitStep("d3"), emitStep("d4"))
		w := newSeekWorker(t, g, "w")
		got := byType(t, w.take(t, "d1", "d2", "d3", "d4"))
		g.settleOK(t, ackAction(got["d1"].GetReceipt()))
		termInOrder(t, g, advance, got, "d2", "d3", "d4")
		counted(t, "the REDRIVE, the deletion, and the SEEK", cl.emitIn(t, "",
			sqlStep("REDRIVE FROM dead_letters(w) WHERE type = 'd4'"),
			sqlStep("DELETE FROM dead_letters(w) WHERE type = 'd3'"),
			sqlStep("SEEK CONSUMER w TO EARLIEST"),
		), 1, 1, 0)
		ms := w.take(t, "d1", "d3", "d4")
		for _, m := range ms {
			if m.GetRedriveCount() != 0 || m.GetDeliverCount() != 1 {
				t.Errorf("the delivery of %s after the SEEK has %d deliveries and %d redrives, want 1 and 0", typeOf(m), m.GetDeliverCount(), m.GetRedriveCount())
			}
			g.settleOK(t, ackAction(m.GetReceipt()))
		}
		cl.checkTx(t, "", "SELECT type FROM dead_letters(w)", typeColumn, typeRows("d2"), true)
	}))
}

// A SEEK of more events than one entry gives goes on after the commit, and
// gives each event once, in order. An event that becomes visible after the
// SEEK, in its transaction or in a later one, comes after them.
func TestASeekOfManyEventsGivesEachEventOnce(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (max_inflight = 1000)"))
		const events = 600
		var types []string
		for i := 0; i < events; i += 200 {
			var steps []*osmiav1.SqlStep
			for j := i; j < i+200; j++ {
				typ := fmt.Sprintf("e%03d", j)
				types = append(types, typ)
				steps = append(steps, emitStep(typ))
			}
			cl.emitIn(t, "", steps...)
		}
		w := newSeekWorker(t, g, "w")
		w.ack(t, types...)
		cl.emitIn(t, "", sqlStep("SEEK CONSUMER w TO EARLIEST"), emitStep("same"))
		advance(time.Second)
		cl.emitIn(t, "", emitStep("later"))
		w.ack(t, append(slices.Clone(types), "same", "later")...)
	}))
}

// A SEEK commits with the other statements of its transaction, so that a
// worker rebuilds a table from the events: the deletion of the table and the
// SEEK in one transaction give a table equal to the first. A transaction
// that fails does neither.
func TestASeekAndTheResetOfATableCommitTogether(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, _ := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM sales (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER projector ON sales"),
			sqlStep("CREATE TABLE totals (kind STRING, n INT64, PRIMARY KEY (kind))"))
		cl.emitIn(t, "",
			sqlStep("EMIT INTO sales (type, payload) VALUES ('book', X'')"),
			sqlStep("EMIT INTO sales (type, payload) VALUES ('pen', X'')"),
			sqlStep("EMIT INTO sales (type, payload) VALUES ('book', X'')"),
		)
		w := newSeekWorker(t, g, "projector")
		project := func() {
			t.Helper()
			for _, m := range w.take(t, "book", "pen", "book") {
				cl.emitIn(t, "",
					sqlStep("INSERT INTO totals (kind, n) VALUES ($p1, 1) ON CONFLICT (kind) DO UPDATE SET n = totals.n + 1", stringValue(typeOf(m))),
					sqlStep("ACK ON projector $p1", stringValue(m.GetReceipt())),
				)
			}
		}
		project()
		want := []*osmiav1.Row{values(stringValue("book"), int64Value(2)), values(stringValue("pen"), int64Value(1))}
		totals := []*osmiav1.Column{{Name: "kind", Type: "STRING"}, {Name: "n", Type: "INT64"}}
		cl.checkTx(t, "", "SELECT kind, n FROM totals ORDER BY kind", totals, want, true)

		failed := cl.executeTx(t, inTenant("", sqlStep("DELETE FROM totals"), sqlStep("SEEK CONSUMER projector TO EARLIEST"), &osmiav1.SqlStep{Sql: "SELECT * FROM totals", Assert: matchedEq(1)}))
		checkFailure(t, "a reset whose assert fails", failed, failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "2", "matchedCount": "0"}})
		w.take(t)
		cl.checkTx(t, "", "SELECT kind, n FROM totals ORDER BY kind", totals, want, true)

		cl.emitIn(t, "", sqlStep("DELETE FROM totals"), sqlStep("SEEK CONSUMER projector TO EARLIEST"))
		cl.checkTx(t, "", "SELECT kind, n FROM totals", totals, nil, true)
		project()
		cl.checkTx(t, "", "SELECT kind, n FROM totals ORDER BY kind", totals, want, true)
	}))
}

// SEEK CONSUMER checks its statement as the other statements on Consumers
// do: assert fails with INVALID_REQUEST because a SEEK has no count, a
// Query cannot send it, EXPLAIN shows the reads of its subqueries and
// nothing else, a name that is not a Consumer, also the name of a Queue,
// fails with OBJECT_NOT_FOUND, a place of another type with
// TYPE_MISMATCH, a NULL place with INVALID_VALUE, and a negative sequence
// number with VALUE_OUT_OF_RANGE.
func TestTheStatementOfASeekChecksItsParts(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test checks the statements, which fail before the commit, so the send mode does not change them"), func(t *testing.T, c combination) {
		_, cl, _, _ := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE QUEUE q (a INT64)"),
			sqlStep("CREATE TABLE marks (k INT64, PRIMARY KEY (k))"),
		)
		invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.q"}}, sqlStep("SEEK CONSUMER q TO EARLIEST"))
		cl.fails(t, invalid, &osmiav1.SqlStep{Sql: "SEEK CONSUMER w TO LATEST", Assert: matchedEq(0)})
		got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SEEK CONSUMER w TO LATEST"})
		checkFailure(t, "Query of SEEK CONSUMER", got, invalid)
		cl.checkBoth(t, "EXPLAIN SEEK CONSUMER w TO EARLIEST", nil, explainColumns, nil, true)
		cl.checkBoth(t, "EXPLAIN SEEK CONSUMER w TO SEQ (SELECT max(k) FROM marks WHERE k = 1)", nil, explainColumns, []*osmiav1.Row{readOf("marks", "k")}, true)
		cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.jobs"}}, sqlStep("SEEK CONSUMER jobs TO LATEST"))
		mismatch := func(offset string) failure {
			return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": offset}}
		}
		cl.fails(t, mismatch("29"), sqlStep("SEEK CONSUMER w TO TIMESTAMP 1"))
		cl.fails(t, mismatch("23"), sqlStep("SEEK CONSUMER w TO SEQ 'x'"))
		nullPlace := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
		cl.fails(t, nullPlace, sqlStep("SEEK CONSUMER w TO TIMESTAMP $p1", nullValue()))
		cl.fails(t, nullPlace, sqlStep("SEEK CONSUMER w TO SEQ NULL"))
		cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, sqlStep("SEEK CONSUMER w TO SEQ CAST($p1 AS INT64)", int64Value(-1)))
	}))
}
