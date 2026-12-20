package conformance

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file move events to the DLQ of a Consumer with Consume
// and TERM on the gRPC entry point, as the tests of dead_letters() do, and
// move them back with REDRIVE FROM dead_letters() or delete them with DELETE FROM
// dead_letters() on each entry point. Each test stops the clock of the
// server, so the order of the events by _dead_lettered_at is the same in each
// run. An event ID differs from run to run, so no test selects it.

// dlqOpsServer starts the test-only server for c as dlqServer does, and also
// returns the server.
func dlqOpsServer(t *testing.T, c combination) (s *osmiaServer, cl, g *client, advance func(time.Duration)) {
	t.Helper()
	s, control := startControlledIn(t, c.configuration)
	cl = newClient(t, s, c.entryPoint)
	g = newClient(t, s, entryGRPC)
	return s, cl, g, stopClock(t, c.configuration, cl, control)
}

// deliverByType takes n deliveries from cs after n credits, and returns them
// by their TYPE.
func deliverByType(t *testing.T, cs *consumeStream, n int) map[string]*osmiav1.DeliveredMessage {
	t.Helper()
	cs.credit(t, uint32(n))
	got := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range cs.take(t, n) {
		got[typeOf(m)] = m
	}
	return got
}

// termInOrder settles the deliveries of the types with TERM, in their
// order, one second of the clock after the one before, so that the events
// move to the DLQ in that order.
func termInOrder(t *testing.T, g *client, advance func(time.Duration), got map[string]*osmiav1.DeliveredMessage, types ...string) {
	t.Helper()
	for _, typ := range types {
		advance(time.Second)
		g.settleOK(t, termAction(got[typ].GetReceipt(), "failed "+typ))
	}
}

// counted fails the test unless the results have the counts want.
func counted(t *testing.T, what string, results []*osmiav1.StepResult, want ...uint64) {
	t.Helper()
	got := make([]uint64, len(results))
	for i, r := range results {
		got[i] = r.GetChangedCount()
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s has the counts %v, want %v", what, got, want)
	}
}

// REDRIVE FROM dead_letters() moves the events of the DLQ for which WHERE holds,
// subqueries included, back to the queue of the Consumer, and counts them.
// LIMIT takes the events with the oldest _dead_lettered_at first. The events
// of one REDRIVE wait after every event that waited before it, in the order
// of _seq, and the REDRIVEs of one transaction in their order, also with the
// clock stopped. A later statement of the transaction does not take an
// event that an earlier one took, or that an earlier TRUNCATE STREAM
// deletes. A redriven event starts its deliveries
// again, and counts its redrives in _redrive_count, and
// osmia_redriven_events_total counts the redriven events.
func TestRedriveMovesTheEventsToTheEndOfTheQueue(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		s, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE TABLE kinds (k STRING, PRIMARY KEY (k))"),
		)
		cl.batch(t, sqlStep("INSERT INTO kinds (k) VALUES ('t1'), ('t3')"))
		cl.emitIn(t, "",
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('t1', X'01') ORDERING KEY 'k'"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('t2', X'02')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('t3', X'03')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('t4', X'04') ORDERING KEY 'k'"),
		)
		cs := g.consume(t, "w")
		got := deliverByType(t, cs, 3)
		termInOrder(t, g, advance, got, "t3", "t1", "t2")
		got = deliverByType(t, cs, 1)
		termInOrder(t, g, advance, got, "t4")
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('t5', X'05')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('t6', X'06')"))

		results := cl.emitIn(t, "",
			sqlStep("REDRIVE FROM dead_letters(w) WHERE type IN (SELECT k FROM kinds) LIMIT 1"),
			sqlStep("SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at"),
			sqlStep("REDRIVE FROM dead_letters(w)"),
		)
		counted(t, "the REDRIVEs", []*osmiav1.StepResult{results[0], results[2]}, 1, 3)
		checkResult(t, "the read of the DLQ after a REDRIVE", results[1], typeColumn, typeRows("t3", "t1", "t2", "t4"), true)
		cl.checkTx(t, "", "SELECT type FROM dead_letters(w)", typeColumn, nil, true)

		// t4 waits for t1, which holds the ordering key of both.
		cs.credit(t, 6)
		order := cs.take(t, 5)
		if types := eventTypes(order); !slices.Equal(types, []string{"t5", "t6", "t3", "t1", "t2"}) {
			t.Fatalf("the deliveries after the REDRIVEs are %v, want t5, t6, t3, and then t1, t2", types)
		}
		byType := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range order {
			byType[typeOf(m)] = m
		}
		termInOrder(t, g, advance, byType, "t1")
		order = append(order, cs.next(t))
		if last := typeOf(order[5]); last != "t4" {
			t.Fatalf("the delivery after the TERM of t1 is %s, want t4", last)
		}
		byType["t4"] = order[5]
		for _, m := range order {
			if redriven := typeOf(m) < "t5"; m.GetDeliverCount() != 1 || (m.GetRedriveCount() == 1) != redriven {
				t.Errorf("the delivery of %s has %d deliveries and %d redrives, want 1 delivery and a redrive: %v", typeOf(m), m.GetDeliverCount(), m.GetRedriveCount(), redriven)
			}
		}
		for _, typ := range []string{"t2", "t3", "t4", "t5", "t6"} {
			g.settleOK(t, ackAction(byType[typ].GetReceipt()))
		}
		cl.checkTx(t, "", "SELECT type, _deliver_count, _redrive_count, payload FROM dead_letters(w)",
			[]*osmiav1.Column{typeColumn[0], deadLetterColumns[10], deadLetterColumns[12], streamColumns[9]},
			[]*osmiav1.Row{values(stringValue("t1"), uint64Value(1), uint64Value(1), bytesValue(1))}, true)
		redriven := consumerSeries(endpointsScrape(t, s), "osmia_redriven_events_total", map[string]string{"object_type": "CONSUMER", "schema_name": "public", "object_name": "w"})
		if !mapsEqual(redriven, map[string]float64{"": 4}) {
			t.Errorf("osmia_redriven_events_total of public.w = %v, want 4", redriven)
		}
		counted(t, "a REDRIVE after a TRUNCATE STREAM", cl.emitIn(t, "", sqlStep("TRUNCATE STREAM jobs"), sqlStep("REDRIVE FROM dead_letters(w)"))[1:], 0)
		cl.checkTx(t, "", "SELECT type FROM dead_letters(w)", typeColumn, nil, true)
	}))
}

// DELETE FROM dead_letters() deletes the events of the DLQ of the Consumer
// for which WHERE holds, LIMIT of them with the oldest _dead_lettered_at
// first, and counts them. RETURNING reads the columns of the events that it
// deletes. Neither the Stream nor the DLQ of another Consumer change. A
// transaction deletes the events of its tenant, and a statement does not
// take an event that an earlier one took, or that an earlier PURGE TENANT
// deletes.
func TestDeleteFromDeadLettersDeletesTheEvents(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
			sqlStep("CREATE CONSUMER a ON jobs"),
			sqlStep("CREATE CONSUMER b ON jobs"),
		)
		cl.emitIn(t, "beta",
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('d1', X'01')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('d2', X'02')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('d3', X'03')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('d4', X'04')"),
		)
		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('d5', X'05')"))
		termInOrder(t, g, advance, deliverByType(t, g.consume(t, "a"), 5), "d3", "d1", "d5", "d2", "d4")
		termInOrder(t, g, advance, deliverByType(t, g.consume(t, "b"), 5), "d1", "d2", "d3", "d4", "d5")

		results := cl.emitIn(t, "beta",
			sqlStep("DELETE FROM dead_letters(a) WHERE type <> 'd3' LIMIT 2 RETURNING type, payload, _dead_letter_reason, _last_error"),
			sqlStep("DELETE FROM dead_letters(a) WHERE type = 'd1' OR type = 'd4'"),
		)
		checkResult(t, "the DELETE with RETURNING", results[0],
			[]*osmiav1.Column{typeColumn[0], streamColumns[9], deadLetterColumns[9], deadLetterColumns[13]},
			[]*osmiav1.Row{
				values(stringValue("d1"), bytesValue(1), stringValue("TERM"), stringValue("failed d1")),
				values(stringValue("d2"), bytesValue(2), stringValue("TERM"), stringValue("failed d2")),
			}, true)
		counted(t, "the second DELETE", results[1:], 1)
		cl.checkTx(t, "beta", "SELECT type FROM dead_letters(a) ORDER BY _dead_lettered_at", typeColumn, typeRows("d3"), true)
		cl.checkTx(t, "acme", "SELECT type FROM dead_letters(a)", typeColumn, typeRows("d5"), true)
		cl.checkTx(t, "beta", "SELECT type FROM dead_letters(b) ORDER BY _dead_lettered_at", typeColumn, typeRows("d1", "d2", "d3", "d4"), true)
		cl.checkTx(t, "beta", "SELECT type FROM jobs", typeColumn, typeRows("d1", "d2", "d3", "d4"), true)

		counted(t, "a DELETE after a PURGE TENANT", cl.emitIn(t, "acme", sqlStep("PURGE TENANT FORCE"), sqlStep("DELETE FROM dead_letters(public.a)"))[1:], 0)
		cl.checkTx(t, "acme", "SELECT type FROM dead_letters(a)", typeColumn, nil, true)
		counted(t, "the DELETE with no WHERE", cl.emitIn(t, "beta", sqlStep("DELETE FROM dead_letters(a)")), 1)
		counted(t, "the DELETE of an empty DLQ", cl.emitIn(t, "beta", sqlStep("DELETE FROM dead_letters(a)")), 0)
		cl.checkQueryIn(t, "beta", "SELECT type FROM dead_letters(a)", typeColumn, nil, true)
	}))
}

// A REDRIVE and a DELETE FROM dead_letters() check their statements as the
// other DML does: assert checks their counts, EXPLAIN shows the reads of
// their subqueries and none of the DLQ, a Query cannot send them, a name
// that is not a Consumer fails with OBJECT_NOT_FOUND, an expression in
// dead_letters() with TYPE_MISMATCH, IN BACKGROUND and the retired REDRIVE
// CONSUMER with SQL_SYNTAX, and a negative LIMIT with INVALID_VALUE. START
// JOB INSERT INTO dead_letters(), of a Consumer or of a Queue, fails with
// INVALID_REQUEST on StartJob, ExecuteTx, Transaction, and Query, and
// changes nothing.
func TestTheStatementsOfTheDLQCheckTheirParts(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test checks the statements before they change the DLQ, which does not depend on the send mode"), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE TABLE kinds (k STRING, PRIMARY KEY (k))"),
			sqlStep("CREATE QUEUE work (type Nullable(STRING))"),
		)
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('x', X'01')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('y', X'02')"))
		termInOrder(t, g, advance, deliverByType(t, g.consume(t, "w"), 2), "x", "y")

		cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "ASSERTION_FAILED", metadata: map[string]string{"matchedCount": "2", "changedCount": "2"}}, &osmiav1.SqlStep{Sql: "REDRIVE FROM dead_letters(w)", Assert: matchedEq(3)})
		cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "ASSERTION_FAILED", metadata: map[string]string{"matchedCount": "1", "changedCount": "1"}}, &osmiav1.SqlStep{Sql: "DELETE FROM dead_letters(w) WHERE type = 'x'", Assert: matchedMin(2)})
		results := cl.batch(t,
			&osmiav1.SqlStep{Sql: "REDRIVE FROM dead_letters(w) WHERE type = 'x'", Assert: matchedEq(1)},
			&osmiav1.SqlStep{Sql: "DELETE FROM dead_letters(w)", Assert: matchedMax(1)},
		)
		counted(t, "the statements with assert", results, 1, 1)
		cl.checkTx(t, "", "SELECT type FROM dead_letters(w)", typeColumn, nil, true)

		for _, sql := range []string{
			"EXPLAIN REDRIVE FROM dead_letters(w) WHERE type IN (SELECT k FROM kinds WHERE k = 'x') LIMIT 1",
			"EXPLAIN DELETE FROM dead_letters(w) WHERE type IN (SELECT k FROM kinds WHERE k = 'x') RETURNING type",
		} {
			cl.checkBoth(t, sql, nil, explainColumns, []*osmiav1.Row{dlqMatch("w"), readOf("kinds", "k")}, true)
		}
		cl.checkBoth(t, "EXPLAIN REDRIVE FROM dead_letters(w)", nil, explainColumns, []*osmiav1.Row{dlqMatch("w")}, true)

		for _, sql := range []string{"REDRIVE FROM dead_letters(w)", "DELETE FROM dead_letters(w)"} {
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
			checkFailure(t, "Query of "+sql, got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"})
		}
		invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		for _, sql := range []string{
			"START JOB INSERT INTO dead_letters(w) (type) SELECT k FROM kinds",
			"START JOB INSERT INTO dead_letters(work) (type) VALUES ('x')",
		} {
			cl.startJobFails(t, invalidRequest, sql)
			cl.fails(t, invalidRequest, sqlStep(sql))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
			checkFailure(t, "Query of "+sql, got, invalidRequest)
			got, _ = g.begin(t, &osmiav1.BeginTx{}).execute(t, sqlStep(sql))
			checkFailure(t, "Transaction of "+sql, got, invalidRequest)
		}
		cl.checkTx(t, "", "SELECT type FROM dead_letters(work)", typeColumn, nil, true)
		notFound := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.jobs"}}
		cl.fails(t, notFound, sqlStep("REDRIVE FROM dead_letters(jobs)"))
		cl.fails(t, notFound, sqlStep("DELETE FROM dead_letters(jobs)"))
		cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "25"}}, sqlStep("DELETE FROM dead_letters('w')"))
		cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "28"}}, sqlStep("DELETE FROM dead_letters(w) IN BACKGROUND"))
		cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "8"}}, sqlStep("REDRIVE CONSUMER w"))
		negative := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
		cl.fails(t, negative, sqlStep("REDRIVE FROM dead_letters(w) LIMIT -1"))
		cl.fails(t, negative, sqlStep("DELETE FROM dead_letters(w) LIMIT $p1", nullValue()))
	}))
}

// A redriven event keeps its bytes until it is settled, also after the
// Stream deletes it: by max_age, and by DROP_OLDEST. Its next delivery has
// its payload, and comes before the events that became visible after the
// REDRIVE.
func TestARedrivenEventKeepsItsBytesAfterTheStreamDeletesIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			_, cl, g, advance := dlqOpsServer(t, c)
			cl.execDDL(t,
				sqlStep("CREATE STREAM aged (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = '1 minute')"),
				sqlStep("CREATE CONSUMER a ON aged"),
				sqlStep("CREATE STREAM ring (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_size = '1 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE CONSUMER r ON ring"),
			)
			cl.emitIn(t, "",
				sqlStep("EMIT INTO aged (type, payload) VALUES ('a1', X'a1')"),
				sqlStep("EMIT INTO ring (type, payload) VALUES ('r1', X'b1')"),
			)
			streams := map[string]*consumeStream{}
			for _, name := range []string{"a", "r"} {
				streams[name] = g.consume(t, name)
				cs := deliverByType(t, streams[name], 1)
				for typ := range cs {
					termInOrder(t, g, advance, cs, typ)
				}
			}
			counted(t, "the REDRIVEs", cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(a)"), sqlStep("REDRIVE FROM dead_letters(r)")), 1, 1)

			advance(2 * time.Minute)
			big := bytesValue(make([]byte, 600<<10)...)
			cl.emitIn(t, "",
				sqlStep("EMIT INTO aged (type, payload) VALUES ('a2', X'')"),
				sqlStep("EMIT INTO ring (type, payload) VALUES ('r2', $p1)", big),
				sqlStep("EMIT INTO ring (type, payload) VALUES ('r3', $p1)", big),
			)
			cl.checkTx(t, "", "SELECT type FROM aged", typeColumn, typeRows("a2"), true)
			cl.checkTx(t, "", "SELECT type FROM ring", typeColumn, typeRows("r3"), true)

			for _, w := range []struct {
				consumer string
				types    []string
				payload  byte
			}{
				{"a", []string{"a1", "a2"}, 0xa1},
				{"r", []string{"r1", "r3"}, 0xb1},
			} {
				cs := streams[w.consumer]
				cs.credit(t, uint32(len(w.types)))
				got := cs.take(t, len(w.types))
				if types := eventTypes(got); !slices.Equal(types, w.types) {
					t.Fatalf("the deliveries of %s are %v, want %v", w.consumer, types, w.types)
				}
				if first := got[0]; !slices.Equal(payloadOf(first), []byte{w.payload}) || first.GetRedriveCount() != 1 {
					t.Errorf("the redriven event of %s has the payload %x and %d redrives, want %x and 1", w.consumer, payloadOf(first), first.GetRedriveCount(), w.payload)
				}
				for _, m := range got {
					g.settleOK(t, ackAction(m.GetReceipt()))
				}
			}
			cl.checkQueryIn(t, "", "SELECT pending_count, inflight_count, dead_letter_count FROM system.consumer_stats",
				columnsOf(t, systemviews.ConsumerStats, "pending_count", "inflight_count", "dead_letter_count"),
				[]*osmiav1.Row{
					values(uint64Value(0), uint64Value(0), uint64Value(0)),
					values(uint64Value(0), uint64Value(0), uint64Value(0)),
				}, true)
		},
	})
}

// A REDRIVE or a DELETE FROM dead_letters() reads the keys of the DLQ that
// it touched: with LIMIT, the events up to the last that it took, so an
// event that moves to the DLQ after them does not conflict, and a change of
// an event among them does; with no LIMIT, the whole DLQ; and with LIMIT 0,
// none.
func TestAWriteOfTheDLQConflictsWithTheEventsThatItRead(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(InteractiveOnly("the test commits another transaction between a statement of a transaction and its commit, which a batch sends in one request"), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE TABLE notes (k STRING, PRIMARY KEY (k))"))
		cl.emitIn(t, "",
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'01')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'02')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e3', X'03')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e4', X'04')"),
		)
		got := deliverByType(t, g.consume(t, "w"), 4)
		termInOrder(t, g, advance, got, "e1", "e2")
		conflict := func(what string, o outcome) {
			t.Helper()
			if o.code != connect.CodeAborted || o.reason != "TX_CONFLICT" {
				t.Errorf("the commit of %s = %v, want TX_CONFLICT", what, o)
			}
		}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		counted(t, "a REDRIVE with LIMIT 1", []*osmiav1.StepResult{tx.run(t, sqlStep("REDRIVE FROM dead_letters(w) LIMIT 1"))}, 1)
		termInOrder(t, g, advance, got, "e3")
		if o := tx.commit(t); o.code != 0 {
			t.Errorf("the commit of a REDRIVE with LIMIT after an event moved to the end of the DLQ = %v, want committed", o)
		}

		tx = cl.begin(t, &osmiav1.BeginTx{})
		counted(t, "a deletion with LIMIT 1", []*osmiav1.StepResult{tx.run(t, sqlStep("DELETE FROM dead_letters(w) LIMIT 1"))}, 1)
		counted(t, "a REDRIVE of the event that the deletion took", cl.batch(t, sqlStep("REDRIVE FROM dead_letters(w) WHERE type = 'e2'")), 1)
		conflict("a deletion whose event left the DLQ", tx.commit(t))

		tx = cl.begin(t, &osmiav1.BeginTx{})
		counted(t, "a REDRIVE with no LIMIT", []*osmiav1.StepResult{tx.run(t, sqlStep("REDRIVE FROM dead_letters(w) WHERE type = 'e3'"))}, 1)
		termInOrder(t, g, advance, got, "e4")
		conflict("a REDRIVE with no LIMIT after an event moved to the DLQ", tx.commit(t))

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO notes (k) VALUES ('n')"))
		counted(t, "a REDRIVE with LIMIT 0", []*osmiav1.StepResult{tx.run(t, sqlStep("REDRIVE FROM dead_letters(w) LIMIT 0"))}, 0)
		counted(t, "a deletion of the DLQ", cl.batch(t, sqlStep("DELETE FROM dead_letters(w)")), 2)
		if o := tx.commit(t); o.code != 0 {
			t.Errorf("the commit of a REDRIVE with LIMIT 0 = %v, want committed", o)
		}
	}))
}

// The events that a REDRIVE moves count in the writes of its transaction:
// a transaction whose writes, with them, pass 64 MiB fails with
// TX_TOO_LARGE and changes nothing, and REDRIVEs with LIMIT, repeated until
// one moves no event, move the whole DLQ.
func TestARedriveOverTheLimitOfTheWritesRepeatsWithLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the request carries writes near 64 MiB, which the JSON of the HTTP entry point makes larger than the limit of a request"),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			_, cl, g, advance := dlqOpsServer(t, c)
			cl.execDDL(t,
				sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 1, ack_wait = '1 second', max_inflight = 1000)"),
				sqlStep("CREATE TABLE pad (id INT64, v BYTES, PRIMARY KEY (id))"),
			)
			const events = 1000
			emits := make([]*osmiav1.SqlStep, events)
			for i := range emits {
				emits[i] = sqlStep("EMIT INTO jobs (type, payload) VALUES ('e', X'')")
			}
			cl.emitIn(t, "", emits...)
			cs := g.consume(t, "w")
			cs.credit(t, events)
			cs.take(t, events)
			// No stream holds the Consumer while its deliveries expire.
			cs.close(t)
			advance(2 * time.Second)
			count := "SELECT count(*) AS n FROM dead_letters(w)"
			checkAfterAdvance(t, c.configuration, cl, "", count, []*osmiav1.Row{values(int64Value(events))})

			// The rows leave about 300 KiB of the 64 MiB, and the REDRIVE of
			// 1000 events writes more.
			const rowBytes = 1000 << 10
			var steps []*osmiav1.SqlStep
			for i := range 64 {
				size := rowBytes
				if i == 63 {
					size = (64 << 20) - 300<<10 - 63*rowBytes
				}
				steps = append(steps, sqlStep("INSERT INTO pad (id, v) VALUES ($p1, $p2)", int64Value(int64(i)), bytesValue(make([]byte, size)...)))
			}
			res, err := cl.send(t.Context(), inTenant("", append(steps, sqlStep("REDRIVE FROM dead_letters(w)"))...))
			got := record(t, "ExecuteTx", res, err)
			if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || got.metadata["limit"] != "writes" {
				t.Fatalf("a REDRIVE over the limit of the writes = %v, want TX_TOO_LARGE with the limit writes", got)
			}
			cl.checkQueryIn(t, "", count, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(events))}, true)
			cl.checkQueryIn(t, "", "SELECT count(*) AS n FROM pad", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)

			var moved []uint64
			for {
				n := cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(w) LIMIT 300"))[0].GetChangedCount()
				moved = append(moved, n)
				if n == 0 || len(moved) > 10 {
					break
				}
			}
			if !slices.Equal(moved, []uint64{300, 300, 300, 100, 0}) {
				t.Errorf("the REDRIVEs with LIMIT 300 moved %v events, want 300, 300, 300, 100, and 0", moved)
			}
			cl.checkQueryIn(t, "", count, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
			cl.checkQueryIn(t, "", "SELECT pending_count FROM system.consumer_stats", columnsOf(t, systemviews.ConsumerStats, "pending_count"), []*osmiav1.Row{values(uint64Value(events))}, true)
		},
	})
}

// A REDRIVE reads the events of the DLQ by the name that AS gives, follows
// their LINKs and runs subqueries in WHERE, takes LIMIT events in the order
// of _dead_lettered_at, and returns in RETURNING each event as the DLQ had
// it: with the counts before the REDRIVE resets them. A redriven event is
// delivered with its first delivery and one more redrive.
func TestRedriveReturnsTheEventsAsTheDLQHadThem(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE STREAM orders (plan INT64, type Nullable(STRING), LINK pl (plan) TO plans)"),
			sqlStep("CREATE CONSUMER w ON orders"),
		)
		cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic'), (2, 'pro')"))
		for _, ins := range []string{
			"INSERT INTO dead_letters(w) (plan, type, _deliver_count, _defer_count, _redrive_count, _last_error, _dead_letter_reason) VALUES (1, 'o1', 7, 3, 2, 'boom', 'MAX_DEFER')",
			"INSERT INTO dead_letters(w) (plan, type) VALUES (2, 'o2')",
			"INSERT INTO dead_letters(w) (plan, type, _deliver_count) VALUES (1, 'o3', 5)",
		} {
			advance(time.Second)
			cl.emitIn(t, "", sqlStep(ins))
		}
		res := cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(w) AS d WHERE d.pl.name = 'basic' AND d.plan IN (SELECT id FROM plans) LIMIT 1 RETURNING d.type, d.pl.name, d._deliver_count, d._defer_count, d._redrive_count, d._last_error"))
		checkResult(t, "the REDRIVE with RETURNING", res[0],
			[]*osmiav1.Column{typeColumn[0], {Name: "name", Type: "Nullable(STRING)"}, deadLetterColumns[10], deadLetterColumns[11], deadLetterColumns[12], deadLetterColumns[13]},
			[]*osmiav1.Row{values(stringValue("o1"), stringValue("basic"), uint64Value(7), uint64Value(3), uint64Value(2), stringValue("boom"))}, true)
		cl.checkQueryIn(t, "", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at", typeColumn, typeRows("o2", "o3"), true)
		cs := g.consume(t, "w")
		cs.credit(t, 1)
		if m := cs.next(t); typeOf(m) != "o1" || m.GetDeliverCount() != 1 || m.GetRedriveCount() != 3 {
			t.Errorf("the delivery after the REDRIVE is %v, want o1 with its first delivery and 3 redrives", m)
		}
	}))
}

// A REDRIVE of the DLQ of a Queue moves its events back to the Queue, which
// counts them in its max_size and max_size_per_tenant: a REDRIVE that the
// Queue has no room for fails with BUFFER_FULL or TENANT_QUOTA_EXCEEDED, and
// leaves the DLQ as it was. The DLQ of a Queue does not count in its limits,
// and a DELETE FROM dead_letters() deletes its events.
func TestARedriveOfAQueueChecksItsLimits(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the events are near the limit of a request, which the JSON of the HTTP entry point makes larger"),
		config: AllConfigs(),
		send:   BatchOnly("the test checks the outcome of each REDRIVE, which does not depend on the send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			_, cl, g, _ := dlqOpsServer(t, c)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE QUEUE gq (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_size = '1 MiB')"),
				sqlStep("CREATE QUEUE tq "+tenantEvents+" WITH (max_size_per_tenant = '1 MiB')"),
			)
			big := bytesValue(make([]byte, 600<<10)...)
			for _, x := range []struct {
				queue, tenant string
				want          failure
			}{
				{"gq", "", failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL"}},
				{"tq", "acme", failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED"}},
			} {
				cl.emitIn(t, x.tenant,
					sqlStep("INSERT INTO dead_letters("+x.queue+") (type, payload) VALUES ('d1', $p1)", big),
					sqlStep("INSERT INTO dead_letters("+x.queue+") (type, payload) VALUES ('d2', X'01')"),
					sqlStep("EMIT INTO "+x.queue+" (type, payload) VALUES ('e1', $p1)", big),
				)
				got := cl.executeTx(t, inTenant(x.tenant, sqlStep("REDRIVE FROM dead_letters("+x.queue+") WHERE type = 'd1'")))
				failsWithMeta(t, "a REDRIVE of "+x.queue+" over its limit", got, x.want)
				counted(t, "a REDRIVE of "+x.queue+" within its limit", cl.emitIn(t, x.tenant, sqlStep("REDRIVE FROM dead_letters("+x.queue+") WHERE type = 'd2'")), 1)
				cl.checkQueryIn(t, x.tenant, "SELECT type FROM dead_letters("+x.queue+")", typeColumn, typeRows("d1"), true)
				counted(t, "a DELETE of the DLQ of "+x.queue, cl.emitIn(t, x.tenant, sqlStep("DELETE FROM dead_letters("+x.queue+") AS d WHERE d.type = 'd1'")), 1)
				cs := g.consumeFor(t, x.queue, x.tenant)
				cs.credit(t, 2)
				if types := eventTypes(cs.take(t, 2)); !slices.Equal(types, []string{"e1", "d2"}) {
					t.Errorf("the deliveries of %s are %v, want e1 and then the redriven d2", x.queue, types)
				}
			}
		},
	})
}

// An event that a REDRIVE moved back from the DLQ of a Consumer and that
// the Stream does not hold, such as an event that INSERT INTO dead_letters()
// put in the DLQ, stays after a SEEK CONSUMER, and is delivered.
func TestARedrivenEventOutOfTheStreamStaysAfterASeek(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		_, cl, g, _ := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		cl.emitIn(t, "", sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('out')"))
		counted(t, "the REDRIVE and the SEEK", cl.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(w)"), sqlStep("SEEK CONSUMER w TO LATEST")), 1, 0)
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type) VALUES ('after')"))
		cs := g.consume(t, "w")
		cs.credit(t, 2)
		types := eventTypes(cs.take(t, 2))
		slices.Sort(types)
		if !slices.Equal(types, []string{"after", "out"}) {
			t.Errorf("the deliveries after the SEEK are %v, want the redriven event out and the event after", types)
		}
	}))
}

// A read of the DLQ whose WHERE has _ordering_key = <value> or _event_id =
// <value> reads the events of that key alone: EXPLAIN shows the column that
// narrows the read, and a transaction that read the events of one ordering
// key does not conflict with a move of an event of another ordering key to
// the DLQ, and conflicts with one of its own. So is a REDRIVE of one ordering
// key. The conflict names the read as EXPLAIN does.
func TestAReadOfTheDLQByOrderingKeyConflictsWithItsKeyAlone(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(InteractiveOnly("the test commits another transaction between a statement of a transaction and its commit, which a batch sends in one request"), func(t *testing.T, c combination) {
		_, cl, _, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"), sqlStep("CREATE TABLE notes (k STRING, PRIMARY KEY (k))"))
		for _, q := range []struct{ sql, col string }{
			{"EXPLAIN SELECT type FROM dead_letters(w) WHERE _ordering_key = 'k1'", "_ordering_key"},
			{"EXPLAIN SELECT type FROM dead_letters(w) WHERE _event_id = CAST('019512ef-0000-7000-8000-000000000001' AS UUID)", "_event_id"},
		} {
			cl.checkQueryIn(t, "", q.sql, explainColumns, []*osmiav1.Row{dlqRead("w", "w", q.col)}, true)
		}
		cl.checkTx(t, "", "EXPLAIN REDRIVE FROM dead_letters(w) WHERE _ordering_key = 'k1' AND _dead_lettered_at > NOW()", explainColumns, []*osmiav1.Row{dlqMatch("w", "_ordering_key", "_dead_lettered_at")}, true)
		insert := func(key string) {
			advance(time.Second)
			cl.batch(t, sqlStep("INSERT INTO dead_letters(w) (type, _ordering_key) VALUES ($p1, $p1)", stringValue(key)))
		}
		insert("k1")
		for i, tc := range []struct {
			name, sql string
			// path is the path of the read: the item of a read, and none
			// for a REDRIVE.
			path string
		}{
			{"a read", "SELECT count(*) AS n FROM dead_letters(w) WHERE _ordering_key = 'k1'", "w"},
			{"a REDRIVE", "REDRIVE FROM dead_letters(w) WHERE _ordering_key = 'k1' AND type = 'none'", ""},
		} {
			for _, other := range []bool{true, false} {
				tx := cl.begin(t, &osmiav1.BeginTx{})
				tx.run(t, sqlStep(tc.sql))
				tx.run(t, sqlStep("INSERT INTO notes (k) VALUES ($p1)", stringValue(strconv.Itoa(i)+strconv.FormatBool(other))))
				if other {
					insert("k2")
					if got := tx.commit(t); got.code != 0 {
						t.Errorf("the commit of %s of k1 after a move of k2 = %v, want committed", tc.name, got)
					}
					continue
				}
				insert("k1")
				want := map[string]string{"objectType": "CONSUMER", "objectName": "public.w", "keyType": "DEAD_LETTERED_AT", "rangeColumns": "_ordering_key"}
				if tc.path != "" {
					want["path"] = tc.path
				}
				wantError(t, "the commit of "+tc.name+" of k1 after a move of k1", tx.commit(t), connect.CodeAborted, "TX_CONFLICT", want)
			}
		}
	}))
}

// osmia_emitted_events_total counts the events that EMIT INTO adds to a
// Stream or a Queue. INSERT INTO dead_letters() puts an event in a DLQ,
// and REDRIVE FROM dead_letters() moves it back to its Consumer or its
// Queue. Neither emits the event, so neither counts.
func TestTheStatementsOfTheDLQEmitNoEvents(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		s, cl, _, _ := dlqOpsServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE QUEUE q (type Nullable(STRING), payload Nullable(BYTES))"),
		)
		emitted := func(what string) {
			t.Helper()
			families := endpointsScrape(t, s)
			for _, x := range []struct {
				objectType, name string
				want             float64
			}{{"STREAM", "jobs", 2}, {"QUEUE", "q", 1}} {
				got := consumerSeries(families, "osmia_emitted_events_total", map[string]string{"object_type": x.objectType, "schema_name": "public", "object_name": x.name})
				if !mapsEqual(got, map[string]float64{"": x.want}) {
					t.Errorf("%s: osmia_emitted_events_total of public.%s = %v, want %v", what, x.name, got, x.want)
				}
			}
		}
		cl.emitIn(t, "",
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'01')"),
			sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'02')"),
			sqlStep("EMIT INTO q (type, payload) VALUES ('e3', X'03')"),
		)
		emitted("after the EMITs")
		cl.emitIn(t, "",
			sqlStep("INSERT INTO dead_letters(w) (type, payload) VALUES ('d1', X'04')"),
			sqlStep("INSERT INTO dead_letters(q) (type, payload) VALUES ('d2', X'05')"),
		)
		emitted("after the insertions into the DLQs")
		counted(t, "the REDRIVEs", cl.emitIn(t, "",
			sqlStep("REDRIVE FROM dead_letters(w)"),
			sqlStep("REDRIVE FROM dead_letters(q)"),
		), 1, 1)
		emitted("after the REDRIVEs")
	}))
}
