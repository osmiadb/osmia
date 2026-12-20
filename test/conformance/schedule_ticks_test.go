package conformance

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file add ticks to Schedules with TRIGGER SCHEDULE,
// consume them with Consume, settle them with ACK, NAK, DEFER, and TERM ON
// the Schedule, and read and change their unsettled ticks and their DLQ.

// tickSystemColumns are the names of the system columns of a tick, in
// their order: the eight of every event, and then _scheduled_at and
// _trigger.
var tickSystemColumns = []string{"_event_id", "_seq", "_emitted_at", "_visible_at", "_ordering_key", "_name", "_headers", "_caused_by", "_scheduled_at", "_trigger"}

// scheduleTicksScenario is the scenario of a test of ticks that consumes
// them: the gRPC entry point, every configuration, and batches.
func scheduleTicksScenario(run func(t *testing.T, c combination)) scenario {
	return scenario{
		entry:  GRPCOnly("Consume requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("the test checks the outcome of each settlement, which does not depend on the send mode"),
		run:    run,
	}
}

// columnNames returns the names of the columns of a result.
func columnNames(cols []*osmiav1.Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.GetName()
	}
	return out
}

// queryColumns runs sql with Query and no tenant, and returns the names of
// the columns of its result.
func (c *client) queryColumns(t *testing.T, sql string) []string {
	t.Helper()
	got, res := c.query(t, &osmiav1.QueryRequest{Sql: sql})
	if got.code != 0 {
		t.Fatalf("Query of %s = %v, want its rows", sql, got)
	}
	return columnNames(res.GetColumns())
}

// tickCount returns the number of the unsettled ticks of the Schedule
// name.
func (c *client) tickCount(t *testing.T, name string) uint64 {
	t.Helper()
	rows := c.queryNotRecorded(t, "", "SELECT count(*) FROM unsettled_events("+name+")")
	if len(rows) != 1 {
		t.Fatalf("the count of the ticks of %s has %d rows, want 1", name, len(rows))
	}
	return uint64(rows[0].GetValues()[0].GetInt64Value())
}

// failsAt runs sql in a batch with the tenant tenant, and fails the test
// unless the batch fails with the code and the reason of want, and with
// its metadata among others.
func (c *client) failsAt(t *testing.T, tenant, sql string, want failure) {
	t.Helper()
	failsWithMeta(t, "ExecuteTx of "+sql+" with the tenant "+tenant, c.executeTx(t, inTenant(tenant, sqlStep(sql))), want)
}

// TRIGGER SCHEDULE adds one tick, which is visible at once and counts 1.
// Its _scheduled_at is the commit time without AT, and the value of AT with
// it, also a time in the past or in the future; _trigger is 'manual',
// _ordering_key and _name are NULL, _headers is empty, and _caused_by has
// no event of a transaction without a settlement. RETURNING reads the ten
// columns of a tick. A NULL AT fails with INVALID_VALUE. unsettled_events()
// shows the ticks with the seventeen columns of a tick that waits, and an
// idempotency key keeps a TRIGGER SCHEDULE sent again from adding a second
// tick.
func TestScheduleTicksTriggerAddsATick(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING reads _seq, which a statement of an interactive transaction reads only in the steps of CommitTx; TestScheduleTicksReturningOfTheCommit sends the interactive transactions"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *')"))

			res := cl.emitIn(t, "",
				sqlStep("TRIGGER SCHEDULE s RETURNING _seq, _emitted_at = _visible_at AND _scheduled_at = _emitted_at AS at_commit, _trigger, _ordering_key, _name, _headers, _caused_by, _event_id IS NOT NULL AS has_id"),
				sqlStep("TRIGGER SCHEDULE s AT TIMESTAMP '2026-03-31 18:00:00Z' RETURNING _seq, _scheduled_at, _trigger, _visible_at = _emitted_at AS visible"),
				sqlStep("TRIGGER SCHEDULE s AT TIMESTAMP '9999-01-01 00:00:00Z' RETURNING _scheduled_at, _visible_at <= NOW() + INTERVAL '1 hour' AS visible"),
			)
			counted(t, "the TRIGGER SCHEDULEs", res, 1, 1, 1)
			checkResult(t, "TRIGGER SCHEDULE without AT", res[0], []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"}, {Name: "at_commit", Type: "BOOL"}, {Name: "_trigger", Type: "STRING"},
				{Name: "_ordering_key", Type: "Nullable(STRING)"}, {Name: "_name", Type: "Nullable(STRING)"},
				{Name: "_headers", Type: "Map(STRING, STRING)"}, {Name: "_caused_by", Type: "Array(UUID)"}, {Name: "has_id", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(1), boolValue(true), stringValue("manual"), nullValue(), nullValue(), mapValue(), arrayValue(), boolValue(true))}, true)
			checkResult(t, "TRIGGER SCHEDULE AT a past time", res[1], []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"}, {Name: "_scheduled_at", Type: "TIMESTAMP"}, {Name: "_trigger", Type: "STRING"}, {Name: "visible", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(2), timestampValue(time.Date(2026, 3, 31, 18, 0, 0, 0, time.UTC).Unix(), 0), stringValue("manual"), boolValue(true))}, true)
			checkResult(t, "TRIGGER SCHEDULE AT a future time", res[2], []*osmiav1.Column{
				{Name: "_scheduled_at", Type: "TIMESTAMP"}, {Name: "visible", Type: "BOOL"},
			}, []*osmiav1.Row{values(timestampValue(time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), 0), boolValue(true))}, true)

			want := append(slices.Clone(tickSystemColumns), "_state", "_delivered_at", "_due_at", "_deliver_count", "_defer_count", "_redrive_count", "_last_error")
			if got := cl.queryColumns(t, "SELECT * FROM unsettled_events(s) WHERE _seq = 0"); !slices.Equal(got, want) {
				t.Errorf("the columns of unsettled_events(s) are %v, want %v", got, want)
			}
			cl.checkQueryIn(t, "", "SELECT _seq, _trigger, _state, _deliver_count FROM unsettled_events(s) ORDER BY _seq", []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"}, {Name: "_trigger", Type: "STRING"}, {Name: "_state", Type: "STRING"}, {Name: "_deliver_count", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(uint64Value(1), stringValue("manual"), stringValue("PENDING"), uint64Value(0)),
				values(uint64Value(2), stringValue("manual"), stringValue("PENDING"), uint64Value(0)),
				values(uint64Value(3), stringValue("manual"), stringValue("PENDING"), uint64Value(0)),
			}, true)

			checkFailure(t, "TRIGGER SCHEDULE AT NULL", cl.executeTx(t, inTenant("", sqlStep("TRIGGER SCHEDULE s AT NULL"))), stepFailure(invalidValue, 1))

			req := inTenant("", sqlStep("TRIGGER SCHEDULE s"))
			req.IdempotencyKey = "tick-1"
			if first := cl.emitTx(t, req); first.GetReplayed() {
				t.Errorf("the first TRIGGER SCHEDULE with an idempotency key is replayed")
			}
			if again := cl.emitTx(t, req); !again.GetReplayed() || len(again.GetResults()) != 1 || again.GetResults()[0].GetChangedCount() != 1 {
				t.Errorf("the TRIGGER SCHEDULE sent again = %v, want replayed with the count 1", again)
			}
			if n := cl.tickCount(t, "s"); n != 4 {
				t.Errorf("s has %d ticks after the TRIGGER SCHEDULE sent again, want 4", n)
			}
		},
	})
}

// RETURNING of TRIGGER SCHEDULE reads the values that the commit gives,
// _seq, _emitted_at, _visible_at, _caused_by, and _scheduled_at without AT,
// in a batch and in the steps of CommitTx. A dry run and a statement of an
// interactive transaction before CommitTx cannot read them, and fail with
// INVALID_REQUEST, and so does an item that reads them with a subquery, a
// path, or a volatile function. _scheduled_at with AT is no such value, and
// reads in each of them. A transaction that rolls back adds no tick.
func TestScheduleTicksReturningOfTheCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *')"))
		committed := []string{"_seq", "_emitted_at", "_visible_at", "_caused_by", "_scheduled_at", "*", "_trigger, _seq"}

		for _, item := range committed {
			dry := inTenant("", sqlStep("TRIGGER SCHEDULE s RETURNING "+item))
			dry.DryRun = true
			checkFailure(t, "a dry run of TRIGGER SCHEDULE RETURNING "+item, cl.executeTx(t, dry), stepFailure(invalidRequest, 1))
			tx := cl.begin(t, &osmiav1.BeginTx{})
			got, _ := tx.execute(t, sqlStep("TRIGGER SCHEDULE s RETURNING "+item))
			failsWithMeta(t, "TRIGGER SCHEDULE RETURNING "+item+" before CommitTx", got, invalidRequest)
		}
		for _, item := range []string{"CAST(_seq AS STRING) || CAST(uuidv4() AS STRING)", "(SELECT _seq)", "CAST(_scheduled_at AS STRING) || CAST(uuidv4() AS STRING)"} {
			failsWithMeta(t, "a batch of TRIGGER SCHEDULE RETURNING "+item, cl.executeTx(t, inTenant("", sqlStep("TRIGGER SCHEDULE s RETURNING "+item))), invalidRequest)
		}
		at := "TRIGGER SCHEDULE s AT TIMESTAMP '2026-03-31 18:00:00Z' RETURNING _scheduled_at, _trigger"
		atRow := []*osmiav1.Row{values(timestampValue(time.Date(2026, 3, 31, 18, 0, 0, 0, time.UTC).Unix(), 0), stringValue("manual"))}
		atColumns := []*osmiav1.Column{{Name: "_scheduled_at", Type: "TIMESTAMP"}, {Name: "_trigger", Type: "STRING"}}
		dry := inTenant("", sqlStep(at))
		dry.DryRun = true
		checkResult(t, "a dry run of TRIGGER SCHEDULE AT", cl.emitTx(t, dry).GetResults()[0], atColumns, atRow, true)
		if n := cl.tickCount(t, "s"); n != 0 {
			t.Fatalf("s has %d ticks after the dry runs and the failures, want 0", n)
		}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "TRIGGER SCHEDULE AT before CommitTx", tx.run(t, sqlStep(at)), atColumns, atRow, true)
		got, res := tx.commitWithSteps(t, sqlStep("TRIGGER SCHEDULE s RETURNING _seq, _scheduled_at = _emitted_at AND _visible_at = _emitted_at AS at_commit, _caused_by"))
		if got.code != 0 {
			t.Fatalf("CommitTx with TRIGGER SCHEDULE RETURNING _seq = %v, want committed", got)
		}
		checkResult(t, "TRIGGER SCHEDULE in the steps of CommitTx", res.GetResults()[0], []*osmiav1.Column{
			{Name: "_seq", Type: "UINT64"}, {Name: "at_commit", Type: "BOOL"}, {Name: "_caused_by", Type: "Array(UUID)"},
		}, []*osmiav1.Row{values(uint64Value(2), boolValue(true), arrayValue())}, true)
		if end, _ := tx.answer(t, "CommitTx"); end.response != endOfStream {
			t.Errorf("after committed, the stream gives %v, want its end", end)
		}
		all := cl.batchIn(t, "", sqlStep("TRIGGER SCHEDULE s RETURNING *"))[0]
		if names := columnNames(all.GetRows().GetColumns()); !slices.Equal(names, tickSystemColumns) {
			t.Errorf("RETURNING * of TRIGGER SCHEDULE has the columns %v, want %v", names, tickSystemColumns)
		}
		if n := cl.tickCount(t, "s"); n != 3 {
			t.Fatalf("s has %d ticks after the commits, want 3", n)
		}

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("TRIGGER SCHEDULE s"))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("RollbackTx = %v, want rolled back", got)
		}
		if n := cl.tickCount(t, "s"); n != 3 {
			t.Errorf("s has %d ticks after the rollback, want 3", n)
		}
	}))
}

// The workers of a Schedule share its ticks, at most max_inflight at a
// time. A delivery of a tick has its scheduled time and its trigger, and no
// columns, values, headers, or causes. ACK completes a tick, NAK and DEFER
// deliver it again, Extend extends its delivery, and TERM and the last
// delivery after max_deliver move it to the DLQ of the Schedule, whose
// sixteen columns dead_letters() reads. A settlement of a transaction that
// rolls back changes nothing. REDRIVE moves a tick back, and DELETE FROM
// dead_letters() deletes it.
func TestScheduleTicksAreConsumedAndSettled(t *testing.T) {
	parallel(t)
	runScenario(t, scheduleTicksScenario(func(t *testing.T, c combination) {
		_, cl, g, advance := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE SCHEDULE billing WITH (cron = '0 9 * * *', max_inflight = 2, max_deliver = 2, ack_wait = '10 seconds', retry_delay_min = '1 millisecond', retry_delay_max = '1 millisecond')"))
		future := time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE billing"), sqlStep("TRIGGER SCHEDULE billing AT TIMESTAMP '9999-01-01 00:00:00Z'"), sqlStep("TRIGGER SCHEDULE billing"))

		// Each worker takes one credit first, so that each gets one tick of
		// max_inflight whatever the order in which the credits come.
		w1, w2 := g.consume(t, "billing"), g.consume(t, "billing")
		w1.credit(t, 1)
		first := w1.take(t, 1)
		w2.credit(t, 1)
		first = append(first, w2.take(t, 1)...)
		w1.credit(t, 4)
		w2.credit(t, 4)
		w1.quiet(t)
		w2.quiet(t)
		var tick2 *osmiav1.DeliveredMessage
		for _, m := range first {
			if m.GetTrigger() != "manual" || m.GetScheduledAt() == nil || len(m.GetColumns()) != 0 || len(m.GetValues()) != 0 || len(m.GetHeaders()) != 0 || len(m.GetCausedBy()) != 0 || m.GetTenant() != nil {
				t.Errorf("the delivery of a tick = %v, want the trigger manual, a scheduled time, and no columns, values, headers, causes, or tenant", m)
			}
			if m.GetSeq() == 2 {
				tick2 = m
			}
		}
		if tick2 == nil || !tick2.GetScheduledAt().AsTime().Equal(future) {
			t.Fatalf("the first deliveries are %v, want the ticks 1 and 2, with the scheduled time %s for the tick 2", first, future)
		}

		tx := g.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("ACK ON billing $p1", stringValue(tick2.GetReceipt())))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("RollbackTx = %v, want rolled back", got)
		}
		g.checkQueryIn(t, "", "SELECT _seq FROM unsettled_events(billing) WHERE _state = 'INFLIGHT' ORDER BY _seq", []*osmiav1.Column{{Name: "_seq", Type: "UINT64"}}, []*osmiav1.Row{values(uint64Value(1)), values(uint64Value(2))}, true)

		for _, m := range first {
			g.settleOK(t, extendAction(m.GetReceipt()))
		}
		g.settleOK(t, ackAction(tick2.GetReceipt()))
		third := waitAny(t, w1, w2)
		if third.GetSeq() != 3 {
			t.Fatalf("the delivery after the ACK = %v, want the tick 3", third)
		}
		for _, m := range first {
			if m.GetSeq() == 1 {
				g.settleOK(t, termAction(m.GetReceipt(), "unexpected"))
			}
		}
		g.settleOK(t, nakAction(third.GetReceipt(), durationpb.New(0), ""))
		again := waitAny(t, w1, w2)
		if again.GetSeq() != 3 || again.GetDeliverCount() != 2 {
			t.Fatalf("the delivery after the NAK = %v, want the tick 3 for the second time", again)
		}
		g.settleOK(t, &settleAction{kind: "DEFER", receipt: again.GetReceipt(), delay: durationpb.New(0)})
		deferred := waitAny(t, w1, w2)
		if deferred.GetSeq() != 3 || deferred.GetDeliverCount() != 2 || deferred.GetDeferCount() != 1 {
			t.Fatalf("the delivery after the DEFER = %v, want the tick 3 deferred once", deferred)
		}
		advance(11 * time.Second)

		want := append(slices.Clone(tickSystemColumns), "_dead_lettered_at", "_dead_letter_reason", "_deliver_count", "_defer_count", "_redrive_count", "_last_error")
		if got := g.queryColumns(t, "SELECT * FROM dead_letters(billing) WHERE _seq = 0"); !slices.Equal(got, want) {
			t.Errorf("the columns of dead_letters(billing) are %v, want %v", got, want)
		}
		dlq := []*osmiav1.Column{{Name: "_seq", Type: "UINT64"}, {Name: "_trigger", Type: "STRING"}, {Name: "_dead_letter_reason", Type: "STRING"}, {Name: "_last_error", Type: "Nullable(STRING)"}}
		waitRows(t, g, "SELECT _seq, _trigger, _dead_letter_reason, _last_error FROM dead_letters(billing) ORDER BY _seq", dlq, []*osmiav1.Row{
			values(uint64Value(1), stringValue("manual"), stringValue("TERM"), stringValue("unexpected")),
			values(uint64Value(3), stringValue("manual"), stringValue("MAX_DELIVER"), nullValue()),
		})

		counted(t, "the REDRIVE", g.emitIn(t, "", sqlStep("REDRIVE FROM dead_letters(billing) WHERE _seq = 1 RETURNING _scheduled_at IS NOT NULL")), 1)
		back := waitAny(t, w1, w2)
		if back.GetSeq() != 1 || back.GetRedriveCount() != 1 || back.GetTrigger() != "manual" {
			t.Fatalf("the delivery after the REDRIVE = %v, want the tick 1 redriven once", back)
		}
		g.settleOK(t, ackAction(back.GetReceipt()))
		counted(t, "the DELETE FROM dead_letters()", g.emitIn(t, "", sqlStep("DELETE FROM dead_letters(billing) AS d WHERE d._trigger = 'manual'")), 1)
		g.checkQueryIn(t, "", "SELECT _seq FROM dead_letters(billing)", []*osmiav1.Column{{Name: "_seq", Type: "UINT64"}}, nil, true)
		if n := g.tickCount(t, "billing"); n != 0 {
			t.Errorf("billing has %d unsettled ticks at the end, want 0", n)
		}
	}))
}

// waitAny waits for the next delivery of either stream, and returns it.
func waitAny(t *testing.T, streams ...*consumeStream) *osmiav1.DeliveredMessage {
	t.Helper()
	var m *osmiav1.DeliveredMessage
	take := func() bool {
		for _, s := range streams {
			s.mu.Lock()
			if len(s.got) > 0 {
				m = s.got[0]
				s.got = s.got[1:]
				s.mu.Unlock()
				return true
			}
			s.mu.Unlock()
		}
		return false
	}
	if !procrunner.Until(consumePatience, take) {
		t.Fatalf("no stream of Consume got a delivery for %s", consumePatience)
	}
	return m
}

// waitRows waits until the query sql with no tenant gives the rows want,
// in their order: the transitions of the deliveries that the clock makes
// due run on the server after the clock moved.
func waitRows(t *testing.T, cl *client, sql string, columns []*osmiav1.Column, want []*osmiav1.Row) {
	t.Helper()
	// After the patience, the check below reports the rows.
	procrunner.Until(consumePatience, func() bool { return len(cl.queryNotRecorded(t, "", sql)) == len(want) })
	cl.checkQueryIn(t, "", sql, columns, want, true)
}

// A Schedule takes TRIGGER SCHEDULE up to its max_size: the tick over it
// fails with BUFFER_FULL, which names the Schedule. The DLQ does not count
// in max_size, and a REDRIVE that the Schedule has no room for fails with
// BUFFER_FULL too.
func TestScheduleTicksStayWithinMaxSize(t *testing.T) {
	parallel(t)
	sc := scheduleTicksScenario(func(t *testing.T, c combination) {
		_, cl, g, _ := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *', max_size = '1 MiB')"))
		full := failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "SCHEDULE", "objectName": "public.s"}}
		var n int
		for {
			steps := make([]*osmiav1.SqlStep, 1024)
			for i := range steps {
				steps[i] = sqlStep("TRIGGER SCHEDULE s")
			}
			got := cl.executeTx(t, inTenant("", steps...))
			if got.code != 0 {
				failsWithMeta(t, "a TRIGGER SCHEDULE over max_size", got, full)
				break
			}
			if n += len(steps); n > 64<<10 {
				t.Fatalf("s took %d ticks of a max_size of 1 MiB, want BUFFER_FULL before", n)
			}
		}
		for {
			got := cl.executeTx(t, inTenant("", sqlStep("TRIGGER SCHEDULE s")))
			if got.code != 0 {
				failsWithMeta(t, "a TRIGGER SCHEDULE over max_size", got, full)
				break
			}
		}
		cs := g.consume(t, "s")
		cs.credit(t, 1)
		g.settleOK(t, termAction(cs.next(t).GetReceipt(), ""))
		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE s"))
		failsWithMeta(t, "a REDRIVE over max_size", cl.executeTx(t, inTenant("", sqlStep("REDRIVE FROM dead_letters(s)"))), full)
		g.checkQueryIn(t, "", "SELECT count(*) AS n FROM dead_letters(s)", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, true)
	})
	sc.large = true
	runScenario(t, sc)
}

// The statements that a Schedule does not take fail with the reasons of
// their rules: EMIT, CANCEL, and FROM <schedule> with INVALID_REQUEST, and
// the statements and the functions of other objects with OBJECT_NOT_FOUND.
// A request with a tenant, and a CROSS TENANT query, cannot reach the
// ticks of a Schedule, which have no tenant. EXPLAIN names the Schedule
// whose ticks or DLQ a query reads.
func TestScheduleTicksRefuseWhatAScheduleDoesNotTake(t *testing.T) {
	parallel(t)
	runScenario(t, scheduleTicksScenario(func(t *testing.T, c combination) {
		cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *')"))
		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE s"))
		cs := cl.consume(t, "s")
		cs.credit(t, 1)
		receipt := cs.next(t).GetReceipt()

		for _, f := range []struct {
			tenant, sql string
			want        failure
		}{
			{"", "EMIT INTO s", invalidRequest},
			{"", "CANCEL ON s RECEIPT '" + receipt + "'", invalidRequest},
			{"", "CANCEL ON s NAMED 'n'", invalidRequest},
			{"", "SELECT * FROM s", invalidRequest},
			{"", "INSERT INTO dead_letters(s) (_last_error) VALUES ('x')", notFoundOf("CONSUMER", "public.s")},
			{"", "SELECT * FROM scheduled_events(s)", notFoundOf("STREAM", "public.s")},
			{"", "SEEK CONSUMER s TO LATEST", notFoundOf("CONSUMER", "public.s")},
			{"", "TRUNCATE STREAM s", notFoundOf("STREAM", "public.s")},
			{"", "TRUNCATE QUEUE s", notFoundOf("QUEUE", "public.s")},
			{"x", "TRIGGER SCHEDULE s", invalidRequest},
			{"x", "ACK ON s '" + receipt + "'", invalidRequest},
			{"x", "REDRIVE FROM dead_letters(s)", invalidRequest},
			{"x", "DELETE FROM dead_letters(s)", invalidRequest},
			{"x", "SELECT * FROM dead_letters(s)", invalidRequest},
		} {
			cl.failsAt(t, f.tenant, f.sql, f.want)
		}
		cl.execDDLFails(t, notFoundOf("STREAM", "public.s"), sqlStep("CREATE CONSUMER w ON s"))
		for _, q := range []struct{ tenant, sql string }{
			{"x", "SELECT * FROM unsettled_events(s)"},
			{"", "CROSS TENANT SELECT * FROM unsettled_events(s)"},
			{"", "CROSS TENANT SELECT * FROM dead_letters(s)"},
		} {
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: q.sql, Tenant: tenantKey(q.tenant)})
			failsWithMeta(t, "Query of "+q.sql, got, invalidRequest)
		}
		for _, sql := range []string{"SELECT * FROM unsettled_events(s)", "SELECT * FROM dead_letters(s)"} {
			rows := cl.queryNotRecorded(t, "", "EXPLAIN "+sql)
			if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "SCHEDULE" || rows[0].GetValues()[2].GetStringValue() != "s" {
				t.Errorf("EXPLAIN %s = %v, want one read of the SCHEDULE s", sql, rows)
			}
		}

		for _, x := range []struct {
			req  *osmiav1.ExtendRequest
			want failure
		}{
			{&osmiav1.ExtendRequest{Receipt: receipt, Tenant: tenantKey("x"), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "s"}}, invalidRequest},
			{&osmiav1.ExtendRequest{Receipt: receipt, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}}, notFoundOf("STREAM", "public.s")},
		} {
			_, err := cl.db.Extend(t.Context(), x.req)
			failsWithMeta(t, "Extend "+x.req.String(), outcomeOf(t, "Extend", nil, err), x.want)
		}
		withTenant := cl.openConsume(t)
		withTenant.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "s", Tenant: tenantKey("x")}}})
		failsWithMeta(t, "Consume of s with a tenant", outcomeOf(t, "Consume", nil, withTenant.end(t)), invalidRequest)
		cl.settleOK(t, ackAction(receipt))
	}))
}

// DROP SCHEDULE deletes the ticks and the DLQ of the Schedule, and ends the
// streams of Consume of its workers with OBJECT_NOT_FOUND. A Schedule
// created again with the same name has no tick. osmia dlq takes the DLQ of
// a Schedule as it takes the DLQ of a Queue.
func TestScheduleTicksEndWithDropSchedule(t *testing.T) {
	parallel(t)
	runScenario(t, scheduleTicksScenario(func(t *testing.T, c combination) {
		s, cl, g, _ := dlqOpsServer(t, c)
		cl.execDDL(t, sqlStep("CREATE SCHEMA ops"), sqlStep("CREATE SCHEDULE ops.s WITH (cron = '0 9 * * *', max_inflight = 3)"))
		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE ops.s"), sqlStep("TRIGGER SCHEDULE ops.s"), sqlStep("TRIGGER SCHEDULE ops.s"))
		cs := g.consume(t, "ops.s")
		cs.credit(t, 3)
		ms := cs.take(t, 3)
		g.settleOK(t, termAction(ms[0].GetReceipt(), ""), termAction(ms[1].GetReceipt(), ""))

		dlqCLI(t, s, "redrive", "ops.s", "--yes", "--limit", "1").wantExit(t, 0)
		g.checkQueryIn(t, "", "SELECT count(*) AS n FROM dead_letters(ops.s)", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, true)
		dlqCLI(t, s, "delete", "ops.s", "--yes").wantExit(t, 0)
		g.checkQueryIn(t, "", "SELECT count(*) AS n FROM dead_letters(ops.s)", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
		g.emitIn(t, "", sqlStep("TERM ON ops.s $p1", stringValue(ms[2].GetReceipt())))

		cl.execDDL(t, sqlStep("DROP SCHEMA ops CASCADE"))
		wantError(t, "Consume of ops.s after DROP SCHEMA CASCADE", outcomeOf(t, "Consume", nil, cs.end(t)),
			connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "SCHEDULE", "objectName": "ops.s"})
		cl.execDDL(t, sqlStep("CREATE SCHEMA ops"), sqlStep("CREATE SCHEDULE ops.s WITH (cron = '0 9 * * *')"))
		g.checkQueryIn(t, "", "SELECT count(*) AS n FROM unsettled_events(ops.s)", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
		g.checkQueryIn(t, "", "SELECT count(*) AS n FROM dead_letters(ops.s)", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)

		cl.emitIn(t, "", sqlStep("TRIGGER SCHEDULE ops.s"))
		again := g.consume(t, "ops.s")
		again.credit(t, 1)
		m := again.next(t)
		if m.GetSeq() != 1 {
			t.Errorf("the first tick of the Schedule created again has the seq %d, want 1", m.GetSeq())
		}
		cl.execDDL(t, sqlStep("DROP SCHEDULE ops.s"))
		wantError(t, "Consume of ops.s after DROP SCHEDULE", outcomeOf(t, "Consume", nil, again.end(t)),
			connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "SCHEDULE", "objectName": "ops.s"})
	}))
}
