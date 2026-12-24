package conformance

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func causedByArray(ids ...string) *osmiav1.Value {
	vs := make([]*osmiav1.Value, len(ids))
	for i, id := range ids {
		vs[i] = uuidValue(id)
	}
	return arrayValue(vs...)
}

func checkCausedBySlice(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s caused_by = %v, want %v", what, got, want)
	}
}

func causedByStrings(v *osmiav1.Value) []string {
	elems := v.GetArrayValue().GetValues()
	out := make([]string, len(elems))
	for i, el := range elems {
		out[i] = el.GetUuidValue()
	}
	return out
}

// TestCausedBySettlementActionsOrderAndExclusions verifies:
//   - ACK, NAK, DEFER, and TERM contribute their _event_id in first-settlement order.
//   - Duplicate settlements of the same _event_id across consumers are deduplicated.
//   - CANCEL, REDRIVE, and SEEK CONSUMER are excluded from _caused_by.
//   - EMIT before ACK and ACK before EMIT yield identical _caused_by.
//   - DeliveredMessage.caused_by matches stored _caused_by and RETURNING _caused_by.
//   - dry_run and interactive Transaction reject RETURNING _caused_by with INVALID_REQUEST,
//     while interactive Transaction without RETURNING _caused_by still records _caused_by.
func TestCausedBySettlementActionsOrderAndExclusions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE STREAM dst (tag STRING)"),
				sqlStep("CREATE CONSUMER w1 ON src"),
				sqlStep("CREATE CONSUMER w2 ON src"),
				sqlStep("CREATE CONSUMER dw ON dst"),
			)

			// Emit 4 events for causal settlements (ACK, NAK, DEFER, TERM),
			// 1 event to TERM into DLQ before REDRIVE, and 1 scheduled event to CANCEL.
			cl.batch(t,
				sqlStep("EMIT INTO src (n) VALUES (1), (2), (3), (4), (5)"),
			)
			schedRes := cl.batch(t,
				sqlStep("EMIT INTO src (n) VALUES (6) VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
			)
			schedReceipt := receiptOf(t, schedRes[0]).GetStringValue()

			cs1 := cl.consume(t, "w1")
			cs2 := cl.consume(t, "w2")
			cs1.credit(t, 5)
			cs2.credit(t, 5)
			msgs1 := cs1.take(t, 5)
			msgs2 := cs2.take(t, 5)

			byNum := func(msgs []*osmiav1.DeliveredMessage) map[int64]*osmiav1.DeliveredMessage {
				m := make(map[int64]*osmiav1.DeliveredMessage, len(msgs))
				for _, msg := range msgs {
					m[deliveredValue(msg, "n").GetInt64Value()] = msg
				}
				return m
			}
			m1, m2 := byNum(msgs1), byNum(msgs2)

			// Move event 5 to DLQ first so the causal batch can run REDRIVE (excluded).
			cl.settleOK(t, termAction(m1[5].GetReceipt(), "prep-dlq"))

			// Batch A: EMIT before settlements (ACK 2, NAK 1, dup ACK 2 on w2, DEFER 4, TERM 3, plus CANCEL, REDRIVE, SEEK excluded).
			wantA := []string{m1[2].GetEventId(), m1[1].GetEventId(), m1[4].GetEventId(), m1[3].GetEventId()}
			resA := cl.batch(t,
				sqlStep("EMIT INTO dst (tag) VALUES ('emit-first') RETURNING tag, _caused_by, has(_caused_by, $p1) AS has_first", uuidValue(wantA[0])),
				sqlStep("CANCEL ON src RECEIPT $p1", stringValue(schedReceipt)),
				sqlStep("REDRIVE FROM dead_letters(w1)"),
				sqlStep("ACK ON w1 $p1", stringValue(m1[2].GetReceipt())),
				sqlStep("NAK ON w1 $p1 DELAY INTERVAL '1 second'", stringValue(m1[1].GetReceipt())),
				sqlStep("ACK ON w2 $p1", stringValue(m2[2].GetReceipt())),
				sqlStep("DEFER ON w1 $p1 DELAY INTERVAL '1 second'", stringValue(m1[4].GetReceipt())),
				sqlStep("TERM ON w1 $p1 REASON 'done'", stringValue(m1[3].GetReceipt())),
				sqlStep("SEEK CONSUMER w2 TO LATEST"),
			)
			checkResult(t, "EMIT before settlements RETURNING _caused_by", resA[0], []*osmiav1.Column{
				{Name: "tag", Type: "STRING"},
				{Name: "_caused_by", Type: "Array(UUID)"},
				{Name: "has_first", Type: "Nullable(BOOL)"},
			}, []*osmiav1.Row{
				values(stringValue("emit-first"), causedByArray(wantA...), boolValue(true)),
			}, true)

			// Batch B: settlements before EMIT using w2 deliveries after SEEK TO LATEST (emit two new events).
			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (10), (11)"))
			cs2.credit(t, 2)
			fresh := byNum(cs2.take(t, 2))
			wantB := []string{fresh[11].GetEventId(), fresh[10].GetEventId()}
			resB := cl.batch(t,
				sqlStep("ACK ON w2 $p1", stringValue(fresh[11].GetReceipt())),
				sqlStep("TERM ON w2 $p1 REASON 'term-b'", stringValue(fresh[10].GetReceipt())),
				sqlStep("EMIT INTO dst (tag) VALUES ('settle-first') RETURNING tag, _caused_by"),
			)
			checkResult(t, "settlements before EMIT RETURNING _caused_by", resB[2], []*osmiav1.Column{
				{Name: "tag", Type: "STRING"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(stringValue("settle-first"), causedByArray(wantB...)),
			}, true)

			// Batch C: dry_run and interactive Transaction reject RETURNING _caused_by,
			// while interactive Transaction without RETURNING _caused_by still attaches _caused_by.
			dryReq := inTenant("", sqlStep("EMIT INTO dst (tag) VALUES ('dry') RETURNING _caused_by"))
			dryReq.DryRun = true
			checkFailure(t, "dry_run RETURNING _caused_by", cl.executeTx(t, dryReq), stepFailure(invalidRequest, 1))

			itx := cl.begin(t, &osmiav1.BeginTx{})
			gotItx, _ := itx.execute(t, sqlStep("EMIT INTO dst (tag) VALUES ('itx-ret') RETURNING _caused_by"))
			failsWithMeta(t, "interactive Transaction RETURNING _caused_by", gotItx, invalidRequest)

			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (12)"))
			cs2.credit(t, 1)
			m12 := cs2.next(t)
			wantC := []string{m12.GetEventId()}
			itx2 := cl.begin(t, &osmiav1.BeginTx{})
			itx2.run(t, sqlStep("EMIT INTO dst (tag) VALUES ('itx-ok')"))
			itx2.run(t, sqlStep("ACK ON w2 $p1", stringValue(m12.GetReceipt())))
			if got := itx2.commit(t); got.code != 0 {
				t.Fatalf("interactive Transaction commit = %v, want ok", got)
			}

			// Verify SELECT _caused_by FROM dst and DeliveredMessage.caused_by match.
			cl.checkQueryIn(t, "", "SELECT tag, _caused_by FROM dst ORDER BY _seq", []*osmiav1.Column{
				{Name: "tag", Type: "STRING"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(stringValue("emit-first"), causedByArray(wantA...)),
				values(stringValue("settle-first"), causedByArray(wantB...)),
				values(stringValue("itx-ok"), causedByArray(wantC...)),
			}, true)

			dcs := cl.consume(t, "dw")
			dcs.credit(t, 3)
			delivered := dcs.take(t, 3)
			wantAll := [][]string{wantA, wantB, wantC}
			for i, msg := range delivered {
				checkCausedBySlice(t, fmt.Sprintf("DeliveredMessage[%d] (%s)", i, deliveredValue(msg, "tag").GetStringValue()), msg.GetCausedBy(), wantAll[i])
			}
			dcs.quiet(t)
			dcs.close(t)
			cs1.close(t)
			cs2.close(t)
		},
	})
}

// TestCausedByOnRowErrorSkip verifies that skipped rows in EMIT INTO,
// EMIT ASYNC INTO, and INSERT INTO dead_letters() with ON ROW ERROR SKIP leave
// zero event or _caused_by residue, while accepted rows carry the settled IDs.
func TestCausedByOnRowErrorSkip(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE STREAM dst (k INT64, e INT64)"),
				sqlStep("CREATE STREAM adst (k INT64, e INT64)"),
				sqlStep("CREATE CONSUMER w ON src"),
				sqlStep("CREATE CONSUMER dw ON dst"),
			)
			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (1), (2)"))
			cs := cl.consume(t, "w")
			cs.credit(t, 2)
			msgs := cs.take(t, 2)
			want := []string{msgs[0].GetEventId(), msgs[1].GetEventId()}

			res := cl.batch(t,
				sqlStep("ACK ON w $p1", stringValue(msgs[0].GetReceipt())),
				sqlStep("EMIT INTO dst (k, e) VALUES (1, 10 / 1), (2, 10 / 0), (3, 10 / 2) ON ROW ERROR SKIP RETURNING k, _caused_by"),
				sqlStep("EMIT ASYNC INTO adst (k, e) VALUES (1, 10 / 1), (2, 10 / 0), (3, 10 / 5) ON ROW ERROR SKIP RETURNING k, _caused_by"),
				sqlStep("INSERT INTO dead_letters(dw) (k, e) VALUES (1, 10 / 1), (2, 10 / 0), (3, 10 / 5) ON ROW ERROR SKIP RETURNING k, _caused_by"),
				sqlStep("ACK ON w $p1", stringValue(msgs[1].GetReceipt())),
			)
			cols := []*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "_caused_by", Type: "Array(UUID)"}}
			rows := []*osmiav1.Row{
				values(int64Value(1), causedByArray(want...)),
				values(int64Value(3), causedByArray(want...)),
			}
			checkResult(t, "EMIT ON ROW ERROR SKIP RETURNING _caused_by", res[1], cols, rows, true)
			checkResult(t, "EMIT ASYNC ON ROW ERROR SKIP RETURNING _caused_by", res[2], cols, rows, true)
			checkResult(t, "INSERT INTO dead_letters() ON ROW ERROR SKIP RETURNING _caused_by", res[3], cols, rows, true)
			if !slices.Equal(res[1].GetReturnedRowIndices(), []uint32{0, 2}) {
				t.Errorf("returned_row_indices = %v, want [0 2]", res[1].GetReturnedRowIndices())
			}
			cl.checkQueryIn(t, "", "SELECT k, _caused_by FROM dst ORDER BY _seq", cols, rows, true)
			cl.checkQueryIn(t, "", "SELECT k, _caused_by FROM dead_letters(dw) ORDER BY _seq", cols, rows, true)
			cs.close(t)
		},
	})
}

// TestCausedByEmitAsyncMultiHop verifies that _caused_by propagates verbatim
// across EMIT ASYNC INTO outbox hops (A -> B -> C) across tenant boundaries
// without folding earlier ancestors (direct cause only).
func TestCausedByEmitAsyncMultiHop(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE STREAM sa (ws tk_string, n INT64) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM sb (ws tk_string, n INT64) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM sc (n INT64)"),
				sqlStep("CREATE CONSUMER ca ON sa"),
				sqlStep("CREATE CONSUMER cb ON sb"),
				sqlStep("CREATE CONSUMER cc ON sc"),
			)

			resA := cl.batchIn(t, "acme", sqlStep("EMIT INTO sa (n) VALUES (1) RETURNING _event_id, _caused_by"))
			idA := resA[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			if got := causedByStrings(resA[0].GetRows().GetRows()[0].GetValues()[1]); len(got) != 0 {
				t.Fatalf("root event A caused_by = %v, want empty", got)
			}

			csA := cl.consumeFor(t, "ca", "acme")
			csA.credit(t, 1)
			msgA := csA.next(t)
			resB := cl.batchIn(t, "acme",
				sqlStep("EMIT ASYNC INTO sb (ws, n) VALUES ('beta', 2) RETURNING _event_id, _caused_by"),
				sqlStep("ACK ON ca $p1", stringValue(msgA.GetReceipt())),
			)
			idB := resB[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			checkCausedBySlice(t, "hop A->B RETURNING", causedByStrings(resB[0].GetRows().GetRows()[0].GetValues()[1]), []string{idA})

			csB := cl.consumeFor(t, "cb", "beta")
			csB.credit(t, 1)
			msgB := csB.next(t)
			if msgB.GetEventId() != idB {
				t.Fatalf("delivered B event_id = %s, want %s", msgB.GetEventId(), idB)
			}
			checkCausedBySlice(t, "hop A->B DeliveredMessage", msgB.GetCausedBy(), []string{idA})
			cl.checkQueryIn(t, "beta", fmt.Sprintf("SELECT n, _caused_by FROM sb WHERE has(_caused_by, CAST('%s' AS UUID))", idA), []*osmiav1.Column{
				{Name: "n", Type: "INT64"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(int64Value(2), causedByArray(idA)),
			}, true)

			resC := cl.batchIn(t, "beta",
				sqlStep("ACK ON cb $p1", stringValue(msgB.GetReceipt())),
				sqlStep("EMIT ASYNC INTO sc (n) VALUES (3) RETURNING _event_id, _caused_by"),
			)
			idC := resC[1].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			checkCausedBySlice(t, "hop B->C RETURNING", causedByStrings(resC[1].GetRows().GetRows()[0].GetValues()[1]), []string{idB})

			csC := cl.consume(t, "cc")
			csC.credit(t, 1)
			msgC := csC.next(t)
			if msgC.GetEventId() != idC {
				t.Fatalf("delivered C event_id = %s, want %s", msgC.GetEventId(), idC)
			}
			// Direct cause only: [idB], NOT [idA, idB].
			checkCausedBySlice(t, "hop B->C DeliveredMessage", msgC.GetCausedBy(), []string{idB})
			cl.checkQueryIn(t, "", fmt.Sprintf("SELECT n, _caused_by FROM sc WHERE has(_caused_by, CAST('%s' AS UUID))", idB), []*osmiav1.Column{
				{Name: "n", Type: "INT64"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(int64Value(3), causedByArray(idB)),
			}, true)
			csA.close(t)
			csB.close(t)
			csC.close(t)
		},
	})
}

// TestCausedByTriggerScheduleAndAutoTick verifies that TRIGGER SCHEDULE carries
// the transaction's settled _event_ids in _caused_by and DeliveredMessage.caused_by,
// while automatic cron ticks have empty _caused_by.
func TestCausedByTriggerScheduleAndAutoTick(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: InMemoryOnly("FreezeClock and AdvanceClock are served only with --in-memory"),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			frozen := freezeClock(t, cl)
			delta, err := frozenScheduleStartDelta(frozen)
			if err != nil {
				t.Fatal(err)
			}
			start := advance(t, cl, delta)
			cl.execDDL(t,
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE CONSUMER w ON src"),
				sqlStep("CREATE SCHEDULE sc WITH (cron = '* * * * *', max_inflight = 2)"),
			)
			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (1)"))
			cs := cl.consume(t, "w")
			cs.credit(t, 1)
			msg := cs.next(t)
			want := []string{msg.GetEventId()}

			res := cl.batch(t,
				sqlStep("TRIGGER SCHEDULE sc RETURNING _event_id, _trigger, _caused_by"),
				sqlStep("ACK ON w $p1", stringValue(msg.GetReceipt())),
			)
			manualID := res[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			checkResult(t, "TRIGGER SCHEDULE RETURNING _caused_by", res[0], []*osmiav1.Column{
				{Name: "_event_id", Type: "UUID"},
				{Name: "_trigger", Type: "STRING"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(uuidValue(manualID), stringValue("manual"), causedByArray(want...)),
			}, true)

			// Advance past the next minute boundary to trigger an automatic cron tick.
			due := start.Add(30 * time.Second)
			advance(t, cl, due.Sub(start))
			cl.waitSchedule(t, "sc", []string{"pending_count"}, func(v []*osmiav1.Value) bool {
				return v[0].GetUint64Value() >= 2
			})

			scs := cl.consume(t, "sc")
			scs.credit(t, 2)
			ticks := scs.take(t, 2)
			sawManual, sawCron := false, false
			for _, tk := range ticks {
				switch tk.GetTrigger() {
				case "manual":
					sawManual = true
					checkCausedBySlice(t, "manual tick DeliveredMessage", tk.GetCausedBy(), want)
				case "cron":
					sawCron = true
					checkCausedBySlice(t, "cron tick DeliveredMessage", tk.GetCausedBy(), nil)
				default:
					t.Fatalf("unexpected trigger %q", tk.GetTrigger())
				}
			}
			if !sawManual || !sawCron {
				t.Fatalf("sawManual=%v sawCron=%v, want both", sawManual, sawCron)
			}
			scs.quiet(t)
			scs.close(t)
			cs.close(t)
		},
	})
}

// TestCausedByDeadLetterInsert verifies that INSERT INTO dead_letters()
// implicitly records transaction _caused_by (visible in RETURNING, dead_letters(),
// and DeliveredMessage.caused_by after REDRIVE) and rejects explicit _caused_by
// with INVALID_REQUEST.
func TestCausedByDeadLetterInsert(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE STREAM dst (n INT64)"),
				sqlStep("CREATE CONSUMER w ON src"),
				sqlStep("CREATE CONSUMER dw ON dst"),
			)
			cl.failsWithin(t, "", sqlStep("INSERT INTO dead_letters(dw) (n, _caused_by) VALUES (1, ARRAY[])"), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{})

			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (1)"))
			cs := cl.consume(t, "w")
			cs.credit(t, 1)
			msg := cs.next(t)
			want := []string{msg.GetEventId()}

			res := cl.batch(t,
				sqlStep("INSERT INTO dead_letters(dw) (n) VALUES (42) RETURNING n, _caused_by"),
				sqlStep("ACK ON w $p1", stringValue(msg.GetReceipt())),
			)
			checkResult(t, "INSERT INTO dead_letters() RETURNING _caused_by", res[0], []*osmiav1.Column{
				{Name: "n", Type: "INT64"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(int64Value(42), causedByArray(want...)),
			}, true)
			cl.checkQueryIn(t, "", "SELECT n, _caused_by FROM dead_letters(dw)", []*osmiav1.Column{
				{Name: "n", Type: "INT64"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(int64Value(42), causedByArray(want...)),
			}, true)

			cl.batch(t, sqlStep("REDRIVE FROM dead_letters(dw)"))
			dcs := cl.consume(t, "dw")
			dcs.credit(t, 1)
			redriven := dcs.next(t)
			checkCausedBySlice(t, "redriven DLQ event DeliveredMessage", redriven.GetCausedBy(), want)
			dcs.close(t)
			cs.close(t)
		},
	})
}

// TestCausedByMaxSizeAndEventSizeExclusion verifies that _caused_by bytes are
// excluded from both max_size and the 1 MiB event-size limit.
func TestCausedByMaxSizeAndEventSizeExclusion(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: InMemoryOnly("deterministic single-config limit boundary check"),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE CONSUMER w ON src"),
				sqlStep("CREATE STREAM probe (p BYTES)"),
				sqlStep("CREATE STREAM exact_max (p BYTES)"),
			)
			// Emit 10 source events whose combined caused_by is 180 wire bytes.
			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)"))
			cs := cl.consume(t, "w")
			cs.credit(t, 10)
			msgs := cs.take(t, 10)

			// Find the exact maximum BYTES payload accepted under the 1 MiB event-size limit.
			const oneMiB = 1 << 20
			lo, hi := oneMiB-256, oneMiB
			for lo < hi {
				mid := lo + (hi-lo+1)/2
				req := inTenant("", sqlStep("EMIT INTO probe (p) VALUES ($p1)", bytesValue(make([]byte, mid)...)))
				req.DryRun = true
				if got := cl.executeTx(t, req); got.code == 0 {
					lo = mid
				} else {
					hi = mid - 1
				}
			}
			maxPayload := make([]byte, lo)
			cl.batch(t, sqlStep("EMIT INTO probe (p) VALUES ($p1)", bytesValue(maxPayload...)))
			rows := cl.queryNotRecorded(t, "", "SELECT size_bytes FROM system.stream_stats WHERE stream_name = 'probe'")
			exactBytes := rows[0].GetValues()[0].GetUint64Value()
			if exactBytes != oneMiB {
				t.Fatalf("probe size_bytes = %d, want %d", exactBytes, oneMiB)
			}
			cl.execDDL(t, sqlStep("ALTER STREAM exact_max SET (max_size = '1 MiB')"))

			steps := make([]*osmiav1.SqlStep, 0, len(msgs)+1)
			want := make([]string, len(msgs))
			for i, m := range msgs {
				steps = append(steps, sqlStep("ACK ON w $p1", stringValue(m.GetReceipt())))
				want[i] = m.GetEventId()
			}
			steps = append(steps, sqlStep("EMIT INTO exact_max (p) VALUES ($p1) RETURNING _caused_by", bytesValue(maxPayload...)))
			res := cl.batch(t, steps...)
			checkCausedBySlice(t, "1 MiB / exact max_size emit RETURNING", causedByStrings(res[len(res)-1].GetRows().GetRows()[0].GetValues()[0]), want)
			cs.close(t)
		},
	})
}

// TestCausedByWritesMaxLimit verifies end-to-end that distinctSettled ×
// causedEmits × 18 bytes is charged against WritesMax (TX_TOO_LARGE,
// limit="writes") and that duplicate settlements of the same _event_id do not
// double-charge caused_by bytes.
func TestCausedByWritesMaxLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: InMemoryOnly("single-config exact 64 MiB writes boundary check"),
		send:   BatchOnly("ExecuteTx writes limit check"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createWide()),
				sqlStep("CREATE STREAM src (n INT64)"),
				sqlStep("CREATE STREAM dst (n INT64)"),
				sqlStep("CREATE CONSUMER w1 ON src WITH (ack_wait = '1 hour')"),
				sqlStep("CREATE CONSUMER w2 ON src WITH (ack_wait = '1 hour')"),
			)
			sz := measureStringKeyTable(t, s, cl, "wide")
			cl.batch(t, sqlStep("EMIT INTO src (n) VALUES (1), (2)"))
			cs1 := cl.consume(t, "w1")
			cs2 := cl.consume(t, "w2")
			cs1.credit(t, 2)
			cs2.credit(t, 2)
			m1 := cs1.take(t, 2)
			m2 := cs2.take(t, 2)
			r1w1, r2w1 := m1[0].GetReceipt(), m1[1].GetReceipt()
			r1w2 := m2[0].GetReceipt()
			if m1[0].GetEventId() != m2[0].GetEventId() {
				r1w2 = m2[1].GetReceipt()
			}

			// fits reports whether a dry run with the given padding byte budget
			// stays within WritesMax. A dry run over the budget must fail with
			// TX_TOO_LARGE(limit="writes"); any other failure stops the test.
			fits := func(budget, emits int, settle1, settle2 string) bool {
				ids := idsOfSize(t, "p", budget, func(id string) int {
					_, all := sz.rowBytes(id)
					return all
				})
				steps := []*osmiav1.SqlStep{
					sqlStep(insertWide(ids)),
					sqlStep("ACK ON w1 $p1", stringValue(settle1)),
				}
				if settle2 == r1w2 {
					steps = append(steps, sqlStep("ACK ON w2 $p1", stringValue(settle2)))
				} else {
					steps = append(steps, sqlStep("ACK ON w1 $p1", stringValue(settle2)))
				}
				for range emits {
					steps = append(steps, sqlStep("EMIT INTO dst (n) VALUES (1)"))
				}
				req := inTenant("", steps...)
				req.DryRun = true
				got := cl.executeTx(t, req)
				if got.code == 0 {
					return true
				}
				if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || got.metadata["limit"] != "writes" {
					t.Fatalf("dry run at budget %d = %+v, want commit or TX_TOO_LARGE limit=writes", budget, got)
				}
				return false
			}
			// largest binary searches [lo, hi] for the largest budget that fits
			// when both settlements are of one event.
			largest := func(lo, hi, emits int) int {
				for lo < hi {
					mid := lo + (hi-lo+1)/2
					if fits(mid, emits, r1w1, r1w2) {
						lo = mid
					} else {
						hi = mid - 1
					}
				}
				return lo
			}
			// checkDistinct fails unless want is the largest budget that fits
			// when the settlements are of two events.
			checkDistinct := func(want, emits int) {
				if !fits(want, emits, r1w1, r2w1) {
					t.Fatalf("%d emits: distinct settlements do not fit budget %d", emits, want)
				}
				if fits(want+1, emits, r1w1, r2w1) {
					t.Fatalf("%d emits: distinct settlements fit budget %d, want at most %d", emits, want+1, want)
				}
			}

			// One emit: 2 distinct event IDs cost 18 bytes more than 1 distinct event ID (settled twice).
			dup1 := largest(maxTxWriteBytes-65536, maxTxWriteBytes, 1)
			checkDistinct(dup1-18, 1)
			// Two emits: the gap doubles to 36 bytes (2 * 18).
			dup2 := largest(dup1-512, dup1, 2)
			dist2 := dup2 - 36
			checkDistinct(dist2, 2)

			// Confirm +1 byte past dist2 fails on a real non-dry-run ExecuteTx with TX_TOO_LARGE(limit="writes").
			ids := idsOfSize(t, "f", dist2+1, func(id string) int {
				_, all := sz.rowBytes(id)
				return all
			})
			got := cl.executeTx(t, sqlBatch(
				insertWide(ids),
				fmt.Sprintf("ACK ON w1 '%s'", r1w1),
				fmt.Sprintf("ACK ON w1 '%s'", r2w1),
				"EMIT INTO dst (n) VALUES (1)",
				"EMIT INTO dst (n) VALUES (1)",
			))
			if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || !maps.Equal(got.metadata, map[string]string{"stepIndex": "4", "limit": "writes"}) {
				t.Fatalf("batch 1 byte over quadratic WritesMax = %+v, want RESOURCE_EXHAUSTED TX_TOO_LARGE limit=writes at step 4", got)
			}

			// Confirm exact fit dist2 commits cleanly.
			idsFit := idsOfSize(t, "ok", dist2, func(id string) int {
				_, all := sz.rowBytes(id)
				return all
			})
			if got := cl.executeTx(t, sqlBatch(
				insertWide(idsFit),
				fmt.Sprintf("ACK ON w1 '%s'", r1w1),
				fmt.Sprintf("ACK ON w1 '%s'", r2w1),
				"EMIT INTO dst (n) VALUES (1)",
				"EMIT INTO dst (n) VALUES (1)",
			)); got.code != 0 {
				t.Fatalf("exact fit batch at dist2 = %+v, want commit", got)
			}
			cs1.close(t)
			cs2.close(t)
		},
	})
}

// TestCausedByQueueSettleAndEmit verifies that Queue settlements (ACK and TERM)
// populate _caused_by and DeliveredMessage.caused_by on both Queue and Stream
// targets, and that RETURNING length(_caused_by) and _caused_by[1] match.
func TestCausedByQueueSettleAndEmit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses HTTP/2 bidirectional streaming"),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _caused_by requires ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE QUEUE qsrc (n INT64)"),
				sqlStep("CREATE QUEUE qdst (tag STRING)"),
				sqlStep("CREATE STREAM sdst (tag STRING)"),
				sqlStep("CREATE CONSUMER sdw ON sdst"),
			)

			cl.batch(t, sqlStep("EMIT INTO qsrc (n) VALUES (1), (2)"))
			qcs := cl.consume(t, "qsrc")
			qcs.credit(t, 2)
			msgs := qcs.take(t, 2)
			byNum := make(map[int64]*osmiav1.DeliveredMessage, len(msgs))
			for _, msg := range msgs {
				byNum[deliveredValue(msg, "n").GetInt64Value()] = msg
			}
			want := []string{byNum[2].GetEventId(), byNum[1].GetEventId()}

			res := cl.batch(t,
				sqlStep("ACK ON qsrc $p1", stringValue(byNum[2].GetReceipt())),
				sqlStep("TERM ON qsrc $p1 REASON 'queue-done'", stringValue(byNum[1].GetReceipt())),
				sqlStep("EMIT INTO qdst (tag) VALUES ('q-to-q') RETURNING tag, length(_caused_by) AS n_causes, _caused_by[1] AS first_cause, _caused_by"),
				sqlStep("EMIT INTO sdst (tag) VALUES ('q-to-s') RETURNING tag, length(_caused_by) AS n_causes, _caused_by[1] AS first_cause, _caused_by"),
			)
			cols := []*osmiav1.Column{
				{Name: "tag", Type: "STRING"},
				{Name: "n_causes", Type: "INT64"},
				{Name: "first_cause", Type: "UUID"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}
			checkResult(t, "queue settle -> queue emit RETURNING", res[2], cols, []*osmiav1.Row{
				values(stringValue("q-to-q"), int64Value(2), uuidValue(want[0]), causedByArray(want...)),
			}, true)
			checkResult(t, "queue settle -> stream emit RETURNING", res[3], cols, []*osmiav1.Row{
				values(stringValue("q-to-s"), int64Value(2), uuidValue(want[0]), causedByArray(want...)),
			}, true)

			cl.checkQueryIn(t, "", "SELECT tag, _caused_by FROM sdst", []*osmiav1.Column{
				{Name: "tag", Type: "STRING"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(stringValue("q-to-s"), causedByArray(want...)),
			}, true)

			qdstCS := cl.consume(t, "qdst")
			qdstCS.credit(t, 1)
			qMsg := qdstCS.next(t)
			checkCausedBySlice(t, "qdst DeliveredMessage", qMsg.GetCausedBy(), want)

			sdstCS := cl.consume(t, "sdw")
			sdstCS.credit(t, 1)
			sMsg := sdstCS.next(t)
			checkCausedBySlice(t, "sdst DeliveredMessage", sMsg.GetCausedBy(), want)

			qdstCS.quiet(t)
			sdstCS.quiet(t)
			qdstCS.close(t)
			sdstCS.close(t)
			qcs.close(t)
		},
	})
}
