package conformance

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check ON ROW ERROR SKIP of EMIT and of INSERT INTO
// dead_letters(), and the positions of the input rows that RETURNING of
// those statements returns in returned_row_indices.

// skippedRows returns the RowErrors of the result r, each as its position
// and its reason.
func skippedRows(r *osmiav1.StepResult) []string {
	var out []string
	for _, re := range r.GetRowErrors() {
		out = append(out, strconv.FormatUint(uint64(re.GetRowIndex()), 10)+" "+re.GetReason())
	}
	return out
}

// firstInt64s returns the first value of each row of the result r, an
// INT64.
func firstInt64s(r *osmiav1.StepResult) []int64 {
	var out []int64
	for _, row := range r.GetRows().GetRows() {
		out = append(out, row.GetValues()[0].GetInt64Value())
	}
	return out
}

// checkSkipped fails the test when the result r of a statement with
// RETURNING k does not have the count of the values ks, the rows of ks at
// the positions indices, and the RowErrors rowErrors.
func checkSkipped(t *testing.T, what string, r *osmiav1.StepResult, ks []int64, indices []uint32, rowErrors []string) {
	t.Helper()
	if r.GetChangedCount() != uint64(len(ks)) || !slices.Equal(firstInt64s(r), ks) || !slices.Equal(r.GetReturnedRowIndices(), indices) || !slices.Equal(skippedRows(r), rowErrors) {
		t.Errorf("%s gave changed_count %d, the rows %v at %v, and the RowErrors %v; want %v at %v and %v", what, r.GetChangedCount(), firstInt64s(r), r.GetReturnedRowIndices(), skippedRows(r), ks, indices, rowErrors)
	}
}

// kColumn is the column k of the events of the tests, an INT64.
var kColumn = []*osmiav1.Column{{Name: "k", Type: "INT64"}}

// skipEvents are the columns of the events of the tests: the column of
// TENANT KEY, k, which a CHECK constraint keeps not negative, and note,
// which takes no NULL.
const skipEvents = "(ws tk_string, k INT64, note STRING, CHECK (k >= 0)) TENANT KEY (ws)"

// manyHeaders returns a Map of n headers whose values have size bytes each.
func manyHeaders(n, size int) *osmiav1.Value {
	var kv []*osmiav1.Value
	for i := range n {
		kv = append(kv, stringValue(fmt.Sprintf("h%02d", i)), stringValue(strings.Repeat("v", size)))
	}
	return mapValue(kv...)
}

// visibleEvents returns the query of the values of k of the events of the
// Stream or the Queue name that are visible, and scheduled the query of
// those of its scheduled events.
func visibleEvents(objectType, name string) (visible, scheduled string) {
	visible = "SELECT k FROM " + name + " ORDER BY k"
	if objectType == "QUEUE" {
		visible = "SELECT k FROM unsettled_events(" + name + ") ORDER BY k"
	}
	return visible, "SELECT k FROM scheduled_events(" + name + ") ORDER BY k"
}

// With ON ROW ERROR SKIP, an EMIT into a Stream or a Queue emits the events
// of the input rows that succeed, and records in row_errors the position
// and the error of each input row that fails: an error of an expression,
// of a column, of the tenant, of a CHECK constraint, of the headers, of the
// name, of the time of visibility, and a name that a scheduled event of the
// tenant or an earlier row of the statement has. The skipped rows leave no
// event, and the statement succeeds. RETURNING returns the rows of the
// events, with the positions of their input rows. The same holds for one
// tuple of VALUES, and for an unnest without VALUES, whose clauses read the
// columns of the unnest.
func TestOnRowErrorSkipOfAnEmitSkipsTheFailingEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+skipEvents), sqlStep("CREATE QUEUE q "+skipEvents),
				sqlStep("CREATE STREAM bare_ev (ws tk_string) TENANT KEY (ws)"), sqlStep("CREATE QUEUE bare_q (ws tk_string) TENANT KEY (ws)"))
			for _, target := range []struct{ objectType, name, bare string }{{"STREAM", "ev", "bare_ev"}, {"QUEUE", "q", "bare_q"}} {
				what := func(s string) string { return s + " into the " + target.objectType + " " + target.name }
				cl.emitIn(t, "acme", sqlStep("EMIT INTO "+target.name+" (k, note) VALUES (0, 'pre') VISIBLE AFTER INTERVAL '1 hour' NAMED 'pre'"))
				one := cl.emitIn(t, "acme",
					sqlStep("EMIT INTO "+target.name+" (k, note) VALUES (5, 'g') ON ROW ERROR SKIP RETURNING k"),
					sqlStep("EMIT INTO "+target.name+" (k, note) VALUES (-5, 'h') ON ROW ERROR SKIP RETURNING k"),
				)
				checkSkipped(t, what("an EMIT of one tuple of VALUES that succeeds"), one[0], []int64{5}, []uint32{0}, nil)
				checkSkipped(t, what("an EMIT of one tuple of VALUES that fails"), one[1], nil, nil, []string{"0 CHECK_VIOLATION"})
				res := cl.emitIn(t, "acme",
					sqlStep("EMIT INTO "+target.name+" (ws, k, note) VALUES ('acme', 1, 'a'), ('acme', 1 / 0, 'b'), ('acme', -1, 'c'), ('acme', 2, NULL), ('acme', 9223372036854775807 + 1, 'd'), ('beta', 3, 'e'), ('acme', 4, 'f') ON ROW ERROR SKIP RETURNING k"),
					sqlStep("EMIT INTO "+target.name+" (k, note) VALUES (u.k, 'x') HEADERS u.h VISIBLE AFTER u.d NAMED u.n FROM unnest($p1) AS u(k INT64, h Map(STRING, STRING), d INTERVAL, n Nullable(STRING)) ON ROW ERROR SKIP RETURNING k",
						arrayValue(
							structValue(int64Value(10), manyHeaders(1, 1), intervalValue(3600, 0), stringValue("a")),
							structValue(int64Value(11), manyHeaders(65, 1), intervalValue(3600, 0), nullValue()),
							structValue(int64Value(12), manyHeaders(1, 17<<10), intervalValue(3600, 0), nullValue()),
							structValue(int64Value(13), manyHeaders(0, 0), intervalValue(3600, 0), stringValue("a\x01b")),
							structValue(int64Value(14), manyHeaders(0, 0), intervalValue(366*24*3600, 0), nullValue()),
							structValue(int64Value(15), manyHeaders(0, 0), intervalValue(3600, 0), stringValue("a")),
							structValue(int64Value(16), manyHeaders(0, 0), intervalValue(3600, 0), stringValue("pre")),
							structValue(int64Value(17), manyHeaders(0, 0), intervalValue(-3600, 0), nullValue()),
							structValue(int64Value(-1), manyHeaders(0, 0), intervalValue(3600, 0), nullValue()),
						)),
					sqlStep("EMIT INTO "+target.name+" (k, note) VALUES (u.k, 'y') VISIBLE AT NOW() + u.d FROM unnest($p1) AS u(k INT64, d INTERVAL) ON ROW ERROR SKIP RETURNING k",
						arrayValue(structValue(int64Value(30), intervalValue(24*3600, 0)), structValue(int64Value(31), intervalValue(366*24*3600, 0)))),
				)
				checkSkipped(t, what("an EMIT ... VALUES"), res[0], []int64{1, 4}, []uint32{0, 6},
					[]string{"1 DIVISION_BY_ZERO", "2 CHECK_VIOLATION", "3 NOT_NULL_VIOLATION", "4 VALUE_OUT_OF_RANGE", "5 TENANT_MISMATCH"})
				checkSkipped(t, what("an EMIT ... FROM unnest"), res[1], []int64{10, 17}, []uint32{0, 7},
					[]string{"1 INVALID_VALUE", "2 INVALID_VALUE", "3 INVALID_VALUE", "4 INVALID_VALUE", "5 NAMED_EVENT_EXISTS", "6 NAMED_EVENT_EXISTS", "8 CHECK_VIOLATION"})
				checkSkipped(t, what("an EMIT ... VISIBLE AT"), res[2], []int64{30}, []uint32{0}, []string{"1 INVALID_VALUE"})
				if re := res[0].GetRowErrors(); len(re) == 5 && re[1].GetMetadata()["constraint"] == "" {
					t.Errorf("%s: the RowError of the CHECK constraint has the metadata %v, want its constraint", what("an EMIT ... VALUES"), re[1].GetMetadata())
				}
				visible, scheduled := visibleEvents(target.objectType, target.name)
				cl.checkQueryIn(t, "acme", visible, kColumn, int64Rows(1, 4, 5, 17), true)
				cl.checkQueryIn(t, "acme", scheduled, kColumn, int64Rows(0, 10, 30), true)

				bare := cl.emitIn(t, "acme", sqlStep("EMIT INTO "+target.bare+" ORDERING KEY u.o HEADERS u.h VISIBLE AFTER u.d NAMED u.n FROM unnest($p1) AS u(o STRING, h Map(STRING, STRING), d INTERVAL, n Nullable(STRING)) ON ROW ERROR SKIP RETURNING _ordering_key",
					arrayValue(
						structValue(stringValue("a"), manyHeaders(1, 1), intervalValue(3600, 0), stringValue("x")),
						structValue(stringValue("b"), manyHeaders(65, 1), intervalValue(3600, 0), nullValue()),
						structValue(stringValue("c"), manyHeaders(0, 0), intervalValue(3600, 0), stringValue("a\x01b")),
						structValue(stringValue("d"), manyHeaders(0, 0), intervalValue(366*24*3600, 0), nullValue()),
						structValue(stringValue("e"), manyHeaders(0, 0), intervalValue(3600, 0), stringValue("x")),
						structValue(stringValue("f"), manyHeaders(0, 0), intervalValue(3600, 0), nullValue()),
					)))[0]
				keyColumn := []*osmiav1.Column{{Name: "_ordering_key", Type: "Nullable(STRING)"}}
				checkResult(t, what("an EMIT without VALUES from an unnest"), bare, keyColumn, []*osmiav1.Row{values(stringValue("a")), values(stringValue("f"))}, true)
				if !slices.Equal(bare.GetReturnedRowIndices(), []uint32{0, 5}) || !slices.Equal(skippedRows(bare), []string{"1 INVALID_VALUE", "2 INVALID_VALUE", "3 INVALID_VALUE", "4 NAMED_EVENT_EXISTS"}) {
					t.Errorf("%s returned the positions %v and the RowErrors %v, want [0 5] and the rows 1 to 4", what("an EMIT without VALUES from an unnest"), bare.GetReturnedRowIndices(), skippedRows(bare))
				}
				cl.checkQueryIn(t, "acme", "SELECT _ordering_key FROM scheduled_events("+target.bare+") ORDER BY _ordering_key", keyColumn, []*osmiav1.Row{values(stringValue("a")), values(stringValue("f"))}, true)
			}
		},
	})
}

// A statement whose every input row fails succeeds with the count 0, no
// row, and one RowError for each input row. Without ON ROW ERROR SKIP, the
// first error fails the statement, with rowIndex for two or more rows. ON
// ROW ERROR SKIP on an EMIT whose input rows have no positions fails with
// INVALID_REQUEST: an EMIT with no VALUES and no FROM, one that reads a
// Stream, and one from an unnest with WHERE or ORDER BY.
func TestOnRowErrorSkipTakesAnEmitWithPositions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test checks the statements of one batch each, which does not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+skipEvents), sqlStep("CREATE STREAM g (k INT64)"))
			all := cl.emitIn(t, "acme", sqlStep("EMIT INTO ev (k, note) VALUES (-1, 'a'), (1 / 0, 'b') ON ROW ERROR SKIP RETURNING k"))[0]
			checkSkipped(t, "an EMIT whose every row fails", all, nil, nil, []string{"0 CHECK_VIOLATION", "1 DIVISION_BY_ZERO"})
			cl.failsIn(t, "acme", failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev", "constraint": "_k_check", "rowIndex": "0"}},
				sqlStep("EMIT INTO ev (k, note) VALUES (-1, 'a'), (1 / 0, 'b')"))
			cl.failsIn(t, "acme", failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev", "constraint": "_k_check"}},
				sqlStep("EMIT INTO ev (k, note) VALUES (-1, 'a')"))
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}}
			for _, sql := range []string{
				"EMIT INTO g ON ROW ERROR SKIP",
				"EMIT INTO g (k) VALUES (e.k) FROM g AS e ON ROW ERROR SKIP",
				"EMIT INTO g (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64) WHERE u.k > 0 ON ROW ERROR SKIP",
				"EMIT INTO g (k) VALUES (u.k) FROM unnest($p1) AS u(k INT64) ORDER BY u.k ON ROW ERROR SKIP",
			} {
				var params []*osmiav1.Value
				if strings.Contains(sql, "$p1") {
					params = append(params, arrayValue(int64Value(1)))
				}
				cl.failsIn(t, "", invalidRequest, sqlStep(sql, params...))
			}
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "29", "rowIndex": "1"}}, sqlStep("EMIT INTO g (k) VALUES (1), (TRUE) ON ROW ERROR SKIP"))
			cl.checkQueryIn(t, "acme", "SELECT k FROM ev", kColumn, nil, true)
			cl.checkQueryIn(t, "", "SELECT k FROM g", kColumn, nil, true)
		},
	})
}

// RETURNING of an EMIT with VALUES or from a standalone unnest returns in
// returned_row_indices the position of the input row of each of its rows,
// with ON ROW ERROR SKIP and without it: an event that ON CONFLICT IGNORE
// does not emit, and a row that ON ROW ERROR SKIP skips, return no row. A
// NULL name has no conflict. The values that the commit gives an event
// belong to the row of the event. dry_run returns the same RowErrors and
// positions, and commits nothing, and the replay of an idempotency key
// returns the same result. osmia_emitted_events_total counts the events
// that the EMITs emitted, and no skipped row. An INSERT INTO dead_letters()
// of a Consumer or of a Queue, with ON ROW ERROR SKIP and without it,
// emits no event, and does not add to it.
func TestTheRowsOfAnEmitReturnTheirInputPositions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("dry_run, the replay of an idempotency key, and RETURNING of the values that the commit gives are in ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM strict (k INT64)"), sqlStep("CREATE STREAM skip (k INT64)"), sqlStep("CREATE STREAM dry (k INT64)"),
				sqlStep("CREATE CONSUMER strict_w ON strict"), sqlStep("CREATE CONSUMER skip_w ON skip"), sqlStep("CREATE QUEUE dq (k INT64)"))
			for _, name := range []string{"strict", "skip"} {
				cl.emitIn(t, "", sqlStep("EMIT INTO "+name+" (k) VALUES (0) VISIBLE AFTER INTERVAL '1 hour' NAMED 'taken'"))
			}
			row := func(k int64, name *osmiav1.Value) *osmiav1.Value { return structValue(int64Value(k), name) }
			const emit = "EMIT INTO %s (k) VALUES (u.k) VISIBLE AFTER INTERVAL '1 hour' NAMED u.n ON CONFLICT IGNORE FROM unnest($p1) AS u(k INT64, n Nullable(STRING))%s RETURNING k, _seq, _event_id IS NOT NULL AS id, _receipt IS NOT NULL AS receipt, _visible_at - _emitted_at AS later"
			strict := cl.emitIn(t, "", sqlStep(fmt.Sprintf(emit, "strict", ""), arrayValue(
				row(1, stringValue("a")), row(2, stringValue("taken")), row(3, nullValue()), row(5, stringValue("a")), row(6, stringValue("b")))))[0]
			req := inTenant("", sqlStep(fmt.Sprintf(emit, "skip", " ON ROW ERROR SKIP"), arrayValue(
				row(1, stringValue("a")), row(2, stringValue("taken")), row(3, nullValue()), row(4, stringValue("")), row(5, stringValue("a")), row(6, stringValue("b")))))
			req.IdempotencyKey = "skip-1"
			skip := cl.emitTx(t, req)
			columns := []*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "_seq", Type: "UINT64"}, {Name: "id", Type: "BOOL"}, {Name: "receipt", Type: "BOOL"}, {Name: "later", Type: "INTERVAL"}}
			event := func(k int64, seq uint64) *osmiav1.Row {
				return values(int64Value(k), uint64Value(seq), boolValue(true), boolValue(true), intervalValue(3600, 0))
			}
			checkResult(t, "the EMIT without ON ROW ERROR SKIP", strict, columns, []*osmiav1.Row{event(1, 2), event(3, 3), event(6, 4)}, true)
			if !slices.Equal(strict.GetReturnedRowIndices(), []uint32{0, 2, 4}) || len(strict.GetRowErrors()) != 0 {
				t.Errorf("the EMIT without ON ROW ERROR SKIP returned the positions %v and the RowErrors %v, want [0 2 4] and none", strict.GetReturnedRowIndices(), skippedRows(strict))
			}
			got := skip.GetResults()[0]
			checkResult(t, "the EMIT with ON ROW ERROR SKIP", got, columns, []*osmiav1.Row{event(1, 2), event(3, 3), event(6, 4)}, true)
			if !slices.Equal(got.GetReturnedRowIndices(), []uint32{0, 2, 5}) || !slices.Equal(skippedRows(got), []string{"3 INVALID_VALUE"}) {
				t.Errorf("the EMIT with ON ROW ERROR SKIP returned the positions %v and the RowErrors %v, want [0 2 5] and the row 3", got.GetReturnedRowIndices(), skippedRows(got))
			}
			replay := cl.emitTx(t, req)
			if !replay.GetReplayed() || len(replay.GetResults()) != 1 || !slices.Equal(replay.GetResults()[0].GetReturnedRowIndices(), got.GetReturnedRowIndices()) || !slices.Equal(skippedRows(replay.GetResults()[0]), skippedRows(got)) {
				t.Errorf("the replay of the EMIT = %v, want replayed with the same result as %v", replay, skip)
			}

			dry := inTenant("", sqlStep("EMIT INTO dry (k) VALUES (u.k) VISIBLE AFTER INTERVAL '1 hour' NAMED u.n FROM unnest($p1) AS u(k INT64, n Nullable(STRING)) ON ROW ERROR SKIP RETURNING k",
				arrayValue(row(1, stringValue("a")), row(2, stringValue("")), row(3, stringValue("a")))))
			dry.DryRun = true
			checkSkipped(t, "the EMIT with dry_run", cl.emitTx(t, dry).GetResults()[0], []int64{1}, []uint32{0}, []string{"1 INVALID_VALUE", "2 NAMED_EVENT_EXISTS"})
			dry.Steps[0].Sql = strings.Replace(dry.Steps[0].Sql, "RETURNING k", "RETURNING _seq", 1)
			checkFailure(t, "an EMIT with dry_run that returns _seq", cl.executeTx(t, dry), failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"stepIndex": "0"}})
			cl.checkQueryIn(t, "", "SELECT k FROM scheduled_events(dry)", kColumn, nil, true)

			cl.emitIn(t, "", sqlStep("EMIT INTO dq (k) VALUES (1)"))
			dlq := cl.emitIn(t, "",
				sqlStep("INSERT INTO dead_letters(strict_w) (k) VALUES (20), (21)"),
				sqlStep("INSERT INTO dead_letters(skip_w) (k, _deliver_count) VALUES (22, 1), (23, 0) ON ROW ERROR SKIP"),
				sqlStep("INSERT INTO dead_letters(dq) (k) VALUES (24)"),
				sqlStep("INSERT INTO dead_letters(dq) (k, _deliver_count) SELECT u.k, u.c FROM unnest($p1) AS u(k INT64, c UINT64) ON ROW ERROR SKIP",
					arrayValue(structValue(int64Value(25), uint64Value(1)), structValue(int64Value(26), uint64Value(0)))),
			)
			for i, want := range []uint64{2, 1, 1, 1} {
				checkCount(t, fmt.Sprintf("the INSERT INTO dead_letters() %d", i), dlq[i], want)
			}

			families := endpointsScrape(t, s)
			for _, x := range []struct {
				objectType, name string
				want             float64
			}{{"STREAM", "strict", 4}, {"STREAM", "skip", 4}, {"QUEUE", "dq", 1}} {
				if got := consumerSeries(families, "osmia_emitted_events_total", map[string]string{"object_type": x.objectType, "schema_name": "public", "object_name": x.name}); !mapsEqual(got, map[string]float64{"": x.want}) {
					t.Errorf("osmia_emitted_events_total of public.%s = %v, want %v", x.name, got, x.want)
				}
			}
		},
	})
}

// In an interactive transaction, an EMIT and an INSERT INTO dead_letters()
// with ON ROW ERROR SKIP return their RowErrors and the positions of their
// rows when they run, while commit-determined RETURNING columns are read in
// ExecuteTx. assert checks the count of the events that the statement
// took: a count other than the condition fails the transaction with
// ASSERTION_FAILED, and the transaction emits nothing.
func TestOnRowErrorSkipOfAnEventWriteInATransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (k INT64, CHECK (k >= 0))"), sqlStep("CREATE CONSUMER w ON ev"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkSkipped(t, "an EMIT in the transaction", tx.run(t, sqlStep("EMIT INTO ev (k) VALUES (1), (-2), (3) ON ROW ERROR SKIP RETURNING k")), []int64{1, 3}, []uint32{0, 2}, []string{"1 CHECK_VIOLATION"})
		got, _ := tx.execute(t, sqlStep("EMIT INTO ev (k) VALUES (4), (-5) ON ROW ERROR SKIP RETURNING _seq"))
		checkFailure(t, "an EMIT ... RETURNING _seq before CommitTx", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("EMIT INTO ev (k) VALUES (1)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after EMIT = %v, want committed", got)
		}
		res := cl.batch(t,
			&osmiav1.SqlStep{Sql: "EMIT INTO ev (k) VALUES (-1), (2), (3) ON ROW ERROR SKIP RETURNING k, _seq", Assert: changedEq(2)},
			sqlStep("INSERT INTO dead_letters(w) (k, _deliver_count) VALUES (10, 1), (11, 0), (-12, 1), (13, 3) ON ROW ERROR SKIP RETURNING k, _seq"),
		)
		seqs := func(r *osmiav1.StepResult) []string {
			var out []string
			for _, row := range r.GetRows().GetRows() {
				out = append(out, fmt.Sprintf("%d %d", row.GetValues()[0].GetInt64Value(), row.GetValues()[1].GetUint64Value()))
			}
			return out
		}
		emit, dlq := res[0], res[1]
		if !slices.Equal(seqs(emit), []string{"2 2", "3 3"}) || !slices.Equal(emit.GetReturnedRowIndices(), []uint32{1, 2}) || !slices.Equal(skippedRows(emit), []string{"0 CHECK_VIOLATION"}) {
			t.Errorf("the EMIT of ExecuteTx returned %v at %v with %v, want [2 2, 3 3] at [1 2] with the row 0", seqs(emit), emit.GetReturnedRowIndices(), skippedRows(emit))
		}
		if !slices.Equal(seqs(dlq), []string{"10 4", "13 5"}) || !slices.Equal(dlq.GetReturnedRowIndices(), []uint32{0, 3}) || !slices.Equal(skippedRows(dlq), []string{"1 INVALID_VALUE", "2 CHECK_VIOLATION"}) {
			t.Errorf("the INSERT INTO dead_letters() of ExecuteTx returned %v at %v with %v, want [10 4, 13 5] at [0 3] with the rows 1 and 2", seqs(dlq), dlq.GetReturnedRowIndices(), skippedRows(dlq))
		}
		cl.checkQueryIn(t, "", "SELECT k FROM ev ORDER BY _seq", kColumn, int64Rows(1, 2, 3), true)
		cl.checkQueryIn(t, "", "SELECT k FROM dead_letters(w) ORDER BY _seq", kColumn, int64Rows(10, 13), true)

		tx = cl.begin(t, &osmiav1.BeginTx{})
		got, _ = tx.execute(t, &osmiav1.SqlStep{Sql: "EMIT INTO ev (k) VALUES (7), (-8) ON ROW ERROR SKIP", Assert: changedEq(2)})
		checkFailure(t, "execute with an EMIT that took fewer events than its assert", got, failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"changedCount": "1"}})
		checkFailure(t, "ExecuteTx with an EMIT that took fewer events than its assert", cl.executeTx(t, inTenant("", &osmiav1.SqlStep{Sql: "EMIT INTO ev (k) VALUES (7), (-8) ON ROW ERROR SKIP", Assert: changedEq(2)})), failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "0", "changedCount": "1"}})
		cl.checkQueryIn(t, "", "SELECT k FROM ev ORDER BY _seq", kColumn, int64Rows(1, 2, 3), true)
	}))
}

// A skipped EMIT with a name that a scheduled event has keeps the read of
// the name: when another transaction cancels the event with the name
// before the commit, the commit fails with TX_CONFLICT, which names the
// read of the name, and emits nothing.
func TestASkippedNameConflictsWithACancelOfTheName(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (k INT64)"))
		cl.batch(t, sqlStep("EMIT INTO ev (k) VALUES (0) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"))

		a := cl.begin(t, &osmiav1.BeginTx{})
		checkSkipped(t, "an EMIT of a taken name", a.run(t, sqlStep("EMIT INTO ev (k) VALUES (1), (2) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON ROW ERROR SKIP RETURNING k")), nil, nil, []string{"0 NAMED_EVENT_EXISTS", "1 NAMED_EVENT_EXISTS"})
		a.run(t, sqlStep("EMIT INTO ev (k) VALUES (3)"))
		checkCount(t, "the CANCEL of the name", cl.batch(t, sqlStep("CANCEL ON ev NAMED 'n'"))[0], 1)
		wantError(t, "the commit after the CANCEL of the name", a.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "STREAM", "objectName": "public.ev", "keyType": "EVENT_NAME"})
		cl.checkQueryIn(t, "", "SELECT k FROM ev", kColumn, nil, true)
		cl.checkQueryIn(t, "", "SELECT k FROM scheduled_events(ev)", kColumn, nil, true)
	}))
}

// With ON ROW ERROR SKIP, INSERT INTO dead_letters() of a Consumer or of a
// Queue puts the events of the input rows that succeed in the DLQ, and
// records each input row that fails in row_errors: an error of a column of
// the events, and a value of a system column of the DLQ out of its rules.
// RETURNING returns the positions of its rows.
func TestOnRowErrorSkipOfAnInsertIntoDeadLettersSkipsTheFailingEvents(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		cl, _, _ := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+skipEvents), sqlStep("CREATE CONSUMER w ON jobs"),
			sqlStep("CREATE QUEUE q "+skipEvents),
		)
		big := strings.Repeat("e", 1025)
		for _, target := range []string{"w", "q"} {
			res := cl.emitIn(t, "acme",
				sqlStep("INSERT INTO dead_letters("+target+") (k, note, _dead_letter_reason, _last_error, _deliver_count, _redrive_count, _defer_count) VALUES "+
					"(1, 'a', 'TERM', NULL, 1, 0, 0), "+
					"(2, 'b', 'GONE', NULL, 1, 0, 0), "+
					"(3, 'c', 'TERM', '"+big+"', 1, 0, 0), "+
					"(4, 'd', 'TERM', NULL, 0, 0, 0), "+
					"(5, 'e', 'TERM', NULL, 1, -1, 0), "+
					"(6, 'f', 'MAX_DEFER', NULL, 1, 0, 0), "+
					"(-7, 'g', 'TERM', NULL, 1, 0, 0), "+
					"(8, NULL, 'TERM', NULL, 1, 0, 0), "+
					"(9 / 0, 'h', 'TERM', NULL, 1, 0, 0), "+
					"(10, 'i', 'MAX_DEFER', 'boom', 2, 1, 1) ON ROW ERROR SKIP RETURNING k"),
				sqlStep("INSERT INTO dead_letters("+target+") (k, note, _name, _headers) SELECT u.k, u.note, u.n, u.h FROM unnest($p1) AS u(k INT64, note STRING, n Nullable(STRING), h Nullable(Map(STRING, STRING))) ON ROW ERROR SKIP RETURNING k",
					arrayValue(
						structValue(int64Value(20), stringValue("a"), stringValue("n"), manyHeaders(1, 1)),
						structValue(int64Value(21), stringValue("b"), stringValue(""), manyHeaders(0, 0)),
						structValue(int64Value(22), stringValue("c"), nullValue(), nullValue()),
						structValue(int64Value(23), stringValue("d"), nullValue(), manyHeaders(1, 17<<10)),
						structValue(int64Value(24), stringValue("e"), stringValue("n"), manyHeaders(0, 0)),
					)),
			)
			checkSkipped(t, "INSERT INTO dead_letters("+target+") ... VALUES", res[0], []int64{1, 10}, []uint32{0, 9}, []string{
				"1 INVALID_VALUE", "2 INVALID_VALUE", "3 INVALID_VALUE", "4 VALUE_OUT_OF_RANGE", "5 INVALID_VALUE", "6 CHECK_VIOLATION", "7 NOT_NULL_VIOLATION", "8 DIVISION_BY_ZERO",
			})
			checkSkipped(t, "INSERT INTO dead_letters("+target+") ... SELECT", res[1], []int64{20, 24}, []uint32{0, 4}, []string{"1 INVALID_VALUE", "2 INVALID_VALUE", "3 INVALID_VALUE"})
			cl.checkQueryIn(t, "acme", "SELECT k FROM dead_letters("+target+") ORDER BY k", kColumn, int64Rows(1, 10, 20, 24), true)
		}
		cl.checkQueryIn(t, "acme", "SELECT k FROM jobs", kColumn, nil, true)
	}))
}

// An error of a limit or of a condition of the transaction is no error of
// one input row: with ON ROW ERROR SKIP, BUFFER_FULL of the commit,
// ASSERTION_FAILED, and TX_TOO_LARGE of the writes of the transaction fail
// the transaction, which emits no event. An event over
// the limit of an event, and an expression that computes a value over its
// limit, are errors of their rows, which the statement skips.
func TestOnRowErrorSkipDoesNotSkipTheErrorsOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM full (k INT64, payload BYTES) WITH (max_size = '1 MiB')"))
			payload := bytesValue(make([]byte, 600<<10)...)
			checkFailure(t, "an EMIT with ON ROW ERROR SKIP over max_size", cl.executeTx(t, inTenant("", sqlStep("EMIT INTO full (k, payload) VALUES (1, $p1), (1 / 0, $p1), (2, $p1) ON ROW ERROR SKIP", payload))),
				failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.full"}})
			checkFailure(t, "an EMIT with ON ROW ERROR SKIP whose assert fails", cl.executeTx(t, inTenant("", &osmiav1.SqlStep{Sql: "EMIT INTO full (k, payload) VALUES (1, X'01'), (1 / 0, X'02') ON ROW ERROR SKIP", Assert: changedEq(2)})),
				failure{code: connect.CodeFailedPrecondition, reason: "ASSERTION_FAILED", metadata: map[string]string{"stepIndex": "0", "changedCount": "1"}})
			cl.checkQueryIn(t, "", "SELECT k FROM full ORDER BY k", kColumn, nil, true)

			cl.execDDL(t, sqlStep("CREATE STREAM wide (k INT64, payload STRING, CHECK (k >= 0))"))
			var ks []*osmiav1.Value
			for k := range int64(72) {
				if k == 1 {
					ks = append(ks, int64Value(-1))
					continue
				}
				ks = append(ks, int64Value(k))
			}
			got := cl.executeTx(t, inTenant("", sqlStep("EMIT INTO wide (k, payload) VALUES (u.k, $p2) FROM unnest($p1) AS u(k INT64) ON ROW ERROR SKIP", arrayValue(ks...), stringValue(strings.Repeat("p", 960<<10)))))
			if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || got.metadata["limit"] != "writes" {
				t.Errorf("an EMIT with ON ROW ERROR SKIP of events over the writes of a transaction = %v, want TX_TOO_LARGE with the limit writes", got)
			}
			cl.checkQueryIn(t, "", "SELECT k FROM wide", kColumn, nil, true)

			res := cl.emitIn(t, "", sqlStep("EMIT INTO full (k, payload) VALUES (1, $p1), (2, CASE WHEN byte_length(CAST($p2 AS STRING) || CAST($p2 AS STRING)) > 0 THEN X'02' END), (3, X'03') ON ROW ERROR SKIP RETURNING k",
				bytesValue(make([]byte, 1<<20)...), stringValue(strings.Repeat("a", computedMaxBytes/2))))[0]
			checkSkipped(t, "an EMIT with ON ROW ERROR SKIP of values over their limits", res, []int64{3}, []uint32{2}, []string{"0 SIZE_LIMIT_EXCEEDED", "1 SIZE_LIMIT_EXCEEDED"})
			if re := res.GetRowErrors(); len(re) == 2 && (re[0].GetMetadata()["limit"] != "event" || re[1].GetMetadata()["limit"] != "computed_value") {
				t.Errorf("the RowErrors of the values over their limits have the metadata %v and %v, want the limits event and computed_value", re[0].GetMetadata(), re[1].GetMetadata())
			}
			cl.checkQueryIn(t, "", "SELECT k FROM full ORDER BY k", kColumn, int64Rows(3), true)
		},
	})
}

// A batch of an EMIT or of an INSERT INTO dead_letters() with ON ROW ERROR
// SKIP takes the same events, and records the same errors, as the same
// statement for each input row alone, one statement after another in one
// transaction: the reference. The rows are random, with errors of their
// values and of their names, and the result of the batch and of the
// reference are the events of the two targets.
func TestOnRowErrorSkipOfAnEventWriteMatchesOneRowAtATime(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, name := range []string{"batch", "ref"} {
				cl.execDDL(t, sqlStep("CREATE STREAM "+name+" (k INT64, CHECK (k % 7 <> 3))"), sqlStep("CREATE CONSUMER "+name+"_w ON "+name))
			}
			const emit = "EMIT INTO %s (k) VALUES (u.k + 100 / u.d) VISIBLE AFTER INTERVAL '1 hour' NAMED u.n FROM unnest($p1) AS u(k INT64, d INT64, n Nullable(STRING)) ON ROW ERROR SKIP RETURNING k"
			const dlq = "INSERT INTO dead_letters(%s_w) (k, _deliver_count, _name) SELECT u.k + 100 / u.d, CAST(u.d AS UINT64), u.n FROM unnest($p1) AS u(k INT64, d INT64, n Nullable(STRING)) ON ROW ERROR SKIP RETURNING k"
			rng := rand.New(rand.NewPCG(1454, 2))
			names := []*osmiav1.Value{nullValue(), nullValue(), stringValue("a"), stringValue("b"), stringValue("")}
			divisors := []int64{1, 1, 2, 0, -1}
			var events, errors int
			for round := range 4 {
				for _, sql := range []string{emit, dlq} {
					var elems []*osmiav1.Value
					for k := range 3 + rng.IntN(6) {
						elems = append(elems, structValue(int64Value(int64(round*100+k)), int64Value(divisors[rng.IntN(len(divisors))]), names[rng.IntN(len(names))]))
					}
					batch := cl.emitIn(t, "", sqlStep(fmt.Sprintf(sql, "batch"), arrayValue(elems...)))[0]
					steps := make([]*osmiav1.SqlStep, len(elems))
					for i, e := range elems {
						steps[i] = sqlStep(fmt.Sprintf(sql, "ref"), arrayValue(e))
					}
					ref := cl.emitIn(t, "", steps...)
					var wantKs []int64
					var wantIndices []uint32
					var wantErrors []string
					for i, r := range ref {
						wantKs = append(wantKs, firstInt64s(r)...)
						for _, re := range r.GetRowErrors() {
							wantErrors = append(wantErrors, strconv.Itoa(i)+" "+re.GetReason())
						}
						if r.GetChangedCount() == 1 {
							wantIndices = append(wantIndices, uint32(i))
						}
					}
					events, errors = events+len(wantKs), errors+len(wantErrors)
					checkSkipped(t, fmt.Sprintf("the round %d of %q", round, sql), batch, wantKs, wantIndices, wantErrors)
				}
			}
			if events == 0 || errors == 0 {
				t.Errorf("the rounds took %d events and skipped %d rows, want both", events, errors)
			}
			for _, q := range []string{"SELECT k FROM scheduled_events(%s) ORDER BY k", "SELECT k FROM dead_letters(%s_w) ORDER BY k"} {
				want := cl.queryRows(t, fmt.Sprintf(q, "ref"))
				cl.checkQueryIn(t, "", fmt.Sprintf(q, "batch"), kColumn, want, true)
			}
		},
	})
}
