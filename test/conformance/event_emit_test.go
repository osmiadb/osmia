package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestEventEmitValuesQueryHeadersAndLimits(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("EMIT INTO <event> full matrix uses ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				createTKString,
				"CREATE TABLE orders (id INT64, amount INT64, status STRING, PRIMARY KEY (id))",
				"CREATE EVENT ev_empty",
				"CREATE EVENT ev_g (id INT64, amount INT64 DEFAULT 10, doubled INT64 AS (amount * 2) STORED, CHECK (amount >= 0)) SET max_bytes = 1MiB",
				"CREATE EVENT ev_t (ws tk_string, id INT64, payload STRING) TENANT KEY (ws) SET max_bytes = 2MiB, max_bytes_per_tenant = 1MiB",
			)...)
			cl.batch(t, sqlStep("INSERT INTO orders (id, amount, status) VALUES (1, 100, 'PAID'), (2, 200, 'OPEN'), (3, 300, 'PAID')"))

			// 0-column EVENT emit without column list or VALUES.
			r0 := cl.batch(t, sqlStep("EMIT INTO ev_empty RETURNING _seq, _headers, _caused_by"))
			checkResult(t, "0-col EMIT", r0[0], []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"},
				{Name: "_headers", Type: "Map(STRING, STRING)"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(uint64Value(1), mapValue(), arrayValue()),
			}, true)

			// VALUES with DEFAULT, generated column, and writable _headers.
			r1 := cl.batch(t, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (10, MAP['x-trace-id' => 'abc', 'k' => 'v']) RETURNING id, amount, doubled, _seq, _headers, _caused_by"))
			checkResult(t, "VALUES with _headers", r1[0], []*osmiav1.Column{
				{Name: "id", Type: "INT64"},
				{Name: "amount", Type: "INT64"},
				{Name: "doubled", Type: "INT64"},
				{Name: "_seq", Type: "UINT64"},
				{Name: "_headers", Type: "Map(STRING, STRING)"},
				{Name: "_caused_by", Type: "Array(UUID)"},
			}, []*osmiav1.Row{
				values(int64Value(10), int64Value(10), int64Value(20), uint64Value(1), mapValue(stringValue("k"), stringValue("v"), stringValue("x-trace-id"), stringValue("abc")), arrayValue()),
			}, true)

			// SELECT ... ORDER BY, WITH ... SELECT, parenthesized (SELECT ...).
			r2 := cl.batch(t, sqlStep("EMIT INTO ev_g (id, amount) SELECT id, amount FROM orders WHERE status = 'PAID' ORDER BY id RETURNING id, amount, _seq, _headers"))
			checkResult(t, "SELECT ORDER BY", r2[0], []*osmiav1.Column{
				{Name: "id", Type: "INT64"},
				{Name: "amount", Type: "INT64"},
				{Name: "_seq", Type: "UINT64"},
				{Name: "_headers", Type: "Map(STRING, STRING)"},
			}, []*osmiav1.Row{
				values(int64Value(1), int64Value(100), uint64Value(2), mapValue()),
				values(int64Value(3), int64Value(300), uint64Value(3), mapValue()),
			}, true)

			r3 := cl.batch(t, sqlStep("EMIT INTO ev_g (id, amount) WITH paid AS (SELECT id, amount FROM orders WHERE status = 'PAID') SELECT id, amount FROM paid ORDER BY id DESC RETURNING id, _seq"))
			checkResult(t, "WITH SELECT", r3[0], []*osmiav1.Column{
				{Name: "id", Type: "INT64"},
				{Name: "_seq", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(int64Value(3), uint64Value(4)),
				values(int64Value(1), uint64Value(5)),
			}, true)

			r4 := cl.batch(t, sqlStep("EMIT INTO ev_g (id, amount) (SELECT 42, 7) RETURNING id, doubled, _seq"))
			checkResult(t, "parenthesized SELECT", r4[0], []*osmiav1.Column{
				{Name: "id", Type: "INT64"},
				{Name: "doubled", Type: "INT64"},
				{Name: "_seq", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(int64Value(42), int64Value(14), uint64Value(6)),
			}, true)

			// Bare FROM unnest($p) reverse-infers target types and supports ON ROW ERROR SKIP.
			skipRes := cl.batch(t, sqlStep(
				"EMIT INTO ev_g (id, amount) SELECT u.id, u.amount FROM unnest($p1) AS u(id, amount) ON ROW ERROR SKIP RETURNING id, _seq",
				arrayValue(
					structValue(int64Value(100), int64Value(5)),
					structValue(int64Value(101), int64Value(-1)),
					structValue(int64Value(102), int64Value(9)),
				),
			))
			if len(skipRes[0].GetRowErrors()) != 1 || skipRes[0].GetRowErrors()[0].GetRowIndex() != 1 || skipRes[0].GetRowErrors()[0].GetReason() != "CHECK_VIOLATION" {
				t.Fatalf("unnest ON ROW ERROR SKIP row_errors = %v, want row 1 CHECK_VIOLATION", skipRes[0].GetRowErrors())
			}
			if gotIdx := skipRes[0].GetReturnedRowIndices(); len(gotIdx) != 2 || gotIdx[0] != 0 || gotIdx[1] != 2 {
				t.Fatalf("unnest ON ROW ERROR SKIP returned_row_indices = %v, want [0 2]", gotIdx)
			}

			// VALUES ON ROW ERROR SKIP.
			vSkip := cl.batch(t, sqlStep("EMIT INTO ev_g (id, amount) VALUES (200, 1), (201, -5), (202, 2) ON ROW ERROR SKIP RETURNING id"))
			if len(vSkip[0].GetRowErrors()) != 1 || vSkip[0].GetRowErrors()[0].GetRowIndex() != 1 {
				t.Fatalf("VALUES ON ROW ERROR SKIP row_errors = %v, want row 1", vSkip[0].GetRowErrors())
			}
			if gotIdx := vSkip[0].GetReturnedRowIndices(); len(gotIdx) != 2 || gotIdx[0] != 0 || gotIdx[1] != 2 {
				t.Fatalf("VALUES ON ROW ERROR SKIP returned_row_indices = %v, want [0 2]", gotIdx)
			}

			// ON ROW ERROR SKIP rejected on general SELECT query.
			cl.fails(t, invalidRequest, sqlStep("EMIT INTO ev_g (id, amount) SELECT id, amount FROM orders ON ROW ERROR SKIP"))

			// _headers validation rules: NULL -> NOT_NULL_VIOLATION; key syntax and
			// header limits (64 entries, 64B key, 16 KiB total) -> INVALID_VALUE.
			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev_g", "column": "_headers"}},
				sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, NULL)"))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP['X-Trace' => 'v'])"))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP['x-trace.id' => 'v'])"))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP[CAST(X'ff' AS STRING) => 'v'])"))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP[$p1 => 'v'])", stringValue("bad\nkey")))

			exact64KV := make([]*osmiav1.Value, 0, 128)
			for i := range 64 {
				exact64KV = append(exact64KV, stringValue(fmt.Sprintf("k%02d", i)), stringValue("v"))
			}
			cl.batch(t, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (300, $p1)", mapValue(exact64KV...)))
			cl.batch(t, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (301, MAP[$p1 => 'v'])", stringValue(strings.Repeat("k", 64))))
			cl.batch(t, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (302, MAP['ok' => $p1])", stringValue(strings.Repeat("v", (16<<10)-2))))

			manyKV := append(exact64KV, stringValue("k64"), stringValue("v"))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, $p1)", mapValue(manyKV...)))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP[$p1 => 'v'])", stringValue(strings.Repeat("k", 65))))
			cl.fails(t, invalidValue, sqlStep("EMIT INTO ev_g (id, _headers) VALUES (1, MAP['ok' => $p1])", stringValue(strings.Repeat("v", (16<<10)-1))))

			// TENANT KEY auto-fill, TENANT_MISMATCH, 1 MiB event limit, BUFFER_FULL, and TENANT_QUOTA_EXCEEDED.
			cl.batchIn(t, "t1", sqlStep("EMIT INTO ev_t (id, payload) VALUES (1, $p1)", stringValue(strings.Repeat("a", 600<<10))))
			cl.failsIn(t, "t1", failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, sqlStep("EMIT INTO ev_t (ws, id, payload) VALUES ('t2', 2, 'x')"))
			cl.failsIn(t, "t1", failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "event"}},
				sqlStep("EMIT INTO ev_t (id, payload) VALUES (3, $p1)", stringValue(strings.Repeat("b", (1<<20)+1))))
			cl.batchFailsIn(t, "t1", failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev_t"}},
				sqlStep("EMIT INTO ev_t (id, payload) VALUES (4, $p1)", stringValue(strings.Repeat("c", 600<<10))))
			// Another tenant can still emit within its own quota.
			cl.batchIn(t, "t2", sqlStep("EMIT INTO ev_t (id, payload) VALUES (1, $p1)", stringValue(strings.Repeat("d", 800<<10))))
			// Global EVENT hits BUFFER_FULL when shard max_bytes (1 MiB) is exceeded.
			p2IDs := make([]*osmiav1.Value, 75)
			for i := range p2IDs {
				p2IDs[i] = int64Value(int64(i + 1))
			}
			cl.batchFailsIn(t, "", failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev_g"}},
				sqlStep("EMIT INTO ev_g (id, amount, _headers) SELECT o.id, 1, MAP['p' => $p1] FROM unnest($p2) AS o(id)", stringValue(strings.Repeat("e", 15<<10)), arrayValue(p2IDs...)))
		},
	})
}

func TestEventEmitAtomicWithTableAndIntraTxTruncate(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("atomic batch and quota checks"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				"CREATE TABLE items (id INT64, PRIMARY KEY (id))",
				"CREATE EVENT ev (id INT64, body STRING) SET max_bytes = 1MiB",
				"CREATE EVENT ev_never (id INT64)",
			)...)

			// Never-emitted EVENT TRUNCATE succeeds cleanly.
			cl.batch(t, sqlStep("TRUNCATE EVENT ev_never"))

			// Atomic TABLE write + EMIT INTO <event> commits both on success.
			cl.batch(t,
				sqlStep("INSERT INTO items (id) VALUES (1)"),
				sqlStep("EMIT INTO ev (id, body) VALUES (1, $p1)", stringValue(strings.Repeat("a", 700<<10))),
			)
			checkResult(t, "items after atomic commit", cl.batch(t, sqlStep("SELECT id FROM items"))[0],
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1))}, true)

			// When EMIT fails with BUFFER_FULL, TABLE insert rolls back atomically.
			cl.batchFailsIn(t, "", failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev"}},
				sqlStep("INSERT INTO items (id) VALUES (2)"),
				sqlStep("EMIT INTO ev (id, body) VALUES (2, $p1)", stringValue(strings.Repeat("b", 700<<10))),
			)
			checkResult(t, "items after BUFFER_FULL rollback", cl.batch(t, sqlStep("SELECT id FROM items"))[0],
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1))}, true)

			// When TABLE fails with UNIQUE_VIOLATION, earlier EMIT rolls back too (quota stays free).
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.items", "constraint": "_pkey"}},
				sqlStep("EMIT INTO ev (id, body) VALUES (3, $p1)", stringValue(strings.Repeat("c", 200<<10))),
				sqlStep("INSERT INTO items (id) VALUES (1)"),
			)

			// Single-tx TRUNCATE EVENT -> EMIT leaves new event occupying quota with continuing _seq = 2.
			trEmit := cl.batch(t,
				sqlStep("TRUNCATE EVENT ev"),
				sqlStep("EMIT INTO ev (id, body) VALUES (10, $p1) RETURNING _seq", stringValue(strings.Repeat("d", 700<<10))),
			)
			if got := trEmit[1].GetRows().GetRows()[0].GetValues()[0].GetUint64Value(); got != 2 {
				t.Fatalf("TRUNCATE -> EMIT _seq = %d, want 2", got)
			}
			cl.batchFailsIn(t, "", failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev"}},
				sqlStep("EMIT INTO ev (id, body) VALUES (11, $p1)", stringValue(strings.Repeat("e", 700<<10))),
			)

			// Single-tx EMIT -> TRUNCATE EVENT frees quota so a subsequent 700 KiB emit succeeds.
			cl.batch(t,
				sqlStep("EMIT INTO ev (id, body) VALUES (12, $p1)", stringValue(strings.Repeat("f", 100<<10))),
				sqlStep("TRUNCATE EVENT ev"),
			)
			rAfter := cl.batch(t, sqlStep("EMIT INTO ev (id, body) VALUES (13, $p1) RETURNING _seq", stringValue(strings.Repeat("g", 700<<10))))
			if got := rAfter[0].GetRows().GetRows()[0].GetValues()[0].GetUint64Value(); got != 4 {
				t.Fatalf("after EMIT -> TRUNCATE, next _seq = %d, want 4", got)
			}
		},
	})
}

func TestEventEmitReturningMixedAndIdempotency(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Consume uses gRPC streaming"),
		config: AllConfigs(),
		send:   BatchOnly("mixed ACK + legacy STREAM + EVENT"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				"CREATE STREAM st (n INT64)",
				"CREATE CONSUMER w ON st",
				"CREATE EVENT ev (n INT64)",
				"CREATE TABLE items (id INT64, PRIMARY KEY (id))",
				"CREATE EVENT ev_atom (id INT64, body STRING) SET max_bytes = 1MiB",
			)...)

			// EVENT-only RETURNING _seq, _emitted_at, _caused_by with and without idempotency_key.
			checkEventEmitRow := func(label string, res *osmiav1.StepResult, wantSeq uint64, wantCausedBy []string) {
				t.Helper()
				rows := res.GetRows().GetRows()
				if len(rows) != 1 {
					t.Fatalf("%s rows len = %d, want 1", label, len(rows))
				}
				vals := rows[0].GetValues()
				if got := vals[0].GetUint64Value(); got != wantSeq {
					t.Fatalf("%s _seq = %d, want %d", label, got, wantSeq)
				}
				if vals[1].GetTimestampValue() == nil {
					t.Fatalf("%s _emitted_at is null/missing: %v", label, vals[1])
				}
				checkCausedBySlice(t, label, causedByStrings(vals[2]), wantCausedBy)
			}
			unkeyed := cl.batch(t, sqlStep("EMIT INTO ev (n) VALUES (1) RETURNING _seq, _emitted_at, _caused_by"))
			checkEventEmitRow("unkeyed", unkeyed[0], 1, nil)

			keyedReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "ev-idem-1",
				Steps:          sqlSteps("EMIT INTO ev (n) VALUES (2) RETURNING _seq, _emitted_at, _caused_by"),
			}
			got1, res1 := cl.executeTxResponse(t, keyedReq)
			if got1.reason != "" || got1.code != 0 {
				t.Fatalf("keyed ExecuteTx = %v", got1)
			}
			checkEventEmitRow("keyed res1", res1.GetResults()[0], 2, nil)
			got2, res2 := cl.executeTxResponse(t, keyedReq)
			if got2.reason != "" || got2.code != 0 {
				t.Fatalf("keyed replay ExecuteTx = %v", got2)
			}
			if !proto.Equal(res1.GetResults()[0], res2.GetResults()[0]) {
				t.Fatalf("idempotency replay mismatch:\n first: %v\nreplay: %v", res1.GetResults()[0], res2.GetResults()[0])
			}

			// dry_run=true rejects deferred columns.
			gotDry := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				DryRun: true,
				Steps:  sqlSteps("EMIT INTO ev (n) VALUES (3) RETURNING _seq"),
			})
			checkFailure(t, "dry_run RETURNING _seq", gotDry, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"stepIndex": "0"}})

			// Interactive Transaction allows _event_id, _headers and rejects _seq, _emitted_at, _caused_by.
			tx := cl.begin(t, &osmiav1.BeginTx{})
			oOK, rOK := tx.call(t, "Execute", executeMessage(sqlStep("EMIT INTO ev (n, _headers) VALUES (4, MAP['a' => 'b']) RETURNING _event_id, _headers")))
			if oOK.reason != "" || oOK.code != 0 || rOK.GetStep() == nil {
				t.Fatalf("interactive RETURNING _event_id, _headers = %v", oOK)
			}
			for _, col := range []string{"_seq", "_emitted_at", "_caused_by"} {
				txBad := cl.begin(t, &osmiav1.BeginTx{})
				oBad, _ := txBad.call(t, "Execute", executeMessage(sqlStep("EMIT INTO ev (n) VALUES (5) RETURNING "+col)))
				checkFailure(t, "interactive RETURNING "+col, oBad, invalidRequest)
			}
			if oC, _ := tx.call(t, "Commit", commitMessage); oC.reason != "" || oC.code != 0 {
				t.Fatalf("interactive Commit = %v", oC)
			}

			// step_params referencing deferred _seq fails with INVALID_REQUEST.
			cl.fails(t, invalidRequest,
				sqlStep("EMIT INTO ev (n) VALUES (6) RETURNING _seq"),
				&osmiav1.SqlStep{
					Sql:        "EMIT INTO ev (n) VALUES ($p1)",
					StepParams: map[string]*osmiav1.StepRef{"p1": refCol(0, "_seq")},
				},
			)

			// Mixed ACK + legacy STREAM + EVENT batch: legacy STREAM gets ACK's _event_id, EVENT stays [].
			// Exact distinct _seq and non-null _emitted_at detect swapped Request.EmitOrder.
			cl.batch(t, sqlStep("EMIT INTO st (n) VALUES (100)"))
			cs := cl.consume(t, "w")
			cs.credit(t, 1)
			msg := cs.take(t, 1)[0]
			mixed := cl.batch(t,
				sqlStep("ACK ON w $p1", stringValue(msg.GetReceipt())),
				sqlStep("EMIT INTO st (n) VALUES (200) RETURNING _seq, _emitted_at, _caused_by"),
				sqlStep("EMIT INTO ev (n) VALUES (300) RETURNING _seq, _emitted_at, _caused_by"),
			)
			checkEventEmitRow("mixed legacy STREAM", mixed[1], 2, []string{msg.GetEventId()})
			checkEventEmitRow("mixed EVENT", mixed[2], 4, nil)

			// Non-palindromic interleaved EVENT -> EVENT -> STREAM -> EVENT batch.
			cs.credit(t, 1)
			msg2 := cs.take(t, 1)[0]
			interleaved := cl.batch(t,
				sqlStep("ACK ON w $p1", stringValue(msg2.GetReceipt())),
				sqlStep("EMIT INTO ev (n) VALUES (400) RETURNING _seq, _emitted_at, _caused_by"),
				sqlStep("EMIT INTO ev (n) VALUES (401) RETURNING _seq, _emitted_at, _caused_by"),
				sqlStep("EMIT INTO st (n) VALUES (500) RETURNING _seq, _emitted_at, _caused_by"),
				sqlStep("EMIT INTO ev (n) VALUES (600) RETURNING _seq, _emitted_at, _caused_by"),
			)
			checkEventEmitRow("interleaved EVENT[1]", interleaved[1], 5, nil)
			checkEventEmitRow("interleaved EVENT[2]", interleaved[2], 6, nil)
			checkEventEmitRow("interleaved STREAM[3]", interleaved[3], 3, []string{msg2.GetEventId()})
			checkEventEmitRow("interleaved EVENT[4]", interleaved[4], 7, nil)

			// Interactive Transaction atomic TABLE write + EMIT INTO <event> (commit and BUFFER_FULL rollback).
			txOK := cl.begin(t, &osmiav1.BeginTx{})
			if o, _ := txOK.call(t, "Execute", executeMessage(sqlStep("INSERT INTO items (id) VALUES (50)"))); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive INSERT = %v", o)
			}
			if o, _ := txOK.call(t, "Execute", executeMessage(sqlStep("EMIT INTO ev_atom (id, body) VALUES (50, $p1)", stringValue(strings.Repeat("h", 700<<10))))); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive EMIT = %v", o)
			}
			if o, _ := txOK.call(t, "Commit", commitMessage); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive Commit = %v", o)
			}
			txFail := cl.begin(t, &osmiav1.BeginTx{})
			if o, _ := txFail.call(t, "Execute", executeMessage(sqlStep("INSERT INTO items (id) VALUES (51)"))); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive INSERT 51 = %v", o)
			}
			if o, _ := txFail.call(t, "Execute", executeMessage(sqlStep("EMIT INTO ev_atom (id, body) VALUES (51, $p1)", stringValue(strings.Repeat("i", 700<<10))))); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive EMIT 51 = %v", o)
			}
			oCommitFail, _ := txFail.call(t, "Commit", commitMessage)
			checkFailure(t, "interactive Commit BUFFER_FULL", oCommitFail, failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev_atom"}})
			txDup := cl.begin(t, &osmiav1.BeginTx{})
			if o, _ := txDup.call(t, "Execute", executeMessage(sqlStep("EMIT INTO ev_atom (id, body) VALUES (52, $p1)", stringValue(strings.Repeat("j", 100<<10))))); o.code != 0 || o.reason != "" {
				t.Fatalf("interactive EMIT 52 = %v", o)
			}
			oDup, _ := txDup.call(t, "Execute", executeMessage(sqlStep("INSERT INTO items (id) VALUES (50)")))
			checkFailure(t, "interactive UNIQUE_VIOLATION", oDup, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.items", "constraint": "_pkey"}})
			// Verify the rolled-back interactive EMIT did not consume ev_atom quota (700 KiB + 300 KiB fits in 1 MiB; + leaked 100 KiB would not).
			cl.batch(t, sqlStep("EMIT INTO ev_atom (id, body) VALUES (53, $p1)", stringValue(strings.Repeat("k", 300<<10))))
			checkResult(t, "items after interactive commit and rollbacks", cl.batch(t, sqlStep("SELECT id FROM items ORDER BY id"))[0],
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(50))}, true)
		},
	})
}

func TestEventCoexistenceRejectionsAndPurgeTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("coexistence guards and PURGE TENANT"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				createTKString,
				"CREATE STREAM st (n INT64)",
				"CREATE QUEUE q (n INT64)",
				"CREATE EVENT ev (n INT64)",
				"CREATE EVENT ev_t (ws tk_string, n INT64, body STRING) TENANT KEY (ws) SET max_bytes_per_tenant = 1MiB",
				"CREATE EVENT ev_t_never (ws tk_string, n INT64) TENANT KEY (ws)",
			)...)

			evMetaReq := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev"}}
			for _, bad := range []string{
				"EMIT ASYNC INTO ev (n) VALUES (1)",
				"CANCEL ON ev NAMED 'n'",
			} {
				cl.fails(t, evMetaReq, sqlStep(bad))
			}
			for _, bad := range []string{
				"EMIT INTO ev (n) VALUES (1) ORDERING KEY 'k'",
				"EMIT INTO ev (n) VALUES (1) HEADERS MAP['k' => 'v']",
				"EMIT INTO ev (n) VALUES (1) VISIBLE AT NOW() + 1h",
				"EMIT INTO ev (n) VALUES (1) VISIBLE AFTER 1h",
				"EMIT INTO ev (n) VALUES (1) VISIBLE AFTER 1h NAMED 'n'",
				"EMIT INTO ev (n) VALUES (1) FROM st",
				"EMIT INTO ev (_event_id) VALUES (uuidv7())",
				"EMIT INTO ev (_seq) VALUES (1)",
				"EMIT INTO ev (_emitted_at) VALUES (NOW())",
				"EMIT INTO ev (_caused_by) VALUES (ARRAY[])",
				"EMIT INTO st (n) SELECT n FROM st",
				"EMIT INTO q (n) SELECT n FROM st",
				"EMIT INTO st (n, _headers) VALUES (1, MAP[])",
				"EMIT INTO q (n, _headers) VALUES (1, MAP[])",
			} {
				cl.fails(t, invalidRequest, sqlStep(bad))
			}

			// DROP OUTBOX ON <event> fails with INVALID_REQUEST.
			gotDrop := cl.control(t, &osmiav1.ControlRequest{Sql: "DROP OUTBOX FROM GLOBAL ON ev"})
			checkFailure(t, "DROP OUTBOX ON ev", gotDrop, evMetaReq)

			// TRUNCATE EVENT on a tenanted EVENT (including never-emitted) frees quota and preserves _seq monotonicity.
			cl.batchIn(t, "t1", sqlStep("TRUNCATE EVENT ev_t_never"))
			cl.batchIn(t, "t1", sqlStep("EMIT INTO ev_t (n, body) VALUES (1, $p1)", stringValue(strings.Repeat("a", 700<<10))))
			cl.batchFailsIn(t, "t1", failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"objectType": "EVENT", "objectName": "public.ev_t"}},
				sqlStep("EMIT INTO ev_t (n, body) VALUES (2, $p1)", stringValue(strings.Repeat("b", 700<<10))))
			cl.batchIn(t, "t1", sqlStep("TRUNCATE EVENT ev_t"))
			afterTrunc := cl.batchIn(t, "t1", sqlStep("EMIT INTO ev_t (n, body) VALUES (3, $p1) RETURNING _seq", stringValue(strings.Repeat("c", 700<<10))))
			if got := afterTrunc[0].GetRows().GetRows()[0].GetValues()[0].GetUint64Value(); got != 2 {
				t.Fatalf("after tenanted TRUNCATE EVENT, next _seq = %d, want 2", got)
			}

			// PURGE TENANT without FORCE succeeds even when EVENT holds retained records,
			// and frees tenant quota.
			cl.batchIn(t, "t1", sqlStep("PURGE TENANT"))
			afterPurge := cl.batchIn(t, "t1", sqlStep("EMIT INTO ev_t (n, body) VALUES (4, $p1) RETURNING _seq", stringValue(strings.Repeat("d", 700<<10))))
			if got := afterPurge[0].GetRows().GetRows()[0].GetValues()[0].GetUint64Value(); got != 3 {
				t.Fatalf("after PURGE TENANT, next _seq = %d, want 3", got)
			}
			// PURGE TENANT FORCE also succeeds cleanly.
			cl.batchIn(t, "t1", sqlStep("PURGE TENANT FORCE"))
		},
	})
}

// An interactive transaction that wrote, and that emitted into an EVENT or
// explained an EMIT into it, fails its commit with TX_CONFLICT, which names
// the EVENT, and writes nothing, when another client changed a part of a
// column that the statement used after its begin: it dropped a column that
// EXPLAIN named, or changed the DEFAULT of a column that an EMIT left out.
// It commits across ADD COLUMN, and across a change of the DEFAULT of a
// column that the EMIT wrote.
func TestAChangeOfAnEventDecidesTheCommitOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE src (id INT64, PRIMARY KEY (id))"))
		const (
			explain    = "EXPLAIN EMIT INTO ev (n, x) VALUES (1, 2)"
			emitAll    = "EMIT INTO ev (n, x) VALUES (1, 2)"
			emitNoX    = "EMIT INTO ev (n) VALUES (1)"
			addColumn  = "ADD COLUMN y INT64 DEFAULT 7"
			setDefault = "ALTER COLUMN x SET DEFAULT 9"
		)
		conflict := eventsConflict("EVENT")
		for i, tc := range []struct {
			emit, change string
			want         failure
		}{
			{explain, addColumn, failure{}},
			{emitAll, addColumn, failure{}},
			{emitNoX, addColumn, failure{}},
			{emitAll, setDefault, failure{}},
			{explain, "DROP COLUMN x", conflict},
			{emitNoX, setDefault, conflict},
		} {
			cl.execDDL(t, sqlStep("CREATE EVENT ev (n INT64, x INT64 DEFAULT 1)"))
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep(tc.emit))
			tx.run(t, sqlStep("INSERT INTO src (id) VALUES ($p1)", int64Value(int64(i))))
			cl.execDDL(t, sqlStep("ALTER EVENT ev "+tc.change))
			checkFailure(t, "the commit of a transaction of "+tc.emit+" across "+tc.change, tx.commit(t), tc.want)
			var rows []*osmiav1.Row
			if tc.want.reason == "" {
				rows = []*osmiav1.Row{values(int64Value(int64(i)))}
			}
			cl.checkBoth(t, fmt.Sprintf("SELECT id FROM src WHERE id = %d", i), nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}}, rows, false)
			cl.execDDL(t, sqlStep("DROP EVENT ev"))
		}
	}))
}
