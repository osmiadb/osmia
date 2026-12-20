package conformance

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func refCol(step uint32, col string) *osmiav1.StepRef {
	return &osmiav1.StepRef{Step: step, Projection: &osmiav1.StepRef_Column{Column: col}}
}

func refCols(step uint32, cols ...string) *osmiav1.StepRef {
	return &osmiav1.StepRef{Step: step, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: cols}}}
}

// TestStepParamsExecuteTxWorkflows verifies wallet.transfer SQL reuse,
// bounded DELETE/UPDATE fan-out (0, 1, N rows) into EMIT and audit INSERT,
// read_only, dry_run, and idempotency_key replay and reuse rejection across
// gRPC and Connect HTTP/JSON.
func TestStepParamsExecuteTxWorkflows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("ExecuteTx-specific read_only, dry_run, and idempotency_key step_params semantics"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE wallets (id INT64, balance INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE ledger (id INT64 AUTO_INCREMENT, wallet_id INT64, delta INT64, balance_after INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE sessions (id INT64, user_id INT64, note Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE session_audit (id INT64, user_id INT64, note Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE seats (id INT64, status STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM events (kind STRING, a INT64, b INT64)"),
				sqlStep("CREATE CONSUMER ev_sub ON events"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO wallets (id, balance) VALUES (1, 100), (2, 50)"),
				sqlStep("INSERT INTO sessions (id, user_id, note) VALUES (1, 10, 'a'), (2, 20, NULL), (3, 30, 'c')"),
				sqlStep("INSERT INTO seats (id, status) VALUES (1, 'FREE'), (2, 'FREE'), (3, 'FREE')"),
			)

			// wallet.transfer SQL reuse across two debits/credits and ledger inserts.
			const adjustSQL = "UPDATE wallets SET balance = balance + $delta WHERE id = $account_id RETURNING balance"
			const ledgerSQL = "INSERT INTO ledger (wallet_id, delta, balance_after) VALUES ($account_id, $delta, $balance_after)"
			txReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "wallet-transfer-1",
				Steps: []*osmiav1.SqlStep{
					{Sql: adjustSQL, Params: map[string]*osmiav1.Value{"account_id": int64Value(1), "delta": int64Value(-30)}, Assert: &osmiav1.Assertion{Matched: matchedEq(1).Matched, Changed: changedEq(1).Changed}},
					{Sql: adjustSQL, Params: map[string]*osmiav1.Value{"account_id": int64Value(2), "delta": int64Value(30)}, Assert: &osmiav1.Assertion{Matched: matchedEq(1).Matched, Changed: changedEq(1).Changed}},
					{Sql: ledgerSQL, Params: map[string]*osmiav1.Value{"account_id": int64Value(1), "delta": int64Value(-30)}, StepParams: map[string]*osmiav1.StepRef{"balance_after": refCol(0, "balance")}},
					{Sql: ledgerSQL, Params: map[string]*osmiav1.Value{"account_id": int64Value(2), "delta": int64Value(30)}, StepParams: map[string]*osmiav1.StepRef{"balance_after": refCol(1, "balance")}},
					{Sql: "EMIT INTO events (kind, a, b) VALUES ('transfer', $src_balance, $dst_balance)", StepParams: map[string]*osmiav1.StepRef{"src_balance": refCol(0, "balance"), "dst_balance": refCol(1, "balance")}},
				},
			}
			got, res := cl.executeTxResponse(t, txReq)
			if got.code != 0 || len(res.GetResults()) != 5 {
				t.Fatalf("wallet.transfer ExecuteTx = %v, want 5 results", got)
			}

			// Replay returns identical response with replayed = true.
			got, replay := cl.executeTxResponse(t, txReq)
			if got.code != 0 || !replay.GetReplayed() || len(replay.GetResults()) != 5 {
				t.Fatalf("idempotent replay = %v, replayed=%v", got, replay.GetReplayed())
			}

			// Reusing idempotency_key with changed step_params returns IDEMPOTENCY_KEY_REUSED.
			changedReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "wallet-transfer-1",
				Steps:          slices.Clone(txReq.Steps),
			}
			changedReq.Steps[4] = &osmiav1.SqlStep{
				Sql:        txReq.Steps[4].Sql,
				StepParams: map[string]*osmiav1.StepRef{"src_balance": refCol(1, "balance"), "dst_balance": refCol(0, "balance")},
			}
			wantError(t, "reused key with changed step_params", cl.executeTx(t, changedReq), connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)

			// read_only = true ExecuteTx supports step_params.
			got, roRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					{Sql: "SELECT balance FROM wallets WHERE id = 1"},
					{Sql: "SELECT id FROM wallets WHERE balance = $b", StepParams: map[string]*osmiav1.StepRef{"b": refCol(0, "balance")}},
				},
			})
			if got.code != 0 || len(roRes.GetResults()[1].GetRows().GetRows()) != 1 || roRes.GetResults()[1].GetRows().GetRows()[0].GetValues()[0].GetInt64Value() != 1 {
				t.Fatalf("read_only step_params = %v, %v", got, roRes)
			}

			// dry_run = true ExecuteTx runs step_params and discards writes.
			got, dryRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				DryRun: true,
				Steps: []*osmiav1.SqlStep{
					{Sql: "DELETE FROM sessions WHERE id <= 2 ORDER BY id LIMIT 2 RETURNING id, user_id, note"},
					{Sql: "INSERT INTO session_audit (id, user_id, note) SELECT u.id, u.user_id, u.note FROM unnest($rows) AS u(id, user_id, note)", StepParams: map[string]*osmiav1.StepRef{"rows": refCols(0, "id", "user_id", "note")}},
				},
			})
			if got.code != 0 || dryRes.GetResults()[1].GetChangedCount() != 2 {
				t.Fatalf("dry_run step_params = %v, %v", got, dryRes)
			}
			if _, auditRows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM session_audit"}); len(auditRows.GetRows()) != 0 {
				t.Fatalf("dry_run leaked audit rows: %v", auditRows)
			}

			// Bounded DELETE fan-out into EMIT (subset 2 cols) and audit INSERT (all 3 cols including Nullable) for 0, 1, N rows.
			for _, tc := range []struct {
				limit int64
				want  uint64
			}{
				{0, 0},
				{1, 1},
				{10, 2},
			} {
				got, fanRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{
						{Sql: "DELETE FROM sessions ORDER BY id LIMIT $n RETURNING id, user_id, note", Params: map[string]*osmiav1.Value{"n": int64Value(tc.limit)}},
						{Sql: "EMIT INTO events (kind, a, b) VALUES ('expired', u.id, u.user_id) FROM unnest($rows) AS u(id, user_id)", StepParams: map[string]*osmiav1.StepRef{"rows": refCols(0, "id", "user_id")}},
						{Sql: "INSERT INTO session_audit (id, user_id, note) SELECT u.id, u.user_id, u.note FROM unnest($rows) AS u(id, user_id, note)", StepParams: map[string]*osmiav1.StepRef{"rows": refCols(0, "id", "user_id", "note")}},
					},
				})
				if got.code != 0 || fanRes.GetResults()[1].GetChangedCount() != tc.want || fanRes.GetResults()[2].GetChangedCount() != tc.want {
					t.Fatalf("DELETE fan-out limit=%d = %v, %v; want changed=%d", tc.limit, got, fanRes, tc.want)
				}
			}

			// Bounded UPDATE ... ORDER BY ... LIMIT $n fan-out into EMIT.
			got, updRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					{Sql: "UPDATE seats SET status = 'TAKEN' WHERE status = 'FREE' ORDER BY id LIMIT $n RETURNING id", Params: map[string]*osmiav1.Value{"n": int64Value(2)}},
					{Sql: "EMIT INTO events (kind, a, b) VALUES ('claimed', u.id, 0) FROM unnest($ids) AS u(id)", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
				},
			})
			if got.code != 0 || updRes.GetResults()[1].GetChangedCount() != 2 {
				t.Fatalf("UPDATE fan-out = %v, %v; want changed=2", got, updRes)
			}

			// 0-row and 2-row INVALID_STATE without leaking cell values.
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{"0 rows", "SELECT id FROM wallets WHERE id = 999"},
				{"2 rows", "SELECT id FROM wallets WHERE balance > 0"},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{
						sqlStep(tc.sql),
						{Sql: "SELECT CAST($x AS INT64)", StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "id")}},
					},
				})
				wantError(t, tc.name, got, connect.CodeFailedPrecondition, "INVALID_STATE", map[string]string{"stepIndex": "1"})
			}

			// Upfront rejection on ExecuteCatalogTxRequest.statements.
			got, _, _ = cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{
				Statements: []*osmiav1.SqlStep{{
					Sql:        "CREATE TABLE nope (id INT64, PRIMARY KEY (id))",
					StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "id")},
				}},
			})
			wantError(t, "ExecuteCatalogTx step_params", got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})
		},
	})
}

// TestStepParamsOnRowErrorSkipAndFlatNull checks cross-step ON ROW ERROR SKIP
// forwarding ([0,2,4] -> [0,1,2]), 1-col Nullable(T) -> flat Array(T) runtime
// NULL rejection, and paginated consumer QueryFingerprint round-trip.
func TestStepParamsOnRowErrorSkipAndFlatNull(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("multi-step ExecuteTx pipeline"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE items (id INT64, tag Nullable(INT64), PRIMARY KEY (id), CHECK (id > 0))"),
				sqlStep("CREATE TABLE copied (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM s (id INT64)"),
				sqlStep("CREATE CONSUMER w ON s"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO items (id, tag) VALUES (10, 100), (20, NULL), (30, 300)"),
			)

			// ON ROW ERROR SKIP forwards accepted [0,2,4] rows with consumer indices [0,1,2].
			rowsParam := arrayValue(
				int64Value(1),
				int64Value(-2),
				int64Value(3),
				int64Value(-4),
				int64Value(5),
			)
			got, skipRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					{Sql: "INSERT INTO items (id) SELECT u.id FROM unnest($rows) AS u(id) ON ROW ERROR SKIP RETURNING id", Params: map[string]*osmiav1.Value{"rows": rowsParam}},
					{Sql: "INSERT INTO copied (id) SELECT u.id FROM unnest($ids) AS u(id) ON ROW ERROR SKIP RETURNING id", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
					{Sql: "EMIT INTO s (id) VALUES (u.id) FROM unnest($ids) AS u(id) ON ROW ERROR SKIP", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
					{Sql: "INSERT INTO dead_letters(w) (id) SELECT u.id FROM unnest($ids) AS u(id) ON ROW ERROR SKIP", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
				},
			})
			if got.code != 0 {
				t.Fatalf("ON ROW ERROR SKIP cross-step = %v", got)
			}
			if gotIdx := skipRes.GetResults()[0].GetReturnedRowIndices(); !slices.Equal(gotIdx, []uint32{0, 2, 4}) {
				t.Errorf("step 0 returned_row_indices = %v, want [0 2 4]", gotIdx)
			}
			if gotIdx := skipRes.GetResults()[1].GetReturnedRowIndices(); !slices.Equal(gotIdx, []uint32{0, 1, 2}) {
				t.Errorf("step 1 returned_row_indices = %v, want [0 1 2]", gotIdx)
			}
			if skipRes.GetResults()[2].GetChangedCount() != 3 || skipRes.GetResults()[3].GetChangedCount() != 3 {
				t.Errorf("step 2/3 changed = %d/%d, want 3/3", skipRes.GetResults()[2].GetChangedCount(), skipRes.GetResults()[3].GetChangedCount())
			}

			// 1-col Nullable(INT64) -> flat Array(INT64): non-null and 0 rows succeed; runtime NULL fails with TYPE_MISMATCH.
			got, _ = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT tag FROM items WHERE tag IS NOT NULL ORDER BY id"),
					{Sql: "SELECT id FROM items WHERE has($tags, tag) ORDER BY id", StepParams: map[string]*osmiav1.StepRef{"tags": refCols(0, "tag")}},
				},
			})
			if got.code != 0 {
				t.Fatalf("non-null Nullable(INT64) -> flat Array(INT64) = %v", got)
			}
			got, _ = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT tag FROM items WHERE id = 999"),
					{Sql: "SELECT id FROM items WHERE has($tags, tag)", StepParams: map[string]*osmiav1.StepRef{"tags": refCols(0, "tag")}},
				},
			})
			if got.code != 0 {
				t.Fatalf("0-row Nullable(INT64) -> flat Array(INT64) = %v", got)
			}
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT tag FROM items WHERE id = 20"),
					{Sql: "SELECT id FROM items WHERE has($tags, tag)", StepParams: map[string]*osmiav1.StepRef{"tags": refCols(0, "tag")}},
				},
			})
			wantError(t, "runtime NULL in flat Array(INT64)", got, connect.CodeInvalidArgument, "TYPE_MISMATCH", map[string]string{"sqlOffset": "31", "stepIndex": "1"})

			// End-to-end RowIndexed ON ROW ERROR SKIP runtime NULL fails the whole
			// step with TYPE_MISMATCH and rowIndex = "1", inserting no rows.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT tag FROM items WHERE id IN (10, 20, 30) ORDER BY id"),
					{
						Sql:        "INSERT INTO copied (id) SELECT u.id FROM unnest($ids) AS u(id) ON ROW ERROR SKIP",
						StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "tag")},
					},
				},
			})
			wantError(t, "RowIndexed ON ROW ERROR SKIP runtime NULL", got, connect.CodeInvalidArgument, "TYPE_MISMATCH", map[string]string{"sqlOffset": "48", "stepIndex": "1", "rowIndex": "1"})
			if _, copiedRows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM copied ORDER BY id"}); len(copiedRows.GetRows()) != 3 {
				t.Errorf("copied row count after RowIndexed runtime NULL = %d, want 3", len(copiedRows.GetRows()))
			}

			// Paginated source on step 0 feeds only each page's rows to step 1.
			got, srcPg1 := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					{Sql: "SELECT id FROM items WHERE id IN (10, 20, 30) ORDER BY id", PageSize: 1},
					{Sql: "SELECT id FROM items WHERE has($ids, id) ORDER BY id", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
				},
			})
			if got.code != 0 || srcPg1.GetResults()[0].GetNextPageToken() == "" {
				t.Fatalf("paginated source page 1 = %v, %v", got, srcPg1)
			}
			if rows := srcPg1.GetResults()[1].GetRows().GetRows(); len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != 10 {
				t.Fatalf("paginated source page 1 consumer rows = %v, want [10]", rows)
			}
			srcTok := srcPg1.GetResults()[0].GetNextPageToken()
			got, srcPg2 := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					{Sql: "SELECT id FROM items WHERE id IN (10, 20, 30) ORDER BY id", PageSize: 1, PageToken: srcTok},
					{Sql: "SELECT id FROM items WHERE has($ids, id) ORDER BY id", StepParams: map[string]*osmiav1.StepRef{"ids": refCols(0, "id")}},
				},
			})
			if got.code != 0 {
				t.Fatalf("paginated source page 2 = %v, %v", got, srcPg2)
			}
			if rows := srcPg2.GetResults()[1].GetRows().GetRows(); len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != 20 {
				t.Fatalf("paginated source page 2 consumer rows = %v, want [20]", rows)
			}

			// Paginated consumer computes QueryFingerprint after step_params merge.
			got, pg1 := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT id FROM items WHERE id = 10"),
					{
						Sql:        "SELECT id FROM items WHERE id >= $min_id ORDER BY id",
						PageSize:   1,
						StepParams: map[string]*osmiav1.StepRef{"min_id": refCol(0, "id")},
					},
				},
			})
			if got.code != 0 || pg1.GetResults()[1].GetNextPageToken() == "" {
				t.Fatalf("paginated consumer page 1 = %v, %v", got, pg1)
			}
			tok := pg1.GetResults()[1].GetNextPageToken()
			got, pg2 := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT id FROM items WHERE id = 10"),
					{
						Sql:        "SELECT id FROM items WHERE id >= $min_id ORDER BY id",
						PageSize:   1,
						PageToken:  tok,
						StepParams: map[string]*osmiav1.StepRef{"min_id": refCol(0, "id")},
					},
				},
			})
			if got.code != 0 || pg2.GetResults()[1].GetRows().GetRows()[0].GetValues()[0].GetInt64Value() != 20 {
				t.Fatalf("paginated consumer page 2 = %v, %v; want id=20", got, pg2)
			}
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				ReadOnly: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("SELECT id FROM items WHERE id = 20"),
					{
						Sql:        "SELECT id FROM items WHERE id >= $min_id ORDER BY id",
						PageSize:   1,
						PageToken:  tok,
						StepParams: map[string]*osmiav1.StepRef{"min_id": refCol(0, "id")},
					},
				},
			})
			wantError(t, "paginated consumer changed step_params invalidates token", got, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{"stepIndex": "1"})
		},
	})
}

// TestStepParamsDeferredAndCommitTx verifies deferred column rejection across
// dry_run = true (stepIndex 0) and dry_run = false (stepIndex 1), pre-commit
// _event_id/_receipt allowance, TransactionRequest.execute rejection, and
// CommitTx.steps commit-local StepRef.step / stepIndex separation.
func TestStepParamsDeferredAndCommitTx(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("deferred checks across ExecuteTx dry_run modes"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM ev (v INT64)"),
				sqlStep("CREATE CONSUMER sub ON ev"),
				sqlStep("CREATE TABLE log (eid UUID, PRIMARY KEY (eid))"),
			)
			// dry_run = true rejects step 0 itself.
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				DryRun: true,
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (v) VALUES (1) RETURNING _seq"),
					{Sql: "SELECT CAST($x AS UINT64)", StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "_seq")}},
				},
			})
			wantError(t, "dry_run deferred at step 0", got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})

			// dry_run = false rejects consuming step 1 for _seq while allowing pre-commit _event_id.
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (v) VALUES (1) RETURNING _seq"),
					{Sql: "SELECT CAST($x AS UINT64)", StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "_seq")}},
				},
			})
			wantError(t, "normal run deferred at step 1", got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"})

			// Call cl.db.ExecuteTx directly because _event_id is a live UUIDv7 that
			// varies across entry-point runs; verify exact equality with the row written to log.
			okRes, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (v) VALUES (1) RETURNING _event_id, _seq"),
					{Sql: "INSERT INTO log (eid) VALUES ($id) RETURNING eid", StepParams: map[string]*osmiav1.StepRef{"id": refCol(0, "_event_id")}},
				},
			})
			if err != nil {
				t.Fatalf("pre-commit _event_id binding = %v", err)
			}
			emittedID := okRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			loggedID := okRes.GetResults()[1].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			if emittedID == "" || emittedID != loggedID || okRes.GetResults()[1].GetChangedCount() != 1 {
				t.Fatalf("pre-commit _event_id mismatch: emitted=%q logged=%q changed=%d", emittedID, loggedID, okRes.GetResults()[1].GetChangedCount())
			}
		},
	})

	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE items (id INT64, v INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE audit (item_id INT64, v INT64, PRIMARY KEY (item_id))"),
		)
		cl.batch(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 10), (2, 20)"))

		// TransactionRequest.execute rejects step_params upfront.
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, &osmiav1.SqlStep{
			Sql:        "SELECT CAST($x AS INT64)",
			StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "id")},
		})
		wantError(t, "TransactionRequest.execute rejects step_params", got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)

		// Intermediate statement followed by 2-step CommitTx.steps uses commit-local StepRef.step = 0.
		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("SELECT id FROM items WHERE id = 2"))
		got, committed := tx.commitWithSteps(t,
			sqlStep("UPDATE items SET v = 99 WHERE id = 1 RETURNING id, v"),
			&osmiav1.SqlStep{
				Sql:        "INSERT INTO audit (item_id, v) VALUES ($id, $v)",
				StepParams: map[string]*osmiav1.StepRef{"id": refCol(0, "id"), "v": refCol(0, "v")},
			},
		)
		if got.code != 0 || len(committed.GetResults()) != 2 || committed.GetResults()[1].GetChangedCount() != 1 {
			t.Fatalf("CommitTx.steps step_params = %v, %v", got, committed)
		}

		// Failure in CommitTx.steps[1] after an intermediate statement reports commit-local stepIndex = 1.
		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("SELECT id FROM items WHERE id = 2"))
		got, _ = tx.commitWithSteps(t,
			sqlStep("SELECT id FROM items WHERE id = 999"),
			&osmiav1.SqlStep{
				Sql:        "SELECT CAST($x AS INT64)",
				StepParams: map[string]*osmiav1.StepRef{"x": refCol(0, "id")},
			},
		)
		wantError(t, "CommitTx.steps[1] INVALID_STATE", got, connect.CodeFailedPrecondition, "INVALID_STATE", map[string]string{"stepIndex": "1"})
	}))
}
