package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func queryOK(t *testing.T, cl *client, sql string) *osmiav1.QueryResponse {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
	if got.code != 0 {
		t.Fatalf("Query %q = %v, want OK", sql, got)
	}
	return res
}

func batchInTenant(t *testing.T, cl *client, tenant string, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tenant), Steps: steps})
	if got.code != 0 {
		t.Fatalf("ExecuteTx(tenant=%q) = %v, want OK", tenant, got)
	}
	return res.GetResults()
}

func countQueue(t *testing.T, cl *client, queue string) int64 {
	t.Helper()
	res := queryOK(t, cl, "SELECT count(*) AS n FROM unsettled_events("+queue+")")
	return res.GetRows()[0].GetValues()[0].GetInt64Value()
}

func countQueueInTenant(t *testing.T, cl *client, tenant, queue string) int64 {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tenant), Sql: "SELECT count(*) AS n FROM unsettled_events(" + queue + ")"})
	if got.code != 0 {
		t.Fatalf("Query unsettled_events(%s) in tenant %s = %v, want OK", queue, tenant, got)
	}
	return res.GetRows()[0].GetValues()[0].GetInt64Value()
}

func TestOnDeleteEmitForegroundCreateAlterAndGates(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	cl := admin

	// Create tenant type, global and tenant-scoped targets, and hooked tables.
	cl.execDDL(t,
		sqlStep("CREATE SCHEMA audit"),
		sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
		sqlStep("CREATE QUEUE g_q (id INT64, note Nullable(STRING))"),
		sqlStep("CREATE STREAM audit.g_s (id INT64, note Nullable(STRING))"),
		sqlStep("CREATE QUEUE t_q (ws ws_id, id INT64) TENANT KEY (ws)"),
		sqlStep(`CREATE TABLE g_items (
			id INT64,
			note Nullable(STRING),
			active BOOL,
			PRIMARY KEY (id),
			ON DELETE EMIT INTO g_q (id, note) VALUES (id, note) ORDERING KEY ('k') HEADERS (MAP['h' => 'v']) WHERE (active),
			ON DELETE named_s EMIT INTO audit.g_s (id, note) VALUES (id, note)
		)`),
		sqlStep(`CREATE TABLE s_items (
			id INT64,
			PRIMARY KEY (id),
			ON DELETE EMIT INTO g_q (id) VALUES (id)
		) SHARED`),
		sqlStep(`CREATE TABLE t_items (
			ws ws_id,
			id INT64,
			PRIMARY KEY (id),
			ON DELETE t_hook EMIT INTO t_q (id) VALUES (id)
		) TENANT KEY (ws)`),
		// Same-tx ADD ON DELETE on a newly created table succeeds immediately.
		sqlStep("CREATE TABLE new_tbl (id INT64, PRIMARY KEY (id))"),
		sqlStep("ALTER TABLE new_tbl ADD ON DELETE h_new EMIT INTO g_q (id) VALUES (id)"),
	)

	// system.on_delete_emits exposes explicit and auto-generated hook names.
	res := queryOK(t, cl, "SELECT schema_name, table_name, hook_name, target_schema, target_name FROM system.on_delete_emits WHERE schema_name = 'public' ORDER BY table_name, hook_name")
	wantRows := []*osmiav1.Row{
		values(stringValue("public"), stringValue("g_items"), stringValue("_g_q_emit"), stringValue("public"), stringValue("g_q")),
		values(stringValue("public"), stringValue("g_items"), stringValue("named_s"), stringValue("audit"), stringValue("g_s")),
		values(stringValue("public"), stringValue("new_tbl"), stringValue("h_new"), stringValue("public"), stringValue("g_q")),
		values(stringValue("public"), stringValue("s_items"), stringValue("_g_q_emit"), stringValue("public"), stringValue("g_q")),
		values(stringValue("public"), stringValue("t_items"), stringValue("t_hook"), stringValue("public"), stringValue("t_q")),
	}
	checkRowSet(t, "system.on_delete_emits", res.GetColumns(), res.GetRows(), []*osmiav1.Column{
		{Name: "schema_name", Type: "STRING"},
		{Name: "table_name", Type: "STRING"},
		{Name: "hook_name", Type: "STRING"},
		{Name: "target_schema", Type: "STRING"},
		{Name: "target_name", Type: "STRING"},
	}, wantRows, true)

	// Immediate ADD ON DELETE on an existing table fails with INVALID_REQUEST.
	cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"},
		sqlStep("ALTER TABLE new_tbl ADD ON DELETE h_late EMIT INTO g_q (id) VALUES (id)"))
	// START JOB DROP ON DELETE fails with INVALID_REQUEST.
	cl.startJobFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"},
		"START JOB ALTER TABLE new_tbl DROP ON DELETE h_new")
	// START JOB ADD ON DELETE stays UNIMPLEMENTED.
	cl.startJobFails(t, failure{code: connect.CodeUnimplemented},
		"START JOB ALTER TABLE new_tbl ADD ON DELETE h_late EMIT INTO g_q (id) VALUES (id)")
	// TTL + ON DELETE combinations stay UNIMPLEMENTED.
	for _, sql := range []string{
		"CREATE TABLE ttl_hook (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO g_q (id) VALUES (id))",
		"CREATE TABLE cttl_hook (id INT64, at TIMESTAMP, note Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id), ON DELETE EMIT INTO g_q (id) VALUES (id))",
		"ALTER TABLE new_tbl SET TTL (NOW())",
	} {
		cl.execDDLFails(t, failure{code: connect.CodeUnimplemented}, sqlStep(sql))
	}
	// DML jobs on hooked tables stay UNIMPLEMENTED.
	cl.execDDL(t, sqlStep("CREATE TABLE g_src (id INT64, note STRING, active BOOL, PRIMARY KEY (id))"))
	for _, sql := range []string{
		"START JOB DELETE FROM g_items WHERE id > 0",
		"START JOB UPDATE g_items SET active = FALSE WHERE id > 0",
		"START JOB INSERT INTO g_items (id, note, active) SELECT id, note, active FROM g_src",
	} {
		cl.startJobFails(t, failure{code: connect.CodeUnimplemented}, sql)
	}

	// Privilege rules: CREATE TABLE / ADD ON DELETE require EMIT on target, while
	// DELETE requires only DELETE on the table (not EMIT on the target).
	noEmitCreator := createRoleWithToken(t, s, admin, "r_no_emit", "tok_no_emit",
		"GRANT CREATE ON SCHEMA public TO r_no_emit",
	)
	noEmitCreator.execDDLFails(t, failure{code: connect.CodePermissionDenied},
		sqlStep("CREATE TABLE denied_tbl (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO g_q (id) VALUES (id))"))

	cl.batch(t, sqlStep("INSERT INTO g_items (id, note, active) VALUES (1, 'ok', TRUE)"))
	deleterOnly := createRoleWithToken(t, s, admin, "r_del_only", "tok_del_only",
		"GRANT DELETE ON TABLE public.g_items TO r_del_only",
	)
	deleterOnly.batch(t, sqlStep("DELETE FROM g_items"))
	if got := countQueue(t, cl, "g_q"); got != 1 {
		t.Errorf("DELETE with DELETE-only role emitted %d events to g_q, want 1", got)
	}

	// EXPLAIN DML on a hooked table succeeds via the Query RPC (uses unrecorded catalog scan).
	for _, q := range []string{
		"EXPLAIN INSERT INTO g_items (id, note, active) VALUES (9, 'n', TRUE)",
		"EXPLAIN UPDATE g_items SET note = 'x' WHERE id = 9",
		"EXPLAIN DELETE FROM g_items WHERE id = 9",
	} {
		queryOK(t, cl, q)
	}
	for _, q := range []string{
		"EXPLAIN INSERT INTO t_items (id) VALUES (20)",
		"EXPLAIN DELETE FROM t_items WHERE id = 20",
	} {
		got, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("ws_id/t1"), Sql: q})
		if got.code != 0 {
			t.Fatalf("Query %q in tenant ws_id/t1 = %v, want OK", q, got)
		}
	}

	// SHARED and TENANT KEY tables actually emit on DELETE.
	cl.batch(t, sqlStep("INSERT INTO s_items (id) VALUES (10)"), sqlStep("DELETE FROM s_items WHERE id = 10"))
	gqRows := queryOK(t, cl, "SELECT id FROM unsettled_events(g_q) ORDER BY _seq").GetRows()
	if len(gqRows) != 2 || gqRows[0].GetValues()[0].GetInt64Value() != 1 || gqRows[1].GetValues()[0].GetInt64Value() != 10 {
		t.Errorf("g_q rows after g_items + s_items DELETE = %v, want [1, 10]", gqRows)
	}
	batchInTenant(t, cl, "ws_id/t1", sqlStep("INSERT INTO t_items (id) VALUES (20)"), sqlStep("DELETE FROM t_items WHERE id = 20"))
	gotTQ, tqRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("ws_id/t1"), Sql: "SELECT ws, id FROM unsettled_events(t_q) ORDER BY _seq"})
	if gotTQ.code != 0 {
		t.Fatalf("Query unsettled_events(t_q) = %v, want OK", gotTQ)
	}
	if rows := tqRes.GetRows(); len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "t1" || rows[0].GetValues()[1].GetInt64Value() != 20 {
		t.Errorf("t_q rows after t_items DELETE = %v, want [(t1, 20)]", rows)
	}

	// Immediate DROP ON DELETE succeeds.
	cl.execDDL(t, sqlStep("ALTER TABLE new_tbl DROP ON DELETE h_new"))
}

func TestOnDeleteEmitForegroundWriteValidation(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
				sqlStep("CREATE STREAM val_s (id INT64, req STRING, v INT64, CONSTRAINT req_ok CHECK (req <> 'bad'))"),
				sqlStep(`CREATE TABLE val_t (
					id INT64,
					req Nullable(STRING),
					v INT64,
					active Nullable(BOOL),
					hdr Nullable(STRING),
					PRIMARY KEY (id),
					ON DELETE h_val EMIT INTO val_s (id, req, v) VALUES (id, req, 100 / v)
						HEADERS (CASE WHEN hdr IS NULL THEN NULL ELSE MAP['k' => hdr] END)
						WHERE (active)
				)`),
				sqlStep("CREATE QUEUE tn_q (ws ws_id, id INT64) TENANT KEY (ws)"),
				sqlStep(`CREATE TABLE tn_t (
					ws ws_id,
					other_ws ws_id,
					id INT64,
					PRIMARY KEY (id),
					ON DELETE h_tn EMIT INTO tn_q (ws, id) VALUES (other_ws, id)
				) TENANT KEY (ws)`),
				sqlStep("CREATE STREAM big_s (pad STRING)"),
			)

			// Build a 64-hook table whose single 1 MiB-ish row exceeds 64 MiB row_delete_writes.
			var hookDefs strings.Builder
			for i := range 64 {
				fmt.Fprintf(&hookDefs, ",\nON DELETE h%d EMIT INTO big_s (pad) VALUES (pad)", i)
			}
			cl.execDDL(t, sqlStep("CREATE TABLE big_t (id INT64, pad STRING, PRIMARY KEY (id)"+hookDefs.String()+")"))

			// WHERE == FALSE / NULL skips validation.
			cl.batch(t,
				sqlStep("INSERT INTO val_t (id, req, v, active, hdr) VALUES (1, NULL, 0, FALSE, NULL)"),
				sqlStep("INSERT INTO val_t (id, req, v, active, hdr) VALUES (2, 'bad', 0, NULL, NULL)"),
			)

			wantHookErr := func(reason string, code connect.Code, extra map[string]string) failure {
				md := map[string]string{
					"objectType": "TABLE",
					"objectName": "public.val_t",
					"onDelete":   "h_val",
					"target":     "public.val_s",
				}
				for k, v := range extra {
					md[k] = v
				}
				return failure{code: code, reason: reason, metadata: md}
			}
			for _, tc := range []struct {
				name   string
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{
					name: "NOT_NULL_VIOLATION on target column",
					sql:  "INSERT INTO val_t (id, req, v, active, hdr) VALUES (10, NULL, 1, TRUE, 'ok')",
					want: wantHookErr("NOT_NULL_VIOLATION", connect.CodeFailedPrecondition, map[string]string{"column": "req"}),
				},
				{
					name: "CHECK_VIOLATION on target constraint",
					sql:  "INSERT INTO val_t (id, req, v, active, hdr) VALUES (10, 'bad', 1, TRUE, 'ok')",
					want: wantHookErr("CHECK_VIOLATION", connect.CodeFailedPrecondition, map[string]string{"constraint": "req_ok"}),
				},
				{
					name: "DIVISION_BY_ZERO in hook value",
					sql:  "INSERT INTO val_t (id, req, v, active, hdr) VALUES (10, 'ok', 0, TRUE, 'ok')",
					want: wantHookErr("DIVISION_BY_ZERO", connect.CodeOutOfRange, nil),
				},
				{
					name: "INVALID_VALUE on NULL HEADERS",
					sql:  "INSERT INTO val_t (id, req, v, active, hdr) VALUES (10, 'ok', 1, TRUE, NULL)",
					want: wantHookErr("INVALID_VALUE", connect.CodeInvalidArgument, nil),
				},
				{
					name:   "1 MiB event cap",
					sql:    "INSERT INTO val_t (id, req, v, active, hdr) VALUES (10, $p1, 1, TRUE, 'ok')",
					params: []*osmiav1.Value{stringValue(strings.Repeat("a", (1<<20)+10))},
					want:   wantHookErr("SIZE_LIMIT_EXCEEDED", connect.CodeResourceExhausted, map[string]string{"limit": "event"}),
				},
				{
					name: "UPDATE validates hooks",
					sql:  "UPDATE val_t SET active = TRUE, v = 1, hdr = 'ok' WHERE id = 1",
					want: wantHookErr("NOT_NULL_VIOLATION", connect.CodeFailedPrecondition, map[string]string{"column": "req"}),
				},
				{
					name: "ON CONFLICT DO UPDATE validates hooks",
					sql:  "INSERT INTO val_t (id, req, v, active, hdr) VALUES (1, 'ok', 1, FALSE, 'ok') ON CONFLICT (id) DO UPDATE SET active = TRUE, v = 1, req = 'bad', hdr = 'ok'",
					want: wantHookErr("CHECK_VIOLATION", connect.CodeFailedPrecondition, map[string]string{"constraint": "req_ok"}),
				},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(tc.sql, tc.params...)}})
				checkFailure(t, tc.name, got, stepFailure(tc.want, 1))
			}

			// Explicit target TENANT KEY mismatch fails with TENANT_MISMATCH.
			gotTenant := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("ws_id/t1"),
				Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO tn_t (other_ws, id) VALUES ('t2', 1)")},
			})
			checkFailure(t, "explicit tenant mismatch", gotTenant, stepFailure(failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, 1))

			// 64 MiB row_delete_writes cap on INSERT and ON ROW ERROR SKIP.
			bigVal := stringValue(strings.Repeat("z", (1<<20)-32))
			r := cl.batch(t, sqlStep("INSERT INTO big_t (id, pad) VALUES (1, $p1), (2, 'small') ON ROW ERROR SKIP", bigVal))[0]
			wantSkipped(t, "row_delete_writes ON ROW ERROR SKIP", r, 1, nil, []string{"0:SIZE_LIMIT_EXCEEDED"})
			if got := r.GetRowErrors()[0].GetMetadata(); got["limit"] != "row_delete_writes" || got["objectType"] != "TABLE" || got["objectName"] != "public.big_t" || got["target"] != "public.big_s" || got["onDelete"] == "" {
				t.Errorf("row_delete_writes metadata = %v", got)
			}

			// Zero events emitted by any validation attempt or skipped row.
			if n := cl.countOf(t, "val_s"); n != 0 {
				t.Errorf("val_s has %d events after write-time validations, want 0", n)
			}
			if n := cl.countOf(t, "big_s"); n != 0 {
				t.Errorf("big_s has %d events after write-time validations, want 0", n)
			}

			// UNIQUE constraint + ON DELETE hook must not crash on INSERT, UPDATE, upsert, or DELETE.
			cl.execDDL(t, sqlStep(`CREATE TABLE uq_t (
				id INT64,
				k STRING,
				req Nullable(STRING),
				PRIMARY KEY (id),
				UNIQUE (k),
				ON DELETE h_uq EMIT INTO val_s (id, req, v) VALUES (id, req, 1)
			)`))
			cl.batch(t,
				sqlStep("INSERT INTO uq_t (id, k, req) VALUES (1, 'k1', 'ok')"),
				sqlStep("UPDATE uq_t SET k = 'k2' WHERE id = 1"),
				sqlStep("INSERT INTO uq_t (id, k, req) VALUES (1, 'k3', 'ok') ON CONFLICT (id) DO UPDATE SET k = 'k3'"),
				sqlStep("DELETE FROM uq_t WHERE id = 1"),
			)
			if n := cl.countOf(t, "val_s"); n != 1 {
				t.Errorf("val_s has %d events after UNIQUE table DELETE, want 1", n)
			}

			// mixedUpsert: AUTO_INCREMENT omitted by INSERT and written by ON CONFLICT DO UPDATE validates hooks.
			cl.execDDL(t, sqlStep(`CREATE TABLE mix_t (
				id INT64,
				n INT64 AUTO_INCREMENT,
				req Nullable(STRING),
				PRIMARY KEY (id),
				ON DELETE h_mix EMIT INTO val_s (id, req, v) VALUES (id, req, 1)
			)`))
			cl.batch(t, sqlStep("INSERT INTO mix_t (id, req) VALUES (1, 'ok')"))
			gotMixFail := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO mix_t (id, req) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET n = 7, req = 'fixed'")},
			})
			checkFailure(t, "mixedUpsert invalid INSERT candidate validates hook", gotMixFail, stepFailure(failure{
				code:   connect.CodeFailedPrecondition,
				reason: "NOT_NULL_VIOLATION",
				metadata: map[string]string{
					"objectType": "TABLE",
					"objectName": "public.mix_t",
					"column":     "req",
					"onDelete":   "h_mix",
					"target":     "public.val_s",
				},
			}, 1))
			cl.batch(t, sqlStep("INSERT INTO mix_t (id, req) VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET n = 7, req = 'fixed'"))
		},
	})
}

func TestOnDeleteEmitForegroundAtomicEmissionAndNonEmittingOps(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("uses Consume to settle a queue delivery for _caused_by and Transaction rollback"),
		config: AllConfigs(),
		send:   BatchOnly("checks atomic foreground emission across transactions"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA drop_ns"),
				sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
				sqlStep("CREATE STREAM order_s (id INT64, tag STRING, def_col STRING DEFAULT 'dval', gen_col STRING AS (tag || '!') STORED)"),
				sqlStep("CREATE QUEUE trigger_q (msg STRING)"),
				sqlStep("CREATE QUEUE small_q (id INT64, pad STRING) WITH (max_size = '1 MiB')"),
				sqlStep("CREATE QUEUE quota_q (ws ws_id, id INT64, pad STRING) TENANT KEY (ws) WITH (max_size_per_tenant = '1 MiB')"),
				sqlStep(`CREATE TABLE items (
					id INT64,
					note STRING,
					PRIMARY KEY (id),
					ON DELETE h1 EMIT INTO order_s (id, tag) VALUES (id, 'first:' || note) ORDERING KEY ('k1') HEADERS (MAP['seq' => '1']),
					ON DELETE h2 EMIT INTO order_s (id, tag) VALUES (id, 'second:' || note) ORDERING KEY ('k2') HEADERS (MAP['seq' => '2'])
				)`),
				sqlStep("CREATE TABLE small_t (id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO small_q (id, pad) VALUES (id, pad))"),
				sqlStep("CREATE TABLE quota_t (ws ws_id, id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO quota_q (id, pad) VALUES (id, pad)) TENANT KEY (ws)"),
				sqlStep("CREATE TABLE drop_ns.dt (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO order_s (id, tag) VALUES (id, 'drop'))"),
			)

			// Seed rows and verify INSERT / UPDATE / ON CONFLICT DO UPDATE emit 0 events.
			cl.batch(t,
				sqlStep("INSERT INTO items (id, note) VALUES (1, 'a'), (2, 'b')"),
				sqlStep("UPDATE items SET note = 'a2' WHERE id = 1"),
				sqlStep("INSERT INTO items (id, note) VALUES (2, 'b2') ON CONFLICT (id) DO UPDATE SET note = 'b2'"),
				sqlStep("INSERT INTO drop_ns.dt (id) VALUES (1)"),
			)
			if n := cl.countOf(t, "order_s"); n != 0 {
				t.Fatalf("order_s has %d events after INSERT/UPDATE/UPSERT, want 0", n)
			}

			// TRUNCATE TABLE, DROP TABLE, DROP SCHEMA CASCADE, and PURGE TENANT emit 0 events.
			cl.batch(t, sqlStep("TRUNCATE TABLE drop_ns.dt"))
			cl.batch(t, sqlStep("INSERT INTO drop_ns.dt (id) VALUES (2)"))
			cl.execDDL(t, sqlStep("DROP SCHEMA drop_ns CASCADE"))
			pad700 := stringValue(strings.Repeat("p", 700<<10))
			batchInTenant(t, cl, "ws_id/t1", sqlStep("INSERT INTO quota_t (id, pad) VALUES (1, $p1)", pad700))
			batchInTenant(t, cl, "ws_id/t1", sqlStep("PURGE TENANT FORCE"))
			if n := cl.countOf(t, "order_s"); n != 0 {
				t.Fatalf("order_s has %d events after TRUNCATE/DROP SCHEMA, want 0", n)
			}
			if n := countQueueInTenant(t, cl, "ws_id/t1", "quota_q"); n != 0 {
				t.Fatalf("quota_q has %d events after PURGE TENANT FORCE, want 0", n)
			}

			// Rolled-back interactive DELETE emits 0 events.
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("DELETE FROM items WHERE id = 1"))
			tx.call(t, "RollbackTx", rollbackMessage)
			if n := cl.countOf(t, "order_s"); n != 0 {
				t.Fatalf("order_s has %d events after rolled-back DELETE, want 0", n)
			}

			// Queue max_size (BUFFER_FULL) and max_size_per_tenant (TENANT_QUOTA_EXCEEDED) fail whole tx.
			cl.batch(t, sqlStep("INSERT INTO small_t (id, pad) VALUES (1, $p1), (2, $p1)", pad700))
			gotFull := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("DELETE FROM small_t ORDER BY id")}})
			checkFailure(t, "BUFFER_FULL on DELETE", gotFull, failure{
				code:     connect.CodeResourceExhausted,
				reason:   "BUFFER_FULL",
				metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.small_q"},
			})
			cl.checkBoth(t, "SELECT id FROM small_t ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)
			if n := countQueue(t, cl, "small_q"); n != 0 {
				t.Fatalf("small_q has %d events after BUFFER_FULL, want 0", n)
			}

			batchInTenant(t, cl, "ws_id/t1", sqlStep("INSERT INTO quota_t (id, pad) VALUES (1, $p1), (2, $p1)", pad700))
			gotQuota := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("ws_id/t1"),
				Steps:  []*osmiav1.SqlStep{sqlStep("DELETE FROM quota_t ORDER BY id")},
			})
			checkFailure(t, "TENANT_QUOTA_EXCEEDED on DELETE", gotQuota, failure{
				code:     connect.CodeResourceExhausted,
				reason:   "TENANT_QUOTA_EXCEEDED",
				metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.quota_q"},
			})
			if n := countQueueInTenant(t, cl, "ws_id/t1", "quota_q"); n != 0 {
				t.Fatalf("quota_q has %d events after TENANT_QUOTA_EXCEEDED, want 0", n)
			}

			// Foreground DELETE in same tx as ACK carries _caused_by and emits in declaration order per row.
			cl.batch(t, sqlStep("EMIT INTO trigger_q (msg) VALUES ('go')"))
			cs := cl.consume(t, "public.trigger_q")
			cs.awaitSubscribed(t)
			cs.credit(t, 1)
			deliv := cs.next(t)
			causeID := deliv.GetEventId()
			cl.batch(t,
				sqlStep("ACK ON trigger_q ($p1)", stringValue(deliv.GetReceipt())),
				sqlStep("DELETE FROM items ORDER BY id"),
			)
			cs.close(t)

			res := queryOK(t, cl, "SELECT id, tag, def_col, gen_col, _ordering_key, _headers, _caused_by FROM order_s ORDER BY _seq")
			if len(res.GetRows()) != 4 {
				t.Fatalf("order_s has %d rows, want 4", len(res.GetRows()))
			}
			wantEvents := []struct {
				id  int64
				tag string
				ord string
				seq string
			}{
				{1, "first:a2", "k1", "1"},
				{1, "second:a2", "k2", "2"},
				{2, "first:b2", "k1", "1"},
				{2, "second:b2", "k2", "2"},
			}
			for i, we := range wantEvents {
				row := res.GetRows()[i].GetValues()
				if row[0].GetInt64Value() != we.id || row[1].GetStringValue() != we.tag {
					t.Errorf("row %d = (%v, %v), want (%d, %q)", i, row[0], row[1], we.id, we.tag)
				}
				if gotDef := row[2].GetStringValue(); gotDef != "dval" {
					t.Errorf("row %d def_col = %q, want %q", i, gotDef, "dval")
				}
				if gotGen, wantGen := row[3].GetStringValue(), we.tag+"!"; gotGen != wantGen {
					t.Errorf("row %d gen_col = %q, want %q", i, gotGen, wantGen)
				}
				if gotOrd := row[4].GetStringValue(); gotOrd != we.ord {
					t.Errorf("row %d _ordering_key = %q, want %q", i, gotOrd, we.ord)
				}
				hdrs := row[5].GetMapValue().GetEntries()
				if len(hdrs) != 1 || hdrs[0].GetKey().GetStringValue() != "seq" || hdrs[0].GetValue().GetStringValue() != we.seq {
					t.Errorf("row %d _headers = %v, want [seq => %s]", i, hdrs, we.seq)
				}
				caused := row[6].GetArrayValue().GetValues()
				if len(caused) != 1 || caused[0].GetUuidValue() != causeID {
					t.Errorf("row %d _caused_by = %v, want [%s]", i, caused, causeID)
				}
			}
		},
	})
}

func TestOnDeleteEmitForegroundHookSetConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("tests interactive Transaction commit conflict and controlled batch hold point"),
		config: AllConfigs(),
		send:   BatchOnly("exercises both interactive and one-shot conflict paths"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			setup := func() {
				cl.execDDL(t,
					sqlStep("CREATE QUEUE cq (id INT64, tag Nullable(STRING))"),
					sqlStep("CREATE TABLE hook_t (id INT64, note STRING, PRIMARY KEY (id), ON DELETE h EMIT INTO cq (id) VALUES (id))"),
				)
				cl.batch(t, sqlStep("INSERT INTO hook_t (id, note) VALUES (1, 'old')"))
			}
			teardown := func() {
				cl.execDDL(t, sqlStep("DROP TABLE hook_t"), sqlStep("DROP QUEUE cq"))
			}

			// Interactive: DELETE -> INSERT same PK + concurrent DROP ON DELETE => TX_CONFLICT.
			setup()
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("DELETE FROM hook_t WHERE id = 1"))
			tx.run(t, sqlStep("INSERT INTO hook_t (id, note) VALUES (1, 'new')"))
			cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"))
			checkFailure(t, "interactive DELETE->INSERT across DROP ON DELETE", tx.commit(t), failure{
				code:     connect.CodeAborted,
				reason:   "TX_CONFLICT",
				metadata: map[string]string{"objectType": "TABLE", "objectName": "public.hook_t"},
			})
			if n := countQueue(t, cl, "cq"); n != 0 {
				t.Errorf("cq has %d events after TX_CONFLICT, want 0", n)
			}
			teardown()

			// Interactive: DELETE across target SET DEFAULT on omitted nullable column => TX_CONFLICT (never commits NULL).
			setup()
			txDef := cl.begin(t, &osmiav1.BeginTx{})
			txDef.run(t, sqlStep("DELETE FROM hook_t WHERE id = 1"))
			cl.execDDL(t, sqlStep("ALTER QUEUE cq ALTER COLUMN tag SET DEFAULT 'v2'"))
			checkFailure(t, "interactive DELETE across target SET DEFAULT", txDef.commit(t), failure{
				code:     connect.CodeAborted,
				reason:   "TX_CONFLICT",
				metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.cq"},
			})
			if n := countQueue(t, cl, "cq"); n != 0 {
				t.Errorf("cq has %d events after SET DEFAULT TX_CONFLICT, want 0", n)
			}
			teardown()

			// Interactive: DELETE of an existing row across DROP ON DELETE + DROP QUEUE => OBJECT_NOT_FOUND (WroteStream precondition).
			setup()
			txDelDrop := cl.begin(t, &osmiav1.BeginTx{})
			txDelDrop.run(t, sqlStep("DELETE FROM hook_t WHERE id = 1"))
			cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"), sqlStep("DROP QUEUE cq"))
			checkFailure(t, "interactive DELETE across DROP ON DELETE + DROP QUEUE", txDelDrop.commit(t), failure{
				code:     connect.CodeNotFound,
				reason:   "OBJECT_NOT_FOUND",
				metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.cq"},
			})
			cl.execDDL(t, sqlStep("DROP TABLE hook_t"))

			// Interactive: non-deleting INSERT, UPDATE, and 0-row DELETE succeed across DROP ON DELETE + DROP QUEUE.
			for _, tc := range []struct {
				name  string
				steps []string
			}{
				{"INSERT", []string{"INSERT INTO hook_t (id, note) VALUES (2, 'add')"}},
				{"UPDATE", []string{"UPDATE hook_t SET note = 'upd' WHERE id = 1"}},
				{"0-row DELETE + INSERT", []string{"DELETE FROM hook_t WHERE id = 999", "INSERT INTO hook_t (id, note) VALUES (3, 'x')"}},
			} {
				setup()
				txOK := cl.begin(t, &osmiav1.BeginTx{})
				for _, s := range tc.steps {
					txOK.run(t, sqlStep(s))
				}
				cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"), sqlStep("DROP QUEUE cq"))
				if gotOK := txOK.commit(t); gotOK.code != 0 {
					t.Errorf("interactive %s across DROP ON DELETE + DROP QUEUE = %v, want commit", tc.name, gotOK)
				}
				cl.execDDL(t, sqlStep("DROP TABLE hook_t"))
			}

			// Interactive: non-deleting INSERT succeeds across DROP ON DELETE + ALTER QUEUE SET DEFAULT.
			setup()
			txInsDef := cl.begin(t, &osmiav1.BeginTx{})
			txInsDef.run(t, sqlStep("INSERT INTO hook_t (id, note) VALUES (2, 'add')"))
			cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"), sqlStep("ALTER QUEUE cq ALTER COLUMN tag SET DEFAULT 'v2'"))
			if gotOK := txInsDef.commit(t); gotOK.code != 0 {
				t.Errorf("interactive INSERT across DROP ON DELETE + SET DEFAULT = %v, want commit", gotOK)
			}
			teardown()

			// One-shot ExecuteTx: DELETE -> INSERT same PK + concurrent DROP ON DELETE retries cleanly.
			setup()
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch(
				"DELETE FROM hook_t WHERE id = 1",
				"INSERT INTO hook_t (id, note) VALUES (1, 'retried')",
			), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"))
			})
			if got.code != 0 {
				t.Fatalf("one-shot DELETE->INSERT across DROP ON DELETE = %v, want clean retry", got)
			}
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("conflicts = %v, want 1", after.conflicts-before.conflicts)
			}
			if n := countQueue(t, cl, "cq"); n != 0 {
				t.Errorf("cq has %d events after retried DELETE->INSERT, want 0", n)
			}
			teardown()

			// Non-deleting INSERT/UPDATE across DROP ON DELETE succeeds with 0 conflicts.
			setup()
			before = batchTxCounts(t, s)
			got, _ = heldBatch(t, cl, control, sqlBatch(
				"INSERT INTO hook_t (id, note) VALUES (2, 'add')",
				"UPDATE hook_t SET note = 'upd' WHERE id = 1",
			), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE hook_t DROP ON DELETE h"))
			})
			if got.code != 0 {
				t.Fatalf("non-deleting INSERT/UPDATE across DROP ON DELETE = %v, want commit", got)
			}
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("non-deleting conflicts = %v, want 0", after.conflicts-before.conflicts)
			}
			teardown()

			// Interactive: INSERT, UPDATE, and 0-row DELETE succeed across DROP ON DELETE
			// followed by dropping hook-only columns, hook cast types, or target types;
			// a row-removing DELETE conflicts on hook-only columns or target defaults.
			setupRich := func() {
				cl.execDDL(t,
					sqlStep("CREATE TYPE hook_ty AS INT64"),
					sqlStep("CREATE TYPE tgt_ty AS INT64"),
					sqlStep("CREATE TABLE other_t (id INT64, PRIMARY KEY (id))"),
					sqlStep("CREATE QUEUE rq (id INT64, note Nullable(STRING), tag Nullable(STRING), g tgt_ty DEFAULT CAST(1 AS tgt_ty))"),
					sqlStep("CREATE TABLE rt (id INT64, note Nullable(STRING), extra STRING, PRIMARY KEY (id), ON DELETE h EMIT INTO rq (id, note) VALUES (id, note) WHERE (CAST(1 AS hook_ty) = CAST(1 AS hook_ty)))"),
				)
				cl.batch(t, sqlStep("INSERT INTO rt (id, note, extra) VALUES (1, 'a', 'e')"))
			}
			teardownRich := func(droppedQueue, droppedHookTy, droppedTgtTy bool) {
				var st []*osmiav1.SqlStep
				st = append(st, sqlStep("DROP TABLE rt"), sqlStep("DROP TABLE other_t"))
				if !droppedQueue {
					st = append(st, sqlStep("DROP QUEUE rq"))
				}
				if !droppedHookTy {
					st = append(st, sqlStep("DROP TYPE hook_ty"))
				}
				if !droppedTgtTy {
					st = append(st, sqlStep("DROP TYPE tgt_ty"))
				}
				cl.execDDL(t, st...)
			}
			for _, tc := range []struct {
				name          string
				body          []string
				ddl           []string
				droppedQueue  bool
				droppedHookTy bool
				droppedTgtTy  bool
			}{
				{
					name: "INSERT/drop hook-only col",
					body: []string{"INSERT INTO rt (id, extra) VALUES (2, 'b')"},
					ddl:  []string{"ALTER TABLE rt DROP ON DELETE h", "ALTER TABLE rt DROP COLUMN note"},
				},
				{
					name: "UPDATE/drop hook-only col",
					body: []string{"UPDATE rt SET extra = 'z' WHERE id = 1"},
					ddl:  []string{"ALTER TABLE rt DROP ON DELETE h", "ALTER TABLE rt DROP COLUMN note"},
				},
				{
					name: "0-row DELETE/drop hook-only col",
					body: []string{"DELETE FROM rt WHERE id = 99", "INSERT INTO other_t (id) VALUES (1)"},
					ddl:  []string{"ALTER TABLE rt DROP ON DELETE h", "ALTER TABLE rt DROP COLUMN note"},
				},
				{
					name:          "INSERT/drop hook cast type",
					body:          []string{"INSERT INTO rt (id, extra) VALUES (2, 'b')"},
					ddl:           []string{"ALTER TABLE rt DROP ON DELETE h", "DROP TYPE hook_ty"},
					droppedHookTy: true,
				},
				{
					name:          "UPDATE/drop hook cast type",
					body:          []string{"UPDATE rt SET extra = 'z' WHERE id = 1"},
					ddl:           []string{"ALTER TABLE rt DROP ON DELETE h", "DROP TYPE hook_ty"},
					droppedHookTy: true,
				},
				{
					name:          "0-row DELETE/drop hook cast type",
					body:          []string{"DELETE FROM rt WHERE id = 99", "INSERT INTO other_t (id) VALUES (1)"},
					ddl:           []string{"ALTER TABLE rt DROP ON DELETE h", "DROP TYPE hook_ty"},
					droppedHookTy: true,
				},
				{
					name:         "INSERT/drop target col type",
					body:         []string{"INSERT INTO rt (id, extra) VALUES (2, 'b')"},
					ddl:          []string{"ALTER TABLE rt DROP ON DELETE h", "DROP QUEUE rq", "DROP TYPE tgt_ty"},
					droppedQueue: true,
					droppedTgtTy: true,
				},
				{
					name:         "UPDATE/drop target col type",
					body:         []string{"UPDATE rt SET extra = 'z' WHERE id = 1"},
					ddl:          []string{"ALTER TABLE rt DROP ON DELETE h", "DROP QUEUE rq", "DROP TYPE tgt_ty"},
					droppedQueue: true,
					droppedTgtTy: true,
				},
				{
					name:         "0-row DELETE/drop target col type",
					body:         []string{"DELETE FROM rt WHERE id = 99", "INSERT INTO other_t (id) VALUES (1)"},
					ddl:          []string{"ALTER TABLE rt DROP ON DELETE h", "DROP QUEUE rq", "DROP TYPE tgt_ty"},
					droppedQueue: true,
					droppedTgtTy: true,
				},
			} {
				setupRich()
				txOK := cl.begin(t, &osmiav1.BeginTx{})
				for _, b := range tc.body {
					txOK.run(t, sqlStep(b))
				}
				var ddlSteps []*osmiav1.SqlStep
				for _, d := range tc.ddl {
					ddlSteps = append(ddlSteps, sqlStep(d))
				}
				cl.execDDL(t, ddlSteps...)
				if gotOK := txOK.commit(t); gotOK.code != 0 {
					t.Errorf("interactive %s = %v, want commit", tc.name, gotOK)
				}
				teardownRich(tc.droppedQueue, tc.droppedHookTy, tc.droppedTgtTy)
			}

			for _, tc := range []struct {
				name       string
				ddl        []string
				wantObject string
			}{
				{
					name:       "DELETE across drop hook + drop hook-only col",
					ddl:        []string{"ALTER TABLE rt DROP ON DELETE h", "ALTER TABLE rt DROP COLUMN note"},
					wantObject: "public.rt",
				},
				{
					name:       "DELETE across target SET DEFAULT",
					ddl:        []string{"ALTER QUEUE rq ALTER COLUMN tag SET DEFAULT 'v2'"},
					wantObject: "public.rq",
				},
			} {
				setupRich()
				txC := cl.begin(t, &osmiav1.BeginTx{})
				txC.run(t, sqlStep("DELETE FROM rt WHERE id = 1"))
				var ddlSteps []*osmiav1.SqlStep
				for _, d := range tc.ddl {
					ddlSteps = append(ddlSteps, sqlStep(d))
				}
				cl.execDDL(t, ddlSteps...)
				wantType := "TABLE"
				if tc.wantObject == "public.rq" {
					wantType = "QUEUE"
				}
				checkFailure(t, "interactive "+tc.name, txC.commit(t), failure{
					code:     connect.CodeAborted,
					reason:   "TX_CONFLICT",
					metadata: map[string]string{"objectType": wantType, "objectName": tc.wantObject},
				})
				teardownRich(false, false, false)
			}
		},
	})
}
