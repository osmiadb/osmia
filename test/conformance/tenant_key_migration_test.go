package conformance

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

const (
	migrationUpsertNotesNewSQL = `INSERT INTO notes_new (workspace_id, id, body, sync_version, deleted)
		VALUES ($workspace_id, $id, $body, $sync_version, $deleted)
		ON CONFLICT (id) DO UPDATE
		SET body = excluded.body, sync_version = excluded.sync_version, deleted = excluded.deleted
		WHERE notes_new.sync_version < excluded.sync_version`

	migrationRevokeMigratorWriteSQL = "REVOKE INSERT, UPDATE ON TABLE notes_new FROM notes_migrator"
)

type migrationNoteRow struct {
	id          string
	workspaceID string
	body        string
}

// TestTenantKeyMigrationEndToEnd exercises the 5-step cross-shard TENANT KEY
// migration procedure (sender QUEUE + sync_version + logical-delete deleted +
// two-way after_stamp + dedicated notes_migrator role GRANT/REVOKE) on an
// authenticated server over gRPC in both --in-memory and disk modes, and
// checks three invariants with positive and negative controls:
//  1. No lost update under stale worker replay.
//  2. No resurrected deleted or moved row under delayed worker replay.
//  3. Post-cutover delayed worker blocked with PERMISSION_DENIED after REVOKE.
func TestTenantKeyMigrationEndToEnd(t *testing.T) {
	parallel(t)
	for _, tc := range []struct {
		name     string
		inMemory bool
	}{
		{name: "in-memory", inMemory: true},
		{name: "disk", inMemory: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runTenantKeyMigration(t, tc.inMemory)
		})
	}
}

func runTenantKeyMigration(t *testing.T, inMemory bool) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	args := []string{"--data-dir", dir, "--listen", listenAnyPort, "--auth"}
	if inMemory {
		args = append(args, "--in-memory")
	}
	s := &osmiaServer{p: startOsmia(t, args, nil)}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatalf("read admin-token: %v", err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	appTok, appHex := makeBearerToken(t)
	migratorTok, migratorHex := makeBearerToken(t)

	const (
		idUpdate = "01950000-0000-7000-8000-000000000001"
		idDelete = "01950000-0000-7000-8000-000000000002"
		idMove   = "01950000-0000-7000-8000-000000000003"
		idChunk1 = "01950000-0000-7000-8000-000000000004"
		idChunk2 = "01950000-0000-7000-8000-000000000005"
		idStep2  = "01950000-0000-7000-8000-000000000006"
		idStep3  = "01950000-0000-7000-8000-000000000007"
		idInv1   = "01950000-0000-7000-8000-000000000008"
		idInv2   = "01950000-0000-7000-8000-000000000009"
		idInv3   = "01950000-0000-7000-8000-000000000010"
		splitID  = "01950000-0000-7000-8000-000000000005"
	)

	wsTenant := func(ws string) *osmiav1.TenantKey {
		return typedTenantKey("workspace_id", ws)
	}

	// Pre-migration schema, legacy data, and application role.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE notes (id UUID DEFAULT uuidv7(), workspace_id STRING, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE ROLE notes_app"),
			sqlStep("GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE notes TO notes_app"),
			sqlStep("CREATE TOKEN notes_app_token SET role = 'notes_app', sha256 = '" + appHex + "'"),
		},
	}); err != nil {
		t.Fatalf("pre-migration catalog setup: %v", err)
	}
	app := newBearerClient(t, s, appTok)

	for _, r := range []migrationNoteRow{
		{id: idUpdate, workspaceID: "ws-a", body: "initial-update"},
		{id: idDelete, workspaceID: "ws-a", body: "initial-delete"},
		{id: idMove, workspaceID: "ws-a", body: "initial-move"},
		{id: idChunk1, workspaceID: "ws-c", body: "chunk1"},
		{id: idChunk2, workspaceID: "ws-b", body: "chunk2"},
		{id: idInv1, workspaceID: "ws-c", body: "inv1-initial"},
		{id: idInv2, workspaceID: "ws-a", body: "inv2-before-move"},
		{id: idInv3, workspaceID: "ws-a", body: "inv3-initial"},
	} {
		mustExecOK(t, app, "seed legacy note "+r.id, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{
				Sql: "INSERT INTO notes (id, workspace_id, body) VALUES ($id, $workspace_id, $body)",
				Params: map[string]*osmiav1.Value{
					"id":           uuidValue(r.id),
					"workspace_id": stringValue(r.workspaceID),
					"body":         stringValue(r.body),
				},
			}},
		})
	}

	// Step 1: DDL, queue delivery limits, dedicated notes_migrator role with the
	// exact four required GRANTs, application grants for Step 2, and initial row.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("ALTER TABLE notes ADD COLUMN sync_version INT64 DEFAULT 1"),
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS workspace_id AS STRING"),
			sqlStep("CREATE TABLE notes_new (id UUID DEFAULT uuidv7(), workspace_id workspace_id, body STRING, sync_version INT64 DEFAULT 0, deleted BOOL DEFAULT FALSE, PRIMARY KEY (id)) TENANT KEY (workspace_id)"),
			sqlStep("CREATE QUEUE notes_sync (workspace_id workspace_id, id UUID, sync_version INT64) SET max_delivering = 1000, max_defer = 1000"),
			sqlStep("CREATE TABLE notes_move_state (id INT64, moved BOOL, PRIMARY KEY (id))"),
			sqlStep("CREATE ROLE notes_migrator"),
			sqlStep("GRANT SELECT ON TABLE notes TO notes_migrator"),
			sqlStep("GRANT CONSUME ON QUEUE notes_sync TO notes_migrator"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE workspace_id TO notes_migrator"),
			sqlStep("GRANT SELECT, INSERT, UPDATE ON TABLE notes_new TO notes_migrator"),
			sqlStep("CREATE TOKEN notes_migrator_token SET role = 'notes_migrator', sha256 = '" + migratorHex + "'"),
			sqlStep("GRANT SELECT ON TABLE notes_move_state TO notes_app"),
			sqlStep("GRANT EMIT ON QUEUE notes_sync TO notes_app"),
		},
	}); err != nil {
		t.Fatalf("step 1 ExecuteCatalogTx: %v", err)
	}
	migrator := newBearerClient(t, s, migratorTok)

	mustExecOK(t, admin, "step 1 seed notes_move_state", &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO notes_move_state (id, moved) VALUES (1, FALSE)")},
	})

	dualInsert := func(label, id, ws, body string) outcome {
		t.Helper()
		return app.executeTx(t, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{
				{Sql: "SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE", Assert: matchedEq(1)},
				{
					Sql: "INSERT INTO notes (id, workspace_id, body, sync_version) VALUES ($id, $workspace_id, $body, 1)",
					Params: map[string]*osmiav1.Value{
						"id":           uuidValue(id),
						"workspace_id": stringValue(ws),
						"body":         stringValue(body),
					},
				},
				{
					Sql: "EMIT INTO notes_sync (workspace_id, id, sync_version) VALUES (CAST($workspace_id AS workspace_id), $id, 1)",
					Params: map[string]*osmiav1.Value{
						"workspace_id": stringValue(ws),
						"id":           uuidValue(id),
					},
				},
			},
		})
	}

	dualUpdate := func(label, id, newWS, newBody string) {
		t.Helper()
		mustExecOK(t, app, label, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{
				{Sql: "SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE", Assert: matchedEq(1)},
				{
					Sql: `EMIT INTO notes_sync (workspace_id, id, sync_version)
						VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version + 1)
						FROM notes AS n
						WHERE n.id = $id AND n.workspace_id <> $workspace_id`,
					Params: map[string]*osmiav1.Value{
						"id":           uuidValue(id),
						"workspace_id": stringValue(newWS),
					},
				},
				{
					Sql: "UPDATE notes SET workspace_id = $workspace_id, body = $body, sync_version = sync_version + 1 WHERE id = $id",
					Params: map[string]*osmiav1.Value{
						"id":           uuidValue(id),
						"workspace_id": stringValue(newWS),
						"body":         stringValue(newBody),
					},
					Assert: changedEq(1),
				},
				{
					Sql: `EMIT INTO notes_sync (workspace_id, id, sync_version)
						VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version)
						FROM notes AS n
						WHERE n.id = $id`,
					Params: map[string]*osmiav1.Value{
						"id": uuidValue(id),
					},
				},
			},
		})
	}

	dualDelete := func(label, id string) {
		t.Helper()
		mustExecOK(t, app, label, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{
				{Sql: "SELECT id FROM notes_move_state WHERE id = 1 AND moved = FALSE", Assert: matchedEq(1)},
				{
					Sql: `EMIT INTO notes_sync (workspace_id, id, sync_version)
						VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version + 1)
						FROM notes AS n
						WHERE n.id = $id`,
					Params: map[string]*osmiav1.Value{
						"id": uuidValue(id),
					},
				},
				{
					Sql:    "DELETE FROM notes WHERE id = $id",
					Params: map[string]*osmiav1.Value{"id": uuidValue(id)},
					Assert: changedEq(1),
				},
			},
		})
	}

	upsertNotesNew := func(cl *client, ws, id, body string, version int64, deleted bool, afterStamp string) (outcome, *osmiav1.ExecuteTxResponse) {
		t.Helper()
		return cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
			Tenant:     wsTenant(ws),
			AfterStamp: afterStamp,
			Steps: []*osmiav1.SqlStep{{
				Sql: migrationUpsertNotesNewSQL,
				Params: map[string]*osmiav1.Value{
					"workspace_id": stringValue(ws),
					"id":           uuidValue(id),
					"body":         stringValue(body),
					"sync_version": int64Value(version),
					"deleted":      boolValue(deleted),
				},
			}},
		})
	}

	mustUpsertChanged := func(label string, cl *client, ws, id, body string, version int64, deleted bool, afterStamp string, wantChanged uint64) string {
		t.Helper()
		got, res := upsertNotesNew(cl, ws, id, body, version, deleted, afterStamp)
		if got.code != 0 || len(res.GetResults()) != 1 {
			t.Fatalf("%s: upsert = (%+v, %+v), want commit", label, got, res)
		}
		if gotChanged := res.GetResults()[0].GetChangedCount(); gotChanged != wantChanged {
			t.Fatalf("%s: changed_count = %d, want %d", label, gotChanged, wantChanged)
		}
		return res.GetStamp()
	}

	// Step 2: Dual-recording INSERT, UPDATE, cross-tenant move, and DELETE.
	if got := dualInsert("step 2 insert", idStep2, "ws-a", "inserted-step2"); got.code != 0 {
		t.Fatalf("step 2 dualInsert = %+v, want commit", got)
	}
	dualUpdate("step 2 same-tenant update", idUpdate, "ws-a", "updated-step2")
	dualUpdate("step 2 cross-tenant move", idMove, "ws-b", "moved-to-ws-b")
	dualDelete("step 2 delete", idDelete)

	// Prepare rows for Invariants 1 and 2 via Step 2 dual-recording so notes
	// reflects the latest state (idInv1 v=2 in ws-c; idInv2 v=3 in ws-b).
	dualUpdate("step 2 inv1 v2", idInv1, "ws-c", "inv1-v2")
	dualUpdate("step 2 inv2 v2", idInv2, "ws-a", "inv2-v2")
	dualUpdate("step 2 inv2 move to ws-b v3", idInv2, "ws-b", "inv2-moved")

	// Forced replay checks for Invariants 1 and 2 run before the worker drains
	// notes_sync, using the exact notes_migrator role and conditional upsert.
	// Invariant 1: No lost update under backfill/real-time overtake & duplicate replay.
	mustUpsertChanged("inv1 apply v1", migrator, "ws-c", idInv1, "inv1-v1", 1, false, "", 1)
	mustUpsertChanged("inv1 apply v2 (positive control)", migrator, "ws-c", idInv1, "inv1-v2", 2, false, "", 1)
	mustUpsertChanged("inv1 stale replay v1", migrator, "ws-c", idInv1, "inv1-stale-v1", 1, false, "", 0)
	inv1Got, inv1Res := migrator.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-c"),
		Sql:    "SELECT body, sync_version, deleted FROM notes_new WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv1)},
	})
	if inv1Got.code != 0 || len(inv1Res.GetRows()) != 1 {
		t.Fatalf("inv1 read = (%+v, %+v)", inv1Got, inv1Res)
	}
	inv1Vals := inv1Res.GetRows()[0].GetValues()
	if inv1Vals[0].GetStringValue() != "inv1-v2" || inv1Vals[1].GetInt64Value() != 2 || inv1Vals[2].GetBoolValue() {
		t.Fatalf("inv1 retained = %+v, want (inv1-v2, 2, false)", inv1Vals)
	}

	// Invariant 2: No resurrected deleted/moved row under delayed worker replay.
	mustUpsertChanged("inv2 ws-a v2", migrator, "ws-a", idInv2, "inv2-v2", 2, false, "", 1)
	mustUpsertChanged("inv2 ws-a tombstone v3 (positive control)", migrator, "ws-a", idInv2, "", 3, true, "", 1)
	mustUpsertChanged("inv2 ws-b moved v3", migrator, "ws-b", idInv2, "inv2-moved", 3, false, "", 1)
	mustUpsertChanged("inv2 stale replay ws-a v2", migrator, "ws-a", idInv2, "inv2-stale-resurrect", 2, false, "", 0)
	inv2VisGot, inv2VisRes := migrator.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-a"),
		Sql:    "SELECT id FROM notes_new WHERE id = $id AND deleted = FALSE",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv2)},
	})
	if inv2VisGot.code != 0 || len(inv2VisRes.GetRows()) != 0 {
		t.Fatalf("inv2 ws-a active rows = (%+v, %+v), want 0", inv2VisGot, inv2VisRes)
	}
	inv2TombGot, inv2TombRes := migrator.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-a"),
		Sql:    "SELECT sync_version, deleted FROM notes_new WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv2)},
	})
	if inv2TombGot.code != 0 || len(inv2TombRes.GetRows()) != 1 ||
		inv2TombRes.GetRows()[0].GetValues()[0].GetInt64Value() != 3 ||
		!inv2TombRes.GetRows()[0].GetValues()[1].GetBoolValue() {
		t.Fatalf("inv2 ws-a tombstone = (%+v, %+v), want (3, true)", inv2TombGot, inv2TombRes)
	}
	inv2MovedGot, inv2MovedRes := migrator.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-b"),
		Sql:    "SELECT body, sync_version, deleted FROM notes_new WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv2)},
	})
	if inv2MovedGot.code != 0 || len(inv2MovedRes.GetRows()) != 1 ||
		inv2MovedRes.GetRows()[0].GetValues()[0].GetStringValue() != "inv2-moved" ||
		inv2MovedRes.GetRows()[0].GetValues()[1].GetInt64Value() != 3 ||
		inv2MovedRes.GetRows()[0].GetValues()[2].GetBoolValue() {
		t.Fatalf("inv2 ws-b moved row = (%+v, %+v), want (inv2-moved, 3, false)", inv2MovedGot, inv2MovedRes)
	}

	// Step 3: Multi-chunk PK backfill interleaved with a real-time Step 2 write.
	mustExecOK(t, admin, "step 3 backfill chunk 1", &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{
			Sql: `EMIT INTO notes_sync (workspace_id, id, sync_version)
				VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version)
				FROM notes AS n
				WHERE n.id >= $from_id AND n.id < $to_id
				ORDER BY n.id`,
			Params: map[string]*osmiav1.Value{
				"from_id": uuidValue(idUpdate),
				"to_id":   uuidValue(splitID),
			},
		}},
	})
	if got := dualInsert("step 3 interleaved insert", idStep3, "ws-b", "inserted-step3"); got.code != 0 {
		t.Fatalf("step 3 interleaved dualInsert = %+v, want commit", got)
	}
	mustExecOK(t, admin, "step 3 backfill final chunk", &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{
			Sql: `EMIT INTO notes_sync (workspace_id, id, sync_version)
				VALUES (CAST(n.workspace_id AS workspace_id), n.id, n.sync_version)
				FROM notes AS n
				WHERE n.id >= $from_id
				ORDER BY n.id`,
			Params: map[string]*osmiav1.Value{
				"from_id": uuidValue(splitID),
			},
		}},
	})

	// Run the notes_migrator worker over gRPC Consume until notes_sync drains.
	worker := migrator.consume(t, "notes_sync")
	worker.awaitSubscribed(t)
	delivered := 0
	for {
		uGot, uRes := admin.query(t, &osmiav1.QueryRequest{
			Sql: "SELECT _event_id FROM unsettled_events(notes_sync) LIMIT 1",
		})
		if uGot.code != 0 {
			t.Fatalf("check unsettled_events(notes_sync): %+v", uGot)
		}
		if len(uRes.GetRows()) == 0 {
			break
		}
		worker.credit(t, 1)
		msg := worker.next(t)
		delivered++
		vals := msg.GetValues()
		if len(vals) != 3 {
			t.Fatalf("notes_sync delivery values len = %d, want 3", len(vals))
		}
		deliveryWS := vals[0].GetStringValue()
		noteID := vals[1].GetUuidValue()
		deliveryVer := vals[2].GetInt64Value()

		// Worker step 1: read current source row and assert non-empty stamp.
		qGot, qRes := migrator.query(t, &osmiav1.QueryRequest{
			Sql:    "SELECT workspace_id, body, sync_version FROM notes WHERE id = $id",
			Params: map[string]*osmiav1.Value{"id": uuidValue(noteID)},
		})
		if qGot.code != 0 {
			t.Fatalf("worker source read %s: %+v", noteID, qGot)
		}
		srcStamp := qRes.GetStamp()
		if srcStamp == "" {
			t.Fatalf("worker source Query returned empty stamp")
		}

		// Worker step 2: conditional upsert to destination with after_stamp.
		body := ""
		ver := deliveryVer
		deleted := true
		if len(qRes.GetRows()) == 1 {
			rv := qRes.GetRows()[0].GetValues()
			if rv[0].GetStringValue() == deliveryWS {
				body = rv[1].GetStringValue()
				ver = rv[2].GetInt64Value()
				deleted = false
			}
		}
		wGot, wRes := upsertNotesNew(migrator, deliveryWS, noteID, body, ver, deleted, srcStamp)
		if wGot.code != 0 {
			t.Fatalf("worker destination upsert (%s, %s): %+v", deliveryWS, noteID, wGot)
		}
		dstStamp := wRes.GetStamp()
		if dstStamp == "" {
			t.Fatalf("worker destination upsert returned empty stamp")
		}

		// Worker step 3: commit ACK on source shard with after_stamp = dstStamp.
		ackGot, ackRes := migrator.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
			AfterStamp: dstStamp,
			Steps: []*osmiav1.SqlStep{{
				Sql:    "ACK ON notes_sync $receipt",
				Params: map[string]*osmiav1.Value{"receipt": stringValue(msg.GetReceipt())},
			}},
		})
		if ackGot.code != 0 {
			t.Fatalf("worker ACK (%s, %s): %+v", deliveryWS, noteID, ackGot)
		}
		if ackRes.GetStamp() == "" {
			t.Fatalf("worker ACK returned empty stamp")
		}
	}
	if delivered == 0 {
		t.Fatal("notes_sync worker delivered 0 messages, want > 0")
	}

	// Step 4(a): Check system.tenant_fences with positive and negative controls.
	fTok := fenceToken("ws-c")
	mustExecOK(t, admin, "fence ws-c positive control", &osmiav1.ExecuteTxRequest{
		Tenant:     wsTenant("ws-c"),
		FenceToken: fTok,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	})
	if got, _ := admin.query(t, &osmiav1.QueryRequest{
		Sql: "SELECT tenant FROM system.tenant_fences WHERE tenant_type = 'public.workspace_id' LIMIT 1",
	}); got.reason != "INVALID_REQUEST" {
		t.Fatalf("plain SELECT system.tenant_fences = %+v, want INVALID_REQUEST", got)
	}
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "CROSS TENANT SELECT tenant FROM system.tenant_fences WHERE tenant_type = 'workspace_id' LIMIT 1",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("unqualified workspace_id tenant_fences = (%+v, %+v), want 0 rows", got, res)
	}
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "CROSS TENANT SELECT tenant FROM system.tenant_fences WHERE tenant_type = 'public.workspace_id' LIMIT 1",
	}); got.code != 0 || len(res.GetRows()) != 1 || res.GetRows()[0].GetValues()[0].GetStringValue() != "ws-c" {
		t.Fatalf("system.tenant_fences positive control = (%+v, %+v), want [ws-c]", got, res)
	}
	mustExecOK(t, admin, "unfence ws-c", &osmiav1.ExecuteTxRequest{
		Tenant:     wsTenant("ws-c"),
		FenceToken: fTok,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	})
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "CROSS TENANT SELECT tenant FROM system.tenant_fences WHERE tenant_type = 'public.workspace_id' LIMIT 1",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("system.tenant_fences after UNFENCE = (%+v, %+v), want 0 rows", got, res)
	}

	// Step 4(b): Freeze source writes and verify late Step 2 writes abort.
	mustExecOK(t, admin, "step 4 freeze notes_move_state", &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{
			Sql:    "UPDATE notes_move_state SET moved = TRUE WHERE id = 1 AND moved = FALSE",
			Assert: matchedEq(1),
		}},
	})
	if got := dualInsert("step 4 rejected insert after freeze", "01950000-0000-7000-8000-000000000099", "ws-a", "blocked"); got.reason != "ASSERTION_FAILED" {
		t.Fatalf("post-freeze dualInsert = %+v, want ASSERTION_FAILED", got)
	}

	// Step 4(c): Verify notes_migrator gets PERMISSION_DENIED on drain views,
	// then drain check via admin Query RPC: unsettled_events FIRST, dead_letters SECOND.
	for _, stmt := range []string{
		"SELECT _event_id FROM unsettled_events(notes_sync) LIMIT 1",
		"SELECT _event_id FROM dead_letters(notes_sync) LIMIT 1",
	} {
		if got, _ := migrator.query(t, &osmiav1.QueryRequest{Sql: stmt}); got.code != connect.CodePermissionDenied {
			t.Fatalf("notes_migrator %q = %+v, want PERMISSION_DENIED", stmt, got)
		}
	}
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "SELECT _event_id FROM unsettled_events(notes_sync) LIMIT 1",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("unsettled_events(notes_sync) = (%+v, %+v), want 0 rows", got, res)
	}
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "SELECT _event_id FROM dead_letters(notes_sync) LIMIT 1",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("dead_letters(notes_sync) = (%+v, %+v), want 0 rows", got, res)
	}

	// Invariant 3 positive control (before REVOKE): notes_migrator can still run
	// the destination conditional upsert and change a row.
	mustUpsertChanged("inv3 pre-REVOKE positive control", migrator, "ws-a", idInv3, "inv3-initial", 2, false, "", 1)

	// Step 4(d): Stop worker and REVOKE write privileges on notes_new.
	worker.close(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep(migrationRevokeMigratorWriteSQL)},
	}); err != nil {
		t.Fatalf("step 4 REVOKE: %v", err)
	}

	// Step 4(e): Confirm 0 in-flight notes_migrator queries via system.queries.
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "SELECT id FROM system.queries WHERE has(role_names, 'notes_migrator')",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("system.queries for notes_migrator = (%+v, %+v), want 0 rows", got, res)
	}

	// Assert full-table active-row equality across all tenants against notes.
	srcRows := queryMigrationNoteRows(t, admin, "SELECT id, workspace_id, body FROM notes")
	dstRows := queryMigrationNoteRows(t, admin, "CROSS TENANT SELECT id, workspace_id, body FROM notes_new WHERE deleted = FALSE")
	if !maps.Equal(srcRows, dstRows) {
		t.Fatalf("active notes_new != notes:\n  src=%v\n  dst=%v", srcRows, dstRows)
	}
	if len(dstRows) != 9 {
		t.Fatalf("active notes_new row count = %d, want 9: %v", len(dstRows), dstRows)
	}

	// Step 5(a): Grant application privileges on notes_new and cut over using
	// WHERE deleted = FALSE on SELECT, UPDATE, and DELETE.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE notes_new TO notes_app"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE workspace_id TO notes_app"),
		},
	}); err != nil {
		t.Fatalf("step 5 app grants: %v", err)
	}
	mustExecOK(t, app, "step 5 app UPDATE with WHERE deleted = FALSE", &osmiav1.ExecuteTxRequest{
		Tenant: wsTenant("ws-a"),
		Steps: []*osmiav1.SqlStep{{
			Sql: "UPDATE notes_new SET body = $body WHERE id = $id AND deleted = FALSE",
			Params: map[string]*osmiav1.Value{
				"id":   uuidValue(idInv3),
				"body": stringValue("post-cutover-body"),
			},
			Assert: changedEq(1),
		}},
	})
	mustExecOK(t, app, "step 5 app DELETE with WHERE deleted = FALSE", &osmiav1.ExecuteTxRequest{
		Tenant: wsTenant("ws-a"),
		Steps: []*osmiav1.SqlStep{{
			Sql:    "DELETE FROM notes_new WHERE id = $id AND deleted = FALSE",
			Params: map[string]*osmiav1.Value{"id": uuidValue(idStep2)},
			Assert: changedEq(1),
		}},
	})
	if got, res := app.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-a"),
		Sql:    "SELECT body FROM notes_new WHERE id = $id AND deleted = FALSE",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv3)},
	}); got.code != 0 || len(res.GetRows()) != 1 || res.GetRows()[0].GetValues()[0].GetStringValue() != "post-cutover-body" {
		t.Fatalf("step 5 app SELECT = (%+v, %+v), want post-cutover-body", got, res)
	}

	// Invariant 3 negative control (post-REVOKE & post-cutover): the exact same
	// notes_migrator token and conditional upsert shape with a higher sync_version
	// must fail with PERMISSION_DENIED and leave post-cutover rows untouched.
	postRevokeGot, _ := upsertNotesNew(migrator, "ws-a", idInv3, "stale-after-revoke", 99, false, "")
	if postRevokeGot.code != connect.CodePermissionDenied {
		t.Fatalf("inv3 post-REVOKE migrator upsert = %+v, want PERMISSION_DENIED", postRevokeGot)
	}
	if got, res := app.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-a"),
		Sql:    "SELECT body, sync_version FROM notes_new WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idInv3)},
	}); got.code != 0 || len(res.GetRows()) != 1 ||
		res.GetRows()[0].GetValues()[0].GetStringValue() != "post-cutover-body" ||
		res.GetRows()[0].GetValues()[1].GetInt64Value() != 2 {
		t.Fatalf("inv3 row after blocked replay = (%+v, %+v), want (post-cutover-body, 2)", got, res)
	}
	if got, res := app.query(t, &osmiav1.QueryRequest{
		Tenant: wsTenant("ws-a"),
		Sql:    "SELECT id FROM notes_new WHERE id = $id",
		Params: map[string]*osmiav1.Value{"id": uuidValue(idStep2)},
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("deleted idStep2 row = (%+v, %+v), want 0 rows", got, res)
	}

	// Step 5(b): Physically purge tombstones via cross-tenant DELETE job.
	sjOut, sjRes, _ := startJobWithHeaders(t, admin, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT DELETE FROM notes_new WHERE deleted = TRUE",
	})
	if sjOut.code != 0 || sjRes.GetJobId() == "" {
		t.Fatalf("step 5(b) StartJob = (%+v, %+v)", sjOut, sjRes)
	}
	waitCrossTenantJobState(t, admin, sjRes.GetJobId(), "SUCCEEDED")
	if got, res := admin.query(t, &osmiav1.QueryRequest{
		Sql: "CROSS TENANT SELECT id FROM notes_new WHERE deleted = TRUE",
	}); got.code != 0 || len(res.GetRows()) != 0 {
		t.Fatalf("tombstones remaining after Step 5(b) = (%+v, %+v), want 0", got, res)
	}
	for _, tombID := range []string{idDelete, idMove, idInv2} {
		if got, res := app.query(t, &osmiav1.QueryRequest{
			Tenant: wsTenant("ws-a"),
			Sql:    "SELECT id FROM notes_new WHERE id = $id",
			Params: map[string]*osmiav1.Value{"id": uuidValue(tombID)},
		}); got.code != 0 || len(res.GetRows()) != 0 {
			t.Fatalf("ws-a row %s remaining after Step 5(b) = (%+v, %+v), want 0", tombID, got, res)
		}
	}

	// Step 5(c): Drop auxiliary columns, legacy objects, token before role, and rename.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("ALTER TABLE notes_new DROP COLUMN deleted"),
			sqlStep("ALTER TABLE notes_new DROP COLUMN sync_version"),
			sqlStep("DROP TABLE notes"),
			sqlStep("DROP QUEUE notes_sync"),
			sqlStep("DROP TABLE notes_move_state"),
			sqlStep("DROP TOKEN notes_migrator_token"),
			sqlStep("DROP ROLE notes_migrator"),
			sqlStep("ALTER TABLE notes_new RENAME TO notes"),
		},
	}); err != nil {
		t.Fatalf("step 5(c) cleanup ExecuteCatalogTx: %v", err)
	}

	// Verify final renamed notes table matches expected active rows.
	wantFinal := maps.Clone(srcRows)
	delete(wantFinal, idStep2)
	wantFinal[idInv3] = migrationNoteRow{id: idInv3, workspaceID: "ws-a", body: "post-cutover-body"}
	gotFinal := queryMigrationNoteRows(t, admin, "CROSS TENANT SELECT id, workspace_id, body FROM notes")
	if !maps.Equal(gotFinal, wantFinal) {
		t.Fatalf("final renamed notes mismatch:\n  got=%v\n  want=%v", gotFinal, wantFinal)
	}
}

func mustExecOK(t *testing.T, cl *client, label string, req *osmiav1.ExecuteTxRequest) {
	t.Helper()
	if got := cl.executeTx(t, req); got.code != 0 {
		t.Fatalf("%s = %+v, want commit", label, got)
	}
}

func queryMigrationNoteRows(t *testing.T, cl *client, sql string) map[string]migrationNoteRow {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
	if got.code != 0 {
		t.Fatalf("query %q = %+v, want rows", sql, got)
	}
	out := make(map[string]migrationNoteRow, len(res.GetRows()))
	for _, r := range res.GetRows() {
		v := r.GetValues()
		if len(v) != 3 {
			t.Fatalf("query %q row width = %d, want 3", sql, len(v))
		}
		id := v[0].GetUuidValue()
		row := migrationNoteRow{
			id:          id,
			workspaceID: v[1].GetStringValue(),
			body:        v[2].GetStringValue(),
		}
		if prev, dup := out[id]; dup {
			t.Fatalf("query %q: duplicate active note id %s: %+v and %+v", sql, id, prev, row)
		}
		out[id] = row
	}
	return out
}
