package conformance

import (
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func wantEventRows(t *testing.T, what string, got, want []*osmiav1.Row) {
	t.Helper()
	if !slices.EqualFunc(got, want, func(a, b *osmiav1.Row) bool { return proto.Equal(a, b) }) {
		t.Errorf("%s:\n got: %v\nwant: %v", what, got, want)
	}
}

func TestEventDDLAndSystemViews(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in ExecuteCatalogTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(
				createTKString,
				"CREATE SCHEMA billing",
				"CREATE TABLE shops (shop tk_string, id INT64, PRIMARY KEY (shop, id)) TENANT KEY (shop)",
				"CREATE TABLE plans (code STRING, PRIMARY KEY (code)) SHARED",
				"CREATE TABLE regions (id INT64, PRIMARY KEY (id))",
				"CREATE TYPE amount_t AS INT64",
				"CREATE EVENT ev_empty",
				"CREATE EVENT billing.ev_global (price amount_t DEFAULT 5, amount INT64 DEFAULT 10, doubled INT64 AS (amount * 2) STORED, note Nullable(STRING), CHECK (amount >= 0)) SET max_age = 7d, max_bytes = 2MiB",
				"CREATE EVENT billing.order_paid (ws tk_string, order_id INT64, amount INT64, CHECK (amount >= 0)) TENANT KEY (ws) SET max_age = 30d, max_bytes = 10MiB, max_bytes_per_tenant = 1MiB",
				"CREATE EVENT IF NOT EXISTS ev_empty (id INT64, PRIMARY KEY (id))",
			)...)

			// Verify system.events rows in (schema_name, event_name) order.
			evRows := cl.queryRows(t, "SELECT schema_name, event_name, scope, tenant_type, tenant_key_column, CAST(max_age AS Nullable(STRING)), max_bytes, max_bytes_per_tenant FROM system.events ORDER BY schema_name, event_name")
			wantEventRows(t, "system.events", evRows, []*osmiav1.Row{
				values(stringValue("billing"), stringValue("ev_global"), stringValue("GLOBAL"), nullValue(), nullValue(), stringValue("7d"), uint64Value(2<<20), nullValue()),
				values(stringValue("billing"), stringValue("order_paid"), stringValue("TENANT"), stringValue("public.tk_string"), stringValue("ws"), stringValue("30d"), uint64Value(10<<20), uint64Value(1<<20)),
				values(stringValue("public"), stringValue("ev_empty"), stringValue("GLOBAL"), nullValue(), nullValue(), nullValue(), nullValue(), nullValue()),
			})

			// Verify system.columns and system.constraints include EVENT rows and system.links has none.
			colRows := cl.queryRows(t, "SELECT object_type, object_name, column_name, data_type, is_nullable, default_expr, generated_expr FROM system.columns WHERE schema_name = 'billing' AND object_type = 'EVENT' ORDER BY object_name, ordinal_position")
			wantEventRows(t, "system.columns for EVENT", colRows, []*osmiav1.Row{
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("price"), stringValue("public.amount_t"), boolValue(false), stringValue("5"), nullValue()),
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("amount"), stringValue("INT64"), boolValue(false), stringValue("10"), nullValue()),
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("doubled"), stringValue("INT64"), boolValue(false), nullValue(), stringValue("amount * 2")),
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("note"), stringValue("Nullable(STRING)"), boolValue(true), nullValue(), nullValue()),
				values(stringValue("EVENT"), stringValue("order_paid"), stringValue("ws"), stringValue("public.tk_string"), boolValue(false), nullValue(), nullValue()),
				values(stringValue("EVENT"), stringValue("order_paid"), stringValue("order_id"), stringValue("INT64"), boolValue(false), nullValue(), nullValue()),
				values(stringValue("EVENT"), stringValue("order_paid"), stringValue("amount"), stringValue("INT64"), boolValue(false), nullValue(), nullValue()),
			})

			chkRows := cl.queryRows(t, "SELECT object_type, object_name, constraint_type, column_names, check_expr, key_encoding_version FROM system.constraints WHERE schema_name = 'billing' AND object_type = 'EVENT' ORDER BY object_name")
			wantEventRows(t, "system.constraints for EVENT", chkRows, []*osmiav1.Row{
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("CHECK"), arrayValue(), stringValue("amount >= 0"), nullValue()),
				values(stringValue("EVENT"), stringValue("order_paid"), stringValue("CHECK"), arrayValue(), stringValue("amount >= 0"), nullValue()),
			})

			linkRows := cl.queryRows(t, "SELECT object_type, object_name FROM system.links WHERE object_type = 'EVENT'")
			wantEventRows(t, "system.links has no EVENT rows", linkRows, nil)

			// Reject disallowed CREATE EVENT features, LINKs, settings, and syntax.
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"CREATE EVENT ev_pk (id INT64, PRIMARY KEY (id))", invalidRequest},
				{"CREATE EVENT ev_uq (id INT64, UNIQUE (id))", invalidRequest},
				{"CREATE EVENT ev_ix (id INT64, INDEX (id))", invalidRequest},
				{"CREATE EVENT ev_ai (id INT64 AUTO_INCREMENT)", invalidRequest},
				{"CREATE EVENT ev_lnk (region INT64, LINK r (region) TO regions)", invalidRequest},
				{"CREATE EVENT ev_enflnk (region INT64, LINK r (region) TO regions ENFORCED)", invalidRequest},
				{"CREATE EVENT ev_tlnk (ws tk_string, shop_id INT64, LINK s (ws, shop_id) TO shops) TENANT KEY (ws)", invalidRequest},
				{"CREATE EVENT ev_slnk (plan STRING, LINK p (plan) TO plans)", invalidRequest},
				{"CREATE EVENT ev_onfull (a INT64) SET on_full = 'DROP_OLDEST'", invalidRequest},
				{"CREATE EVENT ev_onfull_rej (a INT64) SET on_full = 'REJECT'", invalidRequest},
				{"CREATE EVENT ev_per_tenant_global (a INT64) SET max_bytes_per_tenant = 1MiB", invalidRequest},
				{"CREATE EVENT ev_bad_age (a INT64) SET max_age = 999ms", invalidValue},
				{"CREATE EVENT ev_bad_bytes (a INT64) SET max_bytes = 1048575B", invalidValue},
				{"CREATE EVENT ev_bad_tbytes (ws tk_string) TENANT KEY (ws) SET max_bytes_per_tenant = 1048575B", invalidValue},
				{"CREATE EVENT ev_empty_paren ()", sqlSyntaxAt("CREATE EVENT ev_empty_paren ()", ")")},
				{"CREATE EVENT ev_empty_set SET", failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "29"}}},
				{"CREATE EVENT ev_shared (id INT64, SHARED)", sqlSyntaxAt("CREATE EVENT ev_shared (id INT64, SHARED)", ")")},
				{"DROP EVENT billing.ev_global CASCADE", sqlSyntaxAt("DROP EVENT billing.ev_global CASCADE", "CASCADE")},
				// CREATE CONSUMER ... ON <event> is rejected when the consumer does not exist,
				// and succeeds as a no-op with IF NOT EXISTS when the name already exists.
				{"CREATE CONSUMER c_bad ON billing.ev_global", invalidRequest},
				{"CREATE CONSUMER c_bad2 ON billing.order_paid", invalidRequest},
				{"CREATE CONSUMER IF NOT EXISTS c_bad3 ON billing.ev_global", invalidRequest},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			cl.execDDL(t, sqlStep("CREATE CONSUMER IF NOT EXISTS ev_empty ON billing.ev_global"))

			// Nominal type dependency protection across CREATE EVENT, RENAME TO, and DROP EVENT.
			cl.execDDL(t, sqlSteps(
				"CREATE TYPE billing.ev_tag_t AS STRING",
				"CREATE EVENT billing.ev_typed (tag billing.ev_tag_t)",
			)...)
			cl.execDDLFails(t, dependentsExist("COLUMN", "billing.ev_typed.tag"), sqlStep("DROP TYPE billing.ev_tag_t"))
			cl.execDDL(t, sqlStep("ALTER EVENT billing.ev_typed RENAME TO ev_typed_v2"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "billing.ev_typed_v2.tag"), sqlStep("DROP TYPE billing.ev_tag_t"))
			cl.execDDL(t, sqlSteps(
				"DROP EVENT billing.ev_typed_v2",
				"DROP TYPE billing.ev_tag_t",
			)...)

			// ALTER EVENT supports settings updates and immediate online schema changes,
			// and rejects ADD LINK / DROP LINK / non-event features.
			cl.execDDL(t, sqlSteps(
				"ALTER EVENT billing.ev_global SET max_age = NULL, max_bytes = 1MiB",
				"ALTER EVENT billing.ev_global ADD COLUMN extra Nullable(STRING) DEFAULT 'hi'",
				"ALTER EVENT billing.ev_global ALTER COLUMN extra DROP DEFAULT",
				"ALTER EVENT billing.ev_global ALTER COLUMN price SET DATA TYPE INT64",
				"ALTER EVENT billing.ev_global ALTER COLUMN doubled DROP EXPRESSION",
				"ALTER EVENT billing.ev_global RENAME COLUMN note TO memo",
				"ALTER EVENT billing.ev_global ADD CONSTRAINT chk_extra CHECK (extra IS NULL OR extra <> '')",
			)...)
			chkAfterAdd := cl.queryRows(t, "SELECT object_type, object_name, constraint_type, check_expr FROM system.constraints WHERE schema_name = 'billing' AND object_type = 'EVENT' AND object_name = 'ev_global' ORDER BY constraint_name")
			wantEventRows(t, "system.constraints after ADD CONSTRAINT", chkAfterAdd, []*osmiav1.Row{
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("CHECK"), stringValue("amount >= 0")),
				values(stringValue("EVENT"), stringValue("ev_global"), stringValue("CHECK"), stringValue("extra IS NULL OR extra <> ''")),
			})
			cl.execDDL(t, sqlSteps(
				"ALTER EVENT billing.ev_global DROP CONSTRAINT chk_extra",
				"ALTER EVENT billing.ev_global DROP COLUMN memo",
				"ALTER EVENT billing.ev_global RENAME TO ev_global_v2",
				"ALTER EVENT billing.ev_global_v2 ADD COLUMN s Nullable(STRUCT(a INT64))",
				"ALTER EVENT billing.ev_global_v2 ALTER COLUMN s ADD FIELD b Nullable(STRING)",
				"ALTER EVENT billing.ev_global_v2 ALTER COLUMN s RENAME FIELD b TO c",
				"ALTER EVENT billing.ev_global_v2 ALTER COLUMN s DROP FIELD c",
			)...)
			evAfterAlter := cl.queryRows(t, "SELECT schema_name, event_name, scope, CAST(max_age AS Nullable(STRING)), max_bytes, max_bytes_per_tenant FROM system.events WHERE schema_name = 'billing' ORDER BY event_name")
			wantEventRows(t, "system.events after ALTER EVENT", evAfterAlter, []*osmiav1.Row{
				values(stringValue("billing"), stringValue("ev_global_v2"), stringValue("GLOBAL"), nullValue(), uint64Value(1<<20), nullValue()),
				values(stringValue("billing"), stringValue("order_paid"), stringValue("TENANT"), stringValue("30d"), uint64Value(10<<20), uint64Value(1<<20)),
			})
			colsAfterAlter := cl.queryRows(t, "SELECT object_name, column_name, data_type, is_nullable, default_expr, generated_expr FROM system.columns WHERE schema_name = 'billing' AND object_type = 'EVENT' AND object_name = 'ev_global_v2' ORDER BY ordinal_position")
			wantEventRows(t, "system.columns after ALTER EVENT", colsAfterAlter, []*osmiav1.Row{
				values(stringValue("ev_global_v2"), stringValue("price"), stringValue("INT64"), boolValue(false), stringValue("5"), nullValue()),
				values(stringValue("ev_global_v2"), stringValue("amount"), stringValue("INT64"), boolValue(false), stringValue("10"), nullValue()),
				values(stringValue("ev_global_v2"), stringValue("doubled"), stringValue("INT64"), boolValue(false), nullValue(), nullValue()),
				values(stringValue("ev_global_v2"), stringValue("extra"), stringValue("Nullable(STRING)"), boolValue(true), nullValue(), nullValue()),
				values(stringValue("ev_global_v2"), stringValue("s"), stringValue("Nullable(Struct(a INT64))"), boolValue(true), nullValue(), nullValue()),
			})
			chkAfterDrop := cl.queryRows(t, "SELECT object_type, object_name, constraint_type, check_expr FROM system.constraints WHERE schema_name = 'billing' AND object_type = 'EVENT' AND object_name = 'ev_global_v2' ORDER BY constraint_name")
			wantEventRows(t, "system.constraints after DROP CONSTRAINT and RENAME TO", chkAfterDrop, []*osmiav1.Row{
				values(stringValue("EVENT"), stringValue("ev_global_v2"), stringValue("CHECK"), stringValue("amount >= 0")),
			})
			// ADD CHECK fails with CHECK_VIOLATION on an OriginDefault and rejects pre-existing columns.
			cl.execDDLFails(t,
				failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": "EVENT", "objectName": "billing.order_paid", "constraint": "chk_flag"}},
				sqlStep("ALTER EVENT billing.order_paid ADD COLUMN flag INT64 DEFAULT 1"),
				sqlStep("ALTER EVENT billing.order_paid ADD CONSTRAINT chk_flag CHECK (flag > 10)"),
			)
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER EVENT billing.order_paid ADD CONSTRAINT chk_old CHECK (amount > 1)"))
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"ALTER EVENT billing.ev_global_v2 ADD LINK p (extra) TO plans", invalidRequest},
				{"ALTER EVENT billing.ev_global_v2 DROP LINK p", invalidRequest},
				{"ALTER EVENT billing.ev_global_v2 SET on_full = 'DROP_OLDEST'", invalidRequest},
				{"ALTER EVENT billing.ev_global_v2 SET max_age = 500ms", invalidValue},
				{"ALTER EVENT billing.ev_global_v2 SET max_bytes = 100B", invalidValue},
				{"ALTER EVENT billing.ev_global_v2 SET max_bytes_per_tenant = 1MiB", invalidRequest},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}

			// ExecuteTx and Query reject EVENT DDL statements.
			txRes, txErr := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: sqlSteps("CREATE EVENT bad_tx")})
			checkFailure(t, "ExecuteTx CREATE EVENT", record(t, "ExecuteTx", txRes, txErr), stepFailure(invalidRequest, 1))
			qOut, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "CREATE EVENT bad_q"})
			if qOut.code != connect.CodeInvalidArgument || qOut.reason != "INVALID_REQUEST" {
				t.Errorf("Query CREATE EVENT = %v, want InvalidArgument/INVALID_REQUEST", qOut)
			}

			// DROP EVENT [IF EXISTS] and DROP SCHEMA dependency protection.
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "SCHEMA", "objectName": "billing"}}, sqlStep("DROP SCHEMA billing"))
			cl.execDDL(t, sqlSteps(
				"DROP EVENT billing.ev_global_v2",
				"DROP EVENT IF EXISTS billing.ev_global_v2",
			)...)
			cl.execDDLFails(t, notFoundOf("EVENT", "billing.ev_global_v2"), sqlStep("DROP EVENT billing.ev_global_v2"))
			cl.execDDL(t, sqlStep("DROP SCHEMA billing CASCADE"))
			afterDrop := cl.queryRows(t, "SELECT schema_name, event_name FROM system.events ORDER BY schema_name, event_name")
			wantEventRows(t, "system.events after DROP SCHEMA CASCADE", afterDrop, []*osmiav1.Row{
				values(stringValue("public"), stringValue("ev_empty")),
			})
		},
	})
}

func TestEventPrivilegesAndDropRevocation(t *testing.T) {
	parallel(t)
	s, admin, _, _ := startAuthMatrixServer(t, false)
	if err := execCatalogErr(t, admin,
		"CREATE SCHEMA evs",
		"CREATE EVENT evs.ev1 (kind STRING)",
		"CREATE EVENT evs.ev2 (kind STRING)",
		"CREATE ROLE r_ev",
		"CREATE ROLE r_no_sub",
	); err != nil {
		t.Fatalf("setup: %v", err)
	}
	// Allowed object privileges: SELECT, EMIT, TRUNCATE.
	if err := execCatalogErr(t, admin,
		"GRANT SELECT, EMIT, TRUNCATE ON EVENT evs.ev1 TO r_ev",
		"GRANT SELECT ON EVENT evs.ev2 TO r_ev",
	); err != nil {
		t.Fatalf("grant on EVENT failed: %v", err)
	}
	gRows := admin.queryRows(t, "SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants WHERE role_name = 'r_ev' ORDER BY object_name, privilege")
	wantEventRows(t, "system.grants for EVENT", gRows, []*osmiav1.Row{
		values(stringValue("r_ev"), stringValue("EMIT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1")),
		values(stringValue("r_ev"), stringValue("SELECT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1")),
		values(stringValue("r_ev"), stringValue("TRUNCATE"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1")),
		values(stringValue("r_ev"), stringValue("SELECT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev2")),
	})
	// Rejected privileges on EVENT (including ALL, which is schema-only, and
	// SUBSCRIBE, which is not accepted on EVENT).
	for _, priv := range []string{"ALL", "SUBSCRIBE", "EMIT ASYNC", "CONSUME", "REDRIVE", "PAUSE", "TRIGGER", "INSERT", "UPDATE", "DELETE", "JOB"} {
		sql := fmt.Sprintf("GRANT %s ON EVENT evs.ev1 TO r_ev", priv)
		if err := execCatalogErr(t, admin, sql); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s = %v (code %s), want InvalidArgument", sql, err, connect.CodeOf(err))
		}
		rev := fmt.Sprintf("REVOKE %s ON EVENT evs.ev1 FROM r_ev", priv)
		if rerr := execCatalogErr(t, admin, rev); connect.CodeOf(rerr) != connect.CodeInvalidArgument {
			t.Errorf("%s = %v (code %s), want InvalidArgument", rev, rerr, connect.CodeOf(rerr))
		}
	}
	// CREATE CONSUMER ... ON <event> fails with INVALID_REQUEST even without SUBSCRIBE privilege,
	// while IF NOT EXISTS on an existing consumer name succeeds as a no-op.
	if err := execCatalogErr(t, admin,
		"CREATE STREAM evs.st_src (k INT64)",
		"CREATE CONSUMER evs.existing_c ON evs.st_src",
	); err != nil {
		t.Fatalf("consumer setup: %v", err)
	}
	noSub := createRoleWithToken(t, s, admin, "r_ev_create", "tok_ev_create", "GRANT CREATE ON SCHEMA evs TO r_ev_create")
	if err := execCatalogErr(t, noSub, "CREATE CONSUMER IF NOT EXISTS evs.existing_c ON evs.ev1"); err != nil {
		t.Fatalf("CREATE CONSUMER IF NOT EXISTS existing ON EVENT without SUBSCRIBE = %v, want nil", err)
	}
	if err := execCatalogErr(t, noSub, "CREATE CONSUMER IF NOT EXISTS evs.new_c ON evs.ev1"); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("CREATE CONSUMER IF NOT EXISTS new ON EVENT without SUBSCRIBE = %v, want InvalidArgument", err)
	}
	if err := execCatalogErr(t, noSub, "CREATE CONSUMER evs.bad_c ON evs.ev1"); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("CREATE CONSUMER ON EVENT without SUBSCRIBE = %v, want InvalidArgument", err)
	}
	// ALTER EVENT ... RENAME TO moves object grants to the new name; recreating the old name inherits none.
	if err := execCatalogErr(t, admin,
		"ALTER EVENT evs.ev1 RENAME TO ev1_renamed",
		"CREATE EVENT evs.ev1 (kind STRING)",
	); err != nil {
		t.Fatalf("rename/recreate ev1: %v", err)
	}
	afterRename := admin.queryRows(t, "SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants WHERE role_name = 'r_ev' ORDER BY object_name, privilege")
	wantEventRows(t, "system.grants after RENAME TO", afterRename, []*osmiav1.Row{
		values(stringValue("r_ev"), stringValue("EMIT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1_renamed")),
		values(stringValue("r_ev"), stringValue("SELECT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1_renamed")),
		values(stringValue("r_ev"), stringValue("TRUNCATE"), stringValue("EVENT"), stringValue("evs"), stringValue("ev1_renamed")),
		values(stringValue("r_ev"), stringValue("SELECT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev2")),
	})
	// DROP EVENT revokes object grants so recreating the same name inherits none.
	if err := execCatalogErr(t, admin,
		"DROP EVENT evs.ev1_renamed",
		"CREATE EVENT evs.ev1_renamed (kind STRING)",
	); err != nil {
		t.Fatalf("drop/recreate ev1_renamed: %v", err)
	}
	afterDrop := admin.queryRows(t, "SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants WHERE role_name = 'r_ev' ORDER BY object_name, privilege")
	wantEventRows(t, "system.grants after DROP EVENT", afterDrop, []*osmiav1.Row{
		values(stringValue("r_ev"), stringValue("SELECT"), stringValue("EVENT"), stringValue("evs"), stringValue("ev2")),
	})
	// DROP SCHEMA CASCADE revokes remaining EVENT grants.
	if err := execCatalogErr(t, admin, "DROP SCHEMA evs CASCADE"); err != nil {
		t.Fatalf("DROP SCHEMA CASCADE: %v", err)
	}
	afterCascade := admin.queryRows(t, "SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants WHERE role_name = 'r_ev'")
	wantEventRows(t, "system.grants after DROP SCHEMA CASCADE", afterCascade, nil)
	// REVOKE works cleanly before drop.
	if err := execCatalogErr(t, admin,
		"CREATE SCHEMA evs2",
		"CREATE EVENT evs2.e (x INT64)",
		"GRANT EMIT ON EVENT evs2.e TO r_ev",
		"REVOKE EMIT ON EVENT evs2.e FROM r_ev",
	); err != nil {
		t.Fatalf("revoke on EVENT: %v", err)
	}
	afterRevoke := admin.queryRows(t, "SELECT role_name FROM system.grants WHERE role_name = 'r_ev'")
	wantEventRows(t, "system.grants after REVOKE", afterRevoke, nil)
}
