package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// TestNominalTypesCreateDropAndViews verifies CREATE TYPE and DROP TYPE across
// all 11 ordered scalar base types, system.types (with is_tenant) and system.columns output,
// built-in name and namespace collision rules, DEPENDENTS_EXIST on direct and
// composite column references, DROP SCHEMA CASCADE cross-schema protection,
// TENANT KEY / AUTO_INCREMENT / INDEX nominal column capabilities, and
// persistence across restart.
func TestNominalTypesCreateDropAndViews(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test reads system views, which Query alone reads"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t, linkSteps(
				"CREATE TYPE t_bool AS BOOL",
				"CREATE TYPE t_i64 AS INT64",
				"CREATE TYPE t_u64 AS UINT64",
				"CREATE TYPE t_dec AS DECIMAL(12, 2)",
				"CREATE TYPE t_f64 AS FLOAT64",
				"CREATE TENANT TYPE t_str AS STRING",
				"CREATE TYPE t_bytes AS BYTES",
				"CREATE TYPE t_uuid AS UUID",
				"CREATE TYPE t_ts AS TIMESTAMP",
				"CREATE TYPE t_date AS DATE",
				"CREATE TYPE t_iv AS INTERVAL",
				"CREATE TYPE IF NOT EXISTS t_i64 AS INT64",
				"DROP TYPE IF EXISTS nonexistent_type",
			)...)

			cl.checkView(t, "SELECT schema_name, type_name, base_type, is_tenant FROM system.types ORDER BY type_name", nil,
				[]*osmiav1.Column{
					{Name: "schema_name", Type: "STRING"},
					{Name: "type_name", Type: "STRING"},
					{Name: "base_type", Type: "STRING"},
					{Name: "is_tenant", Type: "BOOL"},
				},
				[]*osmiav1.Row{
					values(stringValue("public"), stringValue("t_bool"), stringValue("BOOL"), boolValue(false)),
					values(stringValue("public"), stringValue("t_bytes"), stringValue("BYTES"), boolValue(false)),
					values(stringValue("public"), stringValue("t_date"), stringValue("DATE"), boolValue(false)),
					values(stringValue("public"), stringValue("t_dec"), stringValue("DECIMAL(12, 2)"), boolValue(false)),
					values(stringValue("public"), stringValue("t_f64"), stringValue("FLOAT64"), boolValue(false)),
					values(stringValue("public"), stringValue("t_i64"), stringValue("INT64"), boolValue(false)),
					values(stringValue("public"), stringValue("t_iv"), stringValue("INTERVAL"), boolValue(false)),
					values(stringValue("public"), stringValue("t_str"), stringValue("STRING"), boolValue(true)),
					values(stringValue("public"), stringValue("t_ts"), stringValue("TIMESTAMP"), boolValue(false)),
					values(stringValue("public"), stringValue("t_u64"), stringValue("UINT64"), boolValue(false)),
					values(stringValue("public"), stringValue("t_uuid"), stringValue("UUID"), boolValue(false)),
				}, false)

			// Reject built-in names (case-insensitively, including Nullable) and invalid bases.
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CREATE TYPE int64 AS INT64",
				"CREATE TYPE String AS STRING",
				"CREATE TYPE Nullable AS INT64",
				"CREATE TYPE bad_json AS JSON",
				"CREATE TYPE bad_null AS Nullable(INT64)",
				"CREATE TYPE bad_arr AS Array(INT64)",
				"CREATE TYPE bad_struct AS Struct(a INT64)",
				"CREATE TYPE bad_map AS Map(STRING, INT64)",
				"CREATE TYPE bad_nested AS t_i64",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}

			// Namespace collisions across {type, table, stream, consumer}.
			cl.execDDL(t, linkSteps(
				"CREATE TABLE existing_tbl (id INT64, PRIMARY KEY (id))",
				"CREATE STREAM existing_stream (type Nullable(STRING), payload Nullable(BYTES))",
				"CREATE CONSUMER existing_consumer ON existing_stream",
			)...)
			for _, name := range []string{"t_i64", "existing_tbl", "existing_stream", "existing_consumer"} {
				cl.execDDLFails(t, failure{
					code:     connect.CodeAlreadyExists,
					reason:   "OBJECT_ALREADY_EXISTS",
					metadata: map[string]string{"objectType": "TYPE", "objectName": "public." + name},
				}, sqlStep("CREATE TYPE "+name+" AS INT64"))
			}
			cl.execDDLFails(t, failure{
				code:     connect.CodeAlreadyExists,
				reason:   "OBJECT_ALREADY_EXISTS",
				metadata: map[string]string{"objectType": "TABLE", "objectName": "public.t_i64"},
			}, sqlStep("CREATE TABLE t_i64 (id INT64, PRIMARY KEY (id))"))
			cl.execDDLFails(t, failure{
				code:     connect.CodeAlreadyExists,
				reason:   "OBJECT_ALREADY_EXISTS",
				metadata: map[string]string{"objectType": "STREAM", "objectName": "public.t_i64"},
			}, sqlStep("CREATE STREAM t_i64 (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.execDDLFails(t, failure{
				code:     connect.CodeAlreadyExists,
				reason:   "OBJECT_ALREADY_EXISTS",
				metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.t_i64"},
			}, sqlStep("CREATE CONSUMER t_i64 ON existing_stream"))

			// Tables using nominal types directly and inside Nullable, Array, Struct, Map,
			// plus TENANT KEY, AUTO_INCREMENT, and INDEX.
			cl.execDDL(t, linkSteps(
				"CREATE TABLE nom_users (tid t_str, id t_i64 AUTO_INCREMENT, opt Nullable(t_u64), arr Array(t_uuid), st Struct(d t_dec), mp Map(t_date, t_bytes), PRIMARY KEY (id)) TENANT KEY (tid)",
				"CREATE TABLE nom_events (at t_ts, k t_i64, PRIMARY KEY (k), INDEX (at))",
			)...)

			cl.checkView(t, "SELECT column_name, data_type FROM system.columns WHERE object_name = 'nom_users' ORDER BY ordinal_position", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "data_type", Type: "STRING"}},
				[]*osmiav1.Row{
					values(stringValue("tid"), stringValue("public.t_str")),
					values(stringValue("id"), stringValue("public.t_i64")),
					values(stringValue("opt"), stringValue("Nullable(public.t_u64)")),
					values(stringValue("arr"), stringValue("Array(public.t_uuid)")),
					values(stringValue("st"), stringValue("Struct(d public.t_dec)")),
					values(stringValue("mp"), stringValue("Map(public.t_date, public.t_bytes)")),
				}, false)

			// DROP TYPE refuses every referenced nominal type (direct, Nullable, Array, Struct, Map), even with CASCADE.
			for _, tc := range []struct {
				typ, col string
			}{
				{"t_str", "public.nom_users.tid"},
				{"t_i64", "public.nom_users.id"},
				{"t_u64", "public.nom_users.opt"},
				{"t_uuid", "public.nom_users.arr"},
				{"t_dec", "public.nom_users.st"},
				{"t_date", "public.nom_users.mp"},
				{"t_bytes", "public.nom_users.mp"},
				{"t_ts", "public.nom_events.at"},
			} {
				want := failure{
					code:     connect.CodeFailedPrecondition,
					reason:   "DEPENDENTS_EXIST",
					metadata: map[string]string{"objectType": "COLUMN", "objectName": tc.col},
				}
				cl.execDDLFails(t, want, sqlStep("DROP TYPE "+tc.typ))
				cl.execDDLFails(t, want, sqlStep("DROP TYPE "+tc.typ+" CASCADE"))
			}

			// Unused type can be dropped cleanly.
			cl.execDDL(t, sqlStep("DROP TYPE t_bool"))

			// DROP SCHEMA and DROP SCHEMA CASCADE with same-schema vs cross-schema type users.
			cl.execDDL(t, linkSteps(
				"CREATE SCHEMA alpha",
				"CREATE SCHEMA beta",
				"CREATE TYPE alpha.local_id AS INT64",
				"CREATE TYPE alpha.shared_id AS INT64",
				"CREATE TABLE alpha.local_tbl (id alpha.local_id, PRIMARY KEY (id))",
				"CREATE TABLE beta.remote_tbl (id alpha.shared_id, PRIMARY KEY (id))",
			)...)
			cl.execDDLFails(t, failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "DEPENDENTS_EXIST",
				metadata: map[string]string{"objectType": "SCHEMA", "objectName": "alpha"},
			}, sqlStep("DROP SCHEMA alpha"))
			// DROP SCHEMA alpha CASCADE drops alpha.local_tbl first, then hits beta.remote_tbl on alpha.shared_id.
			cl.execDDLFails(t, failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "DEPENDENTS_EXIST",
				metadata: map[string]string{"objectType": "COLUMN", "objectName": "beta.remote_tbl.id"},
			}, sqlStep("DROP SCHEMA alpha CASCADE"))
			// Dropping beta.remote_tbl lets DROP SCHEMA alpha CASCADE drop alpha.local_tbl, alpha.local_id, alpha.shared_id, and alpha.
			cl.execDDL(t, sqlStep("DROP TABLE beta.remote_tbl"), sqlStep("DROP SCHEMA alpha CASCADE"))
			cl.execDDL(t, sqlStep("DROP SCHEMA beta"))

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkView(t, "SELECT type_name FROM system.types WHERE type_name = 't_i64'", nil,
					[]*osmiav1.Column{{Name: "type_name", Type: "STRING"}},
					[]*osmiav1.Row{values(stringValue("t_i64"))}, false)
			}
		},
	})
}

// TestNominalAlterColumnSameDDLTransaction verifies zero-rewrite
// ALTER COLUMN ... SET DATA TYPE between nominal type M and base type B on
// standard tables, same-DDL-tx parent+child LINK agreement
// (and DEPENDENTS_EXIST if left mismatched), and rejection of Nullable changes.
func TestNominalAlterColumnSameDDLTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("tests multi-step DDL batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t, linkSteps(
				"CREATE TYPE org_id AS INT64",
				"CREATE TYPE event_at AS TIMESTAMP",
				"CREATE TABLE parents (id INT64, label STRING, PRIMARY KEY (id))",
				"CREATE TABLE children (id INT64, parent_id INT64, PRIMARY KEY (id), LINK parent (parent_id) TO parents ENFORCED, INDEX (parent_id))",
				"CREATE TABLE facts (at TIMESTAMP, v INT64, PRIMARY KEY (v))",
			)...)
			cl.batch(t, linkSteps(
				"INSERT INTO parents (id, label) VALUES (1, 'one'), (2, 'two')",
				"INSERT INTO children (id, parent_id) VALUES (10, 1)",
			)...)

			// Altering only parent or only child across a LINK fails at end of DDL tx with DEPENDENTS_EXIST.
			linkMismatch := failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "DEPENDENTS_EXIST",
				metadata: map[string]string{"objectType": "LINK", "objectName": "public.children.parent"},
			}
			cl.execDDLFails(t, linkMismatch, sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE org_id"))
			cl.execDDLFails(t, linkMismatch, sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE org_id"))

			// Changing Nullable during M <-> B switch is rejected with INVALID_REQUEST.
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"},
				sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE Nullable(org_id)"))

			// Updating both parent PK and child LINK column in the same DDL ExecuteTx succeeds,
			// as does switching a TIMESTAMP column between TIMESTAMP and nominal TIMESTAMP.
			cl.execDDL(t,
				sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE org_id"),
				sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE org_id"),
				sqlStep("ALTER TABLE facts ALTER COLUMN at SET DATA TYPE event_at"),
			)

			// Existing rows are readable with nominal column type public.org_id without rewrite.
			cl.checkBoth(t, "SELECT id, parent_id FROM children", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "parent_id", Type: "public.org_id"}},
				[]*osmiav1.Row{values(int64Value(10), int64Value(1))}, false)

			// Switching back to base types in the same DDL tx succeeds.
			cl.execDDL(t,
				sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE INT64"),
				sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE INT64"),
				sqlStep("ALTER TABLE facts ALTER COLUMN at SET DATA TYPE TIMESTAMP"),
			)
			cl.checkBoth(t, "SELECT id, parent_id FROM children", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "parent_id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(10), int64Value(1))}, false)
		},
	})
}

// TestNominalInteractiveConflicts verifies in-flight write TX_CONFLICT on
// nominal/base column SET DATA TYPE and DROP TYPE, while read-only transactions
// commit cleanly on their snapshot.
func TestNominalInteractiveConflicts(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)

		cl.execDDL(t, linkSteps(
			"CREATE TYPE org_id AS INT64",
			"CREATE TABLE parents (id INT64, label STRING, PRIMARY KEY (id))",
			"CREATE TABLE children (id INT64, parent_id INT64, PRIMARY KEY (id), LINK parent (parent_id) TO parents ENFORCED, INDEX (parent_id))",
			"CREATE TABLE log (id INT64, PRIMARY KEY (id))",
		)...)
		cl.batch(t, linkSteps(
			"INSERT INTO parents (id, label) VALUES (1, 'one'), (2, 'two')",
			"INSERT INTO children (id, parent_id) VALUES (10, 1)",
		)...)
		cl.execDDL(t,
			sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE org_id"),
			sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE org_id"),
		)

		// Interactive in-flight write conflicts when column type switches org_id -> INT64.
		tx1 := cl.begin(t, &osmiav1.BeginTx{})
		tx1.run(t, sqlStep("SELECT id, label FROM parents"))
		tx1.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))

		// Read-only interactive tx on old snapshot succeeds across DDL.
		ro := cl.begin(t, &osmiav1.BeginTx{})
		ro.run(t, sqlStep("SELECT id FROM parents"))

		cl.execDDL(t,
			sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE INT64"),
			sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE INT64"),
		)
		if got := ro.commit(t); got.code != 0 {
			t.Fatalf("read-only tx commit across nominal SET DATA TYPE = %v, want success", got)
		}
		wantError(t, "write tx across nominal->base SET DATA TYPE", tx1.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "TABLE", "objectName": "public.parents"})

		// Interactive in-flight write reading a nominal column conflicts with DROP TYPE (objectType=type, objectName=public.org_id).
		cl.execDDL(t,
			sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE org_id"),
			sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE org_id"),
		)
		tx2 := cl.begin(t, &osmiav1.BeginTx{})
		tx2.run(t, sqlStep("SELECT id FROM parents"))
		tx2.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
		cl.execDDL(t,
			sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE INT64"),
			sqlStep("ALTER TABLE children ALTER COLUMN parent_id SET DATA TYPE INT64"),
			sqlStep("DROP TYPE org_id"),
		)
		wantError(t, "write tx across DROP TYPE", tx2.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "TYPE", "objectName": "public.org_id"})
	}))
}

// TestScaleNominalAlterColumnIsZeroRewrite verifies that ALTER COLUMN ... SET
// DATA TYPE between a nominal type and its base scalar type performs an O(1)
// descriptor-only update independent of row count, leaving disk usage constant
// and all rows intact with zero errors.
func TestScaleNominalAlterColumnIsZeroRewrite(t *testing.T) {
	parallel(t)
	r := startReclaimServer(t)
	r.cl.execDDL(t, linkSteps(
		"CREATE TYPE item_id AS INT64",
		"CREATE TABLE small_items (id INT64, body STRING, PRIMARY KEY (id))",
		"CREATE TABLE large_items (id INT64, body STRING, PRIMARY KEY (id))",
	)...)

	insertRows := func(table string, total int) {
		t.Helper()
		const batchSize = 50
		payload := strings.Repeat("x", 512)
		for start := 0; start < total; start += batchSize {
			end := min(start+batchSize, total)
			var b strings.Builder
			fmt.Fprintf(&b, "INSERT INTO %s (id, body) VALUES ", table)
			for i := start; i < end; i++ {
				if i > start {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "(%d, '%s')", i+1, payload)
			}
			r.cl.batch(t, sqlStep(b.String()))
		}
	}

	const smallN = 10
	const largeN = 1000
	insertRows("small_items", smallN)
	insertRows("large_items", largeN)

	// Confirm the real work populated both tables completely before altering.
	r.cl.checkBoth(t, "SELECT count(*) FROM small_items", nil, []*osmiav1.Column{{Name: "", Type: "INT64"}}, int64Rows(smallN), false)
	r.cl.checkBoth(t, "SELECT count(*) FROM large_items", nil, []*osmiav1.Column{{Name: "", Type: "INT64"}}, int64Rows(largeN), false)

	// Measure KV disk space before and after repeated B -> M -> B switches on large_items.
	// A row-rewriting ALTER would multiply KV footprint by ~500 KiB per flip;
	// a descriptor-only ALTER keeps tableSpace growth negligible.
	spaceBefore := r.tableSpace(t)
	for range 4 {
		r.cl.execDDL(t,
			sqlStep("ALTER TABLE small_items ALTER COLUMN id SET DATA TYPE item_id"),
			sqlStep("ALTER TABLE large_items ALTER COLUMN id SET DATA TYPE item_id"),
		)
		r.cl.execDDL(t,
			sqlStep("ALTER TABLE small_items ALTER COLUMN id SET DATA TYPE INT64"),
			sqlStep("ALTER TABLE large_items ALTER COLUMN id SET DATA TYPE INT64"),
		)
	}
	spaceAfter := r.tableSpace(t)
	// 8 descriptor updates of ~100 bytes each cannot add more than 64 KiB even with WAL/KV overhead,
	// whereas rewriting 1000 x 512B rows 8 times would add ~4 MiB.
	const maxGrowthBytes = 256 << 10
	if growth := spaceAfter - spaceBefore; growth > maxGrowthBytes {
		t.Errorf("8 nominal<->base ALTER COLUMN flips grew KV space by %d bytes (before=%d after=%d), want <= %d bytes (zero rewrite)",
			growth, spaceBefore, spaceAfter, maxGrowthBytes)
	}

	// Verify all rows survived intact with zero errors.
	r.cl.checkBoth(t, "SELECT count(*) FROM large_items", nil, []*osmiav1.Column{{Name: "", Type: "INT64"}}, int64Rows(largeN), false)
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}
}
