package conformance

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestSharedTablesReadAfterWriteAndAccessControl verifies SHARED table DDL
// rules, system.tables.scope, immediate TX-4 read-after-write visibility
// from Shard 0 to tenanted Query/ExecuteTx/Transaction across distinct Data
// Shards, atomic writes of SHARED and GLOBAL tables in one transaction
// without a tenant, tenanted DML reading SHARED tables via subqueries, and INVALID_REQUEST
// rejections for tenanted writes to SHARED tables and tenanted access to
// non-SHARED non-tenant tables.
func TestSharedTablesReadAfterWriteAndAccessControl(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 2)

			// SHARED follows the closing parenthesis once, and not with TENANT KEY.
			for _, badDDL := range []string{
				"CREATE TABLE sh_dup (id INT64, PRIMARY KEY (id)) SHARED SHARED",
				"CREATE TABLE sh_both (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn) SHARED",
				"CREATE TABLE sh_inside (id INT64, SHARED, PRIMARY KEY (id))",
			} {
				got := cl.executeTx(t, sqlBatch(badDDL))
				if got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("%s = %v, want SQL_SYNTAX", badDDL, got)
				}
			}

			cl.execDDL(t,
				sqlStep("CREATE TABLE sh_plans (id INT64, name STRING, max_tasks INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE sh_private (id INT64, secret STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE sh_tasks (tn tk_string, id INT64, plan_id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)

			// Verify system.tables.scope reports SHARED only for sh_plans.
			got, res := cl.query(t, &osmiav1.QueryRequest{
				Sql: "SELECT table_name, scope FROM system.tables WHERE schema_name = 'public' ORDER BY table_name",
			})
			if got.code != 0 {
				t.Fatalf("Query system.tables = %v", got)
			}
			checkRowSet(t, "system.tables scope", res.GetColumns(), res.GetRows(),
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "scope", Type: "STRING"}},
				[]*osmiav1.Row{
					values(stringValue("sh_plans"), stringValue("SHARED")),
					values(stringValue("sh_private"), stringValue("GLOBAL")),
					values(stringValue("sh_tasks"), stringValue("TENANT")),
				},
				true,
			)

			// TX-4: INSERT on Shard 0 is immediately visible to tenanted Query and ExecuteTx.
			if got := cl.executeTx(t, sqlBatch(
				"INSERT INTO sh_plans (id, name, max_tasks) VALUES (1, 'starter', 10), (2, 'pro', 100)",
				"INSERT INTO sh_private (id, secret) VALUES (1, 'top-secret')",
			)); got.code != 0 {
				t.Fatalf("Shard 0 INSERT = %v", got)
			}
			// A transaction without a tenant writes a SHARED table and a
			// GLOBAL table together, or neither.
			got = cl.executeTx(t, sqlBatch(
				"INSERT INTO sh_plans (id, name, max_tasks) VALUES (3, 'ent', 1000)",
				"INSERT INTO sh_private (id, secret) VALUES (1, 'again')",
			))
			wantError(t, "a batch whose GLOBAL write fails after its SHARED write", got, connect.CodeAlreadyExists, "UNIQUE_VIOLATION",
				map[string]string{"stepIndex": "1", "objectType": "TABLE", "objectName": "public.sh_private", "constraint": "_pkey"})

			planCols := []*osmiav1.Column{
				{Name: "id", Type: "INT64"},
				{Name: "name", Type: "STRING"},
				{Name: "max_tasks", Type: "INT64"},
			}
			for _, tn := range tenants {
				cl.checkIn(t, tn, "SELECT id, name, max_tasks FROM sh_plans ORDER BY id", planCols, []*osmiav1.Row{
					values(int64Value(1), stringValue("starter"), int64Value(10)),
					values(int64Value(2), stringValue("pro"), int64Value(100)),
				}, true)
			}

			// TX-4: UPDATE on Shard 0 is immediately visible to tenanted Query/Tx.
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_plans SET max_tasks = 250 WHERE id = 2")); got.code != 0 {
				t.Fatalf("Shard 0 UPDATE = %v", got)
			}
			for _, tn := range tenants {
				cl.checkIn(t, tn, "SELECT id, name, max_tasks FROM sh_plans WHERE id = 2", planCols, []*osmiav1.Row{
					values(int64Value(2), stringValue("pro"), int64Value(250)),
				}, true)
			}

			// Tenanted DML reading SHARED table via INSERT ... SELECT, UPDATE subquery,
			// and DELETE subquery succeeds.
			cl.batchIn(t, tenants[0],
				sqlStep("INSERT INTO sh_tasks (id, plan_id, note) SELECT id, id, name FROM sh_plans WHERE id = 2"),
				sqlStep("UPDATE sh_tasks SET note = (SELECT name FROM sh_plans WHERE id = 1) WHERE id = 2"),
			)
			cl.checkIn(t, tenants[0], "SELECT id, plan_id, note FROM sh_tasks", []*osmiav1.Column{
				{Name: "id", Type: "INT64"}, {Name: "plan_id", Type: "INT64"}, {Name: "note", Type: "STRING"},
			}, []*osmiav1.Row{
				values(int64Value(2), int64Value(2), stringValue("starter")),
			}, true)
			cl.batchIn(t, tenants[0],
				sqlStep("DELETE FROM sh_tasks WHERE plan_id IN (SELECT id FROM sh_plans WHERE max_tasks = 250)"),
			)
			cl.checkIn(t, tenants[0], "SELECT id, plan_id, note FROM sh_tasks", []*osmiav1.Column{
				{Name: "id", Type: "INT64"}, {Name: "plan_id", Type: "INT64"}, {Name: "note", Type: "STRING"},
			}, nil, true)

			// TX-4: DELETE and TRUNCATE TABLE on Shard 0 are immediately visible.
			if got := cl.executeTx(t, sqlBatch("DELETE FROM sh_plans WHERE id = 1")); got.code != 0 {
				t.Fatalf("Shard 0 DELETE = %v", got)
			}
			cl.checkIn(t, tenants[1], "SELECT id, name, max_tasks FROM sh_plans", planCols, []*osmiav1.Row{
				values(int64Value(2), stringValue("pro"), int64Value(250)),
			}, true)
			if got := cl.executeTx(t, sqlBatch("TRUNCATE TABLE sh_plans")); got.code != 0 {
				t.Fatalf("Shard 0 TRUNCATE = %v", got)
			}
			cl.checkIn(t, tenants[0], "SELECT id, name, max_tasks FROM sh_plans", planCols, nil, true)

			// Tenanted writes / TRUNCATE on SHARED table fail with INVALID_REQUEST.
			for _, sql := range []string{
				"INSERT INTO sh_plans (id, name, max_tasks) VALUES (9, 'bad', 1)",
				"UPDATE sh_plans SET max_tasks = 1 WHERE id = 2",
				"DELETE FROM sh_plans WHERE id = 2",
				"TRUNCATE TABLE sh_plans",
			} {
				got := cl.executeTx(t, inTenant(tenants[0], sqlStep(sql)))
				wantError(t, "tenanted write "+sql, got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})
			}

			// Tenanted Query and ExecuteTx reject non-SHARED non-tenant table with INVALID_REQUEST.
			got, _ = cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tenants[0]), Sql: "SELECT id, secret FROM sh_private"})
			wantError(t, "tenanted Query non-SHARED", got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
			for _, sql := range []string{
				"SELECT id, secret FROM sh_private",
				"INSERT INTO sh_private (id, secret) VALUES (2, 'no')",
				"UPDATE sh_private SET secret = 'no' WHERE id = 1",
				"DELETE FROM sh_private WHERE id = 1",
				"TRUNCATE TABLE sh_private",
			} {
				got := cl.executeTx(t, inTenant(tenants[0], sqlStep(sql)))
				wantError(t, "tenanted non-SHARED "+sql, got, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "0"})
			}
		},
	})
}

// TestSharedTablesSnapshotStabilityAndConflictMetadata verifies TX-3
// multi-statement read-only snapshot stability on interactive transactions,
// accurate TX_CONFLICT metadata for concurrent Shard 0 INSERT/UPDATE/DELETE/
// TRUNCATE/DDL against tenanted write commits (PK, INDEX, UNIQUE, unified
// statement order), and absence of false conflicts on disjoint Shard 0 rows.
func TestSharedTablesSnapshotStabilityAndConflictMetadata(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("interactive transactions use the gRPC bidirectional stream"),
		config: AllConfigs(),
		send:   InteractiveOnly("snapshot pinning and conflict inspection use interactive transactions"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 2)
			tn := tenants[0]

			cl.execDDL(t,
				sqlStep("CREATE TABLE sh_plans (id INT64, code STRING, tier STRING, lim INT64, INDEX (tier), CONSTRAINT uq_code UNIQUE (code), PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE sh_orders (tn tk_string, id INT64, lim INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			if got := cl.executeTx(t, sqlBatch(
				"INSERT INTO sh_plans (id, code, tier, lim) VALUES (1, 'free', 'basic', 10), (2, 'pro', 'paid', 100)",
			)); got.code != 0 {
				t.Fatalf("seed sh_plans = %v", got)
			}
			cl.batchIn(t, tn, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (1, 10)"))

			// 1. TX-3: Multi-statement read-only interactive transaction sees a
			// stable pinned Shard 0 snapshot across concurrent Shard 0 mutations
			// and commits without conflict.
			ro := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			r1 := ro.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			if rows := r1.GetRows().GetRows(); len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != 10 {
				t.Fatalf("ro first read = %v, want 10", rows)
			}
			if got := cl.executeTx(t, sqlBatch(
				"UPDATE sh_plans SET lim = 20 WHERE id = 1",
				"INSERT INTO sh_plans (id, code, tier, lim) VALUES (3, 'ent', 'paid', 500)",
			)); got.code != 0 {
				t.Fatalf("concurrent Shard 0 write = %v", got)
			}
			r2 := ro.run(t, sqlStep("SELECT id, lim FROM sh_plans ORDER BY id"))
			if rows := r2.GetRows().GetRows(); len(rows) != 2 || rows[0].GetValues()[1].GetInt64Value() != 10 {
				t.Fatalf("ro second read saw concurrent Shard 0 writes: %v", rows)
			}
			if got, res := ro.call(t, "CommitTx", commitMessage); got.code != 0 || res.GetCommitted() == nil {
				t.Fatalf("read-only interactive commit = %v, want committed", got)
			}

			// 2. Non-overlapping Shard 0 write does NOT conflict with tenanted write commit.
			noConf := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = noConf.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_plans SET lim = 110 WHERE id = 2")); got.code != 0 {
				t.Fatalf("disjoint Shard 0 UPDATE = %v", got)
			}
			_ = noConf.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (2, 20)"))
			if got, res := noConf.call(t, "CommitTx", commitMessage); got.code != 0 || res.GetCommitted() == nil {
				t.Fatalf("disjoint Shard 0 write caused false conflict: %v", got)
			}

			// 3. Concurrent Shard 0 UPDATE on PK read -> TX_CONFLICT with PK metadata.
			pkTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = pkTx.run(t, sqlStep("SELECT lim FROM sh_plans AS p WHERE p.id = 1"))
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_plans SET lim = 25 WHERE id = 1")); got.code != 0 {
				t.Fatalf("Shard 0 UPDATE id=1 = %v", got)
			}
			_ = pkTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (3, 20)"))
			got, _ := pkTx.call(t, "CommitTx", commitMessage)
			wantError(t, "PK SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_plans",
				"keyType":      "PRIMARY_KEY",
				"rangeColumns": "id",
				"path":         "p",
			})

			// 4. Concurrent Shard 0 INSERT matching secondary INDEX read -> TX_CONFLICT with INDEX metadata.
			idxTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = idxTx.run(t, sqlStep("SELECT id FROM sh_plans WHERE tier = 'paid'"))
			if got := cl.executeTx(t, sqlBatch("INSERT INTO sh_plans (id, code, tier, lim) VALUES (4, 'biz', 'paid', 300)")); got.code != 0 {
				t.Fatalf("Shard 0 INSERT tier=paid = %v", got)
			}
			_ = idxTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (4, 300)"))
			got, _ = idxTx.call(t, "CommitTx", commitMessage)
			wantError(t, "INDEX SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_plans",
				"keyType":      "INDEX",
				"keyName":      "tier",
				"rangeColumns": "tier",
				"path":         "sh_plans",
			})

			// 5. Concurrent Shard 0 DELETE matching UNIQUE constraint read -> TX_CONFLICT with UNIQUE metadata.
			uqTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = uqTx.run(t, sqlStep("SELECT lim FROM sh_plans WHERE code = 'biz'"))
			if got := cl.executeTx(t, sqlBatch("DELETE FROM sh_plans WHERE id = 4")); got.code != 0 {
				t.Fatalf("Shard 0 DELETE id=4 = %v", got)
			}
			_ = uqTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (5, 300)"))
			got, _ = uqTx.call(t, "CommitTx", commitMessage)
			wantError(t, "UNIQUE SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_plans",
				"keyType":      "UNIQUE",
				"keyName":      "uq_code",
				"rangeColumns": "code",
				"path":         "sh_plans",
			})

			// 6. Unified statement-order attribution: Shard 0 read BEFORE Data Shard read
			// when both conflict -> attributes Shard 0 read; and vice versa.
			sharedFirst := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = sharedFirst.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			_ = sharedFirst.run(t, sqlStep("SELECT lim FROM sh_orders WHERE id = 1"))
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_plans SET lim = 30 WHERE id = 1")); got.code != 0 {
				t.Fatalf("Shard 0 UPDATE = %v", got)
			}
			cl.batchIn(t, tn, sqlStep("UPDATE sh_orders SET lim = 30 WHERE id = 1"))
			_ = sharedFirst.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (6, 30)"))
			got, _ = sharedFirst.call(t, "CommitTx", commitMessage)
			wantError(t, "shared-first unified conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_plans",
				"keyType":      "PRIMARY_KEY",
				"rangeColumns": "id",
				"path":         "sh_plans",
			})

			localFirst := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = localFirst.run(t, sqlStep("SELECT lim FROM sh_orders WHERE id = 1"))
			_ = localFirst.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_plans SET lim = 35 WHERE id = 1")); got.code != 0 {
				t.Fatalf("Shard 0 UPDATE = %v", got)
			}
			cl.batchIn(t, tn, sqlStep("UPDATE sh_orders SET lim = 35 WHERE id = 1"))
			_ = localFirst.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (7, 35)"))
			got, _ = localFirst.call(t, "CommitTx", commitMessage)
			wantError(t, "local-first unified conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_orders",
				"keyType":      "PRIMARY_KEY",
				"rangeColumns": "id",
				"path":         "sh_orders",
			})

			// 7. Concurrent Shard 0 TRUNCATE TABLE conflicts with tenanted write commit.
			truncTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = truncTx.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			if got := cl.executeTx(t, sqlBatch("TRUNCATE TABLE sh_plans")); got.code != 0 {
				t.Fatalf("Shard 0 TRUNCATE = %v", got)
			}
			_ = truncTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (8, 35)"))
			got, _ = truncTx.call(t, "CommitTx", commitMessage)
			wantError(t, "TRUNCATE SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType":   "TABLE",
				"objectName":   "public.sh_plans",
				"keyType":      "PRIMARY_KEY",
				"rangeColumns": "id",
				"path":         "sh_plans",
			})

			// 8. Concurrent ALTER TABLE DROP COLUMN and DROP TABLE on a read SHARED
			// table conflict on tenanted write commits.
			dropColTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = dropColTx.run(t, sqlStep("SELECT lim FROM sh_plans WHERE id = 1"))
			cl.execDDL(t, sqlStep("ALTER TABLE sh_plans DROP COLUMN lim"))
			_ = dropColTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (9, 35)"))
			got, _ = dropColTx.call(t, "CommitTx", commitMessage)
			wantError(t, "DROP COLUMN SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType": "TABLE",
				"objectName": "public.sh_plans",
			})

			dropTblTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tn)})
			_ = dropTblTx.run(t, sqlStep("SELECT id FROM sh_plans WHERE id = 1"))
			cl.execDDL(t, sqlStep("DROP TABLE sh_plans"))
			_ = dropTblTx.run(t, sqlStep("INSERT INTO sh_orders (id, lim) VALUES (10, 35)"))
			got, _ = dropTblTx.call(t, "CommitTx", commitMessage)
			wantError(t, "DROP TABLE SHARED conflict", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
				"objectType": "TABLE",
				"objectName": "public.sh_plans",
			})
		},
	})
}

// An interactive transaction of a tenant reads each SHARED table as it was
// at its begin, which a read-only one does too. A SHARED table that a commit
// of the Global Shard changed after the begin fails the first read of it in
// the transaction with TX_CONFLICT, also after the transaction read another
// SHARED table, and a transaction that runs again from its begin reads the
// change. A change of a SHARED table that the transaction does not read,
// and a change before its begin, fail nothing.
func TestAnInteractiveTransactionReadsTheSharedTablesOfItsBegin(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("interactive transactions use the gRPC bidirectional stream"),
		config: AllConfigs(),
		send:   InteractiveOnly("the test checks when a statement of an interactive transaction reads a SHARED table"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE rates (id INT64, rate INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE fees (id INT64, fee INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE bills (tn tk_string, id INT64, amount INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			cl.batch(t, sqlStep("INSERT INTO rates (id, rate) VALUES (1, 10)"), sqlStep("INSERT INTO fees (id, fee) VALUES (1, 1)"))
			conflict := failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{}}
			rate := []*osmiav1.Column{{Name: "rate", Type: "INT64"}}
			bump := func(table, col string) {
				t.Helper()
				cl.batch(t, sqlStep("UPDATE "+table+" SET "+col+" = "+col+" + 1 WHERE id = 1"))
			}
			for _, readOnly := range []bool{false, true} {
				// A change before the begin.
				bump("rates", "rate")
				tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), ReadOnly: readOnly})
				want := int64(11)
				if readOnly {
					want = 13
				}
				checkResult(t, "the read of rates after a change before the begin", tx.run(t, sqlStep("SELECT rate FROM rates WHERE id = 1")), rate, int64Rows(want), false)
				if got := tx.commit(t); got.code != 0 {
					t.Fatalf("the commit after a change before the begin = %v", got)
				}

				// A change after the begin of the table that the transaction reads.
				tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), ReadOnly: readOnly})
				bump("rates", "rate")
				got, _ := tx.execute(t, sqlStep("SELECT rate FROM rates WHERE id = 1"))
				checkFailure(t, "the first read of rates after a change after the begin", got, conflict)

				// A change after the begin of a table that the transaction reads
				// second.
				tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), ReadOnly: readOnly})
				bump("fees", "fee")
				checkResult(t, "the read of rates before the read of fees", tx.run(t, sqlStep("SELECT rate FROM rates WHERE id = 1")), rate, int64Rows(want+1), false)
				got, _ = tx.execute(t, sqlStep("SELECT fee FROM fees WHERE id = 1"))
				checkFailure(t, "the first read of fees after a change after the begin", got, conflict)
			}

			// A change of a table that the transaction does not read.
			tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a")})
			bump("fees", "fee")
			tx.run(t, sqlStep("INSERT INTO bills (id, amount) SELECT 1, rate FROM rates WHERE id = 1"))
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("the commit after a change of a table that it does not read = %v", got)
			}
			tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a")})
			tx.run(t, sqlStep("INSERT INTO bills (id, amount) VALUES (2, 0)"))
			bump("rates", "rate")
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("the commit that read no SHARED table = %v", got)
			}
			cl.checkIn(t, "a", "SELECT id, amount FROM bills ORDER BY id", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(14)), values(int64Value(2), int64Value(0))}, true)
		},
	})
}

// TestSharedTablesBatchAutoRetryOnConcurrentShard0Write verifies that a
// tenanted ExecuteTx batch that reads a SHARED table and writes a TENANT KEY
// table automatically retries on concurrent Shard 0 writes and commits the
// post-update value (TX-3).
func TestSharedTablesBatchAutoRetryOnConcurrentShard0Write(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("server-side batch retry uses ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 1)
			tn := tenants[0]

			cl.execDDL(t,
				sqlStep("CREATE TABLE sh_cfg (id INT64, rate INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE sh_bill (tn tk_string, id INT64, applied_rate INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			if got := cl.executeTx(t, sqlBatch("INSERT INTO sh_cfg (id, rate) VALUES (1, 10)")); got.code != 0 {
				t.Fatalf("seed sh_cfg = %v", got)
			}

			// Hold the tenanted batch right before commit so a concurrent Shard 0
			// UPDATE commits cleanly in between snapshot and commit.
			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":true}`)
			batchClient := newClient(t, s, c.entryPoint)
			var batchOutcome outcome
			calls := testworkers.Start(1, func(int) error {
				batchOutcome = batchClient.executeTx(t, inTenant(tn,
					sqlStep("INSERT INTO sh_bill (id, applied_rate) SELECT 1, rate FROM sh_cfg WHERE id = 1"),
				))
				return nil
			})
			control(`{"op":"stalled","kind":"disk","name":"` + faultBatchHold + `"}`)

			// Commit the Shard 0 update while the tenanted batch is held.
			if got := cl.executeTx(t, sqlBatch("UPDATE sh_cfg SET rate = 99 WHERE id = 1")); got.code != 0 {
				control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":false}`)
				_ = calls.Wait()
				t.Fatalf("Shard 0 concurrent UPDATE = %v", got)
			}
			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":false}`)
			if err := calls.Wait(); err != nil {
				t.Fatalf("wait held batch: %v", err)
			}
			if batchOutcome.code != 0 {
				t.Fatalf("retried batch outcome = %v, want success", batchOutcome)
			}

			// The retried batch must have written the updated rate (99), not stale 10.
			cl.checkIn(t, tn, "SELECT id, applied_rate FROM sh_bill", []*osmiav1.Column{
				{Name: "id", Type: "INT64"}, {Name: "applied_rate", Type: "INT64"},
			}, []*osmiav1.Row{
				values(int64Value(1), int64Value(99)),
			}, true)
		},
	})
}

// TestSharedTablesPagination verifies forward and backward key-order pagination
// over SHARED tables (both primary key and secondary INDEX order) from tenanted
// Query, ExecuteTx, and Transaction.
func TestSharedTablesPagination(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 1)
			tn := tenants[0]

			cl.execDDL(t, sqlStep("CREATE TABLE sh_cat (id INT64, grp STRING, INDEX (grp), PRIMARY KEY (id)) SHARED"))
			if got := cl.executeTx(t, sqlBatch(
				"INSERT INTO sh_cat (id, grp) VALUES (1, 'a'), (2, 'a'), (3, 'a'), (4, 'b'), (5, 'a')",
			)); got.code != 0 {
				t.Fatalf("seed sh_cat = %v", got)
			}

			// 1. Tenanted Query paginated forward and backward by PK.
			var pkIDs []int64
			var prevTok string
			tok := ""
			for {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{
					Tenant:    tenantKey(tn),
					Sql:       "SELECT id FROM sh_cat ORDER BY id",
					PageSize:  2,
					PageToken: tok,
				})
				if out.code != 0 {
					t.Fatalf("QueryPage PK = %v", out)
				}
				for _, row := range res.GetRows() {
					pkIDs = append(pkIDs, row.GetValues()[0].GetInt64Value())
				}
				if res.GetNextPageToken() == "" {
					prevTok = res.GetPrevPageToken()
					break
				}
				tok = res.GetNextPageToken()
			}
			if !slices.Equal(pkIDs, []int64{1, 2, 3, 4, 5}) {
				t.Fatalf("paginated PK Query = %v, want [1 2 3 4 5]", pkIDs)
			}
			if prevTok == "" {
				t.Fatal("expected non-empty prev_page_token on last page")
			}
			out, prevRes := queryPage(t, cl, &osmiav1.QueryRequest{
				Tenant:    tenantKey(tn),
				Sql:       "SELECT id FROM sh_cat ORDER BY id",
				PageSize:  2,
				PageToken: prevTok,
			})
			if out.code != 0 {
				t.Fatalf("QueryPage prev_page_token = %v", out)
			}
			var prevIDs []int64
			for _, row := range prevRes.GetRows() {
				prevIDs = append(prevIDs, row.GetValues()[0].GetInt64Value())
			}
			if !slices.Equal(prevIDs, []int64{3, 4}) {
				t.Fatalf("prev page rows = %v, want [3 4]", prevIDs)
			}

			// 2. Tenanted Query paginated by secondary INDEX.
			var idxIDs []int64
			tok = ""
			for {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{
					Tenant:    tenantKey(tn),
					Sql:       "SELECT id FROM sh_cat WHERE grp = 'a' ORDER BY id",
					PageSize:  2,
					PageToken: tok,
				})
				if out.code != 0 {
					t.Fatalf("QueryPage INDEX = %v", out)
				}
				for _, row := range res.GetRows() {
					idxIDs = append(idxIDs, row.GetValues()[0].GetInt64Value())
				}
				if res.GetNextPageToken() == "" {
					break
				}
				tok = res.GetNextPageToken()
			}
			if !slices.Equal(idxIDs, []int64{1, 2, 3, 5}) {
				t.Fatalf("paginated INDEX Query = %v, want [1 2 3 5]", idxIDs)
			}

			// 3. Tenanted transaction paginated SELECT in the active send mode
			// (ExecuteTx in batch mode, interactive Transaction in interactive mode).
			var txIDs []int64
			tok = ""
			for {
				st := cl.batchIn(t, tn, pageStep("SELECT id FROM sh_cat ORDER BY id", 2, tok))[0]
				for _, row := range st.GetRows().GetRows() {
					txIDs = append(txIDs, row.GetValues()[0].GetInt64Value())
				}
				if st.GetNextPageToken() == "" {
					break
				}
				tok = st.GetNextPageToken()
			}
			if !slices.Equal(txIDs, []int64{1, 2, 3, 4, 5}) {
				t.Fatalf("paginated tx = %v, want [1 2 3 4 5]", txIDs)
			}
		},
	})
}

// A server that keeps its data on the disk keeps the tenant types, the
// SHARED tables, the links, and the effect of PURGE TENANT when it starts
// again. After the start, a Query and a transaction of a tenant, and a
// CROSS TENANT query, read the SHARED rows that the Global Shard committed
// before it, also across a default LINK, with NULL for a target row that
// does not exist. An ENFORCED link still stops the DELETE of a row that it
// names and the DROP INDEX that it reads. A write of a SHARED table after
// the start shows at once in the reads of each tenant and of CROSS TENANT.
func TestTenantTypesSharedTablesAndLinksStayAfterARestart(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("the test starts the server again on its data directory"),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createWorkspaceID), sqlStep(createTKInt64),
				sqlStep("CREATE TABLE plans (id INT64, tier STRING, PRIMARY KEY (id), INDEX (tier)) SHARED"),
				sqlStep("CREATE TABLE projects (ws workspace_id, id INT64, plan_id INT64, PRIMARY KEY (ws, id), LINK plan (plan_id) TO plans) TENANT KEY (ws)"),
				sqlStep("CREATE TABLE tasks (ws workspace_id, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK project (ws, pid) TO projects ENFORCED) TENANT KEY (ws)"),
				sqlStep("CREATE TABLE members (org tk_int64, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"),
			)
			w1, w2, org := ofType("workspace_id", "w1"), ofType("workspace_id", "w2"), ofType("tk_int64", "7")
			cl.batch(t, sqlStep("INSERT INTO plans (id, tier) VALUES (1, 'gold'), (2, 'free')"))
			for _, ws := range []string{w1, w2} {
				cl.batchIn(t, ws, sqlStep("INSERT INTO projects (id, plan_id) VALUES (1, 1), (2, 9)"), sqlStep("INSERT INTO tasks (id, pid) VALUES (1, 1)"))
			}
			cl.batchIn(t, org, sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, w2, sqlStep("PURGE TENANT"))
			cl.batch(t, sqlStep("UPDATE plans SET tier = 'platinum' WHERE id = 1"))

			s = s.restart(t)
			cl = newClient(t, s, c.entryPoint)
			cl.checkView(t, "SELECT type_name, is_tenant FROM system.types WHERE type_name IN ('workspace_id', 'tk_int64') ORDER BY type_name", nil,
				columnsOf(t, systemviews.Types, "type_name", "is_tenant"), []*osmiav1.Row{
					values(stringValue("tk_int64"), boolValue(true)), values(stringValue("workspace_id"), boolValue(true)),
				}, true)
			cl.checkView(t, "SELECT object_name, link_name, is_enforced FROM system.links ORDER BY object_name", nil,
				columnsOf(t, systemviews.Links, "object_name", "link_name", "is_enforced"), []*osmiav1.Row{
					values(stringValue("projects"), stringValue("plan"), boolValue(false)), values(stringValue("tasks"), stringValue("project"), boolValue(true)),
				}, true)
			plans := func(tier string) []*osmiav1.Row {
				return []*osmiav1.Row{values(int64Value(1), stringValue(tier)), values(int64Value(2), stringValue("free"))}
			}
			planCols := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "tier", Type: "STRING"}}
			paths := "SELECT p.ws, p.id, p.plan.tier AS tier FROM projects AS p ORDER BY p.ws, p.id"
			pathCols := []*osmiav1.Column{{Name: "ws", Type: "public.workspace_id"}, {Name: "id", Type: "INT64"}, {Name: "tier", Type: "Nullable(STRING)"}}
			pathRows := func(tier string) []*osmiav1.Row {
				return []*osmiav1.Row{values(stringValue("w1"), int64Value(1), stringValue(tier)), values(stringValue("w1"), int64Value(2), nullValue())}
			}
			check := func(tier string) {
				t.Helper()
				cl.checkIn(t, w1, "SELECT id, tier FROM plans ORDER BY id", planCols, plans(tier), true)
				cl.checkIn(t, w1, "SELECT id FROM plans WHERE tier = '"+tier+"'", planCols[:1], int64Rows(1), false)
				cl.checkIn(t, w1, paths, pathCols, pathRows(tier), true)
				cl.checkQueryIn(t, "", "CROSS TENANT "+paths, pathCols, pathRows(tier), true)
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT p.ws, p.id FROM projects AS p WHERE p.plan_id IN (SELECT id FROM plans WHERE tier = '"+tier+"')",
					pathCols[:2], []*osmiav1.Row{values(stringValue("w1"), int64Value(1))}, false)
			}
			check("platinum")
			cl.checkIn(t, w2, "SELECT id FROM projects", planCols[:1], nil, false)
			cl.checkIn(t, org, "SELECT id FROM members", planCols[:1], int64Rows(1), false)
			cl.failsIn(t, w1, wantLinked("public.tasks.project"), sqlStep("DELETE FROM projects WHERE id = 1"))
			cl.execDDLFails(t, dependents("LINK", "public.tasks.project"), sqlStep("ALTER TABLE tasks DROP INDEX (pid)"))

			cl.batch(t, sqlStep("UPDATE plans SET tier = 'silver' WHERE id = 1"))
			check("silver")
		},
	})
}
