package conformance

import (
	"fmt"
	"testing"
	"uuid"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file read the views of the namespace system that list
// the server and the definitions, and check that a statement cannot write
// in the namespace, and that a transaction cannot read a view.

// viewColumns returns the columns of the view v, as the list of the views
// gives them.
func viewColumns(v systemviews.View) []*osmiav1.Column {
	var out []*osmiav1.Column
	for _, c := range v.Columns() {
		out = append(out, &osmiav1.Column{Name: c.Name(), Type: c.TypeName()})
	}
	return out
}

// The tables of the tests of this file: docs has a tenant column and two
// indexes, and plans has a primary key with a name and a unique
// constraint.
const (
	createViewDocs  = "CREATE TABLE docs (tenant_id tk_string, id INT64, total Nullable(DECIMAL(12, 2)), tags Array(STRING), PRIMARY KEY (id), INDEX (total), INDEX (tags)) TENANT KEY (tenant_id)"
	createViewPlans = "CREATE TABLE plans (id INT64, name STRING, CONSTRAINT plans_key PRIMARY KEY (id), UNIQUE (name, id))"
)

// The views of the definitions list the namespaces, with public and system,
// and each table with its scope and its tenant key, its columns with their
// types as a statement writes them, its single-column secondary indexes
// with column_name, multi_valued, and key_encoding_version, and its
// constraints with their columns in order and the names that the DB gives.
// A table with rows has rows and bytes in system.table_stats. Each view has
// the columns of the list of the views.
func TestSystemViewsListTheDefinitions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString), sqlStep(createViewDocs),
				sqlStep(createViewPlans),
			)
			cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, 2.50, ARRAY['x'])"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO docs (id, total, tags) VALUES (2, NULL, ARRAY[])"))
			str, u64, null := stringValue, uint64Value, nullValue
			cl.checkView(t, "SELECT * FROM system.schemas", nil, viewColumns(systemviews.Schemas), []*osmiav1.Row{
				values(str("public"), boolValue(true)),
				values(str("system"), boolValue(true)),
			}, false)
			cl.checkView(t, "SELECT * FROM system.columns", nil, viewColumns(systemviews.Columns), []*osmiav1.Row{
				values(str("public"), str("TABLE"), str("docs"), str("tenant_id"), u64(1), str("public.tk_string"), boolValue(false), null(), null(), boolValue(false)),
				values(str("public"), str("TABLE"), str("docs"), str("id"), u64(2), str("INT64"), boolValue(false), null(), null(), boolValue(false)),
				values(str("public"), str("TABLE"), str("docs"), str("total"), u64(3), str("Nullable(DECIMAL(12, 2))"), boolValue(true), null(), null(), boolValue(false)),
				values(str("public"), str("TABLE"), str("docs"), str("tags"), u64(4), str("Array(STRING)"), boolValue(false), null(), null(), boolValue(false)),
				values(str("public"), str("TABLE"), str("plans"), str("id"), u64(1), str("INT64"), boolValue(false), null(), null(), boolValue(false)),
				values(str("public"), str("TABLE"), str("plans"), str("name"), u64(2), str("STRING"), boolValue(false), null(), null(), boolValue(false)),
			}, false)
			cl.checkView(t, "SELECT * FROM system.indexes", nil, viewColumns(systemviews.Indexes), []*osmiav1.Row{
				values(str("public"), str("TABLE"), str("docs"), str("tags"), boolValue(true), u64(1)),
				values(str("public"), str("TABLE"), str("docs"), str("total"), boolValue(false), u64(1)),
			}, true)
			cl.checkView(t, "SELECT * FROM system.constraints", nil, viewColumns(systemviews.Constraints), []*osmiav1.Row{
				values(str("public"), str("TABLE"), str("docs"), str("_pkey"), str("PRIMARY_KEY"), arrayValue(str("id")), null(), u64(1)),
				values(str("public"), str("TABLE"), str("plans"), str("plans_key"), str("PRIMARY_KEY"), arrayValue(str("id")), null(), u64(1)),
				values(str("public"), str("TABLE"), str("plans"), str("_name_id_key"), str("UNIQUE"), arrayValue(str("name"), str("id")), null(), u64(1)),
			}, false)
			cl.checkView(t, "SELECT * FROM system.tables", nil, viewColumns(systemviews.Tables), []*osmiav1.Row{
				values(str("public"), str("docs"), str("TENANT"), str("public.tk_string"), str("tenant_id"), null()),
				values(str("public"), str("plans"), str("GLOBAL"), null(), null(), null()),
			}, false)
			stats := viewColumns(systemviews.TableStats)
			cl.checkView(t, "SELECT schema_name, table_name, scope, row_count > 0, size_bytes > 0 FROM system.table_stats", nil,
				[]*osmiav1.Column{stats[0], stats[1], stats[2], {Type: "BOOL"}, {Type: "BOOL"}}, []*osmiav1.Row{
					values(str("public"), str("docs"), str("TENANT"), boolValue(true), boolValue(true)),
					values(str("public"), str("plans"), str("GLOBAL"), boolValue(false), boolValue(false)),
				}, false)
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.tables"})
			if got.code != 0 {
				t.Fatalf("Query of system.tables = %v, want columns", got)
			}
			checkRowSet(t, "the columns of system.tables", res.GetColumns(), nil, viewColumns(systemviews.Tables), nil, false)
			qgot, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.table_tenants"})
			if qgot.code != 0 {
				t.Fatalf("Query of system.table_tenants = %v, want columns", qgot)
			}
			checkRowSet(t, "the columns of system.table_tenants", qres.GetColumns(), nil, viewColumns(systemviews.TableTenants), nil, false)
		},
	})
}

// system.columns, system.constraints, and system.links show the Streams and
// the Queues next to the tables, with the object_type STREAM or QUEUE: the
// columns that their definitions declare, without the system columns of
// the events, their CHECK constraints, and their LINKs, which are not
// ENFORCED. system.streams and system.queues show the scope of each, and
// the tenant type and the column of its TENANT KEY, NULL without one.
func TestSystemViewsListTheStreamsAndTheQueues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test reads the views with Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString), sqlStep(createTKInt64),
				sqlStep("CREATE TABLE regions (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM audit (ws tk_string, note STRING DEFAULT 'none', CONSTRAINT noted CHECK (note <> '')) TENANT KEY (ws)"),
				sqlStep("CREATE QUEUE welcome (region INT64, doubled INT64 AS (region * 2) STORED, LINK r (region) TO regions)"),
				sqlStep("CREATE QUEUE tasks (org tk_int64, n INT64, CONSTRAINT positive CHECK (n > 0)) TENANT KEY (org)"),
			)
			str, u64, null, no := stringValue, uint64Value, nullValue, boolValue(false)
			column := func(objectType, object, name string, pos uint64, typ string, def, gen *osmiav1.Value) *osmiav1.Row {
				return values(str("public"), str(objectType), str(object), str(name), u64(pos), str(typ), no, def, gen, no)
			}
			cl.checkView(t, "SELECT * FROM system.columns", nil, viewColumns(systemviews.Columns), []*osmiav1.Row{
				column("QUEUE", "tasks", "org", 1, "public.tk_int64", null(), null()),
				column("QUEUE", "tasks", "n", 2, "INT64", null(), null()),
				column("QUEUE", "welcome", "region", 1, "INT64", null(), null()),
				column("QUEUE", "welcome", "doubled", 2, "INT64", null(), str("region * 2")),
				column("STREAM", "audit", "ws", 1, "public.tk_string", null(), null()),
				column("STREAM", "audit", "note", 2, "STRING", str("'none'"), null()),
				column("TABLE", "regions", "id", 1, "INT64", null(), null()),
			}, false)
			cl.checkView(t, "SELECT * FROM system.constraints", nil, viewColumns(systemviews.Constraints), []*osmiav1.Row{
				values(str("public"), str("QUEUE"), str("tasks"), str("positive"), str("CHECK"), arrayValue(), str("n > 0"), null()),
				values(str("public"), str("STREAM"), str("audit"), str("noted"), str("CHECK"), arrayValue(), str("note <> ''"), null()),
				values(str("public"), str("TABLE"), str("regions"), str("_pkey"), str("PRIMARY_KEY"), arrayValue(str("id")), null(), u64(1)),
			}, false)
			cl.checkView(t, "SELECT * FROM system.links", nil, viewColumns(systemviews.Links), []*osmiav1.Row{
				values(str("public"), str("QUEUE"), str("welcome"), str("r"), arrayValue(str("region")), str("public"), str("regions"), no, arrayValue(str("id"))),
			}, false)
			cl.checkView(t, "SELECT schema_name, stream_name, scope, tenant_type, tenant_key_column FROM system.streams", nil,
				columnsOf(t, systemviews.Streams, "schema_name", "stream_name", "scope", "tenant_type", "tenant_key_column"), []*osmiav1.Row{
					values(str("public"), str("audit"), str("TENANT"), str("public.tk_string"), str("ws")),
				}, false)
			cl.checkView(t, "SELECT schema_name, queue_name, scope, tenant_type, tenant_key_column FROM system.queues", nil,
				columnsOf(t, systemviews.Queues, "schema_name", "queue_name", "scope", "tenant_type", "tenant_key_column"), []*osmiav1.Row{
					values(str("public"), str("tasks"), str("TENANT"), str("public.tk_int64"), str("org")),
					values(str("public"), str("welcome"), str("GLOBAL"), null(), null()),
				}, false)
		},
	})
}

// system.table_tenants has a row for each tenant with rows in a table with
// a tenant column, with its tenant type, in a CROSS TENANT query. A Query
// with a tenant sees the row of its tenant alone.
func TestSystemTableTenantsShowsTheTenantsOfTheQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createViewDocs), sqlStep(createViewPlans))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'p')"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, NULL, ARRAY[]), (2, 1, ARRAY['y'])"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO docs (id, total, tags) VALUES (3, NULL, ARRAY[])"))

			const tenants = "SELECT schema_name, table_name, tenant_type, tenant, row_count > 0, size_bytes > 0 FROM system.table_tenants"
			columns := viewColumns(systemviews.TableTenants)
			columns = []*osmiav1.Column{columns[0], columns[1], columns[2], columns[3], {Type: "BOOL"}, {Type: "BOOL"}}
			row := func(tn string) *osmiav1.Row {
				return values(stringValue("public"), stringValue("docs"), stringValue("public.tk_string"), stringValue(tn), boolValue(true), boolValue(true))
			}
			cl.checkQueryIn(t, "", "CROSS TENANT "+tenants, columns, []*osmiav1.Row{row("a"), row("b")}, false)
			cl.checkQueryIn(t, "a", tenants, columns, []*osmiav1.Row{row("a")}, false)
			cl.checkQueryIn(t, "c", tenants, columns, nil, false)
		},
	})
}

// A view shows a definition after its commit, and a catalog transaction
// that fails leaves no definition in the views.
func TestSystemViewsShowTheCommittedDefinitions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test reads system views, which Query alone reads"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const names = "SELECT object_name, column_name FROM system.columns"
			columns := viewColumns(systemviews.Columns)[2:4]
			cl.checkView(t, names, nil, columns, nil, false)
			cl.execDDL(t, sqlStep(createViewPlans))
			plans := []*osmiav1.Row{values(stringValue("plans"), stringValue("id")), values(stringValue("plans"), stringValue("name"))}
			cl.checkView(t, names, nil, columns, plans, false)

			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.plans"}},
				sqlStep("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"),
				sqlStep(createViewPlans))
			cl.checkView(t, names, nil, columns, plans, false)
		},
	})
}

// The namespace system is read-only: a statement that writes in a view, or
// creates, changes, or drops an object in the namespace, or drops the
// namespace, fails with INVALID_REQUEST, also with IF EXISTS and IF NOT
// EXISTS. A name that no view has fails as a table that does not exist.
// Each view of the list of the views returns its columns, or fails with
// UNIMPLEMENTED when the server does not build it.
func TestSystemViewsAreReadOnly(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			readOnly := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"INSERT INTO system.schemas (schema_name, built_in) VALUES ('x', FALSE)",
				"INSERT INTO system.schemas (schema_name, built_in) SELECT * FROM system.schemas",
				"UPDATE system.tables SET table_name = 'x'",
				"DELETE FROM system.columns",
				"TRUNCATE TABLE system.indexes",
			} {
				cl.fails(t, readOnly, sqlStep(sql))
			}
			for _, sql := range []string{
				"CREATE TABLE system.t (id INT64, PRIMARY KEY (id))",
				"CREATE TABLE IF NOT EXISTS system.tables (id INT64, PRIMARY KEY (id))",
				"DROP TABLE system.tables",
				"DROP TABLE IF EXISTS system.tables",
				"DROP TABLE IF EXISTS system.nope",
				"DROP SCHEMA system",
				"DROP SCHEMA IF EXISTS system CASCADE",
			} {
				cl.execDDLFails(t, readOnly, sqlStep(sql))
			}
			cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "system.nope"}}, sqlStep("SELECT * FROM system.nope"))
			// LIMIT 0 reads the columns alone: the values of a view, such
			// as the free space of the disk, differ between the runs.
			for _, v := range systemviews.All() {
				sql := "SELECT * FROM " + v.String() + " LIMIT 0"
				if crossTenantOnlyViews[v] {
					sql = "CROSS TENANT " + sql
				}
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				if got.code == connect.CodeUnimplemented {
					continue
				}
				if got.code != 0 {
					t.Errorf("Query of %s = %v, want its rows or UNIMPLEMENTED", sql, got)
					continue
				}
				checkRowSet(t, "the columns of "+v.String(), res.GetColumns(), nil, viewColumns(v), nil, false)
			}
			cl.checkView(t, "SELECT schema_name FROM system.schemas WHERE schema_name = 'system'", nil,
				viewColumns(systemviews.Schemas)[:1], []*osmiav1.Row{values(stringValue("system"))}, false)
		},
	})
}

// crossTenantOnlyViews are the views that require a CROSS TENANT query when
// queried without a tenant: the per-tenant views and the views of the
// operation of every tenant.
var crossTenantOnlyViews = map[systemviews.View]bool{
	systemviews.TableTenants:    true,
	systemviews.EventTenants:    true,
	systemviews.StreamTenants:   true,
	systemviews.QueueTenants:    true,
	systemviews.ConsumerTenants: true,
	systemviews.TenantFences:    true,
	systemviews.Outbox:          true,
	systemviews.TenantStats:     true,
}

// Each view answers a Query in the modes that its kind takes, and fails
// with INVALID_REQUEST in the others. A view of the definitions or of the
// whole server answers a Query without a tenant alone: a Query with a
// tenant and a CROSS TENANT query fail, also when the CROSS TENANT query
// reads a table with TENANT KEY too. A view of the tenants answers a Query
// with a tenant and a CROSS TENANT query, and a Query without a tenant
// fails. A view of the operation of every tenant answers a CROSS TENANT
// query alone. CROSS TENANT EXCLUDING FENCED reads no view. No transaction
// reads a view of these kinds, also with a tenant and read-only. The view of
// the counters, system.auto_increments, answers a Query in each mode, and a
// read-only transaction with a tenant and without one, but no transaction
// that may write.
func TestEachSystemViewAnswersInTheModesOfItsKind(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("read_only is a field of ExecuteTxRequest; the test sends its interactive transactions on gRPC itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := newClient(t, s, entryGRPC)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createViewDocs))
			cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, NULL, ARRAY[])"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			inTx := func(v systemviews.View) {
				t.Helper()
				sql := "SELECT * FROM " + v.String() + " LIMIT 0"
				for _, tenant := range []string{"", "a"} {
					for _, readOnly := range []bool{false, true} {
						res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tenant), ReadOnly: readOnly, Steps: []*osmiav1.SqlStep{sqlStep(sql)}})
						checkFailure(t, fmt.Sprintf("a batch with the tenant %q and read_only %v of %s", tenant, readOnly, sql), record(t, "ExecuteTx", res, err), stepFailure(invalid, 1))
					}
				}
				tx := g.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), ReadOnly: true})
				got, _ := tx.execute(t, sqlStep(sql))
				checkFailure(t, "a read-only transaction of the tenant a of "+sql, got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}})
			}
			perTenant := map[systemviews.View]bool{systemviews.TableTenants: true, systemviews.EventTenants: true, systemviews.StreamTenants: true, systemviews.QueueTenants: true, systemviews.ConsumerTenants: true}
			for _, v := range []systemviews.View{
				systemviews.Schemas, systemviews.Types, systemviews.Tables, systemviews.TableStats, systemviews.Columns,
				systemviews.Constraints, systemviews.Links, systemviews.Indexes, systemviews.Events, systemviews.EventStats, systemviews.Streams, systemviews.StreamStats,
				systemviews.Queues, systemviews.QueueStats, systemviews.Consumers, systemviews.ConsumerStats, systemviews.Schedules,
				systemviews.Server, systemviews.Queries, systemviews.Watches, systemviews.StatementStats, systemviews.TableTenants, systemviews.EventTenants, systemviews.StreamTenants, systemviews.QueueTenants, systemviews.ConsumerTenants,
				systemviews.TenantFences, systemviews.Outbox, systemviews.TenantStats,
			} {
				sql := "SELECT * FROM " + v.String() + " LIMIT 0"
				cross := "CROSS TENANT " + sql
				// Each pair is a tenant and a query.
				answers := [][2]string{{"", sql}}
				fails := [][2]string{{"a", sql}, {"", cross}, {"", "CROSS TENANT SELECT id FROM docs WHERE EXISTS (SELECT 1 FROM " + v.String() + ")"}}
				switch {
				case perTenant[v]:
					answers = [][2]string{{"a", sql}, {"", cross}}
					fails = [][2]string{{"", sql}}
				case crossTenantOnlyViews[v]:
					answers = [][2]string{{"", cross}}
					fails = [][2]string{{"a", sql}, {"", sql}}
				}
				if perTenant[v] || crossTenantOnlyViews[v] {
					fails = append(fails, [2]string{"", "CROSS TENANT EXCLUDING FENCED " + sql})
				}
				for _, a := range answers {
					cl.checkQueryIn(t, a[0], a[1], viewColumns(v), nil, false)
				}
				for _, f := range fails {
					cl.queryFailsIn(t, f[0], f[1], invalid)
				}
				inTx(v)
			}

			counters := systemviews.AutoIncrements
			sql := "SELECT * FROM " + counters.String() + " LIMIT 0"
			for _, a := range [][2]string{{"a", sql}, {"", sql}, {"", "CROSS TENANT " + sql}} {
				cl.checkQueryIn(t, a[0], a[1], viewColumns(counters), nil, false)
			}
			cl.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED "+sql, invalid)
			for _, tenant := range []string{"", "a"} {
				for _, readOnly := range []bool{false, true} {
					res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tenant), ReadOnly: readOnly, Steps: []*osmiav1.SqlStep{sqlStep(sql)}})
					got := record(t, "ExecuteTx", res, err)
					what := fmt.Sprintf("a batch with the tenant %q and read_only %v of %s", tenant, readOnly, sql)
					if readOnly {
						if got.code != 0 {
							t.Errorf("%s = %v, want its result", what, got)
						}
						continue
					}
					checkFailure(t, what, got, stepFailure(invalid, 1))
				}
				tx := g.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tenant), ReadOnly: true})
				tx.run(t, sqlStep(sql))
				if got := tx.commit(t); got.code != 0 {
					t.Errorf("the commit of a read-only transaction of the tenant %q that read %s = %v, want committed", tenant, sql, got)
				}
				tx = g.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tenant)})
				got, _ := tx.execute(t, sqlStep(sql))
				checkFailure(t, fmt.Sprintf("a transaction of the tenant %q that may write of %s", tenant, sql), got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}})
			}
		},
	})
}

// system.server has one row: the versions of the build, whether the server
// runs in memory, the free space of its data directory, which is NULL for
// a server in memory, and the memory limit that GOMEMLIMIT gives.
func TestSystemServerShowsTheServer(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test reads system views, which Query alone reads"),
		run: func(t *testing.T, c combination) {
			env := []string{"GOMEMLIMIT=100MiB"}
			s := startInWithEnv(t, c.configuration, env)
			cl := newClient(t, s, c.entryPoint)
			info, err := cl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			if err != nil {
				t.Fatalf("GetServerInfo: %v", err)
			}
			tzSrc, err := loadTZRef()
			if err != nil {
				t.Fatalf("load tzdata reference: %v", err)
			}
			ucdVer := ucdVersionFromTestdata(t)
			inMemory := c.configuration == configInMemory
			const sql = "SELECT version, format_version, feature_level, finalized, min_downgrade_version, tzdata_version, unicode_version, " +
				"disk_free_bytes > 0, disk_write_stop_bytes > 0, disk_space_low, backup_pending_wal_bytes, backup_lag, " +
				"database_id IS NOT NULL, history_number, history_id IS NOT NULL, backup_halt_reason, backup_restorable_from, backup_restorable_to, " +
				"in_memory, memory_limit_bytes, outbox_paused, background_paused FROM system.server"
			all := viewColumns(systemviews.Server)
			columns := append(append([]*osmiav1.Column{}, all[:7]...), &osmiav1.Column{Type: "Nullable(BOOL)"}, &osmiav1.Column{Type: "BOOL"})
			columns = append(columns, all[9:12]...)
			columns = append(columns, &osmiav1.Column{Type: "BOOL"})
			columns = append(columns, all[13], &osmiav1.Column{Type: "BOOL"})
			columns = append(columns, all[15:]...)
			free := boolValue(true)
			stopPositive := boolValue(true)
			if inMemory {
				free = nullValue()
				stopPositive = boolValue(false)
			}
			// Each server has a random history ID, so the recorded query,
			// which the entry points must answer alike, does not select it.
			ids := cl.queryNotRecorded(t, "", "SELECT history_id FROM system.server")
			if len(ids) != 1 {
				t.Fatalf("system.server has %d rows, want 1", len(ids))
			}
			historyID, err := uuid.Parse(ids[0].GetValues()[0].GetUuidValue())
			if err != nil || historyID == uuid.Nil() {
				t.Fatalf("history_id = %v (%v), want a UUID that is not zero", ids[0].GetValues()[0], err)
			}
			cl.checkView(t, sql, nil, columns, []*osmiav1.Row{values(
				stringValue(info.GetVersion()), uint64Value(1), uint64Value(uint64(info.GetFeatureLevel())), boolValue(true),
				stringValue(info.GetVersion()), stringValue(tzSrc.Version), stringValue(ucdVer),
				free, stopPositive, boolValue(false), uint64Value(0), nullValue(),
				boolValue(true), uint64Value(1), boolValue(true), nullValue(), nullValue(), nullValue(),
				boolValue(inMemory), uint64Value(100<<20), boolValue(false), boolValue(false),
			)}, false)
		},
	})
}

// system.indexes lists every declared single-column secondary index, and a
// LINK adds none, with schema_name, object_type, object_name, column_name,
// multi_valued, and key_encoding_version, ordered by (schema_name,
// object_name, column_name). system.links lists each link with whether it
// is ENFORCED.
func TestSystemIndexesOrderingAndLinkIndexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA alpha"),
				sqlStep("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE z_tbl (id INT64, parent INT64, z_col INT64, a_arr Array(STRING), PRIMARY KEY (id), INDEX (z_col), INDEX (a_arr), LINK parent_link (parent) TO parents ENFORCED, INDEX (parent))"),
				sqlStep("CREATE TABLE a_tbl (id INT64, parent Nullable(INT64), m_col STRING, PRIMARY KEY (id), INDEX (m_col), LINK parent_link (parent) TO parents ENFORCED, INDEX (parent))"),
				sqlStep("CREATE TABLE alpha.b_tbl (id INT64, tags Array(INT64), b_col INT64, PRIMARY KEY (id), INDEX (tags), INDEX (b_col))"),
				sqlStep("CREATE TABLE link_only (id INT64, parent INT64, PRIMARY KEY (id), LINK parent_link (parent) TO parents ENFORCED, INDEX (parent), LINK soft_link (parent) TO parents)"),
			)
			str, u64 := stringValue, uint64Value
			cl.checkView(t, "SELECT * FROM system.indexes", nil, viewColumns(systemviews.Indexes), []*osmiav1.Row{
				values(str("alpha"), str("TABLE"), str("b_tbl"), str("b_col"), boolValue(false), u64(1)),
				values(str("alpha"), str("TABLE"), str("b_tbl"), str("tags"), boolValue(true), u64(1)),
				values(str("public"), str("TABLE"), str("a_tbl"), str("m_col"), boolValue(false), u64(1)),
				values(str("public"), str("TABLE"), str("a_tbl"), str("parent"), boolValue(false), u64(1)),
				values(str("public"), str("TABLE"), str("link_only"), str("parent"), boolValue(false), u64(1)),
				values(str("public"), str("TABLE"), str("z_tbl"), str("a_arr"), boolValue(true), u64(1)),
				values(str("public"), str("TABLE"), str("z_tbl"), str("parent"), boolValue(false), u64(1)),
				values(str("public"), str("TABLE"), str("z_tbl"), str("z_col"), boolValue(false), u64(1)),
			}, true)
			links := viewColumns(systemviews.Links)
			cl.checkView(t, "SELECT object_name, link_name, is_enforced FROM system.links WHERE object_name IN ('a_tbl', 'link_only')", nil,
				[]*osmiav1.Column{links[2], links[3], links[7]}, []*osmiav1.Row{
					values(str("a_tbl"), str("parent_link"), boolValue(true)),
					values(str("link_only"), str("parent_link"), boolValue(true)),
					values(str("link_only"), str("soft_link"), boolValue(false)),
				}, false)
			cl.checkBoth(t, "EXPLAIN SELECT id FROM link_only WHERE parent = 1", nil, explainColumns, []*osmiav1.Row{
				keyRead("link_only", "INDEX", "parent", "parent"),
			}, true)
		},
	})
}

// checkView runs the query sql, which reads a view of the namespace
// system, with Query and the parameters params, and fails the test when it
// does not return columns and want. A transaction cannot read a view.
func (c *client) checkView(t *testing.T, sql string, params []*osmiav1.Value, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	c.checkQueryParamsIn(t, "", sql, params, columns, want, ordered)
}

// system.auto_increments shows a row for each counter that gave a number:
// the counters of the tenant of a Query with a tenant, the counters of the
// tables without TENANT KEY to a Query without a tenant, and both, of every
// tenant, also a fenced one, to a CROSS TENANT query. A counter that gave
// no number has no row.
func TestSystemViewsShowTheCountersOfTheModeOfTheQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test reads the view with Query; the batches only raise the counters"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNumberedOrders), sqlStep(createNumberedLines), sqlStep(createTKString), sqlStep(createNumberedNotes))
			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 7"))
			cl.batchIn(t, "a", sqlStep("SET AUTO_INCREMENT ON notes (id) = 3"))
			cl.batchIn(t, "b", sqlStep("SET AUTO_INCREMENT ON notes (id) = 5"))
			cl.batchIn(t, "c", sqlStep("SET AUTO_INCREMENT ON notes (id) = 0"))
			fence := &osmiav1.ExecuteTxRequest{Tenant: tenantKey("b"), FenceToken: fenceToken("counters"), Steps: sqlSteps("FENCE TENANT")}
			if res, err := cl.rawTx(t.Context(), fence); record(t, "ExecuteTx", res, err).code != 0 {
				t.Fatalf("FENCE TENANT of the tenant b: %v", err)
			}
			const view = "SELECT table_name, tenant, last_value FROM system.auto_increments"
			cl.checkQueryIn(t, "a", view, counterColumns, []*osmiav1.Row{autoIncrementRow("notes", "a", 3)}, false)
			cl.checkQueryIn(t, "c", view, counterColumns, nil, false)
			cl.checkQueryIn(t, "", view, counterColumns, []*osmiav1.Row{autoIncrementRow("orders", "", 7)}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT "+view, counterColumns, []*osmiav1.Row{
				autoIncrementRow("orders", "", 7), autoIncrementRow("notes", "a", 3), autoIncrementRow("notes", "b", 5),
			}, false)
			tenantType := []*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "tenant_type", Type: "Nullable(STRING)"}}
			cl.checkQueryIn(t, "a", "SELECT column_name, tenant_type FROM system.auto_increments", tenantType, []*osmiav1.Row{values(stringValue("id"), stringValue("public.tk_string"))}, false)
		},
	})
}
