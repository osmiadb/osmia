package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file read the views of the namespace system that list
// the server and the definitions, and check that a statement cannot write
// in the namespace, that a view reads the definitions of the transaction,
// and that a read of a view is no read that decides a conflict.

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
	createViewDocs  = "CREATE TABLE docs (tenant_id STRING, id INT64, total Nullable(DECIMAL(12, 2)), tags Array(STRING), TENANT KEY (tenant_id), PRIMARY KEY (id), INDEX (total), INDEX (tags))"
	createViewPlans = "CREATE TABLE plans (id INT64, name STRING, CONSTRAINT plans_key PRIMARY KEY (id), UNIQUE (name, id))"
)

// The views of the definitions list the namespaces, with public and system,
// and each table with its tenant column, its columns with their types as a
// statement writes them, its single-column secondary indexes with
// column_name, multi_valued, and key_encoding_version (excluding automatic REF
// indexes), and its constraints with their columns in order and the names that
// the DB gives. A table with rows has rows and bytes in system.tables. Each
// view has the columns of the list of the views. A batch and a query read the
// same rows.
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
				sqlStep(createViewDocs),
				sqlStep(createViewPlans),
			)
			cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, 2.50, ARRAY['x'])"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO docs (id, total, tags) VALUES (2, NULL, ARRAY[])"))
			str, u64, null := stringValue, uint64Value, nullValue
			cl.checkBoth(t, "SELECT * FROM system.schemas", nil, viewColumns(systemviews.Schemas), []*osmiav1.Row{
				values(str("public"), boolValue(true)),
				values(str("system"), boolValue(true)),
			}, false)
			cl.checkBoth(t, "SELECT * FROM system.columns", nil, viewColumns(systemviews.Columns), []*osmiav1.Row{
				values(str("public"), str("docs"), str("tenant_id"), u64(1), str("STRING"), null(), null(), boolValue(false)),
				values(str("public"), str("docs"), str("id"), u64(2), str("INT64"), null(), null(), boolValue(false)),
				values(str("public"), str("docs"), str("total"), u64(3), str("Nullable(DECIMAL(12, 2))"), null(), null(), boolValue(false)),
				values(str("public"), str("docs"), str("tags"), u64(4), str("Array(STRING)"), null(), null(), boolValue(false)),
				values(str("public"), str("plans"), str("id"), u64(1), str("INT64"), null(), null(), boolValue(false)),
				values(str("public"), str("plans"), str("name"), u64(2), str("STRING"), null(), null(), boolValue(false)),
			}, false)
			cl.checkBoth(t, "SELECT * FROM system.indexes", nil, viewColumns(systemviews.Indexes), []*osmiav1.Row{
				values(str("public"), str("docs"), str("tags"), boolValue(true), u64(1), boolValue(true), boolValue(false)),
				values(str("public"), str("docs"), str("total"), boolValue(false), u64(1), boolValue(true), boolValue(false)),
			}, true)
			cl.checkBoth(t, "SELECT * FROM system.constraints", nil, viewColumns(systemviews.Constraints), []*osmiav1.Row{
				values(str("public"), str("docs"), str("_pkey"), str("PRIMARY_KEY"), str("id"), u64(1)),
				values(str("public"), str("plans"), str("plans_key"), str("PRIMARY_KEY"), str("id"), u64(1)),
				values(str("public"), str("plans"), str("_name_id_key"), str("UNIQUE"), str("name, id"), u64(1)),
			}, false)
			tables := viewColumns(systemviews.Tables)
			cl.checkBoth(t, "SELECT schema_name, table_name, tenant_column, row_count > 0, size_bytes > 0 FROM system.tables", nil,
				[]*osmiav1.Column{tables[0], tables[1], tables[2], {Type: "BOOL"}, {Type: "BOOL"}}, []*osmiav1.Row{
					values(str("public"), str("docs"), str("tenant_id"), boolValue(true), boolValue(true)),
					values(str("public"), str("plans"), null(), boolValue(false), boolValue(false)),
				}, false)
			res := cl.batch(t, sqlStep("SELECT * FROM system.tables"))
			checkRowSet(t, "the columns of system.tables", res[0].GetRows().GetColumns(), nil, viewColumns(systemviews.Tables), nil, false)
			qgot, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.table_tenants"})
			if qgot.code != 0 {
				t.Fatalf("Query of system.table_tenants = %v, want columns", qgot)
			}
			checkRowSet(t, "the columns of system.table_tenants", qres.GetColumns(), nil, viewColumns(systemviews.TableTenants), nil, false)
		},
	})
}

// system.table_tenants has a row for each tenant with rows in a table with
// a tenant column. A transaction with a tenant ID sees the row of its
// tenant alone, and system.tables shows it the tables of every tenant.
func TestSystemTableTenantsShowsTheTenantsOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createViewDocs), sqlStep(createViewPlans))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'p')"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, NULL, ARRAY[]), (2, 1, ARRAY['y'])"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO docs (id, total, tags) VALUES (3, NULL, ARRAY[])"))

			const tenants = "SELECT schema_name, table_name, tenant, row_count > 0, size_bytes > 0 FROM system.table_tenants"
			columns := viewColumns(systemviews.TableTenants)
			columns = []*osmiav1.Column{columns[0], columns[1], columns[2], {Type: "BOOL"}, {Type: "BOOL"}}
			row := func(tn string) *osmiav1.Row {
				return values(stringValue("public"), stringValue("docs"), stringValue(tn), boolValue(true), boolValue(true))
			}
			cl.checkQueryIn(t, "", tenants, columns, []*osmiav1.Row{row("a"), row("b")}, false)
			cl.checkIn(t, "a", tenants, columns, []*osmiav1.Row{row("a")}, false)
			cl.checkIn(t, "c", tenants, columns, nil, false)

			const tables = "SELECT table_name, row_count > 0 FROM system.tables"
			cols := []*osmiav1.Column{viewColumns(systemviews.Tables)[1], {Type: "BOOL"}}
			all := []*osmiav1.Row{values(stringValue("docs"), boolValue(true)), values(stringValue("plans"), boolValue(true))}
			cl.checkIn(t, "c", tables, cols, all, false)
		},
	})
}

// A view shows the definitions that the earlier statements of the
// transaction made, and a batch that fails leaves no definition in the
// views. Another transaction sees a definition after its commit.
func TestSystemViewsReadTheDefinitionsOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const names = "SELECT table_name, column_name FROM system.columns"
			columns := viewColumns(systemviews.Columns)[1:3]
			cl.checkBoth(t, names, nil, columns, nil, false)
			cl.execDDL(t, sqlStep(createViewPlans))
			plans := []*osmiav1.Row{values(stringValue("plans"), stringValue("id")), values(stringValue("plans"), stringValue("name"))}
			cl.checkBoth(t, names, nil, columns, plans, false)

			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "table", "objectName": "public.plans"}},
				sqlStep("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"),
				sqlStep(createViewPlans))
			cl.checkBoth(t, names, nil, columns, plans, false)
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
				"UPDATE system.tables SET row_count = 0",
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
			cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "table", "objectName": "system.nope"}}, sqlStep("SELECT * FROM system.nope"))
			// LIMIT 0 reads the columns alone: the values of a view, such
			// as the free space of the disk, differ between the runs.
			for _, v := range systemviews.All() {
				sql := "SELECT * FROM " + v.String() + " LIMIT 0"
				// A view of the rows of each tenant needs a tenant ID or
				// Query.
				if v.Access() == systemviews.AccessTenant {
					got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
					if got.code == connect.CodeUnimplemented {
						continue
					}
					if got.code != 0 {
						t.Errorf("Query of %s = %v, want its rows or UNIMPLEMENTED", sql, got)
						continue
					}
					checkRowSet(t, "the columns of "+v.String(), res.GetColumns(), nil, viewColumns(v), nil, false)
					continue
				}
				got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep(sql)}})
				if got.code == connect.CodeUnimplemented {
					continue
				}
				if got.code != 0 || len(res.GetResults()) != 1 {
					t.Errorf("ExecuteTx of %s = %v, want its rows or UNIMPLEMENTED", sql, got)
					continue
				}
				checkRowSet(t, "the columns of "+v.String(), res.GetResults()[0].GetRows().GetColumns(), nil, viewColumns(v), nil, false)
			}
			cl.checkBoth(t, "SELECT schema_name FROM system.schemas WHERE schema_name = 'system'", nil,
				viewColumns(systemviews.Schemas)[:1], []*osmiav1.Row{values(stringValue("system"))}, false)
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
		send:   EachSendMode(),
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
				"disk_free_bytes > 0, disk_write_stop_bytes, disk_space_low, backup_pending_wal_bytes, backup_lag, in_memory, memory_limit_bytes FROM system.server"
			all := viewColumns(systemviews.Server)
			columns := append(append(append([]*osmiav1.Column{}, all[:7]...), &osmiav1.Column{Type: "Nullable(BOOL)"}), all[8:]...)
			free := boolValue(true)
			if inMemory {
				free = nullValue()
			}
			cl.checkBoth(t, sql, nil, columns, []*osmiav1.Row{values(
				stringValue(info.GetVersion()), uint64Value(1), uint64Value(uint64(info.GetFeatureLevel())), boolValue(true),
				stringValue(info.GetVersion()), stringValue(tzSrc.Version), stringValue(ucdVer),
				free, uint64Value(0), boolValue(false), uint64Value(0), nullValue(), boolValue(inMemory), uint64Value(100<<20),
			)}, false)
		},
	})
}

// A read of a view is no read of the transaction: an interactive
// transaction that read each view that the server builds commits its write,
// although other transactions created a table and wrote rows in the tables
// that the views list after its snapshot. EXPLAIN shows no row for a view.
func TestAReadOfASystemViewDecidesNoConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createViewDocs), sqlStep(createViewPlans))
		cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'p')"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		for _, v := range []string{"schemas", "tables", "columns", "indexes", "constraints", "server"} {
			tx.run(t, sqlStep("SELECT * FROM system."+v))
		}
		explain := tx.run(t, sqlStep("EXPLAIN SELECT * FROM system.tables WHERE EXISTS (SELECT 1 FROM system.columns)"))
		checkResult(t, "EXPLAIN of a query of views", explain, explainColumns, nil, true)
		cl.execDDL(t, sqlStep("CREATE TABLE later (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (2, 'q')"))
		cl.batchIn(t, "a", sqlStep("INSERT INTO docs (id, total, tags) VALUES (1, NULL, ARRAY[])"))
		tx.run(t, sqlStep("INSERT INTO plans (id, name) VALUES (3, 'r')"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit of the transaction that read the views = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT id FROM plans", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(1)), values(int64Value(2)), values(int64Value(3))}, false)
	}))
}

// system.indexes lists every declared single-column secondary index and
// automatic LINK index with schema_name, table_name, column_name, multi_valued,
// key_encoding_version, explicit, and link_auto, ordered by
// (schema_name, table_name, column_name).
func TestSystemIndexesOrderingAndLinkAutoIndexes(t *testing.T) {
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
				sqlStep("CREATE TABLE z_tbl (id INT64, parent INT64, z_col INT64, a_arr Array(STRING), PRIMARY KEY (id), INDEX (z_col), INDEX (a_arr), LINK parent_link (parent) TO parents)"),
				sqlStep("CREATE TABLE a_tbl (id INT64, parent Nullable(INT64), m_col STRING, PRIMARY KEY (id), INDEX (m_col), LINK parent_link (parent) TO parents)"),
				sqlStep("CREATE TABLE alpha.b_tbl (id INT64, tags Array(INT64), b_col INT64, PRIMARY KEY (id), INDEX (tags), INDEX (b_col))"),
				sqlStep("CREATE TABLE link_only (id INT64, parent INT64, PRIMARY KEY (id), LINK parent_link (parent) TO parents)"),
			)
			str, u64 := stringValue, uint64Value
			cl.checkBoth(t, "SELECT * FROM system.indexes", nil, viewColumns(systemviews.Indexes), []*osmiav1.Row{
				values(str("alpha"), str("b_tbl"), str("b_col"), boolValue(false), u64(1), boolValue(true), boolValue(false)),
				values(str("alpha"), str("b_tbl"), str("tags"), boolValue(true), u64(1), boolValue(true), boolValue(false)),
				values(str("public"), str("a_tbl"), str("m_col"), boolValue(false), u64(1), boolValue(true), boolValue(false)),
				values(str("public"), str("a_tbl"), str("parent"), boolValue(false), u64(1), boolValue(false), boolValue(true)),
				values(str("public"), str("link_only"), str("parent"), boolValue(false), u64(1), boolValue(false), boolValue(true)),
				values(str("public"), str("z_tbl"), str("a_arr"), boolValue(true), u64(1), boolValue(true), boolValue(false)),
				values(str("public"), str("z_tbl"), str("parent"), boolValue(false), u64(1), boolValue(false), boolValue(true)),
				values(str("public"), str("z_tbl"), str("z_col"), boolValue(false), u64(1), boolValue(true), boolValue(false)),
			}, true)
			cl.checkBoth(t, "EXPLAIN SELECT id FROM link_only WHERE parent = 1", nil, explainColumns, []*osmiav1.Row{
				keyRead("link_only", "INDEX", "parent", "parent"),
			}, true)
		},
	})
}
