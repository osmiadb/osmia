package conformance

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// Every table is a standard table with a primary key. The statements of an
// Append-Only table and of a trail, TIME INDEX, TIME KEY, DEDUP KEY, SUBJECT
// KEY, WITH (...) and TTL after the columns of CREATE TABLE, and the settings
// of ALTER TABLE ... SET (...) are no statements of the grammar, and fail
// with SQL_SYNTAX.
func TestTheFormsOfAppendOnlyTablesAreNoStatements(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id))"))
			for _, sql := range []string{
				"CREATE APPEND ONLY TABLE f (at TIMESTAMP, n INT64, TIME INDEX (at))",
				"CREATE TABLE f (id INT64, at TIMESTAMP, PRIMARY KEY (id), TIME INDEX (at))",
				"CREATE TABLE f (id INT64, at TIMESTAMP, PRIMARY KEY (id), TIME KEY (at))",
				"CREATE TABLE f (id INT64, eid UUID, PRIMARY KEY (id), DEDUP KEY (eid))",
				"CREATE TABLE f (id INT64, uid UUID, PRIMARY KEY (id), SUBJECT KEY (uid))",
				"CREATE TABLE f (id INT64, PRIMARY KEY (id)) WITH (max_age = '1 day')",
				"CREATE TABLE f (id INT64, at TIMESTAMP, PRIMARY KEY (id)) TTL at + INTERVAL '1 day'",
				"ALTER TABLE t SET (max_age = '1 day')",
				"CREATE TRAIL f (at TIMESTAMP, TIME KEY (at))",
				"ALTER TRAIL f SET (max_age = '1 day')",
				"DROP TRAIL f",
				"TRUNCATE TRAIL f",
			} {
				if got := cl.executeTx(t, sqlBatch(sql)); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("%q = %v, want SQL_SYNTAX", sql, got)
				}
			}
		},
	})
}

// system.tables has no column of the kind of a table, of TIME INDEX, or of
// a TTL of a table, system.indexes gives the version of the encoding of the
// keys of each index as a UINT64, and EXPLAIN has no column of the indexes
// that skip row groups.
func TestTheViewsHaveNoColumnsOfAppendOnlyTables(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, n INT64, PRIMARY KEY (id), INDEX (n))"))
			names := func(columns []*osmiav1.Column) []string {
				var out []string
				for _, col := range columns {
					out = append(out, col.GetName())
				}
				return out
			}
			tables := cl.batch(t, sqlStep("SELECT * FROM system.tables"))[0]
			for _, gone := range []string{"table_kind", "time_index_column", "ttl_interval"} {
				if got := names(tables.GetRows().GetColumns()); slices.Contains(got, gone) {
					t.Errorf("the columns of system.tables are %v, want no %s", got, gone)
				}
			}
			cl.checkBoth(t, "SELECT table_name, key_encoding_version FROM system.indexes", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "key_encoding_version", Type: "UINT64"}},
				[]*osmiav1.Row{values(stringValue("t"), uint64Value(1))}, false)
			explain := cl.batch(t, sqlStep("EXPLAIN SELECT * FROM t WHERE n = 1"))[0]
			if got := names(explain.GetRows().GetColumns()); slices.Contains(got, "filter_indexes") {
				t.Errorf("the columns of EXPLAIN are %v, want no filter_indexes", got)
			}
		},
	})
}

// A request of ExecuteTx with a structured AppendBatch fails with
// INVALID_REQUEST and the index 0 in appendIndex, and commits none of its
// statements.
func TestAnAppendBatchFailsTheBatch(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("an AppendBatch is a field of ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			batch := &osmiav1.AppendBatch{Table: "t", Columns: []string{"id"}, Rows: []*osmiav1.Row{values(int64Value(2))}}
			for _, req := range []*osmiav1.ExecuteTxRequest{
				{Statements: []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")}, Appends: []*osmiav1.AppendBatch{batch}},
				{Appends: []*osmiav1.AppendBatch{batch, batch}},
			} {
				wantError(t, "ExecuteTx with an AppendBatch", cl.executeTx(t, req), connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"appendIndex": "0"})
			}
			cl.checkBoth(t, "SELECT id FROM t", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, false)
		},
	})
}
