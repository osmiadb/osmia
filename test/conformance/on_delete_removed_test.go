package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// ON DELETE EMIT INTO clauses on CREATE TABLE and ALTER TABLE are not part of
// the grammar and fail with SQL_SYNTAX, and system.on_delete_emits does not
// exist (OBJECT_NOT_FOUND).
func TestOnDeleteEmitAndSystemViewAreRemoved(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the statements are DDL, which only a batch sends"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE QUEUE q (id INT64)"),
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
			)
			for _, sql := range []string{
				"CREATE TABLE bad_od (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO q (id) VALUES (id))",
				"CREATE TABLE bad_od2 (id INT64, PRIMARY KEY (id), ON DELETE h EMIT INTO q (id) VALUES (id))",
				"ALTER TABLE t ADD ON DELETE h EMIT INTO q (id) VALUES (id)",
				"ALTER TABLE t ADD ON DELETE EMIT INTO q (id) VALUES (id)",
				"ALTER TABLE t DROP ON DELETE h",
			} {
				if got := cl.executeTx(t, sqlBatch(sql)); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("%q = %v, want SQL_SYNTAX", sql, got)
				}
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.on_delete_emits"})
			checkFailure(t, "Query of system.on_delete_emits", got, failure{
				code:     connect.CodeNotFound,
				reason:   "OBJECT_NOT_FOUND",
				metadata: map[string]string{"objectType": "TABLE", "objectName": "system.on_delete_emits"},
			})
		},
	})
}
