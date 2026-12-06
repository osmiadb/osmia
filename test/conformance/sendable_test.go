package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// Query sends only queries. ExecuteTx sends queries, table DML, operations on
// streams and consumers, DDL, and statements of authentication and
// privileges, but no statement of operational control. Transaction sends
// queries, table DML, and operations on streams and consumers, but no DDL,
// statement of authentication and privileges, or statement of operational
// control. A statement that the RPC cannot send fails with INVALID_REQUEST,
// and changes nothing.
func TestEachRPCSendsOnlyItsClassesOfStatements(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("this test calls ExecuteTx and Query directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tx := func(sql string) outcome {
				return cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: sql}}})
			}
			query := func(sql string) outcome {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				return got
			}
			// ExecuteTx runs DDL, table DML, and queries; Query runs queries.
			for _, sql := range []string{createAccounts, "INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)", "SELECT * FROM accounts"} {
				if got := tx(sql); got.code != 0 {
					t.Errorf("ExecuteTx of %q = %v, want a response", sql, got)
				}
			}
			if got := query("SELECT * FROM accounts"); got.code != 0 {
				t.Errorf("Query of SELECT = %v, want a response", got)
			}
			// ExecuteTx can send these statements, and the server does not run
			// them. They do not fail as a statement that the RPC cannot send.
			for _, sql := range []string{"EMIT INTO orders TYPE 'created' PAYLOAD X''", "GRANT SELECT ON accounts TO clerk"} {
				if got := tx(sql); got.code == 0 || got.reason == "INVALID_REQUEST" {
					t.Errorf("ExecuteTx of %q = %v, want a failure other than INVALID_REQUEST", sql, got)
				}
			}
			// Statements that the RPC cannot send fail with INVALID_REQUEST.
			for _, got := range []outcome{
				tx("PAUSE JOB j"),
				query("INSERT INTO accounts (id, owner, active) VALUES (2, 'b', NULL)"),
				query("CREATE TABLE others (id INT64, PRIMARY KEY (id))"),
				query("EMIT INTO orders TYPE 'created' PAYLOAD X''"),
				query("GRANT SELECT ON accounts TO clerk"),
				query("PAUSE JOB j"),
			} {
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%v, want INVALID_ARGUMENT with INVALID_REQUEST", got)
				}
			}
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(res.GetRows()) != 1 {
				t.Errorf("Query after the refused statements = %v, want the one row of the first INSERT", got)
			}
			got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM others"})
			if got.reason != "OBJECT_NOT_FOUND" {
				t.Errorf("Query of the table that a refused Query tried to create = %v, want OBJECT_NOT_FOUND", got)
			}
		},
	})
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createAccounts))
		interactiveTx := func(steps ...*osmiav1.SqlStep) outcome {
			res, err := cl.sendInteractive(t.Context(), &osmiav1.ExecuteTxRequest{Statements: steps})
			return record(t, "Transaction", res, err)
		}
		if got := interactiveTx(sqlStep("INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)")); got.code != 0 {
			t.Errorf("Transaction of INSERT = %v, want a response", got)
		}
		if got := interactiveTx(sqlStep("SELECT * FROM accounts")); got.code != 0 {
			t.Errorf("Transaction of SELECT = %v, want a response", got)
		}
		if got := interactiveTx(sqlStep("EMIT INTO orders TYPE 'created' PAYLOAD X''")); got.code == 0 || got.reason == "INVALID_REQUEST" {
			t.Errorf("Transaction of stream_dml = %v, want a failure other than INVALID_REQUEST", got)
		}
		for _, sql := range []string{
			"CREATE TABLE others (id INT64, PRIMARY KEY (id))",
			"GRANT SELECT ON accounts TO clerk",
			"PAUSE JOB j",
		} {
			got := interactiveTx(sqlStep("INSERT INTO accounts (id, owner, active) VALUES (2, 'b', NULL)"), sqlStep(sql))
			checkFailure(t, "Transaction of "+sql, got, failure{
				code:     connect.CodeInvalidArgument,
				reason:   "INVALID_REQUEST",
				metadata: map[string]string{"stepIndex": "1"},
			})
		}
		got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
		if got.code != 0 || len(res.GetRows()) != 1 {
			t.Errorf("Query after refused Transaction statements = %v (%d rows), want 1 row", got, len(res.GetRows()))
		}
		got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM others"})
		if got.reason != "OBJECT_NOT_FOUND" {
			t.Errorf("Query of others = %v, want OBJECT_NOT_FOUND", got)
		}
	}))
}
