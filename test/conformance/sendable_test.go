package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// Query sends only queries. ExecuteTx and Transaction send queries, table
// DML, and operations on streams and consumers, but no DDL, statement of
// authentication and privileges, or statement of operational control, which
// ExecuteCatalogTx and Control send. No RPC of SQL sends EXTEND ON, which a
// client sends with Extend, also in the steps of CommitTx. A statement that the RPC cannot send fails with
// INVALID_REQUEST, and changes nothing. EXTEND ON that does not parse fails
// with SQL_SYNTAX.
func TestEachRPCSendsOnlyItsClassesOfStatements(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("this test calls ExecuteTx and Query directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tx := func(sql string) outcome {
				res, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: sql}}})
				return record(t, "ExecuteTx", res, err)
			}
			query := func(sql string) outcome {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				return got
			}
			// ExecuteTx runs table DML, operations on streams, and queries;
			// Query runs queries.
			cl.execDDL(t, sqlStep(createAccounts), sqlStep("CREATE STREAM orders (type Nullable(STRING), payload Nullable(BYTES))"))
			for _, sql := range []string{"INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)", "SELECT * FROM accounts", "EMIT INTO orders (type, payload) VALUES ('created', X'')"} {
				if got := tx(sql); got.code != 0 {
					t.Errorf("ExecuteTx of %q = %v, want a response", sql, got)
				}
			}
			if got := query("SELECT * FROM accounts"); got.code != 0 {
				t.Errorf("Query of SELECT = %v, want a response", got)
			}
			// ExecuteCatalogTx can send this statement, and the server does
			// not run it. It does not fail as a statement that the RPC
			// cannot send.
			granted, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{{Sql: "GRANT SELECT ON accounts TO clerk"}}})
			if got := record(t, "ExecuteCatalogTx", granted, err); got.code == 0 || got.reason == "INVALID_REQUEST" {
				t.Errorf("ExecuteCatalogTx of GRANT = %v, want a failure other than INVALID_REQUEST", got)
			}
			const extendOn = "EXTEND ON w DELIVERY 'r'"
			catalogTx := func(sql string) outcome {
				res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{{Sql: sql}}})
				return record(t, "ExecuteCatalogTx", res, err)
			}
			control := func(sql string) outcome {
				res, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql})
				return record(t, "Control", res, err)
			}
			startJob := func(sql string) outcome {
				res, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: sql})
				return record(t, "StartJob", res, err)
			}
			controlJob := func(sql string) outcome {
				res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql})
				return record(t, "ControlJob", res, err)
			}
			for _, got := range []outcome{tx("EXTEND ON w 'r'"), query("EXTEND ON w DELIVERY $p1"), control("EXTEND ON w SCHEDULED")} {
				if got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("%v, want INVALID_ARGUMENT with SQL_SYNTAX", got)
				}
			}
			// Statements that the RPC cannot send fail with INVALID_REQUEST.
			for _, got := range []outcome{
				tx("GRANT SELECT ON accounts TO clerk"),
				tx("CREATE TABLE others (id INT64, PRIMARY KEY (id))"),
				tx("PAUSE CONSUMER c"),
				query("INSERT INTO accounts (id, owner, active) VALUES (2, 'b', NULL)"),
				query("CREATE TABLE others (id INT64, PRIMARY KEY (id))"),
				query("EMIT INTO orders (type, payload) VALUES ('created', X'')"),
				query("CANCEL ON orders RECEIPT '" + markerReceipt + "'"),
				query("GRANT SELECT ON accounts TO clerk"),
				query("PAUSE JOB j"),
				tx(extendOn),
				query(extendOn),
				catalogTx(extendOn),
				control(extendOn),
				startJob(extendOn),
				controlJob(extendOn),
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createAccounts), sqlStep("CREATE STREAM orders (type Nullable(STRING), payload Nullable(BYTES))"))
		interactiveTx := func(steps ...*osmiav1.SqlStep) outcome {
			res, err := cl.sendInteractive(t.Context(), &osmiav1.ExecuteTxRequest{Steps: steps})
			return record(t, "Transaction", res, err)
		}
		if got := interactiveTx(sqlStep("INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)")); got.code != 0 {
			t.Errorf("Transaction of INSERT = %v, want a response", got)
		}
		if got := interactiveTx(sqlStep("SELECT * FROM accounts")); got.code != 0 {
			t.Errorf("Transaction of SELECT = %v, want a response", got)
		}
		if got := interactiveTx(sqlStep("TRUNCATE STREAM orders")); got.code != 0 {
			t.Errorf("Transaction of stream_dml = %v, want a response", got)
		}
		for _, sql := range []string{
			"CREATE TABLE others (id INT64, PRIMARY KEY (id))",
			"GRANT SELECT ON accounts TO clerk",
			"PAUSE JOB j",
			"EXTEND ON w DELIVERY 'r'",
		} {
			got := interactiveTx(sqlStep("INSERT INTO accounts (id, owner, active) VALUES (2, 'b', NULL)"), sqlStep(sql))
			checkFailure(t, "Transaction of "+sql, got, failure{
				code:     connect.CodeInvalidArgument,
				reason:   "INVALID_REQUEST",
				metadata: map[string]string{"stepIndex": "1"},
			})
		}
		committed, _ := cl.begin(t, &osmiav1.BeginTx{}).commitWithSteps(t, sqlStep("INSERT INTO accounts (id, owner, active) VALUES (3, 'c', NULL)"), sqlStep("EXTEND ON w DELIVERY 'r'"))
		checkFailure(t, "CommitTx with EXTEND ON in its steps", committed, failure{
			code:     connect.CodeInvalidArgument,
			reason:   "INVALID_REQUEST",
			metadata: map[string]string{"stepIndex": "1"},
		})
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
