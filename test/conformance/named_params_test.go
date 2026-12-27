package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// A parameter has a name: $<name>. The params of a request map each name,
// without the $, to its value: a key that the map does not have leaves the
// parameter out, null_value holds NULL, and another kind holds a value. A
// parameter that the statement writes twice takes one value. A positional
// '?' fails with SQL_SYNTAX. A value with no kind, a key that the statement
// does not have, and a required parameter that the request leaves out fail
// with INVALID_REQUEST, and a name that breaks the rule of names, in the
// statement or in the map, with INVALID_VALUE. A request that fails commits
// nothing.
func TestParametersHaveNames(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, s Nullable(STRING), n INT64, PRIMARY KEY (id))"))
			named := func(sql string, params map[string]*osmiav1.Value) *osmiav1.SqlStep {
				return &osmiav1.SqlStep{Sql: sql, Params: params}
			}
			cl.batch(t,
				named("INSERT INTO t (id, s, n) VALUES ($id, $s, $id)", map[string]*osmiav1.Value{"id": int64Value(1), "s": nullValue()}),
				named("INSERT INTO t (id, s, n) VALUES ($id, $s, $id)", map[string]*osmiav1.Value{"s": stringValue("b"), "id": int64Value(2)}),
			)
			columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "s", Type: "Nullable(STRING)"}, {Name: "n", Type: "INT64"}}
			cl.checkQueryParamsIn(t, "", "SELECT id, s, n FROM t WHERE id >= $p1 ORDER BY id", []*osmiav1.Value{int64Value(0)}, columns, []*osmiav1.Row{
				values(int64Value(1), nullValue(), int64Value(1)),
				values(int64Value(2), stringValue("b"), int64Value(2)),
			}, true)
			query := func(sql string, params map[string]*osmiav1.Value) outcome {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: params})
				return got
			}
			if got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM t WHERE id = $id", Params: map[string]*osmiav1.Value{"id": int64Value(2)}}); got.code != 0 || len(res.GetRows()) != 1 {
				t.Errorf("Query with $id = 2 = %v, want one row", got)
			}
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			syntax := failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX"}
			for _, f := range []struct {
				name   string
				sql    string
				params map[string]*osmiav1.Value
				want   failure
			}{
				{"a positional parameter", "SELECT id FROM t WHERE id = ?", nil, syntax},
				{"a value with no kind", "SELECT id FROM t WHERE id = $id", map[string]*osmiav1.Value{"id": {}}, invalidRequest},
				{"a key that the statement does not have", "SELECT id FROM t WHERE id = $id", map[string]*osmiav1.Value{"id": int64Value(1), "other": int64Value(1)}, invalidRequest},
				{"a required parameter left out", "SELECT id FROM t WHERE id = $id", nil, invalidRequest},
				{"a name in upper case in the statement", "SELECT id FROM t WHERE id = $Id", map[string]*osmiav1.Value{"Id": int64Value(1)}, invalidValue},
				{"a name in upper case in the map", "SELECT id FROM t WHERE id = $id", map[string]*osmiav1.Value{"id": int64Value(1), "Id": int64Value(1)}, invalidValue},
				{"a name of 64 bytes", "SELECT id FROM t WHERE id = $" + strings.Repeat("a", 64), map[string]*osmiav1.Value{strings.Repeat("a", 64): int64Value(1)}, invalidValue},
			} {
				got := query(f.sql, f.params)
				if got.code != f.want.code || got.reason != f.want.reason {
					t.Errorf("Query with %s = %v, want %s with %s", f.name, got, f.want.code, f.want.reason)
				}
				update := named(strings.Replace(f.sql, "SELECT id FROM t", "UPDATE t SET n = 0", 1), f.params)
				wantStepError(t, "ExecuteTx with "+f.name, cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{update}}), f.want.code, f.want.reason, "0")
			}
			cl.checkQueryParamsIn(t, "", "SELECT n FROM t ORDER BY id", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{
				values(int64Value(1)), values(int64Value(2)),
			}, true)
		},
	})
}

// Each RPC sends its classes of statements. ExecuteCatalogTx sends DDL and
// statements of authentication, which ExecuteTx and Transaction do not
// send. StartJob sends one START JOB statement, which no other RPC sends,
// ControlJob sends PAUSE, RESUME, and KILL JOB, and Control the other
// statements of operational control. Query takes EXPLAIN of START JOB of a
// DML statement, and no EXPLAIN of START JOB ALTER TABLE. A request with a
// tenant ID cannot send START JOB ALTER TABLE or START JOB CROSS TENANT. A
// statement that the RPC cannot send fails with INVALID_REQUEST. IN
// BACKGROUND at the end of a statement fails with SQL_SYNTAX. This server
// runs no job and no statement of operational control: a statement that
// passes the checks of its RPC fails with UNIMPLEMENTED.
func TestEachPlaneSendsItsStatements(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("this test calls each RPC directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			catalogTx := func(sql string) outcome {
				res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{{Sql: sql}}})
				return record(t, "ExecuteCatalogTx", res, err)
			}
			tx := func(sql string) outcome {
				res, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: sql}}})
				return record(t, "ExecuteTx", res, err)
			}
			query := func(sql string) outcome {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				return got
			}
			queryIn := func(tenant, sql string) outcome {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tenant)})
				return got
			}
			startJob := func(tenant, sql string) outcome {
				res, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey(tenant), Sql: sql})
				return record(t, "StartJob", res, err)
			}
			startJobDryRun := func(tenant, sql string) outcome {
				res, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey(tenant), Sql: sql, DryRun: true})
				return record(t, "StartJob", res, err)
			}
			controlJob := func(tenant, sql string) outcome {
				res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey(tenant), Sql: sql})
				return record(t, "ControlJob", res, err)
			}
			control := func(sql string) outcome {
				return cl.control(t, &osmiav1.ControlRequest{Sql: sql})
			}
			if got := catalogTx(createTKString); got.code != 0 {
				t.Fatalf("ExecuteCatalogTx of CREATE TENANT TYPE = %v, want a response", got)
			}
			if got := catalogTx("CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"); got.code != 0 {
				t.Fatalf("ExecuteCatalogTx of CREATE TABLE = %v, want a response", got)
			}
			invalid := func(what string, got outcome) {
				t.Helper()
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%s = %v, want INVALID_ARGUMENT with INVALID_REQUEST", what, got)
				}
			}
			unbuilt := func(what string, got outcome) {
				t.Helper()
				if got.code != connect.CodeUnimplemented {
					t.Errorf("%s = %v, want UNIMPLEMENTED", what, got)
				}
			}
			invalid("ExecuteTx of CREATE TABLE", tx("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
			invalid("ExecuteTx of START JOB", tx("START JOB DELETE FROM t"))
			invalid("ExecuteTx of PAUSE JOB", tx("PAUSE JOB 'j'"))
			invalid("ExecuteCatalogTx of SELECT", catalogTx("SELECT * FROM t"))
			invalid("ExecuteCatalogTx of START JOB", catalogTx("START JOB ALTER TABLE t ADD INDEX (tn)"))
			invalid("Query of START JOB", query("START JOB DELETE FROM t"))
			invalid("Query of EXPLAIN START JOB ALTER TABLE", query("EXPLAIN START JOB ALTER TABLE t ADD INDEX (tn)"))
			invalid("StartJob of DELETE", startJob("a", "DELETE FROM t"))
			invalid("StartJob of START JOB ALTER TABLE with a tenant ID", startJob("a", "START JOB ALTER TABLE t ADD INDEX (tn)"))
			invalid("StartJob of START JOB CROSS TENANT with a tenant ID", startJob("a", "START JOB CROSS TENANT DELETE FROM t"))
			invalid("ControlJob of START JOB", controlJob("", "START JOB DELETE FROM t"))
			invalid("ControlJob of PAUSE CONSUMER", controlJob("", "PAUSE CONSUMER c"))
			invalid("ExecuteTx of PAUSE OUTBOX", tx("PAUSE OUTBOX"))
			invalid("ExecuteCatalogTx of RESUME OUTBOX", catalogTx("RESUME OUTBOX"))
			invalid("ExecuteTx of DROP OUTBOX", tx("DROP OUTBOX TO GLOBAL"))
			invalid("Query of DROP OUTBOX", query("DROP OUTBOX FROM GLOBAL"))
			invalid("Control of PAUSE JOB", control("PAUSE JOB 'j'"))
			invalid("Control of CREATE TABLE", control("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
			if got := startJobDryRun("a", "START JOB DELETE FROM t WHERE id > 0"); got.code != 0 {
				t.Errorf("StartJob dry_run of START JOB DELETE with a tenant ID = %v, want a response", got)
			}
			if got := startJobDryRun("", "START JOB ALTER TABLE t ADD INDEX (tn)"); got.code != 0 {
				t.Errorf("StartJob dry_run of START JOB ALTER TABLE ADD INDEX = %v, want a response", got)
			}
			if got := startJobDryRun("", "START JOB ALTER TABLE t ADD CHECK (id > 0)"); got.code != 0 {
				t.Errorf("StartJob dry_run of START JOB ALTER TABLE ADD CHECK = %v, want a response", got)
			}
			if got := startJobDryRun("", "START JOB CROSS TENANT DELETE FROM t"); got.code != 0 {
				t.Errorf("StartJob dry_run of START JOB CROSS TENANT DELETE = %v, want a response", got)
			}
			invalid("StartJob of self-reading START JOB INSERT ... SELECT", startJob("a", "START JOB INSERT INTO t (id) SELECT id FROM t"))
			if got := queryIn("a", "EXPLAIN START JOB DELETE FROM t"); got.code != 0 {
				t.Errorf("Query of EXPLAIN START JOB DELETE = %v, want a response", got)
			}
			if got := controlJob("a", "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"); got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" {
				t.Errorf("ControlJob of PAUSE JOB with a tenant ID = %v, want NOT_FOUND with OBJECT_NOT_FOUND", got)
			}
			if got := controlJob("", "KILL JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"); got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" {
				t.Errorf("ControlJob of KILL JOB = %v, want NOT_FOUND with OBJECT_NOT_FOUND", got)
			}
			unbuilt("Control of ALTER CLUSTER", control("ALTER CLUSTER"))
			for _, sql := range []string{
				"DELETE FROM t IN BACKGROUND",
				"UPDATE t SET id = id IN BACKGROUND",
				"ALTER TABLE t ADD INDEX (tn) IN BACKGROUND",
			} {
				for _, got := range []outcome{catalogTx(sql), tx(sql), startJob("", sql)} {
					if got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
						t.Errorf("%s of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX", got.method, sql, got)
					}
				}
			}
		},
	})
}
