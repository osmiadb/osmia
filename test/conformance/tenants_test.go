package conformance

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file declare tables with TENANT KEY, and run statements
// in transactions and queries with a tenant ID and without one.

// inTenant returns the request of a batch of the statements steps with the
// tenant ID tenant. The empty tenant is a batch with no tenant ID.
func inTenant(tenant string, steps ...*osmiav1.SqlStep) *osmiav1.ExecuteTxRequest {
	return &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tenant), Steps: steps}
}

// batchIn runs the statements steps in one batch with the tenant ID tenant,
// and returns their results. It fails the test when the batch fails.
func (c *client) batchIn(t *testing.T, tenant string, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	got, res := c.executeTxResponse(t, inTenant(tenant, steps...))
	if got.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("ExecuteTx of %q with the tenant %q = %v, want %d results", steps[0].GetSql(), tenant, got, len(steps))
	}
	return res.GetResults()
}

// failsIn runs the statements steps in one batch with the tenant ID tenant,
// and fails the test when the batch does not fail with want at its last
// statement, as fails does.
func (c *client) failsIn(t *testing.T, tenant string, want failure, steps ...*osmiav1.SqlStep) {
	t.Helper()
	got := c.executeTx(t, inTenant(tenant, steps...))
	if want.reason != "" {
		want.metadata = maps.Clone(want.metadata)
		if want.metadata == nil {
			want.metadata = map[string]string{}
		}
		want.metadata["stepIndex"] = strconv.Itoa(len(steps) - 1)
	}
	checkFailure(t, "ExecuteTx of "+steps[len(steps)-1].GetSql()+" with the tenant "+strconv.Quote(tenant), got, want)
}

// batchFailsIn runs the statements steps in one batch with the tenant
// tenant, and fails the test when the request does not fail with want
// before its statements, with no index of a statement.
func (c *client) batchFailsIn(t *testing.T, tenant string, want failure, steps ...*osmiav1.SqlStep) {
	t.Helper()
	checkFailure(t, "ExecuteTx of "+steps[0].GetSql()+" with the tenant "+strconv.Quote(tenant), c.executeTx(t, inTenant(tenant, steps...)), want)
}

// queryFailsIn runs the query sql with Query and the tenant tenant, and
// fails the test when the request does not fail with want.
func (c *client) queryFailsIn(t *testing.T, tenant, sql string, want failure) {
	t.Helper()
	got, _ := c.query(t, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tenant)})
	checkFailure(t, "Query of "+sql+" with the tenant "+strconv.Quote(tenant), got, want)
}

// checkIn runs the query sql in a batch and with Query, both with the tenant
// ID tenant, and fails the test when either does not return the columns
// columns and the rows want: in the order of want when ordered is true, and
// in any order otherwise.
func (c *client) checkIn(t *testing.T, tenant, sql string, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	what := sql + " with the tenant " + strconv.Quote(tenant)
	checkResult(t, "ExecuteTx of "+what, c.batchIn(t, tenant, sqlStep(sql))[0], columns, want, ordered)
	c.checkQueryIn(t, tenant, sql, columns, want, ordered)
}

// checkQueryIn runs the query sql with Query and the tenant ID tenant, and
// fails the test when it does not return columns and want. Use this for
// CROSS TENANT reads with no tenant ID on TENANT KEY tables or system.table_tenants.
func (c *client) checkQueryIn(t *testing.T, tenant, sql string, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	c.checkQueryParamsIn(t, tenant, sql, nil, columns, want, ordered)
}

// checkQueryParamsIn runs the parameterized query sql with Query and tenant,
// and fails the test when it does not return columns and want.
func (c *client) checkQueryParamsIn(t *testing.T, tenant, sql string, params []*osmiav1.Value, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	what := sql + " with the tenant " + strconv.Quote(tenant)
	got, res := c.query(t, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...), Tenant: tenantKey(tenant)})
	if got.code != 0 {
		t.Fatalf("Query of %s = %v, want the rows", what, got)
	}
	checkRowSet(t, "Query of "+what, res.GetColumns(), res.GetRows(), columns, want, ordered)
}

// The tenant types of the tenant columns of the tables of the tests.
const (
	createTKString = "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"
	createTKInt64  = "CREATE TENANT TYPE IF NOT EXISTS tk_int64 AS INT64"
	createTKUint64 = "CREATE TENANT TYPE IF NOT EXISTS tk_uint64 AS UINT64"
	createTKUUID   = "CREATE TENANT TYPE IF NOT EXISTS tk_uuid AS UUID"
)

// The table invoices has the tenant column tenant_id, and plans has none.
const (
	createInvoices = "CREATE TABLE invoices (tenant_id tk_string, id INT64, amount INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"
	createPlans    = "CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id))"
)

// invoicesColumns are the columns of the table invoices.
var invoicesColumns = []*osmiav1.Column{
	{Name: "tenant_id", Type: "public.tk_string"},
	{Name: "id", Type: "INT64"},
	{Name: "amount", Type: "INT64"},
}

// invoice returns a row of the table invoices.
func invoice(tenant string, id, amount int64) *osmiav1.Row {
	return values(stringValue(tenant), int64Value(id), int64Value(amount))
}

// A transaction with a tenant ID reads and writes only the rows of its
// tenant in a table with TENANT KEY: SELECT, UPDATE, DELETE, and TRUNCATE
// TABLE see no row of another tenant, and the primary key is unique in each
// tenant. INSERT fills the tenant column that it does not name with the
// tenant ID. A CROSS TENANT query reads the rows of every tenant, and ORDER
// BY orders them over the tenants. A transaction without a tenant ID reads
// and writes each row of a table without TENANT KEY. An INT64 or a UINT64
// tenant column has the tenant ID of its decimal, so a tenant ID with a
// leading 0 is no tenant of its rows.
func TestATransactionWithATenantIDReadsAndWritesTheRowsOfItsTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep(createPlans))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20), (3, 30)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"), sqlStep("INSERT INTO invoices (tenant_id, id, amount) VALUES ('b', 4, 40)"))

			// The keys put the rows of a before the rows of b, and ORDER BY
			// orders the rows of both by id.
			ids := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id FROM invoices ORDER BY id", ids, int64Rows(1, 2, 3, 4), true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id FROM invoices ORDER BY id LIMIT 2", ids, int64Rows(1, 2), true)

			// The primary key is unique in each tenant.
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 300)"))
			cl.failsIn(t, "a", failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.invoices", "constraint": "_pkey"}},
				sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 31)"))

			cl.checkIn(t, "a", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 20), invoice("a", 3, 30)}, false)
			cl.checkIn(t, "b", "SELECT * FROM invoices WHERE id = 3", invoicesColumns, []*osmiav1.Row{invoice("b", 3, 300)}, false)
			cl.checkIn(t, "c", "SELECT * FROM invoices", invoicesColumns, nil, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices WHERE id = 3", invoicesColumns, []*osmiav1.Row{invoice("a", 3, 30), invoice("b", 3, 300)}, false)

			res := cl.batchIn(t, "a", sqlStep("UPDATE invoices SET amount = amount + 1"), sqlStep("UPDATE invoices SET amount = amount + 1 WHERE id = 1"))
			if res[0].GetMatchedCount() != 2 || res[1].GetMatchedCount() != 0 {
				t.Errorf("the UPDATE statements of the tenant a have matched_counts %d and %d, want 2 and 0", res[0].GetMatchedCount(), res[1].GetMatchedCount())
			}
			if res := cl.batchIn(t, "b", sqlStep("DELETE FROM invoices WHERE id = 3")); res[0].GetMatchedCount() != 1 {
				t.Errorf("the DELETE of the tenant b has matched_count %d, want 1", res[0].GetMatchedCount())
			}
			if res := cl.batchIn(t, "a", sqlStep("UPDATE invoices SET amount = 0 WHERE id <= 2")); res[0].GetMatchedCount() != 1 {
				t.Errorf("the UPDATE of tenant a has matched_count %d, want 1", res[0].GetMatchedCount())
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 0), invoice("a", 3, 31), invoice("b", 1, 10), invoice("b", 4, 40)}, false)

			// A transaction without a tenant ID reads and writes a table
			// without TENANT KEY.
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
			if res := cl.batch(t, sqlStep("UPDATE plans SET name = 'pro'")); res[0].GetMatchedCount() != 1 {
				t.Errorf("the UPDATE of the shared table has matched_count %d, want 1", res[0].GetMatchedCount())
			}
			plans := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}}
			cl.checkIn(t, "", "SELECT * FROM plans", plans, []*osmiav1.Row{values(int64Value(1), stringValue("pro"))}, false)

			// An INT64 tenant column, which is also in the primary key.
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_int64 AS INT64"), sqlStep("CREATE TABLE members (org tk_int64, id INT64, PRIMARY KEY (org, id)) TENANT KEY (org)"))
			cl.batchIn(t, ofType("tk_int64", "7"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, ofType("tk_int64", "-7"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			members := []*osmiav1.Column{{Name: "org", Type: "public.tk_int64"}, {Name: "id", Type: "INT64"}}
			cl.checkIn(t, ofType("tk_int64", "7"), "SELECT * FROM members", members, []*osmiav1.Row{values(int64Value(7), int64Value(1))}, false)
			nonCanonical := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.queryFailsIn(t, ofType("tk_int64", "007"), "SELECT * FROM members", nonCanonical)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", members, []*osmiav1.Row{values(int64Value(7), int64Value(1)), values(int64Value(-7), int64Value(1))}, false)

			// A UINT64 tenant column: the tenant ID is its decimal without
			// leading zeros, up to the largest UINT64.
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_uint64 AS UINT64"), sqlStep("CREATE TABLE devices (org tk_uint64, id INT64, PRIMARY KEY (org, id)) TENANT KEY (org)"))
			cl.batchIn(t, ofType("tk_uint64", "18446744073709551615"), sqlStep("INSERT INTO devices (id) VALUES (1)"))
			cl.batchIn(t, ofType("tk_uint64", "7"), sqlStep("INSERT INTO devices (org, id) VALUES ($p1, 2)", uint64Value(7)))
			devices := []*osmiav1.Column{{Name: "org", Type: "public.tk_uint64"}, {Name: "id", Type: "INT64"}}
			cl.checkIn(t, ofType("tk_uint64", "18446744073709551615"), "SELECT * FROM devices", devices, []*osmiav1.Row{values(uint64Value(math.MaxUint64), int64Value(1))}, false)
			cl.checkIn(t, ofType("tk_uint64", "7"), "SELECT * FROM devices", devices, []*osmiav1.Row{values(uint64Value(7), int64Value(2))}, false)
			cl.queryFailsIn(t, ofType("tk_uint64", "007"), "SELECT * FROM devices", nonCanonical)
			cl.batchFailsIn(t, ofType("tk_uint64", "-7"), nonCanonical, sqlStep("INSERT INTO devices (id) VALUES (3)"))

			// TRUNCATE TABLE removes the rows of the tenant alone.
			cl.batchIn(t, "b", sqlStep("TRUNCATE TABLE invoices"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 0), invoice("a", 3, 31)}, false)

			// The rows stay apart after the server starts again.
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkIn(t, "a", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 0), invoice("a", 3, 31)}, false)
				cl.checkIn(t, "b", "SELECT * FROM invoices", invoicesColumns, nil, false)
			}
		},
	})
}

// A statement of a transaction with a tenant ID cannot write a row of
// another tenant, nor change the tenant of a row, nor change a definition.
// A STRING tenant column takes only tenant IDs that follow the rule. TENANT
// KEY names one column of the table, of the type STRING, UUID, INT64, or UINT64, which does
// not allow NULL. Each failure leaves no write.
func TestAStatementThatBreaksARuleOfTenantsFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}

			cl.execDDLFails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.t.org"}},
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64), sqlStep("CREATE TYPE plain_code AS STRING"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE t (org BOOL, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE t (org STRING, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE t (org plain_code, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE t (org Nullable(tk_string), id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))

			cl.execDDL(t, sqlStep(createInvoices), sqlStep("CREATE TABLE members (org tk_int64, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"))
			longest := strings.Repeat("x", 128)
			cl.batchIn(t, longest, sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))

			cl.failsIn(t, "a", mismatch, sqlStep("INSERT INTO invoices (tenant_id, id, amount) VALUES ('b', 3, 30)"))
			cl.failsIn(t, "a", mismatch, sqlStep("INSERT INTO invoices (tenant_id, id, amount) VALUES ($p1, 3, 30)", stringValue("ab")))
			cl.batchFailsIn(t, ofType("tk_int64", "007"), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.failsIn(t, ofType("tk_int64", "7"), mismatch, sqlStep("INSERT INTO members (org, id) VALUES (8, 1)"))
			cl.failsIn(t, "a", invalidRequest, sqlStep("INSERT INTO members (org, id) VALUES (8, 1)"))

			cl.failsIn(t, "a", invalidRequest, sqlStep("UPDATE invoices SET tenant_id = 'b' WHERE id = 1"))
			cl.failsIn(t, "a", invalidRequest, sqlStep("UPDATE invoices SET amount = 0, tenant_id = tenant_id"))

			for _, ddl := range []string{createPlans, "DROP TABLE invoices", "DROP TABLE IF EXISTS plans", "CREATE TABLE IF NOT EXISTS invoices (id INT64, PRIMARY KEY (id))"} {
				res, err := cl.rawTx(t.Context(), inTenant("a", sqlStep(ddl)))
				got := record(t, "ExecuteTx", res, err)
				checkFailure(t, "ExecuteTx of "+ddl+" with tenant a", got, stepFailure(invalidRequest, 1))
			}

			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 1, 10), invoice(longest, 2, 20)}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", []*osmiav1.Column{{Name: "org", Type: "public.tk_int64"}, {Name: "id", Type: "INT64"}}, nil, false)
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM plans"}); got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" {
				t.Errorf("Query of the table plans = %v, want OBJECT_NOT_FOUND", got)
			}
		},
	})
}

// The field tenant of ExecuteTx and of Query is a tenant ID: 1 to 128 bytes
// of ASCII letters, digits, '.', '_', ':', and '-'. The server refuses
// another value with INVALID_VALUE, and runs no statement.
func TestTheTenantOfARequestFollowsTheRuleOfTenantIDs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices))
			longest := strings.Repeat("x", 128)
			for _, tenant := range []string{longest, "AZaz09._:-"} {
				cl.batchIn(t, tenant, sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 0)"))
				cl.checkIn(t, tenant, "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice(tenant, 1, 0)}, false)
			}
			for _, tenant := range []string{strings.Repeat("x", 129), "a b", "a,b", "a@b", "é", "a\x00"} {
				got := cl.executeTx(t, inTenant(tenant, sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 0)")))
				checkFailure(t, "ExecuteTx with the tenant "+strconv.Quote(tenant), got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{}})
				got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM invoices", Tenant: tenantKey(tenant)})
				checkFailure(t, "Query with the tenant "+strconv.Quote(tenant), got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{}})
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id FROM invoices", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1, 1), false)
		},
	})
}

// The tenant of a request is a tenant type, <namespace>.<type> or a type of
// the namespace public, and a tenant ID in the canonical form of its base
// type. A request that gives one of them alone fails with INVALID_REQUEST,
// a type that is not a name of that form or an ID that is not canonical
// with INVALID_VALUE: an integer with a sign '+', '-0', a leading zero, or
// out of the range of its type, and a UUID without hyphens or in braces. An
// id without a type names no tenant type when the instance has more than one
// tenant type, and fails with INVALID_REQUEST. A UUID in uppercase is the
// same tenant as its lowercase form. A namespace or a type that does not exist fails with
// OBJECT_NOT_FOUND, and a type that is not a tenant type with
// INVALID_REQUEST. Each runs no statement.
func TestTheTenantOfARequestNamesATenantType(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep("CREATE SCHEMA billing"), sqlStep("CREATE TENANT TYPE billing.org AS INT64"), sqlStep("CREATE TYPE plain_code AS STRING"),
				sqlStep(createTKUint64), sqlStep(createTKUUID),
				sqlStep("CREATE TABLE billing.members (org billing.org, id INT64, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.batchIn(t, ofType("public.tk_string", "a"), sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"))
			cl.checkIn(t, "a", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 1, 10)}, false)
			cl.batchIn(t, ofType("billing.org", "42"), sqlStep("INSERT INTO billing.members (id) VALUES (1)"))
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}}
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{}}
			notFound := func(objectType, name string) failure {
				return failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": objectType, "objectName": name}}
			}
			for _, cc := range []struct {
				key  *osmiav1.TenantKey
				want failure
			}{
				{&osmiav1.TenantKey{Id: "a"}, invalidRequest},
				{&osmiav1.TenantKey{Type: "tk_string"}, invalidRequest},
				{&osmiav1.TenantKey{Type: "a.b.c", Id: "a"}, invalidValue},
				{&osmiav1.TenantKey{Type: "Tk_string", Id: "a"}, invalidValue},
				{&osmiav1.TenantKey{Type: "nowhere.tk_string", Id: "a"}, notFound("SCHEMA", "nowhere")},
				{&osmiav1.TenantKey{Type: "billing.tk_string", Id: "a"}, notFound("TYPE", "billing.tk_string")},
				{&osmiav1.TenantKey{Type: "plain_code", Id: "a"}, invalidRequest},
				{&osmiav1.TenantKey{Type: "STRING", Id: "a"}, invalidRequest},
				{&osmiav1.TenantKey{Type: "billing.org", Id: "042"}, invalidValue},
				{&osmiav1.TenantKey{Type: "billing.org", Id: "a"}, invalidValue},
				{&osmiav1.TenantKey{Type: "billing.org", Id: "+1"}, invalidValue},
				{&osmiav1.TenantKey{Type: "billing.org", Id: "-0"}, invalidValue},
				{&osmiav1.TenantKey{Type: "billing.org", Id: "9223372036854775808"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uint64", Id: "+1"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uint64", Id: "-0"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uint64", Id: "007"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uint64", Id: "18446744073709551616"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uuid", Id: "0193a4b27c1e7d3f9a2b4c5d6e7f8091"}, invalidValue},
				{&osmiav1.TenantKey{Type: "tk_uuid", Id: "{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}"}, invalidValue},
			} {
				what := fmt.Sprintf("the tenant %v", cc.key)
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: cc.key, Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
				checkFailure(t, "ExecuteTx with "+what, got, cc.want)
				got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", Tenant: cc.key})
				checkFailure(t, "Query with "+what, got, cc.want)
			}
			cl.checkIn(t, ofType("billing.org", "42"), "SELECT id FROM billing.members", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1), false)
			for _, key := range []string{ofType("billing.org", "-1"), ofType("billing.org", "0"), ofType("tk_uint64", "0"), ofType("tk_uuid", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), ofType("tk_uuid", "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091")} {
				cl.checkIn(t, key, "SELECT 1 AS one", []*osmiav1.Column{{Name: "one", Type: "INT64"}}, int64Rows(1), false)
			}
		},
	})
}

// Two transactions with different tenant IDs do not conflict on a table with
// TENANT KEY: each reads and writes the keys of its tenant alone, also when it
// scans the whole table, or removes it with TRUNCATE TABLE. A transaction with no tenant ID that scans the
// table reads the keys of every tenant, so it conflicts with a write of any
// tenant. Transactions of one tenant conflict as other transactions do, and
// so do transactions of different tenants on a table without TENANT KEY.
// TRUNCATE TABLE ... FOR TENANT and PURGE TENANT write the keys of their
// tenant alone: a scan of that tenant conflicts with them, also when it read
// no row, and a scan of another tenant does not. The metrics count each
// conflict.
func TestTransactionsOfDifferentTenantsDoNotConflictOnATableWithTenantKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE t (tenant_id tk_string, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
				sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"),
			)
			cl.batchIn(t, "a", sqlStep("INSERT INTO t (id, n) VALUES (1, 0)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO t (id, n) VALUES (1, 0)"))
			want := batchTxCounts(t, s)
			for _, cc := range []conflictCase{
				{
					name:  "a scan of the tenant a, and an insert of the tenant b",
					a:     inTenant("a", sqlStep("SELECT id FROM t"), sqlStep("INSERT INTO t (id, n) VALUES (10, 0)")),
					b:     inTenant("b", sqlStep("INSERT INTO t (id, n) VALUES (2, 0)")),
					check: wantSelect(1),
				},
				{
					name:  "an update of the tenant a, and an update of the same key of the tenant b",
					a:     inTenant("a", sqlStep("UPDATE t SET n = n + 1 WHERE id = 1")),
					b:     inTenant("b", sqlStep("UPDATE t SET n = n + 1 WHERE id = 1")),
					check: wantCommit,
				},
				{
					name:  "an insert of the tenant a, and an insert of the same key of the tenant b",
					a:     inTenant("a", sqlStep("INSERT INTO t (id, n) VALUES (5, 0)")),
					b:     inTenant("b", sqlStep("INSERT INTO t (id, n) VALUES (5, 0)")),
					check: wantCommit,
				},
				{
					name:     "a scan of the tenant a, and an insert of the tenant a",
					a:        inTenant("a", sqlStep("SELECT id FROM t WHERE id >= 20"), sqlStep("INSERT INTO t (id, n) VALUES (21, 0)")),
					b:        inTenant("a", sqlStep("INSERT INTO t (id, n) VALUES (20, 0)")),
					conflict: true,
					check:    wantSelect(20),
				},
				{
					name:     "a scan of a shared table, and a write of a shared table",
					a:        inTenant("", sqlStep("SELECT id FROM u"), sqlStep("INSERT INTO u (id) VALUES (30)")),
					b:        inTenant("", sqlStep("INSERT INTO u (id) VALUES (3)")),
					conflict: true,
					check:    wantSelect(3),
				},
				{
					name:  "a scan of the tenant b, and a truncate of the tenant a",
					a:     inTenant("b", sqlStep("SELECT id FROM t"), sqlStep("INSERT INTO t (id, n) VALUES (40, 0)")),
					b:     inTenant("a", sqlStep("TRUNCATE TABLE t")),
					check: wantSelect(1, 2, 5),
				},
				{
					name:  "a scan of the tenant b, and a purge of the tenant a",
					a:     inTenant("b", sqlStep("SELECT id FROM t"), sqlStep("INSERT INTO t (id, n) VALUES (50, 0)")),
					b:     inTenant("a", sqlStep("PURGE TENANT")),
					check: wantSelect(1, 2, 5, 40),
				},
				{
					name:     "a scan of the tenant b by the primary key, and a truncate of the tenant b",
					a:        inTenant("b", sqlStep("SELECT id FROM t WHERE id = 1"), sqlStep("INSERT INTO t (id, n) VALUES (60, 0)")),
					b:        inTenant("b", sqlStep("TRUNCATE TABLE t")),
					conflict: true,
					check:    wantSelect(),
				},
				{
					name:     "a scan of the tenant c with no row, and a purge of the tenant c",
					a:        inTenant("c", sqlStep("SELECT id FROM t"), sqlStep("INSERT INTO t (id, n) VALUES (70, 0)")),
					b:        inTenant("c", sqlStep("PURGE TENANT")),
					conflict: true,
					check:    wantSelect(),
				},
			} {
				got, res := heldBatch(t, cl, control, cc.a, func() {
					if got := cl.executeTx(t, cc.b); got.code != 0 {
						t.Fatalf("%s: batch B = %v, want its results", cc.name, got)
					}
				})
				t.Run(cc.name, func(t *testing.T) { cc.check(t, got, res) })
				want.commits += 2
				want.commitTimes += 2
				if cc.conflict {
					want.conflicts++
				}
				if got := batchTxCounts(t, s); got != want {
					t.Fatalf("%s: the metrics of BATCH_TX are %+v, want %+v", cc.name, got, want)
				}
			}
			// The truncate for the tenant b ran before the retried insert of b=60 and c=70.
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM t", []*osmiav1.Column{{Name: "tenant_id", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "n", Type: "INT64"}}, []*osmiav1.Row{
				values(stringValue("b"), int64Value(60), int64Value(0)),
				values(stringValue("c"), int64Value(70), int64Value(0)),
			}, false)
		},
	})
}

// A UUID tenant column has the tenant ID of the lowercase standard form of
// its UUID. A transaction with that tenant ID reads and writes only the rows
// of its tenant, and INSERT fills the column with the UUID. A request whose
// tenant ID is the same UUID with uppercase digits names the same tenant: it
// reads and writes the same rows, continues a page that the lowercase form
// began, and system.table_tenants shows the lowercase form. A tenant ID
// without hyphens fails with INVALID_VALUE and runs no statement. PURGE
// TENANT removes the rows of the tenant of its request alone.
func TestAUUIDTenantColumnHasTheTenantIDOfItsLowercaseStandardForm(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			const (
				a      = "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"
				upperA = "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091"
				b      = "00000000-0000-0000-0000-00000000000b"
			)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_uuid AS UUID"), sqlStep("CREATE TABLE accounts (org tk_uuid, id INT64, PRIMARY KEY (org, id)) TENANT KEY (org)"))
			ta, tb, tUpper := ofType("tk_uuid", a), ofType("tk_uuid", b), ofType("tk_uuid", upperA)
			cl.batchIn(t, ta, sqlStep("INSERT INTO accounts (id) VALUES (1), (2)"))
			cl.batchIn(t, tb, sqlStep("INSERT INTO accounts (org, id) VALUES ($p1, 1)", uuidValue(b)))
			accounts := []*osmiav1.Column{{Name: "org", Type: "public.tk_uuid"}, {Name: "id", Type: "INT64"}}
			account := func(org string, id int64) *osmiav1.Row { return values(uuidValue(org), int64Value(id)) }

			cl.checkIn(t, ta, "SELECT * FROM accounts", accounts, []*osmiav1.Row{account(a, 1), account(a, 2)}, false)
			cl.checkIn(t, tb, "SELECT * FROM accounts", accounts, []*osmiav1.Row{account(b, 1)}, false)
			cl.checkIn(t, tUpper, "SELECT * FROM accounts", accounts, []*osmiav1.Row{account(a, 1), account(a, 2)}, false)
			cl.batchIn(t, tUpper, sqlStep("INSERT INTO accounts (id) VALUES (3)"), sqlStep("INSERT INTO accounts (org, id) VALUES ($p1, 4)", uuidValue(upperA)))
			cl.checkIn(t, ta, "SELECT * FROM accounts", accounts, []*osmiav1.Row{account(a, 1), account(a, 2), account(a, 3), account(a, 4)}, false)
			tenantColumn := []*osmiav1.Column{{Name: "tenant", Type: "STRING"}}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT tenant FROM system.table_tenants WHERE table_name = 'accounts' ORDER BY tenant",
				tenantColumn, []*osmiav1.Row{values(stringValue(b)), values(stringValue(a))}, true)
			cl.checkQueryIn(t, tUpper, "SELECT tenant FROM system.table_tenants WHERE table_name = 'accounts'", tenantColumn, []*osmiav1.Row{values(stringValue(a))}, false)

			page := &osmiav1.SqlStep{Sql: "SELECT id FROM accounts ORDER BY id", PageSize: 1}
			first := cl.batchIn(t, tUpper, page)[0]
			if first.GetNextPageToken() == "" {
				t.Fatalf("the first page of the tenant %s has no next_page_token", upperA)
			}
			next := cl.batchIn(t, ta, &osmiav1.SqlStep{Sql: page.GetSql(), PageSize: 1, PageToken: first.GetNextPageToken()})[0]
			checkResult(t, "the second page of the tenant "+a, next, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(2), true)

			nonCanonical := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			noHyphens := ofType("tk_uuid", strings.ReplaceAll(a, "-", ""))
			cl.queryFailsIn(t, noHyphens, "SELECT * FROM accounts", nonCanonical)
			cl.batchFailsIn(t, noHyphens, nonCanonical, sqlStep("INSERT INTO accounts (id) VALUES (5)"))
			cl.failsIn(t, ta, failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, sqlStep("INSERT INTO accounts (org, id) VALUES ($p1, 5)", uuidValue(b)))
			if res := cl.batchIn(t, ta, sqlStep("DELETE FROM accounts"), sqlStep("INSERT INTO accounts (id) VALUES (11), (12)")); res[0].GetMatchedCount() != 4 {
				t.Errorf("the DELETE of the tenant %s has matched_count %d, want 4", a, res[0].GetMatchedCount())
			}

			cl.batchIn(t, tb, sqlStep("PURGE TENANT"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM accounts", accounts, []*osmiav1.Row{account(a, 11), account(a, 12)}, false)
			cl.batchFailsIn(t, noHyphens, nonCanonical, sqlStep("PURGE TENANT"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM accounts", accounts, []*osmiav1.Row{account(a, 11), account(a, 12)}, false)
			cl.batchIn(t, tUpper, sqlStep("PURGE TENANT"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM accounts", accounts, nil, false)
		},
	})
}

// A request whose tenant has an id and no type names the only tenant type
// of the instance, as soon as the DDL that makes it the only one commits.
// With no tenant type, or with two, the request fails with INVALID_REQUEST
// and runs no statement. The id follows the canonical form of the base type
// of that tenant type, so a UUID in uppercase names the same tenant.
func TestATenantIDWithoutATypeNamesTheOnlyTenantType(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			const (
				a      = "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"
				upperA = "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091"
			)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}}
			idAlone := func(id string) *osmiav1.TenantKey { return &osmiav1.TenantKey{Id: id} }
			refused := func(what string) {
				t.Helper()
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: idAlone(a), Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
				checkFailure(t, "ExecuteTx with an id alone "+what, got, invalidRequest)
				got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", Tenant: idAlone(a)})
				checkFailure(t, "Query with an id alone "+what, got, invalidRequest)
			}
			refused("and no tenant type")

			cl.execDDL(t, sqlStep("CREATE TENANT TYPE tk_uuid AS UUID"), sqlStep("CREATE TABLE accounts (org tk_uuid, id INT64, PRIMARY KEY (org, id)) TENANT KEY (org)"))
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: idAlone(upperA), Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO accounts (id) VALUES (1)")}})
			if got.code != 0 || len(res.GetResults()) != 1 {
				t.Fatalf("ExecuteTx with the id %s alone and one tenant type = %v, want a result", upperA, got)
			}
			accounts := []*osmiav1.Column{{Name: "org", Type: "public.tk_uuid"}, {Name: "id", Type: "INT64"}}
			rows := []*osmiav1.Row{values(uuidValue(a), int64Value(1))}
			cl.checkIn(t, ofType("tk_uuid", a), "SELECT * FROM accounts", accounts, rows, false)
			got, all := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts", Tenant: idAlone(a)})
			if got.code != 0 {
				t.Fatalf("Query with the id %s alone and one tenant type = %v, want rows", a, got)
			}
			compareValues(t, "Query with the id alone", all.GetColumns(), all.GetRows(), accounts, rows)
			got, res = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: idAlone(a), Steps: []*osmiav1.SqlStep{sqlStep("SELECT * FROM accounts")}})
			if got.code != 0 || len(res.GetResults()) != 1 {
				t.Fatalf("ExecuteTx with the id %s alone and one tenant type = %v, want a result", a, got)
			}
			checkResult(t, "ExecuteTx with the id alone", res.GetResults()[0], accounts, rows, false)
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: idAlone("acme"), Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
			checkFailure(t, "ExecuteTx with an id alone that is no UUID", got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{}})

			cl.execDDL(t, sqlStep(createTKString))
			refused("and two tenant types")
			cl.execDDL(t, sqlStep("DROP TYPE tk_string"))
			got, all = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts", Tenant: idAlone(upperA)})
			if got.code != 0 {
				t.Fatalf("Query with the id %s alone after DROP TYPE = %v, want rows", upperA, got)
			}
			compareValues(t, "Query with the id alone after DROP TYPE", all.GetColumns(), all.GetRows(), accounts, rows)
		},
	})
}

// ExecuteTx rejects mixing DDL or authentication statements with queries or
// DML in either order, and rejects DDL or authentication with a tenant ID.
// A request with a tenant ID rejects a table without TENANT KEY that is not
// SHARED, and a request without one rejects TENANT KEY tables, PURGE
// TENANT, and system.table_tenants, also with EXPLAIN. A CROSS TENANT query
// reads TENANT KEY tables, also with EXPLAIN.
func TestDDLSeparationAndSingleShardBoundaries(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep(createPlans))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}

			// 1. A transaction of the catalog or of the data rejects a statement
			// of the other kind, in both orders.
			for _, pair := range [][2]string{
				{"CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))", "INSERT INTO plans (id, name) VALUES (2, 'pro')"},
				{"CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))", "SELECT * FROM plans"},
				{"CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))", "EXPLAIN SELECT * FROM plans"},
				{"INSERT INTO plans (id, name) VALUES (2, 'pro')", "CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))"},
				{"SELECT * FROM plans", "CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))"},
				{"EXPLAIN SELECT * FROM plans", "DROP TABLE plans"},
				{"GRANT SELECT ON TABLE plans TO clerk", "SELECT * FROM plans"},
			} {
				res, err := cl.rawTx(t.Context(), sqlBatch(pair[0], pair[1]))
				checkFailure(t, "a transaction of "+pair[0]+" and "+pair[1], record(t, "ExecuteTx", res, err), stepFailure(invalid, 2))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM mixed_a"})
			checkFailure(t, "Query of mixed_a after rejected ExecuteTx", got, missingTable("mixed_a"))

			// 2. ExecuteTx rejects DDL and auth with a non-empty tenant ID.
			for _, sql := range []string{
				"CREATE TABLE mixed_a (id INT64, PRIMARY KEY (id))",
				"DROP TABLE plans",
				"GRANT SELECT ON TABLE plans TO clerk",
			} {
				res, err := cl.rawTx(t.Context(), inTenant("a", sqlStep(sql)))
				checkFailure(t, "ExecuteTx with tenant of "+sql, record(t, "ExecuteTx", res, err), stepFailure(invalid, 1))
			}

			// 3. Tenant ExecuteTx, Transaction, and Query reject a table that is
			// neither TENANT KEY nor SHARED.
			for _, sql := range []string{
				"SELECT * FROM plans",
				"INSERT INTO plans (id, name) VALUES (2, 'pro')",
				"UPDATE plans SET name = 'pro' WHERE id = 1",
				"DELETE FROM plans WHERE id = 1",
				"TRUNCATE TABLE plans",
				"EXPLAIN SELECT * FROM plans",
				"SELECT id FROM invoices UNION ALL SELECT id FROM plans",
				"SELECT id FROM invoices WHERE EXISTS (SELECT 1 FROM plans)",
				"WITH p AS (SELECT id FROM plans) SELECT id FROM invoices WHERE id IN (SELECT id FROM p)",
				"INSERT INTO invoices (id, amount) SELECT id, 1 FROM plans",
			} {
				cl.failsIn(t, "a", invalid, sqlStep(sql))
			}
			for _, sql := range []string{
				"SELECT * FROM plans",
				"EXPLAIN SELECT * FROM plans",
				"SELECT id FROM invoices UNION ALL SELECT id FROM plans",
				"SELECT id FROM invoices WHERE EXISTS (SELECT 1 FROM plans)",
				"WITH p AS (SELECT id FROM plans) SELECT id FROM invoices WHERE id IN (SELECT id FROM p)",
			} {
				qgot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey("a")})
				checkFailure(t, "Query with tenant of "+sql, qgot, invalid)
			}

			// 4. Tenant TRUNCATE TABLE / PURGE TENANT work on the tenant of the request.
			cl.batchIn(t, "a", sqlStep("TRUNCATE TABLE invoices"), sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))
			cl.checkIn(t, "a", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 20)}, false)
			cl.batchIn(t, "a", sqlStep("TRUNCATE TABLE invoices"), sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 30)"))
			cl.batchIn(t, "a", sqlStep("PURGE TENANT"))
			cl.checkIn(t, "a", "SELECT * FROM invoices", invoicesColumns, nil, false)
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (4, 40)"))

			// 5. No-tenant ExecuteTx and Transaction reject TENANT KEY, PURGE TENANT, and system.table_tenants.
			for _, sql := range []string{
				"SELECT * FROM invoices",
				"INSERT INTO invoices (tenant_id, id, amount) VALUES ('a', 1, 10)",
				"UPDATE invoices SET amount = 0",
				"DELETE FROM invoices",
				"TRUNCATE TABLE invoices",
				"PURGE TENANT",
				"SELECT * FROM system.table_tenants",
				"EXPLAIN SELECT * FROM invoices",
				"EXPLAIN INSERT INTO invoices (tenant_id, id, amount) VALUES ('a', 1, 10)",
			} {
				cl.failsIn(t, "", invalid, sqlStep(sql))
			}

			// 6. No-tenant Query reads shared tables, and TENANT KEY tables only
			//    with CROSS TENANT, which takes EXPLAIN; it rejects a TENANT KEY
			//    table without CROSS TENANT, and EXPLAIN of DML on TENANT KEY.
			cl.checkIn(t, "", "SELECT * FROM plans", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), stringValue("basic"))}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("b", 4, 40)}, false)
			if qgot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN CROSS TENANT SELECT * FROM invoices"}); qgot.code != 0 {
				t.Errorf("Query of EXPLAIN CROSS TENANT SELECT on TENANT KEY without tenant = %v, want success", qgot)
			}
			for _, sql := range []string{
				"SELECT * FROM invoices",
				"EXPLAIN SELECT * FROM invoices",
				"EXPLAIN INSERT INTO invoices (tenant_id, id, amount) VALUES ('a', 1, 10)",
				"EXPLAIN UPDATE invoices SET amount = 0",
				"EXPLAIN DELETE FROM invoices",
				"EXPLAIN TRUNCATE TABLE invoices",
				"EXPLAIN PURGE TENANT",
			} {
				qgot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				checkFailure(t, "Query of "+sql, qgot, invalid)
			}
		},
	})
}

// The tenant types of the tests of two tenant types with one tenant ID.
const (
	createWorkspaceID = "CREATE TENANT TYPE IF NOT EXISTS workspace_id AS STRING"
	createCustomerID  = "CREATE TENANT TYPE IF NOT EXISTS customer_id AS STRING"
)

// A tenant is a tenant type and a tenant ID, so one tenant ID of two tenant
// types is two tenants. Each reads and writes its own rows, with their
// AUTO_INCREMENT numbers and their indexes, and its own events of the
// Stream with TENANT KEY of its tenant type, and the views of the tenants
// show each with its type. An idempotency key of one is no key of the other. TRUNCATE STREAM
// and PURGE TENANT of one leave the rows, the events, the AUTO_INCREMENT
// counter, and the idempotency keys of the other, also after the server
// starts again.
func TestTwoTenantTypesWithOneTenantIDAreTwoTenants(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createWorkspaceID), sqlStep(createCustomerID),
				sqlStep("CREATE TABLE docs (ws workspace_id, id INT64 AUTO_INCREMENT, tag STRING, PRIMARY KEY (id), INDEX (tag)) TENANT KEY (ws)"),
				sqlStep("CREATE TABLE orders (cust customer_id, id INT64 AUTO_INCREMENT, tag STRING, PRIMARY KEY (id), INDEX (tag)) TENANT KEY (cust)"),
				sqlStep("CREATE STREAM evw (ws workspace_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM evc (cust customer_id, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (cust)"),
			)
			ws, cu := ofType("workspace_id", "42"), ofType("customer_id", "42")
			cl.batchIn(t, ws, sqlStep("INSERT INTO docs (tag) VALUES ('x'), ('y')"))
			cl.batchIn(t, cu, sqlStep("INSERT INTO orders (tag) VALUES ('y')"))
			cl.emitIn(t, ws, sqlStep("EMIT INTO evw (type, payload) VALUES ('w1', X'')"), sqlStep("EMIT INTO evw (type, payload) VALUES ('w2', X'')"))
			cl.emitIn(t, cu, sqlStep("EMIT INTO evc (type, payload) VALUES ('c1', X'')"))

			idTag := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "tag", Type: "STRING"}}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			check := func(cl *client, docs, orders []*osmiav1.Row, wsEvents, cuEvents []string) {
				t.Helper()
				cl.checkIn(t, ws, "SELECT id, tag FROM docs ORDER BY id", idTag, docs, true)
				cl.checkIn(t, cu, "SELECT id, tag FROM orders ORDER BY id", idTag, orders, true)
				cl.checkIn(t, ws, "SELECT id, tag FROM docs WHERE tag = 'y'", idTag, slices.DeleteFunc(slices.Clone(docs), func(r *osmiav1.Row) bool { return r.GetValues()[1].GetStringValue() != "y" }), false)
				cl.checkIn(t, ws, "SELECT type FROM evw ORDER BY _seq", typeColumn, typeRows(wsEvents...), true)
				cl.checkIn(t, cu, "SELECT type FROM evc ORDER BY _seq", typeColumn, typeRows(cuEvents...), true)
				cl.failsIn(t, cu, invalid, sqlStep("SELECT id FROM docs"))
				cl.queryFailsIn(t, ws, "SELECT id FROM orders", invalid)
			}
			check(cl, []*osmiav1.Row{values(int64Value(1), stringValue("x")), values(int64Value(2), stringValue("y"))},
				[]*osmiav1.Row{values(int64Value(1), stringValue("y"))}, []string{"w1", "w2"}, []string{"c1"})
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT table_name, tenant_type, tenant FROM system.table_tenants ORDER BY table_name",
				columnsOf(t, systemviews.TableTenants, "table_name", "tenant_type", "tenant"), []*osmiav1.Row{
					values(stringValue("docs"), stringValue("public.workspace_id"), stringValue("42")),
					values(stringValue("orders"), stringValue("public.customer_id"), stringValue("42")),
				}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT tenant_type, tenant, event_count FROM system.stream_tenants WHERE stream_name IN ('evw', 'evc') ORDER BY tenant_type",
				columnsOf(t, systemviews.StreamTenants, "tenant_type", "tenant", "event_count"), []*osmiav1.Row{
					values(stringValue("public.customer_id"), stringValue("42"), uint64Value(1)),
					values(stringValue("public.workspace_id"), stringValue("42"), uint64Value(2)),
				}, true)

			// One idempotency key in the two tenants is two keys: both
			// requests run, and a resend of each gets its first response.
			keyed := func(tenant, sql string) *osmiav1.ExecuteTxRequest {
				req := inTenant(tenant, sqlStep(sql))
				req.IdempotencyKey = "same-key"
				return req
			}
			wsKeyed, cuKeyed := keyed(ws, "INSERT INTO docs (tag) VALUES ('k')"), keyed(cu, "INSERT INTO orders (tag) VALUES ('k')")
			for i, req := range []*osmiav1.ExecuteTxRequest{wsKeyed, cuKeyed, wsKeyed, cuKeyed} {
				res, err := cl.rawTx(t.Context(), req)
				if err != nil || res.GetResults()[0].GetChangedCount() != 1 || res.GetReplayed() != (i >= 2) {
					t.Fatalf("ExecuteTx %d of %v = %v, %v, want one row with replayed %v", i, req, res, err, i >= 2)
				}
			}
			kept := []*osmiav1.Row{values(int64Value(1), stringValue("y")), values(int64Value(2), stringValue("k"))}
			cl.checkIn(t, cu, "SELECT id, tag FROM orders ORDER BY id", idTag, kept, true)

			// PURGE TENANT of one removes its rows, its events, its
			// AUTO_INCREMENT counter, and its idempotency keys alone.
			cl.batchIn(t, cu, sqlStep("TRUNCATE STREAM evc"))
			cl.emitIn(t, cu, sqlStep("EMIT INTO evc (type, payload) VALUES ('c2', X'')"))
			cl.batchIn(t, ws, sqlStep("PURGE TENANT"))
			for _, tc := range []struct {
				req      *osmiav1.ExecuteTxRequest
				replayed bool
			}{{cuKeyed, true}, {wsKeyed, false}} {
				res, err := cl.rawTx(t.Context(), tc.req)
				if err != nil || res.GetReplayed() != tc.replayed {
					t.Fatalf("ExecuteTx of %v after PURGE TENANT = %v, %v, want replayed %v", tc.req, res, err, tc.replayed)
				}
			}
			after := func(cl *client) {
				t.Helper()
				check(cl, []*osmiav1.Row{values(int64Value(1), stringValue("k"))}, kept, nil, []string{"c2"})
			}
			after(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				after(newClient(t, s, c.entryPoint))
			}
		},
	})
}

// A CROSS TENANT query runs in a Query without a tenant and without pages,
// and reads at least one object with TENANT KEY: another request fails with
// INVALID_REQUEST, and so does one that reads a table that is neither
// TENANT KEY nor SHARED, a view of the definitions, or no object with
// TENANT KEY. A correlated subquery of a CROSS TENANT query that reads a
// table with TENANT KEY ties the TENANT KEY column of that table to the
// query around it with = in a term of the top-level AND of its WHERE, or
// the query fails with INVALID_REQUEST. With that term, each row of the
// query around it reads the rows of its own tenant, as a Query with that
// tenant does without the term. An uncorrelated subquery and a correlated
// subquery of a SHARED table need no such term.
func TestACrossTenantQueryReadsTheTenantsOnlyInAQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep(createPlans),
				sqlStep("CREATE TABLE lines (tn tk_string, id INT64, invoice_id INT64, amount INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tiers (id INT64, name STRING, PRIMARY KEY (id)) SHARED"),
			)
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"), sqlStep("INSERT INTO tiers (id, name) VALUES (10, 'gold'), (20, 'free')"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10), (2, 20)"),
				sqlStep("INSERT INTO lines (id, invoice_id, amount) VALUES (1, 1, 3), (2, 1, 4), (3, 2, 5)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"),
				sqlStep("INSERT INTO lines (id, invoice_id, amount) VALUES (1, 1, 100)"))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CROSS TENANT SELECT id FROM plans",
				"CROSS TENANT SELECT id FROM invoices WHERE id IN (SELECT id FROM plans)",
				"CROSS TENANT SELECT id FROM tiers",
				"CROSS TENANT SELECT 1 AS one",
				"CROSS TENANT SELECT table_name FROM system.tables",
				"CROSS TENANT SELECT id FROM invoices WHERE EXISTS (SELECT 1 FROM system.tables)",
				"EXPLAIN CROSS TENANT SELECT id FROM plans",
				"CROSS TENANT SELECT i.id, (SELECT count(*) FROM lines AS l WHERE l.invoice_id = i.id) AS n FROM invoices AS i",
				"CROSS TENANT SELECT i.id FROM invoices AS i WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.invoice_id = i.id)",
				"CROSS TENANT SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT l.invoice_id FROM lines AS l WHERE l.amount > i.amount)",
				"CROSS TENANT SELECT i.id, ARRAY(SELECT l.amount FROM lines AS l WHERE l.invoice_id = i.id) AS a FROM invoices AS i",
				"CROSS TENANT SELECT i.id FROM invoices AS i WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.tn = i.tenant_id OR l.invoice_id = i.id)",
				"CROSS TENANT SELECT i.id FROM invoices AS i WHERE EXISTS (SELECT 1 FROM lines AS l WHERE NOT (l.tn <> i.tenant_id) AND l.invoice_id = i.id)",
			} {
				cl.queryFailsIn(t, "", sql, invalid)
			}
			for _, sql := range []string{"CROSS TENANT SELECT id FROM invoices", "EXPLAIN CROSS TENANT SELECT id FROM invoices"} {
				cl.queryFailsIn(t, "a", sql, invalid)
				cl.failsIn(t, "", invalid, sqlStep(sql))
				cl.failsIn(t, "a", invalid, sqlStep(sql))
			}
			got, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT id FROM invoices ORDER BY id", PageSize: 1})
			checkFailure(t, "Query of a page of CROSS TENANT SELECT", got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}})

			idN := []*osmiav1.Column{{Name: "tenant_id", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "n", Type: "Nullable(INT64)"}}
			row := func(tn string, id, n int64) *osmiav1.Row {
				return values(stringValue(tn), int64Value(id), int64Value(n))
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT i.tenant_id, i.id, (SELECT count(*) FROM lines AS l WHERE l.tn = i.tenant_id AND l.invoice_id = i.id) AS n FROM invoices AS i ORDER BY i.tenant_id, i.id",
				idN, []*osmiav1.Row{row("a", 1, 2), row("a", 2, 1), row("b", 1, 1)}, true)
			cl.checkQueryIn(t, "a", "SELECT i.tenant_id, i.id, (SELECT count(*) FROM lines AS l WHERE l.invoice_id = i.id) AS n FROM invoices AS i ORDER BY i.id",
				idN, []*osmiav1.Row{row("a", 1, 2), row("a", 2, 1)}, true)
			ids := []*osmiav1.Column{{Name: "tenant_id", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}}
			for _, sql := range []string{
				"CROSS TENANT SELECT i.tenant_id, i.id FROM invoices AS i WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.amount > 4 AND i.tenant_id = l.tn AND l.invoice_id = i.id) ORDER BY i.tenant_id, i.id",
				"CROSS TENANT SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.id IN (SELECT l.invoice_id FROM lines AS l WHERE l.tn = i.tenant_id AND l.amount > 4) ORDER BY i.tenant_id, i.id",
			} {
				cl.checkQueryIn(t, "", sql, ids, []*osmiav1.Row{values(stringValue("a"), int64Value(2)), values(stringValue("b"), int64Value(1))}, true)
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT i.tenant_id, i.id, ARRAY(SELECT l.amount FROM lines AS l WHERE l.tn = i.tenant_id AND l.invoice_id = i.id ORDER BY l.amount) AS a FROM invoices AS i ORDER BY i.tenant_id, i.id",
				append(slices.Clone(ids), &osmiav1.Column{Name: "a", Type: "Array(INT64)"}), []*osmiav1.Row{
					values(stringValue("a"), int64Value(1), arrayValue(int64Value(3), int64Value(4))),
					values(stringValue("a"), int64Value(2), arrayValue(int64Value(5))),
					values(stringValue("b"), int64Value(1), arrayValue(int64Value(100))),
				}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.id IN (SELECT invoice_id FROM lines WHERE amount >= 100) ORDER BY i.tenant_id, i.id",
				ids, []*osmiav1.Row{values(stringValue("a"), int64Value(1)), values(stringValue("b"), int64Value(1))}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT l.tn, l.id, (SELECT t.name FROM tiers AS t WHERE t.id = l.amount * 2) AS tier FROM lines AS l WHERE l.amount = 5 ORDER BY l.tn, l.id",
				[]*osmiav1.Column{{Name: "tn", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "tier", Type: "Nullable(STRING)"}},
				[]*osmiav1.Row{values(stringValue("a"), int64Value(3), stringValue("gold"))}, true)
		},
	})
}
