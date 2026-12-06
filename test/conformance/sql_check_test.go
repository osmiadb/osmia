package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file declare CHECK constraints in CREATE TABLE, and
// write rows that meet them and rows that break them.

// The table of the tests of this file: amount is not negative, discount is
// below 50 when it is not NULL, and lo is at most hi under the name
// ordered.
const createCheckedOrders = "CREATE TABLE orders (id INT64, amount INT64, discount Nullable(INT64), lo INT64, hi INT64, PRIMARY KEY (id), CHECK (amount >= 0), CHECK (discount < 50), CONSTRAINT ordered CHECK (lo <= hi))"

var checkedOrdersColumns = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "amount", Type: "INT64"}, {Name: "discount", Type: "Nullable(INT64)"}, {Name: "lo", Type: "INT64"}, {Name: "hi", Type: "INT64"}}

// checkedOrder returns a row of the table orders. A negative discount is
// NULL.
func checkedOrder(id, amount, discount, lo, hi int64) *osmiav1.Row {
	d := nullValue()
	if discount >= 0 {
		d = int64Value(discount)
	}
	return values(int64Value(id), int64Value(amount), d, int64Value(lo), int64Value(hi))
}

// wantCheckViolation is the failure of a statement that breaks the CHECK
// constraint constraint of the table table.
func wantCheckViolation(table, constraint string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"table": table, "constraint": constraint}}
}

// A statement fails with CHECK_VIOLATION, with the table and the name of
// the constraint, when a row that it writes makes the condition of a CHECK
// constraint FALSE: from INSERT, UPDATE, or INSERT ... SELECT. A condition
// that is UNKNOWN because of a NULL does not break the constraint. An error
// of the evaluation of a condition is the error of the statement. A failed
// batch leaves the rows as they were, and the constraints hold after a
// restart.
func TestACheckConstraintRejectsARowThatMakesItFalse(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createCheckedOrders))
			cl.batch(t, sqlStep("INSERT INTO orders (id, amount, discount, lo, hi) VALUES (1, 0, NULL, 1, 1), (2, 10, 49, 1, 2)"))
			amount := wantCheckViolation("public.orders", "_amount_check")
			discount := wantCheckViolation("public.orders", "_discount_check")
			ordered := wantCheckViolation("public.orders", "ordered")
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO orders (id, amount, discount, lo, hi) VALUES (3, -1, NULL, 1, 1)", amount},
				{"INSERT INTO orders (id, amount, discount, lo, hi) VALUES (3, 1, 50, 1, 1)", discount},
				{"INSERT INTO orders (id, amount, discount, lo, hi) VALUES (3, 1, NULL, 2, 1)", ordered},
				{"INSERT INTO orders (id, amount, discount, lo, hi) VALUES (3, 1, NULL, 1, 1), (4, -1, NULL, 1, 1)", amount},
				{"UPDATE orders SET amount = amount - 5", amount},
				{"UPDATE orders SET discount = 50 WHERE id = 1", discount},
				{"UPDATE orders SET lo = hi + 1 WHERE id = 2", ordered},
				{"INSERT INTO orders (id, amount, discount, lo, hi) SELECT id + 10, amount - 10, discount, lo, hi FROM orders", amount},
				{"INSERT INTO orders (id, amount, lo, hi) VALUES (3, 1, 1, 0)", ordered},
			} {
				cl.fails(t, tc.want, sqlStep(tc.sql))
			}
			want := []*osmiav1.Row{checkedOrder(1, 0, -1, 1, 1), checkedOrder(2, 10, 49, 1, 2)}
			cl.checkBoth(t, "SELECT * FROM orders", nil, checkedOrdersColumns, want, false)

			cl.batch(t,
				sqlStep("INSERT INTO orders (id, amount, lo, hi) VALUES (3, 5, 2, 2)"),
				sqlStep("UPDATE orders SET discount = NULL, lo = 0"),
				sqlStep("INSERT INTO orders (id, amount, discount, lo, hi) SELECT id + 10, amount, 0, lo, hi FROM orders"),
			)
			want = []*osmiav1.Row{
				checkedOrder(1, 0, -1, 0, 1), checkedOrder(2, 10, -1, 0, 2), checkedOrder(3, 5, -1, 0, 2),
				checkedOrder(11, 0, 0, 0, 1), checkedOrder(12, 10, 0, 0, 2), checkedOrder(13, 5, 0, 0, 2),
			}
			cl.checkBoth(t, "SELECT * FROM orders", nil, checkedOrdersColumns, want, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM orders", nil, checkedOrdersColumns, want, false)
			}
			cl.fails(t, amount, sqlStep("INSERT INTO orders (id, amount, discount, lo, hi) VALUES (4, -1, NULL, 1, 1)"))
			cl.fails(t, ordered, sqlStep("UPDATE orders SET hi = -1 WHERE id = 3"))

			cl.execDDL(t, sqlStep("CREATE TABLE ratios (id INT64, d INT64, PRIMARY KEY (id), CHECK (10 / d > 1))"))
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, sqlStep("INSERT INTO ratios (id, d) VALUES (1, 0)"))
			cl.fails(t, wantCheckViolation("public.ratios", "_d_check"), sqlStep("INSERT INTO ratios (id, d) VALUES (1, 10)"))
			cl.batch(t, sqlStep("INSERT INTO ratios (id, d) VALUES (1, 2)"))
		},
	})
}

// In a table with TENANT KEY, a CHECK constraint can read the tenant column
// as any other column of the row.
func TestACheckConstraintReadsTheTenantColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE notes (tenant_id STRING, id INT64, owner STRING, PRIMARY KEY (id), CHECK (owner <> tenant_id), TENANT KEY (tenant_id))"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO notes (id, owner) VALUES (1, 't2')"))
			cl.failsIn(t, "t1", wantCheckViolation("public.notes", "_tenant_id_owner_check"), sqlStep("INSERT INTO notes (id, owner) VALUES (2, 't1')"))
		},
	})
}

// A CHECK constraint without CONSTRAINT has the name "_", the columns that
// its condition reads in the order of the columns of the table each with
// "_" after it, and "check": "_check" when it reads no column. When a
// constraint of the table has that name, the name gets the lowest number
// from 1 that frees it. A name that the DB would give over the limit of 63
// bytes of a name fails with INVALID_VALUE, and CONSTRAINT with a shorter
// name makes the constraint.
func TestCreateTableNamesItsCheckConstraints(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// The condition reads b before a, and the name has the order of
			// the table. The second constraint on the same columns gets 1.
			cl.execDDL(t, sqlStep("CREATE TABLE pairs (id INT64, a INT64, b INT64, PRIMARY KEY (id), CHECK (b > a), CHECK (a + b > 0))"))
			cl.batch(t, sqlStep("INSERT INTO pairs (id, a, b) VALUES (1, 1, 2)"))
			cl.fails(t, wantCheckViolation("public.pairs", "_a_b_check"), sqlStep("INSERT INTO pairs (id, a, b) VALUES (2, 2, 1)"))
			cl.fails(t, wantCheckViolation("public.pairs", "_a_b_check1"), sqlStep("INSERT INTO pairs (id, a, b) VALUES (2, -2, -1)"))

			cl.execDDL(t, sqlStep("CREATE TABLE closed (id INT64, PRIMARY KEY (id), CHECK (1 > 2), CHECK (id > 0))"))
			cl.fails(t, wantCheckViolation("public.closed", "_check"), sqlStep("INSERT INTO closed (id) VALUES (1)"))

			// The name _<56 letters>_check has 63 bytes, and a second
			// constraint on the column would be _<56 letters>_check1.
			long := strings.Repeat("c", 56)
			cl.execDDL(t, sqlStep(fmt.Sprintf("CREATE TABLE edge (id INT64, %s INT64, PRIMARY KEY (id), CHECK (%s > 0))", long, long)))
			cl.fails(t, wantCheckViolation("public.edge", "_"+long+"_check"), sqlStep("INSERT INTO edge (id, "+long+") VALUES (1, 0)"))
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.execDDLFails(t, invalidValue, sqlStep(fmt.Sprintf("CREATE TABLE over (id INT64, %s INT64, PRIMARY KEY (id), CHECK (%s > 0), CHECK (%s < 9))", long, long, long)))
			cl.execDDLFails(t, invalidValue, sqlStep("CREATE TABLE over (id INT64, "+strings.Repeat("d", 31)+" INT64, "+strings.Repeat("e", 31)+" INT64, PRIMARY KEY (id), CHECK ("+strings.Repeat("d", 31)+" < "+strings.Repeat("e", 31)+"))"))
			cl.execDDLFails(t, invalidValue, sqlStep("CREATE TABLE over (id INT64, PRIMARY KEY (id), CONSTRAINT _id_check CHECK (id > 0))"))
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "constraint", "objectName": "over.k"}},
				sqlStep("CREATE TABLE over (id INT64, n INT64, PRIMARY KEY (id), CONSTRAINT k UNIQUE (n), CONSTRAINT k CHECK (n > 0))"))
			cl.execDDL(t, sqlStep(fmt.Sprintf("CREATE TABLE over (id INT64, %s INT64, PRIMARY KEY (id), CHECK (%s > 0), CONSTRAINT second CHECK (%s < 9))", long, long, long)))
			cl.fails(t, wantCheckViolation("public.over", "second"), sqlStep("INSERT INTO over (id, "+long+") VALUES (1, 9)"))
		},
	})
}

// The condition of a CHECK constraint is a BOOL that reads the columns of
// its row alone, and calls only deterministic functions. CREATE TABLE fails
// with no table for a condition of another type, a column that the table
// does not have, a parameter, a subquery, an aggregate function, or a call
// of NOW(), uuidv7(), uuidv4(), or last_insert_value().
func TestCreateTableChecksTheConditionOfACheckConstraint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE other (id INT64, PRIMARY KEY (id))"))
			const head = "CREATE TABLE over (id INT64, PRIMARY KEY (id), CHECK ("
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, tc := range []struct {
				cond string
				want failure
			}{
				{"id + 1", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": fmt.Sprint(len(head))}}},
				{"nope > 0", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "over.nope"}}},
				{"id > $1", failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": fmt.Sprint(len(head) + len("id > "))}}},
				{"id > (SELECT max(id) FROM other)", invalid},
				{"EXISTS (SELECT 1 FROM other)", invalid},
				{"id IN (SELECT id FROM other)", invalid},
				{"count(*) > 0", invalid},
				{"id > ?", invalid},
				{"NOW() IS NOT NULL", invalid},
				{"CAST(uuidv7() AS STRING) <> ''", invalid},
				{"id > 0 OR uuidv4() IS NULL", invalid},
				{"last_insert_value(other.id) > 0", invalid},
			} {
				step := sqlStep(head + tc.cond + "))")
				if strings.Contains(tc.cond, "$1") || strings.Contains(tc.cond, "?") {
					step.Params = []*osmiav1.Value{int64Value(1)}
				}
				cl.execDDLFails(t, tc.want, step)
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM over"})
			checkFailure(t, "Query of a table that the failed batches created", got, missingTable("over"))
		},
	})
}

// A table has at most 64 CHECK constraints: CREATE TABLE with 64 succeeds
// and runs each, and with 65 fails with INVALID_VALUE.
func TestATableHasAtMost64CheckConstraints(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			create := func(n int) string {
				var b strings.Builder
				b.WriteString("CREATE TABLE many (id INT64, n INT64, PRIMARY KEY (id)")
				for i := range n {
					fmt.Fprintf(&b, ", CHECK (n <> %d)", i)
				}
				return b.String() + ")"
			}
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep(create(65)))
			cl.execDDL(t, sqlStep(create(64)))
			cl.batch(t, sqlStep("INSERT INTO many (id, n) VALUES (1, 64)"))
			cl.fails(t, wantCheckViolation("public.many", "_n_check"), sqlStep("INSERT INTO many (id, n) VALUES (2, 0)"))
			cl.fails(t, wantCheckViolation("public.many", "_n_check63"), sqlStep("INSERT INTO many (id, n) VALUES (2, 63)"))
		},
	})
}

// An error of the evaluation of a condition keeps its reason and its
// metadata: a condition that computes a value over the limit of 32 MiB
// fails with SIZE_LIMIT_EXCEEDED and limit=computed_value, and the row is
// not written.
func TestACheckConditionOverTheComputedValueLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			// body || body has 2 * (computedMaxBytes / 2) bytes, which take
			// more than the limit in a row.
			body := strings.Repeat("a", computedMaxBytes/2)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE doubled (id INT64, body STRING, PRIMARY KEY (id), CHECK (byte_length(body || body) > 0))"))
			over := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}}
			cl.fails(t, over, sqlStep("INSERT INTO doubled (id, body) VALUES (1, ?)", stringValue(body)))
			cl.batch(t, sqlStep("INSERT INTO doubled (id, body) VALUES (1, 'a')"))
			cl.fails(t, over, sqlStep("UPDATE doubled SET body = ?", stringValue(body)))
			columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "body", Type: "STRING"}}
			cl.checkBoth(t, "SELECT * FROM doubled", nil, columns, []*osmiav1.Row{values(int64Value(1), stringValue("a"))}, false)
		},
	})
}
