package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file declare UNIQUE constraints in CREATE TABLE, and
// write rows that keep them and rows that break them.

// The table of the tests of this file: email is unique, and org and n are
// unique together under the name org_n.
const createUniqueMembers = "CREATE TABLE members (id INT64, email Nullable(STRING), org STRING, n INT64, PRIMARY KEY (id), UNIQUE (email), CONSTRAINT org_n UNIQUE (org, n))"

var uniqueMembersColumns = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "email", Type: "Nullable(STRING)"}, {Name: "org", Type: "STRING"}, {Name: "n", Type: "INT64"}}

// uniqueMember returns a row of the table members. An empty email is NULL.
func uniqueMember(id int64, email, org string, n int64) *osmiav1.Row {
	e := nullValue()
	if email != "" {
		e = stringValue(email)
	}
	return values(int64Value(id), e, stringValue(org), int64Value(n))
}

// wantUniqueViolation is the failure of a statement that breaks the unique
// constraint constraint of the table table.
func wantUniqueViolation(table, constraint string) failure {
	return failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": table, "constraint": constraint}}
}

// A statement fails with UNIQUE_VIOLATION, with the table and the name of
// the constraint, when two rows have the same values in the columns of a
// unique constraint at its end: a new row and a row of an earlier
// statement, or two rows of the statement, from INSERT, UPDATE, or INSERT
// ... SELECT. Rows with NULL do not collide. A statement that has two rows
// with the same values only on its way, such as UPDATE t SET n = n + 1,
// succeeds. A value that an earlier statement of the batch freed can be
// written again. A failed batch leaves the rows as they were, and the
// constraints hold after a restart.
func TestAUniqueConstraintKeepsItsColumnsUnique(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createUniqueMembers))
			cl.batch(t,
				sqlStep("INSERT INTO members (id, email, org, n) VALUES (1, 'a', 'o', 1), (2, NULL, 'o', 2), (3, NULL, 'o', 3)"),
			)
			email := wantUniqueViolation("public.members", "_email_key")
			orgN := wantUniqueViolation("public.members", "org_n")
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO members (id, email, org, n) VALUES (4, 'a', 'p', 1)", email},
				{"INSERT INTO members (id, email, org, n) VALUES (4, 'b', 'o', 1)", orgN},
				{"INSERT INTO members (id, email, org, n) VALUES (4, 'b', 'p', 1), (5, 'b', 'q', 1)", atRow(email, 1)},
				{"UPDATE members SET email = 'a' WHERE id = 2", email},
				{"UPDATE members SET n = 1", orgN},
				{"INSERT INTO members (id, email, org, n) SELECT id + 10, email, 'p', n FROM members WHERE id = 1", email},
				{"INSERT INTO members (id, email, org, n) SELECT id + 10, NULL, org, n FROM members", orgN},
			} {
				cl.fails(t, tc.want, sqlStep(tc.sql))
			}
			want := []*osmiav1.Row{uniqueMember(1, "a", "o", 1), uniqueMember(2, "", "o", 2), uniqueMember(3, "", "o", 3)}
			cl.checkBoth(t, "SELECT * FROM members", nil, uniqueMembersColumns, want, false)

			res := cl.batch(t,
				sqlStep("UPDATE members SET n = n + 1"),
				sqlStep("INSERT INTO members (id, email, org, n) VALUES (4, NULL, 'o', 1)"),
				sqlStep("DELETE FROM members WHERE id = 1"),
				sqlStep("INSERT INTO members (id, email, org, n) VALUES (5, 'a', 'o', 5)"),
				sqlStep("UPDATE members SET email = 'b' WHERE id = 2"),
			)
			if res[0].GetMatchedCount() != 3 {
				t.Errorf("UPDATE members SET n = n + 1 has matched_count %d, want 3", res[0].GetMatchedCount())
			}
			want = []*osmiav1.Row{uniqueMember(2, "b", "o", 3), uniqueMember(3, "", "o", 4), uniqueMember(4, "", "o", 1), uniqueMember(5, "a", "o", 5)}
			cl.checkBoth(t, "SELECT * FROM members", nil, uniqueMembersColumns, want, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM members", nil, uniqueMembersColumns, want, false)
			}
			cl.fails(t, email, sqlStep("INSERT INTO members (id, email, org, n) VALUES (6, 'b', 'p', 1)"))
			cl.fails(t, orgN, sqlStep("INSERT INTO members (id, email, org, n) VALUES (6, NULL, 'o', 4)"))
		},
	})
}

// In a table with TENANT KEY, a unique constraint holds in each tenant: two
// tenants can have the same values, and one tenant cannot have them twice.
func TestAUniqueConstraintHoldsInEachTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), sqlStep("CREATE TABLE accounts (tenant_id tk_string, id INT64, email STRING, PRIMARY KEY (id), UNIQUE (email)) TENANT KEY (tenant_id)"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO accounts (tenant_id, id, email) VALUES ('t1', 1, 'a')"))
			cl.batchIn(t, "t2", sqlStep("INSERT INTO accounts (tenant_id, id, email) VALUES ('t2', 2, 'a')"))
			cl.failsIn(t, "t1", wantUniqueViolation("public.accounts", "_email_key"), sqlStep("INSERT INTO accounts (tenant_id, id, email) VALUES ('t1', 3, 'a')"))
			cl.batchIn(t, "t1", sqlStep("UPDATE accounts SET email = 'b'"), sqlStep("INSERT INTO accounts (tenant_id, id, email) VALUES ('t1', 3, 'a')"))
			columns := []*osmiav1.Column{{Name: "tenant_id", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "email", Type: "STRING"}}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM accounts", columns, []*osmiav1.Row{
				values(stringValue("t1"), int64Value(1), stringValue("b")),
				values(stringValue("t2"), int64Value(2), stringValue("a")),
				values(stringValue("t1"), int64Value(3), stringValue("a")),
			}, false)
		},
	})
}

// A unique constraint without CONSTRAINT has the name "_", its columns in
// the order of the constraint each with "_" after it, and "key". When a
// constraint of the table has that name, the name gets the lowest number
// from 1 that frees it. A name that the DB would give over the limit of 63
// bytes of a name fails with INVALID_VALUE, and CONSTRAINT with a shorter
// name makes the constraint. CREATE TABLE checks the columns of each
// constraint: columns of the table, each once, of a type that a unique
// constraint takes, and not the columns of another unique constraint, and
// the name of CONSTRAINT.
func TestCreateTableNamesAndChecksItsUniqueConstraints(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// The name of UNIQUE (a_b) is _a_b_key, so UNIQUE (a, b) gets
			// _a_b_key1. A row that breaks only (a, b) shows its name.
			cl.execDDL(t, sqlStep("CREATE TABLE ordered (id INT64, a INT64, b INT64, a_b INT64, PRIMARY KEY (id), UNIQUE (a_b), UNIQUE (a, b))"))
			cl.batch(t, sqlStep("INSERT INTO ordered (id, a, b, a_b) VALUES (1, 1, 2, 1)"))
			cl.fails(t, wantUniqueViolation("public.ordered", "_a_b_key1"), sqlStep("INSERT INTO ordered (id, a, b, a_b) VALUES (2, 1, 2, 2)"))
			cl.execDDL(t, sqlStep("CREATE TABLE reversed (id INT64, a INT64, b INT64, PRIMARY KEY (id), UNIQUE (b, a))"))
			cl.batch(t, sqlStep("INSERT INTO reversed (id, a, b) VALUES (1, 1, 2)"))
			cl.fails(t, wantUniqueViolation("public.reversed", "_b_a_key"), sqlStep("INSERT INTO reversed (id, a, b) VALUES (2, 1, 2)"))

			// The name _<58 letters>_key has 63 bytes, and a second
			// constraint with the same name, on the columns <28 letters> and
			// <29 letters>, would be _<58 letters>_key1.
			long := strings.Repeat("c", 58)
			left, right := strings.Repeat("c", 28), strings.Repeat("c", 29)
			both := left + "_" + right
			pair := fmt.Sprintf("id INT64, %s INT64, %s INT64, %s INT64, PRIMARY KEY (id)", both, left, right)
			cl.execDDL(t, sqlStep(fmt.Sprintf("CREATE TABLE edge (id INT64, %s INT64, PRIMARY KEY (id), UNIQUE (%s))", long, long)))
			cl.batch(t, sqlStep("INSERT INTO edge (id, "+long+") VALUES (1, 1)"))
			cl.fails(t, wantUniqueViolation("public.edge", "_"+long+"_key"), sqlStep("INSERT INTO edge (id, "+long+") VALUES (2, 1)"))

			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			const columns = "id INT64, a INT64, j JSON, arr Array(INT64), st Struct(x INT64), PRIMARY KEY (id)"
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{fmt.Sprintf("CREATE TABLE over (%s, UNIQUE (%s), UNIQUE (%s, %s))", pair, both, left, right), invalidValue},
				{fmt.Sprintf("CREATE TABLE over (id INT64, %s INT64, PRIMARY KEY (id), UNIQUE (%s), CONSTRAINT second UNIQUE (%s))", long, long, long), invalid},
				{"CREATE TABLE over (id INT64, " + strings.Repeat("d", 31) + " INT64, " + strings.Repeat("e", 31) + " INT64, PRIMARY KEY (id), UNIQUE (" + strings.Repeat("d", 31) + ", " + strings.Repeat("e", 31) + "))", invalidValue},
				{"CREATE TABLE over (" + columns + ", CONSTRAINT _a_key UNIQUE (a))", invalidValue},
				{"CREATE TABLE over (" + columns + ", CONSTRAINT Big UNIQUE (a))", invalidValue},
				{"CREATE TABLE over (" + columns + ", CONSTRAINT " + strings.Repeat("k", 64) + " UNIQUE (a))", invalidValue},
				{"CREATE TABLE over (" + columns + ", CONSTRAINT k UNIQUE (a), CONSTRAINT k UNIQUE (id))", failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "CONSTRAINT", "objectName": "public.over.k"}}},
				{"CREATE TABLE over (" + columns + ", UNIQUE (nope))", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.over.nope"}}},
				{"CREATE TABLE over (" + columns + ", UNIQUE (a, id, a))", invalid},
				{"CREATE TABLE over (" + columns + ", UNIQUE (j))", invalid},
				{"CREATE TABLE over (" + columns + ", UNIQUE (arr))", invalid},
				{"CREATE TABLE over (" + columns + ", UNIQUE (st))", invalid},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM over"})
			checkFailure(t, "Query of a table that the failed batches created", got, missingTable("over"))

			cl.execDDL(t,
				sqlStep(fmt.Sprintf("CREATE TABLE over (%s, UNIQUE (%s), CONSTRAINT second UNIQUE (%s, %s))", pair, both, left, right)),
			)
			cl.batch(t,
				sqlStep("INSERT INTO over (id, "+both+", "+left+", "+right+") VALUES (1, 1, 1, 1)"),
			)
		},
	})
}

// A table has at most 64 indexes and unique constraints together: CREATE
// TABLE with 64 unique constraints succeeds and keeps each, and with 65 (or
// 64 unique constraints plus an inline INDEX) fails with INVALID_VALUE. Each
// constraint has its own set of columns.
func TestATableHasAtMost64UniqueConstraints(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// The constraints are on distinct sets of columns: UNIQUE (n), and
			// UNIQUE (n, c<i>) after it.
			create := func(n int, extra string) string {
				var b strings.Builder
				b.WriteString("CREATE TABLE many (id INT64, n INT64")
				for i := 1; i < 65; i++ {
					fmt.Fprintf(&b, ", c%d Nullable(INT64)", i)
				}
				b.WriteString(", PRIMARY KEY (id), UNIQUE (n)")
				for i := 1; i < n; i++ {
					fmt.Fprintf(&b, ", UNIQUE (n, c%d)", i)
				}
				return b.String() + extra + ")"
			}
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.execDDLFails(t, invalidValue, sqlStep(create(65, "")))
			cl.execDDLFails(t, invalidValue, sqlStep(create(64, ", INDEX (n)")))
			cl.execDDL(t, sqlStep(create(64, "")))
			cl.batch(t, sqlStep("INSERT INTO many (id, n) VALUES (1, 1)"))
			got := cl.executeTx(t, sqlBatch("INSERT INTO many (id, n) VALUES (2, 1)"))
			if got.code != connect.CodeAlreadyExists || got.reason != "UNIQUE_VIOLATION" || got.metadata["objectType"] != "TABLE" || got.metadata["objectName"] != "public.many" || !strings.HasPrefix(got.metadata["constraint"], "_n_key") {
				t.Errorf("an INSERT of a value of n that a row has = %v, want UNIQUE_VIOLATION of a constraint _n_key...", got)
			}
		},
	})
}

// Two transactions that write the same values of a unique constraint with
// their snapshots before either commits do not both commit. Batch A writes
// the value and waits before its commit, batch B writes the same value with
// another primary key and commits, and then A fails with UNIQUE_VIOLATION:
// A conflicts with B, and its run on the state with B meets the row of B.
// A batch A that writes another value commits, with no conflict.
func TestConcurrentWritesOfOneUniqueValueCommitOnce(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE users (id INT64, email STRING, PRIMARY KEY (id), UNIQUE (email))"))
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO users (id, email) VALUES (1, 'a')"), func() {
				cl.batch(t, sqlStep("INSERT INTO users (id, email) VALUES (2, 'a')"))
			})
			want := wantUniqueViolation("public.users", "_email_key")
			want.metadata["stepIndex"] = "0"
			checkFailure(t, "batch A after batch B wrote its value", got, want)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want one conflict of batch A", before.conflicts, after.conflicts)
			}
			before = batchTxCounts(t, s)
			got, _ = heldBatch(t, cl, control, sqlBatch("INSERT INTO users (id, email) VALUES (3, 'b')"), func() {
				cl.batch(t, sqlStep("INSERT INTO users (id, email) VALUES (4, 'c')"))
			})
			wantCommit(t, got, nil)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want no conflict of a batch A with another value", before.conflicts, after.conflicts)
			}
			columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "email", Type: "STRING"}}
			cl.checkBoth(t, "SELECT * FROM users", nil, columns, []*osmiav1.Row{
				values(int64Value(2), stringValue("a")),
				values(int64Value(3), stringValue("b")),
				values(int64Value(4), stringValue("c")),
			}, false)
		},
	})
}
