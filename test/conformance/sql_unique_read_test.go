package conformance

import (
	"maps"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// uniqueTables creates the tables of the tests of reads that narrow the rows
// by a UNIQUE constraint and by indexes: flat without keys but the primary
// key, and users with the same columns and rows, the UNIQUE constraints
// users_email on (email) and users_org_code on (org, code), and the indexes
// on status and created_at.
func uniqueTables(t *testing.T, cl *client) {
	t.Helper()
	const columns = " (id INT64, email Nullable(STRING), org INT64, code Nullable(INT64), status STRING, created_at INT64, note STRING, PRIMARY KEY (id)"
	const rows = " (id, email, org, code, status, created_at, note) VALUES " +
		"(1, 'a@x', 1, 1, 'ACTIVE', 10, ''), (2, 'b@x', 1, 2, 'ACTIVE', 20, ''), (3, 'c@x', 1, 3, 'INACTIVE', 30, ''), " +
		"(4, NULL, 2, 1, 'ACTIVE', 40, ''), (5, NULL, 2, NULL, 'VIP', 50, ''), (6, 'f@x', 2, 2, 'VIP', 60, ''), " +
		"(7, 'g@x', 3, NULL, 'ACTIVE', 70, ''), (8, 'h@x', 3, 5, 'INACTIVE', 80, '')"
	cl.execDDL(t,
		sqlStep("CREATE TABLE flat"+columns+")"),
		sqlStep("CREATE TABLE users"+columns+", CONSTRAINT users_email UNIQUE (email), CONSTRAINT users_org_code UNIQUE (org, code), INDEX (status), INDEX (created_at))"),
		sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
	)
	cl.batch(t, sqlStep("INSERT INTO flat"+rows), sqlStep("INSERT INTO users"+rows))
}

// A single '=' on each column of a UNIQUE constraint reads by the constraint
// alone, also when other conditions or ORDER BY have indexes. Otherwise a
// condition on the first columns of a UNIQUE constraint narrows the rows of
// a read by indexes as a read of the constraint, which EXPLAIN gives after
// the read of the primary key and before the reads of the indexes. The read
// returns the rows of a read without the constraint and the indexes.
func TestAUniqueConstraintNarrowsAReadByIndexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			uniqueTables(t, cl)
			email := keyRead("users", "UNIQUE", "users_email", "email")
			status := keyRead("users", "INDEX", "status", "status")
			for _, e := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"SELECT id FROM users WHERE email = 'a@x' AND status = 'ACTIVE'", []*osmiav1.Row{email}},
				{"SELECT id FROM users WHERE email = 'a@x' ORDER BY created_at DESC", []*osmiav1.Row{email}},
				{"SELECT id FROM users WHERE org = 1 AND code = 2 AND status = 'VIP'", []*osmiav1.Row{keyRead("users", "UNIQUE", "users_org_code", "org", "code")}},
				{"SELECT id FROM users WHERE email IN ('a@x', 'b@x') AND status = 'ACTIVE'", []*osmiav1.Row{email, status}},
				{"SELECT id FROM users WHERE email = 'a@x' OR status = 'VIP'", []*osmiav1.Row{email, status}},
				{"SELECT id FROM users WHERE email IS NULL AND status = 'ACTIVE'", []*osmiav1.Row{email, status}},
				{"SELECT id FROM users WHERE NOT (email = 'a@x') AND status = 'ACTIVE'", []*osmiav1.Row{email, status}},
				{"SELECT id FROM users WHERE org = 1 AND code >= 2 AND status = 'ACTIVE'", []*osmiav1.Row{keyRead("users", "UNIQUE", "users_org_code", "org", "code"), status}},
				{"SELECT id FROM users WHERE (email = 'a@x' OR id = 6) AND status = 'VIP'", []*osmiav1.Row{keyRead("users", "PRIMARY_KEY", "", "id"), email, status}},
				{"SELECT id FROM users WHERE email > 'b' ORDER BY created_at", []*osmiav1.Row{email, keyRead("users", "INDEX", "created_at")}},
			} {
				cl.checkBoth(t, "EXPLAIN "+e.sql, nil, explainColumns, e.want, true)
			}
			for _, where := range []string{
				"email = 'a@x' AND status = 'ACTIVE'",
				"email IN ('a@x', 'b@x', 'z@x') AND status = 'ACTIVE'",
				"email IN ('a@x', NULL) AND status = 'ACTIVE'",
				"email = 'a@x' OR status = 'VIP'",
				"email IS NULL AND status = 'ACTIVE'",
				"email IS NOT DISTINCT FROM NULL AND status IN ('ACTIVE', 'VIP')",
				"email IS NOT DISTINCT FROM 'f@x' AND status IN ('ACTIVE', 'VIP')",
				"NOT (email = 'a@x') AND status = 'ACTIVE'",
				"NOT (email IS NOT DISTINCT FROM NULL) AND status = 'ACTIVE'",
				"NOT (email IN ('a@x', NULL)) AND status = 'ACTIVE'",
				"email > 'b' AND created_at < 70",
				"email BETWEEN 'a' AND 'c' OR status = 'VIP'",
				"NOT (email BETWEEN 'b' AND NULL) AND status = 'ACTIVE'",
				"has(ARRAY['b@x', 'g@x'], email) AND status = 'ACTIVE'",
				"email IN (SELECT email FROM flat WHERE org = 1) AND status = 'ACTIVE'",
				"org = 2 AND code >= 1 AND status IN ('ACTIVE', 'VIP')",
				"org = 3 AND code IS NULL AND status = 'ACTIVE'",
				"org IN (1, 2) AND code IN (2, 3) AND created_at > 0",
			} {
				got, want := "SELECT id FROM users WHERE "+where, "SELECT id FROM flat WHERE "+where
				code, res := cl.query(t, &osmiav1.QueryRequest{Sql: want})
				if code.code != 0 {
					t.Fatalf("Query of %s = %v, want the rows", want, code)
				}
				cl.checkBoth(t, got, nil, cols("id", "INT64"), res.GetRows(), false)
			}
		},
	})
}

// A transaction that reads by a UNIQUE constraint and an index sees the rows
// that it wrote. It conflicts with a write of a row that it read, through
// one of its reads, and with a write of an entry of the constraint in its
// ranges, through the read of the constraint. It does not conflict with a
// write of an entry out of the ranges: it reads no range of the primary
// key.
func TestAReadByAUniqueConstraintAndAnIndexConflictsThroughTheConstraint(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		uniqueTables(t, cl)
		const read = "SELECT id FROM users WHERE email IN ('a@x', 'n@x') AND status = 'ACTIVE'"
		emailRead := readMetadata("public.users", "UNIQUE", "users_email", "email", "users")
		statusRead := readMetadata("public.users", "INDEX", "status", "status", "users")
		for i, w := range []struct {
			name     string
			write    string
			conflict []map[string]string
		}{
			{"a change of an entry out of the ranges", "UPDATE users SET email = 'z@x' WHERE id = 3", nil},
			{"a change of a row that the read gave", "UPDATE users SET note = 'n' WHERE id = 1", []map[string]string{emailRead, statusRead}},
			{"an insert of an entry in the ranges", "INSERT INTO users (id, email, org, code, status, created_at, note) VALUES (9, 'n@x', 9, 9, 'INACTIVE', 90, '')", []map[string]string{emailRead}},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			if got := rowInt64s(tx.run(t, sqlStep(read)).GetRows().GetRows(), 0); !slices.Equal(got, []int64{1}) {
				t.Fatalf("%s: the read gives %v, want [1]", w.name, got)
			}
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.batch(t, sqlStep(w.write))
			got := tx.commit(t)
			switch {
			case w.conflict == nil && got.code != 0:
				t.Errorf("%s: the commit = %v, want it committed", w.name, got)
			case w.conflict != nil && (got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" || !slices.ContainsFunc(w.conflict, func(m map[string]string) bool { return maps.Equal(m, got.metadata) })):
				t.Errorf("%s: the commit = %v, want TX_CONFLICT with the metadata of one of %v", w.name, got, w.conflict)
			}
		}

		// The transaction reads the rows that it wrote: a value of the
		// constraint, and NULL.
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO users (id, email, org, code, status, created_at, note) VALUES (20, 'w@x', 20, 1, 'ACTIVE', 200, ''), (21, NULL, 21, 1, 'ACTIVE', 210, '')"))
		tx.run(t, sqlStep("UPDATE users SET email = NULL WHERE id = 2"))
		for _, q := range []struct {
			sql  string
			want []int64
		}{
			{"SELECT id FROM users WHERE email IN ('w@x', 'a@x') AND status = 'ACTIVE'", []int64{1, 20}},
			{"SELECT id FROM users WHERE email IS NULL AND status = 'ACTIVE'", []int64{2, 4, 21}},
			{"SELECT id FROM users WHERE NOT (email = 'a@x') AND status = 'ACTIVE'", []int64{7, 20}},
			{"SELECT id FROM users WHERE email > 'v' OR status = 'VIP'", []int64{3, 5, 6, 20}},
		} {
			got := rowInt64s(tx.run(t, sqlStep(q.sql)).GetRows().GetRows(), 0)
			if slices.Sort(got); !slices.Equal(got, q.want) {
				t.Errorf("%s in the transaction gives %v, want %v", q.sql, got, q.want)
			}
		}
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Fatalf("rollback = %v", got)
		}
	}))
}
