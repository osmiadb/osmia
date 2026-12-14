package conformance

import (
	"slices"
	"strings"
	"testing"
)

// BEGIN, COMMIT, and ROLLBACK in a script run an interactive transaction.
// COMMIT makes its writes visible, and ROLLBACK discards them. A statement in
// the transaction returns its rows.
func TestSQLScriptRunsInteractiveTransactions(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "BEGIN; INSERT INTO accounts (id, owner) VALUES (1, 'kept'); SELECT id, owner FROM accounts; COMMIT;"+
		"BEGIN; INSERT INTO accounts (id, owner) VALUES (2, 'discarded'); ROLLBACK;")
	r.wantExit(t, 0)
	if got, want := ownerRecords(t, r), []any{"kept"}; !slices.Equal(got, want) {
		t.Errorf("the SELECT in the transaction returned the owners %v, want %v", got, want)
	}
	after := sqlCLI(t, s, "", "-c", cliSelectRows)
	after.wantExit(t, 0)
	if got, want := ownerRecords(t, after), []any{"kept"}; !slices.Equal(got, want) {
		t.Errorf("after the transactions, the owners are %v, want %v", got, want)
	}
}

// A script that fails in a transaction, or that ends in one, exits with 1,
// and the transaction is rolled back.
func TestSQLScriptRollsBackAnOpenTransaction(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	for name, script := range map[string]string{
		"a failure":          "BEGIN; INSERT INTO accounts (id, owner) VALUES (1, 'x'); SELECT nope FROM accounts; COMMIT;",
		"DDL in transaction": "BEGIN; INSERT INTO accounts (id, owner) VALUES (1, 'x'); CREATE TABLE other (id INT64, PRIMARY KEY (id)); COMMIT;",
		"the end":            "BEGIN; INSERT INTO accounts (id, owner) VALUES (1, 'x');",
		"a BEGIN in a BEGIN": "BEGIN; INSERT INTO accounts (id, owner) VALUES (1, 'x'); BEGIN; COMMIT;",
	} {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, "", "-c", script)
			r.wantExit(t, 1)
			if r.stderr == "" {
				t.Error("osmia sql wrote no error to the standard error")
			}
			after := sqlCLI(t, s, "", "-c", cliSelectRows)
			after.wantExit(t, 0)
			if got := ownerRecords(t, after); len(got) != 0 {
				t.Errorf("the rolled back transaction left the owners %v", got)
			}
		})
	}
}

// BEGIN [READ ONLY] FOR TENANT <type> '<id>' runs the transaction with that
// tenant, with or without --tenant of the same tenant, and --tenant gives
// the tenant of a BEGIN without one. The tenant type tells two tenants with
// one tenant ID apart, and a tenant ID that is not in the canonical form of
// its tenant type fails the transaction with INVALID_VALUE.
func TestSQLBeginForTenant(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString).wantExit(t, 0)
	sqlCLI(t, s, "", "-c", createInvoices).wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:tenant_1", "-c", "BEGIN FOR TENANT public.tk_string 'tenant_1'; INSERT INTO invoices (id, amount) VALUES (1, 10); COMMIT;").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "public.tk_string:tenant_2", "-c", "BEGIN; INSERT INTO invoices (id, amount) VALUES (2, 20); COMMIT;").wantExit(t, 0)
	sqlCLI(t, s, "", "-c", "BEGIN READ ONLY FOR TENANT tk_string 'tenant_3'; COMMIT; BEGIN FOR TENANT tk_string 'tenant_3'; INSERT INTO invoices (id, amount) VALUES (3, 30); COMMIT;").wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "CROSS TENANT SELECT tenant_id, id FROM invoices ORDER BY id")
	r.wantExit(t, 0)
	var tenants []any
	for _, rec := range r.jsonRecords(t) {
		if v, ok := rec["tenant_id"]; ok {
			tenants = append(tenants, v)
		}
	}
	if want := []any{"tenant_1", "tenant_2", "tenant_3"}; !slices.Equal(tenants, want) {
		t.Errorf("the tenant IDs of the rows are %v, want %v", tenants, want)
	}

	sqlCLI(t, s, "", "-c", createTKInt64+"; "+createMembers).wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_int64:7", "-c", "INSERT INTO members (id) VALUES (1)").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:7", "-c", "INSERT INTO invoices (id, amount) VALUES (7, 70)").wantExit(t, 0)
	for _, tc := range []struct{ script, want string }{
		{"BEGIN READ ONLY FOR TENANT tk_int64 '7'; SELECT org, id FROM members; COMMIT;", `{"org":7,"id":1}`},
		{"BEGIN READ ONLY FOR TENANT tk_string '7'; SELECT tenant_id, id FROM invoices; COMMIT;", `{"tenant_id":"7","id":7}`},
	} {
		r := sqlCLI(t, s, "", "-c", tc.script)
		r.wantExit(t, 0)
		if got := strings.TrimSpace(r.stdout); !strings.Contains(got, tc.want) || strings.Count(got, "\n") != 0 {
			t.Errorf("%s wrote %q, want the one row %s", tc.script, got, tc.want)
		}
	}
	r = sqlCLI(t, s, "", "-c", "BEGIN READ ONLY FOR TENANT tk_int64 '007'; SELECT org, id FROM members; COMMIT;")
	r.wantExit(t, 1)
	if !strings.Contains(r.stderr, "INVALID_VALUE") {
		t.Errorf("BEGIN FOR TENANT tk_int64 '007' failed with:\n%s\nwant INVALID_VALUE", r.stderr)
	}
}

// A session with --tenant runs only that tenant: a CROSS TENANT query fails,
// in and out of a transaction, and writes no rows. Without --tenant, the
// same query reads every tenant.
func TestSQLRefusesACrossTenantQueryWithATenant(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString).wantExit(t, 0)
	sqlCLI(t, s, "", "-c", createInvoices).wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:tenant_1", "-c", "INSERT INTO invoices (id, amount) VALUES (1, 10)").wantExit(t, 0)
	const cross = "CROSS TENANT SELECT tenant_id, id FROM invoices"
	if r := sqlCLI(t, s, "", "-c", cross); r.code != 0 || len(r.jsonRecords(t)) != 1 {
		t.Fatalf("without --tenant, %s exited with %d and wrote %v, want the row", cross, r.code, r.jsonRecords(t))
	}
	for _, script := range []string{cross, "BEGIN READ ONLY; " + cross + "; COMMIT;"} {
		r := sqlCLI(t, s, "", "--tenant", "tk_string:tenant_1", "-c", script)
		r.wantExit(t, 1)
		if strings.Contains(r.stdout, "tenant_id") || r.stderr == "" {
			t.Errorf("with --tenant, %q wrote %q and the error %q, want only an error", script, r.stdout, r.stderr)
		}
	}
}

// In a BEGIN CATALOG, DDL and authentication statements commit together at
// COMMIT: all of them, or none of them. A statement of another class among
// them fails at once, before COMMIT, and so does a built-in type that
// breaks its rules. An empty BEGIN CATALOG fails at COMMIT, and so does
// BEGIN CATALOG with --tenant. The error of COMMIT names the statement that
// failed.
func TestSQLCommitsDDLStatementsTogether(t *testing.T) {
	parallel(t)
	s := startServer(t)
	tables := func(t *testing.T) []any {
		t.Helper()
		r := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT table_name FROM system.tables WHERE table_name IN ('ddl_a', 'ddl_b', 'ddl_c') ORDER BY table_name")
		r.wantExit(t, 0)
		var names []any
		for _, rec := range r.jsonRecords(t) {
			names = append(names, rec["table_name"])
		}
		return names
	}

	r := sqlCLI(t, s, "", "--format", "json", "-c", "BEGIN CATALOG; CREATE TABLE ddl_a (id INT64, PRIMARY KEY (id)); CREATE TABLE ddl_b (id INT64, a INT64, PRIMARY KEY (id), LINK a_link (a) TO ddl_a ENFORCED, INDEX (a)); COMMIT;")
	r.wantExit(t, 0)
	if got := len(r.jsonRecords(t)); got != 2 {
		t.Errorf("the transaction wrote %d records, want one for each statement\nstdout:\n%s", got, r.stdout)
	}
	if got, want := tables(t), []any{"ddl_a", "ddl_b"}; !slices.Equal(got, want) {
		t.Fatalf("after COMMIT, the tables are %v, want %v", got, want)
	}

	for name, tc := range map[string]struct {
		script string
		exit   int
	}{
		"a failure at COMMIT":          {"BEGIN CATALOG; CREATE TABLE ddl_c (id INT64, PRIMARY KEY (id)); CREATE TABLE ddl_a (id INT64, PRIMARY KEY (id)); COMMIT;", 1},
		"a mixed statement":            {"BEGIN CATALOG; CREATE TABLE ddl_c (id INT64, PRIMARY KEY (id)); INSERT INTO ddl_a (id) VALUES (1); COMMIT;", 1},
		"a nested BEGIN":               {"BEGIN CATALOG; CREATE TABLE ddl_c (id INT64, PRIMARY KEY (id)); BEGIN; COMMIT;", 1},
		"an empty transaction":         {"BEGIN CATALOG; COMMIT;", 1},
		"ROLLBACK":                     {"BEGIN CATALOG; CREATE TABLE ddl_c (id INT64, PRIMARY KEY (id)); ROLLBACK;", 0},
		"a type that breaks its rules": {"BEGIN CATALOG; CREATE TABLE ddl_c (id INT64, v DECIMAL(100, 2), PRIMARY KEY (id)); ROLLBACK;", 1},
		"DDL in BEGIN":                 {"BEGIN; CREATE TABLE ddl_c (id INT64, PRIMARY KEY (id)); COMMIT;", 1},
	} {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, "", "-c", tc.script)
			r.wantExit(t, tc.exit)
			if name == "a failure at COMMIT" && !strings.Contains(r.stderr, "statement 2 (CREATE TABLE ddl_a") {
				t.Errorf("the error of COMMIT does not name the statement 2:\n%s", r.stderr)
			}
			if got, want := tables(t), []any{"ddl_a", "ddl_b"}; !slices.Equal(got, want) {
				t.Errorf("the tables are %v, want %v", got, want)
			}
		})
	}
}

// BEGIN CATALOG with --tenant fails before it sends anything.
func TestSQLRefusesBeginCatalogWithATenant(t *testing.T) {
	parallel(t)
	s := startServer(t)
	r := sqlCLI(t, s, "", "--tenant", "tk_string:tenant_1", "-c", "BEGIN CATALOG; CREATE TABLE ddl_t (id INT64, PRIMARY KEY (id)); COMMIT;")
	r.wantExit(t, 1)
	after := sqlCLI(t, s, "", "-c", "SELECT table_name FROM system.tables WHERE table_name = 'ddl_t'")
	after.wantExit(t, 0)
	if got := after.jsonRecords(t); len(got) != 0 {
		t.Errorf("BEGIN CATALOG with --tenant created %v", got)
	}
}

// BEGIN READ ONLY runs SELECT on one snapshot, and a statement that writes
// fails in it.
func TestSQLBeginReadOnly(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	sqlCLI(t, s, "", "-c", "INSERT INTO accounts (id, owner) VALUES (1, 'kept')").wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "BEGIN READ ONLY; SELECT id, owner FROM accounts; EXPLAIN SELECT id FROM accounts; COMMIT;")
	r.wantExit(t, 0)
	if got, want := ownerRecords(t, r), []any{"kept"}; !slices.Equal(got, want) {
		t.Errorf("the SELECT in the read-only transaction returned the owners %v, want %v", got, want)
	}
	r = sqlCLI(t, s, "", "-c", "BEGIN READ ONLY; INSERT INTO accounts (id, owner) VALUES (2, 'x'); COMMIT;")
	r.wantExit(t, 1)
	if !strings.Contains(r.stderr, "INVALID_REQUEST") {
		t.Errorf("the INSERT in the read-only transaction failed with:\n%s\nwant INVALID_REQUEST", r.stderr)
	}
	after := sqlCLI(t, s, "", "-c", cliSelectRows)
	after.wantExit(t, 0)
	if got, want := ownerRecords(t, after), []any{"kept"}; !slices.Equal(got, want) {
		t.Errorf("after the read-only transactions, the owners are %v, want %v", got, want)
	}
}
