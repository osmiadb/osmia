package conformance

import (
	"slices"
	"strings"
	"testing"
)

// The test in this file maintains one tenant with osmia sql and osmia dlq
// and the fence token that osmia auth keygen --fence makes, as an operator
// does: it fences the tenant, works on it with the token, and unfences it.

// fenceCLI is a server for the tests of the fence of a tenant with the CLI.
type fenceCLI struct {
	t *testing.T
	s *osmiaServer
}

// sql runs osmia sql against the server with the environment env, and the
// statements script of -c after args.
func (f fenceCLI) sql(env []string, script string, args ...string) cliRun {
	f.t.Helper()
	return runCLI(f.t, append(append([]string{"sql", "--addr", f.s.addr}, args...), "-c", script), env, "")
}

// ok runs osmia sql as sql does, and fails the test unless it exits with 0.
// It returns the JSON Lines of the rows that it wrote.
func (f fenceCLI) ok(env []string, script string, args ...string) []map[string]any {
	f.t.Helper()
	r := f.sql(env, script, args...)
	r.wantExit(f.t, 0)
	return r.jsonRecords(f.t)
}

// fenced runs osmia sql as sql does, and fails the test unless it exits
// with 1 and the error TENANT_FENCED, and wrote no row.
func (f fenceCLI) fenced(env []string, script string, args ...string) {
	f.t.Helper()
	r := f.sql(env, script, args...)
	r.wantExit(f.t, 1)
	if !strings.Contains(r.stderr, "TENANT_FENCED") || r.stdout != "" {
		f.t.Fatalf("%q with %q wrote %q and the error %q, want TENANT_FENCED alone", script, args, r.stdout, r.stderr)
	}
}

// columnValues returns the values of the member key of each record of recs.
func columnValues(recs []map[string]any, key string) []any {
	var out []any
	for _, rec := range recs {
		if v, ok := rec[key]; ok {
			out = append(out, v)
		}
	}
	return out
}

// An operator maintains the tenant acme with osmia sql and osmia dlq:
// FENCE TENANT with a fence token of osmia auth keygen --fence fences it,
// and each request of the tenant then needs the token, from --fence-token
// or from OSMIA_FENCE_TOKEN, with --tenant or in BEGIN [READ ONLY] FOR
// TENANT: SELECT, a write, PURGE TENANT, and osmia dlq redrive and delete.
// A default CROSS TENANT query fails with TENANT_FENCED, and CROSS TENANT
// EXCLUDING FENCED, without --tenant and --fence-token, reads the other
// tenants. FENCE TENANT REPLACE and FORCE take the fence over with a new
// token, after which the old token fails. UNFENCE TENANT with the token,
// and UNFENCE TENANT FORCE without one, end the fence.
func TestSQLCLIFenceMaintainsATenant(t *testing.T) {
	parallel(t)
	f := fenceCLI{t: t, s: startServer(t)}
	tokens := make([]string, 3)
	for i := range tokens {
		tokens[i] = keygenJSON(t, nil, []string{"fence_token"}, "--fence")["fence_token"].(string)
	}
	acme := []string{"--tenant", "tk_string:acme"}
	withToken := func(i int) []string { return append(slices.Clone(acme), "--fence-token", tokens[i]) }
	f.ok(nil, createTKString+"; "+createInvoices+"; CREATE QUEUE jobs (tenant_id tk_string, n INT64) TENANT KEY (tenant_id);")
	for _, tn := range []string{"acme", "beta"} {
		f.ok(nil, "INSERT INTO invoices (id, amount) VALUES (1, 10), (2, 20); INSERT INTO dead_letters(jobs) (n) VALUES (1); INSERT INTO dead_letters(jobs) (n) VALUES (2);", "--tenant", "tk_string:"+tn)
	}

	f.ok(nil, "FENCE TENANT", withToken(0)...)
	f.fenced(nil, "SELECT id FROM invoices", acme...)
	f.fenced(nil, "SELECT id FROM invoices", withToken(1)...)
	if got := columnValues(f.ok([]string{"OSMIA_FENCE_TOKEN=" + tokens[0]}, "SELECT id FROM invoices ORDER BY id", acme...), "id"); len(got) != 2 {
		t.Fatalf("SELECT with OSMIA_FENCE_TOKEN gave the IDs %v, want 2", got)
	}
	f.fenced(nil, "CROSS TENANT SELECT tenant_id, id FROM invoices")
	if got := columnValues(f.ok(nil, "CROSS TENANT EXCLUDING FENCED SELECT tenant_id, id FROM invoices ORDER BY tenant_id, id"), "tenant_id"); !slices.Equal(got, []any{"beta", "beta"}) {
		t.Fatalf("CROSS TENANT EXCLUDING FENCED gave the tenants %v, want beta alone", got)
	}
	r := f.sql(nil, "CROSS TENANT EXCLUDING FENCED SELECT tenant_id, id FROM invoices", "--fence-token", tokens[0])
	r.wantExit(t, 1)
	if r.stdout != "" || !strings.Contains(r.stderr, "--fence-token") {
		t.Fatalf("CROSS TENANT with --fence-token wrote %q and the error %q, want an error about --fence-token", r.stdout, r.stderr)
	}

	f.ok(nil, "BEGIN FOR TENANT tk_string 'acme'; INSERT INTO invoices (id, amount) VALUES (3, 30); COMMIT;", "--fence-token", tokens[0])
	f.fenced(nil, "BEGIN READ ONLY FOR TENANT tk_string 'acme'; SELECT id FROM invoices; COMMIT;")
	if got := columnValues(f.ok(nil, "BEGIN READ ONLY FOR TENANT tk_string 'acme'; SELECT id FROM invoices ORDER BY id; COMMIT;", "--fence-token", tokens[0]), "id"); len(got) != 3 {
		t.Fatalf("BEGIN READ ONLY FOR TENANT with --fence-token gave the IDs %v, want 3", got)
	}

	dlq := func(token string, args ...string) cliRun {
		t.Helper()
		args = append(append([]string{"dlq"}, args...), "--yes", "--tenant", "tk_string:acme", "--addr", f.s.addr)
		if token != "" {
			args = append(args, "--fence-token", token)
		}
		return runCLI(t, args, nil, "")
	}
	dlq("", "redrive", "jobs").wantExit(t, 1)
	dlq(tokens[0], "redrive", "jobs", "--where", "n = 1").wantExit(t, 0)
	dlq(tokens[0], "delete", "jobs", "--where", "n = 2").wantExit(t, 0)
	if got := columnValues(f.ok(nil, "SELECT count(*) AS c FROM dead_letters(jobs)", withToken(0)...), "c"); !slices.Equal(got, []any{float64(0)}) {
		t.Fatalf("the DLQ of acme after the redrive and the delete counts %v, want 0", got)
	}
	if got := columnValues(f.ok(nil, "CROSS TENANT EXCLUDING FENCED SELECT tenant_id FROM dead_letters(jobs) ORDER BY tenant_id"), "tenant_id"); !slices.Equal(got, []any{"beta", "beta"}) {
		t.Fatalf("the DLQ with EXCLUDING FENCED holds the events of %v, want the 2 events of beta", got)
	}

	ids := columnValues(f.ok(nil, "CROSS TENANT SELECT fence_id FROM system.tenant_fences WHERE tenant = 'acme'"), "fence_id")
	if len(ids) != 1 {
		t.Fatalf("system.tenant_fences shows the fences %v of acme, want one", ids)
	}
	f.fenced(nil, "FENCE TENANT REPLACE CAST('ffffffff-ffff-7fff-bfff-ffffffffffff' AS UUID)", withToken(1)...)
	f.ok(nil, "FENCE TENANT REPLACE CAST('"+ids[0].(string)+"' AS UUID)", withToken(1)...)
	f.fenced(nil, "SELECT id FROM invoices", withToken(0)...)
	f.ok(nil, "SELECT id FROM invoices", withToken(1)...)
	f.ok(nil, "FENCE TENANT FORCE", withToken(2)...)
	f.fenced(nil, "SELECT id FROM invoices", withToken(1)...)
	f.ok(nil, "PURGE TENANT FORCE", withToken(2)...)
	if got := f.ok(nil, "SELECT id FROM invoices", withToken(2)...); len(got) != 0 {
		t.Fatalf("SELECT after PURGE TENANT gave %v, want no row", got)
	}
	f.fenced(nil, "CROSS TENANT SELECT tenant_id, id FROM invoices WHERE tenant_id = 'acme'")
	f.fenced(nil, "UNFENCE TENANT", withToken(1)...)
	f.ok(nil, "UNFENCE TENANT", withToken(2)...)
	f.ok(nil, "INSERT INTO invoices (id, amount) VALUES (4, 40)", acme...)
	if got := columnValues(f.ok(nil, "CROSS TENANT SELECT tenant_id FROM invoices ORDER BY tenant_id, id"), "tenant_id"); !slices.Equal(got, []any{"acme", "beta", "beta"}) {
		t.Fatalf("CROSS TENANT after UNFENCE TENANT gave the tenants %v, want acme and beta", got)
	}

	f.ok(nil, "FENCE TENANT", withToken(0)...)
	f.fenced(nil, "SELECT id FROM invoices", acme...)
	f.ok(nil, "UNFENCE TENANT FORCE", acme...)
	f.ok(nil, "SELECT id FROM invoices", acme...)
	if fences := f.ok(nil, "CROSS TENANT SELECT tenant FROM system.tenant_fences"); len(fences) != 0 {
		t.Fatalf("system.tenant_fences shows %v after UNFENCE TENANT FORCE, want no fence", fences)
	}
}
