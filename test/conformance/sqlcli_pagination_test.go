package conformance

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// osmia sql --help shows --page-size and --page-token and exits with 0.
// Invalid --page-size or --page-token combinations exit with 3 before sending
// any statement, and never echo raw page_token values.
func TestSQLPaginationFlagsExitCode3AndHelp(t *testing.T) {
	parallel(t)

	t.Run("help", func(t *testing.T) {
		r := runCLI(t, []string{"sql", "--help"}, nil, "")
		r.wantExit(t, 0)
		if r.stderr != "" {
			t.Errorf("osmia sql --help wrote stderr %q, want empty", r.stderr)
		}
		for _, want := range []string{"--page-size", "--page-token", "-c", "-f", "--addr"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("osmia sql --help missing %q:\n%s", want, r.stdout)
			}
		}
	})

	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)

	const secretTok = "CONFORMANCE_SECRET_PAGE_TOKEN_123"
	insert := "INSERT INTO accounts (id, owner) VALUES (99, 'must_not_run')"

	twoStmtFile := filepath.Join(t.TempDir(), "two.sql")
	if err := os.WriteFile(twoStmtFile, []byte(insert+"; SELECT id FROM accounts ORDER BY id;"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(t.TempDir(), "empty.sql")
	if err := os.WriteFile(emptyFile, []byte("  -- comment only\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := map[string]struct {
		args  []string
		stdin string
	}{
		"page-size 0":                {args: []string{"--page-size", "0", "-c", insert}},
		"page-size negative":         {args: []string{"--page-size", "-1", "-c", insert}},
		"page-size non-numeric":      {args: []string{"--page-size", "abc", "-c", insert}},
		"page-size above max uint32": {args: []string{"--page-size", strconv.FormatUint(uint64(math.MaxUint32)+1, 10), "-c", insert}},
		"page-token without size":    {args: []string{"--page-token", secretTok, "-c", insert}},
		"page-token with -c 0 stmts": {args: []string{"--page-size", "2", "--page-token", secretTok, "-c", " ; "}},
		"page-token with -c 2 stmts": {args: []string{"--page-size", "2", "--page-token", secretTok, "-c", insert + "; SELECT 1"}},
		"page-token with -f 0 stmts": {args: []string{"--page-size", "2", "--page-token", secretTok, "-f", emptyFile}},
		"page-token with -f 2 stmts": {args: []string{"--page-size", "2", "--page-token", secretTok, "-f", twoStmtFile}},
		"page-token with stdin 0":    {args: []string{"--page-size", "2", "--page-token", secretTok}, stdin: "  "},
		"page-token with stdin 2":    {args: []string{"--page-size", "2", "--page-token", secretTok}, stdin: insert + "; SELECT 1"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, tt.stdin, tt.args...)
			r.wantExit(t, 3)
			if r.stdout != "" || r.stderr == "" {
				t.Errorf("got stdout=%q stderr=%q, want empty stdout and non-empty stderr", r.stdout, r.stderr)
			}
			if strings.Contains(r.stderr, secretTok) || strings.Contains(r.stdout, secretTok) {
				t.Errorf("raw page_token leaked: stdout=%q stderr=%q", r.stdout, r.stderr)
			}
		})
	}

	after := sqlCLI(t, s, "", "-c", "SELECT id, owner FROM accounts ORDER BY id")
	after.wantExit(t, 0)
	if got := ownerRecords(t, after); len(got) != 0 {
		t.Errorf("invalid CLI arguments executed statements and inserted rows: %v", got)
	}
}

// Non-interactive --page-size paginates SELECT and EXPLAIN SELECT outside
// BEGIN (across separate Query RPCs) and inside BEGIN ... COMMIT (via SqlStep),
// leaves page_size=0 on non-SELECT statements, preserves --tenant and
// BEGIN FOR TENANT, and exits with 1 on server pagination errors.
func TestSQLPaginationNonInteractiveQueryAndBeginCommit(t *testing.T) {
	parallel(t)
	s := startServer(t)

	setup := createAccounts + "; " + createTKString + "; " + createInvoices + "; " +
		"INSERT INTO accounts (id, owner) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');"
	sqlCLI(t, s, "", "-c", setup).wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:t1", "-c", "INSERT INTO invoices (id, amount) VALUES (1, 10), (2, 20), (3, 30);").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:t2", "-c", "INSERT INTO invoices (id, amount) VALUES (1, 100), (2, 200), (3, 300);").wantExit(t, 0)

	// Multi-page SELECT via -c, -f, and stdin in JSON format.
	querySQL := "SELECT id, owner FROM accounts ORDER BY id;"
	scriptFile := filepath.Join(t.TempDir(), "query.sql")
	if err := os.WriteFile(scriptFile, []byte(querySQL), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() cliRun{
		"-c":    func() cliRun { return sqlCLI(t, s, "", "--page-size", "2", "--format", "json", "-c", querySQL) },
		"-f":    func() cliRun { return sqlCLI(t, s, "", "--page-size=2", "--format", "json", "-f", scriptFile) },
		"stdin": func() cliRun { return sqlCLI(t, s, querySQL, "--page-size", "2", "--format", "json") },
	} {
		t.Run("json/"+name, func(t *testing.T) {
			r := run()
			r.wantExit(t, 0)
			if got, want := ownerRecords(t, r), []any{"a", "b", "c", "d", "e"}; !slices.Equal(got, want) {
				t.Errorf("owners = %v, want %v\nstdout:\n%s", got, want, r.stdout)
			}
		})
	}

	// Table format across multiple pages.
	t.Run("table", func(t *testing.T) {
		r := sqlCLI(t, s, "", "--page-size", "2", "--format", "table", "-c", querySQL)
		r.wantExit(t, 0)
		for _, want := range []string{"owner", "a", "b", "c", "d", "e"} {
			if !strings.Contains(r.stdout, want) {
				t.Errorf("table output missing %q:\n%s", want, r.stdout)
			}
		}
	})

	// Multi-statement script with non-SELECT, SELECT, EXPLAIN SELECT, and EXPLAIN INSERT.
	t.Run("mixed statements", func(t *testing.T) {
		script := strings.Join([]string{
			"CREATE TABLE notes (id INT64, body STRING, PRIMARY KEY (id))",
			"INSERT INTO notes (id, body) VALUES (1, 'n1'), (2, 'n2'), (3, 'n3')",
			"SELECT id, body FROM notes ORDER BY id",
			"EXPLAIN SELECT id, body FROM notes ORDER BY id",
			"EXPLAIN INSERT INTO notes (id, body) VALUES (4, 'n4')",
		}, "; ")
		r := sqlCLI(t, s, "", "--page-size", "2", "--format", "json", "-c", script)
		r.wantExit(t, 0)
		var bodies []any
		for _, rec := range r.jsonRecords(t) {
			if v, ok := rec["body"]; ok {
				bodies = append(bodies, v)
			}
		}
		if want := []any{"n1", "n2", "n3"}; !slices.Equal(bodies, want) {
			t.Errorf("bodies = %v, want %v", bodies, want)
		}
	})

	// --tenant preserved across every page of Query.
	t.Run("tenant query", func(t *testing.T) {
		r := sqlCLI(t, s, "", "--tenant", "tk_string:t1", "--page-size", "1", "--format", "json", "-c", "SELECT id, amount FROM invoices ORDER BY id")
		r.wantExit(t, 0)
		var amounts []any
		for _, rec := range r.jsonRecords(t) {
			amounts = append(amounts, rec["amount"])
		}
		if want := []any{10.0, 20.0, 30.0}; !slices.Equal(amounts, want) {
			t.Errorf("tenant t1 amounts = %v, want %v", amounts, want)
		}
	})

	// Inside BEGIN ... COMMIT and BEGIN FOR TENANT, SqlStep loops until next_page_token == "".
	t.Run("begin commit", func(t *testing.T) {
		script := "BEGIN FOR TENANT tk_string 't2'; " +
			"INSERT INTO invoices (id, amount) VALUES (4, 400); " +
			"SELECT id, amount FROM invoices ORDER BY id; " +
			"COMMIT;"
		r := sqlCLI(t, s, "", "--tenant", "tk_string:t2", "--page-size", "2", "--format", "json", "-c", script)
		r.wantExit(t, 0)
		var amounts []any
		for _, rec := range r.jsonRecords(t) {
			if v, ok := rec["amount"]; ok {
				amounts = append(amounts, v)
			}
		}
		if want := []any{100.0, 200.0, 300.0, 400.0}; !slices.Equal(amounts, want) {
			t.Errorf("BEGIN FOR TENANT amounts = %v, want %v", amounts, want)
		}
	})

	// Server errors exit with code 1 and never leak raw page_token.
	const badTok = "INVALID_RAW_TOKEN_SENTINEL_999"
	for name, args := range map[string][]string{
		"SELECT without ORDER BY":         {"--page-size", "2", "-c", "SELECT id FROM accounts"},
		"EXPLAIN SELECT without ORDER BY": {"--page-size", "2", "-c", "EXPLAIN SELECT id FROM accounts"},
		"invalid page-token":              {"--page-size", "2", "--page-token", badTok, "-c", "SELECT id FROM accounts ORDER BY id"},
	} {
		t.Run("error/"+name, func(t *testing.T) {
			r := sqlCLI(t, s, "", args...)
			r.wantExit(t, 1)
			if r.stderr == "" {
				t.Error("expected error on stderr, got empty")
			}
			if strings.Contains(r.stderr, badTok) || strings.Contains(r.stdout, badTok) {
				t.Errorf("raw page_token leaked: stdout=%q stderr=%q", r.stdout, r.stderr)
			}
		})
	}
}

// --page-token resumes a single statement from the exact page position via -c,
// -f, and stdin, and fails with exit code 1 when the query or tenant does not
// match the token.
func TestSQLPaginationPageTokenResume(t *testing.T) {
	parallel(t)
	s := startServer(t)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep(createAccounts), sqlStep(createTKString), sqlStep(createInvoices))
	cl.batch(t, sqlStep("INSERT INTO accounts (id, owner) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')"))
	sqlCLI(t, s, "", "--tenant", "tk_string:t1", "-c", "INSERT INTO invoices (id, amount) VALUES (1, 10), (2, 20), (3, 30)").wantExit(t, 0)

	querySQL := "SELECT id, owner FROM accounts ORDER BY id"
	out, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: querySQL, PageSize: 2})
	if out.code != 0 || p1.GetNextPageToken() == "" {
		t.Fatalf("initial QueryPage failed: out=%+v next=%q", out, p1.GetNextPageToken())
	}
	tok := p1.GetNextPageToken()

	scriptFile := filepath.Join(t.TempDir(), "resume.sql")
	if err := os.WriteFile(scriptFile, []byte(querySQL+";\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() cliRun{
		"-c":    func() cliRun { return sqlCLI(t, s, "", "--page-size", "2", "--page-token", tok, "-c", querySQL) },
		"-f":    func() cliRun { return sqlCLI(t, s, "", "--page-size", "2", "--page-token", tok, "-f", scriptFile) },
		"stdin": func() cliRun { return sqlCLI(t, s, querySQL, "--page-size", "2", "--page-token", tok) },
	} {
		t.Run("resume/"+name, func(t *testing.T) {
			r := run()
			r.wantExit(t, 0)
			if got, want := ownerRecords(t, r), []any{"c", "d", "e"}; !slices.Equal(got, want) {
				t.Errorf("resumed owners = %v, want %v", got, want)
			}
		})
	}

	// Mismatched query fails with exit code 1 and does not leak raw token.
	rMismatch := sqlCLI(t, s, "", "--page-size", "2", "--page-token", tok, "-c", "SELECT id, owner FROM accounts ORDER BY id DESC")
	rMismatch.wantExit(t, 1)
	if strings.Contains(rMismatch.stderr, tok) {
		t.Errorf("raw page_token leaked in stderr on query mismatch: %q", rMismatch.stderr)
	}

	// Tenant-scoped token resume succeeds for matching tenant and fails for another tenant.
	invSQL := "SELECT id, amount FROM invoices ORDER BY id"
	outInv, p1Inv := queryPage(t, cl, &osmiav1.QueryRequest{Sql: invSQL, Tenant: tenantKey("t1"), PageSize: 1})
	if outInv.code != 0 || p1Inv.GetNextPageToken() == "" {
		t.Fatalf("initial tenant QueryPage failed: out=%+v", outInv)
	}
	rTenOK := sqlCLI(t, s, "", "--tenant", "tk_string:t1", "--page-size", "1", "--page-token", p1Inv.GetNextPageToken(), "-c", invSQL)
	rTenOK.wantExit(t, 0)
	var amounts []any
	for _, rec := range rTenOK.jsonRecords(t) {
		amounts = append(amounts, rec["amount"])
	}
	if want := []any{20.0, 30.0}; !slices.Equal(amounts, want) {
		t.Errorf("tenant resume amounts = %v, want %v", amounts, want)
	}
	rTenBad := sqlCLI(t, s, "", "--tenant", "tk_string:t2", "--page-size", "1", "--page-token", p1Inv.GetNextPageToken(), "-c", invSQL)
	rTenBad.wantExit(t, 1)
	if strings.Contains(rTenBad.stderr, p1Inv.GetNextPageToken()) {
		t.Errorf("raw page_token leaked in stderr on tenant mismatch: %q", rTenBad.stderr)
	}
}

// Non-interactive continuous multi-page extraction closes each Query stream
// and releases its snapshot before starting the next page, so advancing the
// controlled server clock past the 5-minute SNAPSHOT_EXPIRED limit between
// pages completes with exit code 0 and all rows.
func TestSQLPaginationContinuousExtractionPastSnapshotHoldLimit(t *testing.T) {
	parallel(t)
	s, control := startControlledIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep(createAccounts))
	var vals []string
	for i := 1; i <= 6; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 'row_%d')", i, i))
	}
	cl.batch(t, sqlStep("INSERT INTO accounts (id, owner) VALUES "+strings.Join(vals, ", ")))

	advance := stopClock(t, configInMemory, cl, control)

	// Unencrypted HTTP/2 reverse proxy that intercepts each Query RPC boundary,
	// confirms the previous page released its snapshot, and advances the server
	// clock past the 5-minute snapshot hold limit before forwarding the next page.
	target, err := url.Parse("http://" + s.addr)
	if err != nil {
		t.Fatal(err)
	}
	var transportProtocols http.Protocols
	transportProtocols.SetUnencryptedHTTP2(true)
	proxyTransport := &http.Transport{Protocols: &transportProtocols}
	t.Cleanup(proxyTransport.CloseIdleConnections)
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
		},
		Transport:     proxyTransport,
		FlushInterval: -1,
	}

	var queryRPCs atomic.Int32
	var clockAdvances atomic.Int32
	proxySrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/Query") {
			n := queryRPCs.Add(1)
			if n > 1 {
				if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
					t.Errorf("before Query page %d, osmia_snapshot_oldest_age_seconds = %v, want 0 (previous page snapshot not released)", n, age)
				}
				advance(snapshotHoldMax + time.Minute)
				clockAdvances.Add(1)
			}
		}
		rp.ServeHTTP(w, r)
	}))
	var serverProtocols http.Protocols
	serverProtocols.SetUnencryptedHTTP2(true)
	proxySrv.Config.Protocols = &serverProtocols
	proxySrv.Start()
	t.Cleanup(proxySrv.Close)

	r := runCLI(t, []string{
		"sql",
		"--addr", proxySrv.Listener.Addr().String(),
		"--page-size", "2",
		"--format", "json",
		"-c", "SELECT id, owner FROM accounts ORDER BY id",
	}, nil, "")
	r.wantExit(t, 0)

	want := []any{"row_1", "row_2", "row_3", "row_4", "row_5", "row_6"}
	if got := ownerRecords(t, r); !slices.Equal(got, want) {
		t.Errorf("extracted owners = %v, want %v", got, want)
	}
	if got := queryRPCs.Load(); got < 3 {
		t.Errorf("Query RPC count = %d, want >= 3", got)
	}
	if got := clockAdvances.Load(); got < 2 {
		t.Errorf("clock advances past 5m limit = %d, want >= 2", got)
	}
	if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
		t.Errorf("after extraction, osmia_snapshot_oldest_age_seconds = %v, want 0", age)
	}
}

// Without --page-token, --page-size runs a SELECT whose shape takes no
// pagination with any ORDER BY without pagination, outside and inside
// BEGIN, instead of failing. A query of a system view runs outside BEGIN
// alone, as a transaction cannot read a view.
func TestSQLPageSizeRunsAnUnpageableShapeWithoutPagination(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts+"; INSERT INTO accounts (id, owner) VALUES (1, 'a'), (2, 'b'), (3, 'c');").wantExit(t, 0)
	for name, sql := range map[string]string{
		"aggregate":   "SELECT count(*) AS n FROM accounts",
		"GROUP BY":    "SELECT owner AS n FROM accounts GROUP BY owner ORDER BY owner",
		"LIMIT":       "SELECT id AS n FROM accounts ORDER BY id LIMIT 3",
		"DISTINCT":    "SELECT DISTINCT owner AS n FROM accounts ORDER BY n",
		"UNION":       "SELECT id AS n FROM accounts UNION ALL SELECT id FROM accounts ORDER BY n",
		"no FROM":     "SELECT 1 AS n",
		"system view": "SELECT table_name AS n FROM system.tables ORDER BY n",
	} {
		scripts := []string{sql, "BEGIN; " + sql + "; COMMIT"}
		if name == "system view" {
			scripts = scripts[:1]
		}
		for _, script := range scripts {
			t.Run(name+"/"+script, func(t *testing.T) {
				r := sqlCLI(t, s, "", "--page-size", "1", "--format", "json", "-c", script)
				r.wantExit(t, 0)
				n := 0
				for _, rec := range r.jsonRecords(t) {
					if _, ok := rec["n"]; ok {
						n++
					}
				}
				if n == 0 {
					t.Errorf("no row of the query was written\nstdout:\n%s", r.stdout)
				}
			})
		}
	}
}
