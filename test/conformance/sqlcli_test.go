package conformance

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// cliRun is the result of one run of a command of the CLI.
type cliRun struct {
	code   int
	stdout string
	stderr string
}

// runCLI runs the osmia binary with args, in a new working directory, with
// only the environment variables in env, and with stdin as its standard
// input. It waits for the process to exit.
func runCLI(t *testing.T, args, env []string, stdin string) cliRun {
	t.Helper()
	return runCLIIn(t, t.TempDir(), args, env, stdin)
}

// runCLIIn is runCLI in the working directory dir.
func runCLIIn(t *testing.T, dir string, args, env []string, stdin string) cliRun {
	t.Helper()
	cmd := exec.Command(osmiaPath(t), args...)
	cmd.Dir = dir
	cmd.Env = append([]string{}, env...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Fatalf("run osmia %q: %v", args, err)
		}
		code = exit.ExitCode()
	}
	return cliRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

// sqlCLI runs osmia sql against the server s with args after --addr.
func sqlCLI(t *testing.T, s *osmiaServer, stdin string, args ...string) cliRun {
	t.Helper()
	return runCLI(t, append([]string{"sql", "--addr", s.addr}, args...), nil, stdin)
}

// wantExit fails the test unless the run exited with code.
func (r cliRun) wantExit(t *testing.T, code int) {
	t.Helper()
	if r.code != code {
		t.Fatalf("osmia exited with %d, want %d\nstdout:\n%s\nstderr:\n%s", r.code, code, r.stdout, r.stderr)
	}
}

// jsonRecords reads the standard output of a run as JSON Lines. It fails the
// test when a line is not a JSON object.
func (r cliRun) jsonRecords(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(r.stdout) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("a line of the standard output is not a JSON object: %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// ownerRecords returns the records of the JSON Lines that have the member
// "owner", with its values in order.
func ownerRecords(t *testing.T, r cliRun) []any {
	t.Helper()
	var owners []any
	for _, rec := range r.jsonRecords(t) {
		if o, ok := rec["owner"]; ok {
			owners = append(owners, o)
		}
	}
	return owners
}

// closedAddress is an address on which no server listens: the port 1 of the
// loopback address, which a test machine does not open.
const closedAddress = "127.0.0.1:1"

// The SQL of the tests of osmia sql.
const (
	cliSetUp      = createAccounts + "; INSERT INTO accounts (id, owner, active) VALUES (1, 'a;b', TRUE), (2, 'c', NULL);"
	cliSelectRows = "SELECT id, owner FROM accounts ORDER BY id;"
)

// osmia sql runs the statements of -c, of -f, and of the standard input in
// order, and writes the rows in JSON Lines when the standard output is not a
// terminal.
func TestSQLRunsTheStatementsOfEachSource(t *testing.T) {
	parallel(t)
	script := cliSetUp + "\n" + cliSelectRows
	sources := map[string]func(t *testing.T, s *osmiaServer) cliRun{
		"-c": func(t *testing.T, s *osmiaServer) cliRun { return sqlCLI(t, s, "", "-c", script) },
		"-f": func(t *testing.T, s *osmiaServer) cliRun {
			path := filepath.Join(t.TempDir(), "script.sql")
			if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
				t.Fatal(err)
			}
			return sqlCLI(t, s, "", "-f", path)
		},
		"stdin": func(t *testing.T, s *osmiaServer) cliRun { return sqlCLI(t, s, script) },
	}
	for name, run := range sources {
		t.Run(name, func(t *testing.T) {
			s := startServer(t)
			r := run(t, s)
			r.wantExit(t, 0)
			if got, want := ownerRecords(t, r), []any{"a;b", "c"}; !slices.Equal(got, want) {
				t.Errorf("the owners of the rows are %v, want %v\nstdout:\n%s", got, want, r.stdout)
			}
			for _, rec := range r.jsonRecords(t) {
				if id, ok := rec["id"]; ok && id != 1.0 && id != 2.0 {
					t.Errorf("the record %v has the id %v, want a JSON number", rec, id)
				}
			}
		})
	}
}

// A JSON Lines record has a member for each column, also when the value is
// NULL.
func TestSQLWritesNullAsJSONNull(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", cliSetUp).wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "SELECT active FROM accounts ORDER BY id", "--format", "json")
	r.wantExit(t, 0)
	var actives []any
	for _, rec := range r.jsonRecords(t) {
		if v, ok := rec["active"]; ok {
			actives = append(actives, v)
		}
	}
	if want := []any{true, nil}; !slices.Equal(actives, want) {
		t.Errorf("the values of active are %v, want %v\nstdout:\n%s", actives, want, r.stdout)
	}
}

// osmia sql stops at the first statement that fails, exits with 1, and
// writes the error to the standard error. The statements after it do not
// run.
func TestSQLStopsAtTheFirstFailure(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	r := sqlCLI(t, s, "", "-c", "INSERT INTO accounts (id, owner) VALUES (1, 'x'); SELECT nope FROM accounts; INSERT INTO accounts (id, owner) VALUES (2, 'y')")
	r.wantExit(t, 1)
	if r.stderr == "" {
		t.Error("osmia sql wrote no error to the standard error")
	}
	r.jsonRecords(t)
	after := sqlCLI(t, s, "", "-c", cliSelectRows)
	after.wantExit(t, 0)
	if got, want := ownerRecords(t, after), []any{"x"}; !slices.Equal(got, want) {
		t.Errorf("after the failure, the owners are %v, want %v", got, want)
	}
}

// --format table writes a table for a person, which is not JSON Lines.
func TestSQLFormatTable(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", cliSetUp).wantExit(t, 0)
	for _, args := range [][]string{{"--format", "table"}, {"--format=table"}} {
		r := sqlCLI(t, s, "", append([]string{"-c", cliSelectRows}, args...)...)
		r.wantExit(t, 0)
		first, _, _ := strings.Cut(r.stdout, "\n")
		if !strings.Contains(first, "id") || !strings.Contains(first, "owner") || json.Valid([]byte(first)) {
			t.Errorf("with %q, the first line is %q, want the names of the columns", args, first)
		}
		if !strings.Contains(r.stdout, "a;b") {
			t.Errorf("with %q, the table has no value a;b:\n%s", args, r.stdout)
		}
	}
}

// A flag sets a common option before its environment variable does.
func TestSQLTakesTheCommonOptionsFromTheEnvironment(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", cliSetUp).wantExit(t, 0)

	r := runCLI(t, []string{"sql", "-c", cliSelectRows}, []string{"OSMIA_ADDR=" + s.addr, "OSMIA_FORMAT=json"}, "")
	r.wantExit(t, 0)
	if got := ownerRecords(t, r); len(got) != 2 {
		t.Errorf("with OSMIA_ADDR, the owners are %v, want 2 of them", got)
	}
	r = runCLI(t, []string{"sql", "--addr", s.addr, "-c", cliSelectRows}, []string{"OSMIA_ADDR=" + closedAddress}, "")
	r.wantExit(t, 0)
	r = runCLI(t, []string{"sql", "--format", "json", "-c", cliSelectRows}, []string{"OSMIA_ADDR=" + s.addr, "OSMIA_FORMAT=table"}, "")
	r.wantExit(t, 0)
	r.jsonRecords(t)
}

// osmia sql exits with 1 when it cannot reach the server.
func TestSQLFailsWithoutAServer(t *testing.T) {
	parallel(t)
	r := runCLI(t, []string{"sql", "--addr", closedAddress, "-c", "SELECT 1"}, nil, "")
	r.wantExit(t, 1)
	if r.stderr == "" {
		t.Error("osmia sql wrote no error to the standard error")
	}
}

// An error in the command line or in the settings ends osmia sql with 3,
// before it sends any statement. A common option that is not implemented is
// refused when a flag or its environment variable gives it, also with its
// default value.
func TestSQLRefusesAnErrorInTheArguments(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	insert := "INSERT INTO accounts (id, owner) VALUES (9, 'refused')"
	tests := map[string]struct {
		args []string
		env  []string
	}{
		"--tls-ca missing":              {args: []string{"--tls-ca", filepath.Join(t.TempDir(), "missing.pem")}},
		"OSMIA_TLS_CA missing":          {env: []string{"OSMIA_TLS_CA=" + filepath.Join(t.TempDir(), "missing.pem")}},
		"--tls-ca and --insecure":       {args: []string{"--tls-ca", "ca.pem", "--insecure"}},
		"OSMIA_TLS_CA and --insecure":   {args: []string{"--insecure"}, env: []string{"OSMIA_TLS_CA=ca.pem"}},
		"--tls-ca and OSMIA_INSECURE":   {args: []string{"--tls-ca", "ca.pem"}, env: []string{"OSMIA_INSECURE=true"}},
		"--insecure invalid":            {args: []string{"--insecure=maybe"}},
		"OSMIA_INSECURE invalid":        {env: []string{"OSMIA_INSECURE=maybe"}},
		"invalid --tag":                 {args: []string{"--tag", "Bad"}},
		"invalid OSMIA_TAG":             {env: []string{"OSMIA_TAG=a..b"}},
		"an unknown flag":               {args: []string{"--verbose"}},
		"an argument":                   {args: []string{"extra"}},
		"a format":                      {args: []string{"--format", "csv"}},
		"OSMIA_FORMAT":                  {env: []string{"OSMIA_FORMAT=csv"}},
		"a flag twice":                  {args: []string{"--tenant", "a", "--tenant", "b"}},
		"a tenant with no ID":           {args: []string{"--tenant", "tk_string:"}},
		"a tenant with an empty type":   {args: []string{"--tenant", ":acme"}},
		"a tenant type of three parts":  {args: []string{"--tenant", "a.b.c:acme"}},
		"a tenant type that is no name": {args: []string{"--tenant", "tk string:acme"}},
		"OSMIA_TENANT with no ID":       {env: []string{"OSMIA_TENANT=tk_string:"}},
		"an empty tenant":               {args: []string{"--tenant", ""}},
		"an empty OSMIA_TENANT":         {env: []string{"OSMIA_TENANT="}},
		"an address with no host":       {args: []string{"--addr", ":7600"}},
		"an address":                    {args: []string{"--addr", "nowhere"}},
		"-c with no value":              {args: []string{"-c"}},
		"-p without =":                  {args: []string{"-p", "a"}},
		"-p with $":                     {args: []string{"-p", "$a=1"}},
		"-p with a name twice":          {args: []string{"-p", "a=1", "--param", "a=2"}},
		"-p with a function":            {args: []string{"-p", "a=now()"}},
		"-p with a column":              {args: []string{"-p", "a=id"}},
		"-p that no statement names":    {args: []string{"-p", "a=1"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"sql", "--addr", s.addr, "-c", insert}, tt.args...)
			r := runCLI(t, args, tt.env, "")
			r.wantExit(t, 3)
			if r.stderr == "" || r.stdout != "" {
				t.Errorf("osmia sql wrote %q to the standard output and %q to the standard error, want only an error", r.stdout, r.stderr)
			}
		})
	}
	t.Run("-c and -f", func(t *testing.T) {
		r := sqlCLI(t, s, "", "-c", insert, "-f", "script.sql")
		r.wantExit(t, 3)
	})
	after := sqlCLI(t, s, "", "-c", "SELECT id, owner FROM accounts")
	after.wantExit(t, 0)
	if got := ownerRecords(t, after); len(got) != 0 {
		t.Errorf("a refused run inserted rows: %v", got)
	}
}

// A command of the list that is not implemented, and a word that is not a
// command, end with 3.
func TestCLIRefusesACommandThatIsNotImplemented(t *testing.T) {
	parallel(t)
	for _, args := range [][]string{{"migrate", "up"}, {"jobs", "wait", "1"}, {"nosuchcommand"}} {
		r := runCLI(t, args, nil, "")
		r.wantExit(t, 3)
		if r.stderr == "" {
			t.Errorf("osmia %q wrote no error to the standard error", args)
		}
	}
}

// A statement of the CLI that is not valid, or that does not fit the state
// of the transaction, fails as a statement: osmia sql exits with 1.
func TestSQLRefusesATransactionStatementThatDoesNotFit(t *testing.T) {
	parallel(t)
	s := startServer(t)
	for name, args := range map[string][]string{
		"COMMIT with no transaction":                       {"-c", "COMMIT"},
		"ROLLBACK with no transaction":                     {"-c", "ROLLBACK"},
		"BEGIN FOR with no tenant":                         {"-c", "BEGIN FOR"},
		"BEGIN with another word":                          {"-c", "BEGIN TRANSACTION"},
		"BEGIN FOR TENANT with no type and no tenant type": {"-c", "BEGIN FOR TENANT 'tenant_1'"},
		"a tenant ID alone and a type":                     {"--tenant", "tenant_1", "-c", "BEGIN FOR TENANT tk_string 'tenant_1'"},
		"two tenant IDs":                                   {"--tenant", "tk_string:tenant_1", "-c", "BEGIN FOR TENANT tk_string 'tenant_2'"},
		"two tenant types":                                 {"--tenant", "tk_string:tenant_1", "-c", "BEGIN FOR TENANT tk_int64 'tenant_1'"},
		"a file that does not exist":                       {"-f", "missing.sql"},
		"BEGIN FOR TENANT with an empty ID":                {"-c", "BEGIN FOR TENANT ''; SELECT 1; COMMIT"},
		"BEGIN READ ONLY FOR TENANT with an empty ID":      {"-c", "BEGIN READ ONLY FOR TENANT ''; SELECT 1; COMMIT"},
		"BEGIN FOR TENANT with a type and an empty ID":     {"-c", "BEGIN FOR TENANT tk_string ''; SELECT 1; COMMIT"},
	} {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, "", args...)
			r.wantExit(t, 1)
			if r.stderr == "" {
				t.Error("osmia sql wrote no error to the standard error")
			}
		})
	}
}

// --format json gives a column without a name, and a column with the name of
// a column before it, a key that no other column of the row has.
func TestSQLGivesEachJSONColumnItsOwnKey(t *testing.T) {
	parallel(t)
	s := startServer(t)
	r := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT 1 AS id, 2 AS id, 3 + 0")
	r.wantExit(t, 0)
	if got, want := strings.TrimSpace(r.stdout), `{"id":1,"id_2":2,"_3":3}`; got != want {
		t.Errorf("the record is %s, want %s", got, want)
	}
}

// osmia sql sends EXTEND ON outside a transaction with Extend: DELIVERY
// extends a delivery of a Consumer, and SCHEDULED a scheduled event of a
// Stream, which then becomes visible later. --tenant gives the request its
// tenant. In BEGIN and in BEGIN CATALOG, EXTEND ON fails with
// INVALID_REQUEST, and osmia sql exits with 1. An EXTEND ON that does not
// parse fails with SQL_SYNTAX.
func TestSQLCLISendsExtendOnWithExtend(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString+"; CREATE STREAM ev "+globalEvents+"; CREATE CONSUMER w ON ev; CREATE STREAM tev "+tenantEvents).wantExit(t, 0)
	receiptOf := func(tenant, sql string) string {
		t.Helper()
		args := []string{"-c", sql}
		if tenant != "" {
			args = append([]string{"--tenant", "tk_string:" + tenant}, args...)
		}
		r := sqlCLI(t, s, "", args...)
		r.wantExit(t, 0)
		recs := r.jsonRecords(t)
		if len(recs) != 1 {
			t.Fatalf("%s gave %d records, want 1", sql, len(recs))
		}
		v, _ := recs[0]["receipt"].(string)
		return v
	}
	visibleAt := func(tenant string) string {
		t.Helper()
		stream := "ev"
		if tenant != "" {
			stream = "tev"
		}
		return receiptOf(tenant, "SELECT CAST(_visible_at AS STRING) AS receipt FROM scheduled_events("+stream+")")
	}
	scheduled := receiptOf("", "EMIT INTO ev (type, payload) VALUES ('s', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt AS receipt")
	ofAcme := receiptOf("acme", "EMIT INTO tev (type, payload) VALUES ('s', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt AS receipt")
	before, beforeAcme := visibleAt(""), visibleAt("acme")
	// EXTEND ON SCHEDULED counts from the clock of the server, which moves
	// with real time.
	procrunner.WaitWallClockAdvance(t, 10*time.Millisecond)
	sqlCLI(t, s, "", "-c", "EXTEND ON ev SCHEDULED '"+scheduled+"'").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:acme", "-c", "EXTEND ON public.tev SCHEDULED '"+ofAcme+"'").wantExit(t, 0)
	if after := visibleAt(""); after <= before {
		t.Errorf("after EXTEND ON SCHEDULED, visible_at is %s, want after %s", after, before)
	}
	if after := visibleAt("acme"); after <= beforeAcme {
		t.Errorf("after EXTEND ON SCHEDULED with --tenant, visible_at is %s, want after %s", after, beforeAcme)
	}
	mismatch := sqlCLI(t, s, "", "-c", "EXTEND ON ev SCHEDULED '"+ofAcme+"'")
	mismatch.wantExit(t, 1)
	if !strings.Contains(mismatch.stderr, "TENANT_MISMATCH") {
		t.Errorf("EXTEND ON of a receipt of a tenant without --tenant wrote %q, want TENANT_MISMATCH", mismatch.stderr)
	}

	cl := newClient(t, s, entryGRPC)
	cl.batch(t, sqlStep("EMIT INTO ev (type, payload) VALUES ('d', X'')"))
	cs := cl.consume(t, "w")
	cs.credit(t, 1)
	delivery := cs.next(t).GetReceipt()
	sqlCLI(t, s, "", "-c", "EXTEND ON w DELIVERY '"+delivery+"'").wantExit(t, 0)

	for name, script := range map[string]string{
		"BEGIN":          "BEGIN; EXTEND ON w DELIVERY '" + delivery + "'; COMMIT",
		"BEGIN CATALOG":  "BEGIN CATALOG; EXTEND ON w DELIVERY '" + delivery + "'; COMMIT",
		"a syntax error": "EXTEND ON w DELIVERY $p1",
	} {
		r := sqlCLI(t, s, "", "-c", script)
		r.wantExit(t, 1)
		want := "INVALID_REQUEST"
		if name == "a syntax error" {
			want = "SQL_SYNTAX"
		}
		if !strings.Contains(r.stderr, want) {
			t.Errorf("EXTEND ON in %s wrote %q, want %s", name, r.stderr, want)
		}
	}
	if r := cl.settleReasons(t, ackAction(delivery)); r[0] != "" {
		t.Errorf("the ACK of the delivery after the refused EXTEND ON = %s, want the delivery in progress", r[0])
	}
}

// The error of a statement that the server fails shows the place that the
// sqlOffset of the error gives in the statement, as a line and a column
// that count bytes from 1, for each RPC that takes the statement. It does
// not show the literals of the statement.
func TestSQLShowsThePlaceOfAnError(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts).wantExit(t, 0)
	for name, tc := range map[string]struct {
		script string
		column int
	}{
		"Query":            {"SELECT id FROM accounts\n  WHERE id = 'secret-literal'", 12},
		"ExecuteTx":        {"UPDATE accounts SET owner = 'x'\n  WHERE id = 'secret-literal'", 12},
		"a syntax error":   {"SELECT 'secret-literal'\n  FROM FROM", 8},
		"ExecuteCatalogTx": {"CREATE TABLE place_t (id INT64,\n  v INT64 DEFAULT 'secret-literal', PRIMARY KEY (id))", 19},
		"StartJob":         {"START JOB DELETE FROM accounts\n  WHERE id = 'secret-literal'", 12},
		"Transaction":      {"BEGIN; SELECT id FROM accounts\n  WHERE id = 'secret-literal'", 12},
	} {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, "", "-c", tc.script)
			r.wantExit(t, 1)
			if want := fmt.Sprintf("line 2, column %d", tc.column); !strings.Contains(r.stderr, want) {
				t.Errorf("the error does not show %q:\n%s", want, r.stderr)
			}
			if strings.Contains(r.stderr, "secret-literal") {
				t.Errorf("the error shows a literal of the statement:\n%s", r.stderr)
			}
		})
	}
}

// --format json gives a column the name in quotes after AS as its key, with
// its uppercase letters.
func TestSQLWritesTheCaseOfAnOutputNameInQuotes(t *testing.T) {
	parallel(t)
	s := startServer(t)
	r := sqlCLI(t, s, "", "--format", "json", "-c", `SELECT 1 AS "userId", 2 AS user_id`)
	r.wantExit(t, 0)
	if got, want := strings.TrimSpace(r.stdout), `{"userId":1,"user_id":2}`; got != want {
		t.Errorf("the record is %s, want %s", got, want)
	}
}

// --tenant <id> without a type, and BEGIN [READ ONLY] FOR TENANT '<id>',
// name the only tenant type of the instance. --tenant <type>:<id> names the
// type before the first ':'. With two tenant types, a tenant ID alone fails,
// and osmia sql exits with 1.
func TestSQLNamesATenantByItsIDAlone(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", "CREATE TENANT TYPE org AS INT64; CREATE TABLE members (org org, id INT64, PRIMARY KEY (id)) TENANT KEY (org)").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "123", "-c", "INSERT INTO members (id) VALUES (1)").wantExit(t, 0)
	sqlCLI(t, s, "", "-c", "BEGIN FOR TENANT '123'; INSERT INTO members (id) VALUES (2); COMMIT").wantExit(t, 0)
	for name, args := range map[string][]string{
		"--tenant org:123":                 {"--tenant", "org:123", "-c", "SELECT org, id FROM members ORDER BY id"},
		"--tenant public.org:123":          {"--tenant", "public.org:123", "-c", "SELECT org, id FROM members ORDER BY id"},
		"--tenant 123":                     {"--tenant", "123", "-c", "SELECT org, id FROM members ORDER BY id"},
		"BEGIN READ ONLY":                  {"--tenant", "123", "-c", "BEGIN READ ONLY; SELECT org, id FROM members ORDER BY id; COMMIT"},
		"BEGIN READ ONLY FOR TENANT '123'": {"-c", "BEGIN READ ONLY FOR TENANT '123'; SELECT org, id FROM members ORDER BY id; COMMIT"},
	} {
		t.Run(name, func(t *testing.T) {
			r := sqlCLI(t, s, "", append([]string{"--format", "json"}, args...)...)
			r.wantExit(t, 0)
			var rows []string
			for _, rec := range r.jsonRecords(t) {
				if _, ok := rec["id"]; ok {
					rows = append(rows, fmt.Sprint(rec["org"], "/", rec["id"]))
				}
			}
			if want := []string{"123/1", "123/2"}; !slices.Equal(rows, want) {
				t.Errorf("the rows are %v, want %v\nstdout:\n%s", rows, want, r.stdout)
			}
		})
	}
	sqlCLI(t, s, "", "-c", "CREATE TENANT TYPE team AS STRING").wantExit(t, 0)
	for _, args := range [][]string{
		{"--tenant", "123", "-c", "SELECT id FROM members"},
		{"-c", "BEGIN FOR TENANT '123'"},
	} {
		r := sqlCLI(t, s, "", args...)
		r.wantExit(t, 1)
		if !strings.Contains(r.stderr, "INVALID_REQUEST") {
			t.Errorf("osmia sql %q wrote %q to the standard error, want INVALID_REQUEST", args, r.stderr)
		}
	}
	sqlCLI(t, s, "", "--tenant", "org:123", "-c", "SELECT id FROM members").wantExit(t, 0)
}

// The values of -p and --param for each type of a column, and NULL.
var cliParams = []struct{ column, typ, value string }{
	{"b", "BOOL", "TRUE"},
	{"i", "INT64", "-9223372036854775808"},
	{"u", "UINT64", "CAST(42 AS UINT64)"},
	{"f", "FLOAT64", "1.5e0"},
	{"d", "DECIMAL(10, 2)", "12.50"},
	{"s", "STRING", "'a;b'"},
	{"bs", "BYTES", "X'00ff'"},
	{"uid", "UUID", "UUID '0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b'"},
	{"ts", "TIMESTAMP", "TIMESTAMP '2026-01-15T00:00:01.5Z'"},
	{"dt", "DATE", "DATE '2026-01-15'"},
	{"iv", "INTERVAL", "INTERVAL '90 minutes'"},
	{"j", "JSON", `JSON '{"a": [1, null]}'`},
	{"a", "Array(INT64)", "ARRAY[1, 2]"},
	{"st", "Struct(x INT64, y STRING)", "STRUCT(1 AS x, 'y' AS y)"},
	{"m", "Map(STRING, INT64)", "MAP['k' => 1]"},
	{"n", "Nullable(STRING)", "NULL"},
}

// -p and --param give each statement the value of a constant, as the
// literal gives it to the statement. A parameter that no -p gives is
// omitted. The value has the type of its form and not of the column, so 42
// for a UINT64 column fails with TYPE_MISMATCH, and CAST(42 AS UINT64) does
// not.
func TestSQLTakesNamedParameters(t *testing.T) {
	parallel(t)
	s := startServer(t)
	var cols, names, literals, params []string
	var args []string
	for _, p := range cliParams {
		cols = append(cols, p.column+" "+p.typ)
		names = append(names, p.column)
		literals = append(literals, p.value)
		params = append(params, "$"+p.column)
		args = append(args, "-p", p.column+"="+p.value)
	}
	sqlCLI(t, s, "", "-c", "CREATE TABLE pv (k INT64, "+strings.Join(cols, ", ")+", PRIMARY KEY (k))").wantExit(t, 0)
	insert := "INSERT INTO pv (k, " + strings.Join(names, ", ") + ") VALUES "
	sqlCLI(t, s, "", "-c", insert+"(1, "+strings.Join(literals, ", ")+")").wantExit(t, 0)
	sqlCLI(t, s, "", append(args, "-c", insert+"(2, "+strings.Join(params, ", ")+")")...).wantExit(t, 0)
	r := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT "+strings.Join(names, ", ")+" FROM pv ORDER BY k")
	r.wantExit(t, 0)
	rows := slices.Collect(strings.Lines(r.stdout))
	if len(rows) != 2 || rows[0] != rows[1] {
		t.Fatalf("the row of the parameters is not the row of the literals:\n%s", r.stdout)
	}

	keys := func(args ...string) []any {
		t.Helper()
		r := sqlCLI(t, s, "", append([]string{"--format", "json"}, args...)...)
		r.wantExit(t, 0)
		var ks []any
		for _, rec := range r.jsonRecords(t) {
			ks = append(ks, rec["k"])
		}
		return ks
	}
	optional := "SELECT k FROM pv WHERE OPTIONAL (k = $k) ORDER BY k"
	if got, want := keys("-c", optional), []any{1.0, 2.0}; !slices.Equal(got, want) {
		t.Errorf("without -p, the rows are %v, want %v", got, want)
	}
	if got, want := keys("-p", "k=2", "-c", optional), []any{2.0}; !slices.Equal(got, want) {
		t.Errorf("with -p k=2, the rows are %v, want %v", got, want)
	}
	if got, want := keys("-p", "u=CAST(42 AS UINT64)", "-c", "SELECT k FROM pv WHERE u = $u ORDER BY k"), []any{1.0, 2.0}; !slices.Equal(got, want) {
		t.Errorf("with -p u=CAST(42 AS UINT64), the rows are %v, want %v", got, want)
	}
	for _, sql := range []string{"SELECT k FROM pv WHERE u = $u", "UPDATE pv SET u = $u WHERE k = 1"} {
		r := sqlCLI(t, s, "", "-p", "u=42", "-c", sql)
		r.wantExit(t, 1)
		if !strings.Contains(r.stderr, "TYPE_MISMATCH") {
			t.Errorf("%s with -p u=42 wrote %q, want TYPE_MISMATCH", sql, r.stderr)
		}
	}
}

// Each statement gets only the parameters that it names, in each RPC that
// sends it, so that the server does not refuse a parameter that the
// statement does not name. A statement that does not parse reaches the
// server, which fails it with SQL_SYNTAX, also when a parameter of -p is
// named by no statement.
func TestSQLSendsEachStatementItsParameters(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", cliSetUp).wantExit(t, 0)
	r := sqlCLI(t, s, "", "-p", "a=1", "--param", "b='z'", "--format", "json", "-c",
		"SELECT owner FROM accounts WHERE id = $a; UPDATE accounts SET owner = $b WHERE id = 2; "+
			"BEGIN; SELECT owner FROM accounts WHERE owner = $b; DELETE FROM accounts WHERE id = $a; COMMIT")
	r.wantExit(t, 0)
	if got, want := ownerRecords(t, r), []any{"a;b", "z"}; !slices.Equal(got, want) {
		t.Errorf("the owners are %v, want %v\nstdout:\n%s", got, want, r.stdout)
	}
	syntaxError := sqlCLI(t, s, "", "-p", "a=1", "-p", "unused=2", "-c", "SELEC $a")
	syntaxError.wantExit(t, 1)
	if !strings.Contains(syntaxError.stderr, "SQL_SYNTAX") {
		t.Errorf("a statement that does not parse wrote %q, want SQL_SYNTAX", syntaxError.stderr)
	}
}
