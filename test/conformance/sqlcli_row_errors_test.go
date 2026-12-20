package conformance

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The tests in this file check how osmia sql writes the RowErrors of a
// statement with ON ROW ERROR SKIP.

// rowErrorObjects creates the objects of the tests: a table, a Stream with a
// Consumer, and a Queue, each with a CHECK constraint that keeps its column
// not negative.
const rowErrorObjects = "CREATE TABLE items (id INT64, n INT64, CHECK (n >= 0), PRIMARY KEY (id));" +
	"CREATE STREAM ev (k INT64, CHECK (k >= 0));" +
	"CREATE CONSUMER w ON ev;" +
	"CREATE QUEUE q (k INT64, CHECK (k >= 0));"

// rowErrorStatement is a statement of a script of the tests, the records
// that it writes to the standard output in JSON Lines, and the RowErrors
// that it writes to the standard error, each as its position and its
// reason.
type rowErrorStatement struct {
	sql       string
	records   []string
	rowErrors []string
}

// rowErrorScript runs each kind of statement that takes ON ROW ERROR SKIP,
// with RETURNING and without it, outside a transaction and in transactions
// that commit and that roll back. The rows with the ids 1, 4, 5, 10, and 11
// are committed.
var rowErrorScript = []rowErrorStatement{
	{"INSERT INTO items (id, n) VALUES (1, 1), (2, -1), (3, 1 / 0), (4, 4) ON ROW ERROR SKIP", []string{`{"matched_count":0,"changed_count":2}`}, []string{"1 CHECK_VIOLATION", "2 DIVISION_BY_ZERO"}},
	{"INSERT INTO items (id, n) VALUES (5, 5), (6, -6) ON ROW ERROR SKIP RETURNING id", []string{`{"id":5}`}, []string{"1 CHECK_VIOLATION"}},
	{"EMIT INTO ev (k) VALUES (1), (-2) ON ROW ERROR SKIP", []string{`{"matched_count":0,"changed_count":1}`}, []string{"1 CHECK_VIOLATION"}},
	{"EMIT INTO q (k) VALUES (-1), (2) ON ROW ERROR SKIP RETURNING k", []string{`{"k":2}`}, []string{"0 CHECK_VIOLATION"}},
	{"INSERT INTO dead_letters(w) (k, _deliver_count) VALUES (22, 1), (23, 0) ON ROW ERROR SKIP", []string{`{"matched_count":0,"changed_count":1}`}, []string{"1 INVALID_VALUE"}},
	{"INSERT INTO dead_letters(q) (k, _deliver_count) VALUES (24, 0), (25, 1) ON ROW ERROR SKIP RETURNING k", []string{`{"k":25}`}, []string{"0 INVALID_VALUE"}},
	{"INSERT INTO items (id, n) VALUES (7, -7), (8, 1 / 0) ON ROW ERROR SKIP", []string{`{"matched_count":0,"changed_count":0}`}, []string{"0 CHECK_VIOLATION", "1 DIVISION_BY_ZERO"}},
	{"INSERT INTO items (id, n) VALUES (7, -7), (8, -8), (9, -9) ON ROW ERROR SKIP RETURNING id", nil, []string{"0 CHECK_VIOLATION", "1 CHECK_VIOLATION", "2 CHECK_VIOLATION"}},
	{"BEGIN", nil, nil},
	{"INSERT INTO items (id, n) VALUES (10, 10), (12, -12) ON ROW ERROR SKIP", []string{`{"matched_count":0,"changed_count":1}`}, []string{"1 CHECK_VIOLATION"}},
	{"INSERT INTO items (id, n) VALUES (11, 11)", []string{`{"matched_count":0,"changed_count":1}`}, nil},
	{"COMMIT", nil, nil},
	{"BEGIN", nil, nil},
	{"INSERT INTO items (id, n) VALUES (13, -13), (14, 14) ON ROW ERROR SKIP RETURNING id", []string{`{"id":14}`}, []string{"0 CHECK_VIOLATION"}},
	{"ROLLBACK", nil, nil},
	{"SELECT id FROM items ORDER BY id", []string{`{"id":1}`, `{"id":4}`, `{"id":5}`, `{"id":10}`, `{"id":11}`}, nil},
}

// scriptOf returns the SQL of the statements, and the records and the
// RowErrors that they write in order.
func scriptOf(statements []rowErrorStatement) (sql string, records, rowErrors []string) {
	var b strings.Builder
	for _, st := range statements {
		b.WriteString(st.sql + ";\n")
		records = append(records, st.records...)
		rowErrors = append(rowErrors, st.rowErrors...)
	}
	return b.String(), records, rowErrors
}

// rowErrorLines reads text as JSON Lines of RowErrors, each the line from
// its first '{', and returns each as its position and its reason. The other
// lines, such as the prompts of the interactive mode, it skips. It fails
// the test unless each RowError is an object with the members row_index,
// reason, message, and metadata alone, of their types.
func rowErrorLines(t *testing.T, text string) []string {
	t.Helper()
	var out []string
	for line := range strings.Lines(text) {
		i := strings.Index(line, `{"row_index"`)
		if i < 0 {
			continue
		}
		var rec map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line[i:]), &rec); err != nil {
			t.Fatalf("a RowError of the standard error is not a JSON object: %q: %v", line, err)
		}
		var re struct {
			RowIndex uint32            `json:"row_index"`
			Reason   string            `json:"reason"`
			Message  string            `json:"message"`
			Metadata map[string]string `json:"metadata"`
		}
		if err := json.Unmarshal([]byte(line[i:]), &re); err != nil || len(rec) != 4 || re.Metadata == nil || re.Reason == "" {
			t.Fatalf("the RowError %q does not have the members row_index, reason, message, and metadata alone, of their types: %v", line, err)
		}
		if _, ok := rec["message"]; !ok {
			t.Fatalf("the RowError %q has no message", line)
		}
		out = append(out, fmt.Sprintf("%d %s", re.RowIndex, re.Reason))
	}
	return out
}

// stdoutLines returns the lines of the standard output of r, without their
// line breaks.
func stdoutLines(r cliRun) []string {
	var out []string
	for line := range strings.Lines(r.stdout) {
		out = append(out, strings.TrimSuffix(line, "\n"))
	}
	return out
}

// osmia sql with --format json writes the rows of RETURNING, or the count,
// to the standard output, and each RowError of a statement with ON ROW ERROR
// SKIP to the standard error as one JSON object on one line, with RETURNING
// and without it, also when every row fails. The statement succeeds: the
// statements after it run, an open transaction stays open, and the run
// exits with 0. This holds for -c, -f, and the standard input.
func TestSQLWritesRowErrorsToTheStandardError(t *testing.T) {
	parallel(t)
	script, records, rowErrors := scriptOf(rowErrorScript)
	sources := map[string]func(t *testing.T, s *osmiaServer) cliRun{
		"-c": func(t *testing.T, s *osmiaServer) cliRun { return sqlCLI(t, s, "", "--format", "json", "-c", script) },
		"-f": func(t *testing.T, s *osmiaServer) cliRun {
			path := filepath.Join(t.TempDir(), "script.sql")
			if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
				t.Fatal(err)
			}
			return sqlCLI(t, s, "", "--format", "json", "-f", path)
		},
		"stdin": func(t *testing.T, s *osmiaServer) cliRun { return sqlCLI(t, s, script, "--format", "json") },
	}
	for name, run := range sources {
		t.Run(name, func(t *testing.T) {
			s := startServer(t)
			sqlCLI(t, s, "", "-c", rowErrorObjects).wantExit(t, 0)
			r := run(t, s)
			r.wantExit(t, 0)
			if got := stdoutLines(r); !slices.Equal(got, records) {
				t.Errorf("the standard output has the records\n%q\nwant\n%q", got, records)
			}
			if got := rowErrorLines(t, r.stderr); !slices.Equal(got, rowErrors) {
				t.Errorf("the standard error has the RowErrors %q, want %q\nstderr:\n%s", got, rowErrors, r.stderr)
			}
			if n := strings.Count(r.stderr, "\n"); n != len(rowErrors) {
				t.Errorf("the standard error has %d lines for %d RowErrors:\n%s", n, len(rowErrors), r.stderr)
			}
		})
	}
}

// osmia sql with --format table writes the RowErrors to the standard error
// too, and the statement succeeds.
func TestSQLWritesRowErrorsInTheFormatTable(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", rowErrorObjects).wantExit(t, 0)
	script, records, _ := scriptOf(rowErrorScript)
	r := sqlCLI(t, s, "", "--format", "table", "-c", script)
	r.wantExit(t, 0)
	if r.stderr == "" {
		t.Error("the standard error has no RowError")
	}
	for _, reason := range []string{"CHECK_VIOLATION", "DIVISION_BY_ZERO", "INVALID_VALUE"} {
		if strings.Contains(r.stdout, reason) {
			t.Errorf("the standard output has the RowError %s:\n%s", reason, r.stdout)
		}
	}
	after := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT id FROM items ORDER BY id")
	after.wantExit(t, 0)
	if got, want := stdoutLines(after), records[len(records)-5:]; !slices.Equal(got, want) {
		t.Errorf("after the script, the rows are %q, want %q", got, want)
	}
}

// A statement with ON ROW ERROR SKIP that fails as a whole, such as for an
// error of the type of a value, fails the script with 1, and rolls back the
// open transaction.
func TestSQLFailsOnAnErrorOfAStatementWithOnRowErrorSkip(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", rowErrorObjects).wantExit(t, 0)
	r := sqlCLI(t, s, "", "--format", "json", "-c", "BEGIN; INSERT INTO items (id, n) VALUES (1, 1), (2, -2) ON ROW ERROR SKIP; INSERT INTO items (id, n) VALUES (3, 'x') ON ROW ERROR SKIP; COMMIT;")
	r.wantExit(t, 1)
	if got, want := rowErrorLines(t, r.stderr), []string{"1 CHECK_VIOLATION"}; !slices.Equal(got, want) {
		t.Errorf("the standard error has the RowErrors %q, want %q\nstderr:\n%s", got, want, r.stderr)
	}
	after := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT id FROM items")
	after.wantExit(t, 0)
	if after.stdout != "" {
		t.Errorf("the rolled back transaction left the rows\n%s", after.stdout)
	}
}
