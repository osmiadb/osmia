//go:build linux

package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// On a terminal, osmia sql writes the RowErrors of a statement with ON ROW
// ERROR SKIP in a transaction to the standard error, and the transaction
// stays open: the statements after it run in it, and COMMIT commits them,
// or ROLLBACK discards them. A statement with ON ROW ERROR SKIP that fails
// as a whole aborts the transaction, which then commits nothing. The run
// exits with 0.
func TestSQLInteractiveKeepsTheTransactionAfterRowErrors(t *testing.T) {
	parallel(t)
	const (
		skip  = "BEGIN;\nINSERT INTO items (id, n) VALUES (1, 1), (2, -2), (3, 1 / 0) ON ROW ERROR SKIP;\nEMIT INTO ev (k) VALUES (-1), (1) ON ROW ERROR SKIP;\nINSERT INTO items (id, n) VALUES (4, 4);\n"
		whole = "INSERT INTO items (id, n) VALUES (5, 'x') ON ROW ERROR SKIP;\n"
	)
	skipped := []string{"1 CHECK_VIOLATION", "2 DIVISION_BY_ZERO", "0 CHECK_VIOLATION"}
	for name, x := range map[string]struct {
		input     string
		rowErrors []string
		ids       []string
	}{
		"COMMIT":                 {skip + "COMMIT;\n", skipped, []string{`{"id":1}`, `{"id":4}`}},
		"ROLLBACK":               {skip + "ROLLBACK;\n", skipped, nil},
		"an error of the whole":  {skip + whole + "COMMIT;\n", skipped, nil},
		"the end of the input":   {skip, skipped, nil},
		"no RowError and COMMIT": {"BEGIN;\nINSERT INTO items (id, n) VALUES (1, 1) ON ROW ERROR SKIP;\nCOMMIT;\n", nil, []string{`{"id":1}`}},
	} {
		t.Run(name, func(t *testing.T) {
			s := startServer(t)
			sqlCLI(t, s, "", "-c", rowErrorObjects).wantExit(t, 0)
			r := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--format", "json"}, x.input+endOfInput, false)
			r.wantExit(t, 0)
			if got := rowErrorLines(t, r.stderr); !slices.Equal(got, x.rowErrors) {
				t.Errorf("the standard error has the RowErrors %q, want %q\nstderr:\n%s", got, x.rowErrors, r.stderr)
			}
			if strings.Contains(r.stdout, "row_index") {
				t.Errorf("the standard output has a RowError:\n%s", r.stdout)
			}
			after := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT id FROM items ORDER BY id")
			after.wantExit(t, 0)
			if got := stdoutLines(after); !slices.Equal(got, x.ids) {
				t.Errorf("after the run, the rows are %q, want %q", got, x.ids)
			}
		})
	}
}

// On a terminal with --format table, osmia sql writes the RowErrors to the
// standard error too, and the transaction stays open.
func TestSQLInteractiveWritesRowErrorsInTheFormatTable(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", rowErrorObjects).wantExit(t, 0)
	const script = "BEGIN;\nINSERT INTO items (id, n) VALUES (%d, 1), (%d, %d) ON ROW ERROR SKIP RETURNING id;\nINSERT INTO items (id, n) VALUES (%d, 3);\nCOMMIT;\n" + endOfInput
	clean := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--format", "table"}, fmt.Sprintf(script, 11, 12, 2, 13), false)
	clean.wantExit(t, 0)
	r := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--format", "table"}, fmt.Sprintf(script, 1, 2, -2, 3), false)
	r.wantExit(t, 0)
	if strings.Count(r.stderr, "\n") <= strings.Count(clean.stderr, "\n") {
		t.Errorf("the standard error has no more lines than that of the same statements without a RowError:\n%s\nwithout a RowError:\n%s", r.stderr, clean.stderr)
	}
	if strings.Contains(r.stdout, "CHECK_VIOLATION") {
		t.Errorf("the standard output has a RowError:\n%s", r.stdout)
	}
	after := sqlCLI(t, s, "", "--format", "json", "-c", "SELECT id FROM items ORDER BY id")
	after.wantExit(t, 0)
	if got, want := stdoutLines(after), []string{`{"id":1}`, `{"id":3}`, `{"id":11}`, `{"id":12}`, `{"id":13}`}; !slices.Equal(got, want) {
		t.Errorf("after the run, the rows are %q, want %q", got, want)
	}
}
