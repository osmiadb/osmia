//go:build linux

package conformance

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// --page-token cannot be used in interactive mode (TTY stdin without -c or -f);
// osmia sql exits with 3 before opening any RPC and never prints the raw token.
func TestSQLInteractivePaginationValidationExitCode3(t *testing.T) {
	parallel(t)
	s := startServer(t)
	const secretTok = "INTERACTIVE_SECRET_PAGE_TOKEN_456"
	r := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--page-size", "2", "--page-token", secretTok}, endOfInput, false)
	r.wantExit(t, 3)
	if r.stdout != "" || r.stderr == "" {
		t.Errorf("got stdout=%q stderr=%q, want empty stdout and non-empty stderr", r.stdout, r.stderr)
	}
	if strings.Contains(r.stderr, secretTok) || strings.Contains(r.stdout, secretTok) {
		t.Errorf("raw page_token leaked: stdout=%q stderr=%q", r.stdout, r.stderr)
	}
}

// Interactive mode with --page-size supports forward (Enter/n), backward (p),
// and quit (q) navigation both outside BEGIN (Query) and inside BEGIN (SqlStep),
// leaves non-SELECT statements unpaginated, and renders tables when stdout is a
// terminal.
func TestSQLInteractivePaginationNavigationOutsideAndInsideBegin(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createAccounts+"; INSERT INTO accounts (id, owner) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e');").wantExit(t, 0)

	// Interactive session on PTY (JSON on non-TTY stdout so pages can be asserted exactly).
	input := strings.Join([]string{
		"SELECT id, owner FROM accounts ORDER BY id;",
		"",  // Enter -> page 2 (c, d)
		"n", // page 3 (e)
		"p", // back to page 2 (c, d)
		"p", // back to page 1 (a, b)
		"q", // quit pager back to SQL prompt
		"INSERT INTO accounts (id, owner) VALUES (6, 'f');",
		"EXPLAIN SELECT id, owner FROM accounts ORDER BY id;",
		"BEGIN;",
		"INSERT INTO accounts (id, owner) VALUES (7, 'g');",
		"SELECT id, owner FROM accounts ORDER BY id;",
		"n", // page 2 inside BEGIN (c, d)
		"p", // back to page 1 inside BEGIN (a, b)
		"q", // quit pager while keeping BEGIN open
		"COMMIT;",
	}, "\n") + "\n" + endOfInput

	r := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--page-size", "2"}, input, false)
	r.wantExit(t, 0)

	wantOwners := []any{
		"a", "b", // outside BEGIN page 1
		"c", "d", // page 2 via Enter
		"e",      // page 3 via n
		"c", "d", // page 2 via p
		"a", "b", // page 1 via p
		"a", "b", // inside BEGIN page 1
		"c", "d", // inside BEGIN page 2 via n
		"a", "b", // inside BEGIN page 1 via p
	}
	if got := ownerRecords(t, r); !slices.Equal(got, wantOwners) {
		t.Errorf("interactive paged owners = %v, want %v\nstdout:\n%s\nstderr:\n%s", got, wantOwners, r.stdout, r.stderr)
	}

	// Verify row 7 committed inside BEGIN.
	after := sqlCLI(t, s, "", "-c", "SELECT id, owner FROM accounts WHERE id >= 6 ORDER BY id")
	after.wantExit(t, 0)
	if got, want := ownerRecords(t, after), []any{"f", "g"}; !slices.Equal(got, want) {
		t.Errorf("committed rows after interactive session = %v, want %v", got, want)
	}

	// Interactive session with stdout also on PTY (default table format).
	tableInput := "SELECT id, owner FROM accounts ORDER BY id;\nn\np\nq\n" + endOfInput
	rt := runOnTerminal(t, []string{"sql", "--addr", s.addr, "--page-size", "2"}, tableInput, true)
	rt.wantExit(t, 0)
	if !strings.Contains(rt.stdout, "owner") || !strings.Contains(rt.stdout, "(2 rows)") || strings.Contains(rt.stdout, `{"`) {
		t.Errorf("expected table output on PTY stdout, got:\n%s", rt.stdout)
	}
}

// readUntil reads from r until the returned string contains marker. When
// waiting for a pager prompt, an unexpected SQL prompt fails immediately
// instead of hanging.
func readUntil(t *testing.T, r *bufio.Reader, marker string, diag func(kill bool) string) string {
	t.Helper()
	isPagerMarker := strings.HasPrefix(marker, "-- ")
	var b strings.Builder
	for {
		ch, err := r.ReadByte()
		if err != nil {
			t.Fatalf("read stderr waiting for %q (got %q): %v\n%s", marker, b.String(), err, diag(false))
		}
		b.WriteByte(ch)
		got := b.String()
		if strings.Contains(got, marker) {
			return got
		}
		if isPagerMarker && (strings.Contains(got, "osmia> ") || strings.Contains(got, "osmia*> ") || strings.Contains(got, "osmia!> ")) {
			t.Fatalf("received SQL prompt %q while waiting for pager prompt %q\n%s", got, marker, diag(true))
		}
	}
}

// readJSONOwners reads n JSON Lines records from r and returns their "owner" values.
func readJSONOwners(t *testing.T, r *bufio.Reader, n int, diag func(kill bool) string) []any {
	t.Helper()
	out := make([]any, 0, n)
	for i := range n {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read stdout JSON line %d/%d: %v\n%s", i+1, n, err, diag(false))
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid JSON line %q: %v\n%s", line, err, diag(true))
		}
		out = append(out, rec["owner"])
	}
	return out
}

// Outside BEGIN, interactive paging closes each Query stream immediately before
// prompting on stderr so no snapshot is held while idle: advancing the server
// clock past the 5-minute SNAPSHOT_EXPIRED limit while paused at the pager
// prompt still lets the user navigate forward/backward cleanly on fresh
// snapshots. Inside BEGIN, the Transaction holds one snapshot across pages, so
// advancing the clock past 5 minutes fails the next page with SNAPSHOT_EXPIRED
// and rolls back the transaction cleanly back to the SQL prompt.
func TestSQLInteractivePaginationReleasesSnapshotWhileIdlePastLimit(t *testing.T) {
	parallel(t)
	s, control := startControlledIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep(createAccounts))
	cl.batch(t, sqlStep("INSERT INTO accounts (id, owner) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')"))
	advance := stopClock(t, configInMemory, cl, control)

	controlTTY, terminalTTY := openTerminal(t)
	cmd := exec.Command(osmiaPath(t), "sql", "--addr", s.addr, "--page-size", "2", "--format", "json")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{}
	cmd.Stdin = terminalTTY
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("StderrPipe: %v", err)
	}
	// Do not set Pdeathsig (endWithTestBinary) on an unlocked goroutine: if
	// another goroutine later exits the OS thread that called Start, the kernel
	// sends SIGKILL to osmia sql. t.Cleanup kills and waits for cmd instead.
	if err := cmd.Start(); err != nil {
		t.Fatalf("start osmia sql: %v", err)
	}
	outR := bufio.NewReader(stdoutPipe)
	errR := bufio.NewReader(stderrPipe)
	waited := false
	diag := func(kill bool) string {
		var b strings.Builder
		if !waited {
			if kill && cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			rem, _ := io.ReadAll(errR)
			werr := cmd.Wait()
			waited = true
			b.WriteString("osmia sql stderr: ")
			b.Write(rem)
			b.WriteString("\nosmia sql wait: ")
			if werr != nil {
				b.WriteString(werr.Error())
			} else {
				b.WriteString("exit 0")
			}
		}
		return b.String()
	}
	t.Cleanup(func() {
		if !waited {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			_ = cmd.Wait()
		}
	})

	typeInput := func(text string) {
		t.Helper()
		if _, err := io.WriteString(controlTTY, text); err != nil {
			t.Fatalf("write %q to PTY: %v", text, err)
		}
	}

	// 1. Outside BEGIN: fetch page 1 and pause at the pager prompt.
	readUntil(t, errR, "osmia> ", diag)
	typeInput("SELECT id, owner FROM accounts ORDER BY id;\n")
	if got, want := readJSONOwners(t, outR, 2, diag), []any{"a", "b"}; !slices.Equal(got, want) {
		t.Fatalf("outside BEGIN page 1 = %v, want %v", got, want)
	}
	readUntil(t, errR, "-- more ", diag)

	// While idle at the pager prompt, no server snapshot is held!
	if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
		t.Fatalf("while idle at pager prompt outside BEGIN, osmia_snapshot_oldest_age_seconds = %v, want 0", age)
	}
	// Advance clock past 5-minute SNAPSHOT_EXPIRED limit and insert a new row.
	advance(snapshotHoldMax + time.Minute)
	cl.batch(t, sqlStep("INSERT INTO accounts (id, owner) VALUES (6, 'fresh')"))

	// Page 2 and Page 3 succeed without SNAPSHOT_EXPIRED and see the fresh row.
	typeInput("n\n")
	if got, want := readJSONOwners(t, outR, 2, diag), []any{"c", "d"}; !slices.Equal(got, want) {
		t.Fatalf("outside BEGIN page 2 = %v, want %v", got, want)
	}
	readUntil(t, errR, "-- more ", diag)
	if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
		t.Fatalf("while idle at page 2 pager prompt, osmia_snapshot_oldest_age_seconds = %v, want 0", age)
	}

	advance(snapshotHoldMax + time.Minute)
	typeInput("n\n")
	if got, want := readJSONOwners(t, outR, 2, diag), []any{"e", "fresh"}; !slices.Equal(got, want) {
		t.Fatalf("outside BEGIN page 3 = %v, want %v", got, want)
	}
	readUntil(t, errR, "-- end ", diag)

	// Navigate backward with 'p', then leave pager with 'q'.
	typeInput("p\n")
	if got, want := readJSONOwners(t, outR, 2, diag), []any{"c", "d"}; !slices.Equal(got, want) {
		t.Fatalf("outside BEGIN backward to page 2 = %v, want %v", got, want)
	}
	readUntil(t, errR, "-- more ", diag)
	typeInput("q\n")
	readUntil(t, errR, "osmia> ", diag)

	// 2. Inside BEGIN: Transaction holds one snapshot across pages.
	// Advancing clock past 5 minutes before pressing 'n' triggers SNAPSHOT_EXPIRED,
	// which leaves the transaction aborted until ROLLBACK.
	typeInput("BEGIN;\n")
	readUntil(t, errR, "osmia*> ", diag)
	typeInput("SELECT id, owner FROM accounts ORDER BY id;\n")
	if got, want := readJSONOwners(t, outR, 2, diag), []any{"a", "b"}; !slices.Equal(got, want) {
		t.Fatalf("inside BEGIN page 1 = %v, want %v", got, want)
	}
	readUntil(t, errR, "-- more ", diag)

	advance(snapshotHoldMax + time.Minute)
	typeInput("n\n")
	gotErr := readUntil(t, errR, "osmia!> ", diag)
	if !strings.Contains(gotErr, "SNAPSHOT_EXPIRED") {
		t.Fatalf("expected SNAPSHOT_EXPIRED inside BEGIN after clock advance, got stderr:\n%s", gotErr)
	}
	typeInput("ROLLBACK;\n")
	readUntil(t, errR, "osmia> ", diag)

	// Exit interactive session cleanly with EOF.
	typeInput(endOfInput)
	waited = true
	err = cmd.Wait()
	if err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			t.Fatalf("osmia sql exited with %d, want 0", exit.ExitCode())
		}
		t.Fatalf("wait osmia sql: %v", err)
	}
}
