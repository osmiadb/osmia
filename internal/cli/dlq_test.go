package cli

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// dlqCall is one call that a fake server of the DLQ got.
type dlqCall struct {
	rpc    string
	sql    string
	tenant string
	tag    string
	params map[string]*osmiav1.Value
}

// fakeDLQ is a server that answers the summary Query with rows, and each
// ExecuteTx with exec, which gets the context of the call, the number of the
// call from 1, and the LIMIT of the statement.
type fakeDLQ struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	rows []*osmiav1.Row
	exec func(ctx context.Context, n int, limit uint64) (uint64, error)

	mu    sync.Mutex
	calls []dlqCall
	execs int
}

var limitRE = regexp.MustCompile(` LIMIT ([0-9]+)$`)

func (f *fakeDLQ) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	f.mu.Lock()
	f.calls = append(f.calls, dlqCall{rpc: "Query", sql: req.GetSql(), tenant: req.GetTenant().GetId(), tag: req.GetTag()})
	f.mu.Unlock()
	return stream.Send(&osmiav1.QueryResponse{Rows: f.rows})
}

func (f *fakeDLQ) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	st := req.GetSteps()[0]
	f.mu.Lock()
	f.calls = append(f.calls, dlqCall{rpc: "ExecuteTx", sql: st.GetSql(), tenant: req.GetTenant().GetId(), tag: req.GetTag(), params: st.GetParams()})
	f.execs++
	n := f.execs
	f.mu.Unlock()
	m := limitRE.FindStringSubmatch(st.GetSql())
	if m == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, "no LIMIT")
	}
	limit, _ := strconv.ParseUint(m[1], 10, 64) // the pattern has only digits
	count := limit
	if f.exec != nil {
		var err error
		if count, err = f.exec(ctx, n, limit); err != nil {
			return nil, err
		}
	}
	return &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{Count: count}}}, nil
}

// execCalls returns the ExecuteTx calls, each as its tenant and LIMIT.
func (f *fakeDLQ) execCalls(t *testing.T) []string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if c.rpc == "ExecuteTx" {
			out = append(out, c.tenant+":"+limitRE.FindStringSubmatch(c.sql)[1])
		}
	}
	return out
}

func startFakeDLQ(t *testing.T, f *fakeDLQ) string {
	t.Helper()
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, f)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

// dlqResult is the result of one run of a command.
type dlqResult struct {
	code   clidefs.ExitCode
	stdout string
	stderr string
}

// runDLQCommand runs osmia with args, with stdin as its standard input. A
// terminal says whether the standard input is a terminal.
func runDLQCommand(ctx context.Context, args []string, stdin string, terminal bool, notify func(context.Context) (context.Context, context.CancelFunc)) dlqResult {
	var stdout, stderr bytes.Buffer
	code := Run(ctx, args, IO{
		Stdin:           strings.NewReader(stdin),
		Stdout:          &stdout,
		Stderr:          &stderr,
		StdinTerminal:   terminal,
		LookupEnv:       func(string) (string, bool) { return "", false },
		NotifyInterrupt: notify,
	})
	return dlqResult{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

func (r dlqResult) want(t *testing.T, code clidefs.ExitCode) {
	t.Helper()
	if r.code != code {
		t.Fatalf("exit code %d, want %d\nstdout:\n%s\nstderr:\n%s", r.code.Code(), code.Code(), r.stdout, r.stderr)
	}
}

// summaryRow returns a row of the summary Query. tenant is "" for NULL.
func summaryRow(tenant, reason string, count int64, last int64) *osmiav1.Row {
	t := &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
	if tenant != "" {
		t = &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: tenant}}
	}
	return &osmiav1.Row{Values: []*osmiav1.Value{
		t,
		{Kind: &osmiav1.Value_StringValue{StringValue: reason}},
		{Kind: &osmiav1.Value_Int64Value{Int64Value: count}},
		{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: last}}},
	}}
}

func txTooLarge() error {
	ce := connect.NewError(connect.CodeResourceExhausted, "the transaction is too large")
	if det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.TxTooLarge.Reason()}); err == nil {
		ce = ce.WithDetail(det)
	}
	return ce
}

// Each argument that is wrong fails with the exit code 3 before osmia sends
// anything, and so does a run that needs a confirmation on a standard input
// that is not a terminal.
func TestDLQRefusesWrongArgumentsBeforeItSends(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{summaryRow("", "TERM", 1, 10)}}
	addr := startFakeDLQ(t, f)
	for _, args := range [][]string{
		{"dlq", "redrive"},
		{"dlq", "delete", "w", "x"},
		{"dlq", "redrive", "a b", "--yes"},
		{"dlq", "redrive", "a.b.c", "--yes"},
		{"dlq", "redrive", "w) OR (true", "--yes"},
		{"dlq", "redrive", "w;", "--yes"},
		{"dlq", "redrive", "w", "--yes", "--where", "type = 'a'; DELETE FROM t"},
		{"dlq", "redrive", "w", "--yes", "--where", "type = 'a') OR (true"},
		{"dlq", "redrive", "w", "--yes", "--where", ""},
		{"dlq", "redrive", "w", "--yes", "--where", "type = ?"},
		{"dlq", "delete", "w", "--dry-run", "--where", "type IN (SELECT $p1)"},
		{"dlq", "delete", "w", "--yes", "--limit", "0"},
		{"dlq", "delete", "w", "--yes", "--limit", "-1"},
		{"dlq", "delete", "w", "--yes", "--limit", "x"},
		{"dlq", "delete", "w", "--yes", "--limit"},
		{"dlq", "delete", "w", "--yes", "--yes"},
		{"dlq", "delete", "w", "--dry-run=maybe"},
		{"dlq", "delete", "w", "--yes", "--no-such-flag"},
		{"dlq", "delete", "w", "--yes", "--format", "xml"},
		{"dlq", "delete", "w", "--yes", "--token", "x"},
		{"dlq", "delete", "w"},
		{"dlq", "delete", "w", "--yes=false"},
		{"dlq", "delete", "w", "--yes", "--tenant", "acme"},
		{"dlq", "delete", "w", "--yes", "--tenant", ":acme"},
		{"dlq", "delete", "w", "--yes", "--tenant", "tk:"},
	} {
		r := runDLQCommand(t.Context(), append(args, "--addr", addr), "y\n", false, nil)
		if r.code != clidefs.ExitCode3 || r.stdout != "" || !strings.HasPrefix(r.stderr, "osmia ") {
			t.Errorf("osmia %q: exit code %d, stdout %q, stderr %q, want 3 and an error on the standard error", args, r.code.Code(), r.stdout, r.stderr)
		}
	}
	if len(f.calls) != 0 {
		t.Fatalf("the wrong arguments sent %v", f.calls)
	}
}

// --help writes the usage of the command, with its flags and the common
// options, and sends nothing.
func TestDLQHelp(t *testing.T) {
	for _, cmd := range []string{"redrive", "delete"} {
		for _, flag := range []string{"--help", "-h"} {
			r := runDLQCommand(t.Context(), []string{"dlq", cmd, flag}, "", false, nil)
			r.want(t, clidefs.ExitCode0)
			for _, want := range []string{"Usage: osmia dlq " + cmd + " <consumer> [flags]", "--where <expr>", "--limit <n>", "--dry-run", "--yes", "--addr", "--tenant", "--format"} {
				if !strings.Contains(r.stdout, want) {
					t.Errorf("osmia dlq %s %s does not show %q:\n%s", cmd, flag, want, r.stdout)
				}
			}
		}
	}
}

// --dry-run writes the summary that one Query reads, and sends no ExecuteTx.
// --limit caps the total with no tenant first, then the tenants in order.
func TestDLQDryRunWritesTheSummary(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{
		summaryRow("", "TERM", 2, 10),
		summaryRow("acme", "MAX_DELIVER", 3, 20),
		summaryRow("acme", "TERM", 1, 30),
		summaryRow("beta", "TERM", 4, 40),
	}}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "app.w", "--dry-run", "--limit", "5", "--where", "type = 'x' -- a comment", "--format", "json", "--tag", "ops", "--tenant", "tk:acme", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	want := `{"consumer":"app.w","action":"redrive","dry_run":true,"matched":10,"total":5,"breakdown":[` +
		`{"tenant":null,"dead_letter_reason":"TERM","count":2},{"tenant":"acme","dead_letter_reason":"MAX_DELIVER","count":3},` +
		`{"tenant":"acme","dead_letter_reason":"TERM","count":1},{"tenant":"beta","dead_letter_reason":"TERM","count":4}]}` + "\n"
	if r.stdout != want {
		t.Errorf("the JSON summary is\n%s\nwant\n%s", r.stdout, want)
	}
	wantCalls := []dlqCall{{
		rpc:    "Query",
		sql:    "SELECT tenant, dead_letter_reason, count(*), max(dead_lettered_at) FROM dead_letters(app.w\n) WHERE (type = 'x' -- a comment\n) GROUP BY tenant, dead_letter_reason ORDER BY tenant IS NOT NULL, tenant, dead_letter_reason",
		tenant: "acme",
		tag:    "ops",
	}}
	if !slices.EqualFunc(f.calls, wantCalls, func(a, b dlqCall) bool {
		return a.rpc == b.rpc && a.sql == b.sql && a.tenant == b.tenant && a.tag == b.tag
	}) {
		t.Errorf("the calls are %+v, want %+v", f.calls, wantCalls)
	}

	r = runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--dry-run", "--format", "table", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	wantTable := "consumer:  w\naction:    delete\ndry_run:   true\nmatched:   10\ntotal:     10\n" +
		"tenant | dead_letter_reason | count\n" +
		"-------+--------------------+------\n" +
		"NULL   | TERM               | 2\n" +
		"acme   | MAX_DELIVER        | 3\n" +
		"acme   | TERM               | 1\n" +
		"beta   | TERM               | 4\n" +
		"(4 rows)\n"
	if r.stdout != wantTable {
		t.Errorf("the table summary is\n%s\nwant\n%s", r.stdout, wantTable)
	}
	if got := f.execCalls(t); len(got) != 0 {
		t.Fatalf("--dry-run sent ExecuteTx %v", got)
	}
}

// A run sends chunks of at most 1000 events, with the tenant of the events,
// the latest dead_lettered_at of the tenant as the parameter, and --tag. It
// takes at most the events of the summary, also when the server always
// finds more events, as when a worker fails redriven events again at once.
// A chunk that takes fewer events than its LIMIT ends its tenant.
func TestDLQRunSendsBoundedChunksForEachTenant(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{
		summaryRow("", "TERM", 2000, 10),
		summaryRow("", "MAX_DELIVER", 500, 15),
		summaryRow("acme", "TERM", 3, 20),
		summaryRow("beta", "TERM", 1500, 30),
	}}
	f.exec = func(_ context.Context, n int, limit uint64) (uint64, error) {
		if n == 5 { // the first chunk of beta finds fewer events
			return 700, nil
		}
		return limit, nil
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--yes", "--where", "type = 'x'", "--tag", "ops", "--format", "json", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if got, want := f.execCalls(t), []string{":1000", ":1000", ":500", "acme:3", "beta:1000"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}
	for _, c := range f.calls[1:] {
		wantSQL := "DELETE FROM dead_letters(w\n) WHERE dead_lettered_at <= $cutoff AND (type = 'x'\n) LIMIT "
		if !strings.HasPrefix(c.sql, wantSQL) || c.tag != "ops" || len(c.params) != 1 {
			t.Fatalf("the chunk %+v is not %q with the tag and one parameter", c, wantSQL)
		}
		want := map[string]int64{"": 15, "acme": 20, "beta": 30}[c.tenant]
		if got := c.params["cutoff"].GetTimestampValue().GetSeconds(); got != want {
			t.Errorf("the chunk of the tenant %q has the cutoff %d, want %d", c.tenant, got, want)
		}
	}
	if !strings.Contains(r.stdout, `"total":4003,"processed":3203`) {
		t.Errorf("the result does not count 3203 of 4003 events:\n%s", r.stdout)
	}

	f.calls, f.execs, f.exec = nil, 0, nil
	r = runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--limit", "2600", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if got, want := f.execCalls(t), []string{":1000", ":1000", ":500", "acme:3", "beta:97"}; !slices.Equal(got, want) {
		t.Fatalf("with --limit 2600, the chunks are %v, want %v", got, want)
	}
	if c := f.calls[1]; c.sql != "REDRIVE CONSUMER w\nWHERE dead_lettered_at <= $cutoff LIMIT 1000" {
		t.Errorf("the REDRIVE chunk is %q", c.sql)
	}
}

// A chunk that the server refuses with TX_TOO_LARGE is sent again with half
// the events, and later chunks keep the smaller size. When a chunk of one
// event is too large, the run fails with the count of the events before.
func TestDLQHalvesAChunkThatIsTooLarge(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{summaryRow("", "TERM", 600, 10), summaryRow("acme", "TERM", 300, 10)}}
	f.exec = func(_ context.Context, _ int, limit uint64) (uint64, error) {
		if limit > 250 {
			return 0, txTooLarge()
		}
		return limit, nil
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if got, want := f.execCalls(t), []string{":600", ":300", ":150", ":150", ":150", ":150", "acme:150", "acme:150"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}

	f.calls, f.execs = nil, 0
	f.exec = func(_ context.Context, n int, limit uint64) (uint64, error) {
		if n == 1 {
			return limit, nil
		}
		return 0, txTooLarge()
	}
	f.rows = []*osmiav1.Row{summaryRow("", "TERM", 3, 10), summaryRow("acme", "TERM", 3, 10)}
	r = runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode1)
	if got, want := f.execCalls(t), []string{":3", "acme:3", "acme:1"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}
	if !strings.Contains(r.stderr, "TX_TOO_LARGE") || !strings.Contains(r.stderr, "the 3 events") {
		t.Errorf("the error does not report TX_TOO_LARGE and 3 events done: %s", r.stderr)
	}
}

// A chunk of one event that the server refuses with TX_TOO_LARGE fails the
// run: osmia does not halve it to a chunk of no events.
func TestDLQFailsWhenOneEventIsTooLarge(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{summaryRow("", "TERM", 1, 10)}}
	f.exec = func(_ context.Context, n int, limit uint64) (uint64, error) {
		if n > 5 {
			return 0, errors.New("the fake stops the loop")
		}
		if limit == 0 { // as the real server: LIMIT 0 takes nothing
			return 0, nil
		}
		return 0, txTooLarge()
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode1)
	if got := f.execCalls(t); len(got) != 1 {
		t.Fatalf("the chunks are %v, want one chunk of LIMIT 1 and then a failure", got)
	}
}

// An interrupt during a chunk stops the run: osmia sends no more chunks,
// and reports the events of the chunks before, with the exit code 1. The
// test interrupts the run from the server while it holds the third chunk,
// which ends when the run stops waiting for it.
func TestDLQInterruptStopsBetweenChunks(t *testing.T) {
	var interrupt context.CancelFunc
	notify := func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, interrupt = context.WithCancel(ctx)
		return ctx, interrupt
	}
	f := &fakeDLQ{rows: []*osmiav1.Row{summaryRow("", "TERM", 5000, 10)}}
	f.exec = func(ctx context.Context, n int, limit uint64) (uint64, error) {
		if n == 3 {
			interrupt()
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return limit, nil
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--yes", "--addr", addr}, "", false, notify)
	r.want(t, clidefs.ExitCode1)
	if got, want := f.execCalls(t), []string{":1000", ":1000", ":1000"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}
	if !strings.Contains(r.stderr, "interrupted after 2000 events") || r.stdout != "" {
		t.Errorf("stdout %q, stderr %q, want the interrupt after 2000 events on the standard error alone", r.stdout, r.stderr)
	}
}

// On a terminal, a run without --yes writes the summary and a question to
// the standard error, and runs only when the answer is y or yes. Another
// answer or the end of the input changes nothing and exits with 1. A
// target of no events needs no answer.
func TestDLQAsksOnATerminal(t *testing.T) {
	f := &fakeDLQ{rows: []*osmiav1.Row{summaryRow("acme", "TERM", 2, 10)}}
	addr := startFakeDLQ(t, f)
	args := []string{"dlq", "redrive", "w", "--format", "json", "--addr", addr}
	for _, answer := range []string{"n\n", "", "maybe\n"} {
		r := runDLQCommand(t.Context(), args, answer, true, nil)
		r.want(t, clidefs.ExitCode1)
		if !strings.Contains(r.stderr, `"total":2`) || !strings.Contains(r.stderr, "redrive 2 events of the DLQ of w? [y/N] ") || r.stdout != "" {
			t.Errorf("answer %q: stdout %q, stderr %q, want the summary and the question on the standard error", answer, r.stdout, r.stderr)
		}
	}
	if got := f.execCalls(t); len(got) != 0 {
		t.Fatalf("a run that was not confirmed sent %v", got)
	}
	for _, answer := range []string{"y\n", " YES \n"} {
		r := runDLQCommand(t.Context(), args, answer, true, nil)
		r.want(t, clidefs.ExitCode0)
		if !strings.Contains(r.stdout, `"processed":2`) {
			t.Errorf("answer %q: stdout %q, want 2 processed events", answer, r.stdout)
		}
	}
	if got, want := f.execCalls(t), []string{"acme:2", "acme:2"}; !slices.Equal(got, want) {
		t.Fatalf("the confirmed runs sent %v, want %v", got, want)
	}

	f.calls, f.execs, f.rows = nil, 0, nil
	r := runDLQCommand(t.Context(), args, "", true, nil)
	r.want(t, clidefs.ExitCode0)
	if r.stderr != "" || !strings.Contains(r.stdout, `"total":0`) || len(f.execCalls(t)) != 0 {
		t.Errorf("an empty target: stdout %q, stderr %q, calls %v; want the summary and no question", r.stdout, r.stderr, f.calls)
	}
}
