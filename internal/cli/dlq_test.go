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

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// dlqCall is one call that a fake server of the DLQ got.
type dlqCall struct {
	rpc    string
	sql    string
	tenant string
	fence  string
	tag    string
	params map[string]*osmiav1.Value
}

// fakeDLQ is a server of one consumer of the Stream app.jobs, or of one
// queue when queue is true, whose events have TENANT KEY when it has
// tenants, all of one tenant type, in the column fakeTenantColumn. It
// answers the Queries of the scope with the consumer or the queue, the
// CROSS TENANT Query of the summary with the rows of summaries of each of
// its tenants in the order of their IDs, the summary Query of a tenant with
// the rows of summaries under its <type>:<id>, or "" for no tenant, and each
// ExecuteTx with exec, which gets the context of the call, the number of the
// call from 1, and the LIMIT of the statement. The CROSS TENANT Query gives
// each tenant ID as the value that column returns of it, a STRING without
// column.
type fakeDLQ struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	summaries map[string][]*osmiav1.Row
	tenants   []*osmiav1.TenantKey
	queue     bool
	column    func(id string) *osmiav1.Value
	exec      func(ctx context.Context, n int, limit uint64) (uint64, error)

	mu    sync.Mutex
	calls []dlqCall
	execs int
}

var limitRE = regexp.MustCompile(` LIMIT ([0-9]+)$`)

// fakeTenantColumn is the TENANT KEY column of the events of a fakeDLQ. Its
// name needs quotes.
const fakeTenantColumn = `W"s`

// keyText returns the <type>:<id> of tn, or "" for nil.
func keyText(tn *osmiav1.TenantKey) string {
	if tn == nil {
		return ""
	}
	return tn.GetType() + ":" + tn.GetId()
}

func (f *fakeDLQ) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	f.mu.Lock()
	f.calls = append(f.calls, dlqCall{rpc: "Query", sql: req.GetSql(), tenant: keyText(req.GetTenant()), fence: req.GetFenceToken(), tag: req.GetTag(), params: req.GetParams()})
	f.mu.Unlock()
	str := func(s string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s}} }
	scope := []*osmiav1.Value{str("GLOBAL"), {Kind: &osmiav1.Value_Null{}}, {Kind: &osmiav1.Value_Null{}}}
	if len(f.tenants) > 0 {
		scope = []*osmiav1.Value{str("TENANT"), str(f.tenants[0].GetType()), str(fakeTenantColumn)}
	}
	switch req.GetSql() {
	case consumerStreamSQL:
		if f.queue {
			return nil
		}
		return stream.Send(&osmiav1.QueryResponse{Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{str("app"), str("jobs")}}}})
	case streamScopeSQL, queueScopeSQL:
		if f.queue != (req.GetSql() == queueScopeSQL) {
			return nil
		}
		return stream.Send(&osmiav1.QueryResponse{Rows: []*osmiav1.Row{{Values: scope}}})
	}
	if strings.HasPrefix(req.GetSql(), "CROSS TENANT ") {
		tenants := slices.SortedFunc(slices.Values(f.tenants), func(a, b *osmiav1.TenantKey) int { return strings.Compare(a.GetId(), b.GetId()) })
		column := str
		if f.column != nil {
			column = f.column
		}
		var rows []*osmiav1.Row
		for _, tn := range tenants {
			for _, row := range f.summaries[keyText(tn)] {
				rows = append(rows, &osmiav1.Row{Values: append([]*osmiav1.Value{column(tn.GetId())}, row.GetValues()...)})
			}
		}
		return stream.Send(&osmiav1.QueryResponse{Rows: rows})
	}
	return stream.Send(&osmiav1.QueryResponse{Rows: f.summaries[keyText(req.GetTenant())]})
}

func (f *fakeDLQ) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	st := req.GetSteps()[0]
	f.mu.Lock()
	f.calls = append(f.calls, dlqCall{rpc: "ExecuteTx", sql: st.GetSql(), tenant: keyText(req.GetTenant()), fence: req.GetFenceToken(), tag: req.GetTag(), params: st.GetParams()})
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
	return &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{MatchedCount: count, ChangedCount: count}}}, nil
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

// summaryRow returns a row of the summary Query of one tenant.
func summaryRow(reason string, count int64, last int64) *osmiav1.Row {
	return &osmiav1.Row{Values: []*osmiav1.Value{
		{Kind: &osmiav1.Value_StringValue{StringValue: reason}},
		{Kind: &osmiav1.Value_Int64Value{Int64Value: count}},
		{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: last}}},
	}}
}

// fakeGroup is a row of the summary of the tenant <type>:<id>, or of no
// tenant for "".
type fakeGroup struct {
	tenant string
	row    *osmiav1.Row
}

func group(tenant, reason string, count, last int64) fakeGroup {
	return fakeGroup{tenant: tenant, row: summaryRow(reason, count, last)}
}

// set makes the DLQ of f hold the groups: the tenants of the groups, in
// their order, and the rows of the summary of each tenant.
func (f *fakeDLQ) set(groups ...fakeGroup) {
	f.summaries, f.tenants = map[string][]*osmiav1.Row{}, nil
	for _, g := range groups {
		if _, seen := f.summaries[g.tenant]; !seen && g.tenant != "" {
			typ, id, _ := strings.Cut(g.tenant, ":")
			f.tenants = append(f.tenants, &osmiav1.TenantKey{Type: typ, Id: id})
		}
		f.summaries[g.tenant] = append(f.summaries[g.tenant], g.row)
	}
}

func newFakeDLQ(groups ...fakeGroup) *fakeDLQ {
	f := &fakeDLQ{}
	f.set(groups...)
	return f
}

// execOnly returns the ExecuteTx calls.
func (f *fakeDLQ) execOnly() []dlqCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []dlqCall
	for _, c := range f.calls {
		if c.rpc == "ExecuteTx" {
			out = append(out, c)
		}
	}
	return out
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
	f := newFakeDLQ(group("", "TERM", 1, 10))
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
		{"dlq", "delete", "w", "--yes", "--tag", "Bad"},
		{"dlq", "delete", "w"},
		{"dlq", "delete", "w", "--yes=false"},
		{"dlq", "delete", "w", "--yes", "--tenant", ""},
		{"dlq", "redrive", "w", "--yes", "--tenant", ""},
		{"dlq", "delete", "w", "--yes", "--tenant", ":acme"},
		{"dlq", "delete", "w", "--yes", "--tenant", "tk:"},
		{"dlq", "delete", "w", "--yes", "--tenant", "a.b.c:acme"},
		{"dlq", "delete", "w", "--yes", "--tenant", "t k:acme"},
		{"dlq", "delete", "w", "--yes", "--fence-token", testFenceToken},
		{"dlq", "redrive", "w", "--dry-run", "--fence-token", testFenceToken},
		{"dlq", "redrive", "w", "--yes", "--tenant", "tk:acme", "--fence-token", "osmia_fence_"},
		{"dlq", "redrive", "w", "--yes", "--tenant", "tk:acme", "--fence-token", testFenceToken[:len(testFenceToken)-1] + "B"},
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

func TestDLQPropagatesTag(t *testing.T) {
	f := &fakeDLQ{
		summaries: map[string][]*osmiav1.Row{
			"": {{Values: []*osmiav1.Value{
				{Kind: &osmiav1.Value_StringValue{StringValue: "timeout"}},
				{Kind: &osmiav1.Value_Int64Value{Int64Value: 2}},
				{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: 100}}},
			}}},
		},
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--tag", "ops.dlq", "--addr", addr}, "", false, nil)
	if r.code != clidefs.ExitCode0 {
		t.Fatalf("dlq redrive --tag failed: code=%d stderr=%q", r.code.Code(), r.stderr)
	}
	if len(f.calls) == 0 {
		t.Fatal("expected DLQ RPC calls")
	}
	var sawQuery, sawExec bool
	for _, c := range f.calls {
		if c.tag != "ops.dlq" {
			t.Errorf("%s (%s) tag = %q, want ops.dlq", c.rpc, c.sql, c.tag)
		}
		if c.rpc == "Query" {
			sawQuery = true
		}
		if c.rpc == "ExecuteTx" {
			sawExec = true
		}
	}
	if !sawQuery || !sawExec {
		t.Fatalf("sawQuery=%t sawExec=%t, want both true", sawQuery, sawExec)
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

// sameCalls says whether the calls are want, by their RPC, statement,
// tenant, fence token, and parameters.
func sameCalls(got, want []dlqCall) bool {
	return slices.EqualFunc(got, want, func(a, b dlqCall) bool {
		if a.rpc != b.rpc || a.sql != b.sql || a.tenant != b.tenant || a.fence != b.fence || len(a.params) != len(b.params) {
			return false
		}
		for k, v := range b.params {
			if a.params[k].GetStringValue() != v.GetStringValue() {
				return false
			}
		}
		return true
	})
}

// --dry-run writes the summary, and sends no ExecuteTx. With --tenant, one
// Query with the tenant reads it, and the breakdown names the tenant by the
// full name of its type and its ID. Without --tenant, a Query reads whether
// the consumer is of a Stream with TENANT KEY, and its tenant type and
// column, through the scope of its Stream, and a queue through its own
// scope. For such a target, one CROSS TENANT Query reads the events of every
// tenant, grouped by the text of the TENANT KEY column. --limit caps the
// total in the order of the tenant IDs. For a consumer of a Stream without
// TENANT KEY, a Query with no tenant reads the events with no tenant. The
// statements hold the text of the trees of the arguments, without the
// comment of --where.
func TestDLQDryRunWritesTheSummary(t *testing.T) {
	f := newFakeDLQ(
		group("public.tk:a0", "TERM", 1, 5),
		group("public.tk:acme", "MAX_DELIVER", 3, 20),
		group("public.tk:acme", "TERM", 1, 30),
		group("public.tk:beta", "TERM", 4, 40),
	)
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "app.w", "--dry-run", "--limit", "3", "--where", "type = 'x' -- a comment", "--format", "json", "--tenant", "tk:acme", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	want := `{"target":"app.w","action":"redrive","dry_run":true,"matched":4,"total":3,"breakdown":[` +
		`{"tenant":"public.tk:acme","dead_letter_reason":"MAX_DELIVER","count":3},{"tenant":"public.tk:acme","dead_letter_reason":"TERM","count":1}]}` + "\n"
	if r.stdout != want {
		t.Errorf("the JSON summary is\n%s\nwant\n%s", r.stdout, want)
	}
	summary := "SELECT _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(app.w) WHERE type = 'x' GROUP BY _dead_letter_reason ORDER BY _dead_letter_reason"
	if want := []dlqCall{{rpc: "Query", sql: summary, tenant: "public.tk:acme"}}; !sameCalls(f.calls, want) {
		t.Errorf("the calls are %+v, want %+v", f.calls, want)
	}

	f.calls = nil
	r = runDLQCommand(t.Context(), []string{"dlq", "delete", "app.w", "--dry-run", "--limit", "5", "--where", "type = 'x' -- a comment", "--format", "table", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	wantTable := "target:    app.w\naction:    delete\ndry_run:   true\nmatched:   9\ntotal:     5\n" +
		"tenant         | dead_letter_reason | count\n" +
		"---------------+--------------------+------\n" +
		"public.tk:a0   | TERM               | 1\n" +
		"public.tk:acme | MAX_DELIVER        | 3\n" +
		"public.tk:acme | TERM               | 1\n" +
		"public.tk:beta | TERM               | 4\n" +
		"(4 rows)\n"
	if r.stdout != wantTable {
		t.Errorf("the table summary is\n%s\nwant\n%s", r.stdout, wantTable)
	}
	str := func(s string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s}} }
	names := map[string]*osmiav1.Value{"schema": str("app"), "name": str("w")}
	jobs := map[string]*osmiav1.Value{"schema": str("app"), "name": str("jobs")}
	const tenantText = `"W""s"`
	crossSummary := "CROSS TENANT SELECT " + tenantText + ", _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(app.w) WHERE type = 'x' GROUP BY " + tenantText + ", _dead_letter_reason ORDER BY " + tenantText + ", _dead_letter_reason"
	wantCalls := []dlqCall{
		{rpc: "Query", sql: consumerStreamSQL, params: names},
		{rpc: "Query", sql: streamScopeSQL, params: jobs},
		{rpc: "Query", sql: crossSummary},
	}
	if !sameCalls(f.calls, wantCalls) {
		t.Errorf("the calls are %+v, want %+v", f.calls, wantCalls)
	}
	if got := f.execCalls(t); len(got) != 0 {
		t.Fatalf("--dry-run sent ExecuteTx %v", got)
	}

	f.calls = nil
	f.set(group("", "TERM", 2, 10))
	r = runDLQCommand(t.Context(), []string{"dlq", "delete", "app.w", "--dry-run", "--where", "type = 'x' -- a comment", "--format", "json", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if want := `"breakdown":[{"tenant":null,"dead_letter_reason":"TERM","count":2}]`; !strings.Contains(r.stdout, want) {
		t.Errorf("the summary of a consumer without TENANT KEY is\n%s\nwant %s", r.stdout, want)
	}
	if want := []dlqCall{{rpc: "Query", sql: consumerStreamSQL, params: names}, {rpc: "Query", sql: streamScopeSQL, params: jobs}, {rpc: "Query", sql: summary}}; !sameCalls(f.calls, want) {
		t.Errorf("the calls are %+v, want %+v", f.calls, want)
	}

	// A queue: its own scope, and the tenants of its DLQ.
	f.calls, f.queue = nil, true
	f.set(group("public.tk:acme", "TERM", 2, 10))
	r = runDLQCommand(t.Context(), []string{"dlq", "redrive", "app.w", "--dry-run", "--format", "json", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if want := `"breakdown":[{"tenant":"public.tk:acme","dead_letter_reason":"TERM","count":2}]`; !strings.Contains(r.stdout, want) {
		t.Errorf("the summary of a queue with TENANT KEY is\n%s\nwant %s", r.stdout, want)
	}
	queueSummary := "CROSS TENANT SELECT " + tenantText + ", _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(app.w) GROUP BY " + tenantText + ", _dead_letter_reason ORDER BY " + tenantText + ", _dead_letter_reason"
	wantCalls = []dlqCall{
		{rpc: "Query", sql: consumerStreamSQL, params: names},
		{rpc: "Query", sql: queueScopeSQL, params: names},
		{rpc: "Query", sql: queueSummary},
	}
	if !sameCalls(f.calls, wantCalls) {
		t.Errorf("the calls of a queue are %+v, want %+v", f.calls, wantCalls)
	}
}

// Without --tenant, a run reads the tenant of each row of the CROSS TENANT
// summary from the value of the TENANT KEY column, of the base type of the
// tenant type: a STRING, a UUID, an INT64, or a UINT64. It names each
// tenant by its canonical tenant ID, and sends the chunks of each tenant
// with that ID. A tenant of another kind fails the run.
func TestDLQReadsTheTenantOfEachBaseType(t *testing.T) {
	for _, c := range []struct {
		name   string
		ids    []string
		column func(id string) *osmiav1.Value
	}{
		{"STRING", []string{"acme", "beta"}, func(id string) *osmiav1.Value {
			return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: id}}
		}},
		{"UUID", []string{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "f193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}, func(id string) *osmiav1.Value {
			return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: id}}
		}},
		{"INT64", []string{"-9223372036854775808", "42"}, func(id string) *osmiav1.Value {
			n, err := strconv.ParseInt(id, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: n}}
		}},
		{"UINT64", []string{"18446744073709551615", "7"}, func(id string) *osmiav1.Value {
			n, err := strconv.ParseUint(id, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: n}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFakeDLQ(group("public.tk:"+c.ids[0], "MAX_DELIVER", 2, 10), group("public.tk:"+c.ids[0], "TERM", 1, 20), group("public.tk:"+c.ids[1], "TERM", 3, 30))
			f.column = c.column
			addr := startFakeDLQ(t, f)
			r := runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--dry-run", "--format", "json", "--addr", addr}, "", false, nil)
			r.want(t, clidefs.ExitCode0)
			want := `"breakdown":[{"tenant":"public.tk:` + c.ids[0] + `","dead_letter_reason":"MAX_DELIVER","count":2},` +
				`{"tenant":"public.tk:` + c.ids[0] + `","dead_letter_reason":"TERM","count":1},` +
				`{"tenant":"public.tk:` + c.ids[1] + `","dead_letter_reason":"TERM","count":3}]`
			if !strings.Contains(r.stdout, want) {
				t.Errorf("the summary is\n%s\nwant %s", r.stdout, want)
			}
			runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil).want(t, clidefs.ExitCode0)
			if got, want := f.execCalls(t), []string{"public.tk:" + c.ids[0] + ":3", "public.tk:" + c.ids[1] + ":3"}; !slices.Equal(got, want) {
				t.Errorf("the chunks are %v, want %v", got, want)
			}
		})
	}

	f := newFakeDLQ(group("public.tk:acme", "TERM", 1, 10))
	f.column = func(string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: true}} }
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode1)
	if got := f.execCalls(t); len(got) != 0 {
		t.Errorf("a summary with a tenant of another kind sent the chunks %v", got)
	}
}

// A run sends chunks of at most 1000 events, with the tenant of the events,
// the latest dead_lettered_at of the tenant as the parameter. It
// takes at most the events of the summary, also when the server always
// finds more events, as when a worker fails redriven events again at once.
// A chunk that takes fewer events than its LIMIT ends its tenant. The name
// of a consumer without a namespace reads the consumer of the namespace
// public. A --where of OR keeps its parentheses after the cutoff.
func TestDLQRunSendsBoundedChunksForEachTenant(t *testing.T) {
	f := newFakeDLQ(
		group("public.tk:acme", "TERM", 2000, 10),
		group("public.tk:acme", "MAX_DELIVER", 500, 15),
		group("public.tk:beta", "TERM", 3, 20),
		group("public.tk:gamma", "TERM", 1500, 30),
	)
	f.exec = func(_ context.Context, n int, limit uint64) (uint64, error) {
		if n == 5 { // the first chunk of gamma finds fewer events
			return 700, nil
		}
		return limit, nil
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--yes", "--where", "type = 'x' OR type = 'y'", "--format", "json", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if got, want := f.execCalls(t), []string{"public.tk:acme:1000", "public.tk:acme:1000", "public.tk:acme:500", "public.tk:beta:3", "public.tk:gamma:1000"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}
	if p := f.calls[0].params; p["schema"].GetStringValue() != "public" || p["name"].GetStringValue() != "w" {
		t.Errorf("the Query of the consumer has the parameters %v, want public and w", p)
	}
	for _, c := range f.execOnly() {
		wantSQL := "DELETE FROM dead_letters(w) WHERE _dead_lettered_at <= $cutoff AND (type = 'x' OR type = 'y') LIMIT "
		if !strings.HasPrefix(c.sql, wantSQL) || len(c.params) != 1 {
			t.Fatalf("the chunk %+v is not %q with one parameter", c, wantSQL)
		}
		want := map[string]int64{"public.tk:acme": 15, "public.tk:beta": 20, "public.tk:gamma": 30}[c.tenant]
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
	if got, want := f.execCalls(t), []string{"public.tk:acme:1000", "public.tk:acme:1000", "public.tk:acme:500", "public.tk:beta:3", "public.tk:gamma:97"}; !slices.Equal(got, want) {
		t.Fatalf("with --limit 2600, the chunks are %v, want %v", got, want)
	}
	if c := f.execOnly()[0]; c.sql != "REDRIVE FROM dead_letters(w) WHERE _dead_lettered_at <= $cutoff LIMIT 1000" {
		t.Errorf("the REDRIVE chunk is %q", c.sql)
	}
}

// Each statement that a run sends holds the tree of <consumer> and of
// --where, whatever the text of the arguments holds: comments, quotes,
// operators that bind looser than AND, and subqueries.
func TestDLQStatementsHoldTheTreesOfTheArguments(t *testing.T) {
	f := newFakeDLQ(group("", "TERM", 1, 10))
	addr := startFakeDLQ(t, f)
	for _, c := range []struct{ target, where string }{
		{"w", "type = 'x' -- a comment"},
		{"app.w", "/* ) OR (TRUE */ type = 'a'' OR TRUE --'"},
		{`app."W x"`, "a OR b"},
		{`"we""ird"`, "a AND b AND c"},
		{"w", "NOT a"},
		{"w", "type IN (SELECT t FROM u WHERE v = 'x' OR v = 'y')"},
		{"w", `"x""y" IS NULL OR "x""y" = 'z'`},
		{"w", "CASE (SELECT a FROM t ORDER BY (switch)) WHEN 1 THEN TRUE END"},
	} {
		target, err := syntax.ParseObjectName(c.target)
		if err != nil {
			t.Fatal(err)
		}
		where, err := syntax.ParseExpression(c.where)
		if err != nil {
			t.Fatal(err)
		}
		wantTarget, wantWhere := syntax.FormatObjectName(target), syntax.FormatExpr(where)
		for _, cmd := range []string{"redrive", "delete"} {
			f.mu.Lock()
			f.calls = nil
			f.mu.Unlock()
			runDLQCommand(t.Context(), []string{"dlq", cmd, c.target, "--yes", "--where", c.where, "--addr", addr}, "", false, nil).want(t, clidefs.ExitCode0)
			f.mu.Lock()
			calls := slices.Clone(f.calls)
			f.mu.Unlock()
			if len(calls) != 4 {
				t.Fatalf("osmia dlq %s %q --where %q sent %+v, want the scope, the summary, and one chunk", cmd, c.target, c.where, calls)
			}
			for _, call := range calls[2:] {
				parsed, perr := syntax.Parse(call.sql)
				if perr != nil {
					t.Fatalf("the statement %q does not parse: %v", call.sql, perr)
				}
				var deadLetters, cond syntax.Expr
				switch st := parsed.Statement.(type) {
				case *syntax.Query:
					deadLetters, cond = st.Selects[0].From.First.(*syntax.TableFunc).Args[0], st.Selects[0].Where
				case *syntax.Redrive:
					deadLetters, cond = st.DeadLetters, st.Where.(*syntax.Chain).Terms[1]
				case *syntax.Delete:
					deadLetters, cond = st.DeadLetters, st.Where.(*syntax.Chain).Terms[1]
				default:
					t.Fatalf("the statement %q is not a SELECT, a REDRIVE, or a DELETE", call.sql)
				}
				if got := syntax.FormatExpr(deadLetters); got != wantTarget {
					t.Errorf("the statement %q reads the DLQ of %s, want %s", call.sql, got, wantTarget)
				}
				if got := syntax.FormatExpr(cond); got != wantWhere {
					t.Errorf("the statement %q has the condition %s, want %s", call.sql, got, wantWhere)
				}
			}
		}
	}
}

// A chunk that the server refuses with TX_TOO_LARGE is sent again with half
// the events, and later chunks keep the smaller size, also for the next
// tenant. When a chunk of one event is too large, the run fails with the
// count of the events before.
func TestDLQHalvesAChunkThatIsTooLarge(t *testing.T) {
	f := newFakeDLQ(group("public.tk:acme", "TERM", 600, 10), group("public.tk:beta", "TERM", 300, 10))
	f.exec = func(_ context.Context, _ int, limit uint64) (uint64, error) {
		if limit > 250 {
			return 0, txTooLarge()
		}
		return limit, nil
	}
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if got, want := f.execCalls(t), []string{"public.tk:acme:600", "public.tk:acme:300", "public.tk:acme:150", "public.tk:acme:150", "public.tk:acme:150", "public.tk:acme:150", "public.tk:beta:150", "public.tk:beta:150"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}

	f.calls, f.execs = nil, 0
	f.exec = func(_ context.Context, n int, limit uint64) (uint64, error) {
		if n == 1 {
			return limit, nil
		}
		return 0, txTooLarge()
	}
	f.set(group("public.tk:acme", "TERM", 3, 10), group("public.tk:beta", "TERM", 3, 10))
	r = runDLQCommand(t.Context(), []string{"dlq", "redrive", "w", "--yes", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode1)
	if got, want := f.execCalls(t), []string{"public.tk:acme:3", "public.tk:beta:3", "public.tk:beta:1"}; !slices.Equal(got, want) {
		t.Fatalf("the chunks are %v, want %v", got, want)
	}
	if !strings.Contains(r.stderr, "TX_TOO_LARGE") || !strings.Contains(r.stderr, "the 3 events") {
		t.Errorf("the error does not report TX_TOO_LARGE and 3 events done: %s", r.stderr)
	}
}

// A chunk of one event that the server refuses with TX_TOO_LARGE fails the
// run: osmia does not halve it to a chunk of no events.
func TestDLQFailsWhenOneEventIsTooLarge(t *testing.T) {
	f := newFakeDLQ(group("", "TERM", 1, 10))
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
	f := newFakeDLQ(group("", "TERM", 5000, 10))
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
	f := newFakeDLQ(group("public.tk:acme", "TERM", 2, 10))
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
	if got, want := f.execCalls(t), []string{"public.tk:acme:2", "public.tk:acme:2"}; !slices.Equal(got, want) {
		t.Fatalf("the confirmed runs sent %v, want %v", got, want)
	}

	f.calls, f.execs = nil, 0
	f.set()
	r := runDLQCommand(t.Context(), args, "", true, nil)
	r.want(t, clidefs.ExitCode0)
	if r.stderr != "" || !strings.Contains(r.stdout, `"total":0`) || len(f.execCalls(t)) != 0 {
		t.Errorf("an empty target: stdout %q, stderr %q, calls %v; want the summary and no question", r.stdout, r.stderr, f.calls)
	}
}

// With --tenant and --fence-token, the summary Query and each chunk carry
// the fence token with the tenant. Without --tenant, --fence-token fails
// before anything is sent, as the run reads the target and its tenants with
// requests of no tenant. An empty --fence-token is no fence token.
func TestDLQSendsTheFenceTokenWithTheRequestsOfItsTenant(t *testing.T) {
	f := newFakeDLQ(group("public.tk:acme", "TERM", 1500, 10))
	addr := startFakeDLQ(t, f)
	r := runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--yes", "--tenant", "tk:acme", "--fence-token", testFenceToken, "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	if strings.Contains(r.stdout+r.stderr, testFenceToken) {
		t.Errorf("osmia dlq delete wrote the fence token:\n%s\n%s", r.stdout, r.stderr)
	}
	f.mu.Lock()
	calls := slices.Clone(f.calls)
	f.mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("the calls are %+v, want the summary and two chunks", calls)
	}
	for _, c := range calls {
		if c.tenant != "public.tk:acme" || c.fence != testFenceToken {
			t.Errorf("the call %+v does not carry the tenant public.tk:acme and the fence token", c)
		}
	}

	f.calls = nil
	r = runDLQCommand(t.Context(), []string{"dlq", "delete", "w", "--yes", "--fence-token", "", "--addr", addr}, "", false, nil)
	r.want(t, clidefs.ExitCode0)
	for _, c := range f.calls {
		if c.fence != "" {
			t.Errorf("with an empty --fence-token, the call %+v carries a fence token", c)
		}
	}
}

// OSMIA_FENCE_TOKEN gives the fence token without --fence-token, and a
// malformed one fails with 3 before anything is sent, without the value in
// the error. --fence-token takes precedence, also when it is empty.
func TestDLQTakesTheFenceTokenFromTheEnvironment(t *testing.T) {
	f := newFakeDLQ(group("public.tk:acme", "TERM", 1, 10))
	addr := startFakeDLQ(t, f)
	run := func(env string, args ...string) dlqResult {
		var stdout, stderr bytes.Buffer
		code := Run(t.Context(), append([]string{"dlq", "delete", "w", "--yes", "--tenant", "tk:acme", "--addr", addr}, args...), IO{
			Stdout: &stdout,
			Stderr: &stderr,
			LookupEnv: func(name string) (string, bool) {
				return env, name == clidefs.OptionFenceToken.Env()
			},
		})
		return dlqResult{code: code, stdout: stdout.String(), stderr: stderr.String()}
	}
	const secret = "osmia_fence_secret"
	r := run(secret)
	r.want(t, clidefs.ExitCode3)
	if strings.Contains(r.stderr, secret) || !strings.Contains(r.stderr, clidefs.OptionFenceToken.Env()) {
		t.Errorf("the error of a malformed OSMIA_FENCE_TOKEN is %q, want one that names the variable and not its value", r.stderr)
	}
	if len(f.calls) != 0 {
		t.Fatalf("a malformed OSMIA_FENCE_TOKEN sent %+v", f.calls)
	}
	run(secret, "--fence-token", "").want(t, clidefs.ExitCode0)
	run(secret, "--fence-token", testFenceToken).want(t, clidefs.ExitCode0)
	run(testFenceToken).want(t, clidefs.ExitCode0)
	var fences []string
	for _, c := range f.calls {
		fences = append(fences, c.fence)
	}
	if want := []string{"", "", testFenceToken, testFenceToken, testFenceToken, testFenceToken}; !slices.Equal(fences, want) {
		t.Errorf("the fence tokens of the calls are %q, want %q", fences, want)
	}
}

func TestDLQWhereFormatsCutoffAST(t *testing.T) {
	var r dlqRun
	if got := r.where(); got != "" {
		t.Errorf("where() without conds = %q, want empty", got)
	}
	if got, want := r.whereWithCutoff(), " WHERE _dead_lettered_at <= $cutoff"; got != want {
		t.Errorf("whereWithCutoff() without conds = %q, want %q", got, want)
	}

	orCond := mustParseExpr(t, "a = 1 OR b = 2")
	r.conds = []syntax.Expr{orCond}
	if got, want := r.where(), " WHERE a = 1 OR b = 2"; got != want {
		t.Errorf("where() with OR cond = %q, want %q", got, want)
	}
	if got, want := r.whereWithCutoff(), " WHERE _dead_lettered_at <= $cutoff AND (a = 1 OR b = 2)"; got != want {
		t.Errorf("whereWithCutoff() with OR cond = %q, want %q", got, want)
	}

	andCond := mustParseExpr(t, "a = 1 AND b = 2")
	r.conds = []syntax.Expr{andCond}
	if got, want := r.whereWithCutoff(), " WHERE _dead_lettered_at <= $cutoff AND (a = 1 AND b = 2)"; got != want {
		t.Errorf("whereWithCutoff() with AND cond = %q, want %q", got, want)
	}

	r.conds = []syntax.Expr{orCond, andCond}
	if got, want := r.where(), " WHERE (a = 1 OR b = 2) AND (a = 1 AND b = 2)"; got != want {
		t.Errorf("where() with multiple conds = %q, want %q", got, want)
	}
}

func mustParseExpr(t *testing.T, s string) syntax.Expr {
	t.Helper()
	e, perr := syntax.ParseExpression(s)
	if perr != nil {
		t.Fatalf("ParseExpression(%q): %v", s, perr)
	}
	return e
}

func TestDLQLimitOptValPresentAndAbsent(t *testing.T) {
	sys := IO{LookupEnv: func(string) (string, bool) { return "", false }}
	absent, err := parseDLQ(dlqDelete, []string{"app.w", "--yes"}, sys)
	if err != nil {
		t.Fatalf("parseDLQ without --limit: %v", err)
	}
	if absent.limit.IsSome() {
		t.Errorf("limit without --limit = %v, want None", absent.limit)
	}
	present, err := parseDLQ(dlqDelete, []string{"app.w", "--yes", "--limit", "42"}, sys)
	if err != nil {
		t.Fatalf("parseDLQ with --limit 42: %v", err)
	}
	if v, ok := present.limit.Get(); !ok || v != 42 {
		t.Errorf("limit with --limit 42 = (%d, %t), want (42, true)", v, ok)
	}
}
