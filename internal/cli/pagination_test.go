package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type queryCall struct {
	sql       string
	tenant    string
	pageSize  uint32
	pageToken string
}

type stepCall struct {
	sql       string
	pageSize  uint32
	pageToken string
}

type pagedPage struct {
	cols   []*osmiav1.Column
	frames [][]*osmiav1.Row // if set, sent as multiple QueryResponse frames
	rows   []*osmiav1.Row
	next   string
	prev   string
	err    error
}

type mockPagedDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	mu            sync.Mutex
	queryCalls    []queryCall
	execCalls     []stepCall
	txBeginTenant []string
	txStepCalls   []stepCall
	txCommits     int
	txRollbacks   int

	activeQueries   atomic.Int32
	maxActiveQuery  atomic.Int32
	onQueryComplete func(callNum int)

	queryHandler func(req *osmiav1.QueryRequest) pagedPage
	txHandler    func(step *osmiav1.SqlStep) (pagedPage, bool) // bool=isCount
	execHandler  func(step *osmiav1.SqlStep) error
}

func (m *mockPagedDB) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	cur := m.activeQueries.Add(1)
	for {
		prev := m.maxActiveQuery.Load()
		if cur <= prev || m.maxActiveQuery.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer func() {
		m.activeQueries.Add(-1)
		if m.onQueryComplete != nil {
			m.mu.Lock()
			n := len(m.queryCalls)
			m.mu.Unlock()
			m.onQueryComplete(n)
		}
	}()

	m.mu.Lock()
	m.queryCalls = append(m.queryCalls, queryCall{
		sql:       strings.TrimSpace(req.GetSql()),
		tenant:    req.GetTenant().GetId(),
		pageSize:  req.GetPageSize(),
		pageToken: req.GetPageToken(),
	})
	handler := m.queryHandler
	m.mu.Unlock()

	p := handler(req)
	if p.err != nil {
		return p.err
	}
	if len(p.frames) > 0 {
		for i, rows := range p.frames {
			resp := &osmiav1.QueryResponse{Rows: rows}
			if i == 0 {
				resp.Columns = p.cols
			}
			if i == len(p.frames)-1 {
				resp.NextPageToken = p.next
				resp.PrevPageToken = p.prev
			}
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
		return nil
	}
	return stream.Send(&osmiav1.QueryResponse{
		Columns:       p.cols,
		Rows:          p.rows,
		NextPageToken: p.next,
		PrevPageToken: p.prev,
	})
}

func (m *mockPagedDB) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	m.mu.Lock()
	for _, st := range req.GetSteps() {
		m.execCalls = append(m.execCalls, stepCall{
			sql:       strings.TrimSpace(st.GetSql()),
			pageSize:  st.GetPageSize(),
			pageToken: st.GetPageToken(),
		})
	}
	handler := m.execHandler
	m.mu.Unlock()

	if handler != nil {
		for _, st := range req.GetSteps() {
			if err := handler(st); err != nil {
				return nil, err
			}
		}
	}
	results := make([]*osmiav1.StepResult, len(req.GetSteps()))
	for i := range results {
		results[i] = &osmiav1.StepResult{MatchedCount: 1, ChangedCount: 1}
	}
	return &osmiav1.ExecuteTxResponse{Results: results}, nil
}

func (m *mockPagedDB) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	for {
		msg, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch a := msg.GetAction().(type) {
		case *osmiav1.TransactionRequest_Begin:
			m.mu.Lock()
			m.txBeginTenant = append(m.txBeginTenant, a.Begin.GetTenant().GetId())
			m.mu.Unlock()
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Execute:
			st := a.Execute
			m.mu.Lock()
			m.txStepCalls = append(m.txStepCalls, stepCall{
				sql:       strings.TrimSpace(st.GetSql()),
				pageSize:  st.GetPageSize(),
				pageToken: st.GetPageToken(),
			})
			handler := m.txHandler
			m.mu.Unlock()

			if handler == nil {
				if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: &osmiav1.StepResult{MatchedCount: 1, ChangedCount: 1}}}); err != nil {
					return err
				}
				continue
			}
			p, isCount := handler(st)
			if p.err != nil {
				return p.err
			}
			step := &osmiav1.StepResult{}
			if isCount {
				step.MatchedCount = 1
				step.ChangedCount = 1
			} else {
				step.MatchedCount = uint64(len(p.rows))
				step.Rows = &osmiav1.ResultSet{Columns: p.cols, Rows: p.rows}
				step.NextPageToken = p.next
				step.PrevPageToken = p.prev
			}
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: step}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Commit:
			m.mu.Lock()
			m.txCommits++
			m.mu.Unlock()
			return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: &osmiav1.CommitTxResult{}}})
		case *osmiav1.TransactionRequest_Rollback:
			m.mu.Lock()
			m.txRollbacks++
			m.mu.Unlock()
			return nil
		}
	}
}

func startMockPagedServer(t *testing.T, db *mockPagedDB) string {
	t.Helper()
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, db)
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

func reasonErr(code connect.Code, r reasons.Error, msg string) error {
	ce := connect.NewError(code, msg)
	if det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: r.Reason()}); err == nil {
		ce = ce.WithDetail(det)
	}
	return ce
}

func idCols() []*osmiav1.Column {
	return []*osmiav1.Column{{Name: "id", Type: "INT64"}}
}

func idRow(id int64) *osmiav1.Row {
	return &osmiav1.Row{Values: []*osmiav1.Value{int64Value(id)}}
}

func noEnv(string) (string, bool) { return "", false }

func TestSQLHelpShowsPaginationFlags(t *testing.T) {
	for _, flag := range []string{"--help", "-h"} {
		t.Run(flag, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), []string{"sql", flag}, IO{
				Stdin:  strings.NewReader(""),
				Stdout: &stdout,
				Stderr: &stderr,
				// Unimplemented env vars must not block --help.
				LookupEnv: func(k string) (string, bool) {
					if k == "OSMIA_TOKEN" {
						return "secret", true
					}
					return "", false
				},
			})
			if code != clidefs.ExitCode0 {
				t.Fatalf("osmia sql %s exited with %d, want 0 (stderr=%q)", flag, code.Code(), stderr.String())
			}
			if stderr.Len() != 0 {
				t.Errorf("osmia sql %s wrote stderr %q, want empty", flag, stderr.String())
			}
			out := stdout.String()
			for _, want := range []string{"-c", "-f", "--page-size", "--page-token", "-p, --param", "--addr", "--tenant", "--format"} {
				if !strings.Contains(out, want) {
					t.Errorf("osmia sql %s output missing %q:\n%s", flag, want, out)
				}
			}
		})
	}

	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--help=true"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	})
	if code != clidefs.ExitCode3 {
		t.Fatalf("osmia sql --help=true exited with %d, want 3", code.Code())
	}
}

func TestSQLPaginationFlagValidationExitCode3(t *testing.T) {
	const secretToken = "SECRET_PAGE_TOKEN_DO_NOT_LEAK"

	db := &mockPagedDB{
		queryHandler: func(*osmiav1.QueryRequest) pagedPage {
			return pagedPage{cols: idCols()}
		},
	}
	addr := startMockPagedServer(t, db)

	tests := []struct {
		name          string
		args          []string
		stdin         string
		stdinTerminal bool
		files         map[string]string
	}{
		{name: "page-size zero", args: []string{"--page-size", "0", "-c", "SELECT 1"}},
		{name: "page-size negative", args: []string{"--page-size", "-1", "-c", "SELECT 1"}},
		{name: "page-size non-numeric", args: []string{"--page-size", "abc", "-c", "SELECT 1"}},
		{name: "page-size empty", args: []string{"--page-size=", "-c", "SELECT 1"}},
		{name: "page-size float", args: []string{"--page-size", "1.5", "-c", "SELECT 1"}},
		{name: "page-size plus sign", args: []string{"--page-size", "+2", "-c", "SELECT 1"}},
		{name: "page-size above max uint32", args: []string{"--page-size", strconv.FormatUint(uint64(math.MaxUint32)+1, 10), "-c", "SELECT 1"}},
		{name: "page-size huge overflow", args: []string{"--page-size", "99999999999999999999999", "-c", "SELECT 1"}},
		{name: "page-size missing value", args: []string{"--page-size"}},
		{name: "page-size duplicate", args: []string{"--page-size", "2", "--page-size", "3", "-c", "SELECT 1"}},
		{name: "page-token without page-size", args: []string{"--page-token", secretToken, "-c", "SELECT 1"}},
		{name: "page-token missing value", args: []string{"--page-size", "2", "--page-token"}},
		{name: "page-token duplicate", args: []string{"--page-size", "2", "--page-token", secretToken, "--page-token", "other", "-c", "SELECT 1"}},
		{name: "page-token in interactive mode", args: []string{"--page-size", "2", "--page-token", secretToken}, stdinTerminal: true},
		{name: "page-token with -c 0 statements", args: []string{"--page-size", "2", "--page-token", secretToken, "-c", "  ; -- only comment"}},
		{name: "page-token with -c 2 statements", args: []string{"--page-size", "2", "--page-token", secretToken, "-c", "SELECT 1; SELECT 2"}},
		{name: "page-token with -f 0 statements", args: []string{"--page-size", "2", "--page-token", secretToken, "-f", "empty.sql"}, files: map[string]string{"empty.sql": ""}},
		{name: "page-token with -f 2 statements", args: []string{"--page-size", "2", "--page-token", secretToken, "-f", "two.sql"}, files: map[string]string{"two.sql": "SELECT 1; SELECT 2;"}},
		{name: "page-token with stdin 0 statements", args: []string{"--page-size", "2", "--page-token", secretToken}, stdin: "  "},
		{name: "page-token with stdin 2 statements", args: []string{"--page-size", "2", "--page-token", secretToken}, stdin: "SELECT 1; SELECT 2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append([]string{"sql", "--addr", addr}, tt.args...)
			code := Run(t.Context(), args, IO{
				Stdin:         strings.NewReader(tt.stdin),
				Stdout:        &stdout,
				Stderr:        &stderr,
				StdinTerminal: tt.stdinTerminal,
				LookupEnv:     noEnv,
				ReadFile: func(p string) ([]byte, error) {
					if data, ok := tt.files[p]; ok {
						return []byte(data), nil
					}
					return nil, errors.New("file not found")
				},
			})
			if code != clidefs.ExitCode3 {
				t.Fatalf("exited with %d, want 3 (stdout=%q stderr=%q)", code.Code(), stdout.String(), stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("wrote stdout %q on exit 3", stdout.String())
			}
			if stderr.Len() == 0 {
				t.Error("wrote empty stderr on exit 3")
			}
			if strings.Contains(stderr.String(), secretToken) || strings.Contains(stdout.String(), secretToken) {
				t.Errorf("raw page token leaked in output: stdout=%q stderr=%q", stdout.String(), stderr.String())
			}
		})
	}

	db.mu.Lock()
	totalRPCs := len(db.queryCalls) + len(db.execCalls) + len(db.txStepCalls)
	db.mu.Unlock()
	if totalRPCs != 0 {
		t.Fatalf("validation failures sent %d RPCs, want 0", totalRPCs)
	}

	// Boundary value math.MaxUint32 is valid and reaches the server.
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "--page-size", strconv.FormatUint(math.MaxUint32, 10), "-c", "SELECT id FROM t ORDER BY id"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("max uint32 page-size exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	db.mu.Lock()
	if len(db.queryCalls) != 1 || db.queryCalls[0].pageSize != math.MaxUint32 {
		t.Errorf("queryCalls = %+v, want 1 call with pageSize=%d", db.queryCalls, uint32(math.MaxUint32))
	}
	db.mu.Unlock()
}

func TestSQLNonInteractiveMultiPageQueryAndTxLoops(t *testing.T) {
	// Test both Query outside BEGIN (multi-statement script + multi-frame page + tenant preservation)
	// and SqlStep inside BEGIN ... COMMIT.
	var stdoutAtQuery2 string
	var stdout bytes.Buffer

	db := &mockPagedDB{
		queryHandler: func(req *osmiav1.QueryRequest) pagedPage {
			if strings.HasPrefix(strings.TrimSpace(req.GetSql()), "EXPLAIN ") {
				return pagedPage{
					cols: []*osmiav1.Column{{Name: "plan", Type: "STRING"}},
					rows: []*osmiav1.Row{{Values: []*osmiav1.Value{stringValue("scan")}}},
				}
			}
			switch req.GetPageToken() {
			case "":
				// Multi-frame first page.
				return pagedPage{
					cols:   idCols(),
					frames: [][]*osmiav1.Row{{idRow(1)}, {idRow(2)}},
					next:   "tok2",
				}
			case "tok2":
				stdoutAtQuery2 = stdout.String()
				return pagedPage{
					cols: idCols(),
					rows: []*osmiav1.Row{idRow(3)},
					next: "",
					prev: "prev2",
				}
			default:
				return pagedPage{err: reasonErr(connect.CodeInvalidArgument, reasons.InvalidValue, "the page_token is not valid")}
			}
		},
		txHandler: func(st *osmiav1.SqlStep) (pagedPage, bool) {
			if strings.HasPrefix(strings.TrimSpace(st.GetSql()), "INSERT") {
				return pagedPage{}, true
			}
			switch st.GetPageToken() {
			case "":
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(10), idRow(11)}, next: "tx2"}, false
			case "tx2":
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(12)}, next: "", prev: "txprev2"}, false
			default:
				return pagedPage{err: reasonErr(connect.CodeInvalidArgument, reasons.InvalidValue, "the page_token is not valid")}, false
			}
		},
	}
	addr := startMockPagedServer(t, db)

	script := strings.Join([]string{
		"INSERT INTO t (id) VALUES (1)",
		"SELECT id FROM t ORDER BY id",
		"EXPLAIN SELECT id FROM t ORDER BY id",
		"EXPLAIN INSERT INTO t (id) VALUES (2)",
		"BEGIN",
		"INSERT INTO t (id) VALUES (10)",
		"SELECT id FROM t ORDER BY id",
		"COMMIT",
	}, "; ")

	var stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "--tenant", "tk:tenant_a", "--format", "table", "--page-size", "2", "-c", script}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}

	// Streamed page-by-page: page 1 table must already be flushed to stdout before page 2 RPC begins,
	// and never more than 1 Query stream open at a time.
	if !strings.Contains(stdoutAtQuery2, "(2 rows)") {
		t.Errorf("page 1 table was not flushed before page 2 RPC started:\n%s", stdoutAtQuery2)
	}
	if got := db.maxActiveQuery.Load(); got != 1 {
		t.Errorf("max concurrent Query streams = %d, want 1", got)
	}

	// Verify exact RPC page_size / page_token / tenant routing.
	wantExec := []stepCall{
		{sql: "INSERT INTO t (id) VALUES (1)", pageSize: 0},
	}
	if !slices.Equal(db.execCalls, wantExec) {
		t.Errorf("execCalls = %+v, want %+v", db.execCalls, wantExec)
	}
	wantQuery := []queryCall{
		{sql: "SELECT id FROM t ORDER BY id", tenant: "tenant_a", pageSize: 2, pageToken: ""},
		{sql: "SELECT id FROM t ORDER BY id", tenant: "tenant_a", pageSize: 2, pageToken: "tok2"},
		{sql: "EXPLAIN SELECT id FROM t ORDER BY id", tenant: "tenant_a", pageSize: 2, pageToken: ""},
		{sql: "EXPLAIN INSERT INTO t (id) VALUES (2)", tenant: "tenant_a", pageSize: 0, pageToken: ""},
	}
	if !slices.Equal(db.queryCalls, wantQuery) {
		t.Errorf("queryCalls = %+v, want %+v", db.queryCalls, wantQuery)
	}
	if !slices.Equal(db.txBeginTenant, []string{"tenant_a"}) || db.txCommits != 1 {
		t.Errorf("txBeginTenant=%v txCommits=%d, want [tenant_a] and 1", db.txBeginTenant, db.txCommits)
	}
	wantTxSteps := []stepCall{
		{sql: "INSERT INTO t (id) VALUES (10)", pageSize: 0},
		{sql: "SELECT id FROM t ORDER BY id", pageSize: 2, pageToken: ""},
		{sql: "SELECT id FROM t ORDER BY id", pageSize: 2, pageToken: "tx2"},
	}
	if !slices.Equal(db.txStepCalls, wantTxSteps) {
		t.Errorf("txStepCalls = %+v, want %+v", db.txStepCalls, wantTxSteps)
	}
}

func TestSQLNonInteractiveZeroRowCutoffFormatting(t *testing.T) {
	cases := []struct {
		name      string
		pages     map[string]pagedPage
		wantJSON  string
		wantTable string
	}{
		{
			name: "0-row scan cutoff page followed by matching row",
			pages: map[string]pagedPage{
				"":             {cols: idCols(), rows: nil, next: "after_cutoff"},
				"after_cutoff": {cols: idCols(), rows: []*osmiav1.Row{idRow(5)}, next: ""},
			},
			wantJSON:  "{\"id\":5}\n",
			wantTable: "id\n--\n5\n(1 row)\n",
		},
		{
			name: "0-row scan cutoff followed by empty final page",
			pages: map[string]pagedPage{
				"":   {cols: idCols(), rows: nil, next: "p2"},
				"p2": {cols: idCols(), rows: nil, next: ""},
			},
			wantJSON:  "",
			wantTable: "id\n--\n(0 rows)\n",
		},
		{
			name: "matching page followed by 0-row lookahead-miss final page",
			pages: map[string]pagedPage{
				"":   {cols: idCols(), rows: []*osmiav1.Row{idRow(1), idRow(2)}, next: "p2"},
				"p2": {cols: idCols(), rows: nil, next: ""},
			},
			wantJSON:  "{\"id\":1}\n{\"id\":2}\n",
			wantTable: "id\n--\n1\n2\n(2 rows)\n",
		},
	}

	for _, tc := range cases {
		for _, format := range []string{formatJSON, formatTable} {
			t.Run(tc.name+"/"+format, func(t *testing.T) {
				db := &mockPagedDB{
					queryHandler: func(req *osmiav1.QueryRequest) pagedPage {
						return tc.pages[req.GetPageToken()]
					},
				}
				addr := startMockPagedServer(t, db)
				var stdout, stderr bytes.Buffer
				code := Run(t.Context(), []string{"sql", "--addr", addr, "--format", format, "--page-size", "10", "-c", "SELECT id FROM bigt WHERE keep = TRUE ORDER BY id"}, IO{
					Stdin:     strings.NewReader(""),
					Stdout:    &stdout,
					Stderr:    &stderr,
					LookupEnv: noEnv,
				})
				if code != clidefs.ExitCode0 {
					t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
				}
				want := tc.wantJSON
				if format == formatTable {
					want = tc.wantTable
				}
				if stdout.String() != want {
					t.Errorf("stdout =\n%q\nwant:\n%q", stdout.String(), want)
				}
			})
		}
	}
}

func TestSQLPageTokenResumeAndErrorRedaction(t *testing.T) {
	const rawTok = "OPAQUE_SECRET_TOKEN_XYZ"
	db := &mockPagedDB{
		queryHandler: func(req *osmiav1.QueryRequest) pagedPage {
			switch req.GetPageToken() {
			case "resume1":
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(3)}, next: "resume2"}
			case "resume2":
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(4)}, next: ""}
			case rawTok:
				return pagedPage{err: reasonErr(connect.CodeInvalidArgument, reasons.InvalidValue, "the page_token is not valid")}
			default:
				return pagedPage{err: reasonErr(connect.CodeInvalidArgument, reasons.InvalidRequest, "unexpected token")}
			}
		},
		execHandler: func(st *osmiav1.SqlStep) error {
			if st.GetPageSize() > 0 || st.GetPageToken() != "" {
				return reasonErr(connect.CodeInvalidArgument, reasons.InvalidRequest, "pagination requires SELECT")
			}
			return nil
		},
	}
	addr := startMockPagedServer(t, db)

	// Resume from -c, -f, and non-TTY stdin.
	for _, mode := range []string{"-c", "-f", "stdin"} {
		t.Run("resume/"+mode, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := []string{"sql", "--addr", addr, "--format", "json", "--page-size", "1", "--page-token", "resume1"}
			stdin := ""
			var readFile func(string) ([]byte, error)
			switch mode {
			case "-c":
				args = append(args, "-c", "SELECT id FROM t ORDER BY id;")
			case "-f":
				args = append(args, "-f", "q.sql")
				readFile = func(string) ([]byte, error) { return []byte("SELECT id FROM t ORDER BY id;"), nil }
			case "stdin":
				stdin = "SELECT id FROM t ORDER BY id"
			}
			code := Run(t.Context(), args, IO{
				Stdin:     strings.NewReader(stdin),
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
				ReadFile:  readFile,
			})
			if code != clidefs.ExitCode0 {
				t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
			}
			if want := "{\"id\":3}\n{\"id\":4}\n"; stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
		})
	}

	// Server error with raw page_token must exit with code 1 and never leak the raw token.
	for name, sql := range map[string]string{
		"invalid token on SELECT": "SELECT id FROM t ORDER BY id",
		"token on INSERT":         "INSERT INTO t (id) VALUES (1)",
		"token on BEGIN":          "BEGIN",
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), []string{"sql", "--addr", addr, "--page-size", "2", "--page-token", rawTok, "-c", sql}, IO{
				Stdin:     strings.NewReader(""),
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
			})
			if code != clidefs.ExitCode1 {
				t.Fatalf("exited with %d, want 1 (stderr=%q)", code.Code(), stderr.String())
			}
			if strings.Contains(stderr.String(), rawTok) || strings.Contains(stdout.String(), rawTok) {
				t.Errorf("raw token leaked: stdout=%q stderr=%q", stdout.String(), stderr.String())
			}
		})
	}
}

type checkingWriter struct {
	buf     bytes.Buffer
	onWrite func(p []byte)
}

func (w *checkingWriter) Write(p []byte) (int, error) {
	if w.onWrite != nil {
		w.onWrite(p)
	}
	return w.buf.Write(p)
}

func TestSQLInteractivePagerNavigationAndImmediateStreamClose(t *testing.T) {
	db := &mockPagedDB{}
	db.queryHandler = func(req *osmiav1.QueryRequest) pagedPage {
		switch req.GetPageToken() {
		case "":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(1), idRow(2)}, next: "n1", prev: ""}
		case "n1":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(3), idRow(4)}, next: "n2", prev: "p2"}
		case "n2":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(5)}, next: "", prev: "p3"}
		case "p2":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(1), idRow(2)}, next: "n1", prev: ""}
		case "p3":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(3), idRow(4)}, next: "n2", prev: "p2"}
		default:
			return pagedPage{err: fmt.Errorf("unexpected token %q", req.GetPageToken())}
		}
	}
	db.txHandler = func(st *osmiav1.SqlStep) (pagedPage, bool) {
		switch st.GetPageToken() {
		case "":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(10)}, next: "tn1"}, false
		case "tn1":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(20)}, next: "", prev: "tp2"}, false
		case "tp2":
			return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(10)}, next: "tn1"}, false
		default:
			return pagedPage{err: reasonErr(connect.CodeResourceExhausted, reasons.SnapshotExpired, "snapshot expired")}, false
		}
	}
	addr := startMockPagedServer(t, db)

	// Every time the pager writes a prompt to stderr, assert no Query stream is still open!
	var promptCount int
	var stderr checkingWriter
	stderr.onWrite = func(p []byte) {
		if strings.Contains(string(p), "-- more ") || strings.Contains(string(p), "-- end ") {
			promptCount++
			if active := db.activeQueries.Load(); active != 0 {
				t.Errorf("active Query streams while waiting at pager prompt = %d, want 0", active)
			}
		}
	}

	// Navigation script:
	// 1. Outside BEGIN: page 1 -> invalid 'x' -> 'p' (no prev) -> Enter (page 2) -> 'n' (page 3) -> 'n' (no next) -> 'p' (page 2) -> 'p' (page 1) -> 'q'
	// 2. Non-SELECT statement runs with page_size=0
	// 3. Inside BEGIN: page 1 -> 'n' (page 2) -> 'p' (page 1) -> 'q' -> COMMIT
	input := strings.Join([]string{
		"SELECT id FROM t ORDER BY id;",
		"x", // unknown command
		"p", // no previous page on page 1
		"",  // Enter -> page 2
		"n", // page 3
		"n", // no next page on page 3
		"p", // back to page 2
		"p", // back to page 1
		"q", // leave pager back to SQL prompt
		"INSERT INTO t (id) VALUES (99);",
		"BEGIN;",
		"SELECT id FROM t ORDER BY id;",
		"n",
		"p",
		"q",
		"COMMIT;",
	}, "\n") + "\n"

	var stdout bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "--format", "json", "--page-size", "2"}, IO{
		Stdin:         strings.NewReader(input),
		Stdout:        &stdout,
		Stderr:        &stderr,
		StdinTerminal: true,
		LookupEnv:     noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("interactive session exited with %d, want 0 (stderr=%q)", code.Code(), stderr.buf.String())
	}

	wantOut := strings.Join([]string{
		`{"id":1}`, `{"id":2}`, // page 1
		`{"id":3}`, `{"id":4}`, // page 2
		`{"id":5}`,             // page 3
		`{"id":3}`, `{"id":4}`, // back to page 2
		`{"id":1}`, `{"id":2}`, // back to page 1
		`{"matched_count":1,"changed_count":1}`, // INSERT
		`{"id":10}`,                             // tx page 1
		`{"id":20}`,                             // tx page 2
		`{"id":10}`,                             // tx back to page 1
	}, "\n") + "\n"
	if stdout.String() != wantOut {
		t.Errorf("stdout =\n%s\nwant:\n%s", stdout.String(), wantOut)
	}
	if promptCount == 0 {
		t.Error("expected pager prompts on stderr, saw 0")
	}
	if db.txCommits != 1 {
		t.Errorf("txCommits = %d, want 1", db.txCommits)
	}
	if len(db.execCalls) != 1 || db.execCalls[0].pageSize != 0 {
		t.Errorf("execCalls = %+v, want 1 INSERT with pageSize=0", db.execCalls)
	}
	if !strings.Contains(stderr.buf.String(), "no previous page") || !strings.Contains(stderr.buf.String(), "no next page") {
		t.Errorf("expected boundary notices on stderr, got:\n%s", stderr.buf.String())
	}
}

func TestSQLInteractivePagerEOFAndZeroRowCutoffAndTxAbort(t *testing.T) {
	db := &mockPagedDB{
		queryHandler: func(req *osmiav1.QueryRequest) pagedPage {
			switch req.GetPageToken() {
			case "":
				return pagedPage{cols: idCols(), rows: nil, next: "after_cutoff"}
			case "after_cutoff":
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(42)}, next: "more", prev: "back"}
			default:
				return pagedPage{cols: idCols(), rows: nil}
			}
		},
		txHandler: func(st *osmiav1.SqlStep) (pagedPage, bool) {
			if st.GetPageToken() == "" {
				return pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(1)}, next: "expire"}, false
			}
			return pagedPage{err: reasonErr(connect.CodeResourceExhausted, reasons.SnapshotExpired, "snapshot expired")}, false
		},
	}
	addr := startMockPagedServer(t, db)

	// 1. Inside BEGIN, page 2 hits SNAPSHOT_EXPIRED -> tx aborts, and ROLLBACK ends it; session continues.
	// 2. Outside BEGIN, the 0-row cutoff page leads at once to row 42; 'n' reads the last page, which has no row and shows (0 rows); EOF leaves pager cleanly.
	input := "BEGIN;\nSELECT id FROM t ORDER BY id;\nn\nROLLBACK;\nSELECT id FROM t ORDER BY id;\nn\n"
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"sql", "--addr", addr, "--format", "table", "--page-size", "2"}, IO{
		Stdin:         strings.NewReader(input),
		Stdout:        &stdout,
		Stderr:        &stderr,
		StdinTerminal: true,
		LookupEnv:     noEnv,
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exited with %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "SNAPSHOT_EXPIRED") || !strings.Contains(stderr.String(), "the transaction is aborted") || !strings.Contains(stderr.String(), "osmia!> ") {
		t.Errorf("stderr missing SNAPSHOT_EXPIRED rollback message:\n%s", stderr.String())
	}
	if i := strings.Index(stdout.String(), "42"); i < 0 || !strings.Contains(stdout.String()[i:], "(0 rows)") || strings.Contains(stdout.String()[:i], "(0 rows)") {
		t.Errorf("stdout wants row 42 and then the last page of 0 rows:\n%s", stdout.String())
	}
}

// Without --page-token, --page-size leaves out the pagination of a SELECT
// whose shape takes none with any ORDER BY, outside and inside BEGIN, and
// still paginates the other SELECT statements, so that the server rejects a
// SELECT that needs only an ORDER BY.
func TestSQLPageSizeRunsAnUnpageableShapeWithoutPagination(t *testing.T) {
	shapes := map[string]uint32{
		"SELECT id FROM t ORDER BY id":                                      2,
		"SELECT id FROM t":                                                  2,
		"EXPLAIN SELECT id FROM t ORDER BY id":                              2,
		"SELECT id FROM t ORDER BY id LIMIT 5":                              0,
		"SELECT DISTINCT id FROM t ORDER BY id":                             0,
		"SELECT id FROM t GROUP BY id ORDER BY id":                          0,
		"SELECT count(*) FROM t ORDER BY 1":                                 0,
		"SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id":           0,
		"SELECT 1 ORDER BY 1":                                               0,
		"SELECT x FROM t, unnest(t.tags) AS x ORDER BY x":                   0,
		"SELECT x FROM unnest(ARRAY[1, 2]) AS x ORDER BY x":                 0,
		"SELECT x FROM UNNEST(ARRAY[1, 2]) AS x ORDER BY x":                 0,
		"SELECT seq FROM scheduled_events(s) ORDER BY seq":                  2,
		"SELECT event_id FROM dead_letters(c) ORDER BY event_id":            2,
		"SELECT name FROM system.tables ORDER BY name":                      0,
		"WITH w AS (SELECT id FROM t) SELECT id FROM w ORDER BY id":         0,
		"EXPLAIN SELECT name FROM system.tables ORDER BY name":              0,
		"EXPLAIN SELECT id FROM t GROUP BY id ORDER BY id":                  0,
		"WITH w AS (SELECT id FROM t) SELECT id FROM t ORDER BY id":         2,
		"SELECT id FROM t WHERE id IN (SELECT count(*) FROM t) ORDER BY id": 2,
	}
	page := pagedPage{cols: idCols(), rows: []*osmiav1.Row{idRow(1)}}
	db := &mockPagedDB{
		queryHandler: func(*osmiav1.QueryRequest) pagedPage { return page },
		txHandler:    func(*osmiav1.SqlStep) (pagedPage, bool) { return page, false },
	}
	addr := startMockPagedServer(t, db)
	for sql, want := range shapes {
		for _, script := range []string{sql, "BEGIN; " + sql + "; COMMIT"} {
			db.queryCalls, db.txStepCalls = nil, nil
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), []string{"sql", "--addr", addr, "--format", "json", "--page-size", "2", "-c", script}, IO{
				Stdin:     strings.NewReader(""),
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
			})
			if code != clidefs.ExitCode0 {
				t.Fatalf("%q exited with %d, want 0 (stderr=%q)", script, code.Code(), stderr.String())
			}
			var sizes []uint32
			for _, c := range db.queryCalls {
				sizes = append(sizes, c.pageSize)
			}
			for _, c := range db.txStepCalls {
				sizes = append(sizes, c.pageSize)
			}
			if !slices.Equal(sizes, []uint32{want}) {
				t.Errorf("%q sent the page sizes %v, want [%d]", script, sizes, want)
			}
		}
	}
}

// cutoffPages are the pages of a paginated SELECT whose scans stop at their
// limit before a row: the page of "" and of c1 has no row and a next token,
// as has p3 a previous token. n1 is the last page, with no row.
var cutoffPages = map[string]pagedPage{
	"":   {cols: idCols(), next: "c1"},
	"c1": {cols: idCols(), next: "c2", prev: "b1"},
	"c2": {cols: idCols(), rows: []*osmiav1.Row{idRow(1), idRow(2)}, next: "n1", prev: "p2"},
	"n1": {cols: idCols(), prev: "p3"},
	"p3": {cols: idCols(), next: "x", prev: "p4"},
	"p4": {cols: idCols(), rows: []*osmiav1.Row{idRow(0)}, next: "n9"},
}

// The interactive pager reads the page of the token of a page with no row
// at once, forward and back, as such a page stopped at the limit of its
// scan and the rows go on past it. It prompts only at a page with rows, or
// at a last page with no row, which shows "(0 rows)" and still offers the
// other direction. This holds outside BEGIN and inside it.
func TestSQLInteractivePagerPassesPagesWithNoRowThatHaveAToken(t *testing.T) {
	for _, inTx := range []bool{false, true} {
		db := &mockPagedDB{
			queryHandler: func(req *osmiav1.QueryRequest) pagedPage { return cutoffPages[req.GetPageToken()] },
			txHandler:    func(st *osmiav1.SqlStep) (pagedPage, bool) { return cutoffPages[st.GetPageToken()], false },
		}
		addr := startMockPagedServer(t, db)
		input := "SELECT id FROM t ORDER BY id;\nn\np\nq\n"
		if inTx {
			input = "BEGIN;\n" + input + "ROLLBACK;\n"
		}
		var stdout, stderr bytes.Buffer
		code := Run(t.Context(), []string{"sql", "--addr", addr, "--format", "table", "--page-size", "2"}, IO{
			Stdin:         strings.NewReader(input),
			Stdout:        &stdout,
			Stderr:        &stderr,
			StdinTerminal: true,
			LookupEnv:     noEnv,
		})
		if code != clidefs.ExitCode0 {
			t.Fatalf("in a transaction %v: exited with %d, want 0 (stderr=%q)", inTx, code.Code(), stderr.String())
		}
		var calls []string
		db.mu.Lock()
		for _, c := range db.queryCalls {
			calls = append(calls, c.pageToken)
		}
		for _, c := range db.txStepCalls {
			calls = append(calls, c.pageToken)
		}
		db.mu.Unlock()
		if want := []string{"", "c1", "c2", "n1", "p3", "p4"}; !slices.Equal(calls, want) {
			t.Errorf("in a transaction %v: the pages of the tokens %q, want %q", inTx, calls, want)
		}
		want := "id\n--\n1\n2\n(2 rows)\nid\n--\n(0 rows)\nid\n--\n0\n(1 row)\n"
		if inTx {
			want = "BEGIN\n" + want + "ROLLBACK\n"
		}
		if stdout.String() != want {
			t.Errorf("in a transaction %v: stdout =\n%s\nwant:\n%s", inTx, stdout.String(), want)
		}
		prompts := regexp.MustCompile(`-- (more|end) \[[^]]*\] -- `).FindAllString(stderr.String(), -1)
		if want := []string{pagerPrompt(true, true), pagerPrompt(false, true), pagerPrompt(true, false)}; !slices.Equal(prompts, want) {
			t.Errorf("in a transaction %v: the prompts on stderr are %q, want %q: one at each page with rows, and one at the last page", inTx, prompts, want)
		}
	}
}

// The end of the context of a statement stops the reading of pages with no
// row: the interactive pager reads no page after it, and the statement
// fails. In a transaction, the failure aborts the transaction.
func TestSQLInteractivePagerStopsAtTheEndOfTheContext(t *testing.T) {
	for _, inTx := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int32
		// Each page has no row and a token, so only the end of the
		// context ends the reading.
		endless := func(token string) pagedPage {
			if calls.Add(1) == 3 {
				cancel()
			}
			return pagedPage{cols: idCols(), next: token + "c"}
		}
		db := &mockPagedDB{
			queryHandler: func(req *osmiav1.QueryRequest) pagedPage { return endless(req.GetPageToken()) },
			txHandler:    func(st *osmiav1.SqlStep) (pagedPage, bool) { return endless(st.GetPageToken()), false },
		}
		addr := startMockPagedServer(t, db)
		input := "SELECT id FROM t ORDER BY id;\n"
		if inTx {
			input = "BEGIN;\n" + input
		}
		var stdout, stderr bytes.Buffer
		Run(ctx, []string{"sql", "--addr", addr, "--format", "table", "--page-size", "2"}, IO{
			Stdin:         strings.NewReader(input),
			Stdout:        &stdout,
			Stderr:        &stderr,
			StdinTerminal: true,
			LookupEnv:     noEnv,
		})
		cancel()
		if n := calls.Load(); n != 3 {
			t.Errorf("in a transaction %v: the pager read %d pages, want 3, the last at the end of the context", inTx, n)
		}
		if !strings.Contains(stderr.String(), "canceled") {
			t.Errorf("in a transaction %v: stderr =\n%s\nwant the failure of the statement by the end of its context", inTx, stderr.String())
		}
		if inTx && !strings.Contains(stderr.String(), "aborted") {
			t.Errorf("stderr =\n%s\nwant the abort of the transaction", stderr.String())
		}
		if want := map[bool]string{false: "", true: "BEGIN\n"}[inTx]; stdout.String() != want {
			t.Errorf("in a transaction %v: stdout = %q, want %q: no page", inTx, stdout.String(), want)
		}
	}
}

// The interactive pager checks the context before each page that it reads
// past a page with no row, also when reading a page does not: a page in a
// transaction reads on the stream of the transaction.
func TestRunPagedChecksTheContextBeforeEachPage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stdout bytes.Buffer
	s := &session{
		out:   newResultWriter(formatTable, &stdout),
		pager: func(bool, bool) (pagerAction, error) { return pagerQuit, errors.New("the pager is not asked") },
	}
	var tokens []string
	err := s.runPaged(ctx, "", func(token string, _ bool) (pageResult, error) {
		tokens = append(tokens, token)
		switch len(tokens) {
		case 3:
			cancel()
		case 10:
			return pageResult{}, errors.New("the pager reads pages after the end of its context")
		}
		return pageResult{cols: idCols(), nextToken: token + "c"}, nil
	})
	if e, ok := errors.AsType[*statementError](err); !ok || !errors.Is(err, context.Canceled) || e.aborted {
		t.Fatalf("runPaged = %v, want the failure of the statement by the end of its context", err)
	}
	if want := []string{"", "c", "cc"}; !slices.Equal(tokens, want) {
		t.Errorf("runPaged read the pages of %q, want %q", tokens, want)
	}
}
