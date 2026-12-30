package cli

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

const testJobUUID = "019512ef-0000-7000-8000-000000000042"

func systemJobsColumns() []*osmiav1.Column {
	return []*osmiav1.Column{
		{Name: "id", Type: "UUID"},
		{Name: "kind", Type: "STRING"},
		{Name: "object_type", Type: "STRING"},
		{Name: "tenant_type", Type: "Nullable(STRING)"},
		{Name: "tenant", Type: "Nullable(STRING)"},
		{Name: "statement", Type: "STRING"},
		{Name: "state", Type: "STRING"},
		{Name: "processed_rows", Type: "UINT64"},
		{Name: "started_at", Type: "TIMESTAMP"},
		{Name: "finished_at", Type: "Nullable(TIMESTAMP)"},
		{Name: "error", Type: "Nullable(STRING)"},
		{Name: "error_reason", Type: "Nullable(STRING)"},
		{Name: "role_names", Type: "Array(STRING)"},
		{Name: "token_name", Type: "Nullable(STRING)"},
		{Name: "token_issuer_name", Type: "Nullable(STRING)"},
		{Name: "subject", Type: "Nullable(STRING)"},
	}
}

func jobRow(id, state string, processed uint64, errMsg, errReason *string) *osmiav1.Row {
	errVal := nullVal()
	if errMsg != nil {
		errVal = strVal(*errMsg)
	}
	reasonVal := nullVal()
	if errReason != nil {
		reasonVal = strVal(*errReason)
	}
	ts := timestamppb.New(time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC))
	fin := nullVal()
	if state == "SUCCEEDED" || state == "KILLED" || state == "FAILED" {
		fin = &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: ts}}
	}
	return &osmiav1.Row{
		Values: []*osmiav1.Value{
			{Kind: &osmiav1.Value_UuidValue{UuidValue: id}},
			strVal("DDL"),
			strVal("TABLE"),
			nullVal(),
			nullVal(),
			strVal("START JOB ALTER TABLE t ADD INDEX (k)"),
			strVal(state),
			{Kind: &osmiav1.Value_Uint64Value{Uint64Value: processed}},
			{Kind: &osmiav1.Value_TimestampValue{TimestampValue: ts}},
			fin,
			errVal,
			reasonVal,
			arrVal("admin"),
			nullVal(),
			nullVal(),
			nullVal(),
		},
	}
}

func snapshotOf(cols []*osmiav1.Column, row *osmiav1.Row) opt.Val[jobSnapshot] {
	return opt.Some(jobSnapshot{cols: cols, row: row.GetValues()})
}

type fakeJobsDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	mu     sync.Mutex
	reqs   []*osmiav1.QueryRequest
	frames [][]*osmiav1.QueryResponse
	err    error
	calls  int
}

func (d *fakeJobsDB) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	d.mu.Lock()
	d.reqs = append(d.reqs, req)
	idx := d.calls
	d.calls++
	err := d.err
	var resps []*osmiav1.QueryResponse
	if idx < len(d.frames) {
		resps = d.frames[idx]
	}
	d.mu.Unlock()
	if err != nil {
		return err
	}
	for _, r := range resps {
		if serr := stream.Send(r); serr != nil {
			return serr
		}
	}
	return nil
}

type authCaptureTransport struct {
	mu   sync.Mutex
	auth []string
	base http.RoundTripper
}

func (t *authCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.auth = append(t.auth, req.Header.Get("Authorization"))
	t.mu.Unlock()
	return t.base.RoundTrip(req)
}

func runJobsCase(t *testing.T, wait bool, args []string, env map[string]string, rt http.RoundTripper) (clidefs.ExitCode, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	sys := IO{
		Stdin:  failReader{t, "stdin"},
		Stdout: &stdout,
		Stderr: &stderr,
		LookupEnv: func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		},
	}
	var code clidefs.ExitCode
	if wait {
		code = runJobsWaitWithTransport(t.Context(), args, sys, rt)
	} else {
		code = runJobsWithTransport(t.Context(), args, sys, rt)
	}
	return code, stdout.String(), stderr.String()
}

func TestJobsAndWaitRejectBadArgsBeforeDialing(t *testing.T) {
	t.Parallel()
	const secretFence = testFenceToken
	cases := []struct {
		name string
		wait bool
		args []string
		env  map[string]string
		want string
	}{
		{"jobs cross-tenant with tenant flag", false, []string{"--cross-tenant", "--tenant", "t1"}, nil, "--cross-tenant"},
		{"jobs cross-tenant with tenant env", false, []string{"--cross-tenant"}, map[string]string{"OSMIA_TENANT": "t1"}, "--cross-tenant"},
		{"jobs cross-tenant=true with tenant", false, []string{"--cross-tenant=true", "--tenant", "t1"}, nil, "--cross-tenant"},
		{"jobs cross-tenant with fence flag", false, []string{"--cross-tenant", "--fence-token", secretFence}, nil, "--cross-tenant"},
		{"jobs cross-tenant with fence env", false, []string{"--cross-tenant"}, map[string]string{"OSMIA_FENCE_TOKEN": secretFence}, "--cross-tenant"},
		{"jobs cross-tenant=false with fence only", false, []string{"--cross-tenant=false", "--fence-token", secretFence}, nil, "--fence-token"},
		{"jobs cross-tenant duplicate", false, []string{"--cross-tenant", "--cross-tenant"}, nil, "--cross-tenant"},
		{"jobs cross-tenant invalid bool", false, []string{"--cross-tenant=maybe"}, nil, "--cross-tenant"},
		{"jobs fence without tenant flag", false, []string{"--fence-token", secretFence}, nil, "--fence-token"},
		{"jobs fence without tenant env", false, nil, map[string]string{"OSMIA_FENCE_TOKEN": secretFence}, "--fence-token"},
		{"jobs bad fence syntax", false, []string{"--tenant", "t1", "--fence-token", "not-a-fence"}, nil, "fence"},
		{"jobs positional arg", false, []string{"extra"}, nil, "extra"},
		{"jobs bad format", false, []string{"--format", "csv"}, nil, "format"},
		{"jobs unknown flag", false, []string{"--bogus"}, nil, "--bogus"},
		{"jobs bad tag", false, []string{"--tag", "Bad"}, nil, "--tag"},
		{"wait missing id", true, nil, nil, "<id>"},
		{"wait extra arg", true, []string{testJobUUID, testJobUUID}, nil, "1 arguments"},
		{"wait malformed id", true, []string{"1"}, nil, "UUID"},
		{"wait non-hyphenated id", true, []string{"019512ef000070008000000000000042"}, nil, "UUID"},
		{"wait zero uuid", true, []string{"00000000-0000-0000-0000-000000000000"}, nil, "all zeros"},
		{"wait cross-tenant flag", true, []string{"--cross-tenant", testJobUUID}, nil, "--cross-tenant"},
		{"wait cross-tenant after id", true, []string{testJobUUID, "--cross-tenant"}, nil, "--cross-tenant"},
		{"wait fence without tenant flag", true, []string{"--fence-token", secretFence, testJobUUID}, nil, "--fence-token"},
		{"wait fence without tenant env", true, []string{testJobUUID}, map[string]string{"OSMIA_FENCE_TOKEN": secretFence}, "--fence-token"},
		{"wait bad fence syntax", true, []string{"--tenant", "t1", "--fence-token", "bad", testJobUUID}, nil, "fence"},
		{"wait bad format", true, []string{"--format", "yaml", testJobUUID}, nil, "format"},
		{"wait bad tag", true, []string{"--tag", "a..b", testJobUUID}, nil, "--tag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ft := &failTransport{}
			code, stdout, stderr := runJobsCase(t, tc.wait, tc.args, tc.env, ft)
			if code != clidefs.ExitCode3 || stdout != "" || !strings.Contains(stderr, tc.want) || strings.Contains(stderr, secretFence) || ft.called {
				t.Fatalf("got code=%d stdout=%q stderr=%q netCalled=%v, want exit 3 with %q and no secret/network", code.Code(), stdout, stderr, ft.called, tc.want)
			}
		})
	}
}

func TestJobsHelpWinsOverFlagConflicts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		wait bool
		args []string
		want string
	}{
		{false, []string{"--cross-tenant", "--tenant", "t1", "--help"}, "--cross-tenant"},
		{false, []string{"--cross-tenant", "-h"}, "Usage: osmia jobs"},
		{true, []string{"--cross-tenant", "-h"}, "Usage: osmia jobs wait <id>"},
	} {
		ft := &failTransport{}
		code, stdout, stderr := runJobsCase(t, tc.wait, tc.args, nil, ft)
		if code != clidefs.ExitCode0 || !strings.Contains(stdout, tc.want) || stderr != "" || ft.called {
			t.Fatalf("help case %v: code=%d stdout=%q stderr=%q netCalled=%v", tc.args, code.Code(), stdout, stderr, ft.called)
		}
	}
}

func TestJobsThreeModesFormatsAndTag(t *testing.T) {
	t.Parallel()
	db := &fakeJobsDB{}
	addr := startServer(t, db)
	cols := systemJobsColumns()
	row := jobRow(testJobUUID, "SUCCEEDED", 12, nil, nil)

	tests := []struct {
		name       string
		args       []string
		wantSQL    string
		wantTenant string
		wantFence  string
		wantTag    string
	}{
		{
			name:    "mode 2 default json",
			args:    []string{"--addr", addr, "--format", "json", "--tag", "ops.jobs"},
			wantSQL: "SELECT * FROM system.jobs",
			wantTag: "ops.jobs",
		},
		{
			name:    "mode 2 explicit cross-tenant false",
			args:    []string{"--addr", addr, "--cross-tenant=false", "--format", "table"},
			wantSQL: "SELECT * FROM system.jobs",
		},
		{
			name:       "mode 1 tenant with fence token",
			args:       []string{"--addr", addr, "--tenant", "app.ws:t1", "--fence-token", testFenceToken, "--format", "json", "--tag", "ops.tenant"},
			wantSQL:    "SELECT * FROM system.jobs",
			wantTenant: "app.ws:t1",
			wantFence:  testFenceToken,
			wantTag:    "ops.tenant",
		},
		{
			name:       "mode 1 with cross-tenant false",
			args:       []string{"--addr", addr, "--cross-tenant=false", "--tenant", "t1", "--format", "json"},
			wantSQL:    "SELECT * FROM system.jobs",
			wantTenant: "t1",
		},
		{
			name:    "mode 3 cross-tenant json",
			args:    []string{"--addr", addr, "--cross-tenant", "--format", "json", "--tag", "ops.all"},
			wantSQL: "CROSS TENANT SELECT * FROM system.jobs",
			wantTag: "ops.all",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db.mu.Lock()
			db.reqs = nil
			db.calls = 0
			db.err = nil
			db.frames = [][]*osmiav1.QueryResponse{{
				{Columns: cols},
				{Rows: []*osmiav1.Row{row}},
			}}
			db.mu.Unlock()

			code, stdout, stderr := runJobsCase(t, false, tc.args, nil, nil)
			if code != clidefs.ExitCode0 || stderr != "" {
				t.Fatalf("got code=%d stdout=%q stderr=%q, want exit 0", code.Code(), stdout, stderr)
			}
			db.mu.Lock()
			req := db.reqs[0]
			db.mu.Unlock()
			// The exact text also shows that the list has no ORDER BY, which
			// would make the server hold every row in statement memory.
			if req.GetSql() != tc.wantSQL {
				t.Fatalf("sql = %q, want %q", req.GetSql(), tc.wantSQL)
			}
			gotTenant := ""
			if req.GetTenant() != nil {
				gotTenant = tenantText(req.GetTenant())
			}
			if gotTenant != tc.wantTenant || req.GetFenceToken() != tc.wantFence || req.GetTag() != tc.wantTag {
				t.Fatalf("req scope=(%q, fence=%t, tag=%q), want (%q, %q, %q)", gotTenant, req.GetFenceToken() != "", req.GetTag(), tc.wantTenant, tc.wantFence, tc.wantTag)
			}
			if !strings.Contains(stdout, testJobUUID) || !strings.Contains(stdout, "SUCCEEDED") {
				t.Fatalf("stdout missing job details: %q", stdout)
			}
		})
	}

	// Streamed 0-row result: table prints header + (0 rows), json prints empty stdout.
	db.mu.Lock()
	db.calls = 0
	db.frames = [][]*osmiav1.QueryResponse{{{Columns: cols}}}
	db.mu.Unlock()
	code, stdout, stderr := runJobsCase(t, false, []string{"--addr", addr, "--format", "json"}, nil, nil)
	if code != clidefs.ExitCode0 || stdout != "" || stderr != "" {
		t.Fatalf("0-row json got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}
	db.mu.Lock()
	db.calls = 0
	db.frames = [][]*osmiav1.QueryResponse{{{Columns: cols}}}
	db.mu.Unlock()
	code, stdout, stderr = runJobsCase(t, false, []string{"--addr", addr, "--format", "table"}, nil, nil)
	if code != clidefs.ExitCode0 || stderr != "" || !strings.Contains(stdout, "(0 rows)") {
		t.Fatalf("0-row table got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}

	// Server errors surface code-only errors and reason-bearing errors without writing stdout.
	ce := connect.NewError(connect.CodePermissionDenied, "cross-tenant requires monitor")
	db.mu.Lock()
	db.calls = 0
	db.err = ce
	db.mu.Unlock()
	code, stdout, stderr = runJobsCase(t, false, []string{"--addr", addr, "--cross-tenant", "--format", "json"}, nil, nil)
	if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "permission_denied") {
		t.Fatalf("server permission_denied err got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}
	fencedErr := connect.NewError(connect.CodeFailedPrecondition, "tenant is fenced")
	if det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.TenantFenced.Reason()}); err == nil {
		fencedErr = fencedErr.WithDetail(det)
	}
	db.mu.Lock()
	db.calls = 0
	db.err = fencedErr
	db.mu.Unlock()
	code, stdout, stderr = runJobsCase(t, false, []string{"--addr", addr, "--tenant", "t1", "--format", "json"}, nil, nil)
	if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "TENANT_FENCED") {
		t.Fatalf("server fenced err got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}
}

func TestJobsWaitTransportAndAuthHeader(t *testing.T) {
	t.Parallel()
	db := &fakeJobsDB{
		frames: [][]*osmiav1.QueryResponse{{
			{Columns: systemJobsColumns(), Rows: []*osmiav1.Row{jobRow(testJobUUID, "SUCCEEDED", 7, nil, nil)}},
		}},
	}
	addr := startServer(t, db)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	baseTR := &http.Transport{Protocols: &protocols}
	defer baseTR.CloseIdleConnections()
	capRT := &authCaptureTransport{base: baseTR}
	code, stdout, stderr := runJobsCase(t, true,
		[]string{"--addr", addr, "--token", "tok_abc", "--tenant", "app.ws:t9", "--fence-token", testFenceToken, "--tag", "ops.wait", "--format", "json", strings.ToUpper(testJobUUID)},
		nil, capRT)
	if code != clidefs.ExitCode0 || stderr != "" {
		t.Fatalf("got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}
	db.mu.Lock()
	req := db.reqs[0]
	db.mu.Unlock()
	if want := "SELECT * FROM system.jobs WHERE id = $id"; req.GetSql() != want {
		t.Fatalf("sql = %q, want %q", req.GetSql(), want)
	}
	if req.GetParams()["id"].GetUuidValue() != testJobUUID {
		t.Fatalf("id param = %q, want lowercase %q", req.GetParams()["id"].GetUuidValue(), testJobUUID)
	}
	if tenantText(req.GetTenant()) != "app.ws:t9" || req.GetFenceToken() != testFenceToken || req.GetTag() != "ops.wait" {
		t.Fatalf("unexpected request metadata: tenant=%v fence=%t tag=%q", req.GetTenant(), req.GetFenceToken() != "", req.GetTag())
	}
	capRT.mu.Lock()
	auths := capRT.auth
	capRT.mu.Unlock()
	if len(auths) != 1 || auths[0] != "Bearer tok_abc" {
		t.Fatalf("Authorization headers = %q, want [Bearer tok_abc]", auths)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("stdout is not JSON: %q: %v", stdout, err)
	}
	if got["state"] != "SUCCEEDED" || got["id"] != testJobUUID {
		t.Fatalf("unexpected final JSON: %v", got)
	}
}

func TestJobsWaitSynctestBackoffAndProgress(t *testing.T) {
	t.Parallel()
	jobID, err := ids.ParseJobID(testJobUUID)
	if err != nil {
		t.Fatal(err)
	}
	cols := systemJobsColumns()
	states := []struct {
		state     string
		processed uint64
	}{
		{"RUNNING", 0},
		{"RUNNING", 0}, // unchanged: must not emit duplicate progress line
		{"PAUSED", 5},
		{"RUNNING", 12},
		{"SUCCEEDED", 20},
	}

	for _, format := range []string{formatTable, formatJSON} {
		t.Run(format, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stdout, stderr bytes.Buffer
				var gaps []time.Duration
				var prev clock.Mono
				idx := 0
				start := clock.Monotonic()

				err := waitForJob(t.Context(), jobID, jobScopeNoTenant{}, "cli.wait", format, &stdout, &stderr,
					func(_ context.Context, req *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
						now := clock.Monotonic()
						if !prev.IsZero() {
							gaps = append(gaps, now.Sub(prev))
						}
						prev = now
						if req.GetTenant() != nil || req.GetFenceToken() != "" || req.GetTag() != "cli.wait" {
							return opt.None[jobSnapshot](), errors.New("unexpected query scope or tag")
						}
						cur := states[idx]
						idx++
						return snapshotOf(cols, jobRow(testJobUUID, cur.state, cur.processed, nil, nil)), nil
					})
				if err != nil {
					t.Fatalf("waitForJob: %v", err)
				}
				wantGaps := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
				if len(gaps) != len(wantGaps) {
					t.Fatalf("poll gaps = %v, want %v", gaps, wantGaps)
				}
				for i := range wantGaps {
					if gaps[i] != wantGaps[i] {
						t.Fatalf("gap[%d] = %v, want %v (all=%v)", i, gaps[i], wantGaps[i], gaps)
					}
				}
				if elapsed := clock.Monotonic().Sub(start); elapsed != 750*time.Millisecond {
					t.Fatalf("total elapsed = %v, want 750ms", elapsed)
				}
				lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
				if len(lines) != 3 {
					t.Fatalf("progress lines = %d (%q), want 3 (deduplicated)", len(lines), stderr.String())
				}
				if format == formatJSON {
					var ev jobProgressEvent
					if err := json.Unmarshal([]byte(lines[1]), &ev); err != nil {
						t.Fatalf("progress line not JSON: %q: %v", lines[1], err)
					}
					if ev.ID != testJobUUID || ev.State != "PAUSED" || ev.ProcessedRows != 5 {
						t.Fatalf("progress event = %+v", ev)
					}
					var final map[string]any
					if err := json.Unmarshal(stdout.Bytes(), &final); err != nil {
						t.Fatalf("final stdout not JSON: %q: %v", stdout.String(), err)
					}
					if final["state"] != "SUCCEEDED" {
						t.Fatalf("final state = %v", final["state"])
					}
				} else {
					if !strings.Contains(lines[0], "RUNNING") || !strings.Contains(lines[1], "PAUSED") || !strings.Contains(lines[2], "processed_rows=12") {
						t.Fatalf("unexpected table progress lines: %q", stderr.String())
					}
					if !strings.Contains(stdout.String(), "SUCCEEDED") || !strings.Contains(stdout.String(), "(1 row)") {
						t.Fatalf("unexpected table stdout: %q", stdout.String())
					}
				}
			})
		})
	}
}

func TestJobsWaitTerminalErrorsAndCancellation(t *testing.T) {
	t.Parallel()
	jobID, err := ids.ParseJobID(testJobUUID)
	if err != nil {
		t.Fatal(err)
	}
	cols := systemJobsColumns()
	msg := "duplicate key"
	reason := "UNIQUE_VIOLATION"

	cases := []struct {
		name     string
		found    bool
		row      *osmiav1.Row
		wantOut  string
		wantErr  string
		noStdout bool
	}{
		{"missing job", false, nil, "", "OBJECT_NOT_FOUND", true},
		{"failed reason and message", true, jobRow(testJobUUID, "FAILED", 3, &msg, &reason), "FAILED", "FAILED (UNIQUE_VIOLATION): duplicate key", false},
		{"failed reason only", true, jobRow(testJobUUID, "FAILED", 3, nil, &reason), "FAILED", "FAILED (UNIQUE_VIOLATION)", false},
		{"failed message only", true, jobRow(testJobUUID, "FAILED", 3, &msg, nil), "FAILED", "FAILED: duplicate key", false},
		{"failed neither", true, jobRow(testJobUUID, "FAILED", 3, nil, nil), "FAILED", "ended with state FAILED", false},
		{"killed", true, jobRow(testJobUUID, "KILLED", 4, nil, nil), "KILLED", "ended with state KILLED", false},
		{"unknown state", true, jobRow(testJobUUID, "BOGUS", 0, nil, nil), "", "unknown job state", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := waitForJob(t.Context(), jobID, jobScopeNoTenant{}, "", formatJSON, &stdout, &stderr,
				func(context.Context, *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
					if !tc.found {
						return opt.None[jobSnapshot](), nil
					}
					return snapshotOf(cols, tc.row), nil
				})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
			if tc.noStdout && stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if !tc.noStdout && !strings.Contains(stdout.String(), tc.wantOut) {
				t.Fatalf("stdout = %q, want substring %q", stdout.String(), tc.wantOut)
			}
		})
	}

	t.Run("multiple rows rejected", func(t *testing.T) {
		db := &fakeJobsDB{
			frames: [][]*osmiav1.QueryResponse{{
				{Columns: cols, Rows: []*osmiav1.Row{
					jobRow(testJobUUID, "RUNNING", 0, nil, nil),
					jobRow(testJobUUID, "SUCCEEDED", 1, nil, nil),
				}},
			}},
		}
		addr := startServer(t, db)
		code, stdout, stderr := runJobsCase(t, true, []string{"--addr", addr, testJobUUID}, nil, nil)
		if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "more than one row") {
			t.Fatalf("got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
		}
	})

	t.Run("row without columns rejected", func(t *testing.T) {
		db := &fakeJobsDB{
			frames: [][]*osmiav1.QueryResponse{{
				{Rows: []*osmiav1.Row{jobRow(testJobUUID, "SUCCEEDED", 1, nil, nil)}},
			}},
		}
		addr := startServer(t, db)
		code, stdout, stderr := runJobsCase(t, false, []string{"--addr", addr}, nil, nil)
		if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "without column definitions") {
			t.Fatalf("got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
		}
	})

	t.Run("canceled during poll wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var stdout, stderr bytes.Buffer
			err := waitForJob(ctx, jobID, jobScopeNoTenant{}, "", formatTable, &stdout, &stderr,
				func(context.Context, *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
					cancel()
					return snapshotOf(cols, jobRow(testJobUUID, "RUNNING", 1, nil, nil)), nil
				})
			if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "interrupted while waiting") {
				t.Fatalf("err = %v, want interrupted context.Canceled", err)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	})

	t.Run("canceled in the middle of a poll wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var stdout, stderr bytes.Buffer
			start := clock.Monotonic()
			err := waitForJob(ctx, jobID, jobScopeNoTenant{}, "", formatTable, &stdout, &stderr,
				func(context.Context, *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
					go func() {
						<-clock.NewElapsedTimer(10 * time.Millisecond).C()
						cancel()
					}()
					return snapshotOf(cols, jobRow(testJobUUID, "RUNNING", 1, nil, nil)), nil
				})
			if elapsed := clock.Monotonic().Sub(start); !errors.Is(err, context.Canceled) || elapsed != 10*time.Millisecond {
				t.Fatalf("err = %v after %v, want context.Canceled after 10ms", err, elapsed)
			}
		})
	})

	t.Run("backoff caps at max", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var gaps []time.Duration
			var prev clock.Mono
			polls := 0
			err := waitForJob(t.Context(), jobID, jobScopeNoTenant{}, "", formatTable, &stdout, &stderr,
				func(context.Context, *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
					now := clock.Monotonic()
					if !prev.IsZero() {
						gaps = append(gaps, now.Sub(prev))
					}
					prev = now
					polls++
					state := "RUNNING"
					if polls == 8 {
						state = "SUCCEEDED"
					}
					return snapshotOf(cols, jobRow(testJobUUID, state, uint64(polls), nil, nil)), nil
				})
			if err != nil {
				t.Fatalf("waitForJob: %v", err)
			}
			want := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second, time.Second}
			if len(gaps) != len(want) {
				t.Fatalf("gaps = %v, want %v", gaps, want)
			}
			for i := range want {
				if gaps[i] != want[i] {
					t.Fatalf("gap[%d] = %v, want %v (all=%v)", i, gaps[i], want[i], gaps)
				}
			}
		})
	})
}

func TestJobsAndWaitRefuseAResultWithoutColumns(t *testing.T) {
	t.Parallel()
	for name, frames := range map[string][]*osmiav1.QueryResponse{
		"no response":    nil,
		"empty response": {{}},
	} {
		for _, format := range []string{formatTable, formatJSON} {
			for _, wait := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s %s wait=%t", name, format, wait), func(t *testing.T) {
					addr := startServer(t, &fakeJobsDB{frames: [][]*osmiav1.QueryResponse{frames}})
					args := []string{"--addr", addr, "--format", format}
					if wait {
						args = append(args, testJobUUID)
					}
					code, stdout, stderr := runJobsCase(t, wait, args, nil, nil)
					if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "without column definitions") ||
						strings.Contains(stderr, reasons.ObjectNotFound.Reason()) {
						t.Fatalf("got code=%d stdout=%q stderr=%q, want exit 1 for the missing columns", code.Code(), stdout, stderr)
					}
				})
			}
		}
	}
}

func TestJobsWaitExitsOneForAFailedOrKilledJob(t *testing.T) {
	t.Parallel()
	msg := "duplicate key"
	reason := "UNIQUE_VIOLATION"
	for _, tc := range []struct {
		state   string
		row     *osmiav1.Row
		wantErr string
	}{
		{"FAILED", jobRow(testJobUUID, "FAILED", 3, &msg, &reason), "FAILED (UNIQUE_VIOLATION): duplicate key"},
		{"KILLED", jobRow(testJobUUID, "KILLED", 3, nil, nil), "ended with state KILLED"},
	} {
		for _, format := range []string{formatTable, formatJSON} {
			t.Run(tc.state+" "+format, func(t *testing.T) {
				addr := startServer(t, &fakeJobsDB{frames: [][]*osmiav1.QueryResponse{{
					{Columns: systemJobsColumns(), Rows: []*osmiav1.Row{tc.row}},
				}}})
				code, stdout, stderr := runJobsCase(t, true, []string{"--addr", addr, "--format", format, testJobUUID}, nil, nil)
				if code != clidefs.ExitCode1 || !strings.Contains(stdout, testJobUUID) || !strings.Contains(stdout, tc.state) || !strings.Contains(stderr, tc.wantErr) {
					t.Fatalf("got code=%d stdout=%q stderr=%q, want exit 1, the final row, and %q", code.Code(), stdout, stderr, tc.wantErr)
				}
			})
		}
	}
}

func TestJobsWaitRefusesARowThatDoesNotMatchTheColumns(t *testing.T) {
	t.Parallel()
	jobID, err := ids.ParseJobID(testJobUUID)
	if err != nil {
		t.Fatal(err)
	}
	cols := systemJobsColumns()
	full := jobRow(testJobUUID, "SUCCEEDED", 1, nil, nil).GetValues()
	for name, row := range map[string][]*osmiav1.Value{
		"one value short":   full[:len(full)-1],
		"ends before state": full[:2],
		"one value more":    append(slices.Clone(full), nullVal()),
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := waitForJob(t.Context(), jobID, jobScopeNoTenant{}, "", formatJSON, &stdout, &stderr,
				func(context.Context, *osmiav1.QueryRequest) (opt.Val[jobSnapshot], error) {
					return opt.Some(jobSnapshot{cols: cols, row: row}), nil
				})
			want := fmt.Sprintf("%d values for %d columns", len(row), len(cols))
			if err == nil || !strings.Contains(err.Error(), want) || stdout.Len() != 0 {
				t.Fatalf("err = %v, stdout = %q, want %q and no output", err, stdout.String(), want)
			}
		})
	}
}

// interruptDB answers the first Query of a wait with a RUNNING job, and each
// later one with a SUCCEEDED job. With hold set, it calls interrupt during the
// first Query, and answers only when the client gave up the request.
type interruptDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	interrupt context.CancelFunc
	hold      bool

	mu       sync.Mutex
	notified bool
	calls    int
}

func (d *interruptDB) Query(ctx context.Context, _ *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	d.mu.Lock()
	d.calls++
	first, notified := d.calls == 1, d.notified
	d.mu.Unlock()
	state := "SUCCEEDED"
	if first {
		state = "RUNNING"
		if d.hold {
			d.interrupt()
			// A command that did not ask for interrupts gets an answer, so
			// the test fails and does not hang.
			if notified {
				<-ctx.Done()
				return ctx.Err()
			}
			state = "SUCCEEDED"
		}
	}
	return stream.Send(&osmiav1.QueryResponse{
		Columns: systemJobsColumns(),
		Rows:    []*osmiav1.Row{jobRow(testJobUUID, state, 1, nil, nil)},
	})
}

// interruptOnWrite calls interrupt at each write. The wait writes its
// progress just before it waits for the next poll.
type interruptOnWrite struct {
	bytes.Buffer

	interrupt context.CancelFunc
}

func (w *interruptOnWrite) Write(p []byte) (int, error) {
	w.interrupt()
	return w.Buffer.Write(p)
}

func TestJobsWaitStopsOnAnInterrupt(t *testing.T) {
	t.Parallel()
	for name, duringQuery := range map[string]bool{"during a query": true, "between polls": false} {
		t.Run(name, func(t *testing.T) {
			ictx, interrupt := context.WithCancel(t.Context())
			defer interrupt()
			db := &interruptDB{interrupt: interrupt, hold: duringQuery}
			addr := startServer(t, db)
			var stdout bytes.Buffer
			stderr := &interruptOnWrite{interrupt: func() {}}
			if !duringQuery {
				stderr.interrupt = interrupt
			}
			code := runJobsWaitWithTransport(t.Context(), []string{"--addr", addr, testJobUUID}, IO{
				Stdin:     failReader{t, "stdin"},
				Stdout:    &stdout,
				Stderr:    stderr,
				LookupEnv: func(string) (string, bool) { return "", false },
				NotifyInterrupt: func(context.Context) (context.Context, context.CancelFunc) {
					db.mu.Lock()
					db.notified = true
					db.mu.Unlock()
					return ictx, interrupt
				},
			}, nil)
			db.mu.Lock()
			calls := db.calls
			db.mu.Unlock()
			if code != clidefs.ExitCode1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "interrupted") || calls != 1 {
				t.Fatalf("got code=%d stdout=%q stderr=%q calls=%d, want exit 1 and interrupted after 1 query", code.Code(), stdout.String(), stderr.String(), calls)
			}
		})
	}
}
