package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

type fakeDirInfo struct{}

func (fakeDirInfo) Name() string       { return "dir" }
func (fakeDirInfo) Size() int64        { return 0 }
func (fakeDirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o755 }
func (fakeDirInfo) ModTime() time.Time { return time.Time{} }
func (fakeDirInfo) IsDir() bool        { return true }
func (fakeDirInfo) Sys() any           { return nil }

func TestCloneFromClassificationAndFlags(t *testing.T) {
	// Stat reports every path as an existing directory to prove host:port wins
	// over os.Stat unless prefixed with "./".
	statDir := func(string) (fs.FileInfo, error) { return fakeDirInfo{}, nil }
	statMissing := func(string) (fs.FileInfo, error) { return nil, fs.ErrNotExist }

	for _, tc := range []struct {
		name       string
		from       string
		stat       func(string) (fs.FileInfo, error)
		wantRemote bool
		wantErr    bool
	}{
		{"ipv4_remote", "127.0.0.1:7600", statDir, true, false},
		{"ipv6_remote", "[::1]:7600", statDir, true, false},
		{"hostname_remote", "db.internal:7600", statDir, true, false},
		{"min_port_remote", "h:1", statMissing, true, false},
		{"max_port_remote", "h:65535", statMissing, true, false},
		{"local_prefix_hostport", "./127.0.0.1:7600", statDir, false, false},
		{"local_abs", "/var/lib/osmia", statMissing, false, false},
		{"local_rel_slash", "sub/data", statMissing, false, false},
		{"local_dot", ".", statMissing, false, false},
		{"local_dotdot", "..", statMissing, false, false},
		{"local_existing_bare_dir", "osmia-data", statDir, false, false},
		{"bad_missing_bare_name", "osmia-data", statMissing, false, true},
		{"bad_port_zero", "h:0", statMissing, false, true},
		{"bad_port_high", "h:65536", statMissing, false, true},
		{"bad_port_plus", "h:+7600", statMissing, false, true},
		{"bad_empty", "", statDir, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := classifyCloneSource(tc.from, tc.stat)
			if (err != nil) != tc.wantErr {
				t.Fatalf("classifyCloneSource(%q) err = %v, wantErr %v", tc.from, err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.wantRemote {
				t.Fatalf("classifyCloneSource(%q) = %v, want %v", tc.from, got, tc.wantRemote)
			}
		})
	}

	// Flag validation: missing --from, missing --data-dir, --tenant, --fence-token,
	// and --tls-ca + --insecure conflict must all exit with code 3.
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"missing_from", []string{"clone", "--data-dir", "./out"}},
		{"empty_from", []string{"clone", "--from", "", "--data-dir", "./out"}},
		{"missing_data_dir", []string{"clone", "--from", "./src"}},
		{"reject_tenant", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out", "--tenant", "t1"}},
		{"reject_fence_token", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out", "--fence-token", "ft"}},
		{"reject_tenant_local", []string{"clone", "--from", "./src", "--data-dir", "./out", "--tenant", "t1"}},
		{"reject_fence_token_local", []string{"clone", "--from", "./src", "--data-dir", "./out", "--fence-token", "ft"}},
		{"invalid_bare_from", []string{"clone", "--from", "missing-bare", "--data-dir", "./out"}},
		{"tls_ca_and_insecure", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out", "--tls-ca", "/ca.pem", "--insecure"}},
		{"leading_colon_port", []string{"clone", "--from", ":8080", "--data-dir", "./out"}},
		{"malformed_userinfo_host", []string{"clone", "--from", "user@127.0.0.1:7600", "--data-dir", "./out"}},
		{"malformed_space_host", []string{"clone", "--from", "bad host:7600", "--data-dir", "./out"}},
		{"malformed_query_host", []string{"clone", "--from", "host?x=1:7600", "--data-dir", "./out"}},
		{"malformed_percent_host", []string{"clone", "--from", "bad%pct:7600", "--data-dir", "./out"}},
	} {
		t.Run("flag_"+tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), tc.args, IO{
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
				Stat:      statMissing,
				Clone: func(context.Context, CloneRequest) (CloneResult, error) {
					t.Errorf("Clone should not be called for %v", tc.args)
					return CloneResult{}, nil
				},
			})
			if code != clidefs.ExitCode3 {
				t.Fatalf("Run(%v) = %d (stderr=%q), want exit 3", tc.args, code.Code(), stderr.String())
			}
		})
	}

	// Environment variable validation: OSMIA_TENANT and OSMIA_FENCE_TOKEN are
	// rejected (even if empty), and OSMIA_TOKEN / OSMIA_TLS_CA / OSMIA_INSECURE /
	// OSMIA_DATA_DIR are honored and validated.
	for _, tc := range []struct {
		name     string
		args     []string
		env      map[string]string
		wantCode clidefs.ExitCode
		wantDir  string
	}{
		{"reject_tenant_env_remote", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_TENANT": "t1"}, clidefs.ExitCode3, ""},
		{"reject_tenant_env_empty", []string{"clone", "--from", "./src", "--data-dir", "./out"}, map[string]string{"OSMIA_TENANT": ""}, clidefs.ExitCode3, ""},
		{"reject_fence_env_remote", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_FENCE_TOKEN": "ft"}, clidefs.ExitCode3, ""},
		{"reject_fence_env_empty", []string{"clone", "--from", "./src", "--data-dir", "./out"}, map[string]string{"OSMIA_FENCE_TOKEN": ""}, clidefs.ExitCode3, ""},
		{"bad_token_env", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_TOKEN": "bad\ntok"}, clidefs.ExitCode3, ""},
		{"empty_tls_ca_env", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_TLS_CA": ""}, clidefs.ExitCode3, ""},
		{"bad_insecure_env", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_INSECURE": "yes"}, clidefs.ExitCode3, ""},
		{"tls_ca_insecure_env_conflict", []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, map[string]string{"OSMIA_TLS_CA": "/ca.pem", "OSMIA_INSECURE": "true"}, clidefs.ExitCode3, ""},
		{"token_insecure_data_dir_env_ok", []string{"clone", "--from", "127.0.0.1:7600"}, map[string]string{"OSMIA_TOKEN": "tok-123", "OSMIA_INSECURE": "true", "OSMIA_DATA_DIR": "./env-out"}, clidefs.ExitCode0, "./env-out"},
		{"data_dir_env_local_ok", []string{"clone", "--from", "./src"}, map[string]string{"OSMIA_DATA_DIR": "./env-local"}, clidefs.ExitCode0, "./env-local"},
	} {
		t.Run("env_"+tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var gotDir string
			idBytes := [16]byte{2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
			id, idErr := ids.DatabaseIDFromBytes(idBytes[:])
			if idErr != nil {
				t.Fatal(idErr)
			}
			code := Run(t.Context(), tc.args, IO{
				Stdout: &stdout,
				Stderr: &stderr,
				LookupEnv: func(k string) (string, bool) {
					v, ok := tc.env[k]
					return v, ok
				},
				Stat: statMissing,
				Clone: func(_ context.Context, req CloneRequest) (CloneResult, error) {
					if tc.wantCode != clidefs.ExitCode0 {
						t.Errorf("Clone should not be called for env=%v", tc.env)
					}
					gotDir = req.DataDir
					return CloneResult{DatabaseID: id, CutTime: time.Unix(100, 0).UTC(), ShardCount: 2}, nil
				},
			})
			if code != tc.wantCode {
				t.Fatalf("Run(%v, env=%v) = %d (stderr=%q), want exit %d", tc.args, tc.env, code.Code(), stderr.String(), tc.wantCode.Code())
			}
			if tc.wantDir != "" && gotDir != tc.wantDir {
				t.Fatalf("Clone req.DataDir = %q, want %q", gotDir, tc.wantDir)
			}
		})
	}

	// Verify dispatch selects CloneRemoteTarget for bare host:port even when
	// Stat reports a directory, and CloneLocalTarget for "./host:port".
	var gotTarget CloneTarget
	var stdout, stderr bytes.Buffer
	idBytes := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	fakeID, err := ids.DatabaseIDFromBytes(idBytes[:])
	if err != nil {
		t.Fatal(err)
	}
	ioSys := IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(k string) (string, bool) { return "", false },
		Stat:      statDir,
		Clone: func(_ context.Context, req CloneRequest) (CloneResult, error) {
			gotTarget = req.Target
			return CloneResult{DatabaseID: fakeID, CutTime: time.Unix(100, 0).UTC(), ShardCount: 10}, nil
		},
	}
	if code := Run(t.Context(), []string{"clone", "--from", "127.0.0.1:7600", "--data-dir", "./out"}, ioSys); code != clidefs.ExitCode0 {
		t.Fatalf("remote clone exit = %d (stderr=%q), want 0", code.Code(), stderr.String())
	}
	if _, ok := gotTarget.(CloneRemoteTarget); !ok {
		t.Fatalf("bare host:port dispatched %T, want CloneRemoteTarget", gotTarget)
	}
	if !strings.Contains(stdout.String(), fakeID.String()) {
		t.Fatalf("stdout = %q, want database ID %s", stdout.String(), fakeID)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(t.Context(), []string{"clone", "--from", "./127.0.0.1:7600", "--data-dir", "./out"}, ioSys); code != clidefs.ExitCode0 {
		t.Fatalf("local ./host:port clone exit = %d (stderr=%q), want 0", code.Code(), stderr.String())
	}
	if lt, ok := gotTarget.(CloneLocalTarget); !ok || lt.Dir != "./127.0.0.1:7600" {
		t.Fatalf("./host:port dispatched %#v, want CloneLocalTarget{./127.0.0.1:7600}", gotTarget)
	}
}

func TestCloneErrorFormatting(t *testing.T) {
	newReasonErr := func(code connect.Code, reason, msg string, md map[string]string) *connect.Error {
		t.Helper()
		ce := connect.NewError(code, msg)
		det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{
			Reason:   reason,
			Metadata: md,
		})
		if err != nil {
			t.Fatal(err)
		}
		return ce.WithDetail(det).WithRemote()
	}

	busyErr := newReasonErr(
		connect.CodeResourceExhausted,
		reasons.ServerBusy.Reason(),
		"another clone stream is already active",
		map[string]string{"limit": "clone_streams_in_progress"},
	)
	permCodeOnly := connect.NewError(connect.CodePermissionDenied, "admin role required").WithRemote()
	closeErr := errors.New("close staging root: sync failed")
	removeErr := errors.New("remove staging dir: permission denied")
	fsErr := errors.New("clone local: target directory is not empty")
	badUsage := usagef("invalid clone configuration")
	withCauseErr := newReasonErr(
		connect.CodeResourceExhausted,
		reasons.ServerBusy.Reason(),
		"clone slot unavailable",
		nil,
	).WithCause(errors.Join(errors.New("cause-a"), errors.New("cause-b")))
	innerConnectErr := newReasonErr(
		connect.CodeUnavailable,
		reasons.LeaderUnavailable.Reason(),
		"inner leader error",
		nil,
	)
	withConnectCauseJoinErr := newReasonErr(
		connect.CodeResourceExhausted,
		reasons.ServerBusy.Reason(),
		"clone slot unavailable",
		nil,
	).WithCause(errors.Join(innerConnectErr, errors.New("cleanup failed")))

	for _, tc := range []struct {
		name     string
		from     string
		cloneErr error
		wantCode clidefs.ExitCode
		wantOut  string
	}{
		{
			name:     "remote_reason_error",
			from:     "127.0.0.1:7600",
			cloneErr: busyErr,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): another clone stream is already active (limit=clone_streams_in_progress)\n",
		},
		{
			name:     "remote_reason_joined_with_cleanup",
			from:     "127.0.0.1:7600",
			cloneErr: errors.Join(busyErr, removeErr),
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): another clone stream is already active (limit=clone_streams_in_progress)\nremove staging dir: permission denied\n",
		},
		{
			name:     "remote_reason_nested_join_cleanup",
			from:     "127.0.0.1:7600",
			cloneErr: errors.Join(errors.Join(busyErr, closeErr), removeErr),
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): another clone stream is already active (limit=clone_streams_in_progress)\nclose staging root: sync failed\nremove staging dir: permission denied\n",
		},
		{
			name:     "remote_cleanup_before_rpc_error",
			from:     "127.0.0.1:7600",
			cloneErr: errors.Join(removeErr, busyErr),
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): another clone stream is already active (limit=clone_streams_in_progress)\nremove staging dir: permission denied\n",
		},
		{
			name:     "remote_connect_error_with_joined_cause",
			from:     "127.0.0.1:7600",
			cloneErr: withCauseErr,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): clone slot unavailable\n",
		},
		{
			name:     "remote_connect_error_with_joined_connect_cause",
			from:     "127.0.0.1:7600",
			cloneErr: withConnectCauseJoinErr,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): clone slot unavailable\n",
		},
		{
			name:     "remote_wrapped_connect_error_with_joined_connect_cause",
			from:     "127.0.0.1:7600",
			cloneErr: fmt.Errorf("clone remote: %w", withConnectCauseJoinErr),
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): clone slot unavailable\n",
		},
		{
			name:     "remote_wrapped_non_rpc_join_preserved",
			from:     "127.0.0.1:7600",
			cloneErr: errors.Join(fmt.Errorf("outer: %w", errors.Join(errors.New("plain-a"), errors.New("plain-b"))), busyErr),
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: SERVER_BUSY (resource_exhausted): another clone stream is already active (limit=clone_streams_in_progress)\nouter: plain-a\nplain-b\n",
		},
		{
			name:     "remote_code_only_error",
			from:     "127.0.0.1:7600",
			cloneErr: permCodeOnly,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: permission_denied: admin role required\n",
		},
		{
			name:     "remote_filesystem_error_unchanged",
			from:     "127.0.0.1:7600",
			cloneErr: fsErr,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: clone local: target directory is not empty\n",
		},
		{
			name:     "remote_usage_error_unchanged",
			from:     "127.0.0.1:7600",
			cloneErr: badUsage,
			wantCode: clidefs.ExitCode3,
			wantOut:  "osmia clone: invalid clone configuration\n",
		},
		{
			name:     "local_filesystem_error_unchanged",
			from:     "./src",
			cloneErr: fsErr,
			wantCode: clidefs.ExitCode1,
			wantOut:  "osmia clone: clone local: target directory is not empty\n",
		},
		{
			name:     "local_usage_error_unchanged",
			from:     "./src",
			cloneErr: badUsage,
			wantCode: clidefs.ExitCode3,
			wantOut:  "osmia clone: invalid clone configuration\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), []string{"clone", "--from", tc.from, "--data-dir", "./out"}, IO{
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
				Stat:      func(string) (fs.FileInfo, error) { return nil, fs.ErrNotExist },
				Clone: func(context.Context, CloneRequest) (CloneResult, error) {
					return CloneResult{}, tc.cloneErr
				},
			})
			if code != tc.wantCode {
				t.Fatalf("Run exit = %d, want %d (stderr=%q)", code.Code(), tc.wantCode.Code(), stderr.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
			if stderr.String() != tc.wantOut {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.wantOut)
			}
		})
	}
}
