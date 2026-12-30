package cli

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
)

func TestRestoreFlagValidation(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		wantCode clidefs.ExitCode
		wantSub  string
	}{
		{name: "missing_from", args: []string{"restore", "--data-dir", "/tmp/d"}, wantCode: clidefs.ExitCode3, wantSub: "--from"},
		{name: "empty_from", args: []string{"restore", "--from", "", "--data-dir", "/tmp/d"}, wantCode: clidefs.ExitCode3, wantSub: "--from"},
		{name: "bad_to_time", args: []string{"restore", "--from", "file:///b", "--to-time", "not-a-time"}, wantCode: clidefs.ExitCode3, wantSub: "RFC 3339"},
		{name: "empty_to_time", args: []string{"restore", "--from", "file:///b", "--to-time="}, wantCode: clidefs.ExitCode3, wantSub: "--to-time"},
		{name: "bad_quiesce_bool", args: []string{"restore", "--from", "file:///b", "--quiesce=maybe"}, wantCode: clidefs.ExitCode3, wantSub: "--quiesce"},
		{name: "reject_tenant", args: []string{"restore", "--from", "file:///b", "--tenant", "t1"}, wantCode: clidefs.ExitCode3, wantSub: "--tenant"},
		{name: "reject_fence_token", args: []string{"restore", "--from", "file:///b", "--fence-token", "osmia_fence_x"}, wantCode: clidefs.ExitCode3, wantSub: "--fence-token"},
		{name: "reject_positional", args: []string{"restore", "--from", "file:///b", "extra"}, wantCode: clidefs.ExitCode3, wantSub: "extra"},
		{name: "duplicate_from", args: []string{"restore", "--from", "file:///a", "--from", "file:///b"}, wantCode: clidefs.ExitCode3, wantSub: "more than once"},
		{name: "nil_callback", args: []string{"restore", "--from", "file:///b"}, wantCode: clidefs.ExitCode1, wantSub: "not available"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(t.Context(), tc.args, IO{
				Stdout:    &stdout,
				Stderr:    &stderr,
				LookupEnv: noEnv,
			})
			if code != tc.wantCode {
				t.Fatalf("code = %d, want %d (stderr=%q)", code.Code(), tc.wantCode.Code(), stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantSub) {
				t.Fatalf("stderr = %q, want substring %q", stderr.String(), tc.wantSub)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

func TestRestoreCallbackDispatchAndExitCodes(t *testing.T) {
	wantDBID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000009")
	if err != nil {
		t.Fatal(err)
	}
	wantTime := time.Date(2026, 3, 4, 5, 6, 7, 123000000, time.UTC)
	var got RestoreRequest
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{
		"restore",
		"--from", "file:///bk",
		"--data-dir", "/dst",
		"--to-time", "2026-03-04T14:06:07.123+09:00",
		"--quiesce",
	}, IO{
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: noEnv,
		Restore: func(_ context.Context, req RestoreRequest) (RestoreResult, error) {
			got = req
			return RestoreResult{DatabaseID: wantDBID, CutTime: wantTime, ShardCount: 10}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("code = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if got.From != "file:///bk" || got.DataDir != "/dst" || !got.Quiesce {
		t.Fatalf("request = %+v, unexpected fields", got)
	}
	tm, ok := got.ToTime.Get()
	if !ok || !tm.Equal(wantTime) {
		t.Fatalf("ToTime = (%v, %v), want %v", tm, ok, wantTime)
	}
	if !strings.Contains(stdout.String(), "019512ef-0000-7000-8000-000000000009") || !strings.Contains(stdout.String(), "10 shards") {
		t.Fatalf("stdout = %q, want DB ID and shard count", stdout.String())
	}

	t.Run("clock_went_back_notice", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		c := Run(t.Context(), []string{
			"restore",
			"--from", "file:///bk",
			"--data-dir", "/dst",
			"--to-time", "2026-03-04T08:30:00Z",
		}, IO{
			Stdout:    &out,
			Stderr:    &errBuf,
			LookupEnv: noEnv,
			Restore: func(context.Context, RestoreRequest) (RestoreResult, error) {
				return RestoreResult{DatabaseID: wantDBID, CutTime: wantTime, ShardCount: 10, ClockWentBack: true}, nil
			},
		})
		if c != clidefs.ExitCode0 {
			t.Fatalf("code = %d, want 0 (stderr=%q)", c.Code(), errBuf.String())
		}
		if !strings.Contains(out.String(), "clock went back") || !strings.Contains(out.String(), "2026-03-04T08:30:00Z") || !strings.Contains(out.String(), "later state") {
			t.Fatalf("stdout = %q, want clock-went-back message naming 2026-03-04T08:30:00Z and later state", out.String())
		}
	})

	t.Run("config_error_exit_3", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		c := Run(t.Context(), []string{"restore", "--from", "s3://b/p"}, IO{
			Stdout:    &out,
			Stderr:    &errBuf,
			LookupEnv: noEnv,
			Restore: func(context.Context, RestoreRequest) (RestoreResult, error) {
				return RestoreResult{}, NewUsageError(errors.New("invalid AWS_S3_USE_PATH_STYLE"))
			},
		})
		if c != clidefs.ExitCode3 {
			t.Fatalf("code = %d, want 3 (stderr=%q)", c.Code(), errBuf.String())
		}
	})
}
