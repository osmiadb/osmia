package cli

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/opt"
)

func testTakeoverSummary(t *testing.T, kind TakeoverSourceKind) TakeoverSummary {
	t.Helper()
	dbID, err := ids.DatabaseIDFromBytes([]byte{0x01, 0x94, 0x12, 0xa4, 0x7c, 0x1b, 0x70, 0x00, 0x80, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66})
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.HistoryIDFromBytes([]byte{0x7f, 0x3c, 0x21, 0xd0, 0x9b, 0x6e, 0x4a, 0x52, 0x8c, 0x11, 0xd2, 0xa0, 0xe4, 0xc5, 0xb6, 0x17})
	if err != nil {
		t.Fatal(err)
	}
	cut := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
	return TakeoverSummary{
		DatabaseID:            dbID,
		PreviousHistoryNumber: 1,
		HistoryNumber:         2,
		HistoryID:             histID,
		ParentHistoryNumber:   opt.Some[ids.HistoryNumber](1),
		SourceKind:            kind,
		CutTime:               opt.Some(cut),
		ShardCount:            10,
		UploadedBytes:         184 * 1024,
		ReusedBytes:           1256277606,
	}
}

func TestTakeoverFlagsAndEnvIsolation(t *testing.T) {
	if !clidefs.CommandTakeover.NoCommonOptions() {
		t.Fatal("CommandTakeover.NoCommonOptions() = false, want true")
	}
	if opts := clidefs.CommandTakeover.Options(); len(opts) != 0 {
		t.Fatalf("CommandTakeover.Options() = %v, want empty", opts)
	}
	env := func(k string) (string, bool) {
		switch k {
		case "OSMIA_DATA_DIR":
			return "/env/data", true
		case "OSMIA_BACKUP_URL":
			return "s3://env-bucket/prod", true
		case "OSMIA_FORMAT":
			return "json", true
		default:
			return "", false
		}
	}

	for _, tc := range []struct {
		name     string
		args     []string
		terminal bool
		wantCode clidefs.ExitCode
	}{
		{"missing to", []string{"--data-dir", "/d", "--dry-run"}, false, clidefs.ExitCode3},
		{"missing data-dir", []string{"--to", "file:///b", "--dry-run"}, false, clidefs.ExitCode3},
		{"yes without expected-history", []string{"--to", "file:///b", "--data-dir", "/d", "--yes"}, true, clidefs.ExitCode3},
		{"dry-run with yes", []string{"--to", "file:///b", "--data-dir", "/d", "--dry-run", "--yes", "--expected-history", "1"}, true, clidefs.ExitCode3},
		{"expected-history zero", []string{"--to", "file:///b", "--data-dir", "/d", "--yes", "--expected-history", "0"}, true, clidefs.ExitCode3},
		{"bad format", []string{"--to", "file:///b", "--data-dir", "/d", "--dry-run", "--format", "yaml"}, false, clidefs.ExitCode3},
		{"no terminal without yes or dry-run", []string{"--to", "file:///b", "--data-dir", "/d"}, false, clidefs.ExitCode3},
		{"common option rejected", []string{"--to", "file:///b", "--data-dir", "/d", "--config", "/x", "--dry-run"}, false, clidefs.ExitCode3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			code := Run(t.Context(), append([]string{"takeover"}, tc.args...), IO{
				Stdin:         strings.NewReader(""),
				Stdout:        &bytes.Buffer{},
				Stderr:        &stderr,
				StdinTerminal: tc.terminal,
				LookupEnv:     env,
				Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
					t.Fatal("Takeover must not be called on invalid flags")
					return TakeoverResult{}, nil
				},
			})
			if code != tc.wantCode {
				t.Errorf("exit = %d, want %d (stderr=%q)", code.Code(), tc.wantCode.Code(), stderr.String())
			}
		})
	}

	// Default format must stay table even when OSMIA_FORMAT=json.
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--dry-run"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: env,
		Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
			if req.To != "file:///b" || req.DataDir != "/d" {
				t.Fatalf("req = %+v, want CLI flags only", req)
			}
			return TakeoverResult{Summary: testTakeoverSummary(t, TakeoverSourceRestored), DryRun: true}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "Database:             019412a4-7c1b-7000-8000-112233445566") {
		t.Errorf("stdout = %q, want table format output", stdout.String())
	}
	if strings.HasPrefix(strings.TrimSpace(stdout.String()), "{") {
		t.Errorf("stdout = %q; OSMIA_FORMAT must not switch takeover to JSON", stdout.String())
	}
}

func TestTakeoverOutputJSONAndStateNotes(t *testing.T) {
	summary := testTakeoverSummary(t, TakeoverSourceExisting)
	summary.DiscardedFrom = opt.Some(time.Date(2026, 12, 28, 14, 10, 5, 4_000_000, time.UTC))
	summary.DiscardedTo = opt.Some(time.Date(2026, 12, 28, 14, 15, 9, 330_000_000, time.UTC))

	// Completed JSON formats history_id as hyphenated UUID.
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--expected-history", "1", "--yes", "--format", "json"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{Summary: summary, HasHistoryID: true}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	var got map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal %q: %v", stdout.String(), err)
	}
	if got["history_id"] != "7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617" {
		t.Errorf("history_id = %v, want hyphenated UUID", got["history_id"])
	}
	if got["parent_history_number"] != float64(1) {
		t.Errorf("parent_history_number = %v, want 1", got["parent_history_number"])
	}
	if got["source_kind"] != "existing" {
		t.Errorf("source_kind = %v, want existing", got["source_kind"])
	}

	// Dry-run in asked state with lost outcome writes state note on stderr for JSON.
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--dry-run", "--format", "json"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{
				Summary:      summary,
				HasHistoryID: true,
				DryRun:       true,
				RunState:     TakeoverRunAsked,
				AskedOutcome: AskedLost,
			}, errors.New("takeover lost")
		},
	})
	if code != clidefs.ExitCode1 {
		t.Fatalf("exit = %d, want 1", code.Code())
	}
	if !strings.Contains(stderr.String(), "State:                asked (switch item is lost") {
		t.Errorf("stderr = %q, want asked state note", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty on JSON dry-run error", stdout.String())
	}

	// Dry-run in none state writes null history_id.
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--dry-run", "--format", "json"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{Summary: summary, HasHistoryID: false, DryRun: true, RunState: TakeoverRunNone}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exit = %d, want 0", code.Code())
	}
	var dryGot map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &dryGot); err != nil {
		t.Fatalf("unmarshal %q: %v", stdout.String(), err)
	}
	if dryGot["history_id"] != nil {
		t.Errorf("dry-run history_id = %v, want nil", dryGot["history_id"])
	}
}

func TestTakeoverPromptAcceptRejectAndCancel(t *testing.T) {
	summary := testTakeoverSummary(t, TakeoverSourceRestored)

	for _, tc := range []struct {
		name     string
		input    string
		cancel   bool
		wantCode clidefs.ExitCode
	}{
		{"accept y", "y\n", false, clidefs.ExitCode0},
		{"reject N", "N\n", false, clidefs.ExitCode1},
		{"cancel signal", "", true, clidefs.ExitCode1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			baseCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			code := Run(baseCtx, []string{"takeover", "--to", "file:///b", "--data-dir", "/d"}, IO{
				Stdin:         strings.NewReader(tc.input),
				Stdout:        &stdout,
				Stderr:        &stderr,
				StdinTerminal: true,
				NotifyStop: func(ctx context.Context) (context.Context, context.CancelFunc) {
					return context.WithCancel(ctx)
				},
				Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
					if tc.cancel {
						cancel()
					}
					ok, err := req.Confirm(TakeoverConfirmInfo{
						Summary:        summary,
						DestinationURL: "file:///b",
						DataDir:        "/d",
					})
					if err != nil {
						return TakeoverResult{}, err
					}
					if !ok {
						return TakeoverResult{}, ErrTakeoverCanceled
					}
					return TakeoverResult{Summary: summary, HasHistoryID: true}, nil
				},
			})
			if code != tc.wantCode {
				t.Errorf("exit = %d, want %d (stdout=%q stderr=%q)", code.Code(), tc.wantCode.Code(), stdout.String(), stderr.String())
			}
			if !strings.Contains(stderr.String(), "Proceed with takeover from history 1 to history 2? [y/N]: ") {
				t.Errorf("stderr = %q, want confirmation prompt", stderr.String())
			}
			if tc.wantCode == clidefs.ExitCode0 && !strings.Contains(stdout.String(), "history id 7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617") {
				t.Errorf("stdout = %q, want hyphenated history id", stdout.String())
			}
		})
	}
}
