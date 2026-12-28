package cli

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/opt"
)

func testTakeoverSummary(t *testing.T, kind TakeoverSourceKind, withHistID bool) TakeoverSummary {
	t.Helper()
	dbID, err := ids.DatabaseIDFromBytes([]byte{0x01, 0x94, 0x12, 0xa4, 0x7c, 0x1b, 0x70, 0x00, 0x80, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66})
	if err != nil {
		t.Fatal(err)
	}
	var histID opt.Val[ids.HistoryID]
	if withHistID {
		hid, err := ids.HistoryIDFromBytes([]byte{0x7f, 0x3c, 0x21, 0xd0, 0x9b, 0x6e, 0x4a, 0x52, 0x8c, 0x11, 0xd2, 0xa0, 0xe4, 0xc5, 0xb6, 0x17})
		if err != nil {
			t.Fatal(err)
		}
		histID = opt.Some(hid)
	}
	cut := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
	return TakeoverSummary{
		DatabaseID:            dbID,
		PreviousHistoryNumber: 1,
		HistoryNumber:         2,
		HistoryID:             histID,
		Parent:                TakeoverParentCut{HistoryNumber: 1, CutTime: cut, Restorable: true},
		SourceKind:            kind,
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

	// Default format must stay table even when OSMIA_FORMAT=json, and dry-run
	// renders the exact plan returned by IO.Takeover (canonical destination,
	// canonical dir, LocalStateUpTo, and unrestorable cut note).
	localUpTo := time.Date(2026, 12, 28, 14, 18, 42, 0, time.UTC)
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--to", "file:///b/", "--data-dir", "./rel", "--dry-run"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: env,
		Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
			if req.To != "file:///b/" || req.DataDir != "./rel" {
				t.Fatalf("req = %+v, want CLI flags only", req)
			}
			summary := testTakeoverSummary(t, TakeoverSourceExisting, false)
			summary.Parent = TakeoverParentCut{HistoryNumber: 1, CutTime: localUpTo}
			return TakeoverResult{
				Plan: TakeoverPlan{
					Summary:         summary,
					LocalStateUpTo:  opt.Some(localUpTo),
					LocalHistoryNum: 1,
					RunState:        TakeoverRunNone{},
					DestinationURL:  "file:///b",
					DataDir:         "/abs/rel",
				},
				DryRun: true,
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	got := stdout.String()
	for _, want := range []string{
		"Database:             019412a4-7c1b-7000-8000-112233445566",
		"Destination:          file:///b\n",
		"existing database directory (/abs/rel, currently history 1)",
		"includes local state in this directory up to 2026-12-28T14:18:42Z",
		"this cut is inside an unrestorable range and cannot be restored",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("stdout missing %q:\n%s", want, got)
		}
	}
	if strings.HasPrefix(strings.TrimSpace(got), "{") {
		t.Errorf("stdout = %q; OSMIA_FORMAT must not switch takeover to JSON", got)
	}
}

func TestTakeoverOutputJSONAndStateNotes(t *testing.T) {
	summary := testTakeoverSummary(t, TakeoverSourceExisting, true)
	summary.DiscardedFrom = opt.Some(time.Date(2026, 12, 28, 14, 10, 5, 4_000_000, time.UTC))
	summary.DiscardedTo = opt.Some(time.Date(2026, 12, 28, 14, 15, 9, 330_000_000, time.UTC))

	// Completed JSON formats history_id as hyphenated UUID.
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--expected-history", "1", "--yes", "--format", "json"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{Plan: TakeoverPlan{Summary: summary, RunState: TakeoverRunNone{}}}, nil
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

	// Verify distinct dry-run state notes across asked and won outcomes.
	for _, tc := range []struct {
		name     string
		state    TakeoverRunState
		runErr   error
		wantCode clidefs.ExitCode
		wantNote string
	}{
		{"asked free", TakeoverRunAsked{Outcome: AskedFree}, nil, clidefs.ExitCode0, "switch item is free"},
		{"asked closed", TakeoverRunAsked{Outcome: AskedClosed}, nil, clidefs.ExitCode0, "taken by a Close"},
		{"asked own", TakeoverRunAsked{Outcome: AskedOwn}, nil, clidefs.ExitCode0, "holds the own start"},
		{"asked lost", TakeoverRunAsked{Outcome: AskedLost}, errors.New("takeover lost"), clidefs.ExitCode1, "clear the takeover state back to none and exit with 1"},
		{"won own", TakeoverRunWon{Outcome: WonOwn}, nil, clidefs.ExitCode0, "check passed; start the server"},
		{"won lost", TakeoverRunWon{Outcome: WonLost}, errors.New("won lost"), clidefs.ExitCode1, "check failed: another start appeared"},
		{"won not checked", TakeoverRunWon{Outcome: WonNotChecked}, errors.New("wrong expected history"), clidefs.ExitCode1, "won (the destination was not checked)"},
		{"asked not checked", TakeoverRunAsked{Outcome: AskedNotChecked}, errors.New("wrong expected history"), clidefs.ExitCode1, "asked (the destination was not checked)"},
		{"won unconfirmed", TakeoverRunWon{Outcome: WonUnconfirmed}, errors.New("won unconfirmed"), clidefs.ExitCode1, "check failed: the own start could not be confirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout.Reset()
			stderr.Reset()
			code := Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--dry-run", "--format", "json"}, IO{
				Stdin:  strings.NewReader(""),
				Stdout: &stdout,
				Stderr: &stderr,
				Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
					return TakeoverResult{
						Plan: TakeoverPlan{
							Summary:        summary,
							RunState:       tc.state,
							DestinationURL: "file:///b",
							DataDir:        "/d",
						},
						DryRun: true,
					}, tc.runErr
				},
			})
			if code != tc.wantCode {
				t.Fatalf("exit = %d, want %d", code.Code(), tc.wantCode.Code())
			}
			if !strings.Contains(stderr.String(), tc.wantNote) {
				t.Errorf("stderr = %q, want substring %q", stderr.String(), tc.wantNote)
			}
			if tc.runErr != nil && stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty on JSON dry-run error", stdout.String())
			}
		})
	}

	// Dry-run in none state writes null history_id.
	stdout.Reset()
	stderr.Reset()
	drySummary := testTakeoverSummary(t, TakeoverSourceExisting, false)
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--dry-run", "--format", "json"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{Plan: TakeoverPlan{Summary: drySummary, RunState: TakeoverRunNone{}}, DryRun: true}, nil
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

func TestTakeoverPlanRendersNoParentReason(t *testing.T) {
	for reason, want := range map[TakeoverNoCutReason]string{
		TakeoverNoCutClosed:   "none (this directory's last confirmed backup is no longer kept)",
		TakeoverNoCutNoCommit: "none (no commit of this directory arrived at the destination)",
	} {
		summary := testTakeoverSummary(t, TakeoverSourceExisting, false)
		summary.Parent = TakeoverNoParent{Reason: reason}
		var out bytes.Buffer
		if err := writeTakeoverPlan(&out, TakeoverPlan{Summary: summary}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), want) {
			t.Errorf("plan for reason %d missing %q:\n%s", reason, want, out.String())
		}
	}
}

func TestTakeoverUploadProgressAndSwitchPairing(t *testing.T) {
	summary := testTakeoverSummary(t, TakeoverSourceRestored, true)
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/d", "--expected-history", "1", "--yes"}, IO{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
			req.OnUploadProgress(1024, 3072, 1, 3, 2)
			req.OnUploadProgress(2048, 3072, 2, 3, 2)
			req.OnUploadProgress(3072, 3072, 3, 3, 2)
			req.OnSwitchStart()
			req.OnSwitchDone(false)
			req.OnRetry(2, time.Date(2026, 12, 28, 15, 20, 11, 0, time.UTC))
			req.OnSwitchStart()
			req.OnSwitchDone(true)
			return TakeoverResult{Plan: TakeoverPlan{Summary: summary, RunState: TakeoverRunNone{}}}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("exit = %d, want 0", code.Code())
	}
	errOut := stderr.String()
	for _, want := range []string{
		"(1/3 shards)\n",
		"(2/3 shards)\n",
		"(3/3 shards)... done\n",
		"Switching active history... \nthe current server closed",
		"Switching active history... done\n",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("stderr missing %q:\n%s", want, errOut)
		}
	}
}

func TestTakeoverPromptAcceptRejectAndCancel(t *testing.T) {
	summary := testTakeoverSummary(t, TakeoverSourceRestored, true)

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
					ok, err := req.Confirm(TakeoverPlan{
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
					return TakeoverResult{Plan: TakeoverPlan{Summary: summary, RunState: TakeoverRunNone{}}}, nil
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

// The stop signal arrives while the question waits for a line, so the read is
// already blocked when the context ends.
func TestTakeoverPromptCancelDuringBlockedRead(t *testing.T) {
	// A pipe that a deadline can interrupt: the read is joined before the
	// command returns, so the reader goroutine is gone at once.
	t.Run("deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The write end stays open: only the deadline ends the read, so a
			// reader left behind fails the bubble.
			pr, _ := io.Pipe()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := readLineCtx(ctx, pr, func(at time.Time) error {
				if at.IsZero() {
					return nil
				}
				return pr.CloseWithError(os.ErrDeadlineExceeded)
			})
			if !errors.Is(err, ErrTakeoverCanceled) {
				t.Fatalf("err = %v, want ErrTakeoverCanceled", err)
			}
		})
	})
	// A terminal supports no deadline. A join would wait for a line forever,
	// which the bubble reports as a deadlock.
	t.Run("no_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pr, pw := io.Pipe()
			// Ends the reader goroutine that the call leaves behind.
			defer func() { _ = pw.Close() }()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := readLineCtx(ctx, pr, func(time.Time) error { return os.ErrNoDeadline })
			if !errors.Is(err, ErrTakeoverCanceled) {
				t.Fatalf("err = %v, want ErrTakeoverCanceled", err)
			}
		})
	})
	t.Run("os_pipe", func(t *testing.T) {
		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = pr.Close()
			_ = pw.Close()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// The probe runs right before the read starts, so the cancel lands
		// while the call is under way.
		_, err = readLineCtx(ctx, pr, func(at time.Time) error {
			err := pr.SetReadDeadline(at)
			if at.IsZero() {
				cancel()
			}
			return err
		})
		if !errors.Is(err, ErrTakeoverCanceled) {
			t.Fatalf("err = %v, want ErrTakeoverCanceled", err)
		}
	})
}

func TestTakeoverAllowLocalChangesFlagAndOutput(t *testing.T) {
	changeAt := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)
	restoredSummary := testTakeoverSummary(t, TakeoverSourceRestored, true)

	// Help documents --allow-local-changes.
	var stdout, stderr bytes.Buffer
	code := Run(t.Context(), []string{"takeover", "--help"}, IO{Stdout: &stdout, Stderr: &stderr})
	if code != clidefs.ExitCode0 {
		t.Fatalf("help exit = %d, want 0", code.Code())
	}
	if !strings.Contains(stdout.String(), "--allow-local-changes") {
		t.Errorf("help missing --allow-local-changes:\n%s", stdout.String())
	}

	// Restored directory without local changes prints the new Source directory line
	// and drops the old NOTE line.
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "./osmia-recovered", "--dry-run"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
			if req.AllowLocalChanges {
				t.Fatal("AllowLocalChanges = true without flag")
			}
			return TakeoverResult{
				Plan: TakeoverPlan{
					Summary:        restoredSummary,
					DestinationURL: "file:///b",
					DataDir:        "./osmia-recovered",
				},
				DryRun: true,
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("clean restored dry-run exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "Source directory:     restored directory (./osmia-recovered, no client writes since the restore)\n") {
		t.Errorf("clean restored stdout missing expected Source directory line:\n%s", stdout.String())
	}
	if strings.Contains(stdout.String(), "changes made in this directory after the restore are not checked") {
		t.Errorf("stdout still contains removed NOTE line:\n%s", stdout.String())
	}

	// Restored directory with local changes and --allow-local-changes prints the
	// millisecond timestamp in both table and JSON (with fields right before dry_run).
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "./osmia-rollback", "--allow-local-changes", "--dry-run"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(_ context.Context, req TakeoverRequest) (TakeoverResult, error) {
			if !req.AllowLocalChanges {
				t.Fatal("AllowLocalChanges = false with --allow-local-changes")
			}
			return TakeoverResult{
				Plan: TakeoverPlan{
					Summary:          restoredSummary,
					FirstLocalChange: opt.Some(changeAt),
					DestinationURL:   "file:///b",
					DataDir:          "./osmia-rollback",
				},
				DryRun: true,
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("allowed restored dry-run exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "Source directory:     restored directory (./osmia-rollback, changed by a client since 2026-12-28T15:02:11.480Z)\n") {
		t.Errorf("allowed restored stdout missing expected Source directory line:\n%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "./osmia-rollback", "--allow-local-changes", "--expected-history", "1", "--yes", "--format", "json"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{
				Plan: TakeoverPlan{
					Summary:          restoredSummary,
					FirstLocalChange: opt.Some(changeAt),
					RunState:         TakeoverRunNone{},
				},
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("allowed JSON exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	const wantSuffix = `"local_changes":true,"first_local_change":"2026-12-28T15:02:11.480Z","dry_run":false}`
	if !strings.Contains(stdout.String(), wantSuffix) {
		t.Errorf("JSON = %q, want suffix %q", stdout.String(), wantSuffix)
	}

	// Production / clean JSON includes false and null right before dry_run.
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "file:///b", "--data-dir", "/prod", "--expected-history", "1", "--yes", "--format", "json"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{
				Plan: TakeoverPlan{
					Summary:  testTakeoverSummary(t, TakeoverSourceExisting, true),
					RunState: TakeoverRunNone{},
				},
			}, nil
		},
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("existing JSON exit = %d, want 0 (stderr=%q)", code.Code(), stderr.String())
	}
	const wantCleanSuffix = `"local_changes":false,"first_local_change":null,"dry_run":false}`
	if !strings.Contains(stdout.String(), wantCleanSuffix) {
		t.Errorf("JSON = %q, want suffix %q", stdout.String(), wantCleanSuffix)
	}

	// LocalChangesError prints with the "osmia:" prefix and exits 1 (even on --dry-run).
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"takeover", "--to", "s3://my-bucket/prod", "--data-dir", "./osmia-rollback", "--dry-run"}, IO{
		Stdout: &stdout,
		Stderr: &stderr,
		Takeover: func(context.Context, TakeoverRequest) (TakeoverResult, error) {
			return TakeoverResult{DryRun: true}, NewLocalChangesError(errors.New(
				"data directory \"./osmia-rollback\" was changed by a client after the restore (first change at 2026-12-28T15:02:11.480Z)\n  To take over with these changes:\n    osmia takeover --to 's3://my-bucket/prod' --data-dir './osmia-rollback' --allow-local-changes\n  To take over without them, restore again into a new directory.",
			))
		},
	})
	if code != clidefs.ExitCode1 {
		t.Fatalf("LocalChangesError exit = %d, want 1", code.Code())
	}
	if !strings.HasPrefix(stderr.String(), "osmia: data directory \"./osmia-rollback\" was changed by a client after the restore (first change at 2026-12-28T15:02:11.480Z)\n") {
		t.Errorf("stderr = %q, want osmia: prefix and exact message", stderr.String())
	}
}
