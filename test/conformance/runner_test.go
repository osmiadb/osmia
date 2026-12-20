package conformance

import (
	"debug/buildinfo"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file check the runner itself: the build of osmia, the
// process helper, and the matrix.

func TestRunnerBuildsOsmia(t *testing.T) {
	parallel(t)
	for path, tags := range map[string]string{osmiaPath(t): "", osmiaTestPath(t): testBuildTag} {
		info, err := buildinfo.ReadFile(path)
		if err != nil {
			t.Fatalf("read the build information of %s: %v", path, err)
		}
		if info.Path != osmiaPackage {
			t.Errorf("%s is built from %q, want %q", path, info.Path, osmiaPackage)
		}
		settings := map[string]string{}
		for _, s := range info.Settings {
			settings[s.Key] = s.Value
		}
		wantSettings := map[string]string{"CGO_ENABLED": "0", "-trimpath": "true", "-tags": tags, "-race": ""}
		if raceDetector {
			wantSettings["CGO_ENABLED"], wantSettings["-race"] = "1", "true"
		}
		for key, want := range wantSettings {
			if got := settings[key]; got != want {
				t.Errorf("%s: build setting %s = %q, want %q", path, key, got, want)
			}
		}
	}
}

// TestRunnerListsTheSourcesOfOsmia checks that the sources hold the
// directories of packages that osmia imports and the files that give the
// versions of external modules.
func TestRunnerListsTheSourcesOfOsmia(t *testing.T) {
	parallel(t)
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"cmd/osmia", "internal/server", "internal/testkit/testport", "internal/gen/osmia/v1", "go.mod", "go.sum"} {
		if path := filepath.Join(root, filepath.FromSlash(name)); !slices.Contains(sources, path) {
			t.Errorf("the sources of osmia do not hold %s: %q", path, sources)
		}
	}
	for _, path := range sources {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("a source of osmia does not exist: %v", err)
		}
	}
}

func TestRunnerReportsBuildFailure(t *testing.T) {
	parallel(t)
	out := filepath.Join(t.TempDir(), "osmia")
	if err := build("github.com/osmiadb/osmia/cmd/missing", out, ""); err == nil {
		t.Fatal("build of a package that does not exist returned no error")
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("failed build left a file at %s: %v", out, err)
	}
}

func TestRunnerStartsOsmia(t *testing.T) {
	parallel(t)
	for name, start := range map[string]func(*testing.T, []string, []string) *process{
		"release":   startOsmia,
		"test-only": startOsmiaTest,
	} {
		t.Run(name, func(t *testing.T) {
			p := start(t, []string{badFlag}, nil)
			if code := p.wait(t); code != 3 {
				t.Errorf("osmia with an unknown flag exited with %d, want 3", code)
			}
			lines := p.logLines()
			if len(lines) != 1 || lines[0].fields["event"] != "startup_failed" {
				t.Errorf("osmia with an unknown flag wrote the log lines %q, want 1 line of startup_failed", lines)
			}
		})
	}
}

// badFlag is a flag that osmia does not have. With it, osmia does not start.
const badFlag = "--no-such-flag"

// TestRunnerProcessGetsArgumentsEnvironmentAndDirectory does not call
// parallel. It sets an environment variable of the test binary with
// t.Setenv, which a parallel test cannot call. It starts no osmia.
func TestRunnerProcessGetsArgumentsEnvironmentAndDirectory(t *testing.T) {
	if runsAsChild(t) {
		dir, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(childReport{Args: flag.Args(), Env: os.Environ(), Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stderr.Write(append(b, '\n')); err != nil {
			t.Fatal(err)
		}
		return
	}

	t.Setenv("OSMIA_LISTEN", "127.0.0.1:1")
	args := []string{"--data-dir", "a b", ""}
	path, argv, env := childCommand(t, append([]string{"--"}, args...)...)
	env = append(env, "OSMIA_LOG_LEVEL=debug")
	p := startProgram(t, path, argv, env)
	if code := p.wait(t); code != 0 {
		t.Fatalf("child exited with %d, want 0", code)
	}
	lines := p.stderrLines()
	if len(lines) != 1 {
		t.Fatalf("child wrote %d lines to stderr, want 1: %q", len(lines), lines)
	}
	var got childReport
	if err := json.Unmarshal([]byte(lines[0].text), &got); err != nil {
		t.Fatalf("decode the report of the child: %v", err)
	}
	if !slices.Equal(got.Args, args) {
		t.Errorf("child got arguments %q, want %q", got.Args, args)
	}
	if !slices.Equal(got.Env, env) {
		t.Errorf("child got environment %q, want %q", got.Env, env)
	}
	wantDir, err := filepath.EvalSymlinks(p.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Dir != wantDir {
		t.Errorf("child ran in %s, want %s", got.Dir, wantDir)
	}
}

// childReport is what the child of
// TestRunnerProcessGetsArgumentsEnvironmentAndDirectory writes to stderr.
type childReport struct {
	Args []string `json:"args"`
	Env  []string `json:"env"`
	Dir  string   `json:"dir"`
}

func TestRunnerProcessCollectsStderrLines(t *testing.T) {
	parallel(t)
	long := `{"message":"` + strings.Repeat("x", 100_000) + `"}`
	want := []outputLine{
		{text: `{"level":"info","event":"started"}`, fields: map[string]any{"level": "info", "event": "started"}},
		{text: "plain text"},
		{text: ""},
		{text: `[1,2]`},
		{text: `{"event":"a","event":"b"}`},
		{text: long, fields: map[string]any{"message": strings.Repeat("x", 100_000)}},
		{text: `{"level":"warn"}`, fields: map[string]any{"level": "warn"}},
	}
	if runsAsChild(t) {
		var b strings.Builder
		for _, l := range want {
			b.WriteString(l.text + "\n")
		}
		// The last line has no line break.
		out := strings.TrimSuffix(b.String(), "\n")
		if _, err := os.Stderr.WriteString(out); err != nil {
			t.Fatal(err)
		}
		// syscall.Exit skips the exit hooks of the test binary. They can write
		// to stderr, such as under go test -cover.
		syscall.Exit(3)
	}

	path, argv, env := childCommand(t)
	p := startProgram(t, path, argv, env)
	if code := p.wait(t); code != 3 {
		t.Errorf("child exited with %d, want 3", code)
	}
	got := p.stderrLines()
	if len(got) != len(want) {
		t.Fatalf("got %d lines, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].text != want[i].text || !reflect.DeepEqual(got[i].fields, want[i].fields) {
			t.Errorf("line %d = %.60q with fields %t, want %.60q with fields %t",
				i, got[i].text, got[i].fields != nil, want[i].text, want[i].fields != nil)
		}
	}
}

// TestRunnerProcessAwaitsLogLines checks the wait for log lines with a child
// that writes to stdout, where osmia writes its log.
func TestRunnerProcessAwaitsLogLines(t *testing.T) {
	parallel(t)
	const (
		ready = `{"event":"ready"}`
		other = `{"event":"other"}`

		readyAndExit  = "the line and an exit"
		otherAndExit  = "another line and an exit"
		readyAndNoEnd = "the line and no exit"
	)
	if runsAsChild(t) {
		line, code := ready, 0
		if flag.Arg(0) == otherAndExit {
			line, code = other, 3
		}
		if _, err := os.Stdout.WriteString(line + "\n"); err != nil {
			t.Fatal(err)
		}
		if flag.Arg(0) == readyAndNoEnd {
			// Wait for a signal that never comes, until the parent kills the
			// child.
			c := make(chan os.Signal, 1)
			signal.Notify(c, os.Interrupt)
			<-c
		}
		// syscall.Exit skips the exit hooks of the test binary, and the lines
		// that the test binary writes to stdout when a test ends.
		syscall.Exit(code)
	}

	path, argv, env := childCommand(t)
	isReady := func(lines []outputLine) bool { return slices.ContainsFunc(lines, eventLine("ready")) }
	t.Run("the line of a process that has exited", func(t *testing.T) {
		p := startProgram(t, path, append(slices.Clone(argv), readyAndExit), env)
		if code := p.wait(t); code != 0 {
			t.Fatalf("child exited with %d, want 0", code)
		}
		// The process wrote the line, and it has exited. The wait must take
		// the line, and must not report the exit.
		lines, ok := p.awaitLines(isReady)
		if !ok || len(lines) != 1 || lines[0].text != ready {
			t.Errorf("awaitLines = %q, %t, want the line %s and true", lines, ok, ready)
		}
	})
	t.Run("a process that exits without the line", func(t *testing.T) {
		p := startProgram(t, path, append(slices.Clone(argv), otherAndExit), env)
		lines, ok := p.awaitLines(isReady)
		if ok || len(lines) != 1 || lines[0].text != other {
			t.Errorf("awaitLines = %q, %t, want every line of the child and false", lines, ok)
		}
		if code := p.wait(t); code != 3 {
			t.Errorf("child exited with %d, want 3", code)
		}
	})
	t.Run("the line of a process that still runs", func(t *testing.T) {
		p := startProgram(t, path, append(slices.Clone(argv), readyAndNoEnd), env)
		lines, ok := p.awaitLines(isReady)
		if !ok || len(lines) != 1 || lines[0].text != ready {
			t.Errorf("awaitLines = %q, %t, want the line %s and true", lines, ok, ready)
		}
		select {
		case <-p.exited:
			t.Errorf("the child exited with %d, want a child that still runs", p.wait(t))
		default:
		}
	})
}

// TestRunnerProcessExitsWithin checks the wait for the exit of a process
// that has a limit of real time.
func TestRunnerProcessExitsWithin(t *testing.T) {
	parallel(t)
	const noExit = "no exit"
	if runsAsChild(t) {
		if flag.Arg(0) == noExit {
			// Wait for a signal that never comes, until the parent kills the
			// child.
			c := make(chan os.Signal, 1)
			signal.Notify(c, os.Interrupt)
			<-c
		}
		return
	}

	path, argv, env := childCommand(t)
	t.Run("a process that exits", func(t *testing.T) {
		p := startProgram(t, path, argv, env)
		// The limit is far away, so the exit of the child ends the wait.
		if !p.exitsWithin(time.Hour) {
			t.Errorf("exitsWithin reports no exit of a child that exits")
		}
		// The child has exited, so the limit does not matter.
		if !p.exitsWithin(0) {
			t.Errorf("exitsWithin with no time reports no exit of a child that has exited")
		}
	})
	t.Run("a process that still runs", func(t *testing.T) {
		p := startProgram(t, path, append(slices.Clone(argv), noExit), env)
		if p.exitsWithin(time.Millisecond) {
			t.Errorf("exitsWithin reports the exit of a child that still runs, with the exit code %d", p.wait(t))
		}
	})
}

// leftoverLimit is how long TestRunnerProcessEndsWithTheTestBinary waits for a
// process to end after its test binary ended. The kernel ends the process at
// once, so the test waits this long only when it fails.
const leftoverLimit = 10 * time.Second

// TestRunnerProcessEndsWithTheTestBinary checks that a process of the process
// helper does not run on after a test binary that ended without its cleanups,
// as a test binary ends at its time limit.
func TestRunnerProcessEndsWithTheTestBinary(t *testing.T) {
	parallel(t)
	const noExit = "no exit"
	if runsAsChild(t) {
		if flag.Arg(0) == noExit {
			// This is the process of the helper. It waits for a signal that
			// never comes.
			c := make(chan os.Signal, 1)
			signal.Notify(c, os.Interrupt)
			<-c
			return
		}
		// This is the test binary. Its process gets its stdout, so the stdout
		// stays open while the process runs. The test binary ends at once,
		// and runs no cleanup.
		path, argv, env := childCommand(t, noExit)
		p := startProgramTo(t, path, argv, env, os.Stdout)
		if _, err := fmt.Fprintln(os.Stderr, p.proc.Pid()); err != nil {
			t.Fatal(err)
		}
		syscall.Exit(2)
	}
	if !procrunner.EndsWithTestBinary {
		t.Skip("on this operating system, the process helper cannot end its processes with the test binary")
	}

	path, argv, env := childCommand(t)
	p := startProgram(t, path, argv, env)
	// The output of the child ends when its process has ended too.
	if p.exitsWithin(leftoverLimit) {
		if code := p.wait(t); code != 2 {
			t.Errorf("the child exited with %d, want 2", code)
		}
		return
	}
	// The process still runs. The test kills it, so that it leaves nothing.
	lines := p.stderrLines()
	if len(lines) != 1 {
		t.Fatalf("the child wrote %q to stderr, want the PID of its process", lines)
	}
	pid, err := strconv.Atoi(lines[0].text)
	if err != nil {
		t.Fatalf("the child wrote %q to stderr, want the PID of its process", lines[0].text)
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Errorf("kill the process %d that the child left: %v", pid, err)
	}
	t.Fatalf("the process %d of a test binary still runs %s after the test binary ended", pid, leftoverLimit)
}

func TestRunnerProcessStopsWhenTestEnds(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		// Wait for a signal that never comes, until the parent kills the child.
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt)
		<-c
		return
	}

	path, argv, env := childCommand(t)
	var p *process
	t.Run("start", func(t *testing.T) {
		p = startProgram(t, path, argv, env)
	})
	select {
	case <-p.exited:
	default:
		t.Fatal("the process still runs after the test that started it ended")
	}
	if code := p.wait(t); code != -1 {
		t.Errorf("process exited with %d, want -1 because a signal ended it", code)
	}
}

func TestRunnerMatrixNames(t *testing.T) {
	parallel(t)
	tests := []struct {
		name     string
		scenario scenario
		want     []string
	}{
		{
			name: "every value",
			scenario: scenario{
				entry:     AllEntryPoints(),
				config:    AllConfigs(),
				send:      EachSendMode(),
				skipAudit: true,
			},
			want: []string{
				"grpc,in-memory,batch",
				"grpc,in-memory,interactive",
				"grpc,single-node,batch",
				"grpc,single-node,interactive",
				"http-json,in-memory,batch",
				"http-json,single-node,batch",
			},
		},
		{
			name: "some values",
			scenario: scenario{
				entry:     GRPCOnly("synthetic matrix test"),
				config:    AllConfigs(),
				send:      NoTransactions("synthetic matrix test"),
				skipAudit: true,
			},
			want: []string{"grpc,in-memory", "grpc,single-node"},
		},
		{
			name: "no axis",
			scenario: scenario{
				entry:     NoEntryPoint("synthetic matrix test"),
				config:    NoConfig("synthetic matrix test"),
				send:      NoTransactions("synthetic matrix test"),
				skipAudit: true,
			},
			want: []string{""},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var names []string
			for _, c := range tt.scenario.combinations() {
				names = append(names, c.name())
			}
			if !slices.Equal(names, tt.want) {
				t.Errorf("the combinations are %q, want %q", names, tt.want)
			}

			// The subtests of the combinations run at the same time, and
			// end before the cleanups of t.
			var mu sync.Mutex
			var got []string
			s := tt.scenario
			s.run = func(st *testing.T, _ combination) {
				mu.Lock()
				defer mu.Unlock()
				got = append(got, strings.TrimPrefix(strings.TrimPrefix(st.Name(), t.Name()), "/"))
			}
			t.Cleanup(func() {
				mu.Lock()
				defer mu.Unlock()
				slices.Sort(got)
				want := slices.Sorted(slices.Values(tt.want))
				if !slices.Equal(got, want) {
					t.Errorf("ran %q, want %q", got, want)
				}
			})
			runScenario(t, s)
		})
	}
}

func TestRunnerMatrixReportsFailures(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		t.Run("failing", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    InMemoryOnly("deliberate"),
				send:      EachSendMode(),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					if c.sendMode == sendInteractive {
						t.Error("deliberate failure")
					}
				},
			})
		})
		t.Run("empty", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     HTTPJSONOnly("deliberate"),
				config:    NoConfig("deliberate"),
				send:      InteractiveOnly("deliberate"),
				skipAudit: true,
				run:       func(*testing.T, combination) {},
			})
		})
		t.Run("batch only", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				config:    InMemoryOnly("deliberate"),
				send:      BatchOnly("deliberate"),
				skipAudit: true,
				run: func(t *testing.T, c combination) {
					if c.sendMode != sendBatch {
						t.Errorf("the combination %s runs, want only the batch mode", c.name())
					}
				},
			})
		})
		t.Run("one configuration with no reason", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     GRPCOnly("deliberate"),
				config:    DiskOnly(""),
				send:      NoTransactions("deliberate"),
				skipAudit: true,
				run:       func(*testing.T, combination) {},
			})
		})
		t.Run("one send mode with no reason", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     GRPCOnly("deliberate"),
				config:    NoConfig("deliberate"),
				send:      BatchOnly(""),
				skipAudit: true,
				run:       func(*testing.T, combination) {},
			})
		})
		t.Run("one entry point with no reason", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     GRPCOnly(""),
				config:    NoConfig("deliberate"),
				send:      NoTransactions("deliberate"),
				skipAudit: true,
				run:       func(*testing.T, combination) {},
			})
		})
		t.Run("undeclared axis", func(t *testing.T) {
			runScenario(t, scenario{
				entry:     AllEntryPoints(),
				send:      NoTransactions("deliberate"),
				skipAudit: true,
				run:       func(*testing.T, combination) {},
			})
		})
		return
	}

	path, argv, env := childCommand(t, "-test.v")
	cmd := exec.Command(path, argv...)
	cmd.Env = env
	out, err := cmd.Output()
	if exitErr, ok := errors.AsType[*exec.ExitError](err); !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("child returned %v, want exit code 1\n%s", err, out)
	}
	got := map[string]string{}
	for _, m := range regexp.MustCompile(`(?m)^\s*--- (\w+): (\S+) `).FindAllSubmatch(out, -1) {
		got[string(m[2])] = string(m[1])
	}
	name := t.Name()
	want := map[string]string{
		name:                                   "FAIL",
		name + "/failing":                      "FAIL",
		name + "/failing/grpc,in-memory,batch": "PASS",
		name + "/failing/grpc,in-memory,interactive": "FAIL",
		name + "/failing/http-json,in-memory,batch":  "PASS",
		name + "/empty":                                 "FAIL",
		name + "/batch_only":                            "PASS",
		name + "/batch_only/grpc,in-memory,batch":       "PASS",
		name + "/batch_only/grpc,in-memory,interactive": "SKIP",
		name + "/batch_only/http-json,in-memory,batch":  "PASS",
		name + "/one_configuration_with_no_reason":      "FAIL",
		name + "/one_send_mode_with_no_reason":          "FAIL",
		name + "/one_entry_point_with_no_reason":        "FAIL",
		name + "/undeclared_axis":                       "FAIL",
	}
	if !maps.Equal(got, want) {
		t.Errorf("child reported %v, want %v\n%s", got, want, out)
	}
}

// combinationAudit catches scenarios that declare interactive send mode without
// opening a Transaction stream, bypass startIn with startServer, or never send
// RPCs over their declared entry point; startReadOnlyIn catches blocked
// mutating RPCs and post-setup writes.
func TestCombinationAuditAndReadOnlyGuardCatchViolations(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		t.Run("unused interactive", func(t *testing.T) {
			runScenario(t, scenario{
				entry:  GRPCOnly("audit unit test"),
				config: InMemoryOnly("audit unit test"),
				send:   InteractiveOnly("audit unit test"),
				run: func(t *testing.T, c combination) {
					s := startIn(t, c.configuration)
					cl := newClient(t, s, c.entryPoint)
					// Sends only GetServerInfo and never opens a Transaction stream.
					cl.getServerInfo(t)
				},
			})
		})
		t.Run("bypassed startServer", func(t *testing.T) {
			runScenario(t, scenario{
				entry:  GRPCOnly("audit unit test"),
				config: InMemoryOnly("audit unit test"),
				send:   NoTransactions("audit unit test"),
				run: func(t *testing.T, c combination) {
					s := startServer(t)
					cl := newClient(t, s, c.entryPoint)
					cl.getServerInfo(t)
				},
			})
		})
		t.Run("dead entryPoint", func(t *testing.T) {
			runScenario(t, scenario{
				entry:  GRPCOnly("audit unit test"),
				config: InMemoryOnly("audit unit test"),
				send:   NoTransactions("audit unit test"),
				run: func(t *testing.T, c combination) {
					_ = startIn(t, c.configuration)
				},
			})
		})
		t.Run("readonly blocks mutating rpc", func(t *testing.T) {
			startReadOnlyIn(t, scenario{
				entry:  GRPCOnly("audit unit test"),
				config: InMemoryOnly("audit unit test"),
				send:   NoTransactions("audit unit test"),
				run: func(t *testing.T, c combination) {
					s := startIn(t, c.configuration)
					cl := newClient(t, s, c.entryPoint)
					_, _ = cl.db.Extend(t.Context(), &osmiav1.ExtendRequest{})
				},
			}, nil)
		})
		t.Run("readonly catches post-setup write", func(t *testing.T) {
			startReadOnlyIn(t, scenario{
				entry:  GRPCOnly("audit unit test"),
				config: InMemoryOnly("audit unit test"),
				send:   BatchOnly("audit unit test"),
				run: func(t *testing.T, c combination) {
					s := startIn(t, c.configuration)
					cl := newClient(t, s, c.entryPoint)
					cl.batch(t, sqlStep("INSERT INTO ro_audit (id) VALUES (1)"))
				},
			}, func(t *testing.T, admin *client) {
				admin.execDDL(t, sqlStep("CREATE TABLE ro_audit (id INT64, PRIMARY KEY (id))"))
			})
		})
		return
	}

	// The child runs with an unbounded admission and starts up to one osmia
	// server at a time across sequential subtests.
	admission.AdmitWeight(t, serverWeight(false))
	path, argv, env := childCommand(t, "-test.v")
	cmd := exec.Command(path, argv...)
	cmd.Env = env
	out, err := cmd.Output()
	if exitErr, ok := errors.AsType[*exec.ExitError](err); !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("child returned %v, want exit code 1\n%s", err, out)
	}
	got := map[string]string{}
	for _, m := range regexp.MustCompile(`(?m)^\s*--- (\w+): ([^/\s]+/[^/\s]+) `).FindAllSubmatch(out, -1) {
		got[string(m[2])] = string(m[1])
	}
	name := t.Name()
	want := map[string]string{
		name + "/unused_interactive":                "FAIL",
		name + "/bypassed_startServer":              "FAIL",
		name + "/dead_entryPoint":                   "FAIL",
		name + "/readonly_blocks_mutating_rpc":      "FAIL",
		name + "/readonly_catches_post-setup_write": "FAIL",
	}
	if !maps.Equal(got, want) {
		t.Errorf("child reported %v, want %v\n%s", got, want, out)
	}
	text := string(out)
	for _, needle := range []string{
		"opened 0 Transaction streams",
		"called startServer() directly",
		"sent 0 RPCs over it",
		"readOnlyGuard: mutating RPC",
		"server state mutated after setup",
	} {
		if !strings.Contains(text, needle) {
			t.Errorf("child output missing expected audit diagnostic %q\n%s", needle, text)
		}
	}
}

func TestRunnerStartProgramRequiresAdmission(t *testing.T) {
	parallel(t)
	if runsAsChild(t) {
		admission = procrunner.NewAdmission(serverWeight(false))
		startProgramTo(t, osmiaPath(t), []string{"--in-memory"}, osmiaEnv(nil), nil)
		return
	}
	path, argv, env := childCommand(t)
	p := startProgram(t, path, argv, env)
	if code := p.wait(t); code != 1 {
		t.Fatalf("child exited with %d, want 1", code)
	}
	if !slices.ContainsFunc(p.stdoutLines(), func(l outputLine) bool {
		return strings.Contains(l.text, "without an active admission reservation")
	}) {
		t.Errorf("child stdout missing admission guard message: %q", p.stdoutLines())
	}
}

// A client takes the send mode of the combination that its test runs, also
// in a subtest of the combination. Outside a scenario, it sends batches. In
// a scenario that declares no send mode, it sends no transaction.
func TestRunnerMatrixGivesTheClientTheSendMode(t *testing.T) {
	parallel(t)
	if m := modeOf(t); m != sendBatch {
		t.Errorf("the send mode outside a scenario is %q, want %q", m, sendBatch)
	}
	t.Run("each send mode", func(t *testing.T) {
		runScenario(t, scenario{
			entry:     GRPCOnly("synthetic send mode test"),
			config:    NoConfig("synthetic send mode test"),
			send:      EachSendMode(),
			skipAudit: true,
			run: func(t *testing.T, c combination) {
				t.Run("step", func(t *testing.T) {
					if m := modeOf(t); m != c.sendMode {
						t.Errorf("the send mode in %s is %q, want %q", c.name(), m, c.sendMode)
					}
				})
			},
		})
	})
	t.Run("no send mode", func(t *testing.T) {
		runScenario(t, scenario{
			entry:     GRPCOnly("synthetic send mode test"),
			config:    NoConfig("synthetic send mode test"),
			send:      NoTransactions("synthetic send mode test"),
			skipAudit: true,
			run: func(t *testing.T, _ combination) {
				_, err := (&client{mode: modeOf(t)}).send(t.Context(), sqlBatch("SELECT 1"))
				if !errors.Is(err, errNoSendMode) {
					t.Errorf("a transaction of a scenario with no send mode = %v, want %v", err, errNoSendMode)
				}
			},
		})
	})
}
