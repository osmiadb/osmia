package conformance

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// startDiskServer starts the osmia binary without --in-memory, on a port of
// 127.0.0.1 that the operating system chooses, with args and env. See
// awaitServer.
func startDiskServer(t *testing.T, args, env []string) *osmiaServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	return awaitServer(t, startOsmia(t, append([]string{"--listen", listenAnyPort}, args...), env))
}

// stopDiskServer stops the server s with SIGTERM. It fails the test when the
// server does not exit with 0, or does not write the line of server_stopped.
func stopDiskServer(t *testing.T, s *osmiaServer) {
	t.Helper()
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0: %q", code, s.p.logLines())
	}
	if !slices.ContainsFunc(s.p.logLines(), func(l outputLine) bool { return l.fields["event"] == "server_stopped" }) {
		t.Fatalf("osmia wrote no line of server_stopped: %q", s.p.logLines())
	}
}

// checkDataDir fails the test when dir is not a directory that holds files.
func checkDataDir(t *testing.T, dir string) {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the data directory %s: %v", dir, err)
	}
	if len(names) == 0 {
		t.Fatalf("the data directory %s is empty", dir)
	}
}

// Without --data-dir and without --in-memory, the server keeps its data in
// ./osmia-data of the working directory. It writes nothing to the temporary
// directory of the operating system, and it writes no warning that it does
// not persist the data.
func TestDataDirDefaultIsInTheWorkingDirectory(t *testing.T) {
	parallel(t)
	tmp := t.TempDir()
	s := startDiskServer(t, nil, []string{"TMPDIR=" + tmp})
	checkDataDir(t, filepath.Join(s.p.dir, "osmia-data"))
	stopDiskServer(t, s)
	if names, err := os.ReadDir(tmp); err != nil || len(names) != 0 {
		t.Errorf("the temporary directory of the server holds %v (error %v), want nothing", names, err)
	}
	for _, l := range s.p.logLines() {
		if l.fields["event"] == "in_memory_mode" {
			t.Errorf("the server without --in-memory wrote the line of in_memory_mode: %q", l.text)
		}
	}
}

// --data-dir and OSMIA_DATA_DIR name the data directory. The server makes it
// and its missing parents. A server that stopped starts again on the same
// data directory. Two servers do not run on one data directory.
func TestDataDirNamesTheDirectory(t *testing.T) {
	parallel(t)
	for name, src := range map[string]func(dir string) (args, env []string){
		"flag":                 func(dir string) ([]string, []string) { return []string{"--data-dir", dir}, nil },
		"environment variable": func(dir string) ([]string, []string) { return nil, []string{"OSMIA_DATA_DIR=" + dir} },
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "a", "b")
			args, env := src(dir)
			first := startDiskServer(t, args, env)
			checkDataDir(t, dir)
			if _, err := os.Stat(filepath.Join(first.p.dir, "osmia-data")); err == nil {
				t.Errorf("the server made the default data directory, also with %s", dir)
			}
			configRefused(t, append([]string{"--listen", listenAnyPort}, args...), env)
			stopDiskServer(t, first)

			second := startDiskServer(t, args, env)
			stopDiskServer(t, second)
		})
	}
}

// The server does not start when the data directory is a file that is not a
// directory.
func TestDataDirRefusesAFile(t *testing.T) {
	parallel(t)
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the file: %v", err)
	}
	configRefused(t, []string{"--listen", listenAnyPort, "--data-dir", path}, nil)
}

// The test service works only on a server that started with --in-memory. A
// server that keeps its data on the disk refuses each of its requests with
// INVALID_STATE.
func TestTestServiceRefusesAServerWithoutInMemory(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("TestService is refused only on a server without --in-memory"),
		send:   NoTransactions("calls TestService only"),
		run: func(t *testing.T, c combination) {
			s := startDiskServer(t, []string{"--data-dir", t.TempDir()}, nil)
			cl := newClient(t, s, c.entryPoint)
			var got []outcome
			res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)})
			got = append(got, record(t, "AdvanceClock", res, err))
			fr, err := cl.test.FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{})
			got = append(got, record(t, "FreezeClock", fr, err))
			un, err := cl.test.UnfreezeClock(t.Context(), &osmiav1.UnfreezeClockRequest{})
			got = append(got, record(t, "UnfreezeClock", un, err))
			rd, err := cl.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
			got = append(got, record(t, "GetClock", rd, err))
			ab, err := cl.test.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{
				Spec: &osmiav1.BoundaryRuleSpec{
					Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true},
					Effect: &osmiav1.BoundaryRuleSpec_TxConflict{
						TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY},
					},
				},
			})
			got = append(got, record(t, "AddBoundaryRule", ab, err))
			rb, err := cl.test.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: 1})
			got = append(got, record(t, "RemoveBoundaryRule", rb, err))
			lb, err := cl.test.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{})
			got = append(got, record(t, "ListBoundaryRules", lb, err))
			cb, err := cl.test.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{})
			got = append(got, record(t, "ClearBoundaryRules", cb, err))
			for _, o := range got {
				if o.code != connect.CodeFailedPrecondition || o.reason != "INVALID_STATE" || len(o.metadata) != 0 {
					t.Errorf("%s on a server without --in-memory = %+v, want FAILED_PRECONDITION with INVALID_STATE and no metadata", o.method, o)
				}
			}
		},
	})
}

// After SIGTERM, the server writes out the WAL, and then exits with 0. The
// next server on the same data directory opens the WAL that it left.
func TestShutdownWritesOutTheWALBeforeExit(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	for range 3 {
		s := startDiskServer(t, []string{"--data-dir", dir}, nil)
		stopDiskServer(t, s)
	}
	checkDataDir(t, dir)
}
