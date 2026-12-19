package harness

import (
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
)

// TestTheServerMemoryEnvKeepsAGivenLimit checks that serverMemoryEnv adds
// the limit of the harness to an environment without GOMEMLIMIT, or with an
// empty one, after it, and keeps the environment that gives a limit.
func TestTheServerMemoryEnvKeepsAGivenLimit(t *testing.T) {
	ours := "GOMEMLIMIT=" + strconv.Itoa(serverMemoryLimit)
	for _, tc := range []struct {
		env, want []string
	}{
		{env: []string{"A=1"}, want: []string{"A=1", ours}},
		{env: []string{"GOMEMLIMIT=", "A=1"}, want: []string{"GOMEMLIMIT=", "A=1", ours}},
		{env: []string{"GOMEMLIMIT=3GiB", "A=1"}, want: []string{"GOMEMLIMIT=3GiB", "A=1"}},
	} {
		env := slices.Clone(tc.env)
		if got := serverMemoryEnv(env); !slices.Equal(got, tc.want) {
			t.Errorf("serverMemoryEnv(%q) = %q, want %q", tc.env, got, tc.want)
		}
		if !slices.Equal(env, tc.env) {
			t.Errorf("serverMemoryEnv(%q) changed its argument to %q", tc.env, env)
		}
	}
}

// TestAServerProcessRunsWithTheMemoryLimitOfTheHarness checks that a server
// process of the harness runs with the memory limit serverMemoryLimit, which
// gives its node a memory budget, and so a pool of the memtables of its
// storage engines: the gauge osmia_memory_limit_bytes shows the limit that
// the process passed to the server.
func TestAServerProcessRunsWithTheMemoryLimitOfTheHarness(t *testing.T) {
	NeedProcesses(t)
	// An empty GOMEMLIMIT gives no limit, so the harness gives its own.
	t.Setenv("GOMEMLIMIT", "")
	dir := t.TempDir()
	p, err := startServer(Context(t), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data"))}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.addr == "" {
		t.Fatalf("the server did not start: %s", p.stdout())
	}
	defer func() {
		if _, _, err := endServer(p, dir, 0, syscall.SIGTERM); err != nil {
			t.Error(err)
		}
	}()
	m, err := readMetrics(Context(t), p.addr)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.sum("osmia_memory_limit_bytes", nil); got != serverMemoryLimit {
		t.Errorf("osmia_memory_limit_bytes of the server process is %v, want %d", got, serverMemoryLimit)
	}
}
