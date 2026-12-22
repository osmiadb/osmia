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
		{env: []string{"GOMEMLIMIT=3GiB", "GOMEMLIMIT="}, want: []string{"GOMEMLIMIT=3GiB", "GOMEMLIMIT=", ours}},
		{env: []string{"GOMEMLIMIT=", "GOMEMLIMIT=3GiB"}, want: []string{"GOMEMLIMIT=", "GOMEMLIMIT=3GiB"}},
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

// TestTheServerMemoryEnvDoesNotShareItsArgument checks that appending to the
// result of serverMemoryEnv does not change the spare capacity of the
// argument, whether or not the argument gives a limit.
func TestTheServerMemoryEnvDoesNotShareItsArgument(t *testing.T) {
	for _, given := range []string{"GOMEMLIMIT=3GiB", "GOMEMLIMIT="} {
		env := make([]string, 1, 4)
		env[0] = given
		got := serverMemoryEnv(env)
		got = append(got, "B=2")
		if spare := env[:cap(env)][len(env):]; slices.ContainsFunc(spare, func(v string) bool { return v != "" }) {
			t.Errorf("serverMemoryEnv(%q) result shares the array of its argument: %q", given, env[:cap(env)])
		}
		_ = got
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
	m, err := readMetrics(Context(t), p.addr, authIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	if got := m.sum("osmia_memory_limit_bytes", nil); got != serverMemoryLimit {
		t.Errorf("osmia_memory_limit_bytes of the server process is %v, want %d", got, serverMemoryLimit)
	}
}
