// Package conformance holds the conformance tests of OsmiaDB. Each test
// checks one rule of the specification. It operates the osmia binary only
// through its public entry points, and observes only what they return.
//
// TestMain builds two osmia binaries once for the test run: the release build,
// and the test-only build with the ports for tests. The tests start them with
// startOsmia and startOsmiaTest, and run one scenario across combinations of entry point,
// configuration, and send mode with runScenario. The tests whose names start
// with TestRunner check these helpers, not a rule.
//
// Each test calls parallel first, and runs at the same time as the other
// tests, as many at once as the memory of the machine holds: see admission.
// runScenario runs the combinations at the same time too. So a test starts
// its own servers, and changes nothing that another test uses.
package conformance

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// osmiaPackage is the import path of the osmia command.
const osmiaPackage = "github.com/osmiadb/osmia/cmd/osmia"

// testBuildTag is the build tag of the test-only build.
const testBuildTag = "osmiatest"

// releasePath and testOnlyPath are the paths of the release binary and of the
// test-only binary that TestMain builds. A test gets them from osmiaPath and
// osmiaTestPath.
var releasePath, testOnlyPath string

// sources are the directories and the files of the repository that the osmia
// binaries are built from. See osmiaSources.
var sources []string

// childEnv names the environment variable that makes the test binary run as
// the child process of a self-test. Its value is the name of that self-test.
// A child does not build osmia.
const (
	childEnv         = "CONFORMANCE_CHILD"
	childReleaseEnv  = "CONFORMANCE_CHILD_OSMIA"
	childTestOnlyEnv = "CONFORMANCE_CHILD_OSMIA_TEST"
)

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		releasePath = os.Getenv(childReleaseEnv)
		testOnlyPath = os.Getenv(childTestOnlyEnv)
		// A child runs one test, which its parent admitted.
		admission = procrunner.NewAdmission(0)
		os.Exit(leakcheck.Run(m))
	}
	code, err := runWithOsmia(m)
	if err != nil {
		if _, werr := fmt.Fprintf(os.Stderr, "conformance: %v\n", err); werr != nil {
			os.Exit(2)
		}
		os.Exit(1)
	}
	os.Exit(code)
}

// runWithOsmia builds both osmia binaries into a temporary directory, runs the
// tests, and removes the directory.
func runWithOsmia(m *testing.M) (code int, err error) {
	dir, err := os.MkdirTemp("", "osmia-conformance-")
	if err != nil {
		return 0, fmt.Errorf("create a directory for the osmia binary: %w", err)
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil {
			err = errors.Join(err, fmt.Errorf("remove the directory of the osmia binary: %w", rerr))
		}
	}()
	releasePath = filepath.Join(dir, "osmia")
	if err := build(osmiaPackage, releasePath, ""); err != nil {
		return 0, err
	}
	testOnlyPath = filepath.Join(dir, "osmia-test")
	if err := build(osmiaPackage, testOnlyPath, testBuildTag); err != nil {
		return 0, err
	}
	if sources, err = osmiaSources(); err != nil {
		return 0, err
	}
	return leakcheck.Run(m), nil
}

// osmiaPath returns the path of the release binary. The result of the test
// then depends on the sources of osmia: see dependOnSources.
func osmiaPath(t *testing.T) string {
	t.Helper()
	dependOnSources(t)
	return releasePath
}

// osmiaTestPath returns the path of the test-only binary. The result of the
// test then depends on the sources of osmia: see dependOnSources.
func osmiaTestPath(t *testing.T) string {
	t.Helper()
	dependOnSources(t)
	return testOnlyPath
}

// dependOnSources makes the result of the test depend on the sources of
// osmia. "go test" keeps the result of a run of the tests. It gives that
// result again while the test binary, and each file and directory of the
// repository that the tests opened, are the same. The test binary does not
// import the packages of osmia: the tests build osmia with "go build". So a
// test that uses an osmia binary opens the sources here. After a change of
// the sources, "go test" then runs the tests, and does not give the result
// of the osmia before the change.
func dependOnSources(t *testing.T) {
	t.Helper()
	if err := openSources(); err != nil {
		t.Fatalf("open the sources of osmia: %v", err)
	}
}

// openSources opens each of the sources once in the test binary.
var openSources = sync.OnceValue(func() error {
	for _, path := range sources {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
})

// osmiaSources returns the directories and the files of the repository that
// the osmia binaries are built from: the directory of each package of the
// repository that osmia imports, in either build, and the files that give
// the versions of the packages from other repositories.
func osmiaSources() ([]string, error) {
	var out []string
	add := func(path string) {
		if !slices.Contains(out, path) {
			out = append(out, path)
		}
	}
	// The directory of each package of the module, and the go.mod file.
	const format = `{{with .Module}}{{if .Main}}{{$.Dir}}{{"\n"}}{{.GoMod}}{{end}}{{end}}`
	for _, tags := range []string{"", testBuildTag} {
		lines, err := goOutput("list", "-deps", "-tags", tags, "-f", format, osmiaPackage)
		if err != nil {
			return nil, err
		}
		for _, line := range lines {
			add(line)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("go list names no package of the repository that %s imports", osmiaPackage)
	}
	// The checksum file next to go.mod, when the module uses packages from
	// other repositories.
	var more []string
	for _, path := range out {
		if dir, ok := strings.CutSuffix(path, "go.mod"); ok {
			more = append(more, dir+"go.sum")
		}
	}
	for _, path := range more {
		if _, err := os.Stat(path); err == nil {
			add(path)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return out, nil
}

// goOutput runs the go command with args, and returns the lines of its
// output that are not empty.
func goOutput(args ...string) ([]string, error) {
	output, err := exec.Command("go", args...).Output()
	if err != nil {
		var stderr []byte
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr = ee.Stderr
		}
		return nil, fmt.Errorf("go %s: %w\n%s", strings.Join(args, " "), err, stderr)
	}
	var lines []string
	for _, line := range strings.Split(string(output), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines, nil
}

// build builds the Go package pkg into the file out, without cgo, as the
// release build does. When tags is not empty, it is the value of -tags.
//
// When the test binary has the race detector, build gives it to the package
// too. The detector then checks the server, and not only the tests. The race
// detector needs cgo.
func build(pkg, out, tags string) error {
	args := []string{"build", "-trimpath", "-o", out}
	cgo := "0"
	if raceDetector {
		args = append(args, "-race")
		cgo = "1"
	}
	if tags != "" {
		args = append(args, "-tags", tags)
	}
	cmd := exec.Command("go", append(args, pkg)...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED="+cgo)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build %s: %w\n%s", pkg, err, output)
	}
	return nil
}

// childMemoryLimit is the GOMEMLIMIT of each osmia process that a test
// starts, unless the test gives GOMEMLIMIT itself. Without GOMEMLIMIT, a
// server sets its memory limit to 75 percent of the memory of the runner,
// so its garbage collector runs only when its heap has doubled. Many
// servers run at once, and their heaps together can pass the memory of the
// runner.
//
// The limit comes from the peaks of the resident memory of each server in
// a run of every test with -large-all and without the race detector. Without
// a limit, half of the servers stay under 30 MiB, 99 percent under 810 MiB,
// and the tests of the limits of the catalog reach 4 GiB. With 2 GiB, those
// tests reach 2.4 GiB and take about 15 percent longer; with 1.5 GiB, they
// still reach 2.1 GiB and take 45 percent longer. With 1 GiB, the garbage
// collectors of the servers of large values run without a stop, and the
// servers miss the pings of their clients. The limit is also the memory
// budget of the server, which sizes the cache of its storage engine. 2 GiB
// keeps that budget far above the fixed limits of the memory of the engine,
// such as the 64 MiB of the memtables that snapshots hold.
const childMemoryLimit = "2GiB"

const (
	// serverMemory is the admission weight of one osmia process without the
	// race detector: childMemoryLimit (2 GiB).
	serverMemory procrunner.MemoryBytes = 2 << 30
	// largeServerMemory is the admission weight of one osmia process in a
	// scenario that sets large without the race detector. On a 16 GiB runner
	// (12 GiB budget), this allows at most three large scenarios at once,
	// matching the ~2.4 GiB server peak plus client memory.
	largeServerMemory procrunner.MemoryBytes = 4 << 30
	// raceServerMemory is the admission weight of one osmia process with the
	// race detector (up to ~5 GiB RSS per server). On a 16 GiB runner
	// (12 GiB budget), this allows at most two single-server -race tests at
	// once and clamps 3-node -race tests (15 GiB) to the full budget so they
	// run exclusively.
	raceServerMemory procrunner.MemoryBytes = 5 << 30
)

// serverWeight returns the upfront admission weight for one osmia server.
// Large scenarios under the race detector reserve the full budget so they run
// exclusively; without the race detector, they reserve at least a quarter of
// the budget (and at least largeServerMemory) to bound CPU and memory use.
func serverWeight(large bool) procrunner.MemoryBytes {
	budget := admission.Budget()
	if raceDetector {
		if large && budget > 0 {
			return budget
		}
		return raceServerMemory
	}
	if large {
		if budget > 0 {
			return max(largeServerMemory, budget/4)
		}
		return largeServerMemory
	}
	return serverMemory
}

// admission bounds the total weight of the leaf tests that run osmia processes
// at the same time, so that their processes together fit in the memory of the
// machine. Each leaf test reserves its full weight upfront; see runScenario
// and startReadOnlyIn. It has no bound in a child process of a self-test.
var admission = newDefaultAdmission()

func newDefaultAdmission() *procrunner.Admission {
	budget, ok := procrunner.MachineMemoryBudget()
	if !ok {
		return procrunner.NewAdmission(0)
	}
	return procrunner.NewAdmission(budget)
}

// osmiaEnv returns env, with GOMEMLIMIT=childMemoryLimit added unless env
// sets GOMEMLIMIT. A test gives it as the environment of each osmia process
// that it starts.
func osmiaEnv(env []string) []string {
	for _, v := range env {
		if strings.HasPrefix(v, "GOMEMLIMIT=") {
			return env
		}
	}
	return append(slices.Clone(env), "GOMEMLIMIT="+childMemoryLimit)
}

// runsAsChild reports whether the test binary runs as the child process of
// the self-test t.
func runsAsChild(t *testing.T) bool {
	return os.Getenv(childEnv) == t.Name()
}

// childCommand returns the path, the arguments, and the environment that run
// the test binary as the child process of the self-test t. The child runs
// only t. It gets args after the flag that selects t. t must be a top-level
// test, because the child runs the same function with the same name.
func childCommand(t *testing.T, args ...string) (path string, argv, env []string) {
	t.Helper()
	path, err := os.Executable()
	if err != nil {
		t.Fatalf("find the test binary: %v", err)
	}
	argv = append([]string{"-test.run=^" + t.Name() + "$"}, args...)
	env = []string{
		childEnv + "=" + t.Name(),
		childReleaseEnv + "=" + releasePath,
		childTestOnlyEnv + "=" + testOnlyPath,
	}
	return path, argv, env
}
