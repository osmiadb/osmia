// Package sdkcontract replays the language-neutral wire transcripts under
// spec/sdk-contract/ against both real osmia --in-memory processes and the
// standalone osmia-sdk-testserver surrogate binary.
//
// Invariants:
//   - The player executes Scenario.client_transcript verbatim with zero SDK
//     retry loops, zero background Extend timers, and zero Consumer credit or
//     lease state machines.
//   - TestMain builds ./cmd/osmia and ./cmd/osmia-sdk-testserver once per test
//     binary invocation (preserving -trimpath and -race parity) and exits via
//     leakcheck.Run(m).
//   - Real-server pools and standing surrogate processes are scoped to each
//     suite subtest so repeated runs (-count=2 -shuffle=on) never leak tables,
//     rows, or boundary rules across runs.
//   - Scenarios with isolated_process == true start a dedicated osmia
//     --in-memory process; non-isolated real scenarios pool by
//     ServerStartupConfig (auth_enabled) and verify ClearBoundaryRules plus an
//     empty ListBoundaryRules before and after each scenario.
//   - Surrogate scenarios containing DISCONNECT_MODE_TCP_CLOSE use a fresh
//     isolated http.Transport so tearing down the active net.Conn never
//     disturbs the standing listener or other scenarios.
package sdkcontract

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

	"google.golang.org/protobuf/encoding/protojson"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

const (
	osmiaPackage      = "github.com/osmiadb/osmia/cmd/osmia"
	testserverPackage = "github.com/osmiadb/osmia/cmd/osmia-sdk-testserver"
	specRootRel       = "../../spec/sdk-contract"
	manifestFileName  = "manifest.json"
)

var (
	osmiaBinPath      string
	testserverBinPath string
	buildSources      []string
)

var strictUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: false}

func TestMain(m *testing.M) {
	code, err := runWithBinaries(m)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "sdkcontract: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runWithBinaries(m *testing.M) (code int, err error) {
	dir, err := os.MkdirTemp("", "osmia-sdkcontract-")
	if err != nil {
		return 0, fmt.Errorf("create binary temp directory: %w", err)
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil {
			err = errors.Join(err, fmt.Errorf("remove binary temp directory: %w", rerr))
		}
	}()
	osmiaBinPath = filepath.Join(dir, "osmia")
	if err := buildBinary(osmiaPackage, osmiaBinPath); err != nil {
		return 0, err
	}
	testserverBinPath = filepath.Join(dir, "osmia-sdk-testserver")
	if err := buildBinary(testserverPackage, testserverBinPath); err != nil {
		return 0, err
	}
	if buildSources, err = collectSources(osmiaPackage, testserverPackage); err != nil {
		return 0, err
	}
	return leakcheck.Run(m), nil
}

func buildBinary(pkg, out string) error {
	args := []string{"build", "-trimpath", "-o", out}
	cgo := "0"
	if raceDetector {
		args = append(args, "-race")
		cgo = "1"
	}
	cmd := exec.Command("go", append(args, pkg)...)
	cmd.Env = append(os.Environ(), "CGO_ENABLED="+cgo)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build %s: %w\n%s", pkg, err, output)
	}
	return nil
}

func collectSources(pkgs ...string) ([]string, error) {
	var out []string
	add := func(p string) {
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	const format = `{{with .Module}}{{if .Main}}{{$.Dir}}{{"\n"}}{{.GoMod}}{{end}}{{end}}`
	for _, pkg := range pkgs {
		outBytes, err := exec.Command("go", "list", "-deps", "-f", format, pkg).Output()
		if err != nil {
			return nil, fmt.Errorf("go list deps %s: %w", pkg, err)
		}
		for line := range strings.SplitSeq(string(outBytes), "\n") {
			if line != "" {
				add(line)
			}
		}
	}
	var extra []string
	for _, p := range out {
		if dir, ok := strings.CutSuffix(p, "go.mod"); ok {
			extra = append(extra, dir+"go.sum")
		}
	}
	for _, p := range extra {
		if _, err := os.Stat(p); err == nil {
			add(p)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return out, nil
}

var openSources = sync.OnceValue(func() error {
	for _, p := range buildSources {
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
})

func dependOnSources(t *testing.T) {
	t.Helper()
	if err := openSources(); err != nil {
		t.Fatalf("open binary sources: %v", err)
	}
}

func loadSuites(t *testing.T) []*contractv1.ContractSuite {
	t.Helper()
	manifestPath := filepath.Join(specRootRel, manifestFileName)
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest %s: %v", manifestPath, err)
	}
	var manifest contractv1.ContractManifest
	if err := strictUnmarshal.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("decode manifest %s: %v", manifestPath, err)
	}
	suites := make([]*contractv1.ContractSuite, 0, len(manifest.GetSuiteFiles()))
	for _, rel := range manifest.GetSuiteFiles() {
		suitePath := filepath.Join(specRootRel, filepath.FromSlash(rel))
		rawSuite, err := os.ReadFile(suitePath)
		if err != nil {
			t.Fatalf("read suite %s: %v", suitePath, err)
		}
		var suite contractv1.ContractSuite
		if err := strictUnmarshal.Unmarshal(rawSuite, &suite); err != nil {
			t.Fatalf("decode suite %s: %v", suitePath, err)
		}
		suites = append(suites, &suite)
	}
	return suites
}

func TestSuites(t *testing.T) {
	dependOnSources(t)
	suites := loadSuites(t)
	if len(suites) == 0 {
		t.Fatal("manifest.json registered no suites")
	}
	for _, suite := range suites {
		t.Run(suite.GetSuiteId(), func(t *testing.T) {
			pool := newSuitePool(t)
			for _, sc := range suite.GetScenarios() {
				t.Run(sc.GetId(), func(t *testing.T) {
					playScenario(t, pool, sc)
				})
			}
		})
	}
}
