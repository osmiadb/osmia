package conformance

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// The tests in this file check GetServerInfo: the version of the build and
// the level of the finalized features.

// versionVariable is the variable that a release build sets at build time to
// give the binary its version.
const versionVariable = "github.com/osmiadb/osmia/internal/version.version"

func TestGetServerInfoOfABuildWithoutAVersion(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the scenario sends no transactions"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			checkServerInfo(t, s, c.entryPoint, "0.0.0")
		},
	})
}

func TestGetServerInfoOfAReleaseBuild(t *testing.T) {
	parallel(t)
	path := filepath.Join(t.TempDir(), "osmia-release")
	buildWithVersion(t, path, "1.2.0")
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the scenario sends no transactions"),
		run: func(t *testing.T, c combination) {
			s := startServerAt(t, path, c.configuration)
			checkServerInfo(t, s, c.entryPoint, "1.2.0")
		},
	})
}

func TestGetServerInfoOfAnInstalledReleaseModule(t *testing.T) {
	parallel(t)
	path := installReleaseModule(t, "1.2.0")
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the scenario sends no transactions"),
		run: func(t *testing.T, c combination) {
			s := startServerAt(t, path, c.configuration)
			checkServerInfo(t, s, c.entryPoint, "1.2.0")
		},
	})
}

// checkServerInfo calls GetServerInfo on s through e. It checks that the
// response has the version want and the feature level 0. Then it stops s, and
// checks that the log line of server_started has the same version.
func checkServerInfo(t *testing.T, s *osmiaServer, e entryPoint, want string) {
	t.Helper()
	got := newClient(t, s, e).getServerInfo(t)
	// The canonical response leaves out the feature level, because it is 0.
	wantOutcome := outcome{method: "GetServerInfo", response: `{"version":"` + want + `"}`}
	if got.response != wantOutcome.response || got.code != 0 {
		t.Fatalf("GetServerInfo = %+v, want %+v", got, wantOutcome)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	if !slices.ContainsFunc(s.p.logLines(), func(l outputLine) bool {
		return l.fields["event"] == "server_started" && l.fields["version"] == want
	}) {
		t.Errorf("no log line of server_started with the version %q: %q", want, s.p.logLines())
	}
}

// buildWithVersion builds the release build of osmia into the file out, as
// the release build does, and gives it the version v at build time.
func buildWithVersion(t *testing.T, out, v string) {
	t.Helper()
	dependOnSources(t)
	cmd := exec.Command("go", "build", "-trimpath", "-ldflags", "-X "+versionVariable+"="+v, "-o", out, osmiaPackage)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s with the version %s: %v\n%s", osmiaPackage, v, err, output)
	}
}

// installReleaseModule synthesizes a release module proxy without local
// replace directives for version v, installs cmd/osmia@v<v> offline with
// "go install", and returns the installed binary path.
func installReleaseModule(t *testing.T, v string) string {
	t.Helper()
	dependOnSources(t)

	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	tag := "v" + v
	proxyDir := filepath.Join(t.TempDir(), "proxy")
	prep := exec.Command("go", "run", "./tools/modrelease", "-dir", repoRoot, "-proxy", proxyDir, "-version", tag)
	prep.Dir = repoRoot
	if output, err := prep.CombinedOutput(); err != nil {
		t.Fatalf("build release module proxy for %s: %v\n%s", tag, err, output)
	}

	modCacheLines, err := goOutput("env", "GOMODCACHE")
	if err != nil || len(modCacheLines) == 0 {
		t.Fatalf("read GOMODCACHE: %v (%v)", err, modCacheLines)
	}
	downloadCache := filepath.Join(modCacheLines[0], "cache", "download")
	binDir := filepath.Join(t.TempDir(), "bin")
	cmd := exec.Command("go", "install", osmiaPackage+"@"+tag)
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(),
		"GOWORK=off",
		"CGO_ENABLED=0",
		"GOFLAGS=-modcacherw",
		"GOMODCACHE="+filepath.Join(t.TempDir(), "modcache"),
		"GOPROXY=file://"+filepath.ToSlash(proxyDir)+",file://"+filepath.ToSlash(downloadCache),
		"GONOSUMDB=*",
		"GOBIN="+binDir,
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go install %s@%s: %v\n%s", osmiaPackage, tag, err, output)
	}
	return filepath.Join(binDir, "osmia")
}

// startServerAt starts the osmia binary at path for the configuration cf, as
// startIn starts the build of the tests.
func startServerAt(t *testing.T, path string, cf configuration) *osmiaServer {
	t.Helper()
	recordServerConfig(t, cf)
	var args []string
	switch cf {
	case configInMemory:
		args = []string{"--in-memory"}
	case configSingleNode:
		args = []string{"--data-dir", t.TempDir()}
	case configHighAvailability:
	}
	if args == nil {
		t.Fatalf("startServerAt has no server for the configuration %q", cf)
	}
	p := startProgram(t, path, append(args, "--listen", listenAnyPort), osmiaEnv(nil))
	outputCheck.watch(p)
	return awaitServer(t, p)
}
