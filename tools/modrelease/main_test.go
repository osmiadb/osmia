package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/mod/module"
	modzip "golang.org/x/mod/zip"
)

func TestCheckReleaseTag(t *testing.T) {
	t.Parallel()
	valid := []string{"v0.0.1", "v0.1.0", "v0.12.3", "v1.0.0", "v1.2.0", "v1.10.25"}
	for _, tag := range valid {
		if err := checkReleaseTag(tag); err != nil {
			t.Errorf("checkReleaseTag(%q) = %v, want nil", tag, err)
		}
	}

	invalid := []string{
		"",
		"1.0.0",
		"v0.0.0",
		"v26.1",
		"v26.1.0",
		"v2.0.0",
		"v01.0.0",
		"v1.01.0",
		"v1.0.01",
		"v1.0.0-rc.1",
		"v1.0.0+dirty",
		"v0.0.0-20261208000000-abcdef123456",
	}
	for _, tag := range invalid {
		if err := checkReleaseTag(tag); err == nil {
			t.Errorf("checkReleaseTag(%q) = nil, want error", tag)
		}
	}
}

func TestPrepareVerifyCreateFromVCSAndGoInstallRoundTrip(t *testing.T) {
	t.Parallel()
	repo := writeThreeModuleRepo(t)
	runGit(t, repo, "init")
	runGit(t, repo, "config", "user.email", "test@example.com")
	runGit(t, repo, "config", "user.name", "Test")
	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "initial development state")

	// Development state passes -check and leaves -proxy empty.
	var out, errOut bytes.Buffer
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitOK {
		t.Fatalf("dev -check = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}
	devProxy := filepath.Join(t.TempDir(), "devproxy")
	if code := runCLI([]string{"-dir", repo, "-proxy", devProxy}, &out, &errOut); code != exitOK {
		t.Fatalf("dev -proxy = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}
	entries, err := os.ReadDir(devProxy)
	if err != nil {
		t.Fatalf("read devProxy: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("devProxy has %d entries, want 0", len(entries))
	}

	// Prepare single-commit release across all three modules (. -> sdk/go -> api/go).
	const rel = "v1.2.0"
	if code := runCLI([]string{"-dir", repo, "-prepare", rel}, &out, &errOut); code != exitOK {
		t.Fatalf("-prepare %s = %d, stderr=%q", rel, code, errOut.String())
	}

	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "release "+rel)
	runGit(t, repo, "tag", rel)
	runGit(t, repo, "tag", "api/go/"+rel)
	runGit(t, repo, "tag", "sdk/go/"+rel)

	// Both auto-detected -check and explicit -version -check pass on the release tree.
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitOK {
		t.Fatalf("release -check = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}
	if code := runCLI([]string{"-dir", repo, "-check", "-version", rel}, &out, &errOut); code != exitOK {
		t.Fatalf("release -check -version = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}

	// Verify that every module zip digest computed by modrelease equals
	// golang.org/x/mod/zip.CreateFromVCS on the tagged Git commit bit-for-bit.
	sdkSumBytes, err := os.ReadFile(filepath.Join(repo, "sdk", "go", "go.sum"))
	if err != nil {
		t.Fatalf("read sdk/go/go.sum: %v", err)
	}
	rootSumBytes, err := os.ReadFile(filepath.Join(repo, "go.sum"))
	if err != nil {
		t.Fatalf("read go.sum: %v", err)
	}
	for _, tc := range []struct {
		modPath string
		subdir  string
		tag     string
		sumText string
	}{
		{rootModulePath + "/api/go", "api/go", "api/go/" + rel, string(sdkSumBytes)},
		{rootModulePath + "/api/go", "api/go", "api/go/" + rel, string(rootSumBytes)},
		{rootModulePath + "/sdk/go", "sdk/go", "sdk/go/" + rel, string(rootSumBytes)},
	} {
		var vcsZip bytes.Buffer
		if err := modzip.CreateFromVCS(&vcsZip, module.Version{Path: tc.modPath, Version: rel}, repo, tc.tag, tc.subdir); err != nil {
			t.Fatalf("CreateFromVCS(%s, %s): %v", tc.modPath, tc.tag, err)
		}
		wantZipSum, err := hashZipBytes(vcsZip.Bytes())
		if err != nil {
			t.Fatalf("hashZipBytes(%s): %v", tc.modPath, err)
		}
		wantLine := tc.modPath + " " + rel + " " + wantZipSum
		if !strings.Contains(tc.sumText, wantLine+"\n") {
			t.Fatalf("go.sum missing CreateFromVCS digest line %q:\n%s", wantLine, tc.sumText)
		}
	}

	// Materialize the local GOPROXY and prove real "go install ...@v1.2.0" and
	// external consumer "go test" against sdk/go@v1.2.0 both succeed with GOWORK=off.
	relProxy := filepath.Join(t.TempDir(), "relproxy")
	if code := runCLI([]string{"-dir", repo, "-proxy", relProxy}, &out, &errOut); code != exitOK {
		t.Fatalf("release -proxy = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}

	modCache := filepath.Join(t.TempDir(), "modcache")
	binDir := filepath.Join(t.TempDir(), "bin")
	goEnv := append(os.Environ(),
		"GOWORK=off",
		"CGO_ENABLED=0",
		"GOFLAGS=-modcacherw",
		"GOMODCACHE="+modCache,
		"GOPROXY=file://"+filepath.ToSlash(relProxy),
		"GONOSUMDB=*",
		"GOBIN="+binDir,
	)

	installCmd := exec.Command("go", "install", rootModulePath+"/cmd/osmia@"+rel)
	installCmd.Dir = t.TempDir()
	installCmd.Env = goEnv
	if output, err := installCmd.CombinedOutput(); err != nil {
		t.Fatalf("go install cmd/osmia@%s failed: %v\n%s", rel, err, output)
	}
	gotOut, err := exec.Command(filepath.Join(binDir, "osmia")).CombinedOutput()
	if err != nil {
		t.Fatalf("run installed osmia: %v\n%s", err, gotOut)
	}
	if strings.TrimSpace(string(gotOut)) != "ok:v1" {
		t.Fatalf("installed osmia output = %q, want %q", strings.TrimSpace(string(gotOut)), "ok:v1")
	}

	consumerDir := t.TempDir()
	mustWriteFile(t, filepath.Join(consumerDir, "go.mod"), "module example.com/app\n\ngo 1.27\n\nrequire "+rootModulePath+"/sdk/go "+rel+"\n")
	mustWriteFile(t, filepath.Join(consumerDir, "app_test.go"), `package app

import (
	"testing"

	"github.com/osmiadb/osmia/sdk/go"
)

func TestSDK(t *testing.T) {
	if got := osmiadb.APIName(); got != "v1" {
		t.Fatalf("APIName() = %q, want v1", got)
	}
}
`)
	tidyCmd := exec.Command("go", "mod", "tidy")
	tidyCmd.Dir = consumerDir
	tidyCmd.Env = goEnv
	if output, err := tidyCmd.CombinedOutput(); err != nil {
		t.Fatalf("consumer go mod tidy: %v\n%s", err, output)
	}
	testCmd := exec.Command("go", "test", "./...")
	testCmd.Dir = consumerDir
	testCmd.Env = goEnv
	if output, err := testCmd.CombinedOutput(); err != nil {
		t.Fatalf("consumer go test: %v\n%s", err, output)
	}

	// Restore development state (-dev) and verify -check passes and go.sum is cleaned up.
	if code := runCLI([]string{"-dir", repo, "-dev"}, &out, &errOut); code != exitOK {
		t.Fatalf("-dev = %d, stderr=%q", code, errOut.String())
	}
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitOK {
		t.Fatalf("restored dev -check = %d, stdout=%q stderr=%q", code, out.String(), errOut.String())
	}
	if _, err := os.Stat(filepath.Join(repo, "go.sum")); !os.IsNotExist(err) {
		t.Fatalf("expected empty root go.sum to be removed after -dev, err=%v", err)
	}
}

func TestDetectsBrokenStates(t *testing.T) {
	t.Parallel()
	repo := writeThreeModuleRepo(t)

	// Break development state by dropping replace while leaving v0.0.0 require.
	mustWriteFile(t, filepath.Join(repo, "sdk", "go", "go.mod"), `module github.com/osmiadb/osmia/sdk/go

go 1.27

require github.com/osmiadb/osmia/api/go v0.0.0
`)
	var out, errOut bytes.Buffer
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitViolation {
		t.Fatalf("broken dev -check = %d, want %d (stdout=%q stderr=%q)", code, exitViolation, out.String(), errOut.String())
	}
	if !strings.Contains(out.String(), "sdk/go/go.mod: missing replace github.com/osmiadb/osmia/api/go => ../../api/go") {
		t.Fatalf("unexpected findings:\n%s", out.String())
	}

	// Restore valid dev state, prepare release, then tamper with api/go so go.sum mismatches.
	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"-dir", repo, "-dev"}, &out, &errOut); code != exitOK {
		t.Fatalf("-dev = %d, stderr=%q", code, errOut.String())
	}
	if code := runCLI([]string{"-dir", repo, "-prepare", "v0.1.0"}, &out, &errOut); code != exitOK {
		t.Fatalf("-prepare = %d, stderr=%q", code, errOut.String())
	}
	mustWriteFile(t, filepath.Join(repo, "api", "go", "api.go"), "package api\n\nfunc Name() string { return \"tampered\" }\n")
	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitViolation {
		t.Fatalf("tampered release -check = %d, want %d (stdout=%q stderr=%q)", code, exitViolation, out.String(), errOut.String())
	}
	if !strings.Contains(out.String(), "go.sum: differs from computed workspace module h1 digests") {
		t.Fatalf("expected go.sum mismatch finding, got:\n%s", out.String())
	}

	// Verify non-workspace replace directives are rejected.
	mustWriteFile(t, filepath.Join(repo, "api", "go", "go.mod"), `module github.com/osmiadb/osmia/api/go

go 1.27

replace example.com/other => ../other
`)
	out.Reset()
	errOut.Reset()
	if code := runCLI([]string{"-dir", repo, "-check"}, &out, &errOut); code != exitError {
		t.Fatalf("non-workspace replace -check = %d, want %d (stderr=%q)", code, exitError, errOut.String())
	}
	if !strings.Contains(errOut.String(), "non-workspace replace directive") {
		t.Fatalf("expected non-workspace replace error, got:\n%s", errOut.String())
	}
}

func writeThreeModuleRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	mustWriteFile(t, filepath.Join(root, "LICENSE"), "Apache License 2.0\n")
	mustWriteFile(t, filepath.Join(root, "go.work"), `go 1.27

use (
	.
	./api/go
	./sdk/go
)
`)
	mustWriteFile(t, filepath.Join(root, "api", "go", "go.mod"), `module github.com/osmiadb/osmia/api/go

go 1.27
`)
	mustWriteFile(t, filepath.Join(root, "api", "go", "api.go"), `package api

func Name() string { return "v1" }
`)
	mustWriteFile(t, filepath.Join(root, "sdk", "go", "go.mod"), `module github.com/osmiadb/osmia/sdk/go

go 1.27

require github.com/osmiadb/osmia/api/go v0.0.0

replace github.com/osmiadb/osmia/api/go => ../../api/go
`)
	mustWriteFile(t, filepath.Join(root, "sdk", "go", "sdk.go"), `package osmiadb

import "github.com/osmiadb/osmia/api/go"

func APIName() string { return api.Name() }
`)
	mustWriteFile(t, filepath.Join(root, "go.mod"), `module github.com/osmiadb/osmia

go 1.27

require (
	github.com/osmiadb/osmia/api/go v0.0.0
	github.com/osmiadb/osmia/sdk/go v0.0.0
)

replace (
	github.com/osmiadb/osmia/api/go => ./api/go
	github.com/osmiadb/osmia/sdk/go => ./sdk/go
)
`)
	mustWriteFile(t, filepath.Join(root, "cmd", "osmia", "main.go"), `package main

import (
	"os"

	"github.com/osmiadb/osmia/sdk/go"
)

func main() {
	_, _ = os.Stdout.WriteString("ok:" + osmiadb.APIName() + "\n")
}
`)
	return root
}

func mustWriteFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}
