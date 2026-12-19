package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPrepareArgs(t *testing.T) {
	cases := []struct {
		name          string
		raw           []string
		raceLDFlags   string
		wantArgs      []string
		wantVerbose   bool
		wantErr       bool
		wantErrSubstr string
	}{
		{
			name:    "empty",
			wantErr: true,
		},
		{
			name:     "strips leading double dash and adds json",
			raw:      []string{"--", "-count=1", "./pkg"},
			wantArgs: []string{"-json", "-count=1", "./pkg"},
		},
		{
			name:        "injects race ldflags only when race is set",
			raw:         []string{"-count=1", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-count=1", "./pkg"},
		},
		{
			name:        "injects race ldflags with race",
			raw:         []string{"-race", "-count=1", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-ldflags=-linkmode=external", "-race", "-count=1", "./pkg"},
		},
		{
			name:        "merges existing ldflags equals form",
			raw:         []string{"-race", "-ldflags=-s", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags=-s -linkmode=external", "./pkg"},
		},
		{
			name:        "merges existing ldflags separate form",
			raw:         []string{"-race", "-ldflags", "-s", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags", "-s -linkmode=external", "./pkg"},
		},
		{
			name:        "stops flag scan at -args",
			raw:         []string{"-v", "./pkg", "-args", "-race"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-v", "./pkg", "-args", "-race"},
			wantVerbose: true,
		},
		{
			name:        "stops flag scan at --args",
			raw:         []string{"-v", "./pkg", "--args", "-race"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-v", "./pkg", "--args", "-race"},
			wantVerbose: true,
		},
		{
			name:    "only double dash",
			raw:     []string{"--"},
			wantErr: true,
		},
		{
			name:        "trailing bare ldflags after prior ldflags pair",
			raw:         []string{"-race", "-ldflags", "-s", "-ldflags"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags", "-s", "-ldflags"},
		},
		{
			name:        "trailing bare ldflags alone",
			raw:         []string{"-race", "-ldflags"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags"},
		},
		{
			name:        "empty ldflags equals form",
			raw:         []string{"-race", "-ldflags=", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags=-linkmode=external", "./pkg"},
		},
		{
			name:        "empty ldflags separate form",
			raw:         []string{"-race", "-ldflags", "", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags", "-linkmode=external", "./pkg"},
		},
		{
			name:        "ldflags equals after separate form resets ldFlagNext",
			raw:         []string{"-race", "-ldflags", "-s", "-ldflags=-w", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags", "-s", "-ldflags=-w -linkmode=external", "./pkg"},
		},
		{
			name:        "stops flag scan at inner double dash",
			raw:         []string{"-race", "-ldflags", "-s", "--", "-ldflags", "-w"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-ldflags", "-s -linkmode=external", "--", "-ldflags", "-w"},
		},
		{
			name:        "inner double dash hides following -args and -race",
			raw:         []string{"./pkg", "--", "-args", "-race"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "./pkg", "--", "-args", "-race"},
		},
		{
			name:        "ldflags value equal to -args does not split",
			raw:         []string{"-ldflags", "-args", "-race", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-ldflags", "-args -linkmode=external", "-race", "./pkg"},
		},
		{
			name:        "explicit false flags override earlier true flags",
			raw:         []string{"-race", "-race=false", "-v", "-v=false", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-race=false", "-v", "-v=false", "./pkg"},
		},
		{
			name:          "rejects -json=false",
			raw:           []string{"-json=false", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects --json=false",
			raw:           []string{"-json", "--json=false", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects -json=0",
			raw:           []string{"-json=0", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects -json=f",
			raw:           []string{"-json=f", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects -json=F",
			raw:           []string{"-json=F", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects -json=False",
			raw:           []string{"-json=False", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects --json=FALSE",
			raw:           []string{"-json", "--json=FALSE", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:          "rejects malformed -json value",
			raw:           []string{"-json=bogus", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "invalid boolean value for -json=bogus",
		},
		{
			name:          "rejects malformed -race value",
			raw:           []string{"-race=bogus", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "invalid boolean value for -race=bogus",
		},
		{
			name:        "accepts alternate true bool spellings",
			raw:         []string{"-json=1", "-race=T", "-v=1", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-ldflags=-linkmode=external", "-json=1", "-race=T", "-v=1", "./pkg"},
			wantVerbose: true,
		},
		{
			name:        "accepts alternate false bool spellings for race and v",
			raw:         []string{"-race", "-race=0", "-v", "-v=F", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race", "-race=0", "-v", "-v=F", "./pkg"},
		},
		{
			name:        "accepts --race=FALSE and --v=TRUE",
			raw:         []string{"-race=1", "--race=FALSE", "--v=TRUE", "./pkg"},
			raceLDFlags: "-linkmode=external",
			wantArgs:    []string{"-json", "-race=1", "--race=FALSE", "--v=TRUE", "./pkg"},
			wantVerbose: true,
		},
		{
			name:        "leaves non-boolean -v value for go test",
			raw:         []string{"-v=test2json", "./pkg"},
			wantArgs:    []string{"-json", "-v=test2json", "./pkg"},
			wantVerbose: false,
		},
		{
			name:          "rejects -json=0 even after -json=1",
			raw:           []string{"-json=1", "-json=0", "./pkg"},
			wantErr:       true,
			wantErrSubstr: "cannot disable -json under testrun",
		},
		{
			name:     "ignores triple-dash json spelling",
			raw:      []string{"---json=0", "./pkg"},
			wantArgs: []string{"-json", "---json=0", "./pkg"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := prepareArgs(tc.raw, tc.raceLDFlags)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.wantErrSubstr != "" && !strings.Contains(err.Error(), tc.wantErrSubstr) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErrSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("prepareArgs: %v", err)
			}
			if !slices.Equal(got.args, tc.wantArgs) {
				t.Errorf("args = %q, want %q", got.args, tc.wantArgs)
			}
			if got.verbose != tc.wantVerbose {
				t.Errorf("verbose = %t, want %t", got.verbose, tc.wantVerbose)
			}
		})
	}
}

func TestConsumeEvents(t *testing.T) {
	stream := strings.Join([]string{
		`{"Action":"start","Package":"example.com/p"}`,
		`{"Action":"run","Package":"example.com/p","Test":"TestPass"}`,
		`{"Action":"output","Package":"example.com/p","Test":"TestPass","Output":"pass noise\n"}`,
		`{"Action":"pass","Package":"example.com/p","Test":"TestPass"}`,
		`{"Action":"run","Package":"example.com/p","Test":"TestFail"}`,
		`{"Action":"output","Package":"example.com/p","Test":"TestFail","Output":"boom\n"}`,
		`{"Action":"fail","Package":"example.com/p","Test":"TestFail"}`,
		`{"Action":"output","Package":"example.com/p","Output":"FAIL\texample.com/p\t0.01s\n"}`,
		`{"Action":"fail","Package":"example.com/p"}`,
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	summary, err := consumeEvents(strings.NewReader(stream), false, &stdout, &stderr)
	if err != nil {
		t.Fatalf("consumeEvents: %v", err)
	}
	if summary.runs != 2 {
		t.Errorf("runs = %d, want 2", summary.runs)
	}
	if strings.Contains(stdout.String(), "pass noise") {
		t.Errorf("unexpected passing test output in stdout: %q", stdout.String())
	}
	if !strings.Contains(stdout.String(), "boom\n") {
		t.Errorf("missing failing test output in stdout: %q", stdout.String())
	}
	if !strings.Contains(stdout.String(), "FAIL\texample.com/p\t0.01s\n") {
		t.Errorf("missing package summary in stdout: %q", stdout.String())
	}
}

func writeSamplePackage(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"go.mod": "module example.com/sample\n\ngo 1.27\n",
		"sample_test.go": `package sample

import "testing"

func TestOK(t *testing.T) {}
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestRunNormalSucceedsAndZeroRunFails(t *testing.T) {
	dir := writeSamplePackage(t)
	t.Chdir(dir)

	var stdout, stderr bytes.Buffer
	if code := run([]string{"-count=1", "-run", "^TestOK$", "."}, "", &stdout, &stderr); code != 0 {
		t.Fatalf("normal run exited %d; stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "ok  \texample.com/sample") {
		t.Errorf("normal run missing package ok line: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"-count=1", "-run", "^TestDoesNotExist$", "."}, "", &stdout, &stderr); code == 0 {
		t.Fatalf("zero-run exited 0; stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "zero tests ran") {
		t.Errorf("zero-run stderr = %q, want message containing %q", stderr.String(), "zero tests ran")
	}
}
