package main

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestAllowlistsAreSortedAndUnique(t *testing.T) {
	for _, target := range targets {
		if !slices.IsSorted(target.Allowed) {
			t.Errorf("%s allowlist is not sorted: %v", target.Name, target.Allowed)
		}
		for i := 1; i < len(target.Allowed); i++ {
			if target.Allowed[i] == target.Allowed[i-1] {
				t.Errorf("%s allowlist contains duplicate %q", target.Name, target.Allowed[i])
			}
		}
	}
}

func TestCheckDetectsUnapprovedModuleAndCgo(t *testing.T) {
	target := Target{
		Name:    "cmd/osmia",
		Pattern: "./cmd/osmia",
		Allowed: []string{
			"connectrpc.com/connect/v2",
			"google.golang.org/protobuf",
		},
	}
	pkgs := []Package{
		// Standard library packages, including cgo-backed stdlib packages
		// under CGO_ENABLED=1, are permitted.
		{ImportPath: "net", Standard: true, Imports: []string{"C", "syscall"}},
		{ImportPath: "runtime/cgo", Standard: true, Imports: []string{"C"}},
		// Packages in the repository module are permitted.
		{ImportPath: "github.com/osmiadb/osmia/cmd/osmia", Module: &Module{Path: "github.com/osmiadb/osmia"}},
		{ImportPath: "github.com/osmiadb/osmia/internal/gen/osmia/v1", Module: &Module{Path: "github.com/osmiadb/osmia"}},
		// Approved external module is permitted.
		{ImportPath: "connectrpc.com/connect/v2", Module: &Module{Path: "connectrpc.com/connect/v2"}},
		// Unapproved external module (including lookalike prefix) is rejected.
		{ImportPath: "github.com/bufbuild/buf/private/buf", Module: &Module{Path: "github.com/bufbuild/buf"}},
		{ImportPath: "github.com/bufbuild/buf/private/other", Module: &Module{Path: "github.com/bufbuild/buf"}},
		{ImportPath: "github.com/osmiadb/osmia-other/pkg", Module: &Module{Path: "github.com/osmiadb/osmia-other"}},
		// Non-standard package importing "C" is rejected.
		{ImportPath: "github.com/osmiadb/osmia/internal/badcgo", Imports: []string{"C"}, Module: &Module{Path: "github.com/osmiadb/osmia"}},
	}
	got := check(target, pkgs)
	want := []string{
		`cmd/osmia: unapproved cgo import "C"`,
		"cmd/osmia: unapproved module github.com/bufbuild/buf",
		"cmd/osmia: unapproved module github.com/osmiadb/osmia-other",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckDetectsDirectCPackage(t *testing.T) {
	target := Target{Name: "cmd/osmia", Pattern: "./cmd/osmia"}
	got := check(target, []Package{{ImportPath: "C"}})
	want := []string{`cmd/osmia: unapproved cgo import "C"`}
	if !slices.Equal(got, want) {
		t.Fatalf("check = %q; want %q", got, want)
	}
}

func TestRunReportsViolationsWithExit3(t *testing.T) {
	ts := []Target{{
		Name:    "cmd/osmia",
		Pattern: "./cmd/osmia",
		Allowed: nil,
	}}
	lister := func(_, tag, _ string) ([]Package, error) {
		if tag == "" {
			return []Package{
				{ImportPath: "example.com/unapproved/pkg", Module: &Module{Path: "example.com/unapproved"}},
			}, nil
		}
		return []Package{
			{ImportPath: "example.com/unapproved/pkg", Module: &Module{Path: "example.com/unapproved"}},
			{ImportPath: "example.com/testonly/pkg", Module: &Module{Path: "example.com/testonly"}},
		}, nil
	}
	var out bytes.Buffer
	code, err := run("", ts, lister, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if code != exitViolation {
		t.Fatalf("code = %d; want %d", code, exitViolation)
	}
	want := "cmd/osmia: unapproved module example.com/unapproved\ncmd/osmia: unapproved module example.com/testonly (build tag osmiatest)\n"
	if out.String() != want {
		t.Fatalf("stdout =\n%q\nwant\n%q", out.String(), want)
	}
}

func TestRunReturnsErrorOnListFailure(t *testing.T) {
	lister := func(_, _, _ string) ([]Package, error) {
		return nil, errors.New("go list failed")
	}
	var out bytes.Buffer
	_, err := run("", targets[:1], lister, &out)
	if err == nil || !strings.Contains(err.Error(), "go list failed") {
		t.Fatalf("err = %v; want go list failed", err)
	}
}

func TestTestserverTargetRejectsServerModules(t *testing.T) {
	idx := slices.IndexFunc(targets, func(target Target) bool {
		return target.Name == "cmd/osmia-sdk-testserver"
	})
	if idx < 0 {
		t.Fatal("cmd/osmia-sdk-testserver target is missing from targets")
	}
	target := targets[idx]
	pkgs := []Package{
		{ImportPath: "connectrpc.com/connect/v2", Module: &Module{Path: "connectrpc.com/connect/v2"}},
		{ImportPath: "google.golang.org/protobuf/proto", Module: &Module{Path: "google.golang.org/protobuf"}},
		{ImportPath: "golang.org/x/sys/unix", Module: &Module{Path: "golang.org/x/sys"}},
		{ImportPath: "github.com/prometheus/client_golang/prometheus", Module: &Module{Path: "github.com/prometheus/client_golang"}},
	}
	got := check(target, pkgs)
	want := []string{
		"cmd/osmia-sdk-testserver: unapproved module github.com/prometheus/client_golang",
		"cmd/osmia-sdk-testserver: unapproved module golang.org/x/sys",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestRealRepositoryPasses(t *testing.T) {
	var out bytes.Buffer
	code, err := run("../..", targets, list, &out)
	if err != nil {
		t.Fatalf("depcheck failed: %v", err)
	}
	if code != exitOK || out.Len() != 0 {
		t.Fatalf("code = %d, output =\n%s; want 0 and no output", code, out.String())
	}
}
