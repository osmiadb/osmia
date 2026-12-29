package main

import (
	"slices"
	"strings"
	"testing"
)

// TestRunReportsFindingsOfEveryCheck runs run on a module that breaks one rule
// of each check, so that each check that run calls has a finding of its own.
// Each build also has a package that only that build holds, so that each check
// that run makes in every build has a finding that needs that build.
func TestRunReportsFindingsOfEveryCheck(t *testing.T) {
	// Split the comment marker so this test file holds no banned directive.
	const line = "/" + "/"
	dir := t.TempDir()
	writeTempFile(t, dir, "go.mod", "module "+module+"\n\ngo 1.27\n")
	writeTempFile(t, dir, "internal/gen/defs/sample/sample.go", `package sample

type Kind struct{ i int }

var A = Kind{1}

type Cases[V any] struct{ A V }

func (k Kind) Match[R any](c Cases[R]) R { return c.A }
`)
	writeTempFile(t, dir, "internal/format/colpart/colpart.go", "package colpart\n")
	writeTempFile(t, dir, "internal/storage/kv/kv.go", `package kv

import _ "`+module+`/internal/format/colpart"
`)
	writeTempFile(t, dir, "internal/unruled/unruled.go", `package unruled

import "`+module+`/internal/gen/defs/sample"

`+line+`nolint
func Switch(k sample.Kind) int {
	switch k {
	case sample.A:
		return 1
	}
	return 0
}

func Assert(x any) bool {
	_, ok := x.(interface{ M() })
	return ok
}

type File struct{}

func (File) Close() error { return nil }

func Discard(f File) { _ = f.Close() }
`)
	writeTempFile(t, dir, "internal/unruledrelease/release.go", `//go:build !osmiatest

package unruledrelease

func Assert(x any) bool {
	_, ok := x.(interface{ M() })
	return ok
}
`)
	writeTempFile(t, dir, "internal/unruledtagged/tagged.go", `//go:build osmiatest

package unruledtagged

func Assert(x any) bool {
	_, ok := x.(interface{ M() })
	return ok
}
`)
	for _, root := range directiveRoots {
		writeTempFile(t, dir, root+"/empty/empty.go", "package empty\n")
	}
	t.Chdir(dir)

	allowlist := ifaceAssertAllowlist
	t.Cleanup(func() { ifaceAssertAllowlist = allowlist })
	ifaceAssertAllowlist = []ifaceAssertAllowEntry{{file: "internal/gone/gone.go", src: "any", dst: "Gone", why: "no file has it"}}

	var out strings.Builder
	code, err := run(&out)
	if err != nil || code != 3 {
		t.Fatalf("run = %d, %v, want 3, nil; output:\n%s", code, err, out.String())
	}
	findings := strings.Split(out.String(), "\n")
	for _, want := range []string{
		"storage/kv reaches internal/format/colpart",           // checkTopology
		"internal/unruled has no architecture rule",            // check
		"internal/unruledrelease has no architecture rule",     // check, release build
		"internal/unruledtagged has no architecture rule",      // check, osmiatest build
		"internal/unruledrelease/release.go:6: type assertion", // checkDefsAndIfaceAsserts, release build
		"internal/unruledtagged/tagged.go:6: type assertion",   // checkDefsAndIfaceAsserts, osmiatest build
		"forbidden directive " + line + "nolint",               // checkBannedDirectives
		"switch over defs token internal/gen/defs/sample.Kind", // checkDefsTablesPkgs
		"non-empty anonymous interface",                        // checkIfaceAssertsPkgs
		"discards Close error",                                 // checkTeardownPkgs
		"ifaceAssertAllowlist contains stale entry",            // staleIfaceAssertAllowlistFindings
	} {
		if !slices.ContainsFunc(findings, func(f string) bool { return strings.Contains(f, want) }) {
			t.Errorf("run output misses %q:\n%s", want, out.String())
		}
	}
}

func TestRunReturnsExitCode3OnNamedTopologyViolation(t *testing.T) {
	dir := t.TempDir()
	writeTempFile(t, dir, "go.mod", "module "+module+"\n\ngo 1.27\n")
	writeTempFile(t, dir, "internal/queryprocessor/qp.go", "package queryprocessor\n")
	writeTempFile(t, dir, "internal/cli/cli.go", `package cli

import _ "`+module+`/internal/queryprocessor"
`)
	for _, root := range directiveRoots {
		writeTempFile(t, dir, root+"/empty/empty.go", "package empty\n")
	}
	t.Chdir(dir)

	var out strings.Builder
	code, err := run(&out)
	if err != nil || code != 3 {
		t.Fatalf("run = %d, %v, want 3, nil; output:\n%s", code, err, out.String())
	}
	if !strings.Contains(out.String(), "internal/cli reaches internal/queryprocessor") {
		t.Errorf("run output misses cli violation:\n%s", out.String())
	}
}

func TestRunRejectsInvalidRules(t *testing.T) {
	rules := defaultRules
	t.Cleanup(func() { defaultRules = rules })
	defaultRules.Leaf = append(slices.Clone(rules.Leaf), rules.Leaf[0])

	_, err := run(&strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "invalid architecture rules") {
		t.Errorf("run error = %v, want invalid architecture rules", err)
	}
}
