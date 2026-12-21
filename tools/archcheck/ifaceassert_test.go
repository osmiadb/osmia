package main

import (
	"strings"
	"testing"
)

func TestCheckIfaceAssertsRules(t *testing.T) {
	dir := t.TempDir()
	writeTempFile(t, dir, "go.mod", "module "+module+"\n\ngo 1.27\n")

	writeTempFile(t, dir, "internal/union/union.go", `package union

type Node interface {
	node()
	Pos() int
}

type Stmt interface {
	Node
	stmt()
}

type Concrete struct{}

func (*Concrete) node()    {}
func (*Concrete) Pos() int { return 0 }
func (*Concrete) stmt()    {}

// Non-sealed interfaces (no unexported 0-arg 0-result marker).
type Plain interface{ Run() }
type Cap interface{ Run(); Extra() }

// Invalid markers: exported, parameter, or result.
type ExportedMarker interface {
	Marker()
	Run()
}
type ExportedSub interface {
	ExportedMarker
	Extra()
}
type ParamMarker interface {
	marker(int)
	Run()
}
type ParamSub interface {
	ParamMarker
	Extra()
}
type ResultMarker interface {
	marker() int
	Run()
}
type ResultSub interface {
	ResultMarker
	Extra()
}

func okAndBadIntra(n Node, p Plain, e ExportedMarker, pm ParamMarker, rm ResultMarker) {
	// Allowed: sealed union downcast (assert and switch).
	_ = n.(Stmt)
	switch n.(type) {
	case Stmt:
	}
	// Allowed: interface to concrete.
	_ = n.(*Concrete)

	// Violations: non-sealed and invalid-marker downcasts.
	_ = p.(Cap)
	switch p.(type) {
	case Cap:
	}
	_ = e.(ExportedSub)
	_ = pm.(ParamSub)
	_ = rm.(ResultSub)
}

func badLaundering(n Node, p Plain) {
	// Violation: any(x) conversion laundering.
	_ = any(p).(Cap)
	switch any(p).(type) {
	case Cap:
	}
	// Violation: local var any = expr laundering.
	var v any = p
	_ = v.(Cap)
	// Violation: short var := any(expr) laundering in type switch.
	w := any(p)
	switch w.(type) {
	case Cap:
	}
	// Violation: expr.(any) two-step laundering.
	z, _ := p.(any)
	_ = z.(Cap)
	// Violation: captured local any variable.
	fn := func() { _ = v.(Cap) }
	fn()
	// Violation: laundering a sealed union through any.
	_ = any(n).(Stmt)
}

func okUnlaunderedAndGeneric[T any, S Node](x any, n Node) {
	_ = x.(Cap)
	switch any(*new(T)).(type) {
	case Cap:
	}
	_ = n.(S)
}

func badAnonymous(x any) {
	_ = x.(interface{ Run() })
	switch x.(type) {
	case interface{ Extra() }:
	}
}
`)

	writeTempFile(t, dir, "internal/caller/caller.go", `package caller

import "`+module+`/internal/union"

type ForeignCap interface{ Run(); Foreign() }

func check(n union.Node) {
	// Allowed: cross-package downcast of same-package sealed union.
	_ = n.(union.Stmt)
	switch n.(type) {
	case union.Stmt:
	}
	// Violation: cross-package probe even when src has a marker.
	_ = n.(ForeignCap)
}
`)

	writeTempFile(t, dir, "internal/caller/allowed.go", `package caller

import "`+module+`/internal/union"

type AllowSrc interface{ A() }
type AllowDst interface{ A(); B() }

func okAllowed(s AllowSrc) {
	_ = s.(AllowDst)
	_ = union.Node(nil)
}
`)

	// Non-anonymous interface-to-interface assertions in tests/helpers are allowed,
	// while anonymous non-empty interfaces remain forbidden.
	writeTempFile(t, dir, "test/suite/suite.go", `package suite

import "`+module+`/internal/union"

func testChecks(p union.Plain, x any) {
	_ = p.(union.Cap)
	_ = x.(interface{ Run() })
	switch x.(type) {
	case interface{ Extra() }:
	}
}
`)
	writeTempFile(t, dir, "internal/testkit/helper/helper.go", `package helper

import "`+module+`/internal/union"

func helperCheck(p union.Plain) {
	_ = p.(union.Cap)
}
`)

	pkgs, err := loadModulePackages(dir, "")
	if err != nil {
		t.Fatalf("loadModulePackages: %v", err)
	}
	allow := []ifaceAssertAllowEntry{
		{
			file: "internal/caller/allowed.go",
			src:  "internal/caller.AllowSrc",
			dst:  "internal/caller.AllowDst",
			why:  "test allowlist entry",
		},
		{
			file: "internal/caller/missing.go",
			src:  "internal/caller.AllowSrc",
			dst:  "internal/caller.AllowDst",
			why:  "stale test allowlist entry",
		},
	}
	got, used, err := checkIfaceAssertsPkgs(dir, pkgs, allow)
	if err != nil {
		t.Fatalf("checkIfaceAssertsPkgs: %v", err)
	}
	stale := staleIfaceAssertAllowlistFindings(allow, used)
	if len(stale) != 1 || !strings.Contains(stale[0], "internal/caller/missing.go") {
		t.Fatalf("stale allowlist findings = %v, want single missing.go entry", stale)
	}

	wantSubstrings := []string{
		"internal/caller/caller.go:14: interface-to-interface assertion from internal/union.Node to internal/caller.ForeignCap",
		"internal/union/union.go:101: type assertion or type-switch case uses a non-empty anonymous interface",
		"internal/union/union.go:103: type assertion or type-switch case uses a non-empty anonymous interface",
		"internal/union/union.go:59: interface-to-interface assertion from internal/union.Plain to internal/union.Cap",
		"internal/union/union.go:61: interface-to-interface assertion from internal/union.Plain to internal/union.Cap",
		"internal/union/union.go:63: interface-to-interface assertion from internal/union.ExportedMarker to internal/union.ExportedSub",
		"internal/union/union.go:64: interface-to-interface assertion from internal/union.ParamMarker to internal/union.ParamSub",
		"internal/union/union.go:65: interface-to-interface assertion from internal/union.ResultMarker to internal/union.ResultSub",
		"internal/union/union.go:70: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:72: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:76: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:80: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:84: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:86: laundered interface-to-interface assertion from internal/union.Plain via any to internal/union.Cap",
		"internal/union/union.go:89: laundered interface-to-interface assertion from internal/union.Node via any to internal/union.Stmt",
		"test/suite/suite.go:7: type assertion or type-switch case uses a non-empty anonymous interface",
		"test/suite/suite.go:9: type assertion or type-switch case uses a non-empty anonymous interface",
	}
	if len(got) != len(wantSubstrings) {
		t.Fatalf("findings count = %d, want %d:\n%s", len(got), len(wantSubstrings), strings.Join(got, "\n"))
	}
	for i, want := range wantSubstrings {
		if !strings.Contains(got[i], want) {
			t.Errorf("finding[%d] = %q, want substring %q", i, got[i], want)
		}
	}
}
