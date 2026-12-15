// Command archcheck checks the dependency boundaries across the packages of the
// module.
//
// Under internal/, every package belongs to one of four kinds:
//
//   - test-only helpers: packages under internal/testkit/ (except
//     internal/testkit/testport) and packages whose directory name ends in
//     "test". Only test files and other test-only helpers may import them.
//   - generated definitions: packages under internal/gen/. They import no other
//     internal package.
//   - foundation packages: low-level cross-cutting abstractions (errors, logs,
//     metrics, background execution, environment, time zones, version, memory
//     limit, test ports, and the tokens that clients make). Any internal package except internal/gen/ may
//     import them, and they import only foundation packages and internal/gen/.
//   - components: named architectural subtrees with an explicit allowlist of
//     other components they may import. Components that belong to one of the
//     four responsibilities (Query Processor, Adjudicator, Journal, Storage)
//     never import components of another responsibility.
//
// Outside internal/, archcheck also checks that production code under cmd/
// imports no test-only helper, that test/conformance stays black-box, that
// test/boundary depends only on the Journal boundary and its test helpers,
// and that the data and the SQL model of test/harness stay independent of
// the code that they check: test/harness/history imports only the API, the
// byte formats, and the generated definitions, and test/harness/sqlmodel
// imports only those, test/harness/history, the syntax, the catalog, and the
// types of SQL, and none of the binder, the planner, the executor, the
// access layer, the Adjudicator, the node, or the server; and that the
// checks of test/harness (test/harness/check) import none of the binder, the
// planner, the executor, the Adjudicator, the node, or the server that run a
// live server, and not the harness that runs one (test/harness).
//
// archcheck inspects both the release build and the osmiatest build:
//
//	go run ./tools/archcheck
//
// The exit code is 0 when every dependency obeys the rules, 3 when archcheck
// reports a violation, and 1 when it cannot run the check.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
)

const (
	module = "github.com/osmiadb/osmia"
	prefix = module + "/internal/"
)

// tags are the build tags that archcheck inspects: the release build and the
// test-only build.
var tags = []string{"", "osmiatest"}

// Responsibility identifies one of the four transaction-processing
// responsibilities, or None for packages outside them.
type Responsibility string

const (
	None           Responsibility = ""
	QueryProcessor Responsibility = "Query Processor"
	Adjudicator    Responsibility = "Adjudicator"
	Journal        Responsibility = "Journal"
	Storage        Responsibility = "Storage"
)

// Component defines the dependency boundary of a package subtree under
// internal/. Packages owned by the component may import each other, foundation
// packages, internal/gen/..., and packages owned by components in MayUse.
type Component struct {
	Responsibility Responsibility
	MayUse         []string
}

// Rules holds the architectural classification and allowed component edges.
type Rules struct {
	GroupingDirs []string
	Foundation   []string
	Components   map[string]Component
}

var defaultRules = Rules{
	GroupingDirs: []string{
		"environment",
		"format",
		"process",
		"storage",
		"testkit",
	},
	Foundation: []string{
		"background",
		"cron",
		"dberr",
		"environment/clock",
		"environment/diskerr",
		"environment/vfs",
		"fencetoken",
		"logging",
		"metrics",
		"process/memlimit",
		"testkit/testport",
		"tzdata",
		"version",
	},
	Components: map[string]Component{
		"server": {
			MayUse: []string{
				"node",
				"queryprocessor",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/exec",
				"queryprocessor/types",
				"format",
				"process/config",
				"process/halt",
			},
		},
		"cli": {
			MayUse: []string{
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/types",
			},
		},
		"node": {
			MayUse: []string{
				"queryprocessor",
				"queryprocessor/access",
				"queryprocessor/catalog",
				"queryprocessor/sql/sysview",
				"queryprocessor/types",
				"adjudicator",
				"journal",
				"journal/commitlog",
				"journal/mem",
				"storage/statemachine",
				"storage/kv",
				"storage/stream",
				"storage/columnar",
				"commitrequest",
				"format",
				"process/halt",
			},
		},
		"process/config": {},
		"process/halt": {
			MayUse: []string{"format"},
		},
		"queryprocessor": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/sql/exec",
				"queryprocessor/sql/plan",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/sql/sysview",
				"queryprocessor/access",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format",
			},
		},
		"queryprocessor/sql/exec": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/sql/plan",
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/sql/sysview",
				"queryprocessor/ddl",
				"queryprocessor/access",
				"queryprocessor/scanplan",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format",
			},
		},
		"queryprocessor/sql/sysview": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/access",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format",
			},
		},
		"queryprocessor/access": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/scanplan",
				"queryprocessor/txn",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format",
			},
		},
		"queryprocessor/txn": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"commitrequest",
				"format",
			},
		},
		"queryprocessor/ddl": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format",
			},
		},
		"queryprocessor/sql/plan": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/sql/bind",
				"queryprocessor/sql/syntax",
				"queryprocessor/scanplan",
				"queryprocessor/catalog",
				"queryprocessor/types",
			},
		},
		"queryprocessor/scanplan": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/catalog",
				"queryprocessor/types",
				"format",
			},
		},
		"queryprocessor/sql/bind": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/sql/ddlsettings",
				"queryprocessor/sql/syntax",
				"queryprocessor/catalog",
				"queryprocessor/account",
				"queryprocessor/types",
				"format",
			},
		},
		"queryprocessor/sql/ddlsettings": {
			Responsibility: QueryProcessor,
			MayUse: []string{
				"queryprocessor/sql/syntax",
				"queryprocessor/catalog",
				"queryprocessor/types",
			},
		},
		"queryprocessor/sql/syntax": {
			Responsibility: QueryProcessor,
		},
		"queryprocessor/catalog": {
			Responsibility: QueryProcessor,
			MayUse:         []string{"queryprocessor/types", "format"},
		},
		"queryprocessor/account": {
			Responsibility: QueryProcessor,
			MayUse:         []string{"queryprocessor/types"},
		},
		"queryprocessor/types": {
			Responsibility: QueryProcessor,
		},
		"adjudicator": {
			Responsibility: Adjudicator,
			MayUse: []string{
				"adjudicator/internal/ring",
				"adjudicator/internal/kvcache",
				"commitrequest",
				"format",
			},
		},
		"adjudicator/internal/ring": {
			Responsibility: Adjudicator,
		},
		"adjudicator/internal/kvcache": {
			Responsibility: Adjudicator,
			MayUse:         []string{"commitrequest", "format"},
		},
		"journal": {
			Responsibility: Journal,
			MayUse:         []string{"format"},
		},
		"journal/commitlog": {
			Responsibility: Journal,
			MayUse:         []string{"journal", "format"},
		},
		"journal/mem": {
			Responsibility: Journal,
			MayUse:         []string{"journal", "format"},
		},
		"storage/statemachine": {
			Responsibility: Storage,
			MayUse: []string{
				"storage/kv",
				"storage/stream",
				"storage/columnar",
				"format",
			},
		},
		"storage/kv": {
			Responsibility: Storage,
			MayUse:         []string{"storage/internal"},
		},
		"storage/stream": {
			Responsibility: Storage,
			MayUse:         []string{"storage/internal", "format"},
		},
		"storage/columnar": {
			Responsibility: Storage,
			MayUse:         []string{"storage/internal", "format"},
		},
		"storage/internal": {
			Responsibility: Storage,
		},
		"commitrequest": {
			MayUse: []string{"format"},
		},
		"format": {},
	},
}

func main() {
	if len(os.Args) > 1 {
		_, _ = fmt.Fprintln(os.Stderr, "archcheck: usage: archcheck")
		os.Exit(1)
	}
	code, err := run(os.Stdout)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "archcheck: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func run(w io.Writer) (int, error) {
	if err := validateRules(defaultRules); err != nil {
		return 0, fmt.Errorf("invalid architecture rules: %w", err)
	}
	var findings []string
	for _, tag := range tags {
		pkgs, err := list(".", tag)
		if err != nil {
			return 0, err
		}
		for _, f := range check(defaultRules, pkgs) {
			if tag != "" {
				f += " (build tag " + tag + ")"
			}
			if !slices.Contains(findings, f) {
				findings = append(findings, f)
			}
		}
	}
	for _, f := range findings {
		if _, err := fmt.Fprintln(w, f); err != nil {
			return 0, err
		}
	}
	if len(findings) > 0 {
		return 3, nil
	}
	return 0, nil
}

// validateRules checks that r is internally consistent, free of cross-responsibility
// allowlist edges, and forms a strict directed acyclic graph across components.
func validateRules(r Rules) error {
	seenFound := map[string]bool{}
	for _, f := range r.Foundation {
		if f == "" {
			return errors.New("foundation contains an empty path")
		}
		if seenFound[f] {
			return fmt.Errorf("duplicate foundation entry %q", f)
		}
		seenFound[f] = true
		if isGen(f) || isTestOnly(f) {
			return fmt.Errorf("foundation entry %q overlaps gen or test-only packages", f)
		}
	}

	compNames := slices.Sorted(maps.Keys(r.Components))
	for _, name := range compNames {
		if name == "" {
			return errors.New("components contains an empty key")
		}
		if isGen(name) || isTestOnly(name) {
			return fmt.Errorf("component %q overlaps gen or test-only packages", name)
		}
		if under(name, r.Foundation) {
			return fmt.Errorf("component %q is under a foundation package", name)
		}
		for _, f := range r.Foundation {
			if under(f, []string{name}) {
				return fmt.Errorf("foundation package %q is under component %q", f, name)
			}
		}
		comp := r.Components[name]
		seenUse := map[string]bool{}
		for _, target := range comp.MayUse {
			if target == name {
				return fmt.Errorf("component %q lists itself in MayUse", name)
			}
			if seenUse[target] {
				return fmt.Errorf("component %q lists %q twice in MayUse", name, target)
			}
			seenUse[target] = true
			targetComp, ok := r.Components[target]
			if !ok {
				return fmt.Errorf("component %q MayUse references unknown component %q", name, target)
			}
			if comp.Responsibility != None && targetComp.Responsibility != None && comp.Responsibility != targetComp.Responsibility {
				return fmt.Errorf("component %q (%s) MayUse references %q (%s) of another responsibility", name, comp.Responsibility, target, targetComp.Responsibility)
			}
		}
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(compNames))
	var stack []string
	var visit func(string) error
	visit = func(n string) error {
		state[n] = visiting
		stack = append(stack, n)
		for _, next := range r.Components[n].MayUse {
			switch state[next] {
			case visiting:
				i := slices.Index(stack, next)
				cycle := append(slices.Clone(stack[i:]), next)
				return fmt.Errorf("component MayUse cycle: %s", strings.Join(cycle, " -> "))
			case unvisited:
				if err := visit(next); err != nil {
					return err
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[n] = visited
		return nil
	}
	for _, name := range compNames {
		if state[name] == unvisited {
			if err := visit(name); err != nil {
				return err
			}
		}
	}
	return nil
}

// Package is a Go package returned by go list.
type Package struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

func list(dir, tag string) ([]Package, error) {
	cmd := exec.Command("go", "list", "-deps", "-json=ImportPath,Imports,TestImports,XTestImports", "-tags", tag, "./...")
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list -tags %q: %w: %s", tag, err, stderr.String())
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p Package
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs, nil
		} else if err != nil {
			return nil, fmt.Errorf("read the output of go list: %w", err)
		}
		pkgs = append(pkgs, p)
	}
}

// check returns a finding for each unclassified package under internal/, each
// forbidden import across internal/ boundaries, each non-test import of a
// test-only package from cmd/..., and each forbidden internal/ import from
// test/conformance or test/boundary.
func check(r Rules, pkgs []Package) []string {
	var findings []string
	for _, p := range pkgs {
		if isCmd(p.ImportPath) {
			pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
			for _, imp := range p.Imports {
				to, ok := strings.CutPrefix(imp, prefix)
				if !ok {
					continue
				}
				if isTestOnly(to) {
					findings = append(findings, fmt.Sprintf("%s imports internal/%s, which only test files use", pkgName, to))
				}
			}
			continue
		}
		if isConformance(p.ImportPath) {
			findings = append(findings, checkSuiteImports(
				p,
				conformanceAllowedInternal,
				"test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
			)...)
			continue
		}
		if isBoundary(p.ImportPath) {
			findings = append(findings, checkSuiteImports(
				p,
				boundaryAllowedInternal,
				"test/boundary may import only internal/journal/..., internal/format/logentry, internal/environment/..., and internal/testkit/...",
			)...)
			continue
		}
		if isUnder(p.ImportPath, "test/harness/history") {
			findings = append(findings, checkSuiteImports(p, historyAllowedInternal, historyPolicy)...)
			findings = append(findings, checkModuleImports(p, historyAllowedModule, historyModulePolicy)...)
			continue
		}
		if isUnder(p.ImportPath, "test/harness/sqlmodel") {
			findings = append(findings, checkSuiteImports(p, sqlmodelAllowedInternal, sqlmodelPolicy)...)
			findings = append(findings, checkModuleImports(p, sqlmodelAllowedModule, sqlmodelModulePolicy)...)
			continue
		}
		if isUnder(p.ImportPath, "test/harness/check") {
			findings = append(findings, checkSuiteImports(p, checkAllowedInternal, checkPolicy)...)
			findings = append(findings, checkModuleImports(p, checkAllowedModule, checkModulePolicy)...)
			continue
		}

		from, ok := strings.CutPrefix(p.ImportPath, prefix)
		if !ok {
			continue
		}
		if slices.Contains(r.GroupingDirs, from) {
			findings = append(findings, fmt.Sprintf("internal/%s is a grouping directory and must hold no Go files", from))
			continue
		}
		if isTestOnly(from) {
			continue
		}

		fromGen := isGen(from)
		fromFound := !fromGen && under(from, r.Foundation)
		var fromKey string
		var fromComp Component
		if !fromGen && !fromFound {
			var compOk bool
			fromKey, compOk = owner(r.Components, from)
			if !compOk {
				findings = append(findings, fmt.Sprintf("internal/%s has no architecture rule: classify it in tools/archcheck", from))
				continue
			}
			fromComp = r.Components[fromKey]
		}

		for _, imp := range p.Imports {
			to, ok := strings.CutPrefix(imp, prefix)
			if !ok {
				continue
			}
			if slices.Contains(r.GroupingDirs, to) {
				continue
			}
			if isTestOnly(to) {
				findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s, which only test files use", from, to))
				continue
			}
			if fromGen {
				if !isGen(to) {
					findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s; generated packages under internal/gen use no other internal package", from, to))
				}
				continue
			}
			if fromFound {
				if !isGen(to) && !under(to, r.Foundation) {
					findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s; foundation packages use only foundation packages and internal/gen", from, to))
				}
				continue
			}
			if isGen(to) || under(to, r.Foundation) {
				continue
			}
			toKey, ok := owner(r.Components, to)
			if !ok || toKey == fromKey {
				continue
			}
			if slices.Contains(fromComp.MayUse, toKey) {
				continue
			}
			toComp := r.Components[toKey]
			if fromComp.Responsibility != None && toComp.Responsibility != None && fromComp.Responsibility != toComp.Responsibility {
				findings = append(findings, fmt.Sprintf("internal/%s of %s imports internal/%s of %s; responsibilities do not import each other", from, fromComp.Responsibility, to, toComp.Responsibility))
				continue
			}
			findings = append(findings, fmt.Sprintf("internal/%s (component %s) imports internal/%s (component %s), which is not in its allowed dependencies", from, fromKey, to, toKey))
		}
	}
	return findings
}

func checkSuiteImports(p Package, allowed func(string) bool, policy string) []string {
	var findings []string
	pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
	seen := map[string]bool{}
	for _, imports := range [][]string{p.Imports, p.TestImports, p.XTestImports} {
		for _, imp := range imports {
			to, ok := strings.CutPrefix(imp, prefix)
			if !ok || seen[to] {
				continue
			}
			seen[to] = true
			if !allowed(to) {
				findings = append(findings, fmt.Sprintf("%s imports internal/%s; %s", pkgName, to, policy))
			}
		}
	}
	return findings
}

// checkModuleImports returns a finding for each import of p of a package of
// the module, outside internal/, that allowed does not take. allowed takes
// the path of the package in the module.
func checkModuleImports(p Package, allowed func(string) bool, policy string) []string {
	var findings []string
	pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
	seen := map[string]bool{}
	for _, imports := range [][]string{p.Imports, p.TestImports, p.XTestImports} {
		for _, imp := range imports {
			to, ok := strings.CutPrefix(imp, module+"/")
			if !ok || strings.HasPrefix(imp, prefix) || to == pkgName || seen[to] {
				continue
			}
			seen[to] = true
			if !allowed(to) {
				findings = append(findings, fmt.Sprintf("%s imports %s; %s", pkgName, to, policy))
			}
		}
	}
	return findings
}

// The rules of test/harness/history, test/harness/sqlmodel, and
// test/harness/check.
const (
	checkPolicy          = "test/harness/check may import no internal/queryprocessor/sql/bind, internal/queryprocessor/sql/plan, internal/queryprocessor/sql/exec, internal/adjudicator, internal/node, or internal/server"
	checkModulePolicy    = "test/harness/check may import of the module only test/harness/history, test/harness/sqlmodel, and api/go/..."
	historyPolicy        = "test/harness/history may import only internal/format/..., internal/gen/..., and internal/testkit/leakcheck"
	historyModulePolicy  = "test/harness/history may import of the module only api/go/..."
	sqlmodelPolicy       = "test/harness/sqlmodel may import only internal/queryprocessor/sql/syntax, internal/queryprocessor/catalog, internal/queryprocessor/types/..., internal/format/..., internal/gen/..., and internal/testkit/leakcheck"
	sqlmodelModulePolicy = "test/harness/sqlmodel may import of the module only test/harness/history and api/go/..."
)

// historyAllowedInternal reports whether test/harness/history may import
// internal/<to>: the byte formats and the generated definitions, which a
// history holds, and the check of the goroutines of its tests.
func historyAllowedInternal(to string) bool {
	return under(to, []string{"format", "gen", "testkit/leakcheck"})
}

// historyAllowedModule reports whether test/harness/history may import the
// package <to> of the module: the API of the server.
func historyAllowedModule(to string) bool { return under(to, []string{"api/go"}) }

// sqlmodelAllowedInternal reports whether test/harness/sqlmodel may import
// internal/<to>. The model computes what a statement gives from the rules
// of SQL, so it reads the syntax tree, the definitions of the catalog, and
// the values of the types, and never imports the code of the server that
// binds, plans, runs, and stores the statements, whose defects it must see.
func sqlmodelAllowedInternal(to string) bool {
	return under(to, []string{"queryprocessor/sql/syntax", "queryprocessor/types", "format", "gen", "testkit/leakcheck"}) || to == "queryprocessor/catalog"
}

// sqlmodelAllowedModule reports whether test/harness/sqlmodel may import the
// package <to> of the module: test/harness/history and the API of the
// server.
func sqlmodelAllowedModule(to string) bool {
	return under(to, []string{"api/go", "test/harness/history"})
}

// checkAllowedInternal reports whether test/harness/check may import
// internal/<to>. The checks read the histories, the commits, and the layers
// that a run kept, with the byte formats, the catalog, the access layer, and
// the storage that decode them, and with the model of SQL; they run no live
// server and no code that binds, plans, and runs the statements, whose
// defects they must see.
func checkAllowedInternal(to string) bool {
	return !under(to, []string{"queryprocessor/sql/bind", "queryprocessor/sql/plan", "queryprocessor/sql/exec", "adjudicator", "node", "server"})
}

// checkAllowedModule reports whether test/harness/check may import the
// package <to> of the module: the history, the model of SQL, and the API of
// the server, and not the harness that runs a server.
func checkAllowedModule(to string) bool {
	return under(to, []string{"api/go", "test/harness/history", "test/harness/sqlmodel"})
}

// isUnder reports whether the package importPath is the package rel of the
// module or a package under it.
func isUnder(importPath, rel string) bool {
	p := module + "/" + rel
	return importPath == p || strings.HasPrefix(importPath, p+"/")
}

// isTestOnly reports whether internal/<rel> is a test-only helper package.
// Packages under internal/testkit/ (except internal/testkit/testport) and
// packages whose directory name ends in "test" are test-only.
func isTestOnly(rel string) bool {
	if strings.HasPrefix(rel, "testkit/") {
		return rel != "testkit/testport" && !strings.HasPrefix(rel, "testkit/testport/")
	}
	return strings.HasSuffix(path.Base(rel), "test")
}

// isGen reports whether internal/<rel> is under internal/gen/.
func isGen(rel string) bool {
	return rel == "gen" || strings.HasPrefix(rel, "gen/")
}

// under reports whether rel equals one of paths or is inside a subtree of paths.
func under(rel string, paths []string) bool {
	for _, p := range paths {
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

// owner returns the longest registered component key that equals rel or is an
// ancestor directory of rel.
func owner(components map[string]Component, rel string) (string, bool) {
	for p := rel; ; {
		if _, ok := components[p]; ok {
			return p, true
		}
		i := strings.LastIndexByte(p, '/')
		if i < 0 {
			return "", false
		}
		p = p[:i]
	}
}

func isCmd(importPath string) bool {
	return importPath == module+"/cmd" || strings.HasPrefix(importPath, module+"/cmd/")
}

func isConformance(importPath string) bool {
	return importPath == module+"/test/conformance" || strings.HasPrefix(importPath, module+"/test/conformance/")
}

func isBoundary(importPath string) bool {
	return importPath == module+"/test/boundary" || strings.HasPrefix(importPath, module+"/test/boundary/")
}

// conformanceAllowedInternal reports whether test/conformance may import
// internal/<to>. Only test-runner plumbing and generated definitions are
// permitted so conformance tests stay black-box.
func conformanceAllowedInternal(to string) bool {
	return to == "testkit/leakcheck" ||
		to == "testkit/testworkers" ||
		to == "environment/clock" ||
		to == "gen/defs" ||
		strings.HasPrefix(to, "gen/defs/")
}

// boundaryAllowedInternal reports whether test/boundary may import
// internal/<to>. Boundary tests check the Journal contract with a recorder in
// place of Storage and never import Storage, Adjudicator, Query Processor, or
// node packages.
func boundaryAllowedInternal(to string) bool {
	return to == "journal" ||
		strings.HasPrefix(to, "journal/") ||
		to == "format/logentry" ||
		to == "environment" ||
		strings.HasPrefix(to, "environment/") ||
		to == "testkit" ||
		strings.HasPrefix(to, "testkit/")
}
