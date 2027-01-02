// Command archcheck checks the dependency boundaries across the packages of the
// module, enforces exhaustive defs-table dispatch, interface assertion rules,
// and teardown error handling, and rejects banned suppression directives.
//
// Under internal/, every non-test-only package outside internal/gen/ belongs to
// one of these tiers:
//
//   - test-only helpers: packages under internal/testkit/ (except
//     internal/testkit/testport) and packages whose directory name ends in
//     "test". Only test files and other test-only helpers import them. A
//     helper outside internal/testkit/ is test code of the package of its
//     parent directory, and a helper under internal/testkit/ is test code of a
//     platform package.
//   - generated definitions: packages under internal/gen/. They import no other
//     internal package, except the exact imports that genImports lists.
//   - leaf foundation packages (Leaf): errors, cron expressions, time zones,
//     version, client fence tokens, disk error kinds, the generic heap,
//     optional values, pin release handles, key-range cursors, and domain ID
//     types. They import only other leaf packages and internal/gen/.
//   - platform foundation packages (Platform): logs, metrics, background
//     execution, the clock, the file system, the memory limit, and the test
//     ports. They import only foundation packages and internal/gen/.
//   - components: all other packages under internal/, classified automatically
//     by their first path element (root) in defaultRules.Roots. An unclassified
//     root is a finding.
//
// The roots rank from the bottom up:
//
//	format < boundary < engine < wiring < entry
//
// The byte formats (format) are at the bottom. The values that cross the
// responsibilities (commithistory, commitrequest, keyrange) are the boundary.
// The four responsibilities (queryprocessor, adjudicator, journal, storage) are
// the engines. The wiring packages (node, backup, delivery, outbox, process)
// connect the engines. The server and the command line (server, cli) are the
// entries.
//
// Component imports obey these direct layer rules:
//
//   - No component imports a component of a higher kind in production or test
//     files.
//   - Format components import no platform foundation package.
//   - In production code, an engine imports no engine of a different root.
//     White-box engine tests and test-only helpers may import sibling engines,
//     never wiring or entry packages.
//   - In production code, no package under <parent>/internal/... imports
//     <parent>, so private subtrees cannot cycle back into their owner.
//     Public subpackages such as server/boot -> server and format/keyspace/* ->
//     format/keyspace, and external white-box tests under <parent>/internal/...,
//     remain allowed.
//
// topology.go additionally enforces named direct and transitive boundary
// prohibitions over the live package graph of each build:
//
//   - Production code of internal/storage/kv and its subpackages (excluding
//     test-only helpers) never transitively reaches internal/format/** except
//     the leaf package internal/format/ids.
//   - internal/server and its subpackages outside internal/server/boot never
//     transitively reach internal/storage/**, and no package under
//     internal/server/** (including internal/server/boot) directly imports
//     internal/storage/**.
//   - Direct imports of internal/queryprocessor/auth/internalcap are restricted
//     to exact internal/queryprocessor and internal/server in production code,
//     and additionally exact internal/delivery, internal/node, and test/harness
//     in test code (including non-testdata files under test/** and test-only
//     helpers under internal/).
//   - test/harness/archive/**, test/harness/check/**, test/harness/sqlmodel/**,
//     and test/harness/workload/** (including their test files and transitively
//     imported packages) never reach forbiddenLiveServer.
//   - test/harness/workload/** (including its test files) never transitively
//     reaches internal/storage/**.
//   - internal/cli and its subpackages (including their test files) never
//     transitively reach the exact root package internal/queryprocessor.
//   - internal/adjudicator/** (including tests) never reaches internal/eventlog/**
//     or internal/taskledger/**, and internal/eventlog/** and
//     internal/taskledger/** never reach each other or internal/adjudicator/**.
//
// Outside internal/, suites.go checks cmd/, cmd/osmia-sdk-testserver,
// test/conformance, test/sdkcontract, test/querygen,
// test/boundary, test/harness/archive, test/harness/history,
// test/harness/sqlmodel, test/harness/workload, and test/harness/check via
// positive allowlists and forbiddenLiveServer.
//
// directives.go scans Go comments under cmd/, internal/, tools/, and test/
// (skipping testdata directories) and rejects banned suppression directives.
//
// defstables.go enforces exhaustive table dispatch for table- and kernel-backed
// token types under internal/gen/defs/: it rejects switches over those tokens
// (including tagless, bool-tagged, and non-token-tagged switches matching token
// cases), 3+ branch if/else-if or consecutive sibling if chains comparing them,
// production map[Token]V types or expressions, and production references to
// New*Table, *Kernels, or .Match outside direct calls in package-level var
// initializers or top-level func init().
//
// ifaceassert.go forbids non-empty anonymous interface assertions and
// type-switch cases (including aliases to anonymous interfaces) across the
// module, and forbids production interface-to-interface assertions and
// empty-interface or type-parameter assertions to non-empty interfaces except
// same-package sealed union downcasts and exact ifaceAssertAllowlist entries
// (checked for staleness on every run).
//
// teardown.go forbids conditional Close/close/Release/release/Sync/Flush error
// overwrites and deferred direct outer-error clobbers repo-wide, and forbids
// blank-identifier discards of those error-returning calls in non-test
// production code.
//
// archcheck inspects both the release build and the osmiatest build:
//
//	go run ./tools/archcheck
//
// The exit code is 0 when every rule holds, 3 when archcheck reports a
// violation, and 1 when it cannot run the check.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

// Kind is the layer of the components of a root. A component never uses a
// component of a higher kind.
type Kind int

const (
	Format Kind = iota + 1
	Boundary
	Engine
	Wiring
	Entry
)

func (k Kind) String() string {
	switch k {
	case Format:
		return "format"
	case Boundary:
		return "boundary"
	case Engine:
		return "engine"
	case Wiring:
		return "wiring"
	case Entry:
		return "entry"
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// Rules holds the layer classification of internal/ packages.
// Roots maps each component root directory name to its layer Kind.
// Each entry of Leaf and Platform is the exact path of one package under internal/.
type Rules struct {
	Roots    map[string]Kind
	Leaf     []string
	Platform []string
}

// genImports are the packages of internal/ outside internal/gen that a
// generated package imports, by the path of the generated package. The
// functions of the log events take the typed texts of internal/dberr, so
// that the code that builds a line passes no raw string to it.
var genImports = map[string][]string{
	"gen/defs/events": {"dberr"},
}

var defaultRules = Rules{
	Roots: map[string]Kind{
		"format":         Format,
		"commithistory":  Boundary,
		"commitrequest":  Boundary,
		"keyrange":       Boundary,
		"kvstage":        Boundary,
		"queryprocessor": Engine,
		"adjudicator":    Engine,
		"eventlog":       Engine,
		"journal":        Engine,
		"storage":        Engine,
		"node":           Wiring,
		"backup":         Wiring,
		"delivery":       Wiring,
		"outbox":         Wiring,
		"process":        Wiring,
		"server":         Entry,
		"cli":            Entry,
	},
	Leaf: []string{
		"closeonce",
		"cron",
		"cursor",
		"dberr",
		"environment/diskerr",
		"fencetoken",
		"format/ids",
		"heapx",
		"opt",
		"tzdata",
		"version",
	},
	Platform: []string{
		"background",
		"environment/atomicfile",
		"environment/clock",
		"environment/vfs",
		"logging",
		"metrics",
		"process/memlimit",
		"testkit/testport",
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
	directiveFindings, err := checkBannedDirectives(".", directiveRoots)
	if err != nil {
		return 0, err
	}
	findings = append(findings, directiveFindings...)
	typedFindings, err := checkDefsAndIfaceAsserts(".", tags)
	if err != nil {
		return 0, err
	}
	findings = append(findings, typedFindings...)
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

func checkDefsAndIfaceAsserts(rootDir string, buildTags []string) ([]string, error) {
	var findings []string
	seen := map[string]bool{}
	usedAllow := map[ifaceAssertKey]bool{}
	for _, tag := range buildTags {
		pkgs, err := loadModulePackages(rootDir, tag)
		if err != nil {
			return nil, err
		}
		defsFindings, err := checkDefsTablesPkgs(rootDir, pkgs)
		if err != nil {
			return nil, err
		}
		ifaceFindings, used, err := checkIfaceAssertsPkgs(rootDir, pkgs, ifaceAssertAllowlist)
		if err != nil {
			return nil, err
		}
		teardownFindings, err := checkTeardownPkgs(rootDir, pkgs)
		if err != nil {
			return nil, err
		}
		for k, v := range used {
			if v {
				usedAllow[k] = true
			}
		}
		for _, f := range slices.Concat(defsFindings, ifaceFindings, teardownFindings) {
			if !seen[f] {
				seen[f] = true
				findings = append(findings, f)
			}
		}
	}
	findings = append(findings, staleIfaceAssertAllowlistFindings(ifaceAssertAllowlist, usedAllow)...)
	slices.Sort(findings)
	return findings, nil
}

// root returns the first element of the path rel.
func root(rel string) string {
	r, _, _ := strings.Cut(rel, "/")
	return r
}

// privateParent returns the directory that holds the last internal element
// of the path rel: Go lets only the packages under it import rel.
func privateParent(rel string) (string, bool) {
	p, _, ok := strings.CutLast(rel+"/", "/internal/")
	return p, ok
}

// edgeErr returns why component a may not import component b (in test code
// when test is true), or nil when the layer rules permit it.
func edgeErr(r Rules, a, b string, test bool) error {
	ka, kb := r.Roots[root(a)], r.Roots[root(b)]
	switch {
	case kb > ka:
		return fmt.Errorf("%s (%s) may not use %s (%s) of a higher kind", a, ka, b, kb)
	case !test && ka == Engine && kb == Engine && root(a) != root(b):
		return fmt.Errorf("%s may not use %s; engines do not use each other", a, b)
	case !test && strings.HasPrefix(a+"/", b+"/internal/"):
		return fmt.Errorf("%s may not use %s, which holds it", a, b)
	}
	if p, ok := privateParent(b); ok && a != p && !strings.HasPrefix(a, p+"/") {
		return fmt.Errorf("%s may not use %s, which is private to internal/%s", a, b, p)
	}
	return nil
}

// validateRules checks that r has valid root entries and disjoint, valid Leaf
// and Platform paths.
func validateRules(r Rules) error {
	for name, k := range r.Roots {
		if name == "" || strings.Contains(name, "/") || k < Format || k > Entry {
			return fmt.Errorf("invalid root %q of kind %s", name, k)
		}
	}
	seen := map[string]bool{}
	for _, p := range slices.Concat(r.Leaf, r.Platform) {
		switch {
		case p == "":
			return errors.New("the rules contain an empty path")
		case seen[p]:
			return fmt.Errorf("the rules hold %q twice", p)
		case isGen(p) || isTestOnly(p):
			return fmt.Errorf("rule %q overlaps gen or test-only packages", p)
		}
		seen[p] = true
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

// list returns the packages of the module in dir and their dependencies in
// the build with the tag.
func list(dir, tag string) ([]Package, error) {
	return listPackages(dir, tag, "-deps", "./...")
}

// listPackages returns the packages that go list gives for the arguments in
// the build with the tag.
func listPackages(dir, tag string, args ...string) ([]Package, error) {
	cmd := exec.Command("go", slices.Concat([]string{"list", "-json=ImportPath,Imports,TestImports,XTestImports", "-tags", tag}, args)...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list -tags %q %s: %w: %s", tag, strings.Join(args, " "), err, stderr.String())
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

// Tier is the kind of rule that holds a package of internal/.
type Tier int

const (
	Unruled Tier = iota
	Gen
	Leaf
	Platform
	Comp
)

// owner is the rule that holds the code of a package: its tier and, for a
// component or a generated package, its path.
type owner struct {
	tier Tier
	comp string
}

func (o owner) String() string {
	switch o.tier {
	case Gen:
		return "generated package"
	case Leaf:
		return "leaf foundation package"
	case Platform:
		return "platform foundation package"
	case Unruled:
		return "package without a rule"
	case Comp:
	}
	return "component " + o.comp
}

// ownerOf returns the rule of the exact path internal/<rel>, which is not a
// test-only helper.
func ownerOf(r Rules, rel string) owner {
	switch {
	case isGen(rel):
		return owner{tier: Gen, comp: rel}
	case slices.Contains(r.Leaf, rel):
		return owner{tier: Leaf}
	case slices.Contains(r.Platform, rel):
		return owner{tier: Platform}
	}
	if _, ok := r.Roots[root(rel)]; ok {
		return owner{tier: Comp, comp: rel}
	}
	return owner{}
}

// helperOwner returns the rule of the test-only helper internal/<rel>: the
// rule of the package whose test code it is, and the rule of a platform
// package under internal/testkit/.
func helperOwner(r Rules, rel string) owner {
	if strings.HasPrefix(rel, "testkit/") {
		return owner{tier: Platform}
	}
	return ownerOf(r, imported(rel))
}

// imported returns the package whose rule an import of internal/<rel> obeys.
// A test-only helper outside internal/testkit/ is test code of the package of
// its parent directory, so an import of the helper is an import of that
// package.
func imported(rel string) string {
	for isTestOnly(rel) && !strings.HasPrefix(rel, "testkit/") {
		rel = path.Dir(rel)
	}
	return rel
}

// check returns a finding for each unclassified package under internal/, each
// forbidden direct import across internal/ layer boundaries, each forbidden
// import of cmd/... and suites under test/, and each violation of the named
// direct and transitive prohibitions checked by topology.go.
func check(r Rules, pkgs []Package) []string {
	var findings []string
	for _, p := range pkgs {
		prod := Package{ImportPath: p.ImportPath, Imports: p.Imports}
		tests := Package{ImportPath: p.ImportPath, TestImports: p.TestImports, XTestImports: p.XTestImports}
		switch {
		case isUnder(p.ImportPath, "cmd/osmia-sdk-testserver"):
			findings = append(findings, checkSuiteImports(prod, testserverAllowedInternal, testserverPolicy)...)
			findings = append(findings, checkSuiteImports(tests, testserverTestAllowedInternal, testserverTestPolicy)...)
		case isUnder(p.ImportPath, "cmd"):
			findings = append(findings, checkSuiteImports(prod, cmdAllowedInternal, cmdPolicy)...)
			findings = append(findings, checkSuiteImports(tests, cmdTestAllowedInternal, cmdTestPolicy)...)
		case isUnder(p.ImportPath, "test/conformance"):
			findings = append(findings, checkSuiteImports(p, conformanceAllowedInternal, conformancePolicy)...)
			findings = append(findings, checkModuleImports(p, conformanceAllowedModule, conformanceModulePolicy)...)
		case isUnder(p.ImportPath, "test/sdkcontract"):
			findings = append(findings, checkSuiteImports(p, sdkcontractAllowedInternal, sdkcontractPolicy)...)
			findings = append(findings, checkModuleImports(p, sdkcontractAllowedModule, sdkcontractModulePolicy)...)
		case isUnder(p.ImportPath, "test/querygen"):
			findings = append(findings, checkSuiteImports(prod, generatorAllowedInternal, generatorPolicy)...)
			findings = append(findings, checkModuleImports(prod, generatorAllowedModule, generatorModulePolicy)...)
		case isUnder(p.ImportPath, "test/boundary"):
			findings = append(findings, checkSuiteImports(p, boundaryAllowedInternal, boundaryPolicy)...)
		case isUnder(p.ImportPath, "test/harness/archive"):
			findings = append(findings, checkSuiteImports(p, archiveAllowedInternal, archivePolicy)...)
			findings = append(findings, checkModuleImports(prod, archiveProdAllowedModule, archiveModulePolicy)...)
			findings = append(findings, checkModuleImports(tests, archiveAllowedModule, archiveModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/history"):
			findings = append(findings, checkSuiteImports(p, historyAllowedInternal, historyPolicy)...)
			findings = append(findings, checkModuleImports(p, historyAllowedModule, historyModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/sqlmodel"):
			findings = append(findings, checkSuiteImports(p, sqlmodelAllowedInternal, sqlmodelPolicy)...)
			findings = append(findings, checkModuleImports(p, sqlmodelAllowedModule, sqlmodelModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/workload"):
			findings = append(findings, checkSuiteImports(p, workloadAllowedInternal, workloadPolicy)...)
			findings = append(findings, checkModuleImports(p, workloadAllowedModule, workloadModulePolicy)...)
		case isUnder(p.ImportPath, "test/harness/check"):
			findings = append(findings, checkSuiteImports(p, checkAllowedInternal, checkPolicy)...)
			findings = append(findings, checkModuleImports(prod, checkAllowedModule, checkModulePolicy)...)
			findings = append(findings, checkModuleImports(tests, checkTestAllowedModule, checkModulePolicy)...)
		default:
			if from, ok := strings.CutPrefix(p.ImportPath, prefix); ok {
				findings = append(findings, checkPackage(r, p, from)...)
			}
		}
	}
	return append(findings, checkTopology(pkgs)...)
}

// checkPackage returns the findings of the package internal/<from>.
func checkPackage(r Rules, p Package, from string) []string {
	if isTestOnly(from) {
		o := helperOwner(r, from)
		if o.tier == Unruled {
			return []string{fmt.Sprintf("internal/%s is a test-only helper of internal/%s, which has no architecture rule: classify it in tools/archcheck", from, imported(from))}
		}
		who := fmt.Sprintf("internal/%s (test code of the %s) imports", from, o)
		return checkImports(r, o, who, slices.Concat(p.Imports, p.TestImports, p.XTestImports), nil, true)
	}
	o := ownerOf(r, from)
	if o.tier == Unruled {
		return []string{fmt.Sprintf("internal/%s has no architecture rule: classify it in tools/archcheck", from)}
	}
	who := fmt.Sprintf("internal/%s (%s)", from, o)
	findings := checkImports(r, o, who+" imports", p.Imports, nil, false)
	return append(findings, checkImports(r, o, "test files of "+who+" import", slices.Concat(p.TestImports, p.XTestImports), p.Imports, true)...)
}

// checkImports returns a finding for each import of imports, outside skip,
// that the code of the owner o may not import. test tells whether the code
// is test code.
func checkImports(r Rules, o owner, who string, imports, skip []string, test bool) []string {
	var findings []string
	var seen []string
	for _, imp := range imports {
		to, ok := strings.CutPrefix(imp, prefix)
		if !ok || slices.Contains(seen, to) || slices.Contains(skip, imp) {
			continue
		}
		seen = append(seen, to)
		if why := importErr(r, o, to, test); why != "" {
			findings = append(findings, fmt.Sprintf("%s internal/%s; %s", who, to, why))
		}
	}
	return findings
}

// importErr returns why the code of the owner o may not import internal/<to>,
// or "" when it may. test tells whether the code is test code.
func importErr(r Rules, o owner, to string, test bool) string {
	if isTestOnly(to) {
		switch {
		case !test:
			return "only test files use it"
		case strings.HasPrefix(to, "testkit/"):
			return ""
		}
	}
	t := ownerOf(r, imported(to))
	switch o.tier {
	case Unruled:
		return ""
	case Gen:
		if t.tier != Gen && t.tier != Unruled && !slices.Contains(genImports[o.comp], imported(to)) {
			return "generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them"
		}
		return ""
	case Leaf:
		if t.tier == Platform || t.tier == Comp {
			return "leaf foundation packages use only leaf foundation packages and internal/gen"
		}
		return ""
	case Platform:
		if t.tier == Comp {
			return "platform foundation packages use only foundation packages and internal/gen"
		}
		return ""
	case Comp:
	}
	switch t.tier {
	case Unruled, Gen, Leaf:
		return ""
	case Platform:
		if r.Roots[root(o.comp)] == Format {
			return "format components use no platform foundation package"
		}
		return ""
	case Comp:
	}
	if err := edgeErr(r, o.comp, t.comp, test); err != nil {
		return err.Error()
	}
	return ""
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
// the paths of the importing package and the imported package in the module.
func checkModuleImports(p Package, allowed func(from, to string) bool, policy string) []string {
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
			if !allowed(pkgName, to) {
				findings = append(findings, fmt.Sprintf("%s imports %s; %s", pkgName, to, policy))
			}
		}
	}
	return findings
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
	return under(rel, []string{"gen"})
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
