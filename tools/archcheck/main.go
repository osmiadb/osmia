// Command archcheck checks the dependency boundaries across the packages of the
// module, enforces hub statelessness and topology envelopes across the five
// hub roots, caps non-test non-generated Go file sizes and receiver method
// counts, and rejects banned suppression directives.
//
// Under internal/, each package has a rule of its exact path, and a package
// without one is a finding. A directory that only groups packages, such as
// internal/environment, holds no Go files, so it needs no rule. A package
// belongs to one of these tiers:
//
//   - test-only helpers: packages under internal/testkit/ (except
//     internal/testkit/testport) and packages whose directory name ends in
//     "test". Only test files and other test-only helpers import them. A
//     helper is test code of the package of its parent directory, and the
//     helpers under internal/testkit/ are test code of a platform package. An
//     import of a helper outside internal/testkit/ is an import of the package
//     whose test code it is.
//   - generated definitions: packages under internal/gen/. They import no other
//     internal package, except the exact imports that genImports lists.
//   - leaf foundation packages (Leaf): errors, cron expressions, time zones,
//     version, the tokens that clients make, the kinds of disk errors, the
//     generic heap, the values that may be missing, the release of a pin,
//     the cursor of a range of keys, and the domain ID types. They import only
//     other leaf packages and internal/gen/.
//   - platform foundation packages (Platform): logs, metrics, background
//     execution, the clock, the file system, the memory limit, and the test
//     ports. They import only foundation packages and internal/gen/.
//   - components: packages with an explicit list of the components they may
//     import (MayUse).
//
// Component rules are partitioned across seven subsystem rule files
// (rules_queryprocessor.go, rules_sql.go, rules_storage.go, rules_journal.go,
// rules_node.go, rules_adjudicator_server.go, rules_harness.go) and merged
// into defaultRules.Components without duplicate keys.
//
// The first element of the path of a component is its root, and the root
// gives the kind of the component. The kinds rank from the bottom up:
//
//	format < boundary < engine < wiring < entry
//
// The byte formats (format) are at the bottom. The values that cross the
// responsibilities (commitrequest) are the boundary. The four responsibilities
// (queryprocessor, adjudicator, journal, storage) are the engines. The node
// and the process (node, process) wire the engines together. The server and
// the command line (server, cli) are the entries. Each entry of MayUse and
// MayTestUse obeys three rules. It never names a component of a higher kind,
// so the tests of a component that is not an entry never import an entry. In
// MayUse, an engine names another engine only under its own root. It names a
// private package only from under the parent of that package. A component
// imports the foundation packages and internal/gen/, except that a format
// component imports no platform package.
//
// A package <parent>/internal, or a package under it, is private to <parent>,
// as Go makes it. When <parent> is not a root, it is a component of its own.
// A private package is a component of its own path. It takes its kind from its
// root, takes nothing of the MayUse of its parent, and never lists its parent
// in MayUse. So a component splits its code into private packages, each with a
// rule of its own, without a new root.
//
// The test files of a package of internal/ may import what the package may
// import, the test-only helpers, and the components that the MayTestUse of
// its component lists, such as a white-box test that runs the component with
// other components.
//
// Outside internal/, archcheck checks cmd/, cmd/osmia-sdk-testserver,
// test/conformance, test/sdkcontract, test/querygen, test/rangegen,
// test/boundary, test/harness/history, test/harness/sqlmodel,
// test/harness/workload, and test/harness/check via rules_harness.go.
//
// directives.go scans Go comments under cmd/, internal/, tools/, and test/
// (skipping testdata directories) and rejects banned suppression directives.
//
// topology.go proves transitively that no component or test-only helper
// permitted for test/harness/check, test/harness/sqlmodel, or
// test/harness/workload reaches a forbidden live-server component, that
// storage/kv cannot reach format, that workload-allowed components cannot
// reach storage/, and that the external MayUse envelopes of the four
// internal/ hub roots (node, adjudicator, server, queryprocessor) do not widen.
//
// stateless.go enforces non-increasing state, concurrency, atomic free-function,
// sync.Once*, map-field, unexported-interface-field, mutable package-var, and
// goroutine-spawn ceilings across all five hub roots (internal/node,
// internal/adjudicator, internal/server, internal/queryprocessor,
// test/harness/check) on both default and osmiatest builds.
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
// monolith.go enforces repo-wide non-increasing ceilings on non-test,
// non-generated Go file line counts and receiver method counts on both default
// and osmiatest builds.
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

// Component defines the dependency boundary of one package under internal/.
// The package imports foundation packages, internal/gen/..., and the
// components in MayUse. Its test files also import the test-only helpers and
// the components in MayTestUse, such as a white-box test that runs the
// component with other components.
type Component struct {
	MayUse     []string
	MayTestUse []string
}

// Rules holds the architectural classification and allowed component edges.
// Each entry of Leaf, Platform, and Components is the exact path of one
// package under internal/.
type Rules struct {
	Roots      map[string]Kind
	Leaf       []string
	Platform   []string
	Components map[string]Component
}

type componentSet struct {
	name       string
	components map[string]Component
}

var defaultComponentSets = []componentSet{
	{name: "queryprocessor", components: queryprocessorComponents},
	{name: "sql", components: sqlComponents},
	{name: "storage", components: storageComponents},
	{name: "journal", components: journalComponents},
	{name: "node", components: nodeComponents},
	{name: "adjudicator_server", components: adjudicatorServerComponents},
}

func mergeComponentSets(sets []componentSet) (map[string]Component, []string) {
	merged := map[string]Component{}
	owners := map[string]string{}
	var dups []string
	for _, s := range sets {
		for _, k := range slices.Sorted(maps.Keys(s.components)) {
			if prev, exists := owners[k]; exists {
				dups = append(dups, fmt.Sprintf("component %q is registered in both %s and %s", k, prev, s.name))
				continue
			}
			owners[k] = s.name
			merged[k] = s.components[k]
		}
	}
	return merged, dups
}

// genImports are the packages of internal/ outside internal/gen that a
// generated package imports, by the path of the generated package. The
// functions of the log events take the typed texts of internal/dberr, so
// that the code that builds a line passes no raw string to it.
var genImports = map[string][]string{
	"gen/defs/events": {"dberr"},
}

var defaultRules = func() Rules {
	comps, _ := mergeComponentSets(defaultComponentSets)
	return Rules{
		Roots: map[string]Kind{
			"format":         Format,
			"commithistory":  Boundary,
			"commitrequest":  Boundary,
			"keyrange":       Boundary,
			"queryprocessor": Engine,
			"adjudicator":    Engine,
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
			"environment/clock",
			"environment/vfs",
			"logging",
			"metrics",
			"process/memlimit",
			"testkit/testport",
		},
		Components: comps,
	}
}()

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
	if _, dups := mergeComponentSets(defaultComponentSets); len(dups) > 0 {
		return 0, fmt.Errorf("duplicate component rules: %s", strings.Join(dups, "; "))
	}
	if err := validateRules(defaultRules); err != nil {
		return 0, fmt.Errorf("invalid architecture rules: %w", err)
	}
	findings := checkRuleInvariants(defaultRules)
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
	hubFindings, err := checkHubStateless(".", tags)
	if err != nil {
		return 0, err
	}
	findings = append(findings, hubFindings...)
	monolithFindings, err := checkMonoliths(".", tags)
	if err != nil {
		return 0, err
	}
	findings = append(findings, monolithFindings...)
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
	i := strings.LastIndex(rel+"/", "/internal/")
	if i < 0 {
		return "", false
	}
	return rel[:i], true
}

// edgeErr returns why the component a may not list the component b in MayUse,
// or in MayTestUse when test is true, or nil when it may.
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

// validateRules checks that r is internally consistent, that each edge obeys
// edgeErr, and that MayUse forms a directed acyclic graph.
func validateRules(r Rules) error {
	for name, k := range r.Roots {
		if name == "" || strings.Contains(name, "/") || k < Format || k > Entry {
			return fmt.Errorf("invalid root %q of kind %s", name, k)
		}
	}
	seen := map[string]bool{}
	for _, p := range slices.Concat(r.Leaf, r.Platform, slices.Sorted(maps.Keys(r.Components))) {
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

	compNames := slices.Sorted(maps.Keys(r.Components))
	for _, name := range compNames {
		if _, ok := r.Roots[root(name)]; !ok {
			return fmt.Errorf("component %q has the unclassified root %q", name, root(name))
		}
		if p, ok := privateParent(name); ok && p != root(name) {
			if _, ok := r.Components[p]; !ok {
				return fmt.Errorf("component %q is private to internal/%s, which is no component", name, p)
			}
		}
		comp := r.Components[name]
		for i, list := range [][]string{comp.MayUse, comp.MayTestUse} {
			field := []string{"MayUse", "MayTestUse"}[i]
			for j, target := range list {
				switch {
				case target == name:
					return fmt.Errorf("component %q lists itself in %s", name, field)
				case slices.Contains(list[:j], target):
					return fmt.Errorf("component %q lists %q twice in %s", name, target, field)
				case i == 1 && slices.Contains(comp.MayUse, target):
					return fmt.Errorf("component %q lists %q in both MayUse and MayTestUse", name, target)
				}
				if _, ok := r.Components[target]; !ok {
					return fmt.Errorf("component %q %s references unknown component %q", name, field, target)
				}
				if err := edgeErr(r, name, target, i == 1); err != nil {
					return fmt.Errorf("component %q %s: %w", name, field, err)
				}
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
	if _, ok := r.Components[rel]; ok {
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

// check returns a finding for each package under internal/ without a rule,
// each forbidden import across internal/ boundaries, and each forbidden import
// of cmd/... and of the suites under test/.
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
		case isUnder(p.ImportPath, "test/rangegen"):
			findings = append(findings, checkSuiteImports(prod, rangegenAllowedInternal, rangegenPolicy)...)
			findings = append(findings, checkModuleImports(prod, rangegenAllowedModule, rangegenModulePolicy)...)
		case isUnder(p.ImportPath, "test/boundary"):
			findings = append(findings, checkSuiteImports(p, boundaryAllowedInternal, boundaryPolicy)...)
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
			findings = append(findings, checkModuleImports(p, checkAllowedModule, checkModulePolicy)...)
		default:
			if from, ok := strings.CutPrefix(p.ImportPath, prefix); ok {
				findings = append(findings, checkPackage(r, p, from)...)
			}
		}
	}
	return findings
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
	comp := r.Components[o.comp]
	if t.comp == o.comp || slices.Contains(comp.MayUse, t.comp) || test && slices.Contains(comp.MayTestUse, t.comp) {
		return ""
	}
	if err := edgeErr(r, o.comp, t.comp, test); err != nil {
		return err.Error()
	}
	if test {
		return fmt.Sprintf("component %s lists %s in neither MayUse nor MayTestUse", o.comp, t.comp)
	}
	return fmt.Sprintf("component %s does not list %s in MayUse", o.comp, t.comp)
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
