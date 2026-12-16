package main

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestDefaultRulesSatisfyArchitecturalInvariants(t *testing.T) {
	if err := validateRules(defaultRules); err != nil {
		t.Fatalf("validateRules(defaultRules): %v", err)
	}

	// Persistent byte formats depend on no responsibility and no commitrequest,
	// only on other byte formats.
	for name, comp := range defaultRules.Components {
		if !under(name, []string{"format"}) {
			continue
		}
		if comp.Responsibility != None {
			t.Errorf("format component %q = %+v, want Responsibility None", name, comp)
		}
		for _, target := range slices.Concat(comp.MayUse, comp.MayTestUse) {
			if !under(target, []string{"format"}) {
				t.Errorf("format component %q may use %q outside internal/format", name, target)
			}
		}
	}

	// Each package of a leaf tree is its own component.
	for name := range defaultRules.Components {
		for _, tree := range defaultRules.LeafTrees {
			if under(name, []string{tree}) {
				if got, ok := owner(defaultRules, name); !ok || got != name {
					t.Errorf("owner(%q) = %q, %v; want the component itself", name, got, ok)
				}
			}
		}
	}

	// Only Query Processor, Adjudicator, and node may depend on commitrequest.
	for name, comp := range defaultRules.Components {
		if !slices.Contains(comp.MayUse, "commitrequest") {
			continue
		}
		if name != "node" && comp.Responsibility != QueryProcessor && comp.Responsibility != Adjudicator {
			t.Errorf("component %q (%s) may use commitrequest; only node, Query Processor, and Adjudicator may use it", name, comp.Responsibility)
		}
	}

	// Concrete Journal implementations stay mutually isolated.
	for _, impl := range []string{"journal/commitlog", "journal/mem"} {
		for _, target := range defaultRules.Components[impl].MayUse {
			if target != "journal" && strings.HasPrefix(target, "journal/") {
				t.Errorf("%s MayUse includes sibling implementation %s", impl, target)
			}
		}
	}

	// The KV Store treats keys and values as opaque bytes and cannot reach
	// format, directly or transitively.
	for name := range defaultRules.Components {
		if under(name, []string{"format"}) && reaches(defaultRules.Components, "storage/kv", name) {
			t.Errorf("storage/kv reaches %s; the KV Store must treat keys and values as opaque bytes", name)
		}
	}

	// Responsibilities do not reach each other even transitively through
	// shared components.
	for fromName, fromComp := range defaultRules.Components {
		if fromComp.Responsibility == None {
			continue
		}
		for toName, toComp := range defaultRules.Components {
			if toComp.Responsibility == None || toComp.Responsibility == fromComp.Responsibility {
				continue
			}
			if reaches(defaultRules.Components, fromName, toName) {
				t.Errorf("component %s (%s) transitively reaches %s (%s)", fromName, fromComp.Responsibility, toName, toComp.Responsibility)
			}
		}
	}
}

func reaches(components map[string]Component, start, goal string) bool {
	seen := map[string]bool{}
	var dfs func(string) bool
	dfs = func(cur string) bool {
		for _, next := range components[cur].MayUse {
			if next == goal {
				return true
			}
			if !seen[next] {
				seen[next] = true
				if dfs(next) {
					return true
				}
			}
		}
		return false
	}
	return dfs(start)
}

func TestValidateRulesRejectsBrokenDefinitions(t *testing.T) {
	cases := map[string]Rules{
		"duplicate foundation": {
			Foundation: []string{"dberr", "dberr"},
		},
		"test-only in foundation": {
			Foundation: []string{"testkit/leakcheck"},
		},
		"gen in components": {
			Components: map[string]Component{"gen/defs": {}},
		},
		"test-only in components": {
			Components: map[string]Component{"journal/journaltest": {}},
		},
		"overlap between foundation and component": {
			Foundation: []string{"environment/clock"},
			Components: map[string]Component{"environment": {}},
		},
		"self edge": {
			Components: map[string]Component{
				"node": {MayUse: []string{"node"}},
			},
		},
		"duplicate MayUse": {
			Components: map[string]Component{
				"format": {},
				"node":   {MayUse: []string{"format", "format"}},
			},
		},
		"unknown MayUse target": {
			Components: map[string]Component{
				"node": {MayUse: []string{"missing"}},
			},
		},
		"cross-responsibility MayUse": {
			Components: map[string]Component{
				"journal": {Responsibility: Journal, MayUse: []string{"storage"}},
				"storage": {Responsibility: Storage},
			},
		},
		"cycle across components": {
			Components: map[string]Component{
				"a": {MayUse: []string{"b"}},
				"b": {MayUse: []string{"c"}},
				"c": {MayUse: []string{"a"}},
			},
		},
		"cycle across leaf packages": {
			LeafTrees: []string{"format"},
			Components: map[string]Component{
				"format/keyspace":        {MayUse: []string{"format/keyspace/bitmap"}},
				"format/keyspace/bitmap": {MayUse: []string{"format/keyspace"}},
			},
		},
		"MayTestUse of itself": {
			Components: map[string]Component{
				"node": {MayTestUse: []string{"node"}},
			},
		},
		"duplicate MayTestUse": {
			Components: map[string]Component{
				"format/keyspace": {},
				"node":            {MayTestUse: []string{"format/keyspace", "format/keyspace"}},
			},
		},
		"MayTestUse repeats MayUse": {
			Components: map[string]Component{
				"format/keyspace": {},
				"node":            {MayUse: []string{"format/keyspace"}, MayTestUse: []string{"format/keyspace"}},
			},
		},
		"unknown MayTestUse target": {
			Components: map[string]Component{
				"node": {MayTestUse: []string{"missing"}},
			},
		},
		"MayTestUse of the server": {
			Components: map[string]Component{
				"server": {},
				"node":   {MayTestUse: []string{"server"}},
			},
		},
		"MayTestUse of the command line": {
			Components: map[string]Component{
				"cli":            {},
				"queryprocessor": {MayTestUse: []string{"cli"}},
			},
		},
	}
	for name, r := range cases {
		if err := validateRules(r); err == nil {
			t.Errorf("%s: validateRules succeeded, want error", name)
		}
	}
}

func TestIsTestOnlyMatchesStructuralConvention(t *testing.T) {
	wantTest := []string{
		"testkit/leakcheck",
		"testkit/testworkers",
		"testkit/fuzzcheck",
		"testkit/backgroundtest",
		"adjudicator/adjtest",
		"dberr/dberrtest",
		"journal/journaltest",
		"queryprocessor/types/typestest",
		"storage/kv/kvtest",
		"tzdata/tzdatatest",
	}
	for _, rel := range wantTest {
		if !isTestOnly(rel) {
			t.Errorf("isTestOnly(%q) = false, want true", rel)
		}
	}

	wantProd := []string{
		"testkit",
		"testkit/testport",
		"server",
		"storage/kv",
		"queryprocessor/sql/syntax",
	}
	for _, rel := range wantProd {
		if isTestOnly(rel) {
			t.Errorf("isTestOnly(%q) = true, want false", rel)
		}
	}
}

func TestCheckEnforcesBoundariesOnDefaultRules(t *testing.T) {
	pkgs := []Package{
		// Forbidden cross-responsibility imports in both directions.
		{ImportPath: prefix + "journal", Imports: []string{prefix + "storage/statemachine", prefix + "format/logentry"}},
		{ImportPath: prefix + "journal/commitlog", Imports: []string{prefix + "storage/kv", prefix + "journal/mem"}},
		{ImportPath: prefix + "storage/statemachine", Imports: []string{prefix + "journal", prefix + "format/logentry"}},
		{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "journal/commitlog", prefix + "format/keyspace"}},
		// Allowed and forbidden commitrequest imports.
		{ImportPath: prefix + "queryprocessor/txn", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "adjudicator", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "server", Imports: []string{prefix + "commitrequest"}},
		// The server reaches the SQL layers and the log format only through
		// the Query Processor and the node.
		{ImportPath: prefix + "server", Imports: []string{prefix + "queryprocessor/sql/bind", prefix + "queryprocessor/sql/exec", prefix + "format/logentry"}},
		// The Adjudicator uses its leaf components, and they use neither the
		// Adjudicator nor each other.
		{ImportPath: prefix + "adjudicator", Imports: []string{prefix + "adjudicator/internal/ring", prefix + "adjudicator/internal/kvcache"}},
		{ImportPath: prefix + "adjudicator/internal/ring", Imports: []string{prefix + "adjudicator", prefix + "format/keyspace"}},
		{ImportPath: prefix + "adjudicator/internal/kvcache", Imports: []string{prefix + "commitrequest", prefix + "format/keyspace", prefix + "adjudicator/internal/ring"}},
		// Pure leaf components inside Query Processor and format.
		{ImportPath: prefix + "queryprocessor/sql/syntax", Imports: []string{prefix + "queryprocessor/types"}},
		{ImportPath: prefix + "queryprocessor/types", Imports: []string{prefix + "format/keyspace"}},
		{ImportPath: prefix + "queryprocessor/catalog", Imports: []string{prefix + "commitrequest", prefix + "queryprocessor/types"}},
		{ImportPath: prefix + "format/logentry", Imports: []string{prefix + "commitrequest", prefix + "storage/kv", prefix + "dberr"}},
		// The binder evaluates expressions over the column batches of format.
		{ImportPath: prefix + "queryprocessor/sql/bind", Imports: []string{prefix + "format/colpart"}},
		{ImportPath: prefix + "queryprocessor/sql/plan", Imports: []string{prefix + "format/colpart"}},
		// The State Machine and the node own the Columnar Store, which uses
		// the format packages and no other storage package.
		{ImportPath: prefix + "storage/statemachine", Imports: []string{prefix + "storage/columnar"}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "storage/columnar"}},
		{ImportPath: prefix + "storage/columnar", Imports: []string{prefix + "format/colpart", prefix + "storage/kv"}},
		{ImportPath: prefix + "queryprocessor/access", Imports: []string{prefix + "storage/columnar"}},
		// Foundation, gen, grouping dirs, unclassified packages, and test-only helpers.
		{ImportPath: prefix + "gen/defs/keys", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "dberr", Imports: []string{prefix + "node"}},
		{ImportPath: prefix + "storage/stream", Imports: []string{prefix + "storage/kv/kvtest", prefix + "testkit/testworkers"}},
		{ImportPath: prefix + "journal/journaltest", Imports: []string{prefix + "server"}},
		{ImportPath: prefix + "environment", Imports: []string{prefix + "environment/vfs"}},
		{ImportPath: prefix + "unknown/sub", Imports: []string{prefix + "dberr"}},
	}
	want := []string{
		"internal/journal of Journal imports internal/storage/statemachine of Storage; responsibilities do not import each other",
		"internal/journal/commitlog of Journal imports internal/storage/kv of Storage; responsibilities do not import each other",
		"internal/journal/commitlog (component journal/commitlog) imports internal/journal/mem (component journal/mem), which is not in its allowed dependencies",
		"internal/storage/statemachine of Storage imports internal/journal of Journal; responsibilities do not import each other",
		"internal/storage/kv of Storage imports internal/journal/commitlog of Journal; responsibilities do not import each other",
		"internal/storage/kv (component storage/kv) imports internal/format/keyspace (component format/keyspace), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/queryprocessor/sql/bind (component queryprocessor/sql/bind), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/queryprocessor/sql/exec (component queryprocessor/sql/exec), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/format/logentry (component format/logentry), which is not in its allowed dependencies",
		"internal/adjudicator/internal/ring (component adjudicator/internal/ring) imports internal/adjudicator (component adjudicator), which is not in its allowed dependencies",
		"internal/adjudicator/internal/ring (component adjudicator/internal/ring) imports internal/format/keyspace (component format/keyspace), which is not in its allowed dependencies",
		"internal/adjudicator/internal/kvcache (component adjudicator/internal/kvcache) imports internal/adjudicator/internal/ring (component adjudicator/internal/ring), which is not in its allowed dependencies",
		"internal/queryprocessor/sql/syntax (component queryprocessor/sql/syntax) imports internal/queryprocessor/types (component queryprocessor/types), which is not in its allowed dependencies",
		"internal/queryprocessor/types (component queryprocessor/types) imports internal/format/keyspace (component format/keyspace), which is not in its allowed dependencies",
		"internal/queryprocessor/catalog (component queryprocessor/catalog) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/format/logentry (component format/logentry) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/format/logentry (component format/logentry) imports internal/storage/kv (component storage/kv), which is not in its allowed dependencies",
		"internal/queryprocessor/sql/plan (component queryprocessor/sql/plan) imports internal/format/colpart (component format/colpart), which is not in its allowed dependencies",
		"internal/storage/columnar (component storage/columnar) imports internal/storage/kv (component storage/kv), which is not in its allowed dependencies",
		"internal/queryprocessor/access of Query Processor imports internal/storage/columnar of Storage; responsibilities do not import each other",
		"internal/gen/defs/keys imports internal/dberr; generated packages under internal/gen use no other internal package",
		"internal/dberr imports internal/node; foundation packages use only foundation packages and internal/gen",
		"internal/storage/stream imports internal/storage/kv/kvtest, which only test files use",
		"internal/storage/stream imports internal/testkit/testworkers, which only test files use",
		"internal/environment is a grouping directory and must hold no Go files",
		"internal/unknown/sub has no architecture rule: classify it in tools/archcheck",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The sub-components of the Query Processor import each other in one
// direction only: the binder and the planner reach no storage access, DDL and
// row access do not import each other, the descriptors of a scan that the
// planner and row access share reach neither of them, and nothing below the
// executor imports it.
func TestCheckRejectsReverseEdgesInsideQueryProcessor(t *testing.T) {
	edges := [][2]string{
		{"queryprocessor/sql/bind", "queryprocessor/access"},
		{"queryprocessor/sql/plan", "queryprocessor/txn"},
		{"queryprocessor/sql/plan", "queryprocessor/access"},
		{"queryprocessor/scanplan", "queryprocessor/access"},
		{"queryprocessor/scanplan", "queryprocessor/sql/plan"},
		{"queryprocessor/scanplan", "queryprocessor/sql/bind"},
		{"queryprocessor/scanplan", "queryprocessor/account"},
		{"queryprocessor/ddl", "queryprocessor/access"},
		{"queryprocessor/ddl", "queryprocessor/txn"},
		{"queryprocessor/access", "queryprocessor/ddl"},
		{"queryprocessor/access", "queryprocessor/sql/exec"},
		{"queryprocessor/txn", "queryprocessor/access"},
		{"queryprocessor/catalog", "queryprocessor/account"},
		{"queryprocessor/sql/exec", "queryprocessor"},
		{"cli", "queryprocessor"},
	}
	var pkgs []Package
	var want []string
	for _, e := range edges {
		pkgs = append(pkgs, Package{ImportPath: prefix + e[0], Imports: []string{prefix + e[1]}})
		want = append(want, fmt.Sprintf("internal/%s (component %s) imports internal/%s (component %s), which is not in its allowed dependencies", e[0], e[0], e[1], e[1]))
	}
	// Longest-prefix ownership: a subpackage belongs to its sub-component.
	pkgs = append(pkgs, Package{ImportPath: prefix + "queryprocessor/sql/bind/inner", Imports: []string{prefix + "queryprocessor/access"}})
	want = append(want, "internal/queryprocessor/sql/bind/inner (component queryprocessor/sql/bind) imports internal/queryprocessor/access (component queryprocessor/access), which is not in its allowed dependencies")
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckIsolatesCmdConformanceAndBoundarySuites(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath:  module + "/cmd/osmia",
			Imports:     []string{prefix + "server", prefix + "testkit/testworkers", prefix + "journal/journaltest"},
			TestImports: []string{prefix + "testkit/testworkers"},
		},
		{
			ImportPath: module + "/test/conformance",
			Imports: []string{
				prefix + "testkit/leakcheck",
				prefix + "testkit/testworkers",
				prefix + "environment/clock",
				prefix + "gen/osmia/v1",
				prefix + "gen/osmia/v1/osmiav1connect",
				prefix + "gen/defs/reasons",
				prefix + "gen/internalv1",
				prefix + "queryprocessor/catalog",
			},
			TestImports: []string{
				prefix + "storage/statemachine",
				prefix + "node",
			},
			XTestImports: []string{
				prefix + "queryprocessor/access",
			},
		},
		{
			ImportPath: module + "/test/boundary",
			XTestImports: []string{
				prefix + "journal",
				prefix + "journal/commitlog",
				prefix + "journal/journaltest",
				prefix + "format/logentry",
				prefix + "environment/vfs",
				prefix + "testkit/leakcheck",
				prefix + "storage/statemachine",
				prefix + "format/keyspace",
			},
		},
	}
	want := []string{
		"cmd/osmia imports internal/testkit/testworkers, which only test files use",
		"cmd/osmia imports internal/journal/journaltest, which only test files use",
		"test/conformance imports internal/gen/internalv1; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/...",
		"test/conformance imports internal/queryprocessor/catalog; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/...",
		"test/conformance imports internal/storage/statemachine; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/...",
		"test/conformance imports internal/node; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/...",
		"test/conformance imports internal/queryprocessor/access; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, internal/gen/osmia/v1/..., and internal/gen/defs/...",
		"test/boundary imports internal/storage/statemachine; test/boundary may import only internal/journal/..., internal/format/logentry, internal/environment/..., and internal/testkit/...",
		"test/boundary imports internal/format/keyspace; test/boundary may import only internal/journal/..., internal/format/logentry, internal/environment/..., and internal/testkit/...",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The data and the SQL model of the harness import nothing of the code that
// they check: an import of the binder, the planner, the executor, the access
// layer, the Adjudicator, the node, the server, a layer of Storage, or the
// harness that runs the server is a finding, in a test file too.
func TestCheckKeepsTheHarnessHistoryAndModelIndependent(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/history",
			Imports: []string{
				prefix + "format/logentry", prefix + "format/keyspace/bitmap", prefix + "gen/defs/keys",
				prefix + "gen/osmia/v1",
				prefix + "storage/statemachine",
				prefix + "queryprocessor/types",
			},
			XTestImports: []string{
				prefix + "testkit/leakcheck",
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
			},
		},
		{
			ImportPath: module + "/test/harness/sqlmodel",
			Imports: []string{
				prefix + "queryprocessor/sql/syntax", prefix + "queryprocessor/catalog", prefix + "queryprocessor/types/timeval",
				prefix + "format/keyspace", prefix + "gen/defs/reasons", module + "/test/harness/history", prefix + "gen/osmia/v1",
				prefix + "queryprocessor/sql/bind",
				prefix + "queryprocessor/sql/plan",
				prefix + "queryprocessor/sql/exec",
				prefix + "queryprocessor/access",
				prefix + "queryprocessor/catalog/catalogtest",
				prefix + "adjudicator",
				module + "/test/harness",
			},
			TestImports: []string{prefix + "node", prefix + "testkit/leakcheck"},
			XTestImports: []string{
				prefix + "server",
				module + "/test/harness/sqlmodel",
			},
		},
		{
			ImportPath: module + "/test/harness/sqlmodel/deeper",
			Imports:    []string{prefix + "queryprocessor"},
		},
	}
	want := []string{
		"test/harness/history imports internal/storage/statemachine; " + historyPolicy,
		"test/harness/history imports internal/queryprocessor/types; " + historyPolicy,
		"test/harness/history imports test/harness/sqlmodel; " + historyModulePolicy,
		"test/harness/sqlmodel imports internal/queryprocessor/sql/bind; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/queryprocessor/sql/plan; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/queryprocessor/sql/exec; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/queryprocessor/access; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/queryprocessor/catalog/catalogtest; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/adjudicator; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/node; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports internal/server; " + sqlmodelPolicy,
		"test/harness/sqlmodel imports test/harness; " + sqlmodelModulePolicy,
		"test/harness/sqlmodel/deeper imports internal/queryprocessor; " + sqlmodelPolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestLiveRepositoryMatchesEveryRuleWithoutStaleEntries(t *testing.T) {
	matchedFoundation := map[string]bool{}
	matchedComponents := map[string]bool{}
	matchedTestUse := map[[2]string]bool{}

	for _, tag := range tags {
		pkgs, err := list("../..", tag)
		if err != nil {
			t.Fatalf("list(%q): %v", tag, err)
		}
		if findings := check(defaultRules, pkgs); len(findings) > 0 {
			t.Errorf("tag %q findings:\n%s", tag, strings.Join(findings, "\n"))
		}
		for _, p := range pkgs {
			rel, ok := strings.CutPrefix(p.ImportPath, prefix)
			if !ok || isTestOnly(rel) || isGen(rel) {
				continue
			}
			for _, f := range defaultRules.Foundation {
				if rel == f || strings.HasPrefix(rel, f+"/") {
					matchedFoundation[f] = true
				}
			}
			compKey, ok := owner(defaultRules, rel)
			if !ok {
				continue
			}
			matchedComponents[compKey] = true
			for _, imp := range slices.Concat(p.TestImports, p.XTestImports) {
				to, ok := strings.CutPrefix(imp, prefix)
				// A test-only helper, such as storage/kv/kvtest, needs no
				// MayTestUse entry, so it does not keep one of its owner.
				if !ok || isTestOnly(to) || isGen(to) || under(to, defaultRules.Foundation) {
					continue
				}
				if toKey, ok := owner(defaultRules, to); ok {
					matchedTestUse[[2]string{compKey, toKey}] = true
				}
			}
		}
	}

	for _, f := range defaultRules.Foundation {
		if !matchedFoundation[f] {
			t.Errorf("foundation entry %q matches no package in the repository", f)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(defaultRules.Components)) {
		for _, target := range defaultRules.Components[k].MayTestUse {
			if !matchedTestUse[[2]string{k, target}] {
				t.Errorf("component %q lists %q in MayTestUse, and no test file of the component imports it", k, target)
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(defaultRules.Components)) {
		if !matchedComponents[k] {
			t.Errorf("component %q owns no package in the repository", k)
		}
	}
}

// The checks of the harness run no live server: an import of the Query
// Processor, the binder, the planner, the executor, the Adjudicator, the
// node, the server, or the harness that runs a server is a finding, in a
// test file too. So is an import of a package that the list of the checks
// does not hold. The packages of the list, which decode what a run kept,
// are allowed.
func TestCheckKeepsTheHarnessChecksAwayFromTheLiveServer(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/check",
			Imports: []string{
				prefix + "format/logentry", prefix + "queryprocessor/access", prefix + "queryprocessor/catalog", prefix + "storage/statemachine",
				prefix + "journal/commitlog", module + "/test/harness/history", module + "/test/harness/sqlmodel", prefix + "gen/osmia/v1",
				prefix + "testkit/testport", prefix + "dberr", prefix + "queryprocessor/types/tenant",
				prefix + "node",
				prefix + "server",
				prefix + "adjudicator",
				prefix + "queryprocessor/sql/exec",
				prefix + "queryprocessor",
				prefix + "queryprocessor/txn",
				module + "/test/harness",
			},
			TestImports: []string{prefix + "testkit/leakcheck", prefix + "testkit/backgroundtest", prefix + "server/api", prefix + "queryprocessor/sql/bind", prefix + "testkit/testworkers"},
			XTestImports: []string{
				prefix + "adjudicator/leader",
				prefix + "queryprocessor/sql/plan",
				module + "/test/harness/check",
				module + "/test/harness/check/other",
			},
		},
	}
	want := []string{
		"test/harness/check imports internal/node; " + checkPolicy,
		"test/harness/check imports internal/server; " + checkPolicy,
		"test/harness/check imports internal/adjudicator; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/sql/exec; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/txn; " + checkPolicy,
		"test/harness/check imports internal/server/api; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/sql/bind; " + checkPolicy,
		"test/harness/check imports internal/testkit/testworkers; " + checkPolicy,
		"test/harness/check imports internal/adjudicator/leader; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/sql/plan; " + checkPolicy,
		"test/harness/check imports test/harness; " + checkModulePolicy,
		"test/harness/check imports test/harness/check/other; " + checkModulePolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// liveCheckImports returns the packages of internal/ that the packages of
// test/harness/check and their test files import in either build, sorted.
func liveCheckImports(t *testing.T) []string {
	t.Helper()
	var live []string
	for _, tag := range tags {
		pkgs, err := listPackages("../..", tag, "./test/harness/check/...")
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pkgs {
			for _, imp := range slices.Concat(p.Imports, p.TestImports, p.XTestImports) {
				if to, ok := strings.CutPrefix(imp, prefix); ok && !slices.Contains(live, to) {
					live = append(live, to)
				}
			}
		}
	}
	slices.Sort(live)
	return live
}

// drift returns the entries of live that list does not have, and the
// entries of list that live does not have.
func drift(live, list []string) (missing, stale []string) {
	for _, l := range live {
		if !slices.Contains(list, l) {
			missing = append(missing, l)
		}
	}
	for _, l := range list {
		if !slices.Contains(live, l) {
			stale = append(stale, l)
		}
	}
	return missing, stale
}

// The list of the packages of internal/ that the checks of the harness may
// import is the list of what they import: a new import is a decision, and an
// entry that no check uses any more goes.
func TestTheChecksOfTheHarnessListTheirLiveImports(t *testing.T) {
	missing, stale := drift(liveCheckImports(t), checkInternal)
	for _, m := range missing {
		t.Errorf("test/harness/check imports internal/%s, which checkInternal does not list", m)
	}
	for _, s := range stale {
		t.Errorf("checkInternal lists internal/%s, which test/harness/check does not import", s)
	}
}

func TestDriftFindsMissingAndStaleEntries(t *testing.T) {
	missing, stale := drift([]string{"dberr", "format/keyspace", "storage/kv"}, []string{"dberr", "storage/kv", "storage/stream"})
	if !slices.Equal(missing, []string{"format/keyspace"}) || !slices.Equal(stale, []string{"storage/stream"}) {
		t.Errorf("drift = %q, %q; want [format/keyspace], [storage/stream]", missing, stale)
	}
}

// Under a leaf tree, each package is a component of its own: it imports only
// the packages of its MayUse, the packages outside see each of them by its
// path, and a new package has no rule until it gets one.
func TestCheckEnforcesTheLeafRules(t *testing.T) {
	pkgs := []Package{
		{ImportPath: prefix + "format/keyspace/bitmap", Imports: []string{prefix + "format/keyspace"}},
		{ImportPath: prefix + "format/colpart", Imports: []string{prefix + "format/logentry"}},
		{ImportPath: prefix + "format/shardmap", Imports: []string{prefix + "format/keyspace", prefix + "format/keyspace/internal/keyenc"}},
		{ImportPath: prefix + "queryprocessor/types/decimal", Imports: []string{prefix + "queryprocessor/types"}},
		{ImportPath: prefix + "storage/kv/internal/base", Imports: []string{prefix + "storage/kv/internal/disk"}},
		{ImportPath: prefix + "storage/kv/internal/engine", Imports: []string{prefix + "storage/kv"}},
		{ImportPath: prefix + "format/newformat", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "queryprocessor/types/newtype", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "storage/kv/internal/newlayer", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "server", Imports: []string{
			prefix + "queryprocessor/types/tenant",
			prefix + "format/colpart",
			prefix + "queryprocessor/sql/plan",
		}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "storage/kv", prefix + "storage/kv/internal/base"}},
	}
	want := []string{
		"internal/format/keyspace/bitmap (component format/keyspace/bitmap) imports internal/format/keyspace (component format/keyspace), which is not in its allowed dependencies",
		"internal/format/colpart (component format/colpart) imports internal/format/logentry (component format/logentry), which is not in its allowed dependencies",
		"internal/format/shardmap (component format/shardmap) imports internal/format/keyspace/internal/keyenc (component format/keyspace/internal/keyenc), which is not in its allowed dependencies",
		"internal/queryprocessor/types/decimal (component queryprocessor/types/decimal) imports internal/queryprocessor/types (component queryprocessor/types), which is not in its allowed dependencies",
		"internal/storage/kv/internal/base (component storage/kv/internal/base) imports internal/storage/kv/internal/disk (component storage/kv/internal/disk), which is not in its allowed dependencies",
		"internal/storage/kv/internal/engine (component storage/kv/internal/engine) imports internal/storage/kv (component storage/kv), which is not in its allowed dependencies",
		"internal/format/newformat has no architecture rule: classify it in tools/archcheck",
		"internal/queryprocessor/types/newtype has no architecture rule: classify it in tools/archcheck",
		"internal/storage/kv/internal/newlayer has no architecture rule: classify it in tools/archcheck",
		"internal/server (component server) imports internal/format/colpart (component format/colpart), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/queryprocessor/sql/plan (component queryprocessor/sql/plan), which is not in its allowed dependencies",
		"internal/node (component node) imports internal/storage/kv/internal/base (component storage/kv/internal/base), which is not in its allowed dependencies",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The test files of a package import what the package may import, the
// test-only helpers, and the components of MayTestUse. The tests of a lower
// layer import neither the server nor the command line, and the tests of
// generated and foundation packages import no component.
func TestCheckEnforcesTheTestImports(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath:  prefix + "storage/kv",
			Imports:     []string{prefix + "storage/kv/internal/base"},
			TestImports: []string{prefix + "storage/kv/internal/base", prefix + "storage/kv/kvtest", prefix + "format/keyspace", prefix + "storage/statemachine"},
		},
		{
			ImportPath:   prefix + "queryprocessor",
			TestImports:  []string{prefix + "storage/kv", prefix + "journal/mem", prefix + "testkit/backgroundtest", prefix + "gen/defs/reasons", prefix + "dberr"},
			XTestImports: []string{prefix + "queryprocessor", prefix + "node", prefix + "server"},
		},
		{
			ImportPath:   prefix + "queryprocessor/types/timeval",
			XTestImports: []string{prefix + "queryprocessor/types/timeval", prefix + "cli"},
		},
		{
			ImportPath:   prefix + "dberr",
			XTestImports: []string{prefix + "dberr", prefix + "dberr/dberrtest", prefix + "node"},
		},
		{
			ImportPath:  prefix + "server",
			TestImports: []string{prefix + "server", prefix + "node", prefix + "queryprocessor/sql/plan"},
		},
	}
	want := []string{
		"test files of internal/storage/kv (component storage/kv) import internal/storage/statemachine (component storage/statemachine), which is in neither its MayUse nor its MayTestUse",
		"test files of internal/queryprocessor (component queryprocessor) import internal/node (component node), which is in neither its MayUse nor its MayTestUse",
		"test files of internal/queryprocessor (component queryprocessor) import internal/server (component server); the tests of a lower layer do not import the server or the command line",
		"test files of internal/queryprocessor/types/timeval (component queryprocessor/types/timeval) import internal/cli (component cli); the tests of a lower layer do not import the server or the command line",
		"test files of internal/dberr import internal/node; the tests of generated and foundation packages use only generated, foundation, and test-only packages",
		"test files of internal/server (component server) import internal/queryprocessor/sql/plan (component queryprocessor/sql/plan), which is in neither its MayUse nor its MayTestUse",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The command imports only the server, the command line, and the packages
// that start the process, in its test files too.
func TestCheckKeepsTheCommandAboveTheServer(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/cmd/osmia",
			Imports: []string{
				prefix + "cli", prefix + "server", prefix + "process/config", prefix + "process/halt", prefix + "process/memlimit",
				prefix + "logging", prefix + "environment/clock", prefix + "testkit/testport", prefix + "gen/defs/events",
				prefix + "queryprocessor",
				prefix + "node",
				prefix + "dberr",
			},
			TestImports:  []string{prefix + "testkit/leakcheck", prefix + "server"},
			XTestImports: []string{prefix + "storage/kv"},
		},
	}
	want := []string{
		"cmd/osmia imports internal/queryprocessor; " + osmiaPolicy,
		"cmd/osmia imports internal/node; " + osmiaPolicy,
		"cmd/osmia imports internal/dberr; " + osmiaPolicy,
		"cmd/osmia imports internal/storage/kv; " + osmiaPolicy + ", and the test-only helpers in its tests",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}
