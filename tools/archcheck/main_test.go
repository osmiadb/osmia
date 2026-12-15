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

	// Persistent byte formats depend on no responsibility and no commitrequest.
	if got := defaultRules.Components["format"]; got.Responsibility != None || len(got.MayUse) != 0 {
		t.Errorf("format component = %+v, want Responsibility None and empty MayUse", got)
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
	if reaches(defaultRules.Components, "storage/kv", "format") {
		t.Error("storage/kv reaches format; the KV Store must treat keys and values as opaque bytes")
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
		"gen/defs/testports",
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
		"internal/storage/kv (component storage/kv) imports internal/format/keyspace (component format), which is not in its allowed dependencies",
		"internal/server (component server) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/adjudicator/internal/ring (component adjudicator/internal/ring) imports internal/adjudicator (component adjudicator), which is not in its allowed dependencies",
		"internal/adjudicator/internal/ring (component adjudicator/internal/ring) imports internal/format/keyspace (component format), which is not in its allowed dependencies",
		"internal/adjudicator/internal/kvcache (component adjudicator/internal/kvcache) imports internal/adjudicator/internal/ring (component adjudicator/internal/ring), which is not in its allowed dependencies",
		"internal/queryprocessor/sql/syntax (component queryprocessor/sql/syntax) imports internal/queryprocessor/types (component queryprocessor/types), which is not in its allowed dependencies",
		"internal/queryprocessor/types (component queryprocessor/types) imports internal/format/keyspace (component format), which is not in its allowed dependencies",
		"internal/queryprocessor/catalog (component queryprocessor/catalog) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/format/logentry (component format) imports internal/commitrequest (component commitrequest), which is not in its allowed dependencies",
		"internal/format/logentry (component format) imports internal/storage/kv (component storage/kv), which is not in its allowed dependencies",
		"internal/queryprocessor/sql/plan (component queryprocessor/sql/plan) imports internal/format/colpart (component format), which is not in its allowed dependencies",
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
	pkgs = append(pkgs, Package{ImportPath: prefix + "queryprocessor/types/tenant", Imports: []string{prefix + "queryprocessor/catalog"}})
	want = append(want, "internal/queryprocessor/types/tenant (component queryprocessor/types) imports internal/queryprocessor/catalog (component queryprocessor/catalog), which is not in its allowed dependencies")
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
				prefix + "gen/defs/reasons",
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
		"test/conformance imports internal/queryprocessor/catalog; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/storage/statemachine; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/node; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/queryprocessor/access; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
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
				module + "/api/go/osmia/v1",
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
				prefix + "format/keyspace", prefix + "gen/defs/reasons", module + "/test/harness/history", module + "/api/go/osmia/v1",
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
			if compKey, ok := owner(defaultRules.Components, rel); ok {
				matchedComponents[compKey] = true
			}
		}
	}

	for _, f := range defaultRules.Foundation {
		if !matchedFoundation[f] {
			t.Errorf("foundation entry %q matches no package in the repository", f)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(defaultRules.Components)) {
		if !matchedComponents[k] {
			t.Errorf("component %q owns no package in the repository", k)
		}
	}
}

// The checks of the harness run no live server: an import of the binder,
// the planner, the executor, the Adjudicator, the node, the server, or the
// harness that runs a server is a finding, in a test file too. The other
// packages of internal/ that decode what a run kept are allowed.
func TestCheckKeepsTheHarnessChecksAwayFromTheLiveServer(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/check",
			Imports: []string{
				prefix + "format/logentry", prefix + "queryprocessor/access", prefix + "queryprocessor/catalog", prefix + "storage/statemachine",
				prefix + "journal/commitlog", module + "/test/harness/history", module + "/test/harness/sqlmodel", module + "/api/go/osmia/v1",
				prefix + "node",
				prefix + "server",
				prefix + "adjudicator",
				prefix + "queryprocessor/sql/exec",
				module + "/test/harness",
			},
			TestImports: []string{prefix + "testkit/leakcheck", prefix + "server/api", prefix + "queryprocessor/sql/bind"},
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
		"test/harness/check imports internal/server/api; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/sql/bind; " + checkPolicy,
		"test/harness/check imports internal/adjudicator/leader; " + checkPolicy,
		"test/harness/check imports internal/queryprocessor/sql/plan; " + checkPolicy,
		"test/harness/check imports test/harness; " + checkModulePolicy,
		"test/harness/check imports test/harness/check/other; " + checkModulePolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}
