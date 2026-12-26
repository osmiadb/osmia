package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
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
	if _, dups := mergeComponentSets(defaultComponentSets); len(dups) > 0 {
		t.Fatalf("duplicate component rules: %v", dups)
	}

	// Only Query Processor, Adjudicator, node, delivery, outbox, commithistory, and keyrange may depend on commitrequest.
	for name, comp := range defaultRules.Components {
		if !slices.Contains(comp.MayUse, "commitrequest") {
			continue
		}
		if root(name) != "node" && name != "delivery" && name != "outbox" && name != "commithistory" && name != "keyrange" && root(name) != "queryprocessor" && root(name) != "adjudicator" {
			t.Errorf("component %q may use commitrequest; only node, delivery, outbox, commithistory, keyrange, Query Processor, and Adjudicator may use it", name)
		}
	}

	// Concrete Journal implementations (including their private internal
	// subpackages) stay mutually isolated.
	for _, impl := range []string{"journal/commitlog", "journal/mem"} {
		for name, comp := range defaultRules.Components {
			if name != impl && !strings.HasPrefix(name, impl+"/internal/") {
				continue
			}
			for _, target := range comp.MayUse {
				if target != "journal" && target != "journal/gate" && strings.HasPrefix(target, "journal/") && !strings.HasPrefix(target, impl+"/internal/") {
					t.Errorf("%s MayUse includes sibling implementation %s", name, target)
				}
			}
		}
	}

	for _, f := range checkRuleInvariants(defaultRules) {
		t.Error(f)
	}
}

// withEdge returns a copy of defaultRules with the components of add and
// with the entry to in the MayUse, or in the MayTestUse when test is true, of
// the component from.
func withEdge(from, to string, test bool, add ...string) Rules {
	r := defaultRules
	r.Components = maps.Clone(r.Components)
	for _, a := range add {
		r.Components[a] = Component{}
	}
	c := r.Components[from]
	if test {
		c.MayTestUse = append(slices.Clone(c.MayTestUse), to)
	} else {
		c.MayUse = append(slices.Clone(c.MayUse), to)
	}
	r.Components[from] = c
	return r
}

func TestValidateRulesRejectsBrokenDefinitions(t *testing.T) {
	roots := defaultRules.Roots
	cases := map[string]struct {
		rules Rules
		want  string
	}{
		"duplicate foundation": {
			Rules{Leaf: []string{"dberr"}, Platform: []string{"dberr"}}, `the rules hold "dberr" twice`,
		},
		"test-only in foundation": {
			Rules{Platform: []string{"testkit/leakcheck"}}, "overlaps gen or test-only",
		},
		"gen in components": {
			Rules{Roots: roots, Components: map[string]Component{"gen/defs": {}}}, "overlaps gen or test-only",
		},
		"test-only in components": {
			Rules{Roots: roots, Components: map[string]Component{"journal/journaltest": {}}}, "overlaps gen or test-only",
		},
		"foundation package as a component": {
			Rules{Roots: roots, Platform: []string{"process/memlimit"}, Components: map[string]Component{"process/memlimit": {}}}, "twice",
		},
		"invalid root": {
			Rules{Roots: map[string]Kind{"a/b": Engine}}, "invalid root",
		},
		"unclassified root": {
			withEdge("node", "exec", false, "exec"), `unclassified root "exec"`,
		},
		"self edge": {
			withEdge("node", "node", false), "itself in MayUse",
		},
		"duplicate MayUse": {
			withEdge("node", "format/keyspace", false), "twice in MayUse",
		},
		"unknown MayUse target": {
			withEdge("node", "missing", false), "unknown component",
		},
		"MayTestUse of itself": {
			withEdge("node", "node", true), "itself in MayTestUse",
		},
		"duplicate MayTestUse": {
			withEdge("node", "queryprocessor/sql/bind", true), "twice in MayTestUse",
		},
		"MayTestUse repeats MayUse": {
			withEdge("node", "format/keyspace", true), "both MayUse and MayTestUse",
		},
		"unknown MayTestUse target": {
			withEdge("node", "missing", true), "unknown component",
		},
		"executor uses the command line": {
			withEdge("queryprocessor/sql/exec", "cli", false), "of a higher kind",
		},
		"KV Store uses the configuration": {
			withEdge("storage/kv", "process/config", false), "of a higher kind",
		},
		"commit log uses the halt": {
			withEdge("journal/commitlog", "process/halt", false), "of a higher kind",
		},
		"format uses the commit request": {
			withEdge("format/logentry", "commitrequest", false), "of a higher kind",
		},
		"test of the node uses the server": {
			withEdge("node", "server/boot", true, "server/boot"), "of a higher kind",
		},
		"test of the executor uses the command line": {
			withEdge("queryprocessor/sql/exec", "cli", true), "of a higher kind",
		},
		"engine uses another engine": {
			withEdge("journal", "storage/kv", false), "engines do not use each other",
		},
		"private package uses its parent": {
			withEdge("storage/kv/internal/memtable", "storage/kv", false), "which holds it",
		},
		"private package named internal uses its parent": {
			withEdge("storage/kv/internal", "storage/kv", false, "storage/kv/internal"), "which holds it",
		},
		"private package of another parent": {
			withEdge("storage/stream", "storage/kv/internal/base", false), "private to internal/storage/kv",
		},
		"private package named internal": {
			withEdge("storage/stream", "storage/kv/internal", false, "storage/kv/internal"), "private to internal/storage/kv",
		},
		"private package of no component": {
			Rules{Roots: roots, Components: map[string]Component{"queryprocessor/x/internal/y": {}}}, "which is no component",
		},
		"cycle across components": {
			Rules{Roots: map[string]Kind{"a": Engine}, Components: map[string]Component{
				"a/a": {MayUse: []string{"a/b"}},
				"a/b": {MayUse: []string{"a/c"}},
				"a/c": {MayUse: []string{"a/a"}},
			}}, "cycle",
		},
	}
	for name, c := range cases {
		if err := validateRules(c.rules); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: validateRules = %v, want an error with %q", name, err, c.want)
		}
	}
}

func TestIsTestOnlyMatchesStructuralConvention(t *testing.T) {
	wantTest := []string{
		"testkit/leakcheck",
		"testkit/testworkers",
		"testkit/procrunner",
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
		// Forbidden imports across engines in both directions.
		{ImportPath: prefix + "journal", Imports: []string{prefix + "storage/statemachine", prefix + "format/logentry"}},
		{ImportPath: prefix + "journal/commitlog", Imports: []string{prefix + "storage/kv", prefix + "journal/mem"}},
		{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "journal/commitlog", prefix + "format/keyspace"}},
		// Allowed and forbidden commitrequest imports.
		{ImportPath: prefix + "queryprocessor/txn", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "server", Imports: []string{prefix + "commitrequest"}},
		// The server reaches the SQL layers and the log format only through
		// the Query Processor and the node.
		{ImportPath: prefix + "server", Imports: []string{prefix + "queryprocessor/sql/exec", prefix + "format/logentry"}},
		// The Adjudicator uses its private packages, and they use neither the
		// Adjudicator nor each other (except kvstage and outboxstage, which are
		// layered over kvcache).
		{ImportPath: prefix + "adjudicator", Imports: []string{prefix + "adjudicator/internal/dropfence", prefix + "adjudicator/internal/ring", prefix + "adjudicator/internal/kvcache", prefix + "adjudicator/internal/kvstage", prefix + "adjudicator/internal/outboxstage"}},
		{ImportPath: prefix + "adjudicator", Imports: []string{prefix + "format/keyspace/outboxkey"}},
		{ImportPath: prefix + "adjudicator/internal/dropfence", Imports: []string{prefix + "adjudicator"}},
		{ImportPath: prefix + "adjudicator/internal/ring", Imports: []string{prefix + "adjudicator"}},
		{ImportPath: prefix + "adjudicator/internal/kvcache", Imports: []string{prefix + "adjudicator/internal/ring"}},
		{ImportPath: prefix + "adjudicator/internal/kvstage", Imports: []string{prefix + "format/keyspace/outboxkey"}},
		{ImportPath: prefix + "adjudicator/internal/outboxstage", Imports: []string{prefix + "format/keyspace/streamkey"}},
		// The byte formats sit below everything.
		{ImportPath: prefix + "format/logentry", Imports: []string{prefix + "commitrequest", prefix + "dberr"}},
		{ImportPath: prefix + "queryprocessor/access", Imports: []string{prefix + "storage/columnar"}},
		// Foundation, gen, grouping dirs, unclassified packages, and test-only helpers.
		{ImportPath: prefix + "gen/defs/keys", Imports: []string{prefix + "dberr", prefix + "gen/defs/reasons"}},
		// The log events import internal/dberr and no other internal package.
		{ImportPath: prefix + "gen/defs/events", Imports: []string{prefix + "dberr", prefix + "logging"}},
		{ImportPath: prefix + "logging", Imports: []string{prefix + "node", prefix + "metrics", prefix + "dberr"}},
		{ImportPath: prefix + "storage/stream", Imports: []string{prefix + "storage/kv/kvtest", prefix + "testkit/testworkers"}},
		{ImportPath: prefix + "environment", Imports: []string{prefix + "environment/vfs"}},
		{ImportPath: prefix + "unknown/sub", Imports: []string{prefix + "dberr"}},
	}
	want := []string{
		"internal/journal (component journal) imports internal/storage/statemachine; journal may not use storage/statemachine; engines do not use each other",
		"internal/journal/commitlog (component journal/commitlog) imports internal/storage/kv; journal/commitlog may not use storage/kv; engines do not use each other",
		"internal/journal/commitlog (component journal/commitlog) imports internal/journal/mem; component journal/commitlog does not list journal/mem in MayUse",
		"internal/storage/kv (component storage/kv) imports internal/journal/commitlog; storage/kv may not use journal/commitlog; engines do not use each other",
		"internal/storage/kv (component storage/kv) imports internal/format/keyspace; component storage/kv does not list format/keyspace in MayUse",
		"internal/server (component server) imports internal/commitrequest; component server does not list commitrequest in MayUse",
		"internal/server (component server) imports internal/queryprocessor/sql/exec; component server does not list queryprocessor/sql/exec in MayUse",
		"internal/server (component server) imports internal/format/logentry; component server does not list format/logentry in MayUse",
		"internal/adjudicator (component adjudicator) imports internal/format/keyspace/outboxkey; component adjudicator does not list format/keyspace/outboxkey in MayUse",
		"internal/adjudicator/internal/dropfence (component adjudicator/internal/dropfence) imports internal/adjudicator; adjudicator/internal/dropfence may not use adjudicator, which holds it",
		"internal/adjudicator/internal/ring (component adjudicator/internal/ring) imports internal/adjudicator; adjudicator/internal/ring may not use adjudicator, which holds it",
		"internal/adjudicator/internal/kvcache (component adjudicator/internal/kvcache) imports internal/adjudicator/internal/ring; component adjudicator/internal/kvcache does not list adjudicator/internal/ring in MayUse",
		"internal/adjudicator/internal/kvstage (component adjudicator/internal/kvstage) imports internal/format/keyspace/outboxkey; component adjudicator/internal/kvstage does not list format/keyspace/outboxkey in MayUse",
		"internal/adjudicator/internal/outboxstage (component adjudicator/internal/outboxstage) imports internal/format/keyspace/streamkey; component adjudicator/internal/outboxstage does not list format/keyspace/streamkey in MayUse",
		"internal/format/logentry (component format/logentry) imports internal/commitrequest; format/logentry (format) may not use commitrequest (boundary) of a higher kind",
		"internal/queryprocessor/access (component queryprocessor/access) imports internal/storage/columnar; queryprocessor/access may not use storage/columnar; engines do not use each other",
		"internal/gen/defs/keys (generated package) imports internal/dberr; generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them",
		"internal/gen/defs/events (generated package) imports internal/logging; generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them",
		"internal/logging (platform foundation package) imports internal/node; platform foundation packages use only foundation packages and internal/gen",
		"internal/storage/stream (component storage/stream) imports internal/storage/kv/kvtest; only test files use it",
		"internal/storage/stream (component storage/stream) imports internal/testkit/testworkers; only test files use it",
		"internal/environment has no architecture rule: classify it in tools/archcheck",
		"internal/unknown/sub has no architecture rule: classify it in tools/archcheck",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// Each loophole of the rules is a finding: a foundation package that uses a
// higher tier, a format package that uses a platform package, a test-only
// helper that its owner may not use, a private package without a rule, and
// a suite that imports what it checks. A test-only helper outside
// internal/testkit/ is test code of the package of its parent directory, so
// an import of it is an import of that package.
func TestCheckClosesTheLoopholes(t *testing.T) {
	r := defaultRules
	r.Leaf = append(slices.Clone(r.Leaf), "dberr/internal/x")
	pkgs := []Package{
		{ImportPath: prefix + "format/keyspace", Imports: []string{prefix + "environment/clock", prefix + "logging", prefix + "environment/vfs", prefix + "dberr"}},
		{ImportPath: prefix + "format/keyspace/bitmap", TestImports: []string{prefix + "metrics", prefix + "testkit/leakcheck"}},
		{ImportPath: prefix + "dberr", Imports: []string{prefix + "logging", prefix + "environment/vfs", prefix + "version"}},
		{ImportPath: prefix + "dberr/internal/x", Imports: []string{prefix + "logging"}},
		{ImportPath: prefix + "node/nodetest", Imports: []string{prefix + "node", prefix + "server", prefix + "queryprocessor/sql/plan"}},
		{ImportPath: prefix + "testkit/sim", XTestImports: []string{prefix + "node", prefix + "environment/clock"}},
		{ImportPath: prefix + "unknown/unknowntest", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "node/internal/foo"},
		{ImportPath: prefix + "adjudicator/internal/foo"},
		{ImportPath: prefix + "queryprocessor/sql/bind/inner", Imports: []string{prefix + "queryprocessor/access"}},
		{ImportPath: module + "/test/conformance", TestImports: []string{module + "/test/harness", module + "/test/querygen", module + "/test/rangegen"}},
		{ImportPath: module + "/test/rangegen", Imports: []string{prefix + "testkit/choice", prefix + "format/keyspace", prefix + "queryprocessor/sql/syntax", module + "/test/harness/sqlmodel"}, TestImports: []string{prefix + "node"}},
		{ImportPath: module + "/test/querygen", Imports: []string{prefix + "queryprocessor/sql/syntax", module + "/test/rangegen"}},
		{ImportPath: module + "/test/rangegen/deeper", Imports: []string{module + "/test/harness"}, TestImports: []string{module + "/test/harness"}},
		{ImportPath: prefix + "node", TestImports: []string{prefix + "server/servertest"}},
		{ImportPath: prefix + "dberr", TestImports: []string{prefix + "storage/kv/kvtest"}},
		{ImportPath: prefix + "testkit/sim", Imports: []string{prefix + "storage/kv/kvtest", prefix + "dberr/dberrtest", prefix + "testkit/leakcheck"}},
		{ImportPath: prefix + "format/keyspace/bitmap", XTestImports: []string{prefix + "logging/loggingtest"}},
		{ImportPath: prefix + "storage/kv/internal/memtable", TestImports: []string{prefix + "storage/kv/kvtest"}},
	}
	want := []string{
		"internal/format/keyspace (component format/keyspace) imports internal/environment/clock; format components use no platform foundation package",
		"internal/format/keyspace (component format/keyspace) imports internal/logging; format components use no platform foundation package",
		"internal/format/keyspace (component format/keyspace) imports internal/environment/vfs; format components use no platform foundation package",
		"test files of internal/format/keyspace/bitmap (component format/keyspace/bitmap) import internal/metrics; format components use no platform foundation package",
		"internal/dberr (leaf foundation package) imports internal/logging; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/dberr (leaf foundation package) imports internal/environment/vfs; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/dberr/internal/x (leaf foundation package) imports internal/logging; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/node/nodetest (test code of the component node) imports internal/server; node (wiring) may not use server (entry) of a higher kind",
		"internal/node/nodetest (test code of the component node) imports internal/queryprocessor/sql/plan; component node lists queryprocessor/sql/plan in neither MayUse nor MayTestUse",
		"internal/testkit/sim (test code of the platform foundation package) imports internal/node; platform foundation packages use only foundation packages and internal/gen",
		"internal/unknown/unknowntest is a test-only helper of internal/unknown, which has no architecture rule: classify it in tools/archcheck",
		"internal/node/internal/foo has no architecture rule: classify it in tools/archcheck",
		"internal/adjudicator/internal/foo has no architecture rule: classify it in tools/archcheck",
		"internal/queryprocessor/sql/bind/inner has no architecture rule: classify it in tools/archcheck",
		"test/conformance imports test/harness; " + conformanceModulePolicy,
		"test/conformance imports test/rangegen; " + conformanceModulePolicy,
		"test/rangegen imports internal/format/keyspace; " + rangegenPolicy,
		"test/querygen imports internal/queryprocessor/sql/syntax; " + generatorPolicy,
		"test/querygen imports test/rangegen; " + generatorModulePolicy,
		"test/rangegen/deeper imports test/harness; " + rangegenModulePolicy,
		"test files of internal/node (component node) import internal/server/servertest; node (wiring) may not use server (entry) of a higher kind",
		"test files of internal/dberr (leaf foundation package) import internal/storage/kv/kvtest; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/testkit/sim (test code of the platform foundation package) imports internal/storage/kv/kvtest; platform foundation packages use only foundation packages and internal/gen",
		"test files of internal/format/keyspace/bitmap (component format/keyspace/bitmap) import internal/logging/loggingtest; format components use no platform foundation package",
		"test files of internal/storage/kv/internal/memtable (component storage/kv/internal/memtable) import internal/storage/kv/kvtest; component storage/kv/internal/memtable lists storage/kv in neither MayUse nor MayTestUse",
	}
	if got := check(r, pkgs); !slices.Equal(got, want) {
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
		{"queryprocessor/access/drain", "queryprocessor/access"},
		{"queryprocessor/access/drain", "queryprocessor/sql/exec"},
		{"queryprocessor/txn", "queryprocessor/access"},
		{"queryprocessor/txn", "queryprocessor/access/drain"},
		{"queryprocessor/access", "format/keyspace/outboxkey"},
		{"queryprocessor/sql/exec", "format/keyspace/outboxkey"},
		{"queryprocessor/catalog", "queryprocessor/account"},
		{"queryprocessor/sql/exec", "queryprocessor"},
		{"queryprocessor/sql/syntax", "queryprocessor/types"},
		{"queryprocessor/types/decimal", "queryprocessor/types"},
		{"cli", "queryprocessor"},
	}
	var pkgs []Package
	var want []string
	for _, e := range edges {
		pkgs = append(pkgs, Package{ImportPath: prefix + e[0], Imports: []string{prefix + e[1]}})
		want = append(want, fmt.Sprintf("internal/%s (component %s) imports internal/%s; component %s does not list %s in MayUse", e[0], e[0], e[1], e[0], e[1]))
	}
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
			ImportPath:  module + "/cmd/osmia-sdk-testserver",
			Imports:     []string{prefix + "environment/clock", prefix + "opt", prefix + "gen/osmia/v1", prefix + "server", prefix + "cli", prefix + "dberr", prefix + "node"},
			TestImports: []string{prefix + "testkit/leakcheck", prefix + "server"},
		},
		{
			ImportPath:   module + "/cmd/other",
			Imports:      []string{prefix + "cli", prefix + "node"},
			XTestImports: []string{prefix + "testkit/leakcheck", prefix + "storage/kv"},
		},
		{
			ImportPath: module + "/test/conformance",
			Imports: []string{
				prefix + "testkit/leakcheck",
				prefix + "testkit/testworkers",
				prefix + "testkit/procrunner",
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
			ImportPath: module + "/test/sdkcontract",
			Imports: []string{
				prefix + "environment/clock",
				prefix + "opt",
				prefix + "testkit/leakcheck",
				prefix + "testkit/procrunner",
				prefix + "gen/osmia/sdkcontract/v1",
				prefix + "gen/osmia/v1",
				prefix + "server",
				prefix + "testkit/testworkers",
				module + "/test/conformance",
			},
			TestImports: []string{
				prefix + "node",
				module + "/test/querygen",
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
		"cmd/osmia imports internal/testkit/testworkers; " + cmdPolicy,
		"cmd/osmia imports internal/journal/journaltest; " + cmdPolicy,
		"cmd/osmia-sdk-testserver imports internal/server; " + testserverPolicy,
		"cmd/osmia-sdk-testserver imports internal/cli; " + testserverPolicy,
		"cmd/osmia-sdk-testserver imports internal/dberr; " + testserverPolicy,
		"cmd/osmia-sdk-testserver imports internal/node; " + testserverPolicy,
		"cmd/osmia-sdk-testserver imports internal/server; " + testserverTestPolicy,
		"cmd/other imports internal/node; " + cmdPolicy,
		"cmd/other imports internal/storage/kv; " + cmdTestPolicy,
		"test/conformance imports internal/gen/internalv1; " + conformancePolicy,
		"test/conformance imports internal/queryprocessor/catalog; " + conformancePolicy,
		"test/conformance imports internal/storage/statemachine; " + conformancePolicy,
		"test/conformance imports internal/node; " + conformancePolicy,
		"test/conformance imports internal/queryprocessor/access; " + conformancePolicy,
		"test/sdkcontract imports internal/server; " + sdkcontractPolicy,
		"test/sdkcontract imports internal/testkit/testworkers; " + sdkcontractPolicy,
		"test/sdkcontract imports internal/node; " + sdkcontractPolicy,
		"test/sdkcontract imports test/conformance; " + sdkcontractModulePolicy,
		"test/sdkcontract imports test/querygen; " + sdkcontractModulePolicy,
		"test/boundary imports internal/storage/statemachine; " + boundaryPolicy,
		"test/boundary imports internal/format/keyspace; " + boundaryPolicy,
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
				prefix + "gen/osmia/v1", prefix + "opt",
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
				prefix + "opt",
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
			ImportPath: module + "/test/harness/workload",
			Imports: []string{
				prefix + "opt",
				prefix + "fencetoken",
				prefix + "format/ids",
				prefix + "format/shardmap",
				prefix + "gen/defs/reasons",
				prefix + "queryprocessor/catalog",
				prefix + "queryprocessor/access",
				prefix + "queryprocessor/sql/syntax",
				prefix + "queryprocessor/types",
				prefix + "queryprocessor/types/decimal",
				prefix + "queryprocessor/types/timeval",
				prefix + "testkit/leakcheck",
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
				prefix + "server",
				prefix + "server/boot",
				prefix + "node",
				prefix + "delivery",
				prefix + "outbox",
				prefix + "adjudicator",
				prefix + "storage/kv",
				prefix + "storage/statemachine",
				prefix + "queryprocessor",
				prefix + "queryprocessor/sql/bind",
				prefix + "queryprocessor/sql/plan",
				prefix + "queryprocessor/sql/exec",
				prefix + "queryprocessor/sql/sysview",
				prefix + "queryprocessor/ddl",
				prefix + "testkit/backgroundtest",
				module + "/test/harness",
				module + "/test/harness/check",
				module + "/test/harness/check/sub",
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
		"test/harness/workload imports internal/fencetoken; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/access; " + workloadPolicy,
		"test/harness/workload imports internal/server; " + workloadPolicy,
		"test/harness/workload imports internal/server/boot; " + workloadPolicy,
		"test/harness/workload imports internal/node; " + workloadPolicy,
		"test/harness/workload imports internal/delivery; " + workloadPolicy,
		"test/harness/workload imports internal/outbox; " + workloadPolicy,
		"test/harness/workload imports internal/adjudicator; " + workloadPolicy,
		"test/harness/workload imports internal/storage/kv; " + workloadPolicy,
		"test/harness/workload imports internal/storage/statemachine; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/sql/bind; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/sql/plan; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/sql/exec; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/sql/sysview; " + workloadPolicy,
		"test/harness/workload imports internal/queryprocessor/ddl; " + workloadPolicy,
		"test/harness/workload imports internal/testkit/backgroundtest; " + workloadPolicy,
		"test/harness/workload imports test/harness; " + workloadModulePolicy,
		"test/harness/workload imports test/harness/check; " + workloadModulePolicy,
		"test/harness/workload imports test/harness/check/sub; " + workloadModulePolicy,
		"test/harness/sqlmodel/deeper imports internal/queryprocessor; " + sqlmodelPolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// stale returns a line for each rule that pkgs do not use: a root of no
// component, a foundation package or a component that is no package, an
// entry of MayUse that no import of the code of its component uses, and an
// entry of MayTestUse that no import of its test code uses. An import of a
// test-only helper uses the package that imported gives for it.
func stale(r Rules, pkgs []Package) []string {
	used := map[string]bool{}
	edges := map[[3]string]bool{}
	for _, p := range pkgs {
		rel, ok := strings.CutPrefix(p.ImportPath, prefix)
		if !ok {
			continue
		}
		o := ownerOf(r, rel)
		code, tests := p.Imports, slices.Concat(p.TestImports, p.XTestImports)
		if isTestOnly(rel) {
			o, code, tests = helperOwner(r, rel), nil, slices.Concat(code, tests)
		} else {
			used[rel] = true
		}
		for field, imports := range map[string][]string{"MayUse": code, "MayTestUse": tests} {
			for _, imp := range imports {
				if to, ok := strings.CutPrefix(imp, prefix); ok && o.tier == Comp {
					edges[[3]string{o.comp, field, imported(to)}] = true
				}
			}
		}
	}

	var lines []string
	for _, name := range slices.Sorted(maps.Keys(r.Roots)) {
		if !slices.ContainsFunc(slices.Collect(maps.Keys(r.Components)), func(c string) bool { return root(c) == name }) {
			lines = append(lines, fmt.Sprintf("root %q holds no component", name))
		}
	}
	for _, f := range slices.Concat(r.Leaf, r.Platform) {
		if !used[f] {
			lines = append(lines, fmt.Sprintf("foundation entry %q is no package", f))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.Components)) {
		if !used[name] {
			lines = append(lines, fmt.Sprintf("component %q is no package", name))
		}
		comp := r.Components[name]
		for field, list := range map[string][]string{"MayUse": comp.MayUse, "MayTestUse": comp.MayTestUse} {
			for _, target := range list {
				if !edges[[3]string{name, field, target}] {
					lines = append(lines, fmt.Sprintf("component %q lists %q in %s, and no import uses it", name, target, field))
				}
			}
		}
	}
	slices.Sort(lines)
	return lines
}

// A rule that no package uses is stale: an entry of MayUse that only test
// files use belongs in MayTestUse. An import of a test-only helper outside
// internal/testkit/ uses the package of its parent directory.
func TestStaleFindsRulesThatNoImportUses(t *testing.T) {
	r := Rules{
		Roots:    map[string]Kind{"node": Wiring, "journal": Engine, "format": Format, "server": Entry},
		Leaf:     []string{"dberr", "cron"},
		Platform: []string{"logging"},
		Components: map[string]Component{
			"node":              {MayUse: []string{"journal", "journal/mem", "format/keyspace"}, MayTestUse: []string{"journal/commitlog"}},
			"journal":           {MayTestUse: []string{"journal/mem", "journal/commitlog"}},
			"journal/mem":       {MayUse: []string{"journal"}},
			"journal/commitlog": {MayUse: []string{"journal"}},
			"format/keyspace":   {},
		},
	}
	pkgs := []Package{
		{ImportPath: prefix + "dberr"},
		{ImportPath: prefix + "logging", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "journal", prefix + "logging"}, TestImports: []string{prefix + "journal/mem"}},
		{ImportPath: prefix + "journal", TestImports: []string{prefix + "journal/commitlog/commitlogtest"}},
		{ImportPath: prefix + "journal/journaltest", XTestImports: []string{prefix + "journal/mem"}},
		{ImportPath: prefix + "journal/mem", Imports: []string{prefix + "journal"}},
		{ImportPath: prefix + "journal/commitlog"},
	}
	want := []string{
		`component "format/keyspace" is no package`,
		`component "journal/commitlog" lists "journal" in MayUse, and no import uses it`,
		`component "node" lists "format/keyspace" in MayUse, and no import uses it`,
		`component "node" lists "journal/commitlog" in MayTestUse, and no import uses it`,
		`component "node" lists "journal/mem" in MayUse, and no import uses it`,
		`foundation entry "cron" is no package`,
		`root "server" holds no component`,
	}
	if got := stale(r, pkgs); !slices.Equal(got, want) {
		t.Errorf("stale =\n%q\nwant\n%q", got, want)
	}
}

func TestLiveRepositoryMatchesEveryRuleWithoutStaleEntries(t *testing.T) {
	var all []Package
	for _, tag := range tags {
		pkgs, err := list("../..", tag)
		if err != nil {
			t.Fatalf("list(%q): %v", tag, err)
		}
		if findings := check(defaultRules, pkgs); len(findings) > 0 {
			t.Errorf("tag %q findings:\n%s", tag, strings.Join(findings, "\n"))
		}
		all = append(all, pkgs...)
	}
	for _, line := range stale(defaultRules, all) {
		t.Error(line)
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
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check/consumercheck",
				module + "/test/harness/check/ddlcheck",
				module + "/test/harness/check/diskfullcheck",
				module + "/test/harness/check/fencecheck",
				module + "/test/harness/check/idempotency",
				module + "/test/harness/check/outboxcheck",
				module + "/test/harness/check/probecheck",
				module + "/test/harness/check/schedulecheck",
				module + "/test/harness/check/sharedcheck",
				module + "/test/harness/check/streamcheck",
				module + "/test/harness/check/tablecheck",
				module + "/test/harness/check/txmodel",
				module + "/test/harness/check/other",
			},
		},
	}
	want := []string{
		"test/harness/check imports internal/queryprocessor/access; " + checkPolicy,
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

func TestCheckBlocksDiskfullcheckFromImportingQueryprocessor(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/check/diskfullcheck",
			Imports: []string{
				module + "/test/harness/check/checkcore",
				module + "/test/harness/history",
				prefix + "queryprocessor",
				prefix + "queryprocessor/internal/diskfull",
			},
		},
	}
	want := []string{
		"test/harness/check/diskfullcheck imports internal/queryprocessor; " + checkPolicy,
		"test/harness/check/diskfullcheck imports internal/queryprocessor/internal/diskfull; " + checkPolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckEnforcesTheHarnessCheckStarTopology(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/check",
			Imports: []string{
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
				module + "/test/harness/workload",
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check/consumercheck",
				module + "/test/harness/check/ddlcheck",
				module + "/test/harness/check/diskfullcheck",
				module + "/test/harness/check/fencecheck",
				module + "/test/harness/check/idempotency",
				module + "/test/harness/check/outboxcheck",
				module + "/test/harness/check/probecheck",
				module + "/test/harness/check/schedulecheck",
				module + "/test/harness/check/sharedcheck",
				module + "/test/harness/check/streamcheck",
				module + "/test/harness/check/tablecheck",
				module + "/test/harness/check/txmodel",
				module + "/test/harness/check/other",
			},
		},
		{
			ImportPath: module + "/test/harness/check/tablecheck",
			Imports: []string{
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
				module + "/test/harness/workload",
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check/idempotency",
				module + "/test/harness/check",
			},
		},
		{
			ImportPath: module + "/test/harness/check/consumercheck",
			Imports: []string{
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check/fencecheck",
			},
		},
		{
			ImportPath: module + "/test/harness/check/outboxcheck",
			Imports: []string{
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check/streamcheck",
			},
		},
		{
			ImportPath: module + "/test/harness/check/checkcore",
			Imports: []string{
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
				module + "/test/harness/workload",
				module + "/test/harness/check/tablecheck",
				module + "/test/harness/check",
			},
		},
		{
			ImportPath: module + "/test/harness/check/other",
			Imports: []string{
				module + "/test/harness/history",
				module + "/test/harness/sqlmodel",
				module + "/test/harness/workload",
				module + "/test/harness/check/checkcore",
				module + "/test/harness/check",
				module + "/test/harness",
			},
		},
	}
	want := []string{
		"test/harness/check imports test/harness/check/other; " + checkModulePolicy,
		"test/harness/check/tablecheck imports test/harness/check/idempotency; " + checkModulePolicy,
		"test/harness/check/tablecheck imports test/harness/check; " + checkModulePolicy,
		"test/harness/check/consumercheck imports test/harness/check/fencecheck; " + checkModulePolicy,
		"test/harness/check/outboxcheck imports test/harness/check/streamcheck; " + checkModulePolicy,
		"test/harness/check/checkcore imports test/harness/check/tablecheck; " + checkModulePolicy,
		"test/harness/check/checkcore imports test/harness/check; " + checkModulePolicy,
		"test/harness/check/other imports test/harness/check/checkcore; " + checkModulePolicy,
		"test/harness/check/other imports test/harness/check; " + checkModulePolicy,
		"test/harness/check/other imports test/harness; " + checkModulePolicy,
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

// TestSuiteAllowlistsAndDenyListsMatchLiveImports ensures every exact and
// subtree entry across cmd, suite allowlists, checkOracles, and genImports
// matches at least one live import across the default and osmiatest builds,
// and every forbiddenLiveServer entry names a registered live component.
func TestSuiteAllowlistsAndDenyListsMatchLiveImports(t *testing.T) {
	type suiteSpec struct {
		name     string
		matchPkg func(importPath string) bool
		prodOnly bool
		mapImp   func(rel string) string
		allow    internalAllowlist
	}
	suites := []suiteSpec{
		{
			name:     "cmd",
			matchPkg: func(ip string) bool { return isUnder(ip, "cmd") && !isUnder(ip, "cmd/osmia-sdk-testserver") },
			mapImp:   imported,
			allow:    cmdAllowlist,
		},
		{
			name:     "testserver",
			matchPkg: func(ip string) bool { return isUnder(ip, "cmd/osmia-sdk-testserver") },
			prodOnly: true,
			allow:    testserverAllowlist,
		},
		{
			name:     "sdkcontract",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/sdkcontract") },
			allow:    sdkcontractInternal,
		},
		{
			name:     "generator",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/querygen") },
			prodOnly: true,
			allow:    generatorAllowlist,
		},
		{
			name:     "rangegen",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/rangegen") },
			prodOnly: true,
			allow:    rangegenInternal,
		},
		{
			name:     "workload",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/harness/workload") },
			allow:    workloadInternal,
		},
		{
			name:     "history",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/harness/history") },
			allow:    historyInternal,
		},
		{
			name:     "sqlmodel",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/harness/sqlmodel") },
			allow:    sqlmodelInternal,
		},
		{
			name:     "conformance",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/conformance") },
			allow:    conformanceInternal,
		},
		{
			name:     "boundary",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/boundary") },
			allow:    boundaryInternal,
		},
	}

	liveSuite := make(map[string]map[string]bool, len(suites))
	for _, s := range suites {
		liveSuite[s.name] = map[string]bool{}
	}
	liveOracles := map[string]bool{}
	liveGenImports := map[string]map[string]bool{}
	liveInternalPkgs := map[string]bool{}

	for _, tag := range tags {
		pkgs, err := list("../..", tag)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pkgs {
			if rel, ok := strings.CutPrefix(p.ImportPath, prefix); ok {
				liveInternalPkgs[rel] = true
				if isGen(rel) {
					if liveGenImports[rel] == nil {
						liveGenImports[rel] = map[string]bool{}
					}
					for _, imp := range slices.Concat(p.Imports, p.TestImports, p.XTestImports) {
						if to, ok := strings.CutPrefix(imp, prefix); ok {
							liveGenImports[rel][imported(to)] = true
						}
					}
				}
			}
			if p.ImportPath == module+"/"+checkRootPkg {
				for _, imp := range slices.Concat(p.Imports, p.TestImports, p.XTestImports) {
					if to, ok := strings.CutPrefix(imp, module+"/"); ok && strings.HasPrefix(to, checkRootPkg+"/") && to != checkCorePkg {
						liveOracles[to] = true
					}
				}
			}
			for _, s := range suites {
				if !s.matchPkg(p.ImportPath) {
					continue
				}
				imps := p.Imports
				if !s.prodOnly {
					imps = slices.Concat(p.Imports, p.TestImports, p.XTestImports)
				}
				for _, imp := range imps {
					if to, ok := strings.CutPrefix(imp, prefix); ok {
						if s.mapImp != nil {
							to = s.mapImp(to)
						}
						liveSuite[s.name][to] = true
					}
				}
			}
		}
	}

	for _, s := range suites {
		t.Run(s.name, func(t *testing.T) {
			live := liveSuite[s.name]
			for _, entry := range s.allow.exact {
				if !live[entry] {
					t.Errorf("%s allowlist exact entry %q matches no live import", s.name, entry)
				}
			}
			for _, sub := range s.allow.subtrees {
				if !slices.ContainsFunc(slices.Collect(maps.Keys(live)), func(imp string) bool {
					return under(imp, []string{sub})
				}) {
					t.Errorf("%s allowlist subtree entry %q matches no live import", s.name, sub)
				}
			}
		})
	}
	t.Run("checkOracles", func(t *testing.T) {
		for _, entry := range checkOracles {
			if !liveOracles[entry] {
				t.Errorf("checkOracles contains unused entry %q", entry)
			}
		}
	})
	t.Run("genImports", func(t *testing.T) {
		for _, genPkg := range slices.Sorted(maps.Keys(genImports)) {
			live, ok := liveGenImports[genPkg]
			if !ok {
				t.Errorf("genImports references missing package %q", genPkg)
				continue
			}
			for _, target := range genImports[genPkg] {
				if !live[target] {
					t.Errorf("genImports[%q] contains unused entry %q", genPkg, target)
				}
			}
		}
	})
	t.Run("forbiddenLiveServer", func(t *testing.T) {
		for _, bad := range forbiddenLiveServer {
			if _, ok := defaultRules.Components[bad]; !ok {
				t.Errorf("forbiddenLiveServer entry %q is not a registered component", bad)
			}
			if !liveInternalPkgs[bad] {
				t.Errorf("forbiddenLiveServer entry %q has no live package in either build", bad)
			}
		}
	})
}

func TestDriftFindsMissingAndStaleEntries(t *testing.T) {
	missing, stale := drift([]string{"dberr", "format/keyspace", "storage/kv"}, []string{"dberr", "storage/kv", "storage/stream"})
	if !slices.Equal(missing, []string{"format/keyspace"}) || !slices.Equal(stale, []string{"storage/stream"}) {
		t.Errorf("drift = %q, %q; want [format/keyspace], [storage/stream]", missing, stale)
	}
}

// The test files of a package import what the package may import, the
// test-only helpers, and the components of MayTestUse. The tests of a
// component that is not an entry import neither the server nor the command
// line, and the tests of generated and foundation packages import no
// component.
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
		"test files of internal/storage/kv (component storage/kv) import internal/storage/statemachine; component storage/kv lists storage/statemachine in neither MayUse nor MayTestUse",
		"test files of internal/queryprocessor (component queryprocessor) import internal/node; queryprocessor (engine) may not use node (wiring) of a higher kind",
		"test files of internal/queryprocessor (component queryprocessor) import internal/server; queryprocessor (engine) may not use server (entry) of a higher kind",
		"test files of internal/queryprocessor/types/timeval (component queryprocessor/types/timeval) import internal/cli; queryprocessor/types/timeval (engine) may not use cli (entry) of a higher kind",
		"test files of internal/dberr (leaf foundation package) import internal/node; leaf foundation packages use only leaf foundation packages and internal/gen",
		"test files of internal/server (component server) import internal/node; component server lists node in neither MayUse nor MayTestUse",
		"test files of internal/server (component server) import internal/queryprocessor/sql/plan; component server lists queryprocessor/sql/plan in neither MayUse nor MayTestUse",
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The command imports only the server, the command line, and the packages
// that start the process, in its test files too, where a test-only helper
// counts as the package whose test code it is.
func TestCheckKeepsTheCommandAboveTheServer(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/cmd/osmia",
			Imports: []string{
				prefix + "cli", prefix + "server", prefix + "process/config", prefix + "process/halt", prefix + "process/memlimit",
				prefix + "logging", prefix + "environment/clock", prefix + "testkit/testport", prefix + "gen/defs/events", prefix + "dberr",
				prefix + "queryprocessor",
				prefix + "node",
				prefix + "environment/vfs",
			},
			TestImports:  []string{prefix + "testkit/leakcheck", prefix + "server"},
			XTestImports: []string{prefix + "storage/kv", prefix + "server/servertest", prefix + "storage/kv/kvtest"},
		},
	}
	want := []string{
		"cmd/osmia imports internal/queryprocessor; " + cmdPolicy,
		"cmd/osmia imports internal/node; " + cmdPolicy,
		"cmd/osmia imports internal/environment/vfs; " + cmdPolicy,
		"cmd/osmia imports internal/storage/kv; " + cmdTestPolicy,
		"cmd/osmia imports internal/storage/kv/kvtest; " + cmdTestPolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestReaches(t *testing.T) {
	r := Rules{
		Components: map[string]Component{
			"a": {MayUse: []string{"b"}, MayTestUse: []string{"t"}},
			"b": {MayUse: []string{"c"}},
			"c": {MayUse: []string{"a"}},
			"d": {},
			"t": {},
		},
	}
	cases := []struct {
		name         string
		from, target string
		want         bool
	}{
		{name: "direct equality", from: "d", target: "d", want: true},
		{name: "direct equality absent component", from: "missing", target: "missing", want: true},
		{name: "one hop", from: "a", target: "b", want: true},
		{name: "transitive multi-hop", from: "a", target: "c", want: true},
		{name: "cycle without target", from: "a", target: "d", want: false},
		{name: "MayTestUse not followed", from: "a", target: "t", want: false},
	}
	for _, tc := range cases {
		if got := reaches(r, tc.from, tc.target); got != tc.want {
			t.Errorf("%s: reaches(%q, %q) = %v, want %v", tc.name, tc.from, tc.target, got, tc.want)
		}
	}
}

func TestHarnessIsolationDetectsDirectAndTransitiveReaches(t *testing.T) {
	// Direct: an allowlist permits a forbidden live-server component itself.
	directRules := Rules{
		Components: map[string]Component{
			"node":                {},
			"queryprocessor/auth": {},
		},
	}
	directAllow := []harnessAllowlist{
		{name: "check", allowed: func(c string) bool { return c == "node" || c == "queryprocessor/auth" }},
	}
	wantDirect := []string{
		`check-allowed component "node" reaches forbidden component "node"`,
		`check-allowed component "queryprocessor/auth" reaches forbidden component "queryprocessor/auth"`,
	}
	directForbidden := []string{"node", "queryprocessor/auth"}
	if got := harnessIsolationViolations(directRules, directAllow, directForbidden); !slices.Equal(got, wantDirect) {
		t.Errorf("direct violations =\n%q\nwant\n%q", got, wantDirect)
	}

	// Transitive: an allowlist permits a component that reaches a forbidden
	// component through a chain of MayUse edges.
	transRules := Rules{
		Components: map[string]Component{
			"queryprocessor/helper": {MayUse: []string{"queryprocessor/mid"}},
			"queryprocessor/mid":    {MayUse: []string{"node"}},
			"node":                  {},
			"format/ids":            {},
		},
	}
	transAllow := []harnessAllowlist{
		{name: "sqlmodel", allowed: func(c string) bool { return c == "queryprocessor/helper" }},
		{name: "workload", allowed: func(c string) bool { return c == "format/ids" }},
	}
	wantTrans := []string{
		`sqlmodel-allowed component "queryprocessor/helper" reaches forbidden component "node"`,
	}
	if got := harnessIsolationViolations(transRules, transAllow, forbiddenLiveServer); !slices.Equal(got, wantTrans) {
		t.Errorf("transitive violations =\n%q\nwant\n%q", got, wantTrans)
	}

	// Sub-package: reaching a sub-package of a forbidden live-server entry
	// fails via prefix matching (while passive sub-packages under the root
	// "queryprocessor" remain allowed).
	subRules := Rules{
		Components: map[string]Component{
			"queryprocessor/helper":            {MayUse: []string{"queryprocessor/sql/exec/rowcodec"}},
			"queryprocessor/sql/exec/rowcodec": {},
		},
	}
	subAllow := []harnessAllowlist{
		{name: "sqlmodel", allowed: func(c string) bool { return c == "queryprocessor/helper" }},
	}
	wantSub := []string{
		`sqlmodel-allowed component "queryprocessor/helper" reaches forbidden component "queryprocessor/sql/exec/rowcodec"`,
	}
	if got := harnessIsolationViolations(subRules, subAllow, forbiddenLiveServer); !slices.Equal(got, wantSub) {
		t.Errorf("sub-package violations =\n%q\nwant\n%q", got, wantSub)
	}

	// Test-only helper in checkInternal: adding a helper of a forbidden
	// component (adjudicator/adjtest) fails even though the helper is not in
	// r.Components.
	extendedCheck := append(slices.Clone(checkInternal), "adjudicator/adjtest")
	adjAllow := []harnessAllowlist{
		{
			name:        "check",
			allowed:     func(c string) bool { return slices.Contains(extendedCheck, c) },
			testHelpers: testHelpersOf(extendedCheck),
		},
	}
	wantAdj := []string{
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/dropfence"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/entrywrites"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/journalroom"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/kvcache"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/kvstage"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/outboxstage"`,
		`check-allowed test helper "adjudicator/adjtest" (via "adjudicator") reaches forbidden component "adjudicator/internal/ring"`,
	}
	if got := harnessIsolationViolations(defaultRules, adjAllow, forbiddenLiveServer); !slices.Equal(got, wantAdj) {
		t.Errorf("forbidden test helper violations =\n%q\nwant\n%q", got, wantAdj)
	}

	// MayTestUse via allowlisted test-only helper: adding adjudicator to
	// queryprocessor/types MayTestUse fails because checkInternal permits
	// queryprocessor/types/typestest (and sqlmodel/workload permit helpers of
	// queryprocessor/types by prefix).
	typesTestRules := withEdge("queryprocessor/types", "adjudicator", true)
	wantTypesTest := []string{
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/dropfence"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/entrywrites"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/journalroom"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/kvcache"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/kvstage"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/outboxstage"`,
		`check-allowed test helper "queryprocessor/types/typestest" (via "queryprocessor/types") reaches forbidden component "adjudicator/internal/ring"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/dropfence"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/entrywrites"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/journalroom"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/kvcache"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/kvstage"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/outboxstage"`,
		`sqlmodel-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/ring"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/dropfence"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/entrywrites"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/journalroom"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/kvcache"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/kvstage"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/outboxstage"`,
		`workload-allowed test helper under "queryprocessor/types" reaches forbidden component "adjudicator/internal/ring"`,
	}
	if got := harnessIsolationViolations(typesTestRules, harnessAllowlists, forbiddenLiveServer); !slices.Equal(got, wantTypesTest) {
		t.Errorf("MayTestUse test helper violations =\n%q\nwant\n%q", got, wantTypesTest)
	}
}

func TestEffectiveExternalMayUseAndNodeEnvelope(t *testing.T) {
	// Deduplicates, sorts, excludes root itself and root/internal/..., and
	// ignores unrelated roots that share a prefix.
	sample := Rules{
		Components: map[string]Component{
			"node": {
				MayUse: []string{"format/ids", "node/internal/diskmon", "adjudicator"},
			},
			"node/internal/diskmon": {
				MayUse: []string{"adjudicator", "node/internal/sub", "process/halt"},
			},
			"node/internal/sub": {
				MayUse: []string{"node"},
			},
			"node/internalfoo": {
				MayUse: []string{"process/config"},
			},
		},
	}
	want := []string{"adjudicator", "format/ids", "process/halt"}
	if got := effectiveExternalMayUse(sample, "node"); !slices.Equal(got, want) {
		t.Errorf("effectiveExternalMayUse = %q, want %q", got, want)
	}

	// Negative: widening node's MayUse with a new external component fails.
	widened := withEdge("node", "queryprocessor/sql/bind", false)
	wantWidened := []string{`component "node" effective external MayUse includes "queryprocessor/sql/bind", which is outside the allowed envelope`}
	if got := externalEnvelopeViolations(widened, "node", nodeExternalEnvelope); !slices.Equal(got, wantWidened) {
		t.Errorf("widened node violations = %q, want %q", got, wantWidened)
	}

	// Negative: smuggling a new external component through node/internal/sneaky fails.
	smuggled := withEdge("node", "node/internal/sneaky", false, "node/internal/sneaky")
	sneaky := smuggled.Components["node/internal/sneaky"]
	sneaky.MayUse = []string{"process/config"}
	smuggled.Components["node/internal/sneaky"] = sneaky
	wantSmuggled := []string{`component "node" effective external MayUse includes "process/config", which is outside the allowed envelope`}
	if got := externalEnvelopeViolations(smuggled, "node", nodeExternalEnvelope); !slices.Equal(got, wantSmuggled) {
		t.Errorf("smuggled node/internal/sneaky violations = %q, want %q", got, wantSmuggled)
	}

	// Positive: carving a private node/internal/diskmon using a subset of the
	// envelope passes.
	carved := withEdge("node", "node/internal/diskmon", false, "node/internal/diskmon")
	diskmon := carved.Components["node/internal/diskmon"]
	diskmon.MayUse = []string{"process/halt", "storage/kv"}
	carved.Components["node/internal/diskmon"] = diskmon
	if got := externalEnvelopeViolations(carved, "node", nodeExternalEnvelope); len(got) > 0 {
		t.Errorf("carved node/internal/diskmon violations = %q, want none", got)
	}

	// Negative: shrinking node's effective external MayUse without removing the envelope entries fails.
	shrunk := defaultRules
	shrunk.Components = maps.Clone(defaultRules.Components)
	nodeComp := shrunk.Components["node"]
	removed := slices.Clone(nodeComp.MayUse[len(nodeComp.MayUse)-2:])
	for name, comp := range shrunk.Components {
		if root(name) != "node" {
			continue
		}
		comp.MayUse = slices.DeleteFunc(slices.Clone(comp.MayUse), func(m string) bool {
			return slices.Contains(removed, m)
		})
		shrunk.Components[name] = comp
	}
	var wantStale []string
	for _, target := range nodeExternalEnvelope {
		if slices.Contains(removed, target) {
			wantStale = append(wantStale, fmt.Sprintf("component %q envelope contains stale entry %q; remove it from the envelope", "node", target))
		}
	}
	if got := externalEnvelopeViolations(shrunk, "node", nodeExternalEnvelope); !slices.Equal(got, wantStale) {
		t.Errorf("shrunk node violations = %q, want %q", got, wantStale)
	}

	// Negative: duplicate envelope entry fails.
	dupEnv := append(slices.Clone(nodeExternalEnvelope), nodeExternalEnvelope[0])
	wantDup := []string{fmt.Sprintf("component %q envelope lists %q more than once", "node", nodeExternalEnvelope[0])}
	if got := externalEnvelopeViolations(defaultRules, "node", dupEnv); !slices.Equal(got, wantDup) {
		t.Errorf("duplicate envelope violations = %q, want %q", got, wantDup)
	}

	// Negative: widening adjudicator, server, or queryprocessor external MayUse
	// fails through hubExternalEnvelopes.
	for _, tc := range []struct {
		hub      string
		edge     string
		envelope []string
	}{
		{hub: "adjudicator", edge: "format/shardmap", envelope: adjudicatorExternalEnvelope},
		{hub: "server", edge: "commitrequest", envelope: serverExternalEnvelope},
		{hub: "queryprocessor", edge: "queryprocessor/ddl", envelope: queryprocessorExternalEnvelope},
	} {
		w := withEdge(tc.hub, tc.edge, false)
		wantErr := []string{fmt.Sprintf("component %q effective external MayUse includes %q, which is outside the allowed envelope", tc.hub, tc.edge)}
		if got := externalEnvelopeViolations(w, tc.hub, tc.envelope); !slices.Equal(got, wantErr) {
			t.Errorf("widened %s violations = %q, want %q", tc.hub, got, wantErr)
		}
	}
}

func TestMergeComponentSetsDetectsDuplicates(t *testing.T) {
	_, dups := mergeComponentSets([]componentSet{
		{name: "alpha", components: map[string]Component{"node": {}}},
		{name: "beta", components: map[string]Component{"node": {}}},
	})
	want := []string{`component "node" is registered in both alpha and beta`}
	if !slices.Equal(dups, want) {
		t.Errorf("mergeComponentSets dups = %q, want %q", dups, want)
	}
}

func TestCheckBannedDirectives(t *testing.T) {
	write := func(t *testing.T, base, rel, content string) {
		t.Helper()
		full := filepath.Join(base, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Split the comment marker so this test file itself matches the zero-directive grep.
	const line = "/" + "/"
	rootDir := t.TempDir()
	// Banned directives across line and block comments, including spaced and
	// extra-slash nolint forms that golangci-lint honors.
	write(t, rootDir, "cmd/a/main.go", "package a\n"+line+"exhaustive:ignore\nfunc f() {}\n")
	write(t, rootDir, "internal/b/b.go", "package b\nfunc f() { _ = 1 } "+line+"nolint:errcheck "+line+" reason\n")
	write(t, rootDir, "internal/b/spaced.go", "package b\n"+line+" nolint\n"+line+" nolint:errorlint\n"+line+"  nolint:errcheck\n"+line+"/nolint:x\n"+line+"\tnolint:y\nfunc g() {}\n")
	write(t, rootDir, "tools/c/c.go", "package c\n"+line+"archcheck:allow\nfunc f() {}\n")
	write(t, rootDir, "test/d/d.go", "package d\n/*exhaustive:ignore*/\n/*nolint:staticcheck*/\n/*archcheck:skip*/\nfunc f() {}\n")
	// Allowed: prose comments, string literals, and files under testdata/.
	write(t, rootDir, "internal/ok/ok.go", "package ok\n"+line+" archcheck inspects imports.\n"+line+" we forbid "+line+"nolint and "+line+"exhaustive:ignore.\n"+line+" nolinting prose.\n/* nolint prose */\nvar s = \""+line+"nolint\"\nvar raw = `"+line+"exhaustive:ignore "+line+"archcheck`\n")
	write(t, rootDir, "internal/ok/testdata/skip.go", "package skip\n"+line+"nolint:errcheck\n"+line+"exhaustive:ignore\n"+line+"archcheck\n")

	got, err := checkBannedDirectives(rootDir, directiveRoots)
	if err != nil {
		t.Fatalf("checkBannedDirectives: %v", err)
	}
	want := []string{
		"cmd/a/main.go:2: forbidden directive " + line + "exhaustive:ignore",
		"internal/b/b.go:2: forbidden directive " + line + "nolint",
		"internal/b/spaced.go:2: forbidden directive " + line + "nolint",
		"internal/b/spaced.go:3: forbidden directive " + line + "nolint",
		"internal/b/spaced.go:4: forbidden directive " + line + "nolint",
		"internal/b/spaced.go:5: forbidden directive " + line + "nolint",
		"internal/b/spaced.go:6: forbidden directive " + line + "nolint",
		"test/d/d.go:2: forbidden directive /*exhaustive:ignore",
		"test/d/d.go:3: forbidden directive /*nolint",
		"test/d/d.go:4: forbidden directive /*archcheck",
		"tools/c/c.go:2: forbidden directive " + line + "archcheck",
	}
	if !slices.Equal(got, want) {
		t.Errorf("checkBannedDirectives =\n%q\nwant\n%q", got, want)
	}
}

func TestLiveRepositoryHasNoBannedDirectives(t *testing.T) {
	got, err := checkBannedDirectives("../..", directiveRoots)
	if err != nil {
		t.Fatalf("checkBannedDirectives: %v", err)
	}
	for _, f := range got {
		t.Error(f)
	}
}

func TestAuthPackageBoundariesAndInternalCapCallers(t *testing.T) {
	// queryprocessor/auth and queryprocessor/auth/internalcap are forbidden to
	// harness packages, while passive queryprocessor/authz remains allowed.
	if !slices.Contains(forbiddenLiveServer, "queryprocessor/auth") {
		t.Fatal("forbiddenLiveServer must contain queryprocessor/auth")
	}
	if slices.Contains(forbiddenLiveServer, "queryprocessor/authz") {
		t.Fatal("forbiddenLiveServer must not contain queryprocessor/authz")
	}
	authRules := Rules{
		Components: map[string]Component{
			"queryprocessor/auth":             {},
			"queryprocessor/auth/internalcap": {},
			"queryprocessor/authz":            {},
		},
	}
	allowCheck := []harnessAllowlist{
		{name: "check", allowed: func(c string) bool {
			return c == "queryprocessor/auth" || c == "queryprocessor/auth/internalcap" || c == "queryprocessor/authz"
		}},
	}
	want := []string{
		`check-allowed component "queryprocessor/auth" reaches forbidden component "queryprocessor/auth"`,
		`check-allowed component "queryprocessor/auth/internalcap" reaches forbidden component "queryprocessor/auth/internalcap"`,
	}
	if got := harnessIsolationViolations(authRules, allowCheck, forbiddenLiveServer); !slices.Equal(got, want) {
		t.Errorf("auth harness isolation violations =\n%q\nwant\n%q", got, want)
	}

	// Only queryprocessor and server may list queryprocessor/auth/internalcap
	// in MayUse, and only node, queryprocessor, server, and delivery may list it
	// in MayTestUse.
	allowedProd := []string{"queryprocessor", "server"}
	allowedTest := []string{"delivery", "node", "queryprocessor", "server"}
	for name, comp := range defaultRules.Components {
		if slices.Contains(comp.MayUse, "queryprocessor/auth/internalcap") && !slices.Contains(allowedProd, name) {
			t.Errorf("component %q may use queryprocessor/auth/internalcap; allowed: %v", name, allowedProd)
		}
		if slices.Contains(comp.MayTestUse, "queryprocessor/auth/internalcap") && !slices.Contains(allowedTest, name) {
			t.Errorf("component %q may test-use queryprocessor/auth/internalcap; allowed: %v", name, allowedTest)
		}
	}

	// Only authz, auth, and auth/internalcap may reference NewPrincipal in non-test code.
	allowedNewPrincipalDirs := map[string]bool{
		"internal/queryprocessor/authz":            true,
		"internal/queryprocessor/auth":             true,
		"internal/queryprocessor/auth/internalcap": true,
	}
	const repoRoot = "../.."
	fset := token.NewFileSet()
	for _, scanRoot := range []string{"cmd", "internal", "test", "tools"} {
		err := filepath.WalkDir(filepath.Join(repoRoot, scanRoot), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			if allowedNewPrincipalDirs[filepath.ToSlash(filepath.Dir(rel))] {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id.Name == "NewPrincipal" {
					pos := fset.Position(id.Pos())
					t.Errorf("%s:%d references NewPrincipal outside authz/auth/internalcap", rel, pos.Line)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatalf("scan %s: %v", scanRoot, err)
		}
	}
}
