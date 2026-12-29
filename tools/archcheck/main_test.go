package main

import (
	"errors"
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

func TestDefaultRulesAreValid(t *testing.T) {
	if err := validateRules(defaultRules); err != nil {
		t.Fatalf("validateRules(defaultRules): %v", err)
	}
	for _, leaf := range []string{"format/ids", "dberr"} {
		if !slices.Contains(defaultRules.Leaf, leaf) {
			t.Errorf("defaultRules.Leaf missing %q", leaf)
		}
	}
	for _, plat := range []string{"metrics", "process/memlimit", "testkit/testport"} {
		if !slices.Contains(defaultRules.Platform, plat) {
			t.Errorf("defaultRules.Platform missing %q", plat)
		}
	}
}

func TestValidateRulesRejectsBrokenDefinitions(t *testing.T) {
	cases := map[string]struct {
		rules Rules
		want  string
	}{
		"duplicate foundation": {
			Rules{Leaf: []string{"dberr"}, Platform: []string{"dberr"}}, `the rules hold "dberr" twice`,
		},
		"empty foundation path": {
			Rules{Leaf: []string{""}}, "empty path",
		},
		"test-only in foundation": {
			Rules{Platform: []string{"testkit/leakcheck"}}, "overlaps gen or test-only",
		},
		"gen in foundation": {
			Rules{Leaf: []string{"gen/defs"}}, "overlaps gen or test-only",
		},
		"invalid root name": {
			Rules{Roots: map[string]Kind{"a/b": Engine}}, "invalid root",
		},
		"invalid root kind": {
			Rules{Roots: map[string]Kind{"a": Kind(0)}}, "invalid root",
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

func TestCheckEnforcesLayerRulesAndExceptions(t *testing.T) {
	r := defaultRules
	r.Leaf = append(slices.Clone(r.Leaf), "dberr/internal/x")
	pkgs := []Package{
		// Horizontal engine isolation in production; allowed across siblings in tests.
		{ImportPath: prefix + "queryprocessor", Imports: []string{prefix + "storage/kv"}, TestImports: []string{prefix + "journal/mem", prefix + "storage/kv/kvtest"}},
		{ImportPath: prefix + "journal", Imports: []string{prefix + "storage/statemachine", prefix + "format/logentry"}},
		{ImportPath: prefix + "journal/commitlog", Imports: []string{prefix + "storage/kv", prefix + "journal/mem"}},
		{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "journal/commitlog", prefix + "format/ids"}},
		{ImportPath: prefix + "storage/kv/kvtest", Imports: []string{prefix + "journal/mem", prefix + "format/keyspace"}},
		// Higher-kind imports forbidden in both production and test code.
		{ImportPath: prefix + "format/logentry", Imports: []string{prefix + "commitrequest", prefix + "dberr"}},
		{ImportPath: prefix + "queryprocessor/sql/exec", Imports: []string{prefix + "cli"}},
		{ImportPath: prefix + "storage/kv/internal/base", Imports: []string{prefix + "process/config"}},
		{ImportPath: prefix + "journal/mem", Imports: []string{prefix + "process/halt"}},
		{ImportPath: prefix + "queryprocessor/types/timeval", XTestImports: []string{prefix + "queryprocessor/types/timeval", prefix + "cli"}},
		{ImportPath: prefix + "node", TestImports: []string{prefix + "server/boot", prefix + "server/servertest"}},
		{ImportPath: prefix + "node/nodetest", Imports: []string{prefix + "node", prefix + "server", prefix + "queryprocessor/sql/plan"}},
		// Production <parent>/internal -> <parent> forbidden; public subpackages and external white-box tests allowed.
		{ImportPath: prefix + "node/internal/x", Imports: []string{prefix + "node"}},
		{ImportPath: prefix + "adjudicator/internal/dropfence", Imports: []string{prefix + "adjudicator"}},
		{ImportPath: prefix + "storage/kv/internal/memtable", Imports: []string{prefix + "storage/kv"}, TestImports: []string{prefix + "storage/kv/kvtest"}},
		{ImportPath: prefix + "storage/kv/internal", Imports: []string{prefix + "storage/kv"}},
		{ImportPath: prefix + "storage/kv/internal/engine", XTestImports: []string{prefix + "storage/kv"}},
		{ImportPath: prefix + "server/boot", Imports: []string{prefix + "server", prefix + "backup"}},
		{ImportPath: prefix + "format/keyspace/tablekey", Imports: []string{prefix + "format/keyspace"}},
		// Private package of another parent forbidden.
		{ImportPath: prefix + "storage/stream", Imports: []string{prefix + "storage/kv/internal/base", prefix + "storage/kv/internal", prefix + "testkit/testport", prefix + "storage/kv/kvtest", prefix + "testkit/testworkers"}},
		// Format imports no Platform package (prod or test).
		{ImportPath: prefix + "format/keyspace", Imports: []string{prefix + "environment/clock", prefix + "logging", prefix + "environment/vfs", prefix + "dberr", prefix + "format/ids"}},
		{ImportPath: prefix + "format/keyspace/bitmap", TestImports: []string{prefix + "metrics", prefix + "testkit/leakcheck"}, XTestImports: []string{prefix + "logging/loggingtest"}},
		// Leaf and Platform tier rules.
		{ImportPath: prefix + "format/ids", Imports: []string{prefix + "dberr", prefix + "logging", prefix + "format/keyspace"}},
		{ImportPath: prefix + "dberr", Imports: []string{prefix + "logging", prefix + "environment/vfs", prefix + "version"}, XTestImports: []string{prefix + "dberr", prefix + "dberr/dberrtest", prefix + "storage/kv/kvtest"}},
		{ImportPath: prefix + "dberr/internal/x", Imports: []string{prefix + "logging"}},
		{ImportPath: prefix + "logging", Imports: []string{prefix + "node", prefix + "metrics", prefix + "dberr", prefix + "testkit/testport"}},
		{ImportPath: prefix + "testkit/sim", Imports: []string{prefix + "storage/kv/kvtest", prefix + "dberr/dberrtest", prefix + "testkit/leakcheck", prefix + "testkit/testport"}, XTestImports: []string{prefix + "node", prefix + "environment/clock"}},
		// Generated package rules.
		{ImportPath: prefix + "gen/defs/keys", Imports: []string{prefix + "dberr", prefix + "gen/defs/reasons"}},
		{ImportPath: prefix + "gen/defs/events", Imports: []string{prefix + "dberr", prefix + "logging"}},
		// Automatic classification under known roots; unclassified roots fail.
		{ImportPath: prefix + "node/internal/foo"},
		{ImportPath: prefix + "adjudicator/internal/foo"},
		{ImportPath: prefix + "queryprocessor/sql/bind/inner", Imports: []string{prefix + "queryprocessor/access"}},
		{ImportPath: prefix + "environment", Imports: []string{prefix + "environment/vfs"}},
		{ImportPath: prefix + "unknown/sub", Imports: []string{prefix + "dberr"}},
		{ImportPath: prefix + "unknown/unknowntest", Imports: []string{prefix + "dberr"}},
	}
	want := []string{
		"internal/queryprocessor (component queryprocessor) imports internal/storage/kv; queryprocessor may not use storage/kv; engines do not use each other",
		"internal/journal (component journal) imports internal/storage/statemachine; journal may not use storage/statemachine; engines do not use each other",
		"internal/journal/commitlog (component journal/commitlog) imports internal/storage/kv; journal/commitlog may not use storage/kv; engines do not use each other",
		"internal/storage/kv (component storage/kv) imports internal/journal/commitlog; storage/kv may not use journal/commitlog; engines do not use each other",
		"internal/format/logentry (component format/logentry) imports internal/commitrequest; format/logentry (format) may not use commitrequest (boundary) of a higher kind",
		"internal/queryprocessor/sql/exec (component queryprocessor/sql/exec) imports internal/cli; queryprocessor/sql/exec (engine) may not use cli (entry) of a higher kind",
		"internal/storage/kv/internal/base (component storage/kv/internal/base) imports internal/process/config; storage/kv/internal/base (engine) may not use process/config (wiring) of a higher kind",
		"internal/journal/mem (component journal/mem) imports internal/process/halt; journal/mem (engine) may not use process/halt (wiring) of a higher kind",
		"test files of internal/queryprocessor/types/timeval (component queryprocessor/types/timeval) import internal/cli; queryprocessor/types/timeval (engine) may not use cli (entry) of a higher kind",
		"test files of internal/node (component node) import internal/server/boot; node (wiring) may not use server/boot (entry) of a higher kind",
		"test files of internal/node (component node) import internal/server/servertest; node (wiring) may not use server (entry) of a higher kind",
		"internal/node/nodetest (test code of the component node) imports internal/server; node (wiring) may not use server (entry) of a higher kind",
		"internal/node/internal/x (component node/internal/x) imports internal/node; node/internal/x may not use node, which holds it",
		"internal/adjudicator/internal/dropfence (component adjudicator/internal/dropfence) imports internal/adjudicator; adjudicator/internal/dropfence may not use adjudicator, which holds it",
		"internal/storage/kv/internal/memtable (component storage/kv/internal/memtable) imports internal/storage/kv; storage/kv/internal/memtable may not use storage/kv, which holds it",
		"internal/storage/kv/internal (component storage/kv/internal) imports internal/storage/kv; storage/kv/internal may not use storage/kv, which holds it",
		"internal/storage/stream (component storage/stream) imports internal/storage/kv/internal/base; storage/stream may not use storage/kv/internal/base, which is private to internal/storage/kv",
		"internal/storage/stream (component storage/stream) imports internal/storage/kv/internal; storage/stream may not use storage/kv/internal, which is private to internal/storage/kv",
		"internal/storage/stream (component storage/stream) imports internal/storage/kv/kvtest; only test files use it",
		"internal/storage/stream (component storage/stream) imports internal/testkit/testworkers; only test files use it",
		"internal/format/keyspace (component format/keyspace) imports internal/environment/clock; format components use no platform foundation package",
		"internal/format/keyspace (component format/keyspace) imports internal/logging; format components use no platform foundation package",
		"internal/format/keyspace (component format/keyspace) imports internal/environment/vfs; format components use no platform foundation package",
		"test files of internal/format/keyspace/bitmap (component format/keyspace/bitmap) import internal/metrics; format components use no platform foundation package",
		"test files of internal/format/keyspace/bitmap (component format/keyspace/bitmap) import internal/logging/loggingtest; format components use no platform foundation package",
		"internal/format/ids (leaf foundation package) imports internal/logging; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/format/ids (leaf foundation package) imports internal/format/keyspace; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/dberr (leaf foundation package) imports internal/logging; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/dberr (leaf foundation package) imports internal/environment/vfs; leaf foundation packages use only leaf foundation packages and internal/gen",
		"test files of internal/dberr (leaf foundation package) import internal/storage/kv/kvtest; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/dberr/internal/x (leaf foundation package) imports internal/logging; leaf foundation packages use only leaf foundation packages and internal/gen",
		"internal/logging (platform foundation package) imports internal/node; platform foundation packages use only foundation packages and internal/gen",
		"internal/testkit/sim (test code of the platform foundation package) imports internal/storage/kv/kvtest; platform foundation packages use only foundation packages and internal/gen",
		"internal/testkit/sim (test code of the platform foundation package) imports internal/node; platform foundation packages use only foundation packages and internal/gen",
		"internal/gen/defs/keys (generated package) imports internal/dberr; generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them",
		"internal/gen/defs/events (generated package) imports internal/logging; generated packages under internal/gen use no other internal package, except the imports that tools/archcheck lists for them",
		"internal/environment has no architecture rule: classify it in tools/archcheck",
		"internal/unknown/sub has no architecture rule: classify it in tools/archcheck",
		"internal/unknown/unknowntest is a test-only helper of internal/unknown, which has no architecture rule: classify it in tools/archcheck",
		"storage/kv reaches internal/format/keyspace (internal/storage/kv -> internal/format/ids -> internal/format/keyspace); the KV Store must treat keys and values as opaque bytes",
	}
	if got := check(r, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Each case has one package that only one part of the source selection, the
// traversal, or an exemption finds, so no other source hides a lost part.
func TestCheckTopologyIsolatedSources(t *testing.T) {
	const testCallers = "only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code"
	const prodCallers = "only internal/queryprocessor and internal/server may import it in production code"
	cases := map[string]struct {
		pkgs []Package
		want string
	}{
		"storage/kv subpackage": {
			[]Package{{ImportPath: prefix + "storage/kv/internal/engine", Imports: []string{prefix + "format/keyspace"}}},
			"storage/kv reaches internal/format/keyspace (internal/storage/kv/internal/engine -> internal/format/keyspace); the KV Store must treat keys and values as opaque bytes",
		},
		"format/ids subpackage is not exempt": {
			[]Package{{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "format/ids/sub"}}},
			"storage/kv reaches internal/format/ids/sub (internal/storage/kv -> internal/format/ids/sub); the KV Store must treat keys and values as opaque bytes",
		},
		"server subpackage test import": {
			[]Package{
				{ImportPath: prefix + "server/internal/x", TestImports: []string{prefix + "backup"}},
				{ImportPath: prefix + "backup", Imports: []string{prefix + "storage/kv"}},
			},
			"server reaches internal/storage/kv (internal/server/internal/x -> (test) internal/backup -> internal/storage/kv); server outside server/boot may not depend on internal/storage",
		},
		"direct storage external test import": {
			[]Package{{ImportPath: prefix + "server/boot", XTestImports: []string{prefix + "storage/kv"}}},
			"test files of internal/server/boot directly import internal/storage/kv; server packages including server/boot may not directly import internal/storage",
		},
		"internalcap external test import": {
			[]Package{{ImportPath: prefix + "queryprocessor/sql/exec", XTestImports: []string{internalCapPkg}}},
			"test files of internal/queryprocessor/sql/exec directly import internal/queryprocessor/auth/internalcap; " + testCallers,
		},
		"oracle external test import": {
			[]Package{{ImportPath: module + "/test/harness/check", XTestImports: []string{prefix + "node"}}},
			"test/harness/check reaches forbidden live-server package internal/node (test/harness/check -> (test) internal/node)",
		},
		"delivery production import of internalcap": {
			[]Package{{ImportPath: prefix + "delivery", Imports: []string{internalCapPkg}}},
			"internal/delivery directly imports internal/queryprocessor/auth/internalcap; " + prodCallers,
		},
		"node production import of internalcap": {
			[]Package{{ImportPath: prefix + "node", Imports: []string{internalCapPkg}}},
			"internal/node directly imports internal/queryprocessor/auth/internalcap; " + prodCallers,
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if got := checkTopology(c.pkgs); !slices.Equal(got, []string{c.want}) {
				t.Errorf("checkTopology = %q, want %q", got, c.want)
			}
		})
	}
}

func TestCheckTopologyNamedProhibitions(t *testing.T) {
	t.Run("storage/kv opaque bytes", func(t *testing.T) {
		pkgs := []Package{
			{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "format/keyspace", prefix + "storage/mid", prefix + "format/ids"}, TestImports: []string{prefix + "format/rowvalue"}},
			{ImportPath: prefix + "storage/kv/internal/engine", Imports: []string{prefix + "storage/mid"}},
			{ImportPath: prefix + "storage/mid", Imports: []string{prefix + "format/colpart", prefix + "format/ids"}},
			{ImportPath: prefix + "storage/kv/kvtest", Imports: []string{prefix + "format/logentry"}},
		}
		got := checkTopology(pkgs)
		want := []string{
			"storage/kv reaches internal/format/colpart (internal/storage/kv -> internal/storage/mid -> internal/format/colpart); the KV Store must treat keys and values as opaque bytes",
			"storage/kv reaches internal/format/keyspace (internal/storage/kv -> internal/format/keyspace); the KV Store must treat keys and values as opaque bytes",
		}
		if !slices.Equal(got, want) {
			t.Errorf("checkTopology =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})

	t.Run("server and storage separation", func(t *testing.T) {
		pkgs := []Package{
			// Allowed: server/boot -> backup -> storage/kv, and server -> queryprocessor whose own tests touch storage/kv.
			{ImportPath: prefix + "server/boot", Imports: []string{prefix + "backup"}},
			{ImportPath: prefix + "backup", Imports: []string{prefix + "storage/kv"}},
			{ImportPath: prefix + "queryprocessor", TestImports: []string{prefix + "storage/kv"}},
			{ImportPath: prefix + "server", Imports: []string{prefix + "queryprocessor"}},
		}
		if got := checkTopology(pkgs); len(got) != 0 {
			t.Fatalf("expected no findings for permitted server wiring, got:\n%s", strings.Join(got, "\n"))
		}

		bad := []Package{
			{ImportPath: prefix + "server", Imports: []string{prefix + "backup"}},
			{ImportPath: prefix + "server/internal/x", TestImports: []string{prefix + "backup"}},
			{ImportPath: prefix + "backup", Imports: []string{prefix + "storage/kv"}},
			{ImportPath: prefix + "server/boot", Imports: []string{prefix + "storage/kv"}, TestImports: []string{prefix + "storage/stream"}},
		}
		got := checkTopology(bad)
		want := []string{
			"server reaches internal/storage/kv (internal/server -> internal/backup -> internal/storage/kv); server outside server/boot may not depend on internal/storage",
			"internal/server/boot directly imports internal/storage/kv; server packages including server/boot may not directly import internal/storage",
			"test files of internal/server/boot directly import internal/storage/stream; server packages including server/boot may not directly import internal/storage",
		}
		if !slices.Equal(got, want) {
			t.Errorf("checkTopology =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})

	t.Run("auth/internalcap direct callers", func(t *testing.T) {
		pkgs := []Package{
			// Allowed prod, indirect, test, and self callers.
			{ImportPath: prefix + "queryprocessor", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "server", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "node", Imports: []string{prefix + "queryprocessor"}, TestImports: []string{internalCapPkg}},
			{ImportPath: prefix + "delivery", TestImports: []string{internalCapPkg}},
			{ImportPath: prefix + "delivery/deliverytest", Imports: []string{internalCapPkg}},
			{ImportPath: module + "/test/harness", Imports: []string{internalCapPkg}},
			{ImportPath: internalCapPkg, XTestImports: []string{internalCapPkg}},
			// Forbidden direct callers.
			{ImportPath: prefix + "delivery/sub", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "cli", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "node/internal/x", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "server/boot", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "queryprocessor/sql/exec", TestImports: []string{internalCapPkg}},
			{ImportPath: prefix + "testkit/sim", Imports: []string{internalCapPkg}},
			{ImportPath: prefix + "storage/kv/kvtest", Imports: []string{internalCapPkg}},
			{ImportPath: module + "/test/conformance", Imports: []string{internalCapPkg}},
			{ImportPath: module + "/test/harness/sub", Imports: []string{internalCapPkg}},
		}
		got := checkTopology(pkgs)
		want := []string{
			"internal/cli directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor and internal/server may import it in production code",
			"internal/delivery/sub directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor and internal/server may import it in production code",
			"internal/node/internal/x directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor and internal/server may import it in production code",
			"test files of internal/queryprocessor/sql/exec directly import internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code",
			"internal/server/boot directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor and internal/server may import it in production code",
			"internal/storage/kv/kvtest directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code",
			"internal/testkit/sim directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code",
			"test/conformance directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code",
			"test/harness/sub directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code",
		}
		if !slices.Equal(got, want) {
			t.Errorf("checkTopology =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})

	t.Run("cli queryprocessor exact root separation", func(t *testing.T) {
		okPkgs := []Package{
			{ImportPath: prefix + "cli", Imports: []string{prefix + "queryprocessor/sql/syntax", prefix + "queryprocessor/sql/bind", prefix + "queryprocessor/catalog", prefix + "queryprocessor/types"}},
			{ImportPath: prefix + "queryprocessor/sql/syntax", TestImports: []string{prefix + "queryprocessor"}},
		}
		if got := checkTopology(okPkgs); len(got) != 0 {
			t.Fatalf("expected no findings for CLI subpackage imports, got:\n%s", strings.Join(got, "\n"))
		}

		badProd := []Package{
			{ImportPath: prefix + "cli/sub", Imports: []string{prefix + "queryprocessor/mid"}},
			{ImportPath: prefix + "queryprocessor/mid", Imports: []string{prefix + "queryprocessor"}},
		}
		wantProd := []string{
			"internal/cli reaches internal/queryprocessor (internal/cli/sub -> internal/queryprocessor/mid -> internal/queryprocessor); CLI may use queryprocessor subpackages but not the root package",
		}
		if got := checkTopology(badProd); !slices.Equal(got, wantProd) {
			t.Errorf("badProd =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantProd, "\n"))
		}

		badTest := []Package{
			{ImportPath: prefix + "cli", TestImports: []string{prefix + "queryprocessor/mid"}},
			{ImportPath: prefix + "queryprocessor/mid", Imports: []string{prefix + "queryprocessor"}},
		}
		wantTest := []string{
			"internal/cli reaches internal/queryprocessor (internal/cli -> (test) internal/queryprocessor/mid -> internal/queryprocessor); CLI may use queryprocessor subpackages but not the root package",
		}
		if got := checkTopology(badTest); !slices.Equal(got, wantTest) {
			t.Errorf("badTest =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantTest, "\n"))
		}
	})

	t.Run("harness oracle and workload storage independence", func(t *testing.T) {
		okPkgs := []Package{
			{ImportPath: module + "/test/harness/check", Imports: []string{prefix + "queryprocessor/catalog", prefix + "queryprocessor/authz", module + "/test/harness/archive"}},
			{ImportPath: prefix + "queryprocessor/catalog", TestImports: []string{prefix + "node", prefix + "storage/kv"}},
			{ImportPath: module + "/test/harness/workload", Imports: []string{prefix + "queryprocessor/catalog"}},
		}
		if got := checkTopology(okPkgs); len(got) != 0 {
			t.Fatalf("expected no findings for permitted oracle imports, got:\n%s", strings.Join(got, "\n"))
		}

		badPkgs := []Package{
			{ImportPath: module + "/test/harness/check", TestImports: []string{prefix + "queryprocessor/types/typestest"}},
			{ImportPath: prefix + "queryprocessor/types/typestest", Imports: []string{prefix + "adjudicator"}},
			{ImportPath: module + "/test/harness/sqlmodel", Imports: []string{prefix + "queryprocessor/helper"}},
			{ImportPath: prefix + "queryprocessor/helper", Imports: []string{prefix + "queryprocessor/sql/exec/rowcodec"}},
			{ImportPath: module + "/test/harness/workload", Imports: []string{prefix + "storage/kv"}},
			{ImportPath: module + "/test/harness/archive", TestImports: []string{module + "/test/harness/ext"}},
			{ImportPath: module + "/test/harness/ext", Imports: []string{prefix + "server"}},
			{ImportPath: module + "/test/harness/archive/archivetest", Imports: []string{prefix + "backup"}},
		}
		got := checkTopology(badPkgs)
		want := []string{
			"test/harness/archive reaches forbidden live-server package internal/backup (test/harness/archive/archivetest -> internal/backup)",
			"test/harness/archive reaches forbidden live-server package internal/server (test/harness/archive -> (test) test/harness/ext -> internal/server)",
			"test/harness/check reaches forbidden live-server package internal/adjudicator (test/harness/check -> (test) internal/queryprocessor/types/typestest -> internal/adjudicator)",
			"test/harness/sqlmodel reaches forbidden live-server package internal/queryprocessor/sql/exec/rowcodec (test/harness/sqlmodel -> internal/queryprocessor/helper -> internal/queryprocessor/sql/exec/rowcodec)",
			"test/harness/workload reaches forbidden storage package internal/storage/kv (test/harness/workload -> internal/storage/kv)",
		}
		if !slices.Equal(got, want) {
			t.Errorf("checkTopology =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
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
				module + "/test/harness",
				module + "/test/querygen",
				module + "/test/rangegen",
			},
			XTestImports: []string{
				prefix + "queryprocessor/access",
			},
		},
		{
			ImportPath: module + "/test/querygen",
			Imports:    []string{prefix + "queryprocessor/sql/syntax", module + "/test/rangegen"},
		},
		{
			ImportPath:  module + "/test/rangegen",
			Imports:     []string{prefix + "testkit/choice", prefix + "format/keyspace", prefix + "queryprocessor/sql/syntax", module + "/test/harness/sqlmodel"},
			TestImports: []string{prefix + "node"},
		},
		{
			ImportPath:  module + "/test/rangegen/deeper",
			Imports:     []string{module + "/test/harness"},
			TestImports: []string{module + "/test/harness"},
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
		"test/conformance imports test/harness; " + conformanceModulePolicy,
		"test/conformance imports test/rangegen; " + conformanceModulePolicy,
		"test/querygen imports internal/queryprocessor/sql/syntax; " + generatorPolicy,
		"test/querygen imports test/rangegen; " + generatorModulePolicy,
		"test/rangegen imports internal/format/keyspace; " + rangegenPolicy,
		"test/rangegen/deeper imports test/harness; " + rangegenModulePolicy,
		"test/sdkcontract imports internal/server; " + sdkcontractPolicy,
		"test/sdkcontract imports internal/testkit/testworkers; " + sdkcontractPolicy,
		"test/sdkcontract imports internal/node; " + sdkcontractPolicy,
		"test/sdkcontract imports test/conformance; " + sdkcontractModulePolicy,
		"test/sdkcontract imports test/querygen; " + sdkcontractModulePolicy,
		"test/boundary imports internal/storage/statemachine; " + boundaryPolicy,
		"test/boundary imports internal/format/keyspace; " + boundaryPolicy,
	}
	if got := check(defaultRules, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The data and the SQL model of the harness import nothing of the code that
// they check: an import of the binder, the planner, the executor, the access
// layer, the Adjudicator, the node, the server, a layer of Storage, or the
// harness that runs the server is a finding, in a test file too.
func TestCheckKeepsTheHarnessHistoryAndModelIndependent(t *testing.T) {
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/archive",
			Imports: []string{
				prefix + "format/backupfmt", prefix + "format/ids", prefix + "format/logentry",
				prefix + "opt",
				prefix + "backup",
				prefix + "backup/objstore",
				prefix + "gen/internalv1",
				prefix + "storage/statemachine",
				prefix + "node",
				prefix + "server",
				module + "/test/harness/archive/archivetest",
			},
			XTestImports: []string{
				prefix + "testkit/leakcheck",
				module + "/test/harness/archive/archivetest",
				module + "/test/harness",
				module + "/test/harness/check",
				module + "/test/harness/history",
			},
		},
		{
			ImportPath: module + "/test/harness/archive/archivetest",
			Imports: []string{
				prefix + "format/backupfmt",
				prefix + "format/ids",
				prefix + "format/logentry",
				prefix + "opt",
				prefix + "backup",
				module + "/test/harness/archive",
			},
		},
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
				prefix + "dberr",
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
	wantSuite := []string{
		"test/harness/archive imports internal/backup; " + archivePolicy,
		"test/harness/archive imports internal/backup/objstore; " + archivePolicy,
		"test/harness/archive imports internal/gen/internalv1; " + archivePolicy,
		"test/harness/archive imports internal/storage/statemachine; " + archivePolicy,
		"test/harness/archive imports internal/node; " + archivePolicy,
		"test/harness/archive imports internal/server; " + archivePolicy,
		"test/harness/archive imports test/harness/archive/archivetest; " + archiveModulePolicy,
		"test/harness/archive imports test/harness; " + archiveModulePolicy,
		"test/harness/archive imports test/harness/check; " + archiveModulePolicy,
		"test/harness/archive imports test/harness/history; " + archiveModulePolicy,
		"test/harness/archive/archivetest imports internal/backup; " + archivePolicy,
		"test/harness/archive/archivetest imports test/harness/archive; " + archiveModulePolicy,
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
	got := check(defaultRules, pkgs)
	for _, w := range wantSuite {
		if !slices.Contains(got, w) {
			t.Errorf("check missing %q\ngot:\n%s", w, strings.Join(got, "\n"))
		}
	}
	// Verify positive archive/archivetest split: archive prod rejects archivetest
	// (checked above), while archive tests allow archivetest.
	archiveTestOK := []Package{
		{
			ImportPath:   module + "/test/harness/archive",
			Imports:      []string{prefix + "format/backupfmt", prefix + "opt"},
			XTestImports: []string{prefix + "testkit/leakcheck", module + "/test/harness/archive/archivetest"},
		},
		{
			ImportPath: module + "/test/harness/archive/archivetest",
			Imports:    []string{prefix + "format/backupfmt", prefix + "opt"},
		},
	}
	if gotOK := check(defaultRules, archiveTestOK); len(gotOK) != 0 {
		t.Errorf("expected archive test importing archivetest to pass, got:\n%s", strings.Join(gotOK, "\n"))
	}
}

// stale returns a line for each rule that pkgs do not use: a root with no
// package under internal/ (outside Leaf, Platform, gen, and test-only
// helpers), or a Leaf or Platform entry that matches no live package.
func stale(r Rules, pkgs []Package) []string {
	used := map[string]bool{}
	usedRoots := map[string]bool{}
	for _, p := range pkgs {
		rel, ok := strings.CutPrefix(p.ImportPath, prefix)
		if !ok || isTestOnly(rel) || isGen(rel) {
			continue
		}
		used[rel] = true
		if !slices.Contains(r.Leaf, rel) && !slices.Contains(r.Platform, rel) {
			usedRoots[root(rel)] = true
		}
	}

	var lines []string
	for _, name := range slices.Sorted(maps.Keys(r.Roots)) {
		if !usedRoots[name] {
			lines = append(lines, fmt.Sprintf("root %q holds no component", name))
		}
	}
	for _, f := range slices.Concat(r.Leaf, r.Platform) {
		if !used[f] {
			lines = append(lines, fmt.Sprintf("foundation entry %q is no package", f))
		}
	}
	slices.Sort(lines)
	return lines
}

func TestStaleFindsRulesThatNoPackageUses(t *testing.T) {
	r := Rules{
		Roots:    map[string]Kind{"node": Wiring, "format": Format, "server": Entry},
		Leaf:     []string{"dberr", "cron", "format/ids"},
		Platform: []string{"logging"},
	}
	pkgs := []Package{
		{ImportPath: prefix + "dberr"},
		{ImportPath: prefix + "logging"},
		{ImportPath: prefix + "node"},
		{ImportPath: prefix + "format/ids"},
		{ImportPath: prefix + "server/servertest"},
	}
	want := []string{
		`foundation entry "cron" is no package`,
		`root "format" holds no component`,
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
	wantSuite := []string{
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
	got := check(defaultRules, pkgs)
	for _, w := range wantSuite {
		if !slices.Contains(got, w) {
			t.Errorf("check missing %q\ngot:\n%s", w, strings.Join(got, "\n"))
		}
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
	got := check(defaultRules, pkgs)
	want := []string{
		"test/harness/check/diskfullcheck imports internal/queryprocessor; " + checkPolicy,
		"test/harness/check/diskfullcheck imports internal/queryprocessor/internal/diskfull; " + checkPolicy,
		"test/harness/check reaches forbidden live-server package internal/queryprocessor (test/harness/check/diskfullcheck -> internal/queryprocessor)",
	}
	if !slices.Equal(got, want) {
		t.Errorf("check =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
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
		{
			ImportPath: module + "/test/harness/check/backupcheck",
			Imports: []string{
				module + "/test/harness/archive",
				module + "/test/harness/archive/archivetest",
			},
			XTestImports: []string{
				module + "/test/harness/archive",
				module + "/test/harness/archive/archivetest",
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
		"test/harness/check/backupcheck imports test/harness/archive/archivetest; " + checkModulePolicy,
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
// and every forbiddenLiveServer entry matches a live package.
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
			name:     "archive",
			matchPkg: func(ip string) bool { return isUnder(ip, "test/harness/archive") },
			allow:    archiveInternal,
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

func scanNewPrincipalCallers(repoRoot string) ([]string, error) {
	// Only authz, auth, and auth/internalcap may reference NewPrincipal in non-test code.
	allowedNewPrincipalDirs := map[string]bool{
		"internal/queryprocessor/authz":            true,
		"internal/queryprocessor/auth":             true,
		"internal/queryprocessor/auth/internalcap": true,
	}
	fset := token.NewFileSet()
	var findings []string
	for _, scanRoot := range []string{"cmd", "internal", "test", "tools"} {
		rootPath := filepath.Join(repoRoot, scanRoot)
		err := filepath.WalkDir(rootPath, func(path string, d fs.DirEntry, err error) error {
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
					findings = append(findings, fmt.Sprintf("%s:%d references NewPrincipal outside authz/auth/internalcap", rel, pos.Line))
				}
				return true
			})
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", scanRoot, err)
		}
	}
	slices.Sort(findings)
	return findings, nil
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
	pkgs := []Package{
		{
			ImportPath: module + "/test/harness/check",
			Imports: []string{
				prefix + "queryprocessor/auth",
				prefix + "queryprocessor/auth/internalcap",
				prefix + "queryprocessor/authz",
			},
		},
	}
	want := []string{
		"internal/queryprocessor/auth/internalcap",
		"test/harness/check reaches forbidden live-server package internal/queryprocessor/auth (test/harness/check -> internal/queryprocessor/auth)",
		"test/harness/check reaches forbidden live-server package internal/queryprocessor/auth/internalcap (test/harness/check -> internal/queryprocessor/auth/internalcap)",
	}
	got := checkTopology(pkgs)
	if len(got) != 3 || !strings.Contains(got[0], want[0]) || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("auth topology findings =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// Live repository scan: only authz, auth, and auth/internalcap may reference NewPrincipal in non-test code.
	liveFindings, err := scanNewPrincipalCallers("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range liveFindings {
		t.Error(f)
	}

	// Synthetic proof that scanNewPrincipalCallers rejects disallowed callers and allows permitted ones.
	dir := t.TempDir()
	if _, err := scanNewPrincipalCallers(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("scanNewPrincipalCallers without scan roots = %v, want fs.ErrNotExist", err)
	}
	for _, scanRoot := range []string{"cmd", "test", "tools"} {
		if err := os.Mkdir(filepath.Join(dir, scanRoot), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeTempFile(t, dir, "internal/queryprocessor/authz/a.go", "package authz\nfunc NewPrincipal() {}\n")
	writeTempFile(t, dir, "internal/queryprocessor/auth/a.go", "package auth\nfunc f() { _ = NewPrincipal }\n")
	writeTempFile(t, dir, "internal/queryprocessor/auth/internalcap/a.go", "package internalcap\nfunc f() { _ = NewPrincipal }\n")
	writeTempFile(t, dir, "internal/server/ok_test.go", "package server\nfunc f() { _ = NewPrincipal }\n")
	writeTempFile(t, dir, "internal/server/testdata/ok.go", "package server\nfunc f() { _ = NewPrincipal }\n")
	writeTempFile(t, dir, "internal/server/bad.go", "package server\nfunc f() { _ = NewPrincipal }\n")
	gotSyn, err := scanNewPrincipalCallers(dir)
	if err != nil {
		t.Fatal(err)
	}
	wantSyn := []string{"internal/server/bad.go:2 references NewPrincipal outside authz/auth/internalcap"}
	if !slices.Equal(gotSyn, wantSyn) {
		t.Errorf("scanNewPrincipalCallers(synthetic) = %q, want %q", gotSyn, wantSyn)
	}
}
