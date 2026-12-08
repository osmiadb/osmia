package main

import (
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

const doc = "# 内部アーキテクチャ\n\n### ディレクトリ構成\n\n" +
	"* `internal/` の依存方向は、次の表のとおりとする。\n\n" +
	"| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n" +
	"| 1 | `server` | | |\n| 2 | `journal`、`process/config` | | 使わない：`server` |\n| 3 | `storage/statemachine` | | 使う側：`journal` |\n| 4 | `environment/vfs` | | |\n| テスト | `testkit/testworkers` | | |\n\n" +
	"## 次の節\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `other` | | |\n"

func TestParseLayersReadsTheTableOfTheSection(t *testing.T) {
	layers, err := parseLayers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Layer{
		"server":               {Rank: 1},
		"journal":              {Rank: 2, Avoid: []string{"server"}},
		"process/config":       {Rank: 2, Avoid: []string{"server"}},
		"storage/statemachine": {Rank: 3, Users: []string{"journal"}},
		"environment/vfs":      {Rank: 4},
		"testkit/testworkers":  {Test: true},
	}
	if !reflect.DeepEqual(layers, want) {
		t.Errorf("parseLayers =\n%+v\nwant\n%+v", layers, want)
	}
}

func TestParseLayersRefusesABrokenTable(t *testing.T) {
	cases := map[string]string{
		"no table":                "### ディレクトリ構成\n\ntext\n",
		"a bad layer":             "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| top | `server` | | |\n",
		"a layer 0":               "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 0 | `server` | | |\n",
		"no package":              "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | server | | |\n",
		"two rows":                "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | |\n| 2 | `server` | | |\n",
		"three cells":             "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | |\n",
		"five cells":              "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | | x |\n",
		"a responsibility of テスト": "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| テスト | `testworkers` | Journal | |\n",
		"the header without 制限":   "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 |\n| --- | --- | --- |\n| 1 | `server` | |\n",
		"a limit of no kind":      "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | `node` |\n",
		"users of no package":     "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | 使う側：node |\n",
		"an avoid of no package":  "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | 使わない： |\n",
		"other sections":          "### 別の節\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n| 1 | `server` | | |\n",
	}
	for name, src := range cases {
		if layers, err := parseLayers([]byte(src)); err == nil {
			t.Errorf("%s: parseLayers = %v, want an error", name, layers)
		}
	}
}

func TestTheDesignDocumentHasTheTable(t *testing.T) {
	src, err := os.ReadFile("../../docs/design/architecture.ja.md")
	if err != nil {
		t.Fatal(err)
	}
	layers, err := parseLayers(src)
	if err != nil {
		t.Fatal(err)
	}
	if r := layers["format/logentry"].Responsibility; r != "" {
		t.Errorf("the table gives format/logentry the responsibility %s; it belongs to none", r)
	}
	// The packages of the Query Processor are in this order, each above the
	// next.
	order := []string{"queryprocessor", "queryprocessor/sql", "queryprocessor/access", "queryprocessor/txn", "queryprocessor/catalog", "queryprocessor/account", "queryprocessor/types"}
	for i := 1; i < len(order); i++ {
		if above, below := layers[order[i-1]], layers[order[i]]; above.Rank == 0 || above.Rank >= below.Rank {
			t.Errorf("the table puts %s in the layer %d and %s in the layer %d; want %s above %s", order[i-1], above.Rank, order[i], below.Rank, order[i-1], order[i])
		}
	}
	// The Journal and Storage do not import each other, in either direction,
	// and both use format/logentry. Only the Query Processor, the Adjudicator,
	// and the node use commitrequest, and format uses no responsibility and
	// not commitrequest.
	pkgs := []Package{
		{ImportPath: prefix + "journal", Imports: []string{prefix + "storage/statemachine", prefix + "format/logentry"}},
		{ImportPath: prefix + "journal/wal", Imports: []string{prefix + "storage/kv"}},
		{ImportPath: prefix + "storage/statemachine", Imports: []string{prefix + "journal", prefix + "format/logentry"}},
		{ImportPath: prefix + "storage/kv", Imports: []string{prefix + "journal/wal"}},
		{ImportPath: prefix + "queryprocessor/txn", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "adjudicator", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "node", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "server", Imports: []string{prefix + "commitrequest"}},
		{ImportPath: prefix + "format/logentry", Imports: []string{prefix + "commitrequest", prefix + "storage/kv", prefix + "dberr"}},
	}
	want := []string{
		"internal/journal of the Journal imports internal/storage/statemachine of the Storage; a package does not use a package of another responsibility",
		"internal/journal/wal of the Journal imports internal/storage/kv of the Storage; a package does not use a package of another responsibility",
		"internal/storage/statemachine in layer 10 imports internal/journal in layer 9; a package uses only the layers with a larger number",
		"internal/storage/statemachine of the Storage imports internal/journal of the Journal; a package does not use a package of another responsibility",
		"internal/storage/kv in layer 11 imports internal/journal/wal in layer 9; a package uses only the layers with a larger number",
		"internal/storage/kv of the Storage imports internal/journal/wal of the Journal; a package does not use a package of another responsibility",
		"internal/server imports internal/commitrequest; only internal/queryprocessor, internal/adjudicator, internal/node use internal/commitrequest",
		"internal/format/logentry in layer 12 imports internal/commitrequest in layer 11; a package uses only the layers with a larger number",
		"internal/format/logentry imports internal/commitrequest; only internal/queryprocessor, internal/adjudicator, internal/node use internal/commitrequest",
		"internal/format/logentry imports internal/commitrequest; internal/format/logentry does not use it",
		"internal/format/logentry in layer 12 imports internal/storage/kv in layer 11; a package uses only the layers with a larger number",
		"internal/format/logentry imports internal/storage/kv of the Storage; internal/format/logentry uses no package of a responsibility",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// The limits of a row hold whatever the layers say: a package of a smaller
// number uses only the users that the row names, and a package does not use
// what its row avoids, even in a layer with a larger number.
func TestCheckReportsAnImportAgainstALimit(t *testing.T) {
	src := "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n" +
		"| 1 | `node`、`server` | | |\n| 2 | `qp` | QP | |\n| 3 | `format/entry` | | 使わない：責務のパッケージ、`request` |\n" +
		"| 4 | `request` | | 使う側：`qp`、`node` |\n| 5 | `kv` | Storage | |\n| 6 | `base` | | |\n"
	layers, err := parseLayers([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []Package{
		{ImportPath: prefix + "node", Imports: []string{prefix + "request"}},
		{ImportPath: prefix + "qp/sub", Imports: []string{prefix + "request"}},
		{ImportPath: prefix + "server", Imports: []string{prefix + "request"}},
		{ImportPath: prefix + "format/entry", Imports: []string{prefix + "request", prefix + "kv", prefix + "base"}},
	}
	want := []string{
		"internal/server imports internal/request; only internal/qp, internal/node use internal/request",
		"internal/format/entry imports internal/request; only internal/qp, internal/node use internal/request",
		"internal/format/entry imports internal/request; internal/format/entry does not use it",
		"internal/format/entry imports internal/kv of the Storage; internal/format/entry uses no package of a responsibility",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckReportsAnImportBetweenTwoResponsibilities(t *testing.T) {
	src := "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n" +
		"| 1 | `node` | | |\n| 2 | `journal` | Journal | |\n| 3 | `apply`、`apply2` | Storage | |\n| 4 | `kv` | Storage | |\n| 5 | `entry` | | |\n"
	layers, err := parseLayers([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []Package{
		{ImportPath: prefix + "node", Imports: []string{prefix + "journal", prefix + "apply", prefix + "kv"}},
		{ImportPath: prefix + "journal", Imports: []string{prefix + "apply", prefix + "entry"}},
		{ImportPath: prefix + "apply", Imports: []string{prefix + "kv", prefix + "entry"}},
		{ImportPath: prefix + "kv", Imports: []string{prefix + "entry"}},
	}
	want := []string{
		"internal/journal of the Journal imports internal/apply of the Storage; a package does not use a package of another responsibility",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckReportsTheDependenciesAgainstTheLayers(t *testing.T) {
	layers, err := parseLayers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []Package{
		{ImportPath: prefix + "server", Imports: []string{prefix + "journal/wal", prefix + "environment/vfs", "fmt"}},
		{ImportPath: prefix + "journal", Imports: []string{prefix + "journal/wal", prefix + "storage/statemachine"}},
		{ImportPath: prefix + "journal/wal", Imports: []string{prefix + "process/config", prefix + "server"}},
		{ImportPath: prefix + "storage/statemachine", Imports: []string{prefix + "testkit/testworkers", prefix + "unknown"}},
		{ImportPath: prefix + "process/config", Imports: []string{prefix + "storage/statemachine"}},
		{ImportPath: prefix + "testkit/testworkers", Imports: []string{prefix + "server"}},
		{ImportPath: prefix + "unknown/sub", Imports: []string{prefix + "environment/vfs"}},
		{ImportPath: prefix + "environment", Imports: []string{prefix + "environment/vfs"}},
		{ImportPath: module + "/cmd/osmia", Imports: []string{prefix + "testkit/testworkers"}},
	}
	want := []string{
		"internal/journal/wal in layer 2 imports internal/process/config in layer 2; a package uses only the layers with a larger number",
		"internal/journal/wal in layer 2 imports internal/server in layer 1; a package uses only the layers with a larger number",
		"internal/journal/wal imports internal/server; internal/journal does not use it",
		"internal/storage/statemachine imports internal/testkit/testworkers, which only test files use",
		"internal/process/config imports internal/storage/statemachine; only internal/journal use internal/storage/statemachine",
		"internal/unknown/sub has no layer: add it, or a package that holds it, to the table of layers",
		"internal/environment has no layer: add it, or a package that holds it, to the table of layers",
		"cmd/osmia imports internal/testkit/testworkers, which only test files use",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

// A row of a package under another package of the table ranks that package
// and the packages under it. The other packages under the outer package stay
// in its layer.
func TestCheckRanksTheRowsOfThePackagesUnderAPackage(t *testing.T) {
	src := "### ディレクトリ構成\n\n| 層 | パッケージ | 責務 | 制限 |\n| --- | --- | --- | --- |\n" +
		"| 1 | `qp` | QP | |\n| 2 | `qp/sql` | QP | |\n| 3 | `qp/txn` | QP | |\n| 4 | `entry` | | |\n"
	layers, err := parseLayers([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []Package{
		{ImportPath: prefix + "qp", Imports: []string{prefix + "qp/sql/exec", prefix + "qp/txn", prefix + "qp/other"}},
		{ImportPath: prefix + "qp/other", Imports: []string{prefix + "qp", prefix + "qp/txn"}},
		{ImportPath: prefix + "qp/sql/exec", Imports: []string{prefix + "qp/sql/syntax", prefix + "qp/txn", prefix + "entry"}},
		{ImportPath: prefix + "qp/sql/syntax", Imports: []string{prefix + "qp/sql/exec"}},
		{ImportPath: prefix + "qp/txn", Imports: []string{prefix + "qp/sql/syntax", prefix + "qp/other", prefix + "entry"}},
	}
	want := []string{
		"internal/qp/txn in layer 3 imports internal/qp/sql/syntax in layer 2; a package uses only the layers with a larger number",
		"internal/qp/txn in layer 3 imports internal/qp/other in layer 1; a package uses only the layers with a larger number",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}

func TestCheckIsolatesConformanceAndCmd(t *testing.T) {
	layers, err := parseLayers([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	pkgs := []Package{
		{
			ImportPath:  module + "/cmd/osmia",
			Imports:     []string{prefix + "server", prefix + "testkit/testworkers"},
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
				prefix + "format/shardmap",
				prefix + "journal/commitlog",
				prefix + "tzdata/tzdatatest",
				prefix + "version",
			},
			XTestImports: []string{
				prefix + "queryprocessor/access",
			},
		},
	}
	want := []string{
		"cmd/osmia imports internal/testkit/testworkers, which only test files use",
		"test/conformance imports internal/queryprocessor/catalog; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/storage/statemachine; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/node; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/format/shardmap; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/journal/commitlog; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/tzdata/tzdatatest; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/version; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
		"test/conformance imports internal/queryprocessor/access; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...",
	}
	if got := check(layers, pkgs); !slices.Equal(got, want) {
		t.Errorf("check =\n%q\nwant\n%q", got, want)
	}
}
