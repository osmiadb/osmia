package main

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoregistry"
)

func exportRepoOutputs(t *testing.T) outputs {
	t.Helper()
	got, err := exportOutputs(os.DirFS(repoDir), func() (*protoregistry.Files, error) {
		return repoSchemas, nil
	})
	if err != nil {
		t.Fatalf("exportOutputs failed: %v", err)
	}
	return got
}

func TestContextualKeywordsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	if !slices.IsSorted(contextualSQLKeywords) {
		t.Errorf("contextualSQLKeywords is not sorted")
	}
	for i := 1; i < len(contextualSQLKeywords); i++ {
		if contextualSQLKeywords[i] == contextualSQLKeywords[i-1] {
			t.Errorf("contextualSQLKeywords contains duplicate %q", contextualSQLKeywords[i])
		}
	}
}

func TestExportTextMateGrammarCoversParserAndDefs(t *testing.T) {
	t.Parallel()
	exported := exportRepoOutputs(t)
	raw, ok := exported[tmLanguageFile]
	if !ok {
		t.Fatalf("missing %s in exported outputs", tmLanguageFile)
	}

	var g tmGrammar
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal %s: %v", tmLanguageFile, err)
	}
	if g.ScopeName != "source.osmia-sql" {
		t.Errorf("scopeName = %q, want %q", g.ScopeName, "source.osmia-sql")
	}

	// Check every regular expression in the grammar after removing Oniguruma
	// lookarounds that Go's RE2 engine does not support.
	lookarounds := strings.NewReplacer(
		`(?<!\.)`, ``,
		`(?=\s*\()`, ``,
		`(?=\s*\[)`, ``,
	)
	var checkPatterns func(ps []tmPattern)
	checkPatterns = func(ps []tmPattern) {
		for _, p := range ps {
			for _, expr := range []string{p.Match, p.Begin, p.End} {
				if expr == "" {
					continue
				}
				cleaned := lookarounds.Replace(expr)
				if _, err := regexp.Compile(cleaned); err != nil {
					t.Errorf("pattern %q (cleaned %q) failed to compile: %v", expr, cleaned, err)
				}
			}
			checkPatterns(p.Patterns)
		}
	}
	checkPatterns(g.Patterns)
	for _, item := range g.Repository {
		checkPatterns(item.Patterns)
	}

	coveredWords := grammarCoveredUpperWords(t, &g)

	// Every uppercase SQL keyword string literal in internal/queryprocessor/sql/syntax
	// must be covered by constants, types, functions, or keywords in the grammar.
	syntaxDir := filepath.Join(repoDir, "internal", "queryprocessor", "sql", "syntax")
	entries, err := os.ReadDir(syntaxDir)
	if err != nil {
		t.Fatalf("read %s: %v", syntaxDir, err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(syntaxDir, e.Name()), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			val, err := strconv.Unquote(lit.Value)
			if err != nil || val == "" {
				return true
			}
			parts := strings.Split(val, " ")
			for _, w := range parts {
				if !reservedWordRE.MatchString(w) {
					return true
				}
			}
			for _, w := range parts {
				if !coveredWords[w] {
					t.Errorf("%s: SQL word %q in parser is missing from %s", e.Name(), w, tmLanguageFile)
				}
			}
			return true
		})
	}

	// Verify definitions from defs/ are covered in their dedicated rules.
	lists, err := readLists(os.DirFS(repoDir), func() (*protoregistry.Files, error) {
		return repoSchemas, nil
	})
	if err != nil {
		t.Fatalf("readLists: %v", err)
	}
	for _, w := range lists["defs/reservedwords.txtpb"].(*reservedWordList).words {
		if !coveredWords[w] {
			t.Errorf("reserved word %q is missing from %s", w, tmLanguageFile)
		}
	}
	for _, fn := range lists["defs/functions.txtpb"].(*functionList).functions {
		if !coveredWords[strings.ToUpper(fn.name)] {
			t.Errorf("function %q is missing from %s", fn.name, tmLanguageFile)
		}
	}
	for _, typ := range lists["defs/sqltypes.txtpb"].(*sqlTypeList).types {
		if !coveredWords[strings.ToUpper(typ.name)] {
			t.Errorf("SQL type %q is missing from %s", typ.name, tmLanguageFile)
		}
	}
	viewsMatch := g.Repository["system_views"].Patterns[0].Match
	for _, v := range lists["defs/systemviews.txtpb"].(*systemViewList).views {
		if !strings.Contains(viewsMatch, regexp.QuoteMeta(v.name)) {
			t.Errorf("system view %q is missing from system_views pattern", v.name)
		}
	}
}

func grammarCoveredUpperWords(t *testing.T, g *tmGrammar) map[string]bool {
	t.Helper()
	covered := map[string]bool{
		"TRUE":  true,
		"FALSE": true,
		"NULL":  true,
	}
	wordRE := regexp.MustCompile(`[A-Za-z][A-Za-z0-9_]*`)
	for _, key := range []string{"types", "functions", "keywords"} {
		repo, ok := g.Repository[key]
		if !ok || len(repo.Patterns) == 0 {
			t.Fatalf("repository[%q] is missing or empty", key)
		}
		for _, m := range wordRE.FindAllString(repo.Patterns[0].Match, -1) {
			if m == "i" {
				continue
			}
			covered[strings.ToUpper(m)] = true
		}
	}
	return covered
}

func TestExportSpecJSONIncludesPublicListsAndAPIAndOmitsTestOnlyAndRetired(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, "defs/reservedwords.txtpb", "words {\n  name: \"ALL\"\n}", "words {\n  name: \"ALL\"\n}\nretired: \"OLD_RESERVED_WORD\"")

	got, err := exportOutputs(os.DirFS(dir), func() (*protoregistry.Files, error) {
		files, _ := schemasOf(t, dir)
		return files, nil
	})
	if err != nil {
		t.Fatalf("exportOutputs: %v", err)
	}
	raw := got[specJSONFile]
	if bytes.Contains(raw, []byte("OLD_RESERVED_WORD")) || bytes.Contains(raw, []byte(`"retired"`)) {
		t.Errorf("%s contains retired entries", specJSONFile)
	}

	var spec specExport
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal %s: %v", specJSONFile, err)
	}
	if _, hasTestPorts := spec.Lists["testports"]; hasTestPorts {
		t.Errorf("%s exported internal testports list", specJSONFile)
	}
	wantLists := []string{
		"authfailures", "cli", "events", "functions", "keys",
		"metrics", "operators", "reasons", "reservedwords",
		"serverexitcodes", "serverflags", "sqltypes", "statements",
		"storagefixed", "systemviews",
	}
	for _, name := range wantLists {
		if _, ok := spec.Lists[name]; !ok {
			t.Errorf("%s is missing list %q", specJSONFile, name)
		}
	}

	if spec.API.Package != "osmia.v1" {
		t.Errorf("api.package = %q, want %q", spec.API.Package, "osmia.v1")
	}
	if slices.ContainsFunc(spec.API.Services, func(s serviceExport) bool { return s.Name == "TestService" }) {
		t.Errorf("%s exported TestService", specJSONFile)
	}
	svcIdx := slices.IndexFunc(spec.API.Services, func(s serviceExport) bool { return s.Name == "DatabaseService" })
	if svcIdx < 0 {
		t.Fatalf("DatabaseService is missing from %s", specJSONFile)
	}
	dbSvc := spec.API.Services[svcIdx]
	qIdx := slices.IndexFunc(dbSvc.Methods, func(m methodExport) bool { return m.Name == "Query" })
	if qIdx < 0 {
		t.Fatalf("DatabaseService.Query is missing")
	}
	qMethod := dbSvc.Methods[qIdx]
	if !qMethod.ServerStreaming || qMethod.ClientStreaming {
		t.Errorf("Query streaming = (client=%v, server=%v), want (false, true)", qMethod.ClientStreaming, qMethod.ServerStreaming)
	}
	if !strings.Contains(qMethod.Description, "Read-only query") || !strings.Contains(qMethod.Description, "The result comes back in parts") {
		t.Errorf("Query description missing leading or trailing comment: %q", qMethod.Description)
	}

	emitIdx := slices.IndexFunc(spec.API.Messages, func(m messageExport) bool { return m.Name == "EmitMutation" })
	if emitIdx < 0 {
		t.Fatalf("EmitMutation is missing from api.messages")
	}
	emitMsg := spec.API.Messages[emitIdx]
	if len(emitMsg.Messages) != 0 {
		t.Errorf("EmitMutation.messages = %v, want synthetic map entry omitted", emitMsg.Messages)
	}
	hIdx := slices.IndexFunc(emitMsg.Fields, func(f fieldExport) bool { return f.Name == "headers" })
	if hIdx < 0 || emitMsg.Fields[hIdx].Type != "map<string, string>" {
		t.Errorf("EmitMutation.headers = %+v, want type map<string, string>", emitMsg.Fields)
	}
	if len(emitMsg.Enums) != 1 || emitMsg.Enums[0].Name != "OnConflict" {
		t.Errorf("EmitMutation.enums = %+v, want [OnConflict]", emitMsg.Enums)
	}
	if len(emitMsg.Oneofs) != 1 || emitMsg.Oneofs[0].Name != "visibility" || emitMsg.Oneofs[0].Description == "" {
		t.Errorf("EmitMutation.oneofs = %+v, want [visibility with description]", emitMsg.Oneofs)
	}
}

func TestExportDeterministicAndCLI(t *testing.T) {
	t.Parallel()
	first := exportRepoOutputs(t)
	second := exportRepoOutputs(t)
	for name, a := range first {
		if !bytes.Equal(a, second[name]) {
			t.Errorf("%s output is not deterministic across runs", name)
		}
	}

	var usageOut strings.Builder
	if code := run([]string{"-check", "-export", t.TempDir()}, &usageOut); code != exitUsage {
		t.Errorf("run(-check -export) = %d, want %d", code, exitUsage)
	}

	outDir := filepath.Join(t.TempDir(), "exported")
	code, out := runDefgen(t, freshDir, "-export", outDir)
	if code != 0 {
		t.Fatalf("defgen -export failed with %d:\n%s", code, out)
	}
	for _, name := range []string{tmLanguageFile, specJSONFile} {
		data, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read exported %s: %v", name, err)
		}
		if len(data) == 0 {
			t.Errorf("exported %s is empty", name)
		}
	}

	brokenDir := sourceTree(t)
	replace(t, brokenDir, "defs/reservedwords.txtpb", `name: "ALL"`, `name: "all_lower"`)
	brokenOut := filepath.Join(t.TempDir(), "broken")
	code, _ = runDefgen(t, brokenDir, "-export", brokenOut)
	if code != exitFailure {
		t.Errorf("defgen -export on invalid source returned %d, want %d", code, exitFailure)
	}
	if _, err := os.Stat(brokenOut); !os.IsNotExist(err) {
		t.Errorf("defgen -export created output directory on invalid source: err=%v", err)
	}
}
