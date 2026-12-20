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

	"google.golang.org/protobuf/reflect/protoreflect"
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

func TestDialectKeywordsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	if !slices.IsSorted(dialectSQLKeywords) {
		t.Errorf("dialectSQLKeywords is not sorted")
	}
	for i := 1; i < len(dialectSQLKeywords); i++ {
		if dialectSQLKeywords[i] == dialectSQLKeywords[i-1] {
			t.Errorf("dialectSQLKeywords contains duplicate %q", dialectSQLKeywords[i])
		}
	}
}

func TestTakeDialectKeywordsRejectsAWordThatIsNotAKeyword(t *testing.T) {
	t.Parallel()
	keywords := map[string]bool{"EMIT": true, "SELECT": true}
	got, err := takeDialectKeywords(keywords, []string{"EMIT"})
	if err != nil {
		t.Fatalf("takeDialectKeywords: %v", err)
	}
	if !slices.Equal(got, []string{"EMIT"}) || keywords["EMIT"] || !keywords["SELECT"] {
		t.Errorf("got %v and keywords %v, want [EMIT] and only SELECT left", got, keywords)
	}
	if _, err := takeDialectKeywords(map[string]bool{"SELECT": true}, []string{"EMITT"}); err == nil || !strings.Contains(err.Error(), "EMITT") {
		t.Errorf("takeDialectKeywords with an unknown word: err = %v, want an error that names EMITT", err)
	}
}

// grammarAlternatives returns the words or phrases of the first pattern of a
// repository item, with each \s+ written as one space.
func grammarAlternatives(t *testing.T, g *tmGrammar, key string) map[string]bool {
	t.Helper()
	item, ok := g.Repository[key]
	if !ok || len(item.Patterns) == 0 {
		t.Fatalf("repository[%q] is missing or empty", key)
	}
	m := item.Patterns[0].Match
	start, end := strings.Index(m, "(?:"), strings.LastIndex(m, ")")
	if start < 0 || end < start {
		t.Fatalf("repository[%q] has no alternation: %q", key, m)
	}
	out := map[string]bool{}
	for alt := range strings.SplitSeq(m[start+len("(?:"):end], "|") {
		out[strings.ReplaceAll(alt, `\s+`, " ")] = true
	}
	return out
}

func TestExportGrammarGivesTheDialectScopeOnlyToOsmiaWords(t *testing.T) {
	t.Parallel()
	var g tmGrammar
	if err := json.Unmarshal(exportRepoOutputs(t)[tmLanguageFile], &g); err != nil {
		t.Fatalf("unmarshal %s: %v", tmLanguageFile, err)
	}
	if name := g.Repository["dialect_keywords"].Patterns[0].Name; name != "keyword.other.osmia.sql" {
		t.Errorf("dialect_keywords scope = %q, want keyword.other.osmia.sql", name)
	}
	dialect := grammarAlternatives(t, &g, "dialect_keywords")
	phrases := grammarAlternatives(t, &g, "dialect_phrases")
	plain := grammarAlternatives(t, &g, "keywords")
	for _, w := range dialectSQLKeywords {
		if !dialect[w] {
			t.Errorf("%s does not have the dialect scope", w)
		}
		if plain[w] {
			t.Errorf("%s is also a plain keyword", w)
		}
	}
	for _, p := range []string{"PRIMARY KEY", "ON CONFLICT", "DO NOTHING", "DO UPDATE"} {
		if phrases[p] {
			t.Errorf("the standard clause %q has the dialect scope", p)
		}
		for w := range strings.SplitSeq(p, " ") {
			if !plain[w] {
				t.Errorf("%s of the standard clause %q is not a plain keyword", w, p)
			}
		}
	}
}

func TestExportSpecJSONIncludesTheEnumsOfTheLists(t *testing.T) {
	t.Parallel()
	var spec specExport
	if err := json.Unmarshal(exportRepoOutputs(t)[specJSONFile], &spec); err != nil {
		t.Fatalf("unmarshal %s: %v", specJSONFile, err)
	}
	lists, err := readLists(os.DirFS(repoDir), func() (*protoregistry.Files, error) {
		return repoSchemas, nil
	})
	if err != nil {
		t.Fatalf("readLists: %v", err)
	}
	values := map[string]map[string]enumValueExport{}
	for _, e := range spec.Enums {
		if !strings.HasPrefix(e.FullName, "osmia.defs.v1.") {
			t.Errorf("the enum %s is not an enum of the lists", e.FullName)
		}
		values[e.FullName] = map[string]enumValueExport{}
		for _, v := range e.Values {
			if v.Number == 0 || v.Text == "" {
				t.Errorf("the value %s of %s has the number %d and the text %q, want a value with a text that is not the zero value", v.Name, e.FullName, v.Number, v.Text)
			}
			values[e.FullName][v.Name] = v
		}
	}

	// An enum whose schema says that the comment is the text of the tables
	// has the text and the description that defgen reads from the comment.
	r := lists["defs/reasons.txtpb"].(*reasons)
	argRules := lists["defs/sqltypes.txtpb"].(*sqlTypeList).patterns.argRules
	want := r.enumTexts()
	want = append(want, argRules...)
	for _, w := range want {
		got, ok := values[string(w.enum)][w.name]
		if !ok {
			t.Errorf("%s.%s is missing from %s", w.enum, w.name, specJSONFile)
			continue
		}
		if got.Text != w.text || got.Description != strings.Join(w.doc, "\n") {
			t.Errorf("%s.%s = (%q, %q), want (%q, %q)", w.enum, w.name, got.Text, got.Description, w.text, strings.Join(w.doc, "\n"))
		}
	}

	// Any other enum has the short name as the text, and the whole comment as
	// the description.
	d, err := repoSchemas.FindDescriptorByName("osmia.defs.v1.MetricType")
	if err != nil {
		t.Fatalf("find MetricType: %v", err)
	}
	ed := d.(protoreflect.EnumDescriptor)
	for _, v := range enumValues(ed) {
		got := values[string(ed.FullName())][string(v.Name())]
		if got.Text != shortName(v) || got.Description != descriptorComment(ed.ParentFile(), v) {
			t.Errorf("%s = (%q, %q), want (%q, %q)", v.FullName(), got.Text, got.Description, shortName(v), descriptorComment(ed.ParentFile(), v))
		}
	}
}

func TestExportListEnumRejectsAValueWithoutText(t *testing.T) {
	t.Parallel()
	d, err := repoSchemas.FindDescriptorByName("osmia.defs.v1.Retry")
	if err != nil {
		t.Fatalf("find Retry: %v", err)
	}
	texts := map[string]*enumText{"RETRY_ALWAYS": {name: "RETRY_ALWAYS", text: "Retries automatically"}}
	if _, err := exportListEnum(d.(protoreflect.EnumDescriptor), texts); err == nil || !strings.Contains(err.Error(), "has no text") {
		t.Errorf("exportListEnum with a missing text: err = %v, want an error that says a value has no text", err)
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
	for _, key := range []string{"types", "functions", "dialect_keywords", "keywords"} {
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
	reasonsMap, ok := spec.Lists["reasons"].(map[string]any)
	if !ok {
		t.Fatalf("lists.reasons = %T, want map[string]any", spec.Lists["reasons"])
	}
	if gotOther, _ := reasonsMap["other_code_fallback"].(string); gotOther != otherCodeFallback {
		t.Errorf("lists.reasons.other_code_fallback = %q, want %q", gotOther, otherCodeFallback)
	}
	fbs, _ := reasonsMap["code_fallbacks"].([]any)
	if len(fbs) != len(codeFallbacks) {
		t.Errorf("len(lists.reasons.code_fallbacks) = %d, want %d", len(fbs), len(codeFallbacks))
	}

	if spec.API.Package != "osmia.v1" {
		t.Errorf("api.package = %q, want %q", spec.API.Package, "osmia.v1")
	}
	if slices.ContainsFunc(spec.API.Services, func(s serviceExport) bool { return s.Name == "TestService" }) {
		t.Errorf("%s exported TestService", specJSONFile)
	}
	stmtsMap, ok := spec.Lists["statements"].(map[string]any)
	if !ok {
		t.Fatalf("lists.statements = %T, want map[string]any", spec.Lists["statements"])
	}
	classRPCs := map[string]map[string]bool{}
	for _, rawClass := range stmtsMap["classes"].([]any) {
		cls := rawClass.(map[string]any)
		rpcs := map[string]bool{}
		if rawRPCs, ok := cls["rpcs"].([]any); ok {
			for _, r := range rawRPCs {
				rpcs[r.(string)] = true
			}
		}
		classRPCs[cls["name"].(string)] = rpcs
	}
	for _, rawStmt := range stmtsMap["statements"].([]any) {
		st := rawStmt.(map[string]any)
		name := st["name"].(string)
		class := st["class"].(string)
		res, _ := st["result"].(map[string]any)
		if _, hasLegacy := res["count"]; hasLegacy {
			t.Errorf("statement %q exported legacy result.count", name)
		}
		if cc, _ := res["control_count"].(string); cc != "" && name != "DROP OUTBOX" {
			t.Errorf("statement %q exported control_count %q; only DROP OUTBOX may set it", name, cc)
		} else if name == "DROP OUTBOX" && cc == "" {
			t.Errorf("DROP OUTBOX is missing control_count in %s", specJSONFile)
		}
		sendsStep := classRPCs[class]["RPC_EXECUTE_TX"] || classRPCs[class]["RPC_TRANSACTION"]
		if mc, _ := res["matched_count"].(string); mc != "" && !sendsStep {
			t.Errorf("statement %q in class %q exported matched_count without StepResult RPC", name, class)
		}
		if ch, _ := res["changed_count"].(string); ch != "" && !sendsStep {
			t.Errorf("statement %q in class %q exported changed_count without StepResult RPC", name, class)
		}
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

	stepIdx := slices.IndexFunc(spec.API.Messages, func(m messageExport) bool { return m.Name == "SqlStep" })
	if stepIdx < 0 {
		t.Fatalf("SqlStep is missing from api.messages")
	}
	stepMsg := spec.API.Messages[stepIdx]
	if len(stepMsg.Messages) != 0 {
		t.Errorf("SqlStep.messages = %v, want synthetic map entry omitted", stepMsg.Messages)
	}
	pIdx := slices.IndexFunc(stepMsg.Fields, func(f fieldExport) bool { return f.Name == "params" })
	if pIdx < 0 || stepMsg.Fields[pIdx].Type != "map<string, Value>" {
		t.Errorf("SqlStep.params = %+v, want type map<string, Value>", stepMsg.Fields)
	}
	valueIdx := slices.IndexFunc(spec.API.Messages, func(m messageExport) bool { return m.Name == "Value" })
	if valueIdx < 0 {
		t.Fatalf("Value is missing from api.messages")
	}
	if oneofs := spec.API.Messages[valueIdx].Oneofs; len(oneofs) != 1 || oneofs[0].Name != "kind" {
		t.Errorf("Value.oneofs = %+v, want [kind]", oneofs)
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
