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

	"github.com/osmiadb/osmia/internal/version"
	"github.com/osmiadb/osmia/tools/defgen/internal/emitspec"
	"github.com/osmiadb/osmia/tools/defgen/internal/emittm"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func exportRepoOutputs(t *testing.T) outputs {
	t.Helper()
	_, got, err := emitBundle(os.DirFS(repoDir), repoSchemas, version.String())
	if err != nil {
		t.Fatalf("emitBundle failed: %v", err)
	}
	return got
}

// grammarAlternatives returns the words or phrases of the first pattern of a
// repository item, with each \s+ written as one space.
func grammarAlternatives(t *testing.T, g *emittm.Grammar, key string) map[string]bool {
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
	var g emittm.Grammar
	if err := json.Unmarshal(exportRepoOutputs(t)[emittm.FileName], &g); err != nil {
		t.Fatalf("unmarshal %s: %v", emittm.FileName, err)
	}
	if name := g.Repository["dialect_keywords"].Patterns[0].Name; name != "keyword.other.osmia.sql" {
		t.Errorf("dialect_keywords scope = %q, want keyword.other.osmia.sql", name)
	}
	dialect := grammarAlternatives(t, &g, "dialect_keywords")
	phrases := grammarAlternatives(t, &g, "dialect_phrases")
	plain := grammarAlternatives(t, &g, "keywords")
	if len(dialect) == 0 {
		t.Error("dialect_keywords is empty")
	}
	for w := range dialect {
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
	var spec emitspec.SpecExport
	if err := json.Unmarshal(exportRepoOutputs(t)[emitspec.FileName], &spec); err != nil {
		t.Fatalf("unmarshal %s: %v", emitspec.FileName, err)
	}
	bundle, err := model.Load(os.DirFS(repoDir), repoSchemas)
	if err != nil {
		t.Fatalf("model.Load: %v", err)
	}
	values := map[string]map[string]emitspec.EnumValueExport{}
	for _, e := range spec.Enums {
		if !strings.HasPrefix(e.FullName, "osmia.defs.v1.") {
			t.Errorf("the enum %s is not an enum of the lists", e.FullName)
		}
		values[e.FullName] = map[string]emitspec.EnumValueExport{}
		for _, v := range e.Values {
			if v.Number == 0 || v.Text == "" {
				t.Errorf("the value %s of %s has the number %d and the text %q, want a value with a text that is not the zero value", v.Name, e.FullName, v.Number, v.Text)
			}
			values[e.FullName][v.Name] = v
		}
	}

	reasons, ok := bundle.Reasons()
	if !ok {
		t.Fatal("bundle missing reasons list")
	}
	sqlTypes, ok := bundle.SQLTypes()
	if !ok {
		t.Fatal("bundle missing sqltypes list")
	}
	want := reasons.RetryEnumTexts()
	want = append(want, sqlTypes.Patterns().ArgRules()...)
	for _, w := range want {
		got, ok := values[string(w.Enum())][w.Name()]
		if !ok {
			t.Errorf("%s.%s is missing from %s", w.Enum(), w.Name(), emitspec.FileName)
			continue
		}
		if got.Text != w.Text() || got.Description != strings.Join(w.Doc(), "\n") {
			t.Errorf("%s.%s = (%q, %q), want (%q, %q)", w.Enum(), w.Name(), got.Text, got.Description, w.Text(), strings.Join(w.Doc(), "\n"))
		}
	}

	d, err := repoSchemas.FindDescriptorByName("osmia.defs.v1.MetricType")
	if err != nil {
		t.Fatalf("find MetricType: %v", err)
	}
	ed := d.(protoreflect.EnumDescriptor)
	for _, v := range model.EnumValues(ed) {
		got := values[string(ed.FullName())][string(v.Name())]
		if got.Text != model.ShortName(v) || got.Description != emitspec.DescriptorComment(ed.ParentFile(), v) {
			t.Errorf("%s = (%q, %q), want (%q, %q)", v.FullName(), got.Text, got.Description, model.ShortName(v), emitspec.DescriptorComment(ed.ParentFile(), v))
		}
	}
}

func TestExportListEnumRejectsAValueWithoutText(t *testing.T) {
	t.Parallel()
	d, err := repoSchemas.FindDescriptorByName("osmia.defs.v1.Retry")
	if err != nil {
		t.Fatalf("find Retry: %v", err)
	}
	texts := map[string]model.EnumText{"RETRY_ALWAYS": {}}
	if _, err := emitspec.ExportListEnum(d.(protoreflect.EnumDescriptor), texts); err == nil || !strings.Contains(err.Error(), "has no text") {
		t.Errorf("ExportListEnum with a missing text: err = %v, want an error that says a value has no text", err)
	}
}

func TestExportTextMateGrammarCoversParserAndDefs(t *testing.T) {
	t.Parallel()
	exported := exportRepoOutputs(t)
	raw, ok := exported[emittm.FileName]
	if !ok {
		t.Fatalf("missing %s in exported outputs", emittm.FileName)
	}

	var g emittm.Grammar
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal %s: %v", emittm.FileName, err)
	}
	if g.ScopeName != "source.osmia-sql" {
		t.Errorf("scopeName = %q, want %q", g.ScopeName, "source.osmia-sql")
	}

	lookarounds := strings.NewReplacer(
		`(?<!\.)`, ``,
		`(?=\s*\()`, ``,
		`(?=\s*\[)`, ``,
	)
	var checkPatterns func(ps []emittm.Pattern)
	checkPatterns = func(ps []emittm.Pattern) {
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
				if !model.IsReservedWord(w) {
					return true
				}
			}
			for _, w := range parts {
				if !coveredWords[w] {
					t.Errorf("%s: SQL word %q in parser is missing from %s", e.Name(), w, emittm.FileName)
				}
			}
			return true
		})
	}

	bundle, err := model.Load(os.DirFS(repoDir), repoSchemas)
	if err != nil {
		t.Fatalf("model.Load: %v", err)
	}
	reservedWords, ok := bundle.ReservedWords()
	if !ok {
		t.Fatal("bundle missing reservedwords list")
	}
	for _, w := range reservedWords.Words() {
		if !coveredWords[w] {
			t.Errorf("reserved word %q is missing from %s", w, emittm.FileName)
		}
	}
	functions, ok := bundle.Functions()
	if !ok {
		t.Fatal("bundle missing functions list")
	}
	for _, fn := range functions.Functions() {
		if !coveredWords[strings.ToUpper(fn.Name())] {
			t.Errorf("function %q is missing from %s", fn.Name(), emittm.FileName)
		}
	}
	sqlTypes, ok := bundle.SQLTypes()
	if !ok {
		t.Fatal("bundle missing sqltypes list")
	}
	for _, typ := range sqlTypes.Types() {
		if !coveredWords[strings.ToUpper(typ.Name())] {
			t.Errorf("SQL type %q is missing from %s", typ.Name(), emittm.FileName)
		}
	}
	systemViews, ok := bundle.SystemViews()
	if !ok {
		t.Fatal("bundle missing systemviews list")
	}
	viewsMatch := g.Repository["system_views"].Patterns[0].Match
	for _, v := range systemViews.Views() {
		if !strings.Contains(viewsMatch, regexp.QuoteMeta(v.Name())) {
			t.Errorf("system view %q is missing from system_views pattern", v.Name())
		}
	}
}

func grammarCoveredUpperWords(t *testing.T, g *emittm.Grammar) map[string]bool {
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

	files, _ := schemasOf(t, dir)
	_, got, err := emitBundle(os.DirFS(dir), files, version.String())
	if err != nil {
		t.Fatalf("emitBundle: %v", err)
	}
	raw := got[emitspec.FileName]
	if bytes.Contains(raw, []byte("OLD_RESERVED_WORD")) || bytes.Contains(raw, []byte(`"retired"`)) {
		t.Errorf("%s contains retired entries", emitspec.FileName)
	}

	var spec emitspec.SpecExport
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal %s: %v", emitspec.FileName, err)
	}
	wantLists := []string{
		"authfailures", "cli", "events", "functions", "keys",
		"metrics", "operators", "reasons", "reservedwords",
		"serverexitcodes", "serverflags", "sqltypes", "statements",
		"storagefixed", "systemviews",
	}
	for _, name := range wantLists {
		if _, ok := spec.Lists[name]; !ok {
			t.Errorf("%s is missing list %q", emitspec.FileName, name)
		}
	}
	if spec.SchemaVersion != emitspec.SchemaVersion {
		t.Errorf("schema_version = %d, want %d", spec.SchemaVersion, emitspec.SchemaVersion)
	}
	if spec.Version != version.String() {
		t.Errorf("version = %q, want %q", spec.Version, version.String())
	}
	reasonsMap, ok := spec.Lists["reasons"].(map[string]any)
	if !ok {
		t.Fatalf("lists.reasons = %T, want map[string]any", spec.Lists["reasons"])
	}
	if gotOther, _ := reasonsMap["other_code_fallback"].(string); gotOther != "RETRY_NEVER" {
		t.Errorf("lists.reasons.other_code_fallback = %q, want RETRY_NEVER", gotOther)
	}
	bundle, err := model.Load(os.DirFS(dir), files)
	if err != nil {
		t.Fatalf("model.Load: %v", err)
	}
	reasons, ok := bundle.Reasons()
	if !ok {
		t.Fatal("bundle missing reasons list")
	}
	wantPairs := []struct{ code, retry string }{
		{"ABORTED", "RETRY_ALWAYS"},
		{"UNAVAILABLE", "RETRY_SAFE_OR_IDEMPOTENT"},
		{"UNKNOWN", "RETRY_IF_IDEMPOTENCY_KEY"},
		{"DEADLINE_EXCEEDED", "RETRY_IF_IDEMPOTENCY_KEY"},
	}
	fbs, _ := reasonsMap["code_fallbacks"].([]any)
	wantFallbacks := reasons.Fallbacks()
	if len(fbs) != len(wantFallbacks) || len(fbs) != len(wantPairs) {
		t.Errorf("len(lists.reasons.code_fallbacks) = %d, model = %d, want %d", len(fbs), len(wantFallbacks), len(wantPairs))
	} else {
		for i, rawFB := range fbs {
			fb, _ := rawFB.(map[string]any)
			if fb["code"] != wantFallbacks[i].Code() || fb["retry"] != wantFallbacks[i].Retry().Name() {
				t.Errorf("lists.reasons.code_fallbacks[%d] = %v, want (%s, %s)", i, fb, wantFallbacks[i].Code(), wantFallbacks[i].Retry().Name())
			}
			if fb["code"] != wantPairs[i].code || fb["retry"] != wantPairs[i].retry {
				t.Errorf("lists.reasons.code_fallbacks[%d] = %v, want (%s, %s)", i, fb, wantPairs[i].code, wantPairs[i].retry)
			}
		}
	}

	if spec.API.Package != "osmia.v1" {
		t.Errorf("api.package = %q, want %q", spec.API.Package, "osmia.v1")
	}
	if slices.ContainsFunc(spec.API.Services, func(s emitspec.ServiceExport) bool { return s.Name == "TestService" }) {
		t.Errorf("%s exported TestService", emitspec.FileName)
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
			t.Errorf("DROP OUTBOX is missing control_count in %s", emitspec.FileName)
		}
		sendsStep := classRPCs[class]["RPC_EXECUTE_TX"] || classRPCs[class]["RPC_TRANSACTION"]
		if mc, _ := res["matched_count"].(string); mc != "" && !sendsStep {
			t.Errorf("statement %q in class %q exported matched_count without StepResult RPC", name, class)
		}
		if ch, _ := res["changed_count"].(string); ch != "" && !sendsStep {
			t.Errorf("statement %q in class %q exported changed_count without StepResult RPC", name, class)
		}
	}
	svcIdx := slices.IndexFunc(spec.API.Services, func(s emitspec.ServiceExport) bool { return s.Name == "DatabaseService" })
	if svcIdx < 0 {
		t.Fatalf("DatabaseService is missing from %s", emitspec.FileName)
	}
	dbSvc := spec.API.Services[svcIdx]
	qIdx := slices.IndexFunc(dbSvc.Methods, func(m emitspec.MethodExport) bool { return m.Name == "Query" })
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

	stepIdx := slices.IndexFunc(spec.API.Messages, func(m emitspec.MessageExport) bool { return m.Name == "SqlStep" })
	if stepIdx < 0 {
		t.Fatalf("SqlStep is missing from api.messages")
	}
	stepMsg := spec.API.Messages[stepIdx]
	if len(stepMsg.Messages) != 0 {
		t.Errorf("SqlStep.messages = %v, want synthetic map entry omitted", stepMsg.Messages)
	}
	pIdx := slices.IndexFunc(stepMsg.Fields, func(f emitspec.FieldExport) bool { return f.Name == "params" })
	if pIdx < 0 || stepMsg.Fields[pIdx].Type != "map<string, Value>" {
		t.Errorf("SqlStep.params = %+v, want type map<string, Value>", stepMsg.Fields)
	}
	valueIdx := slices.IndexFunc(spec.API.Messages, func(m emitspec.MessageExport) bool { return m.Name == "Value" })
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
	for _, args := range [][]string{
		{"-version", "1.2.3"},
		{"-version", "0.0.0"},
		{"-version", ""},
		{"-check", "-version", "1.2.3"},
		{"-export", "", "-version", "1.2.3"},
	} {
		usageOut.Reset()
		if code := run(args, &usageOut); code != exitUsage || !strings.Contains(usageOut.String(), "-version requires -export") {
			t.Errorf("run(%v) = (%d, %q), want (%d, mentioning -version requires -export)", args, code, usageOut.String(), exitUsage)
		}
	}
	for _, bad := range []string{"", "v1.2.3", "01.2.3", "1.02.3", "1.2.03", "1.2", "1.2.3.4", "1.2.3-rc.1", "1.2.3+meta", "1.a.3", " 1.2.3", "1.2.3 "} {
		badOutDir := filepath.Join(t.TempDir(), "badver")
		usageOut.Reset()
		if code := run([]string{"-export", badOutDir, "-version", bad}, &usageOut); code != exitUsage || !strings.Contains(usageOut.String(), "invalid -version") {
			t.Errorf("run(-export -version %q) = (%d, %q), want (%d, mentioning invalid -version)", bad, code, usageOut.String(), exitUsage)
		}
		if _, err := os.Stat(badOutDir); !os.IsNotExist(err) {
			t.Errorf("run(-export -version %q) created output dir: err=%v", bad, err)
		}
	}

	outDir := filepath.Join(t.TempDir(), "exported")
	code, out := runDefgen(t, freshDir, "-export", outDir)
	if code != 0 {
		t.Fatalf("defgen -export failed with %d:\n%s", code, out)
	}
	for _, name := range []string{emittm.FileName, emitspec.FileName} {
		data, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read exported %s: %v", name, err)
		}
		if len(data) == 0 {
			t.Errorf("exported %s is empty", name)
		}
	}
	var defaultSpec emitspec.SpecExport
	defaultRaw, err := os.ReadFile(filepath.Join(outDir, emitspec.FileName))
	if err != nil {
		t.Fatalf("read default %s: %v", emitspec.FileName, err)
	}
	if err := json.Unmarshal(defaultRaw, &defaultSpec); err != nil {
		t.Fatalf("unmarshal default %s: %v", emitspec.FileName, err)
	}
	if defaultSpec.SchemaVersion != emitspec.SchemaVersion || defaultSpec.Version != version.String() {
		t.Errorf("default export header = (schema_version=%d, version=%q), want (%d, %q)", defaultSpec.SchemaVersion, defaultSpec.Version, emitspec.SchemaVersion, version.String())
	}

	verDir1 := filepath.Join(t.TempDir(), "ver1")
	verDir2 := filepath.Join(t.TempDir(), "ver2")
	for _, d := range []string{verDir1, verDir2} {
		code, out = runDefgen(t, freshDir, "-export", d, "-version", "1.2.3")
		if code != 0 {
			t.Fatalf("defgen -export -version 1.2.3 failed with %d:\n%s", code, out)
		}
	}
	verRaw1, err := os.ReadFile(filepath.Join(verDir1, emitspec.FileName))
	if err != nil {
		t.Fatalf("read ver1 %s: %v", emitspec.FileName, err)
	}
	verRaw2, err := os.ReadFile(filepath.Join(verDir2, emitspec.FileName))
	if err != nil {
		t.Fatalf("read ver2 %s: %v", emitspec.FileName, err)
	}
	if !bytes.Equal(verRaw1, verRaw2) {
		t.Errorf("versioned %s output is not byte-identical across runs", emitspec.FileName)
	}
	var verSpec emitspec.SpecExport
	if err := json.Unmarshal(verRaw1, &verSpec); err != nil {
		t.Fatalf("unmarshal versioned %s: %v", emitspec.FileName, err)
	}
	if verSpec.SchemaVersion != emitspec.SchemaVersion || verSpec.Version != "1.2.3" {
		t.Errorf("versioned export header = (schema_version=%d, version=%q), want (%d, %q)", verSpec.SchemaVersion, verSpec.Version, emitspec.SchemaVersion, "1.2.3")
	}
	for _, valid := range []string{"0.0.0", "0.1.0", "2.10.30"} {
		if !isCanonicalSemVer(valid) {
			t.Errorf("isCanonicalSemVer(%q) = false, want true", valid)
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

func TestExportSpecJSONOmitsSDKContractPackage(t *testing.T) {
	t.Parallel()
	raw := exportRepoOutputs(t)[emitspec.FileName]
	if bytes.Contains(raw, []byte("osmia.sdkcontract.v1")) || bytes.Contains(raw, []byte("SurrogateControlService")) {
		t.Errorf("%s must not contain osmia.sdkcontract.v1 or SurrogateControlService", emitspec.FileName)
	}
}
