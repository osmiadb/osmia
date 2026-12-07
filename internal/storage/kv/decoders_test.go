package kv_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// decoderName matches the name of a function that decodes bytes: Decode,
// Parse, Unseal, and Unmarshal, with a capital or a small first letter, and
// the rest of the name.
var decoderName = regexp.MustCompile(`^([Dd]ecode|[Pp]arse|[Uu]nseal|[Uu]nmarshal)`)

// fuzzcheckAliases returns the local package identifiers bound to any
// .../fuzzcheck import in f.
func fuzzcheckAliases(f *ast.File) map[string]bool {
	aliases := map[string]bool{}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if path != "fuzzcheck" && !strings.HasSuffix(path, "/fuzzcheck") {
			continue
		}
		if imp.Name != nil {
			if imp.Name.Name != "_" && imp.Name.Name != "." {
				aliases[imp.Name.Name] = true
			}
			continue
		}
		aliases["fuzzcheck"] = true
	}
	return aliases
}

// refsIn returns every identifier and selector name referenced inside node.
func refsIn(node ast.Node) []string {
	var out []string
	ast.Inspect(node, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			out = append(out, x.Name)
		case *ast.SelectorExpr:
			out = append(out, x.Sel.Name)
		}
		return true
	})
	return out
}

// callsAllocGuard reports whether body calls <alias>.Alloc or
// <alias>.AllocPerByte for any fuzzcheck import alias.
func callsAllocGuard(body *ast.BlockStmt, aliases map[string]bool) bool {
	if len(aliases) == 0 {
		return false
	}
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := c.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		pkg, ok := sel.X.(*ast.Ident)
		if !ok || !aliases[pkg.Name] {
			return true
		}
		if sel.Sel.Name == "Alloc" || sel.Sel.Name == "AllocPerByte" {
			found = true
			return false
		}
		return true
	})
	return found
}

// unfuzzed returns the decoders of the package in dir that no allocation-
// guarded fuzz target of the package reaches, along with the total count of
// decoders in dir. A decoder is a package-level non-test function whose name
// matches decoderName. A Fuzz* target grants coverage only when its transitive
// test call graph calls fuzzcheck.Alloc or fuzzcheck.AllocPerByte.
func unfuzzed(dir string) ([]string, int, error) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, err
	}

	type testFunc struct {
		refs     []string
		hasAlloc bool
	}
	prodRefs := map[string][]string{}
	decoders := map[string]bool{}
	testFuncs := map[string]testFunc{}
	testVars := map[string][]string{}

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, 0, err
		}
		test := strings.HasSuffix(name, "_test.go")
		aliases := fuzzcheckAliases(f)
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Body == nil || d.Recv != nil {
					continue
				}
				if test {
					testFuncs[d.Name.Name] = testFunc{
						refs:     refsIn(d.Body),
						hasAlloc: callsAllocGuard(d.Body, aliases),
					}
				} else {
					prodRefs[d.Name.Name] = refsIn(d.Body)
					if decoderName.MatchString(d.Name.Name) {
						decoders[d.Name.Name] = true
					}
				}
			case *ast.GenDecl:
				if !test || d.Tok != token.VAR {
					continue
				}
				for _, s := range d.Specs {
					vs, ok := s.(*ast.ValueSpec)
					if !ok {
						continue
					}
					var vrefs []string
					for _, val := range vs.Values {
						vrefs = append(vrefs, refsIn(val)...)
					}
					for _, id := range vs.Names {
						testVars[id.Name] = append(testVars[id.Name], vrefs...)
					}
				}
			}
		}
	}

	fuzzed := map[string]bool{}
	for name := range testFuncs {
		if !strings.HasPrefix(name, "Fuzz") {
			continue
		}
		visitedFuncs := map[string]bool{name: true}
		visitedVars := map[string]bool{}
		queueFuncs := []string{name}
		queueVars := []string{}
		reached := map[string]bool{}
		guarded := false

		for len(queueFuncs) > 0 || len(queueVars) > 0 {
			var refs []string
			if len(queueFuncs) > 0 {
				cur := queueFuncs[0]
				queueFuncs = queueFuncs[1:]
				tf := testFuncs[cur]
				if tf.hasAlloc {
					guarded = true
				}
				refs = tf.refs
			} else {
				cur := queueVars[0]
				queueVars = queueVars[1:]
				refs = testVars[cur]
			}
			for _, r := range refs {
				reached[r] = true
				if _, ok := testFuncs[r]; ok && !visitedFuncs[r] {
					visitedFuncs[r] = true
					queueFuncs = append(queueFuncs, r)
				}
				if _, ok := testVars[r]; ok && !visitedVars[r] {
					visitedVars[r] = true
					queueVars = append(queueVars, r)
				}
			}
		}
		if !guarded {
			continue
		}
		for r := range reached {
			if _, ok := prodRefs[r]; ok {
				fuzzed[r] = true
			}
		}
	}

	for changed := true; changed; {
		changed = false
		for fn, refs := range prodRefs {
			if !fuzzed[fn] {
				continue
			}
			for _, r := range refs {
				if _, ok := prodRefs[r]; ok && !fuzzed[r] {
					fuzzed[r], changed = true, true
				}
			}
		}
	}

	var out []string
	for d := range decoders {
		if !fuzzed[d] {
			out = append(out, d)
		}
	}
	slices.Sort(out)
	return out, len(decoders), nil
}

// packageDirs walks root and returns every directory under root (including
// root itself) that contains at least one non-test .go file.
func packageDirs(root string) ([]string, error) {
	seen := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go") {
			seen[filepath.Dir(path)] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	dirs := make([]string, 0, len(seen))
	for dir := range seen {
		dirs = append(dirs, dir)
	}
	slices.Sort(dirs)
	return dirs, nil
}

// TestEachDecoderOfTheDiskHasAFuzzTarget checks that every persistent-format,
// WAL, keyspace, state-machine, and storage-engine decoder is reached by a
// fuzz target of its package that enforces bounded allocation through
// fuzzcheck.Alloc or fuzzcheck.AllocPerByte.
func TestEachDecoderOfTheDiskHasAFuzzTarget(t *testing.T) {
	roots := []string{
		filepath.Join("..", "..", "format"),
		filepath.Join("..", "..", "journal", "commitlog"),
		filepath.Join("internal"),
		filepath.Join("..", "internal"),
		filepath.Join("..", "statemachine"),
	}
	seen := map[string]bool{}
	var dirs []string
	for _, root := range roots {
		found, err := packageDirs(root)
		if err != nil {
			t.Fatal(err)
		}
		for _, dir := range found {
			clean := filepath.Clean(dir)
			if !seen[clean] {
				seen[clean] = true
				dirs = append(dirs, clean)
			}
		}
	}
	slices.Sort(dirs)

	decoders := 0
	for _, dir := range dirs {
		got, count, err := unfuzzed(dir)
		if err != nil {
			t.Fatal(err)
		}
		decoders += count
		if len(got) > 0 {
			t.Errorf("the decoders %q of %s have no allocation-guarded fuzz target", got, dir)
		}
	}
	if decoders < 100 {
		t.Errorf("found %d decoders across persistent format trees, want at least 100", decoders)
	}
}

// TestTheCheckOfTheDecodersFindsADecoderWithNoFuzzTarget verifies that the
// structural check catches unfuzzed decoders (including Unmarshal), catches
// decoders reached only by fuzz targets without fuzzcheck.Alloc*, and accepts
// decoders reached via helpers or decoder tables from allocation-guarded fuzz
// targets.
func TestTheCheckOfTheDecodersFindsADecoderWithNoFuzzTarget(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"a.go": `package a

func DecodeA(b []byte) int { return decodeInner(b) }
func decodeInner(b []byte) int { return len(b) }
func DecodeTable(b []byte) int { return len(b) }
func ParseB(s string) int { return len(s) }
func UnmarshalC(b []byte) int { return len(b) }
func DecodeUnguarded(b []byte) int { return len(b) }
`,
		"a_test.go": `package a

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

var tableDecoders = []func([]byte) int{DecodeTable}

func helperRun(t *testing.T, b []byte) {
	fuzzcheck.Alloc(t, len(b), func() {
		DecodeA(b)
		for _, fn := range tableDecoders {
			fn(b)
		}
	})
}

func FuzzDecodeA(f *testing.F) {
	f.Fuzz(func(t *testing.T, b []byte) { helperRun(t, b) })
}

func FuzzNoAllocGuard(f *testing.F) {
	f.Fuzz(func(t *testing.T, b []byte) { DecodeUnguarded(b) })
}
`,
	}
	for name, src := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, count, err := unfuzzed(dir)
	if err != nil {
		t.Fatal(err)
	}
	if count != 6 {
		t.Fatalf("decoder count = %d, want 6", count)
	}
	if want := []string{"DecodeUnguarded", "ParseB", "UnmarshalC"}; !slices.Equal(got, want) {
		t.Errorf("unfuzzed = %q, want %q", got, want)
	}
}
