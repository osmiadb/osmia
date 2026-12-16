//go:build osmiatest

package testport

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

// repoDir is the root of the repository, from the directory of the tests.
var repoDir = filepath.Join("..", "..", "..")

// snakeName matches a name in lower snake case.
var snakeName = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

// TestTheRegistryIsWellFormed checks the rules of each entry of the
// registry: a unique name in lower snake case, a port, and a description
// in English with no link, because the description goes to the output of
// programs. It also checks that no entry has a retired name.
func TestTheRegistryIsWellFormed(t *testing.T) {
	seen := map[string]bool{}
	idents := map[string]bool{}
	for i, e := range registry {
		if !snakeName.MatchString(e.Name) {
			t.Errorf("entry %d: the name %q is not in lower snake case", i+1, e.Name)
		}
		if seen[e.Name] {
			t.Errorf("entry %d: the name %q is not unique", i+1, e.Name)
		}
		seen[e.Name] = true
		if idents[e.GoIdent] {
			t.Errorf("entry %d: the identifier %s is not unique", i+1, e.GoIdent)
		}
		idents[e.GoIdent] = true
		if e.Kind.String() == "" {
			t.Errorf("entry %d: the name %q has the port %d, which is not a port", i+1, e.Name, e.Kind)
		}
		d := e.Description
		if d == "" {
			t.Errorf("entry %d: the name %q has no description", i+1, e.Name)
		}
		if strings.Contains(d, "](") {
			t.Errorf("entry %d: the description of %q has a Markdown link; a description goes to the output of programs, so it must not link to the specification", i+1, e.Name)
		}
		for _, r := range d {
			if r > 0x7e || r < 0x20 {
				t.Errorf("entry %d: the description of %q has the character %q; write it in English", i+1, e.Name, r)
				break
			}
		}
	}
	for _, name := range retired {
		if !snakeName.MatchString(name) {
			t.Errorf("the retired name %q is not in lower snake case", name)
		}
		if seen[name] {
			t.Errorf("the name %q is both in the registry and retired; give the entry another name, because an old test would turn it on with the meaning of the entry that had the name before", name)
		}
	}
	if len(slices.Compact(slices.Sorted(slices.Values(retired)))) != len(retired) {
		t.Errorf("the retired names are not unique: %q", retired)
	}
}

// TestEachConstantIsAnEntry checks that the constants of the names and the
// registry agree: each constant has an entry with its identifier and its
// value, and each entry has a constant.
func TestEachConstantIsAnEntry(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "names.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	consts := map[string]string{}
	for _, decl := range f.Decls {
		g, ok := decl.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			t.Errorf("names.go has a declaration that is not a constant; the release build must keep no list of the names")
			continue
		}
		for _, spec := range g.Specs {
			v := spec.(*ast.ValueSpec)
			for i, id := range v.Names {
				lit, ok := v.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Errorf("the constant %s is not a string literal", id.Name)
					continue
				}
				s, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				consts[id.Name] = s
			}
		}
	}
	for _, e := range registry {
		if got, ok := consts[e.GoIdent]; !ok {
			t.Errorf("the entry %q has the identifier %s, which names.go does not declare", e.Name, e.GoIdent)
		} else if got != e.Name {
			t.Errorf("the constant %s is %q, but its entry has the name %q", e.GoIdent, got, e.Name)
		}
		delete(consts, e.GoIdent)
	}
	for id := range consts {
		t.Errorf("the constant %s has no entry in the registry", id)
	}
}

// TestEachNameIsUsedByATest checks that the test code uses each name of the
// registry: that the name appears in quotes, or as the constant of the name,
// in a file of the test code. A name that no test uses checks nothing, so it
// does not stay in the registry. The test code is the files *_test.go and
// the Go files under test/. The files of this package are not counted,
// because they name every name without a test of what it does.
func TestEachNameIsUsedByATest(t *testing.T) {
	var code strings.Builder
	err := filepath.WalkDir(repoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(repoDir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			switch rel {
			case ".git", "internal/testkit/testport":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || !strings.HasSuffix(rel, "_test.go") && !strings.HasPrefix(rel, "test/") {
			return nil
		}
		b, err := os.ReadFile(p)
		code.Write(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	all := code.String()
	if !strings.Contains(all, `"serve_twice"`) {
		t.Fatal("the test code does not have the name serve_twice, which a conformance test uses; the walk of the test code is wrong")
	}
	usesConst := regexp.MustCompile(`\btestport\.([A-Z][A-Za-z0-9]*)\b`)
	used := map[string]bool{}
	for _, m := range usesConst.FindAllStringSubmatch(all, -1) {
		used[m[1]] = true
	}
	for _, e := range registry {
		if !strings.Contains(all, `"`+e.Name+`"`) && !used[e.GoIdent] {
			t.Errorf("no test uses the %s %q; add a test that uses it, or move it to the retired names", e.Kind, e.Name)
		}
	}
}
