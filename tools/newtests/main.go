// Command newtests lists the tests that a change adds: the top-level Test
// and Fuzz functions that the tree after the change has and the tree before
// the change does not, in each package.
//
// It reads the _test.go files of each directory of both trees. A file counts
// when the release build or the test-only build (the build tag osmiatest)
// of the host includes it. A Test function is a function of a file with no
// receiver, whose name is Test or starts with Test and a character that is
// not a lower-case letter, and whose one parameter is a *T, as go test finds
// it. A Fuzz function is the same with the name Fuzz and a *F. go test -run
// runs the seed corpus of a Fuzz function that it selects. A test is added
// when the same directory of the tree before the change had no test of the
// same name. So a test that a change renames,
// or moves to another directory, is added, and a test whose body changes is
// not.
//
// It walks each tree as the pattern ./... of go does: it skips each
// directory named testdata, and each directory whose name starts with "."
// or "_".
//
// It prints a line for each directory with an added test: the directory, as
// a path that starts with "./" (or "." for the root), a tab, and the names
// of the added tests of the directory, sorted and separated by "|". The
// lines are sorted. With no added test, it prints nothing. The exit code is
// 0 when the trees were read, and 2 when the check cannot run.
//
// Usage:
//
//	go run ./tools/newtests <base> [root]
//
// The base is the root of the repository before the change. The root is the
// repository directory after the change. It defaults to the current
// directory.
package main

import (
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const exitError = 2

// builds are the tags of the builds whose test files count.
var builds = [][]string{nil, {"osmiatest"}}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 || len(args) > 2 {
		return fail(stderr, errors.New("usage: newtests <base> [root]"))
	}
	root := "."
	if len(args) == 2 {
		root = args[1]
	}
	before, err := tests(args[0])
	if err != nil {
		return fail(stderr, fmt.Errorf("read the base %s: %w", args[0], err))
	}
	after, err := tests(root)
	if err != nil {
		return fail(stderr, fmt.Errorf("read %s: %w", root, err))
	}
	for _, dir := range slices.Sorted(maps.Keys(after)) {
		var added []string
		for _, name := range after[dir] {
			if !slices.Contains(before[dir], name) {
				added = append(added, name)
			}
		}
		if len(added) == 0 {
			continue
		}
		// go test reads a path that does not start with "./" as an import
		// path.
		if dir != "." {
			dir = "./" + dir
		}
		if _, err := fmt.Fprintf(stdout, "%s\t%s\n", dir, strings.Join(added, "|")); err != nil {
			return fail(stderr, err)
		}
	}
	return 0
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "newtests: %v\n", err)
	return exitError
}

// tests returns the names of the Test functions of each directory of the
// tree root, sorted, by the slash-separated path of the directory. The root
// itself is the directory ".". A directory with no Test function has no
// entry.
func tests(root string) (map[string][]string, error) {
	contexts := make([]build.Context, len(builds))
	for i, tags := range builds {
		contexts[i] = build.Default
		contexts[i].BuildTags = tags
	}
	found := map[string][]string{}
	err := fs.WalkDir(os.DirFS(root), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if p != "." && (name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		dir := filepath.Join(root, filepath.FromSlash(path.Dir(p)))
		if ok, err := inBuild(contexts, dir, name); err != nil || !ok {
			return err
		}
		names, err := testFuncs(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		rel := path.Dir(p)
		for _, n := range names {
			if !slices.Contains(found[rel], n) {
				found[rel] = append(found[rel], n)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, names := range found {
		slices.Sort(names)
	}
	return found, nil
}

// inBuild reports whether one of the contexts includes the file name of the
// directory dir.
func inBuild(contexts []build.Context, dir, name string) (bool, error) {
	for _, c := range contexts {
		ok, err := c.MatchFile(dir, name)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

// targets are the prefixes of the names of the tests, with the name of the
// type of the parameter of each.
var targets = []struct{ prefix, param string }{{"Test", "T"}, {"Fuzz", "F"}}

// testFuncs returns the names of the Test and Fuzz functions of the file.
func testFuncs(file string) ([]string, error) {
	f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Recv != nil {
			continue
		}
		for _, tg := range targets {
			if isTestName(fn.Name.Name, tg.prefix) && hasParam(fn, tg.param) {
				names = append(names, fn.Name.Name)
			}
		}
	}
	return names, nil
}

// isTestName reports whether name is the name of a test with the prefix:
// the prefix, or the prefix and a character that is not a lower-case letter.
func isTestName(name, prefix string) bool {
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return false
	}
	if rest == "" {
		return true
	}
	r, _ := utf8.DecodeRuneInString(rest)
	return !unicode.IsLower(r)
}

// hasParam reports whether fn has one parameter of the type *<param> or
// *x.<param>, and no result. go test does not know how the file names the
// package testing, and checks the same.
func hasParam(fn *ast.FuncDecl, param string) bool {
	params := fn.Type.Params.List
	if fn.Type.Results != nil && len(fn.Type.Results.List) > 0 || len(params) != 1 || len(params[0].Names) > 1 {
		return false
	}
	ptr, ok := params[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch x := ptr.X.(type) {
	case *ast.Ident:
		return x.Name == param
	case *ast.SelectorExpr:
		return x.Sel.Name == param
	}
	return false
}
