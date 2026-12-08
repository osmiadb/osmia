// Command archcheck checks the direction of the dependencies between the
// packages under internal/. The design document holds the rule: a table of
// layers in the section ディレクトリ構成 of docs/design/architecture.ja.md.
// archcheck reads the table from the document, so the rule is written in one
// place.
//
// A row of the table has a layer, the packages of the layer, the
// responsibility of the packages, and a limit of the packages. The
// responsibility and the limit can be empty. A layer is a number, or テスト.
// A package uses only the packages of a layer with a larger number. A package
// of a responsibility does not use a package of another responsibility. A
// package under a package of the table, such as journal/wal, belongs to the
// layer of that package, and the packages under one package of the table may
// use each other. The table can also name a package under another package of
// the table, such as queryprocessor/txn, or a package under a directory that
// only groups packages, such as environment/clock: a package then belongs to
// the package of the table with the longest path that holds it. Only test
// files use a package of the layer テスト. Every package under internal/
// belongs to a layer.
//
// A limit is one of two kinds. 使う側： names the packages of the table that
// may use the packages of the row: only those packages, the packages under
// them, and the packages of the row use them. 使わない： names the packages of
// the table that the packages of the row do not use, and the packages under
// them; 責務のパッケージ among them stands for every package with a
// responsibility.
//
// archcheck lists the dependencies with go list -deps, without the test files,
// for the release build and for the test-only build. Run it from the root of
// the repository:
//
//	go run ./tools/archcheck
//
// The exit code is 0 when every dependency follows the table, 3 when
// archcheck reports a dependency or a package, and 1 when it cannot check.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// module is the path of the module whose internal/ archcheck checks.
const module = "github.com/osmiadb/osmia"

// prefix starts the import path of each package under internal/.
const prefix = module + "/internal/"

// testLayer is the name of the layer of the packages that only test files
// use.
const testLayer = "テスト"

// heading is the heading of the section that holds the table, and header is
// the header row of the table.
const (
	heading = "### ディレクトリ構成"
	header  = "| 層 | パッケージ | 責務 | 制限 |"
)

// The prefixes of the two kinds of limit, and the word that stands for every
// package with a responsibility in a limit of the kind 使わない.
const (
	usersPrefix      = "使う側："
	avoidPrefix      = "使わない："
	responsibilities = "責務のパッケージ"
)

// tags are the build tags of the builds that archcheck checks: the release
// build and the test-only build.
var tags = []string{"", "osmiatest"}

func main() {
	doc := flag.String("doc", "docs/design/architecture.ja.md", "the design document that holds the table of layers")
	flag.Parse()
	code, err := run(*doc, os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "archcheck: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

// run checks the packages of the module against the table in the document
// doc. It writes each finding to w, and returns the exit code.
func run(doc string, w io.Writer) (int, error) {
	src, err := os.ReadFile(doc)
	if err != nil {
		return 0, err
	}
	layers, err := parseLayers(src)
	if err != nil {
		return 0, fmt.Errorf("read the table of layers in %s: %w", doc, err)
	}
	var findings []string
	for _, tag := range tags {
		pkgs, err := list(tag)
		if err != nil {
			return 0, err
		}
		for _, f := range check(layers, pkgs) {
			if tag != "" {
				f += " (build tag " + tag + ")"
			}
			if !slices.Contains(findings, f) {
				findings = append(findings, f)
			}
		}
	}
	for _, f := range findings {
		if _, err := fmt.Fprintln(w, f); err != nil {
			return 0, err
		}
	}
	if len(findings) > 0 {
		return 3, nil
	}
	return 0, nil
}

// Layer is the layer of a package. A larger Rank is a lower layer. Test is
// true for the layer of the packages that only test files use.
// Responsibility is the responsibility of the package, or empty when the
// package belongs to none.
//
// Users, when it is not nil, are the packages of the table that may use the
// package, with the packages under them. Avoid are the packages of the table
// that the package does not use, with the packages under them, and
// AvoidResponsibilities is true when the package uses no package with a
// responsibility.
type Layer struct {
	Rank                  int
	Test                  bool
	Responsibility        string
	Users                 []string
	Avoid                 []string
	AvoidResponsibilities bool
}

// codeSpan matches a code span of a cell.
var codeSpan = regexp.MustCompile("`([^`]+)`")

// parseLayers reads the table of layers in the section of the heading. It
// returns the layer of each package of the table, by the path of the package
// under internal/.
func parseLayers(src []byte) (map[string]Layer, error) {
	layers := map[string]Layer{}
	sc := bufio.NewScanner(bytes.NewReader(src))
	section, table := false, false
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(line, "#"):
			if table {
				return layers, nil
			}
			section = line == heading
		case section && !table && line == header:
			table = true
		case table && strings.HasPrefix(line, "| ---"):
		case table && strings.HasPrefix(line, "|"):
			cells := strings.Split(strings.Trim(line, "|"), "|")
			if len(cells) != 4 {
				return nil, fmt.Errorf("the row %q has %d cells, want 4", line, len(cells))
			}
			layer, err := parseLayer(strings.TrimSpace(cells[0]))
			if err != nil {
				return nil, err
			}
			layer.Responsibility = strings.TrimSpace(cells[2])
			if layer.Test && layer.Responsibility != "" {
				return nil, fmt.Errorf("the row %q gives a responsibility to the layer %s", line, testLayer)
			}
			if err := parseLimit(strings.TrimSpace(cells[3]), &layer); err != nil {
				return nil, fmt.Errorf("the row %q: %w", line, err)
			}
			names := codeSpans(cells[1])
			if len(names) == 0 {
				return nil, fmt.Errorf("the row %q names no package", line)
			}
			for _, name := range names {
				if _, ok := layers[name]; ok {
					return nil, fmt.Errorf("the package %s is in two rows", name)
				}
				layers[name] = layer
			}
		case table:
			return layers, nil
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(layers) == 0 {
		return nil, fmt.Errorf("the section %q has no table with the header %q", heading, header)
	}
	return layers, nil
}

// parseLayer parses the cell of a layer.
func parseLayer(cell string) (Layer, error) {
	if cell == testLayer {
		return Layer{Test: true}, nil
	}
	n, err := strconv.Atoi(cell)
	if err != nil || n < 1 {
		return Layer{}, fmt.Errorf("the layer %q is not %s or a number from 1", cell, testLayer)
	}
	return Layer{Rank: n}, nil
}

// parseLimit parses the cell of a limit into layer.
func parseLimit(cell string, layer *Layer) error {
	if cell == "" {
		return nil
	}
	if rest, ok := strings.CutPrefix(cell, usersPrefix); ok {
		layer.Users = codeSpans(rest)
		if len(layer.Users) == 0 {
			return fmt.Errorf("the limit %q names no package", cell)
		}
		return nil
	}
	if rest, ok := strings.CutPrefix(cell, avoidPrefix); ok {
		layer.AvoidResponsibilities = strings.Contains(codeSpan.ReplaceAllString(rest, ""), responsibilities)
		layer.Avoid = codeSpans(rest)
		if len(layer.Avoid) == 0 && !layer.AvoidResponsibilities {
			return fmt.Errorf("the limit %q names no package", cell)
		}
		return nil
	}
	return fmt.Errorf("the limit %q starts with neither %s nor %s", cell, usersPrefix, avoidPrefix)
}

// codeSpans returns the text of each code span of s.
func codeSpans(s string) []string {
	var spans []string
	for _, m := range codeSpan.FindAllStringSubmatch(s, -1) {
		spans = append(spans, m[1])
	}
	return spans
}

// under reports whether the package with the path path under internal/ is
// one of the packages of paths, or under one of them.
func under(path string, paths []string) bool {
	for _, p := range paths {
		if path == p || strings.HasPrefix(path, p+"/") {
			return true
		}
	}
	return false
}

// Package is a package of the module, with the packages that its files and
// test files import.
type Package struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

// list returns the packages of the module, and the packages that they
// depend on, with the build tag tag.
func list(tag string) ([]Package, error) {
	cmd := exec.Command("go", "list", "-deps", "-json=ImportPath,Imports,TestImports,XTestImports", "-tags", tag, "./...")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list -tags %q: %w: %s", tag, err, stderr.String())
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p Package
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs, nil
		} else if err != nil {
			return nil, fmt.Errorf("read the output of go list: %w", err)
		}
		pkgs = append(pkgs, p)
	}
}

// check returns a finding for each package under internal/ that has no layer,
// for each import that does not follow the layers, for each non-test import of
// a test-only package from cmd/..., and for each forbidden internal/ import
// from test/conformance.
func check(layers map[string]Layer, pkgs []Package) []string {
	var findings []string
	for _, p := range pkgs {
		if isCmd(p.ImportPath) {
			pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
			for _, imp := range p.Imports {
				to, ok := strings.CutPrefix(imp, prefix)
				if !ok {
					continue
				}
				if toRow, ok := row(layers, to); ok && layers[toRow].Test {
					findings = append(findings, fmt.Sprintf("%s imports internal/%s, which only test files use", pkgName, to))
				}
			}
			continue
		}
		if isConformance(p.ImportPath) {
			pkgName := strings.TrimPrefix(p.ImportPath, module+"/")
			seen := map[string]bool{}
			for _, list := range [][]string{p.Imports, p.TestImports, p.XTestImports} {
				for _, imp := range list {
					to, ok := strings.CutPrefix(imp, prefix)
					if !ok || seen[to] {
						continue
					}
					seen[to] = true
					if !conformanceAllowedInternal(to) {
						findings = append(findings, fmt.Sprintf("%s imports internal/%s; test/conformance may import only internal/testkit/leakcheck, internal/testkit/testworkers, internal/environment/clock, and internal/gen/defs/...", pkgName, to))
					}
				}
			}
			continue
		}
		from, ok := strings.CutPrefix(p.ImportPath, prefix)
		if !ok {
			continue
		}
		fromRow, ok := row(layers, from)
		if !ok {
			findings = append(findings, fmt.Sprintf("internal/%s has no layer: add it, or a package that holds it, to the table of layers", from))
			continue
		}
		fromLayer := layers[fromRow]
		for _, imp := range p.Imports {
			to, ok := strings.CutPrefix(imp, prefix)
			if !ok {
				continue
			}
			toRow, ok := row(layers, to)
			if !ok || toRow == fromRow {
				// The package without a layer has its own finding.
				continue
			}
			toLayer := layers[toRow]
			switch {
			case toLayer.Test:
				findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s, which only test files use", from, to))
			case fromLayer.Test:
				// A package that only test files use may use any layer.
			case toLayer.Rank <= fromLayer.Rank:
				findings = append(findings, fmt.Sprintf("internal/%s in layer %d imports internal/%s in layer %d; a package uses only the layers with a larger number", from, fromLayer.Rank, to, toLayer.Rank))
			}
			if fromLayer.Responsibility != "" && toLayer.Responsibility != "" && fromLayer.Responsibility != toLayer.Responsibility {
				findings = append(findings, fmt.Sprintf("internal/%s of the %s imports internal/%s of the %s; a package does not use a package of another responsibility", from, fromLayer.Responsibility, to, toLayer.Responsibility))
			}
			if toLayer.Users != nil && !under(from, toLayer.Users) {
				findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s; only %s use internal/%s", from, to, internalPaths(toLayer.Users), toRow))
			}
			if fromLayer.AvoidResponsibilities && toLayer.Responsibility != "" {
				findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s of the %s; internal/%s uses no package of a responsibility", from, to, toLayer.Responsibility, fromRow))
			}
			if under(to, fromLayer.Avoid) {
				findings = append(findings, fmt.Sprintf("internal/%s imports internal/%s; internal/%s does not use it", from, to, fromRow))
			}
		}
	}
	return findings
}

// row returns the package of the table that the package with the path path
// under internal/ belongs to: the package of the table with the longest
// path that is path or a parent of path. It is false when no package of the
// table holds path.
func row(layers map[string]Layer, path string) (string, bool) {
	for p := path; ; {
		if _, ok := layers[p]; ok {
			return p, true
		}
		i := strings.LastIndexByte(p, '/')
		if i < 0 {
			return "", false
		}
		p = p[:i]
	}
}

// isCmd reports whether importPath is under cmd/.
func isCmd(importPath string) bool {
	return importPath == module+"/cmd" || strings.HasPrefix(importPath, module+"/cmd/")
}

// isConformance reports whether importPath is test/conformance or under it.
func isConformance(importPath string) bool {
	return importPath == module+"/test/conformance" || strings.HasPrefix(importPath, module+"/test/conformance/")
}

// conformanceAllowedInternal reports whether test/conformance may import
// internal/<to>. Only test-runner plumbing and generated spec definitions are
// permitted so conformance tests stay strictly black-box.
func conformanceAllowedInternal(to string) bool {
	return to == "testkit/leakcheck" ||
		to == "testkit/testworkers" ||
		to == "environment/clock" ||
		to == "gen/defs" ||
		strings.HasPrefix(to, "gen/defs/")
}

// internalPaths joins the paths of packages under internal/ for a message.
func internalPaths(paths []string) string {
	full := make([]string, len(paths))
	for i, p := range paths {
		full[i] = "internal/" + p
	}
	return strings.Join(full, ", ")
}
