package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// isTestHelperPkg reports whether pkgPath is a test-kit package or a
// test-only helper package of internal/, other than its test variant.
func isTestHelperPkg(pkgPath string) bool {
	if strings.HasSuffix(pkgPath, ".test") || strings.HasSuffix(pkgPath, "_test") {
		return false
	}
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	return ok && isTestHelperRel(rel)
}

// seededRand are the packages whose package-level functions draw from a
// source that the process seeds, and whose constructors (New...) make a
// source that a seed fixes.
var seededRand = []string{"math/rand", "math/rand/v2"}

// helperRule is the end of the report of a place in a test helper that
// //detcheck:allow can allow.
const helperRule = "; when the helper needs it, write " + directive + " and the reason on the line above"

// checkHelper checks a test helper. A test runs the code of its helpers, so
// a helper does what changes from run to run only where it means to, and
// says so with //detcheck:allow and the reason: it starts a goroutine, has a
// select with two or more channel cases, or draws from a source of
// randomness that no seed of the test fixes. The test files of the package
// are test code, which tools/testcheck checks.
func checkHelper(pass *analysis.Pass) error {
	allowed, err := allowances(pass)
	if err != nil {
		return err
	}
	report := func(n ast.Node, msg string) {
		p := position(pass, n.Pos())
		if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
			a.used = true
			return
		}
		if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
			a.used = true
			return
		}
		pass.Reportf(n.Pos(), "%s%s", msg, helperRule)
	}
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	filter := []ast.Node{(*ast.File)(nil), (*ast.GoStmt)(nil), (*ast.SelectStmt)(nil), (*ast.CallExpr)(nil)}
	insp.Nodes(filter, func(n ast.Node, push bool) bool {
		if !push {
			return true
		}
		switch n := n.(type) {
		case *ast.File:
			return !isTestFile(pass, n.Pos())
		case *ast.GoStmt:
			report(n, "a test helper starts a goroutine, whose order against the test changes from run to run")
		case *ast.SelectStmt:
			channels := 0
			for _, c := range n.Body.List {
				if c.(*ast.CommClause).Comm != nil {
					channels++
				}
			}
			if channels >= 2 {
				report(n, "a test helper has a select with two or more channel cases, which picks among the ready cases at random")
			}
		case *ast.CallExpr:
			id := funcIdent(n.Fun)
			switch {
			case isMethod(pass, id, "sync", "WaitGroup", []string{"Go"}):
				report(n, "a test helper starts a goroutine with sync.WaitGroup.Go, whose order against the test changes from run to run")
			case isMethod(pass, id, "golang.org/x/sync/errgroup", "Group", []string{"Go", "TryGo"}):
				report(n, "a test helper starts a goroutine with errgroup.Group."+id.Name+", whose order against the test changes from run to run")
			case id != nil:
				fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
				if !ok || fn.Pkg() == nil || fn.Signature().Recv() != nil {
					break
				}
				p := fn.Pkg().Path()
				if slices.Contains(seededRand, p) && !strings.HasPrefix(fn.Name(), "New") ||
					p == "crypto/rand" || p == "hash/maphash" && fn.Name() == "MakeSeed" {
					report(n, fmt.Sprintf("a test helper calls %s.%s, whose result no seed of the test fixes; draw from a rand.Rand that the seed of the test makes", p, fn.Name()))
				}
			}
		}
		return true
	})
	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here: no goroutine, select with two or more channel cases, or unseeded randomness begins on this line or on the next line", directive)
		}
	}
	return nil
}
