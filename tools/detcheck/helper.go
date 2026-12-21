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

// isOSRealTimeHelper reports whether pkgPath is a test helper whose contract
// operates on the real clock of the operating system (process timers and
// goroutine-leak checks).
func isOSRealTimeHelper(pkgPath string) bool {
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	return rel == "testkit/leakcheck" || rel == "testkit/procrunner"
}

// seededRand are the packages whose package-level functions draw from a
// source that the process seeds, and whose constructors (New...) make a
// source that a seed fixes.
var seededRand = []string{"math/rand", "math/rand/v2"}

// realTimeFuncs are the time package functions that read or wait on the clock.
var realTimeFuncs = []string{"Now", "Since", "Until", "After", "AfterFunc", "NewTimer", "NewTicker", "Tick", "Sleep"}

// contextDeadlineFuncs are the context package constructors that create a
// deadline or timeout timer.
var contextDeadlineFuncs = []string{"WithTimeout", "WithTimeoutCause", "WithDeadline", "WithDeadlineCause"}

// helperRule is the end of the report of a place in a test helper that
// //detcheck:allow can allow.
const helperRule = "; when the helper needs it, write " + directive + " and the reason on the line above"

// checkHelper checks a test helper. A test runs the code of its helpers, so
// a helper does what changes from run to run only where it means to, and
// says so with //detcheck:allow and the reason: it starts a goroutine, has a
// select with two or more channel cases, reads or waits on the clock (time.*
// or context.WithTimeout*/WithDeadline*, except in the OS real-time helpers
// internal/testkit/leakcheck and internal/testkit/procrunner), or draws from a
// source of randomness that no seed of the test fixes. A helper never visits
// a map in map order, and no allow admits it, as in the State Machine: a
// helper that needs the entries of a map visits them in the order of the
// sorted keys. The test files of the package are test code, which
// tools/testcheck checks.
func checkHelper(pass *analysis.Pass) error {
	allowed, err := allowances(pass)
	if err != nil {
		return err
	}
	exemptRealTime := isOSRealTimeHelper(pass.Pkg.Path())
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
	mapOrder := func(n ast.Node, what string) {
		pass.Reportf(n.Pos(), "a test helper %s, which visits a map in map order and changes from run to run; visit the sorted keys, as in slices.Sorted(maps.Keys(m))", what)
	}
	// sorted holds the identifiers of map iterators that sortedIterator
	// finds.
	sorted := map[*ast.Ident]bool{}
	// checkedCallIdent holds callee identifiers already inspected as direct
	// call expressions so *ast.Ident reports only uncalled method values.
	checkedCallIdent := map[*ast.Ident]bool{}
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	filter := []ast.Node{(*ast.File)(nil), (*ast.GoStmt)(nil), (*ast.SelectStmt)(nil), (*ast.RangeStmt)(nil), (*ast.CallExpr)(nil), (*ast.Ident)(nil)}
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
		case *ast.RangeStmt:
			if t := pass.TypesInfo.TypeOf(n.X); t != nil && isMap(t) {
				mapOrder(n.X, "ranges over a map")
			}
		case *ast.Ident:
			if checkedCallIdent[n] {
				break
			}
			switch {
			case isFunc(pass, n, "maps", mapIterators) && !sorted[n]:
				mapOrder(n, "uses maps."+n.Name+" other than as slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp), or slices.Sorted(maps.Values(m))")
			case isMethod(pass, n, "reflect", "Value", reflectMapMethods):
				mapOrder(n, "uses reflect.Value."+n.Name)
			case isCryptoRandVar(pass, n):
				report(n, "a test helper uses crypto/rand."+n.Name+", whose result no seed of the test fixes; draw from a rand.Rand that the seed of the test makes")
			case !exemptRealTime && isFunc(pass, n, "time", realTimeFuncs):
				report(n, "a test helper uses time."+n.Name+", which reads or waits on the clock")
			case !exemptRealTime && isFunc(pass, n, "context", contextDeadlineFuncs):
				report(n, "a test helper uses context."+n.Name+", which sets a deadline or timeout timer")
			}
		case *ast.CallExpr:
			id := funcIdent(n.Fun)
			if it := sortedIterator(pass, n); it != nil {
				sorted[it] = true
			}
			switch {
			case isFunc(pass, id, "maps", mapCallbacks):
				mapOrder(n, "calls maps."+id.Name)
			case isMethod(pass, id, "sync", "Map", []string{"Range"}):
				mapOrder(n, "calls sync.Map.Range")
			case isMethod(pass, id, "reflect", "Value", reflectMapMethods):
				checkedCallIdent[id] = true
				mapOrder(n, "calls reflect.Value."+id.Name)
			case isFunc(pass, id, "reflect", []string{"Select"}):
				report(n, "a test helper calls reflect.Select, which picks among the ready cases at random")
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
					p == "crypto/rand" || p == "hash/maphash" && fn.Name() == "MakeSeed" ||
					p == "uuid" && strings.HasPrefix(fn.Name(), "New") {
					report(n, fmt.Sprintf("a test helper calls %s.%s, whose result no seed of the test fixes; draw from a rand.Rand that the seed of the test makes", p, fn.Name()))
				}
			}
		}
		return true
	})
	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here: no goroutine, select with two or more channel cases, reflect.Select, clock or deadline call, or unseeded randomness begins on this line or on the next line", directive)
		}
	}
	return nil
}
