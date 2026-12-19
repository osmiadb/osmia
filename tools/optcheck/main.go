// Command optcheck rejects instantiations of internal/opt.Val whose type
// argument has underlying kind pointer, func, chan, map, or interface.
// Those types have nil as a zero value, so opt.Some(nil) would create a
// second way to represent an absent value. Slices such as []byte remain
// allowed because a nil slice and an empty slice can be distinguished or
// carry different meaning at storage boundaries.
//
// Generic type parameters are skipped because their concrete type argument is
// checked at non-generic instantiations.
//
//	go run ./tools/optcheck ./...
//
// To check the test-only build, set GOFLAGS=-tags=osmiatest.
// The exit code is 0 when no violation is found, 3 when a violation is
// reported, and 1 when the check cannot run.
package main

import (
	"cmp"
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/analysis/singlechecker"
	"golang.org/x/tools/go/ast/inspector"
)

const optPkgPath = "github.com/osmiadb/osmia/internal/opt"

// Analyzer checks that opt.Val, opt.Some, and opt.None are never instantiated
// with a pointer, func, chan, map, or interface type.
var Analyzer = &analysis.Analyzer{
	Name:     "optcheck",
	Doc:      "reject opt.Val instantiations with nilable reference or interface types",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

func main() { singlechecker.Main(Analyzer) }

type finding struct {
	pos token.Pos
	msg string
}

func run(pass *analysis.Pass) (any, error) {
	var findings []finding
	reported := map[token.Pos]bool{}
	report := func(pos token.Pos, t types.Type) {
		if reported[pos] {
			return
		}
		if kind, bad := forbiddenOptKind(t); bad {
			reported[pos] = true
			findings = append(findings, finding{
				pos: pos,
				msg: "opt.Val[" + types.TypeString(t, nil) + "] uses " + kind + " type; nil would be a second way to hold no value",
			})
		}
	}

	for ident, inst := range pass.TypesInfo.Instances {
		if inst.TypeArgs.Len() != 1 {
			continue
		}
		obj := pass.TypesInfo.ObjectOf(ident)
		if obj == nil || obj.Pkg() == nil || obj.Pkg().Path() != optPkgPath {
			continue
		}
		switch obj.Name() {
		case "Val", "Some", "None":
			report(ident.Pos(), inst.TypeArgs.At(0))
		}
	}

	// Catch generic wrappers whose call returns opt.Val[T] instantiated with a
	// forbidden concrete type even when opt.Val itself is not named at the call.
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isOptFuncCall(pass.TypesInfo, call) {
			return
		}
		tv, ok := pass.TypesInfo.Types[call]
		if !ok || tv.Type == nil {
			return
		}
		checkResultOptVal(call.Pos(), tv.Type, report)
	})

	slices.SortFunc(findings, func(a, b finding) int {
		if c := cmp.Compare(a.pos, b.pos); c != 0 {
			return c
		}
		return cmp.Compare(a.msg, b.msg)
	})
	for _, f := range findings {
		pass.Reportf(f.pos, "%s", f.msg)
	}
	return nil, nil
}

func isOptFuncCall(info *types.Info, call *ast.CallExpr) bool {
	fun := call.Fun
	switch f := fun.(type) {
	case *ast.IndexExpr:
		fun = f.X
	case *ast.IndexListExpr:
		fun = f.X
	}
	var ident *ast.Ident
	switch f := fun.(type) {
	case *ast.Ident:
		ident = f
	case *ast.SelectorExpr:
		ident = f.Sel
	default:
		return false
	}
	obj := info.ObjectOf(ident)
	return obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == optPkgPath && (obj.Name() == "Some" || obj.Name() == "None")
}

func checkResultOptVal(pos token.Pos, t types.Type, report func(token.Pos, types.Type)) {
	switch t := types.Unalias(t).(type) {
	case *types.Tuple:
		for v := range t.Variables() {
			checkResultOptVal(pos, v.Type(), report)
		}
	case *types.Named:
		obj := t.Obj()
		if obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == optPkgPath && obj.Name() == "Val" && t.TypeArgs().Len() == 1 {
			report(pos, t.TypeArgs().At(0))
		}
	}
}

func forbiddenOptKind(t types.Type) (string, bool) {
	if t == nil {
		return "", false
	}
	t = types.Unalias(t)
	if _, isParam := t.(*types.TypeParam); isParam {
		return "", false
	}
	switch t.Underlying().(type) {
	case *types.Pointer:
		return "a pointer", true
	case *types.Signature:
		return "a func", true
	case *types.Chan:
		return "a chan", true
	case *types.Map:
		return "a map", true
	case *types.Interface:
		return "an interface", true
	default:
		return "", false
	}
}
