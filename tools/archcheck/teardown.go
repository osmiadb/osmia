package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/packages"
)

const kvBasePkgPath = module + "/internal/storage/kv/internal/base"

var teardownMethods = map[string]bool{
	"Close":   true,
	"close":   true,
	"Release": true,
	"release": true,
	"Sync":    true,
	"Flush":   true,
}

var errorIface = types.Universe.Lookup("error").Type().Underlying().(*types.Interface)

// checkTeardownPkgs enforces teardown error-handling rules across loaded
// packages for Close, close, Release, release, Sync, and Flush calls that
// return an error:
//
//  1. Repo-wide (cmd/, internal/, tools/, test/): reject conditional error
//     overwrites guarding an outer E == nil check (Form A: teardown call in
//     if.Init plus assignment to E; Form B: no if.Init plus bare teardown
//     assignment to E outside errors.Join/base.JoinErr).
//  2. Repo-wide: reject direct teardown assignment to an outer error variable
//     inside any defer function literal (outside errors.Join/base.JoinErr).
//  3. Non-test production code (cmd/, internal/ excluding *_test.go): reject
//     blank-identifier discards of error-returning teardown calls.
func checkTeardownPkgs(rootDir string, pkgs []*packages.Package) ([]string, error) {
	files, err := collectLoadedFiles(rootDir, pkgs)
	if err != nil {
		return nil, err
	}
	var findings []string
	for _, lf := range files {
		prod := !lf.isTestFile && isProdPath(lf.relPkg)
		findings = append(findings, checkTeardownFile(lf, prod)...)
	}
	slices.Sort(findings)
	return findings, nil
}

func checkTeardownFile(lf loadedFile, prod bool) []string {
	fset := lf.pkg.Fset
	info := lf.pkg.TypesInfo
	var findings []string
	add := func(pos token.Pos, msg string) {
		p := fset.PositionFor(pos, false)
		findings = append(findings, fmt.Sprintf("%s:%d: %s", lf.relFile, p.Line, msg))
	}

	inspect := func(root ast.Node) {
		ast.Inspect(root, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.IfStmt:
				checkTeardownIf(x, info, add)
			case *ast.DeferStmt:
				checkTeardownDefer(x, info, add)
			case *ast.AssignStmt:
				if prod {
					checkTeardownDiscard(x, info, add)
				}
			}
			return true
		})
	}

	for _, decl := range lf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body != nil {
				inspect(d.Body)
			}
		case *ast.GenDecl:
			if d.Tok != token.VAR {
				continue
			}
			for _, spec := range d.Specs {
				vs := spec.(*ast.ValueSpec)
				for _, val := range vs.Values {
					inspect(val)
				}
			}
		}
	}
	return findings
}

func checkTeardownIf(s *ast.IfStmt, info *types.Info, add func(token.Pos, string)) {
	initDeclared := declaredInStmt(s.Init, info)
	outerNilVars := collectOuterNilErrorVars(s.Cond, initDeclared, info)
	if len(outerNilVars) == 0 {
		return
	}
	if s.Init != nil {
		if method, ok := initTeardownMethod(s.Init, info); ok && bodyAssignsTo(s.Body, outerNilVars, info) {
			add(s.If, fmt.Sprintf("conditional overwrite drops %s error when an outer error is already non-nil; combine errors with errors.Join or base.JoinErr", method))
		}
		return
	}
	if method, ok := bodyHasBareTeardownAssign(s.Body, outerNilVars, info); ok {
		add(s.If, fmt.Sprintf("guarded %s assignment skips or overwrites error under outer nil check; handle %s unconditionally and combine errors with errors.Join or base.JoinErr", method, method))
	}
}

func checkTeardownDefer(ds *ast.DeferStmt, info *types.Info, add func(token.Pos, string)) {
	fl, ok := ast.Unparen(ds.Call.Fun).(*ast.FuncLit)
	if !ok || fl.Body == nil {
		return
	}
	localVars := declaredInNode(fl, info)
	ast.Inspect(fl.Body, func(n ast.Node) bool {
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		as, ok := n.(*ast.AssignStmt)
		if !ok || as.Tok != token.ASSIGN {
			return true
		}
		for i, lhs := range as.Lhs {
			id, ok := ast.Unparen(lhs).(*ast.Ident)
			if !ok || id.Name == "_" {
				continue
			}
			v, ok := info.Uses[id].(*types.Var)
			if !ok || localVars[v] || !implementsError(v.Type()) {
				continue
			}
			rhs, ok := assignRHS(as, i)
			if !ok || isJoinErrCall(rhs, info) {
				continue
			}
			if method, found := exprTeardownOutsideJoin(rhs, info); found {
				add(as.Pos(), fmt.Sprintf("deferred direct assignment from %s overwrites outer error %s; combine with errors.Join or base.JoinErr", method, id.Name))
			}
		}
		return true
	})
}

func checkTeardownDiscard(as *ast.AssignStmt, info *types.Info, add func(token.Pos, string)) {
	if len(as.Rhs) == len(as.Lhs) {
		for i, lhs := range as.Lhs {
			if id, ok := ast.Unparen(lhs).(*ast.Ident); ok && id.Name == "_" {
				if method, found := isTeardownCall(as.Rhs[i], info); found {
					add(as.Pos(), fmt.Sprintf("production code discards %s error with blank identifier; return it or combine with errors.Join or base.JoinErr", method))
				}
			}
		}
		return
	}
	if len(as.Rhs) == 1 && len(as.Lhs) > 1 {
		last := as.Lhs[len(as.Lhs)-1]
		if id, ok := ast.Unparen(last).(*ast.Ident); ok && id.Name == "_" {
			if method, found := isTeardownCall(as.Rhs[0], info); found {
				add(as.Pos(), fmt.Sprintf("production code discards %s error with blank identifier; return it or combine with errors.Join or base.JoinErr", method))
			}
		}
	}
}

func assignRHS(as *ast.AssignStmt, lhsIdx int) (ast.Expr, bool) {
	if len(as.Rhs) == len(as.Lhs) {
		return as.Rhs[lhsIdx], true
	}
	if len(as.Rhs) == 1 {
		return as.Rhs[0], true
	}
	return nil, false
}

func declaredInStmt(stmt ast.Stmt, info *types.Info) map[types.Object]bool {
	out := map[types.Object]bool{}
	as, ok := stmt.(*ast.AssignStmt)
	if !ok || as.Tok != token.DEFINE {
		return out
	}
	for _, lhs := range as.Lhs {
		if id, ok := ast.Unparen(lhs).(*ast.Ident); ok {
			if obj := info.Defs[id]; obj != nil {
				out[obj] = true
			}
		}
	}
	return out
}

func declaredInNode(root ast.Node, info *types.Info) map[types.Object]bool {
	out := map[types.Object]bool{}
	ast.Inspect(root, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			if obj := info.Defs[id]; obj != nil {
				out[obj] = true
			}
		}
		return true
	})
	return out
}

// collectOuterNilErrorVars extracts outer error variables tested equal to nil
// across top-level && conjuncts in cond, handling negated != checks without
// descending into call arguments or || branches.
func collectOuterNilErrorVars(cond ast.Expr, initDeclared map[types.Object]bool, info *types.Info) map[types.Object]bool {
	out := map[types.Object]bool{}
	var walk func(e ast.Expr, wantEq bool)
	walk = func(e ast.Expr, wantEq bool) {
		e = ast.Unparen(e)
		switch x := e.(type) {
		case *ast.UnaryExpr:
			if x.Op == token.NOT {
				walk(x.X, !wantEq)
			}
		case *ast.BinaryExpr:
			if wantEq && x.Op == token.LAND {
				walk(x.X, true)
				walk(x.Y, true)
				return
			}
			if !wantEq && x.Op == token.LOR {
				walk(x.X, false)
				walk(x.Y, false)
				return
			}
			isNilMatch := (wantEq && x.Op == token.EQL) || (!wantEq && x.Op == token.NEQ)
			if !isNilMatch {
				return
			}
			if id := nilComparedIdent(x.X, x.Y, info); id != nil {
				obj := info.Uses[id]
				if obj != nil && !initDeclared[obj] {
					if v, ok := obj.(*types.Var); ok && implementsError(v.Type()) {
						out[obj] = true
					}
				}
			}
		}
	}
	if cond != nil {
		walk(cond, true)
	}
	return out
}

func nilComparedIdent(a, b ast.Expr, info *types.Info) *ast.Ident {
	a, b = ast.Unparen(a), ast.Unparen(b)
	if isNilIdent(b, info) {
		if id, ok := a.(*ast.Ident); ok {
			return id
		}
	}
	if isNilIdent(a, info) {
		if id, ok := b.(*ast.Ident); ok {
			return id
		}
	}
	return nil
}

func isNilIdent(e ast.Expr, info *types.Info) bool {
	id, ok := e.(*ast.Ident)
	if !ok || id.Name != "nil" {
		return false
	}
	_, isNil := info.Uses[id].(*types.Nil)
	return isNil
}

func initTeardownMethod(init ast.Stmt, info *types.Info) (string, bool) {
	as, ok := init.(*ast.AssignStmt)
	if !ok {
		return "", false
	}
	for _, rhs := range as.Rhs {
		if method, found := exprTeardownOutsideJoin(rhs, info); found {
			return method, true
		}
	}
	return "", false
}

func bodyAssignsTo(body *ast.BlockStmt, targets map[types.Object]bool, info *types.Info) bool {
	if body == nil {
		return false
	}
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		as, ok := n.(*ast.AssignStmt)
		if !ok || as.Tok != token.ASSIGN {
			return true
		}
		for _, lhs := range as.Lhs {
			if id, ok := ast.Unparen(lhs).(*ast.Ident); ok && targets[info.Uses[id]] {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func bodyHasBareTeardownAssign(body *ast.BlockStmt, targets map[types.Object]bool, info *types.Info) (string, bool) {
	if body == nil {
		return "", false
	}
	var method string
	ast.Inspect(body, func(n ast.Node) bool {
		if method != "" {
			return false
		}
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		as, ok := n.(*ast.AssignStmt)
		if !ok || as.Tok != token.ASSIGN {
			return true
		}
		for i, lhs := range as.Lhs {
			id, ok := ast.Unparen(lhs).(*ast.Ident)
			if !ok || !targets[info.Uses[id]] {
				continue
			}
			rhs, ok := assignRHS(as, i)
			if !ok || isJoinErrCall(rhs, info) {
				continue
			}
			if m, found := exprTeardownOutsideJoin(rhs, info); found {
				method = m
				return false
			}
		}
		return true
	})
	return method, method != ""
}

func exprTeardownOutsideJoin(expr ast.Expr, info *types.Info) (string, bool) {
	var method string
	ast.Inspect(expr, func(n ast.Node) bool {
		if method != "" || n == nil {
			return false
		}
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		if e, ok := n.(ast.Expr); ok && isJoinErrCall(e, info) {
			return false
		}
		if e, ok := n.(ast.Expr); ok {
			if m, found := isTeardownCall(e, info); found {
				method = m
				return false
			}
		}
		return true
	})
	return method, method != ""
}

func isTeardownCall(expr ast.Expr, info *types.Info) (string, bool) {
	call, ok := ast.Unparen(expr).(*ast.CallExpr)
	if !ok {
		return "", false
	}
	selExpr, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || !teardownMethods[selExpr.Sel.Name] {
		return "", false
	}
	sel, ok := info.Selections[selExpr]
	if !ok || (sel.Kind() != types.MethodVal && sel.Kind() != types.MethodExpr) {
		return "", false
	}
	sig, ok := info.TypeOf(call.Fun).(*types.Signature)
	if !ok {
		return "", false
	}
	results := sig.Results()
	if results.Len() == 0 || !implementsError(results.At(results.Len()-1).Type()) {
		return "", false
	}
	return selExpr.Sel.Name, true
}

func isJoinErrCall(expr ast.Expr, info *types.Info) bool {
	call, ok := ast.Unparen(expr).(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	if !ok || fn.Pkg() == nil {
		return false
	}
	pkgPath := fn.Pkg().Path()
	return (pkgPath == "errors" && fn.Name() == "Join") ||
		(pkgPath == kvBasePkgPath && fn.Name() == "JoinErr")
}

func implementsError(t types.Type) bool {
	return t != nil && types.Implements(t, errorIface)
}
