package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"strings"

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

// lvalue identifies an addressable error variable or selector chain rooted at a
// variable (for example err or s.err).
type lvalue struct {
	root types.Object
	path string
}

// teardownGuard marks a scope where assigning an error-returning teardown call
// (or a variable bound to one outside errors.Join/base.JoinErr) to a guarded
// outer error lvalue is forbidden.
type teardownGuard struct {
	// pos overrides the reported position when valid (for if/switch guards).
	pos token.Pos
	// targets holds outer error lvalues known to be nil in this scope; nil
	// means any error lvalue whose root is not in localVars (defer FuncLit).
	targets   map[lvalue]bool
	localVars map[types.Object]bool
	msg       func(method string, lv lvalue) string
}

func (g teardownGuard) matches(lv lvalue) bool {
	if g.targets != nil {
		return g.targets[lv]
	}
	return !g.localVars[lv.root]
}

func guardedNilGuard(pos token.Pos, targets map[lvalue]bool) teardownGuard {
	return teardownGuard{
		pos:     pos,
		targets: targets,
		msg: func(method string, _ lvalue) string {
			return fmt.Sprintf("guarded %s assignment skips or overwrites error under outer nil check; handle %s unconditionally and combine errors with errors.Join or base.JoinErr", method, method)
		},
	}
}

func deferGuard(fl *ast.FuncLit, info *types.Info) teardownGuard {
	return teardownGuard{
		localVars: declaredInNode(fl, info),
		msg: func(method string, lv lvalue) string {
			name := lv.root.Name()
			if lv.path != "" {
				name += "." + lv.path
			}
			return fmt.Sprintf("deferred direct assignment from %s overwrites outer error %s; combine with errors.Join or base.JoinErr", method, name)
		},
	}
}

// checkTeardownPkgs enforces teardown error-handling rules across loaded
// packages for Close, close, Release, release, Sync, and Flush calls that
// return an error:
//
//  1. Repo-wide (cmd/, internal/, tools/, test/): reject conditional error
//     overwrites guarding an outer error == nil check (in if body, else branch,
//     single-condition tagless switch case, or tagged switch case nil) for both
//     identifier and selector lvalues, including intra-scope or enclosing-scope
//     variable indirection and immediately-invoked function literals.
//  2. Repo-wide: reject assignment from a teardown call (or tainted variable)
//     to an outer error lvalue inside any defer function literal outside
//     errors.Join/base.JoinErr.
//  3. Non-test production code (cmd/, internal/ excluding *_test.go): reject
//     blank-identifier discards (_ =, var _ =), bare defer statements, bare go
//     statements, and bare expression statements for error-returning teardown
//     calls.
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
	var findings []string
	w := &teardownWalker{
		info: lf.pkg.TypesInfo,
		prod: prod,
		add: func(pos token.Pos, msg string) {
			p := fset.PositionFor(pos, false)
			findings = append(findings, fmt.Sprintf("%s:%d: %s", lf.relFile, p.Line, msg))
		},
	}
	for _, decl := range lf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body != nil {
				w.walkStmts(d.Body.List, nil, map[lvalue]string{})
			}
		case *ast.GenDecl:
			if d.Tok != token.VAR {
				continue
			}
			for _, spec := range d.Specs {
				w.walkValueSpec(spec.(*ast.ValueSpec), nil, map[lvalue]string{})
			}
		}
	}
	return findings
}

type teardownWalker struct {
	info *types.Info
	prod bool
	add  func(token.Pos, string)
}

func (w *teardownWalker) walkStmts(stmts []ast.Stmt, guards []teardownGuard, tainted map[lvalue]string) {
	for _, s := range stmts {
		w.walkStmt(s, guards, tainted)
	}
}

func (w *teardownWalker) walkStmt(s ast.Stmt, guards []teardownGuard, tainted map[lvalue]string) {
	switch x := s.(type) {
	case *ast.BlockStmt:
		w.walkStmts(x.List, guards, tainted)
	case *ast.DeclStmt:
		gd, ok := x.Decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			return
		}
		for _, spec := range gd.Specs {
			w.walkValueSpec(spec.(*ast.ValueSpec), guards, tainted)
		}
	case *ast.AssignStmt:
		w.checkAssign(x, guards, tainted)
	case *ast.ExprStmt:
		if w.prod {
			w.checkDiscard(x.Pos(), x.X, "ignores")
		}
		w.walkExpr(x.X, guards, tainted)
	case *ast.DeferStmt:
		if fl, ok := ast.Unparen(x.Call.Fun).(*ast.FuncLit); ok {
			w.walkStmts(fl.Body.List, []teardownGuard{deferGuard(fl, w.info)}, maps.Clone(tainted))
			return
		}
		if w.prod {
			w.checkDiscard(x.Pos(), x.Call, "defers without handling")
		}
		w.walkExpr(x.Call, guards, tainted)
	case *ast.GoStmt:
		if w.prod {
			w.checkDiscard(x.Pos(), x.Call, "starts goroutine without handling")
		}
		if fl, ok := ast.Unparen(x.Call.Fun).(*ast.FuncLit); ok {
			w.walkStmts(fl.Body.List, nil, map[lvalue]string{})
			return
		}
		w.walkExpr(x.Call, nil, map[lvalue]string{})
	case *ast.IfStmt:
		w.checkIf(x, guards, tainted)
	case *ast.SwitchStmt:
		w.checkSwitch(x, guards, tainted)
	case *ast.TypeSwitchStmt:
		if x.Init != nil {
			w.walkStmt(x.Init, guards, tainted)
		}
		w.walkStmt(x.Assign, guards, tainted)
		w.walkStmt(x.Body, guards, tainted)
	case *ast.SelectStmt:
		w.walkStmt(x.Body, guards, tainted)
	case *ast.CaseClause:
		w.walkStmts(x.Body, guards, tainted)
	case *ast.CommClause:
		if x.Comm != nil {
			w.walkStmt(x.Comm, guards, tainted)
		}
		w.walkStmts(x.Body, guards, tainted)
	case *ast.ForStmt:
		if x.Init != nil {
			w.walkStmt(x.Init, guards, tainted)
		}
		if x.Post != nil {
			w.walkStmt(x.Post, guards, tainted)
		}
		w.walkStmt(x.Body, guards, tainted)
	case *ast.RangeStmt:
		w.walkStmt(x.Body, guards, tainted)
	case *ast.LabeledStmt:
		w.walkStmt(x.Stmt, guards, tainted)
	case *ast.ReturnStmt:
		for _, e := range x.Results {
			w.walkExpr(e, guards, tainted)
		}
	case *ast.SendStmt:
		w.walkExpr(x.Value, guards, tainted)
	}
}

func (w *teardownWalker) walkValueSpec(vs *ast.ValueSpec, guards []teardownGuard, tainted map[lvalue]string) {
	if len(vs.Values) == 0 {
		return
	}
	for i, name := range vs.Names {
		rhs := rhsAt(vs.Values, i)
		isLast := len(vs.Values) == len(vs.Names) || i == len(vs.Names)-1
		if w.prod && isLast && name.Name == "_" {
			w.checkDiscard(vs.Pos(), rhs, "discards")
		}
		if lv, ok := defErrorLvalue(name, w.info); ok {
			if m, found := exprTeardownOutsideJoin(rhs, w.info, tainted); found {
				tainted[lv] = m
			}
		}
	}
	for _, val := range vs.Values {
		w.walkExpr(val, guards, tainted)
	}
}

func (w *teardownWalker) checkAssign(as *ast.AssignStmt, guards []teardownGuard, tainted map[lvalue]string) {
	for i, lhs := range as.Lhs {
		rhs := rhsAt(as.Rhs, i)
		if lv, ok := errorLvalue(lhs, w.info); ok {
			if m, found := exprTeardownOutsideJoin(rhs, w.info, tainted); found {
				for _, g := range guards {
					if !g.matches(lv) {
						continue
					}
					pos := as.Pos()
					if g.pos.IsValid() {
						pos = g.pos
					}
					w.add(pos, g.msg(m, lv))
					break
				}
			}
		}
		isLast := len(as.Rhs) == len(as.Lhs) || i == len(as.Lhs)-1
		if w.prod && isLast {
			if id, ok := ast.Unparen(lhs).(*ast.Ident); ok && id.Name == "_" {
				w.checkDiscard(as.Pos(), rhs, "discards")
			}
		}
		if lv, ok := lhsErrorLvalue(lhs, w.info); ok {
			if m, found := exprTeardownOutsideJoin(rhs, w.info, tainted); found {
				tainted[lv] = m
			}
		}
	}
	for _, rhs := range as.Rhs {
		w.walkExpr(rhs, guards, tainted)
	}
}

func (w *teardownWalker) checkDiscard(pos token.Pos, expr ast.Expr, verb string) {
	if method, found := isTeardownCall(expr, w.info); found {
		w.add(pos, fmt.Sprintf("production code %s %s error; return it or combine with errors.Join or base.JoinErr", verb, method))
	}
}

func (w *teardownWalker) checkIf(s *ast.IfStmt, guards []teardownGuard, tainted map[lvalue]string) {
	if s.Init != nil {
		w.walkStmt(s.Init, guards, tainted)
	}
	w.walkExpr(s.Cond, guards, tainted)
	initDeclared := declaredInStmt(s.Init, w.info)
	bodyNil := collectOuterNilErrorVars(s.Cond, initDeclared, w.info, true)
	elseNil := collectOuterNilErrorVars(s.Cond, initDeclared, w.info, false)
	initMethod, hasInitTeardown := initTeardownMethod(s.Init, w.info, tainted)

	bodyGuards := guards
	if hasInitTeardown && len(bodyNil) > 0 && stmtAssignsTo(s.Body, bodyNil, w.info) {
		w.add(s.If, fmt.Sprintf("conditional overwrite drops %s error when an outer error is already non-nil; combine errors with errors.Join or base.JoinErr", initMethod))
	} else if len(bodyNil) > 0 {
		bodyGuards = append(slices.Clip(guards), guardedNilGuard(s.If, bodyNil))
	}
	w.walkStmt(s.Body, bodyGuards, tainted)

	if s.Else == nil {
		return
	}
	elseGuards := guards
	if hasInitTeardown && len(elseNil) > 0 && stmtAssignsTo(s.Else, elseNil, w.info) {
		w.add(s.If, fmt.Sprintf("conditional overwrite drops %s error when an outer error is already non-nil; combine errors with errors.Join or base.JoinErr", initMethod))
	} else if len(elseNil) > 0 {
		elseGuards = append(slices.Clip(guards), guardedNilGuard(s.If, elseNil))
	}
	w.walkStmt(s.Else, elseGuards, tainted)
}

func (w *teardownWalker) checkSwitch(s *ast.SwitchStmt, guards []teardownGuard, tainted map[lvalue]string) {
	if s.Init != nil {
		w.walkStmt(s.Init, guards, tainted)
	}
	initDeclared := declaredInStmt(s.Init, w.info)
	var tagTarget lvalue
	hasTagTarget := false
	if s.Tag != nil {
		w.walkExpr(s.Tag, guards, tainted)
		if lv, ok := errorLvalue(s.Tag, w.info); ok && !initDeclared[lv.root] {
			tagTarget, hasTagTarget = lv, true
		}
	}
	for _, stmt := range s.Body.List {
		cc := stmt.(*ast.CaseClause)
		caseGuards := guards
		if len(cc.List) == 1 {
			if s.Tag == nil {
				if nilVars := collectOuterNilErrorVars(cc.List[0], initDeclared, w.info, true); len(nilVars) > 0 {
					caseGuards = append(slices.Clip(guards), guardedNilGuard(s.Switch, nilVars))
				}
			} else if hasTagTarget && isNilIdent(ast.Unparen(cc.List[0]), w.info) {
				caseGuards = append(slices.Clip(guards), guardedNilGuard(s.Switch, map[lvalue]bool{tagTarget: true}))
			}
		}
		w.walkStmts(cc.Body, caseGuards, tainted)
	}
}

func (w *teardownWalker) walkExpr(e ast.Expr, guards []teardownGuard, tainted map[lvalue]string) {
	ast.Inspect(e, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if fl, ok := ast.Unparen(call.Fun).(*ast.FuncLit); ok {
				w.walkStmts(fl.Body.List, guards, tainted)
				for _, arg := range call.Args {
					w.walkExpr(arg, guards, tainted)
				}
				return false
			}
		}
		if fl, ok := n.(*ast.FuncLit); ok {
			w.walkStmts(fl.Body.List, nil, map[lvalue]string{})
			return false
		}
		return true
	})
}

func rhsAt(rhs []ast.Expr, lhsIdx int) ast.Expr {
	if len(rhs) == 1 {
		return rhs[0]
	}
	return rhs[lhsIdx]
}

func declaredInStmt(stmt ast.Stmt, info *types.Info) map[types.Object]bool {
	out := map[types.Object]bool{}
	as, ok := stmt.(*ast.AssignStmt)
	if !ok {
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

func defErrorLvalue(id *ast.Ident, info *types.Info) (lvalue, bool) {
	v, ok := info.Defs[id].(*types.Var)
	if !ok {
		return lvalue{}, false
	}
	return lvalue{root: v}, true
}

func lhsErrorLvalue(expr ast.Expr, info *types.Info) (lvalue, bool) {
	if id, ok := ast.Unparen(expr).(*ast.Ident); ok {
		if lv, found := defErrorLvalue(id, info); found {
			return lv, true
		}
	}
	return errorLvalue(expr, info)
}

func errorLvalue(expr ast.Expr, info *types.Info) (lvalue, bool) {
	expr = ast.Unparen(expr)
	if !implementsError(info.TypeOf(expr)) {
		return lvalue{}, false
	}
	var parts []string
	cur := expr
	for {
		switch x := ast.Unparen(cur).(type) {
		case *ast.Ident:
			v, ok := info.Uses[x].(*types.Var)
			if !ok {
				return lvalue{}, false
			}
			slices.Reverse(parts)
			return lvalue{root: v, path: strings.Join(parts, ".")}, true
		case *ast.SelectorExpr:
			if sel, ok := info.Selections[x]; ok {
				parts = append(parts, sel.Obj().Name())
				cur = x.X
				continue
			}
			if v, ok := info.Uses[x.Sel].(*types.Var); ok {
				slices.Reverse(parts)
				return lvalue{root: v, path: strings.Join(parts, ".")}, true
			}
			return lvalue{}, false
		default:
			return lvalue{}, false
		}
	}
}

// collectOuterNilErrorVars extracts outer error lvalues guaranteed to equal nil
// when cond evaluates to wantNil, handling top-level && / negated || De Morgan
// forms without descending into call arguments.
func collectOuterNilErrorVars(cond ast.Expr, initDeclared map[types.Object]bool, info *types.Info, wantNil bool) map[lvalue]bool {
	out := map[lvalue]bool{}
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
			if target := nilComparedExpr(x.X, x.Y, info); target != nil {
				if lv, ok := errorLvalue(target, info); ok && !initDeclared[lv.root] {
					out[lv] = true
				}
			}
		}
	}
	walk(cond, wantNil)
	return out
}

func nilComparedExpr(a, b ast.Expr, info *types.Info) ast.Expr {
	a, b = ast.Unparen(a), ast.Unparen(b)
	if isNilIdent(b, info) {
		return a
	}
	if isNilIdent(a, info) {
		return b
	}
	return nil
}

func isNilIdent(e ast.Expr, info *types.Info) bool {
	id, ok := e.(*ast.Ident)
	if !ok {
		return false
	}
	_, isNil := info.Uses[id].(*types.Nil)
	return isNil
}

func initTeardownMethod(init ast.Stmt, info *types.Info, tainted map[lvalue]string) (string, bool) {
	as, ok := init.(*ast.AssignStmt)
	if !ok {
		return "", false
	}
	for _, rhs := range as.Rhs {
		if method, found := exprTeardownOutsideJoin(rhs, info, tainted); found {
			return method, true
		}
	}
	return "", false
}

func stmtAssignsTo(stmt ast.Stmt, targets map[lvalue]bool, info *types.Info) bool {
	found := false
	ast.Inspect(stmt, func(n ast.Node) bool {
		if found {
			return false
		}
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		as, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}
		for _, lhs := range as.Lhs {
			if lv, ok := errorLvalue(lhs, info); ok && targets[lv] {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func exprTeardownOutsideJoin(expr ast.Expr, info *types.Info, tainted map[lvalue]string) (string, bool) {
	var method string
	ast.Inspect(expr, func(n ast.Node) bool {
		if method != "" {
			return false
		}
		if _, isLit := n.(*ast.FuncLit); isLit {
			return false
		}
		e, ok := n.(ast.Expr)
		if !ok {
			return true
		}
		if isJoinErrCall(e, info) {
			return false
		}
		if m, found := isTeardownCall(e, info); found {
			method = m
			return false
		}
		if lv, ok := errorLvalue(e, info); ok {
			if m, found := tainted[lv]; found {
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
	sig := info.TypeOf(call.Fun).(*types.Signature)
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
	id, ok := ast.Unparen(sel.X).(*ast.Ident)
	if !ok {
		return false
	}
	pkgName, ok := info.Uses[id].(*types.PkgName)
	if !ok {
		return false
	}
	pkgPath := pkgName.Imported().Path()
	return (pkgPath == "errors" && sel.Sel.Name == "Join") ||
		(pkgPath == kvBasePkgPath && sel.Sel.Name == "JoinErr")
}

func implementsError(t types.Type) bool {
	return t != nil && types.Implements(t, errorIface)
}
