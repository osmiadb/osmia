package main

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"

	"golang.org/x/tools/go/analysis"
)

type place struct {
	file string
	line int
}
type allowance struct {
	pos         token.Pos
	alone, used bool
}
type varField struct{ v, field *types.Var }
type localTaint struct {
	vars, errVars, quotingVars map[*types.Var]bool
	fields                     map[varField]bool
	funcLits                   map[*types.Var][]*ast.FuncLit
	retTainted                 map[*ast.FuncLit]bool
}

func markVar(m map[*types.Var]bool, v *types.Var) bool {
	if v == nil || m[v] {
		return false
	}
	m[v] = true
	return true
}

func markField(lt *localTaint, v, f *types.Var) bool {
	if v == nil || f == nil || lt.fields[varField{v, f}] {
		return false
	}
	lt.fields[varField{v, f}] = true
	return true
}

func isDataType(t types.Type) bool {
	for t != nil {
		switch u := types.Unalias(t).(type) {
		case *types.Named:
			o := u.Obj()
			return o != nil && o.Pkg() != nil && isDataPkgType(o.Pkg().Path(), o.Name())
		case *types.Pointer:
			t = u.Elem()
		case *types.Slice:
			t = u.Elem()
		case *types.Array:
			t = u.Elem()
		case *types.Chan:
			t = u.Elem()
		case *types.Map:
			return isDataType(u.Key()) || isDataType(u.Elem())
		default:
			return false
		}
	}
	return false
}

func isConstMsgType(t types.Type) bool {
	k, ok := namedKey(t)
	return ok && k == (pkgType{dberrPkg, "ConstMsg"})
}

func namedKey(t types.Type) (pkgType, bool) {
	if t == nil {
		return pkgType{}, false
	}
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		t = p.Elem()
	}
	if n, ok := types.Unalias(t).(*types.Named); ok && n.Obj() != nil && n.Obj().Pkg() != nil {
		return pkgType{n.Obj().Pkg().Path(), n.Obj().Name()}, true
	}
	return pkgType{}, false
}

func isConfigSettings(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	if !ok || len(call.Args) != 0 || call.Ellipsis.IsValid() {
		return false
	}
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || !isMethodOpt(callee(pass, call), configPkg, "Config", "Settings") || isTaintedExpr(pass, lt, sel.X) {
		return false
	}
	if rv := rootVar(pass, sel.X); rv != nil {
		for k, b := range lt.fields {
			if k.v == rv && b {
				return false
			}
		}
	}
	return true
}

func isErrorType(t types.Type) bool { return t != nil && types.Implements(t, errorInterface) }

func isConstant(pass *analysis.Pass, e ast.Expr) bool {
	tv, ok := pass.TypesInfo.Types[e]
	return ok && (tv.Value != nil || tv.IsNil())
}

func isConstString(pass *analysis.Pass, e ast.Expr) bool {
	tv, ok := pass.TypesInfo.Types[e]
	return ok && tv.Value != nil && tv.Value.Kind() == constant.String
}

func isTestFile(pass *analysis.Pass, p token.Pos) bool {
	return strings.HasSuffix(position(pass, p).Filename, "_test.go")
}

func position(pass *analysis.Pass, p token.Pos) token.Position {
	return pass.Fset.PositionFor(p, false)
}

func isFunc(fn *types.Func, pkg, name string) bool {
	return fn.Pkg().Path() == pkg && fn.Name() == name && fn.Signature().Recv() == nil
}

func isFuncOpt(fn *types.Func, pkg, name string) bool {
	return fn != nil && fn.Pkg() != nil && isFunc(fn, pkg, name)
}

func isMethodOpt(fn *types.Func, pkg, recv, name string) bool {
	return fn != nil && fn.Pkg() != nil && isMethod(fn, pkg, recv, name)
}

func isMethod(fn *types.Func, pkg, recv, name string) bool {
	r := fn.Signature().Recv()
	if r == nil || fn.Name() != name || fn.Pkg().Path() != pkg {
		return false
	}
	t := r.Type()
	if p, ok := t.(*types.Pointer); ok {
		t = p.Elem()
	}
	n, ok := t.(*types.Named)
	return ok && n.Obj().Name() == recv
}

func returnsRecord(fn *types.Func) bool {
	res := fn.Signature().Results()
	if res.Len() != 1 {
		return false
	}
	n, ok := res.At(0).Type().(*types.Named)
	return ok && n.Obj().Name() == "Record" && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == eventsPkg
}

func callee(pass *analysis.Pass, call *ast.CallExpr) *types.Func {
	if call == nil {
		return nil
	}
	for f := ast.Unparen(call.Fun); ; {
		switch x := f.(type) {
		case *ast.Ident:
			fn, _ := pass.TypesInfo.Uses[x].(*types.Func)
			return fn
		case *ast.SelectorExpr:
			fn, _ := pass.TypesInfo.Uses[x.Sel].(*types.Func)
			return fn
		case *ast.IndexExpr:
			f = ast.Unparen(x.X)
		case *ast.IndexListExpr:
			f = ast.Unparen(x.X)
		default:
			return nil
		}
	}
}

func directVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	id, ok := ast.Unparen(e).(*ast.Ident)
	if !ok || id.Name == "_" {
		return nil
	}
	if v, ok := pass.TypesInfo.Defs[id].(*types.Var); ok && !v.IsField() {
		return v
	}
	if v, ok := pass.TypesInfo.Uses[id].(*types.Var); ok && !v.IsField() {
		return v
	}
	return nil
}

func rootVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	for {
		switch x := ast.Unparen(e).(type) {
		case *ast.Ident:
			return directVar(pass, x)
		case *ast.UnaryExpr:
			if x.Op != token.AND {
				return nil
			}
			e = x.X
		case *ast.StarExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.SelectorExpr:
			e = x.X
		default:
			return nil
		}
	}
}

func unwrapCompositeLit(e ast.Expr) (*ast.CompositeLit, bool) {
	if u, ok := ast.Unparen(e).(*ast.UnaryExpr); ok && u.Op == token.AND {
		e = u.X
	}
	cl, ok := ast.Unparen(e).(*ast.CompositeLit)
	return cl, ok
}

func isKeyedStructLit(pass *analysis.Pass, cl *ast.CompositeLit) bool {
	if len(cl.Elts) == 0 {
		return false
	}
	if _, ok := cl.Elts[0].(*ast.KeyValueExpr); !ok {
		return false
	}
	t := pass.TypesInfo.TypeOf(cl)
	if t == nil {
		return false
	}
	_, ok := t.Underlying().(*types.Struct)
	return ok
}

func rangeTaintKinds(t types.Type) (key, val bool) {
	if t == nil {
		return false, false
	}
	u := t.Underlying()
	if p, ok := u.(*types.Pointer); ok {
		u = p.Elem().Underlying()
	}
	switch u.(type) {
	case *types.Map, *types.Signature:
		return true, true
	case *types.Chan:
		return true, false
	case *types.Slice, *types.Array, *types.Basic:
		return false, true
	}
	return true, true
}

func hasAllowance(pass *analysis.Pass, allowed map[place]*allowance, e ast.Expr) *allowance {
	p := position(pass, e.Pos())
	if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
		return a
	}
	if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
		return a
	}
	return nil
}

func allowances(pass *analysis.Pass) (map[place]*allowance, error) {
	allowed := map[place]*allowance{}
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		var src []byte
		for _, g := range f.Comments {
			for _, c := range g.List {
				reason, ok := strings.CutPrefix(c.Text, directive)
				if !ok || reason != "" && !strings.HasPrefix(reason, " ") {
					continue
				}
				p := position(pass, c.Pos())
				if !isAllowFile(pass.Pkg.Path(), filepath.Base(p.Filename)) {
					pass.Reportf(c.Pos(), "%s", notAllowFile)
					continue
				}
				if strings.TrimSpace(reason) == "" {
					pass.Reportf(c.Pos(), "%s needs the reason after it", directive)
				}
				if src == nil {
					b, err := pass.ReadFile(p.Filename)
					if err != nil {
						return nil, err
					}
					src = b
				}
				tf := pass.Fset.File(c.Pos())
				before := src[tf.Offset(tf.LineStart(p.Line)):tf.Offset(c.Pos())]
				allowed[place{p.Filename, p.Line}] = &allowance{pos: c.Pos(), alone: strings.TrimSpace(string(before)) == ""}
			}
		}
	}
	return allowed, nil
}
