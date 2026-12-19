package main

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"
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
	fields, quotingFields      map[varField]bool
	funcLits                   map[*types.Var][]*ast.FuncLit
	retTainted                 map[*ast.FuncLit]bool
	retErrTainted, retQuoting  map[*ast.FuncLit]bool
}

func markVar(m map[*types.Var]bool, v *types.Var) bool {
	if v == nil || m[v] {
		return false
	}
	m[v] = true
	return true
}

func markField(m map[varField]bool, v, f *types.Var) bool {
	if v == nil || f == nil || m[varField{v, f}] {
		return false
	}
	m[varField{v, f}] = true
	return true
}

func hasTaintedField(lt *localTaint, v *types.Var) bool {
	if v == nil {
		return false
	}
	for k, b := range lt.fields {
		if k.v == v && b {
			return true
		}
	}
	return false
}

func fieldTainted(pass *analysis.Pass, m map[varField]bool, sel *ast.SelectorExpr, rec func(ast.Expr) bool) bool {
	if fld, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Var); ok && fld.IsField() {
		if rv := rootVar(pass, sel.X); rv != nil && m[varField{rv, fld}] {
			return true
		}
	}
	if cl, ok := unwrapCompositeLit(sel.X); ok && isKeyedStructLit(pass, cl) {
		for _, elt := range cl.Elts {
			if kv, ok := elt.(*ast.KeyValueExpr); ok {
				if id, ok := kv.Key.(*ast.Ident); ok && id.Name == sel.Sel.Name {
					return rec(kv.Value)
				}
			}
		}
		return false
	}
	return rec(sel.X)
}

func callFuncLit(pass *analysis.Pass, lt *localTaint, call *ast.CallExpr, m map[*ast.FuncLit]bool) bool {
	if fl, ok := ast.Unparen(call.Fun).(*ast.FuncLit); ok && m[fl] {
		return true
	}
	return slices.ContainsFunc(lt.funcLits[directVar(pass, call.Fun)], func(fl *ast.FuncLit) bool { return m[fl] })
}

func copyFields(m map[varField]bool, to, from *types.Var) bool {
	changed := false
	for k, b := range m {
		if k.v == from && b {
			changed = markField(m, to, k.field) || changed
		}
	}
	return changed
}

func syncVar(m map[*types.Var]bool, a, b *types.Var) bool {
	if m[a] {
		return markVar(m, b)
	}
	if m[b] {
		return markVar(m, a)
	}
	return false
}

func syncAlias(lt *localTaint, a, b *types.Var) bool {
	if a == nil || b == nil || a == b {
		return false
	}
	c1 := syncVar(lt.vars, a, b)
	c2 := syncVar(lt.errVars, a, b)
	c3 := syncVar(lt.quotingVars, a, b)
	c4 := copyFields(lt.fields, a, b)
	c5 := copyFields(lt.fields, b, a)
	c6 := copyFields(lt.quotingFields, a, b)
	c7 := copyFields(lt.quotingFields, b, a)
	return c1 || c2 || c3 || c4 || c5 || c6 || c7
}

func isErrorElemSlice(t types.Type) bool {
	if t == nil {
		return false
	}
	s, ok := types.Unalias(t).Underlying().(*types.Slice)
	return ok && isErrorType(s.Elem())
}

func recordFuncLit(pass *analysis.Pass, lt *localTaint, lhs, rhs ast.Expr) {
	if fl, ok := ast.Unparen(rhs).(*ast.FuncLit); ok {
		if v := directVar(pass, lhs); v != nil {
			lt.funcLits[v] = append(lt.funcLits[v], fl)
		}
	}
}

func funcLitParams(pass *analysis.Pass, fl *ast.FuncLit) ([]*types.Var, bool) {
	if fl.Type.Params == nil || len(fl.Type.Params.List) == 0 {
		return nil, false
	}
	var params []*types.Var
	for _, fld := range fl.Type.Params.List {
		for _, nm := range fld.Names {
			if v, ok := pass.TypesInfo.Defs[nm].(*types.Var); ok {
				params = append(params, v)
			}
		}
	}
	last := fl.Type.Params.List[len(fl.Type.Params.List)-1]
	_, variadic := last.Type.(*ast.Ellipsis)
	variadic = variadic && len(last.Names) > 0 && last.Names[0].Name != "_"
	return params, variadic
}

func namedResultVars(pass *analysis.Pass, ft *ast.FuncType) []*types.Var {
	if ft == nil || ft.Results == nil {
		return nil
	}
	var vars []*types.Var
	for _, fld := range ft.Results.List {
		for _, nm := range fld.Names {
			if v, ok := pass.TypesInfo.Defs[nm].(*types.Var); ok {
				vars = append(vars, v)
			}
		}
	}
	return vars
}

func inspectDirectReturns(body *ast.BlockStmt, fn func(*ast.ReturnStmt)) {
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt:
			fn(x)
		}
		return true
	})
}

func isMethodValue(pass *analysis.Pass, e ast.Expr) bool {
	sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	s := pass.TypesInfo.Selections[sel]
	return s != nil && s.Kind() == types.MethodVal
}

func aliasVar(pass *analysis.Pass, e ast.Expr) *types.Var {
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
		default:
			return nil
		}
	}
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
	if rv := rootVar(pass, sel.X); rv != nil && hasTaintedField(lt, rv) {
		return false
	}
	return true
}

func isErrorType(t types.Type) bool { return t != nil && types.Implements(t, errorInterface) }

func hasErrorType(t types.Type) bool {
	if isErrorType(t) {
		return true
	}
	tup, ok := t.(*types.Tuple)
	if !ok {
		return false
	}
	for i := range tup.Len() {
		if isErrorType(tup.At(i).Type()) {
			return true
		}
	}
	return false
}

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

func hasAllowance(pass *analysis.Pass, allowed map[place]*allowance, n ast.Node) *allowance {
	p := position(pass, n.Pos())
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

func isTaintedExpr(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if e == nil || isConstant(pass, e) {
		return false
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil {
			if isErrorType(v.Type()) {
				return lt.errVars[v]
			}
			return lt.vars[v] || isDataType(v.Type())
		}
	case *ast.SelectorExpr:
		k, ok := namedKey(pass.TypesInfo.TypeOf(x.X))
		if ok && isSafeFieldSelector(k, x.Sel.Name) {
			return false
		}
		if ok && isTaintedMember(k, x.Sel.Name) || isDataType(pass.TypesInfo.TypeOf(x)) {
			return true
		}
		return fieldTainted(pass, lt.fields, x, func(e ast.Expr) bool { return isTaintedExpr(pass, lt, e) })
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() {
			return len(x.Args) == 1 && isTaintedExpr(pass, lt, x.Args[0])
		}
		if id, ok := ast.Unparen(x.Fun).(*ast.Ident); ok {
			if b, ok := pass.TypesInfo.Uses[id].(*types.Builtin); ok {
				return !slices.Contains([]string{"len", "cap", "make", "new", "delete", "clear", "close"}, b.Name()) && slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedExpr(pass, lt, a) })
			}
		}
		if callFuncLit(pass, lt, x, lt.retTainted) {
			return true
		}
		if fn := callee(pass, x); fn != nil {
			if isSafeCall(fn) {
				return false
			}
			if r := fn.Signature().Recv(); r != nil {
				if k, ok := namedKey(r.Type()); ok && isTaintedMember(k, fn.Name()) {
					return true
				}
			}
		}
		if isDataType(pass.TypesInfo.TypeOf(x)) {
			return true
		}
		if sel, ok := ast.Unparen(x.Fun).(*ast.SelectorExpr); ok {
			id, isID := ast.Unparen(sel.X).(*ast.Ident)
			if _, isPkg := pass.TypesInfo.Uses[id].(*types.PkgName); (!isID || !isPkg) && isTaintedWithFields(pass, lt, sel.X) {
				return true
			}
		} else if isTaintedWithFields(pass, lt, x.Fun) {
			return true
		}
		return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedWithFields(pass, lt, a) })
	case *ast.UnaryExpr:
		return isTaintedExpr(pass, lt, x.X)
	case *ast.StarExpr:
		return isTaintedExpr(pass, lt, x.X)
	case *ast.BinaryExpr:
		return isTaintedExpr(pass, lt, x.X) || isTaintedExpr(pass, lt, x.Y)
	case *ast.IndexExpr:
		return isTaintedExpr(pass, lt, x.X) || isTaintedExpr(pass, lt, x.Index)
	case *ast.SliceExpr:
		return isTaintedExpr(pass, lt, x.X) || isTaintedExpr(pass, lt, x.Low) || isTaintedExpr(pass, lt, x.High) || isTaintedExpr(pass, lt, x.Max)
	case *ast.TypeAssertExpr:
		return isDataType(pass.TypesInfo.TypeOf(x)) || isTaintedExpr(pass, lt, x.X)
	case *ast.CompositeLit:
		return isDataType(pass.TypesInfo.TypeOf(x)) || slices.ContainsFunc(x.Elts, func(elt ast.Expr) bool { return isTaintedExpr(pass, lt, elt) })
	case *ast.KeyValueExpr:
		return isTaintedExpr(pass, lt, x.Key) || isTaintedExpr(pass, lt, x.Value)
	}
	return false
}

func isTaintedErrArg(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	return isTaintedErr(pass, lt, e) || hasWholeFieldTaint(pass, lt, e)
}

func hasWholeFieldTaint(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if e == nil || isConstant(pass, e) {
		return false
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		return hasTaintedField(lt, directVar(pass, x))
	case *ast.UnaryExpr:
		return x.Op == token.AND && hasWholeFieldTaint(pass, lt, x.X)
	case *ast.StarExpr:
		return hasWholeFieldTaint(pass, lt, x.X)
	case *ast.IndexExpr:
		return hasWholeFieldTaint(pass, lt, x.X)
	case *ast.TypeAssertExpr:
		return hasWholeFieldTaint(pass, lt, x.X)
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() && len(x.Args) == 1 {
			return hasWholeFieldTaint(pass, lt, x.Args[0])
		}
	case *ast.SelectorExpr:
		_, isFn := pass.TypesInfo.Uses[x.Sel].(*types.Func)
		return isFn && hasWholeFieldTaint(pass, lt, x.X)
	}
	return false
}

func isTaintedWithFields(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	return isTaintedExpr(pass, lt, e) || hasWholeFieldTaint(pass, lt, e)
}

func isTaintedErrOrExpr(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if kv, ok := ast.Unparen(e).(*ast.KeyValueExpr); ok {
		return isTaintedErrOrExpr(pass, lt, kv.Key) || isTaintedErrOrExpr(pass, lt, kv.Value)
	}
	if isErrorType(pass.TypesInfo.TypeOf(e)) {
		return isTaintedErrArg(pass, lt, e)
	}
	return isTaintedWithFields(pass, lt, e)
}

func isTaintedErr(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if e == nil || isConstant(pass, e) {
		return false
	}
	if isQuotingErr(pass, lt, e) {
		return true
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil {
			return lt.errVars[v] || (!isErrorType(v.Type()) && (lt.vars[v] || isDataType(v.Type())))
		}
		return isTaintedExpr(pass, lt, x)
	case *ast.SelectorExpr:
		return fieldTainted(pass, lt.fields, x, func(e ast.Expr) bool { return isTaintedErr(pass, lt, e) })
	case *ast.IndexExpr:
		return isTaintedErr(pass, lt, x.X)
	case *ast.CompositeLit:
		return isDataType(pass.TypesInfo.TypeOf(x)) || slices.ContainsFunc(x.Elts, func(elt ast.Expr) bool { return isTaintedErrOrExpr(pass, lt, elt) })
	case *ast.KeyValueExpr:
		return isTaintedErrOrExpr(pass, lt, x.Key) || isTaintedErrOrExpr(pass, lt, x.Value)
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() && len(x.Args) == 1 {
			return isTaintedErrOrExpr(pass, lt, x.Args[0])
		}
		if callFuncLit(pass, lt, x, lt.retErrTainted) {
			return true
		}
		if fn := callee(pass, x); fn != nil && fn.Pkg() != nil {
			if isFunc(fn, "fmt", "Errorf") {
				return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedErrOrExpr(pass, lt, a) })
			}
			if isFunc(fn, "errors", "New") && len(x.Args) == 1 {
				return isTaintedWithFields(pass, lt, x.Args[0])
			}
			if isFunc(fn, "errors", "Join") || isCauseSink(fn, len(x.Args)) {
				return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedErrArg(pass, lt, a) })
			}
		}
		return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isErrorType(pass.TypesInfo.TypeOf(a)) && isTaintedErrArg(pass, lt, a) })
	case *ast.UnaryExpr:
		return isTaintedErr(pass, lt, x.X)
	case *ast.StarExpr:
		return isTaintedErr(pass, lt, x.X)
	case *ast.TypeAssertExpr:
		return isTaintedErr(pass, lt, x.X)
	}
	return false
}

func isQuotingErr(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if e == nil || isConstant(pass, e) {
		return false
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		return lt.quotingVars[directVar(pass, x)]
	case *ast.SelectorExpr:
		return fieldTainted(pass, lt.quotingFields, x, func(e ast.Expr) bool { return isQuotingErr(pass, lt, e) })
	case *ast.IndexExpr:
		return isQuotingErr(pass, lt, x.X)
	case *ast.TypeAssertExpr:
		return isQuotingErr(pass, lt, x.X)
	case *ast.UnaryExpr:
		return isQuotingErr(pass, lt, x.X)
	case *ast.StarExpr:
		return isQuotingErr(pass, lt, x.X)
	case *ast.CompositeLit:
		return slices.ContainsFunc(x.Elts, func(elt ast.Expr) bool { return isQuotingErr(pass, lt, elt) })
	case *ast.KeyValueExpr:
		return isQuotingErr(pass, lt, x.Key) || isQuotingErr(pass, lt, x.Value)
	case *ast.CallExpr:
		if callFuncLit(pass, lt, x, lt.retQuoting) {
			return true
		}
		return isQuotingParser(callee(pass, x))
	}
	return false
}
