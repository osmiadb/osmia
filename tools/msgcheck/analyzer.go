package main

import (
	"go/ast"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Analyzer checks error/log sinks, dberr.Named origins, local error-cause
// taint and quoting-parser rules, and call-signature taint within each func.
var Analyzer = newAnalyzer(namedTypes)

func newAnalyzer(named map[pkgType]string) *analysis.Analyzer {
	return &analysis.Analyzer{
		Name:     "msgcheck",
		Doc:      "report non-constant error/log messages, unsafe or data-derived arguments, disallowed error causes, and forbidden //msgcheck:allow directives",
		Requires: []*analysis.Analyzer{inspect.Analyzer},
		Run: func(pass *analysis.Pass) (any, error) {
			checkOrigins(pass, named)
			return run(pass)
		},
	}
}

func run(pass *analysis.Pass) (any, error) {
	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}
	strict := checksQuotingAndFmt(pass.Pkg.Path())
	report := func(e ast.Expr, msg string) {
		if a := hasAllowance(pass, allowed, e); a != nil {
			a.used = true
			return
		}
		pass.Reportf(e.Pos(), "%s", msg)
	}
	pass.ResultOf[inspect.Analyzer].(*inspector.Inspector).Preorder([]ast.Node{(*ast.FuncDecl)(nil)}, func(n ast.Node) {
		fd := n.(*ast.FuncDecl)
		if fd.Body == nil || isTestFile(pass, fd.Pos()) {
			return
		}
		lt := computeLocalTaint(pass, fd.Body)
		ast.Inspect(fd.Body, func(node ast.Node) bool {
			switch x := node.(type) {
			case *ast.CallExpr:
				checkCall(pass, lt, x, strict, report)
			case *ast.ReturnStmt:
				for _, r := range x.Results {
					if strict && isErrorType(pass.TypesInfo.TypeOf(r)) && isQuotingErr(pass, lt, r) {
						report(r, notQuoteErr)
					}
				}
			}
			return true
		})
	})
	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here", directive)
		}
	}
	return nil, nil
}

func computeLocalTaint(pass *analysis.Pass, body *ast.BlockStmt) *localTaint {
	lt := &localTaint{
		vars: map[*types.Var]bool{}, errVars: map[*types.Var]bool{}, quotingVars: map[*types.Var]bool{},
		fields: map[varField]bool{}, funcLits: map[*types.Var][]*ast.FuncLit{}, retTainted: map[*ast.FuncLit]bool{},
	}
	seed := func(v *types.Var) {
		if v != nil && !v.IsField() && isDataType(v.Type()) {
			lt.vars[v] = true
		}
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			if v, ok := pass.TypesInfo.Defs[x].(*types.Var); ok {
				seed(v)
			}
			if v, ok := pass.TypesInfo.Uses[x].(*types.Var); ok {
				seed(v)
			}
		case *ast.FuncLit:
			if x.Type.Params != nil {
				for _, fld := range x.Type.Params.List {
					for _, nm := range fld.Names {
						seed(pass.TypesInfo.Defs[nm].(*types.Var))
					}
				}
			}
		case *ast.AssignStmt:
			for i := 0; i < len(x.Lhs) && len(x.Lhs) == len(x.Rhs); i++ {
				if fl, ok := ast.Unparen(x.Rhs[i]).(*ast.FuncLit); ok {
					if v := directVar(pass, x.Lhs[i]); v != nil {
						lt.funcLits[v] = append(lt.funcLits[v], fl)
					}
				}
			}
		}
		return true
	})
	assign := func(l, rhs ast.Expr, changed *bool) {
		tVal, tErr, tQ := isTaintedExpr(pass, lt, rhs), isTaintedErr(pass, lt, rhs), isQuotingErr(pass, lt, rhs)
		if sel, ok := ast.Unparen(l).(*ast.SelectorExpr); ok {
			if fld, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Var); ok && fld.IsField() && (tVal || tErr) {
				*changed = markField(lt, rootVar(pass, sel.X), fld) || *changed
			}
			return
		}
		v := directVar(pass, l)
		if v == nil {
			return
		}
		if isErrorType(v.Type()) {
			*changed = (tErr && markVar(lt.errVars, v)) || (tQ && markVar(lt.quotingVars, v)) || *changed
			return
		}
		cl, isCL := unwrapCompositeLit(rhs)
		if isCL && isKeyedStructLit(pass, cl) && !isDataType(pass.TypesInfo.TypeOf(cl)) {
			for _, elt := range cl.Elts {
				if kv, ok := elt.(*ast.KeyValueExpr); ok && (isTaintedExpr(pass, lt, kv.Value) || isTaintedErr(pass, lt, kv.Value)) {
					if id, ok := kv.Key.(*ast.Ident); ok {
						if fld, ok := pass.TypesInfo.Uses[id].(*types.Var); ok && fld.IsField() {
							*changed = markField(lt, v, fld) || *changed
						}
					}
				}
			}
			return
		}
		if rv := directVar(pass, rhs); rv != nil && !lt.vars[rv] {
			for k, b := range lt.fields {
				if k.v == rv && b {
					*changed = markField(lt, v, k.field) || *changed
				}
			}
			return
		}
		if tVal {
			*changed = markVar(lt.vars, v) || *changed
		}
	}
	for changed := true; changed; {
		changed = false
		ast.Inspect(body, func(n ast.Node) bool {
			switch s := n.(type) {
			case *ast.AssignStmt:
				for i, l := range s.Lhs {
					if len(s.Rhs) == len(s.Lhs) || len(s.Rhs) == 1 {
						assign(l, s.Rhs[min(i, len(s.Rhs)-1)], &changed)
					}
				}
			case *ast.ValueSpec:
				for i, nm := range s.Names {
					if len(s.Values) > 0 {
						assign(nm, s.Values[min(i, len(s.Values)-1)], &changed)
					}
				}
			case *ast.RangeStmt:
				if isTaintedExpr(pass, lt, s.X) {
					tk, tv := rangeTaintKinds(pass.TypesInfo.TypeOf(s.X))
					changed = (tk && markVar(lt.vars, directVar(pass, s.Key))) || (tv && markVar(lt.vars, directVar(pass, s.Value))) || changed
				}
			case *ast.TypeSwitchStmt:
				if as, ok := s.Assign.(*ast.AssignStmt); ok && len(as.Rhs) == 1 {
					if ta, ok := ast.Unparen(as.Rhs[0]).(*ast.TypeAssertExpr); ok && isTaintedExpr(pass, lt, ta.X) {
						for _, st := range s.Body.List {
							if v, ok := pass.TypesInfo.Implicits[st.(*ast.CaseClause)].(*types.Var); ok {
								changed = markVar(lt.vars, v) || changed
							}
						}
					}
				}
			case *ast.FuncLit:
				ast.Inspect(s.Body, func(fn ast.Node) bool {
					if rs, ok := fn.(*ast.ReturnStmt); ok && !lt.retTainted[s] && slices.ContainsFunc(rs.Results, func(r ast.Expr) bool { return isTaintedExpr(pass, lt, r) }) {
						lt.retTainted[s], changed = true, true
					}
					return true
				})
			case *ast.CallExpr:
				lits := lt.funcLits[directVar(pass, s.Fun)]
				if fl, ok := ast.Unparen(s.Fun).(*ast.FuncLit); ok {
					lits = []*ast.FuncLit{fl}
				}
				for _, fl := range lits {
					var params []*types.Var
					for _, fld := range fl.Type.Params.List {
						for _, nm := range fld.Names {
							params = append(params, pass.TypesInfo.Defs[nm].(*types.Var))
						}
					}
					for i, a := range s.Args {
						if i < len(params) && isTaintedExpr(pass, lt, a) {
							changed = markVar(lt.vars, params[i]) || changed
						}
					}
				}
			}
			return true
		})
	}
	return lt
}

func checkCall(pass *analysis.Pass, lt *localTaint, call *ast.CallExpr, strict bool, report func(ast.Expr, string)) {
	if tv, ok := pass.TypesInfo.Types[call.Fun]; ok && tv.IsType() && len(call.Args) == 1 {
		if isConstMsgType(tv.Type) && !isConstString(pass, call.Args[0]) {
			report(call.Args[0], notConstant)
		}
		return
	}
	fn := callee(pass, call)
	if fn == nil || fn.Pkg() == nil {
		return
	}
	switch {
	case isFunc(fn, dberrPkg, "New") && len(call.Args) >= 2:
		if r, ok := ast.Unparen(call.Args[0]).(*ast.CallExpr); ok && isMethodOpt(callee(pass, r), dberrPkg, "Error", "Reason") {
			pass.Reportf(call.Pos(), "dberr.New with the reason of another *dberr.Error drops the metadata and the cause of that error; call Within on it to put text in front of its message")
		}
		checkMsg(pass, lt, call.Args[1], report)
	case isMethod(fn, dberrPkg, "Error", "Within") && len(call.Args) == 1:
		checkMsg(pass, lt, call.Args[0], report)
	case isFunc(fn, dberrPkg, "Const") && len(call.Args) == 1, isFunc(fn, dberrPkg, "Field") && len(call.Args) == 2:
		if a := call.Args[len(call.Args)-1]; !isConstString(pass, a) && !isConstMsgType(pass.TypesInfo.TypeOf(a)) {
			report(a, notConstant)
		}
	case fn.Pkg().Path() == dberrPkg && fn.Signature().Recv() == nil && slices.Contains([]string{"FieldIdent", "FieldInt", "FieldUint", "FieldMsg"}, fn.Name()) && len(call.Args) == 2:
		checkArg(pass, lt, call.Args[1], report)
	case isFunc(fn, dberrPkg, "Sprintf") && len(call.Args) >= 1:
		if !isConstString(pass, call.Args[0]) && !isConstMsgType(pass.TypesInfo.TypeOf(call.Args[0])) {
			report(call.Args[0], notConstant)
		}
		checkVar(call, call.Args[1:], notAllowed, func(a ast.Expr) { checkArg(pass, lt, a, report) }, report)
	case isMethod(fn, loggingPkg, "Logger", "Debug") && len(call.Args) >= 2:
		checkMsg(pass, lt, call.Args[1], report)
		checkVar(call, call.Args[2:], notAttr, func(a ast.Expr) { checkAttr(pass, lt, a, report) }, report)
	case fn.Pkg().Path() == eventsPkg && fn.Signature().Recv() == nil && returnsRecord(fn):
		for i, a := range call.Args {
			if fn.Name() != "ServerStarted" || i != 2 || !isConfigSettings(pass, lt, a) {
				checkArg(pass, lt, a, report)
			}
		}
	case strict && isFunc(fn, "fmt", "Errorf"):
		for i, a := range call.Args {
			if errArg := isErrorType(pass.TypesInfo.TypeOf(a)); (i > 0 && errArg && isTaintedErr(pass, lt, a)) || (!errArg && isTaintedExpr(pass, lt, a)) {
				report(a, notData)
			}
		}
	case strict && isFunc(fn, "errors", "New") && len(call.Args) == 1 && isTaintedExpr(pass, lt, call.Args[0]):
		report(call.Args[0], notData)
	case strict && isFunc(fn, "errors", "Join"):
		for _, a := range call.Args {
			if isTaintedErr(pass, lt, a) {
				report(a, notData)
			}
		}
	case isCauseSink(fn, len(call.Args)) && isTaintedErr(pass, lt, call.Args[len(call.Args)-1]):
		report(call.Args[len(call.Args)-1], notData)
	}
}

func checkVar(call *ast.CallExpr, args []ast.Expr, msg string, fn func(ast.Expr), report func(ast.Expr, string)) {
	if call.Ellipsis.IsValid() {
		report(call.Args[len(call.Args)-1], msg)
		return
	}
	for _, a := range args {
		fn(a)
	}
}

func checkMsg(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Expr, string)) {
	if isConstString(pass, e) {
		return
	}
	if call, ok := ast.Unparen(e).(*ast.CallExpr); ok && isFuncOpt(callee(pass, call), "fmt", "Sprintf") && len(call.Args) >= 1 && isConstString(pass, call.Args[0]) {
		checkVar(call, call.Args[1:], notAllowed, func(a ast.Expr) { checkArg(pass, lt, a, report) }, report)
		return
	}
	report(e, notConstant)
}

func checkArg(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Expr, string)) {
	if isConstant(pass, e) {
		return
	}
	if isTaintedExpr(pass, lt, e) {
		report(e, notData)
		return
	}
	if t := pass.TypesInfo.TypeOf(e); isSafeArgType(t) {
		return
	} else if b, ok := t.Underlying().(*types.Basic); ok && b.Info()&(types.IsInteger|types.IsFloat|types.IsBoolean) != 0 {
		return
	}
	report(e, notAllowed)
}

func checkAttr(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Expr, string)) {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	fn := callee(pass, call)
	if !ok || fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "log/slog" || fn.Signature().Recv() != nil || !slices.Contains([]string{"Any", "Bool", "Duration", "Float64", "Int", "Int64", "String", "Time", "Uint64"}, fn.Name()) || len(call.Args) != 2 || !isConstString(pass, call.Args[0]) {
		report(e, notAttr)
		return
	}
	checkArg(pass, lt, call.Args[1], report)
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
		if fld, ok := pass.TypesInfo.Uses[x.Sel].(*types.Var); ok && fld.IsField() {
			if rv := rootVar(pass, x.X); rv != nil && lt.fields[varField{rv, fld}] {
				return true
			}
		}
		if cl, ok := unwrapCompositeLit(x.X); ok && isKeyedStructLit(pass, cl) {
			for _, elt := range cl.Elts {
				if kv, ok := elt.(*ast.KeyValueExpr); ok {
					if id, ok := kv.Key.(*ast.Ident); ok && id.Name == x.Sel.Name {
						return isTaintedExpr(pass, lt, kv.Value)
					}
				}
			}
			return false
		}
		return isTaintedExpr(pass, lt, x.X)
	case *ast.CallExpr:
		if tv, ok := pass.TypesInfo.Types[x.Fun]; ok && tv.IsType() {
			return len(x.Args) == 1 && isTaintedExpr(pass, lt, x.Args[0])
		}
		if id, ok := ast.Unparen(x.Fun).(*ast.Ident); ok {
			if b, ok := pass.TypesInfo.Uses[id].(*types.Builtin); ok {
				return !slices.Contains([]string{"len", "cap", "make", "new", "delete", "clear", "close"}, b.Name()) && slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedExpr(pass, lt, a) })
			}
		}
		if fl, ok := ast.Unparen(x.Fun).(*ast.FuncLit); ok && lt.retTainted[fl] || slices.ContainsFunc(lt.funcLits[directVar(pass, x.Fun)], func(fl *ast.FuncLit) bool { return lt.retTainted[fl] }) {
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
			if _, isPkg := pass.TypesInfo.Uses[id].(*types.PkgName); (!isID || !isPkg) && isTaintedExpr(pass, lt, sel.X) {
				return true
			}
		}
		return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedExpr(pass, lt, a) })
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

func isTaintedErr(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	if isQuotingErr(pass, lt, e) {
		return true
	}
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		if v := directVar(pass, x); v != nil && isErrorType(v.Type()) {
			return lt.errVars[v]
		}
		return isTaintedExpr(pass, lt, x)
	case *ast.CallExpr:
		if fn := callee(pass, x); fn != nil && fn.Pkg() != nil {
			if isFunc(fn, "fmt", "Errorf") {
				return slices.ContainsFunc(x.Args, func(a ast.Expr) bool {
					return isErrorType(pass.TypesInfo.TypeOf(a)) && isTaintedErr(pass, lt, a) || !isErrorType(pass.TypesInfo.TypeOf(a)) && isTaintedExpr(pass, lt, a)
				})
			}
			if isFunc(fn, "errors", "New") && len(x.Args) == 1 {
				return isTaintedExpr(pass, lt, x.Args[0])
			}
			if isFunc(fn, "errors", "Join") || isCauseSink(fn, len(x.Args)) {
				return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isTaintedErr(pass, lt, a) })
			}
		}
		return slices.ContainsFunc(x.Args, func(a ast.Expr) bool { return isErrorType(pass.TypesInfo.TypeOf(a)) && isTaintedErr(pass, lt, a) })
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
	switch x := ast.Unparen(e).(type) {
	case *ast.Ident:
		return lt.quotingVars[directVar(pass, x)]
	case *ast.CallExpr:
		return isQuotingParser(callee(pass, x))
	}
	return false
}
