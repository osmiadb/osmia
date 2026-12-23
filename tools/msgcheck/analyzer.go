package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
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
	report := func(n ast.Node, msg string) {
		if a := hasAllowance(pass, allowed, n); a != nil {
			a.used = true
			return
		}
		pass.Reportf(n.Pos(), "%s", msg)
	}
	var pkgSpecs []ast.Node
	var pkgVals []ast.Expr
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Body != nil {
					lt := computeLocalTaint(pass, d.Body)
					checkBody(pass, lt, d.Type, d.Body, strict, report)
				}
			case *ast.GenDecl:
				if d.Tok != token.VAR {
					continue
				}
				for _, spec := range d.Specs {
					vs := spec.(*ast.ValueSpec)
					if len(vs.Values) > 0 {
						pkgSpecs = append(pkgSpecs, vs)
						pkgVals = append(pkgVals, vs.Values...)
					}
				}
			}
		}
	}
	if len(pkgSpecs) > 0 {
		lt := computeLocalTaint(pass, pkgSpecs...)
		for _, val := range pkgVals {
			checkBody(pass, lt, nil, val, strict, report)
		}
	}
	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here", directive)
		}
	}
	return nil, nil
}

func checkBody(pass *analysis.Pass, lt *localTaint, ft *ast.FuncType, root ast.Node, strict bool, report func(ast.Node, string)) {
	ast.Inspect(root, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.FuncLit:
			checkBody(pass, lt, x.Type, x.Body, strict, report)
			return false
		case *ast.CallExpr:
			checkCall(pass, lt, x, strict, report)
		case *ast.ReturnStmt:
			if strict {
				checkReturn(pass, lt, ft, x, report)
			}
		}
		return true
	})
}

func checkReturn(pass *analysis.Pass, lt *localTaint, ft *ast.FuncType, rs *ast.ReturnStmt, report func(ast.Node, string)) {
	if len(rs.Results) == 0 {
		for _, v := range namedResultVars(pass, ft) {
			if isErrorType(v.Type()) && lt.quotingVars[v] {
				report(rs, notQuoteErr)
				return
			}
		}
		return
	}
	for _, r := range rs.Results {
		if hasErrorType(pass.TypesInfo.TypeOf(r)) && isQuotingErr(pass, lt, r) {
			report(r, notQuoteErr)
		}
	}
}

func computeLocalTaint(pass *analysis.Pass, roots ...ast.Node) *localTaint {
	lt := &localTaint{
		vars: map[*types.Var]bool{}, errVars: map[*types.Var]bool{}, quotingVars: map[*types.Var]bool{},
		fields: map[varField]bool{}, quotingFields: map[varField]bool{},
		funcLits: map[*types.Var][]*ast.FuncLit{}, retTainted: map[*ast.FuncLit]bool{},
		retErrTainted: map[*ast.FuncLit]bool{}, retQuoting: map[*ast.FuncLit]bool{},
	}
	seed := func(v *types.Var) {
		if v != nil && !v.IsField() && isDataType(v.Type()) {
			lt.vars[v] = true
		}
	}
	inspectAll := func(fn func(ast.Node) bool) {
		for _, root := range roots {
			ast.Inspect(root, fn)
		}
	}
	inspectAll(func(n ast.Node) bool {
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
						if v, ok := pass.TypesInfo.Defs[nm].(*types.Var); ok {
							seed(v)
						}
					}
				}
			}
		case *ast.AssignStmt:
			for i := 0; i < len(x.Lhs) && len(x.Lhs) == len(x.Rhs); i++ {
				recordFuncLit(pass, lt, x.Lhs[i], x.Rhs[i])
			}
		case *ast.ValueSpec:
			for i := 0; i < len(x.Names) && len(x.Names) == len(x.Values); i++ {
				recordFuncLit(pass, lt, x.Names[i], x.Values[i])
			}
		}
		return true
	})
	assign := func(l, rhs ast.Expr, changed *bool) {
		tVal := isTaintedExpr(pass, lt, rhs) || isMethodValue(pass, rhs) && isTaintedWithFields(pass, lt, rhs)
		tErr, tQ := isTaintedErr(pass, lt, rhs), isQuotingErr(pass, lt, rhs)
		if sel, ok := ast.Unparen(l).(*ast.SelectorExpr); ok {
			if fld, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Var); ok && fld.IsField() {
				rv := rootVar(pass, sel.X)
				c1 := (tVal || tErr) && markField(lt.fields, rv, fld)
				c2 := tQ && markField(lt.quotingFields, rv, fld)
				*changed = c1 || c2 || *changed
			}
			return
		}
		v := rootVar(pass, l)
		if v == nil {
			return
		}
		if isErrorType(v.Type()) {
			c1, c2 := (tErr || hasWholeFieldTaint(pass, lt, rhs)) && markVar(lt.errVars, v), tQ && markVar(lt.quotingVars, v)
			c3 := false
			if u, ok := ast.Unparen(rhs).(*ast.UnaryExpr); ok && u.Op == token.AND {
				c3 = syncAlias(lt, v, aliasVar(pass, u.X))
			}
			*changed = c1 || c2 || c3 || *changed
			return
		}
		cl, isCL := unwrapCompositeLit(rhs)
		if isCL && isKeyedStructLit(pass, cl) && !isDataType(pass.TypesInfo.TypeOf(cl)) {
			for _, elt := range cl.Elts {
				if kv, ok := elt.(*ast.KeyValueExpr); ok {
					if id, ok := kv.Key.(*ast.Ident); ok {
						if fld, ok := pass.TypesInfo.Uses[id].(*types.Var); ok && fld.IsField() {
							c1 := (isTaintedWithFields(pass, lt, kv.Value) || isTaintedErr(pass, lt, kv.Value)) && markField(lt.fields, v, fld)
							c2 := isQuotingErr(pass, lt, kv.Value) && markField(lt.quotingFields, v, fld)
							*changed = c1 || c2 || *changed
						}
					}
				}
			}
			return
		}
		if u, ok := ast.Unparen(rhs).(*ast.UnaryExpr); ok && u.Op == token.AND {
			if rv := aliasVar(pass, u.X); rv != nil {
				c0 := syncAlias(lt, v, rv)
				c1, c2, c3 := tVal && markVar(lt.vars, v), tErr && markVar(lt.errVars, v), tQ && markVar(lt.quotingVars, v)
				*changed = c0 || c1 || c2 || c3 || *changed
				return
			}
		}
		if rv := aliasVar(pass, rhs); rv != nil && !lt.vars[rv] && !tVal && !tErr && !tQ {
			c1, c2 := copyFields(lt.fields, v, rv), copyFields(lt.quotingFields, v, rv)
			*changed = c1 || c2 || *changed
			return
		}
		c1, c2, c3 := tVal && markVar(lt.vars, v), tErr && markVar(lt.errVars, v), tQ && markVar(lt.quotingVars, v)
		*changed = c1 || c2 || c3 || *changed
	}
	for changed := true; changed; {
		changed = false
		inspectAll(func(n ast.Node) bool {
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
					c1 := tk && markVar(lt.vars, directVar(pass, s.Key))
					c2 := tv && markVar(lt.vars, directVar(pass, s.Value))
					changed = c1 || c2 || changed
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
				inspectDirectReturns(s.Body, func(rs *ast.ReturnStmt) {
					for _, r := range rs.Results {
						errR := hasErrorType(pass.TypesInfo.TypeOf(r))
						if !lt.retTainted[s] && isTaintedWithFields(pass, lt, r) {
							lt.retTainted[s], changed = true, true
						}
						if !lt.retErrTainted[s] && errR && isTaintedErrArg(pass, lt, r) {
							lt.retErrTainted[s], changed = true, true
						}
						if !lt.retQuoting[s] && errR && isQuotingErr(pass, lt, r) {
							lt.retQuoting[s], changed = true, true
						}
					}
					if len(rs.Results) == 0 {
						for _, rv := range namedResultVars(pass, s.Type) {
							errR := isErrorType(rv.Type())
							if !lt.retTainted[s] && (lt.vars[rv] || hasTaintedField(lt, rv)) {
								lt.retTainted[s], changed = true, true
							}
							if !lt.retErrTainted[s] && errR && lt.errVars[rv] {
								lt.retErrTainted[s], changed = true, true
							}
							if !lt.retQuoting[s] && errR && lt.quotingVars[rv] {
								lt.retQuoting[s], changed = true, true
							}
						}
					}
				})
			case *ast.CallExpr:
				lits := lt.funcLits[directVar(pass, s.Fun)]
				if fl, ok := ast.Unparen(s.Fun).(*ast.FuncLit); ok {
					lits = []*ast.FuncLit{fl}
				}
				for _, fl := range lits {
					params, variadic := funcLitParams(pass, fl)
					for i, a := range s.Args {
						pi := i
						if variadic && i >= len(params)-1 {
							pi = len(params) - 1
						}
						if pi >= len(params) {
							break
						}
						if rv := aliasVar(pass, a); rv != nil && !lt.vars[rv] && !isTaintedExpr(pass, lt, a) && !isTaintedErr(pass, lt, a) && !isQuotingErr(pass, lt, a) {
							c1, c2 := copyFields(lt.fields, params[pi], rv), copyFields(lt.quotingFields, params[pi], rv)
							changed = c1 || c2 || changed
						} else if isTaintedWithFields(pass, lt, a) {
							changed = markVar(lt.vars, params[pi]) || changed
						}
						if isErrorType(pass.TypesInfo.TypeOf(a)) || s.Ellipsis.IsValid() && i == len(s.Args)-1 && isErrorElemSlice(pass.TypesInfo.TypeOf(a)) {
							c1 := isTaintedErr(pass, lt, a) && markVar(lt.errVars, params[pi])
							c2 := isQuotingErr(pass, lt, a) && markVar(lt.quotingVars, params[pi])
							changed = c1 || c2 || changed
						}
					}
				}
			}
			return true
		})
	}
	return lt
}

func checkCall(pass *analysis.Pass, lt *localTaint, call *ast.CallExpr, strict bool, report func(ast.Node, string)) {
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
				if isOptionalScalarEventArg(pass, lt, a) {
					continue
				}
				checkArg(pass, lt, a, report)
			}
		}
	case strict && isFunc(fn, "fmt", "Errorf"):
		for i, a := range call.Args {
			if errArg := isErrorType(pass.TypesInfo.TypeOf(a)); (i > 0 && errArg && isTaintedErrArg(pass, lt, a)) || (!errArg && isTaintedWithFields(pass, lt, a)) {
				report(a, notData)
			}
		}
	case strict && isFunc(fn, "errors", "New") && len(call.Args) == 1 && isTaintedWithFields(pass, lt, call.Args[0]):
		report(call.Args[0], notData)
	case strict && isFunc(fn, "errors", "Join"):
		for _, a := range call.Args {
			if isTaintedErrArg(pass, lt, a) {
				report(a, notData)
			}
		}
	case isCauseSink(fn, len(call.Args)) && isTaintedErrArg(pass, lt, call.Args[len(call.Args)-1]):
		report(call.Args[len(call.Args)-1], notData)
	}
}

func checkVar(call *ast.CallExpr, args []ast.Expr, msg string, fn func(ast.Expr), report func(ast.Node, string)) {
	if call.Ellipsis.IsValid() {
		report(call.Args[len(call.Args)-1], msg)
		return
	}
	for _, a := range args {
		fn(a)
	}
}

func checkMsg(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Node, string)) {
	if isConstString(pass, e) {
		return
	}
	if call, ok := ast.Unparen(e).(*ast.CallExpr); ok && isFuncOpt(callee(pass, call), "fmt", "Sprintf") && len(call.Args) >= 1 && isConstString(pass, call.Args[0]) {
		checkVar(call, call.Args[1:], notAllowed, func(a ast.Expr) { checkArg(pass, lt, a, report) }, report)
		return
	}
	report(e, notConstant)
}

func isOptionalScalarEventArg(pass *analysis.Pass, lt *localTaint, e ast.Expr) bool {
	p, ok := pass.TypesInfo.TypeOf(e).(*types.Pointer)
	if !ok || isTaintedWithFields(pass, lt, e) {
		return false
	}
	b, ok := p.Elem().Underlying().(*types.Basic)
	return ok && b.Info()&(types.IsInteger|types.IsFloat|types.IsBoolean) != 0
}

func checkArg(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Node, string)) {
	if isConstant(pass, e) {
		return
	}
	if isTaintedWithFields(pass, lt, e) {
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

func checkAttr(pass *analysis.Pass, lt *localTaint, e ast.Expr, report func(ast.Node, string)) {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	fn := callee(pass, call)
	if !ok || fn == nil || fn.Pkg() == nil || fn.Pkg().Path() != "log/slog" || fn.Signature().Recv() != nil || !slices.Contains([]string{"Any", "Bool", "Duration", "Float64", "Int", "Int64", "String", "Time", "Uint64"}, fn.Name()) || len(call.Args) != 2 || !isConstString(pass, call.Args[0]) {
		report(e, notAttr)
		return
	}
	checkArg(pass, lt, call.Args[1], report)
}
