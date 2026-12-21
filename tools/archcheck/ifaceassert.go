package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// ifaceAssertAllowEntry permits one exact non-sealed interface-to-interface
// assertion or type-switch case in a single production file.
type ifaceAssertAllowEntry struct {
	file string
	src  string
	dst  string
	why  string
}

var ifaceAssertAllowlist = []ifaceAssertAllowEntry{
	{
		file: "internal/environment/clock/timer.go",
		src:  "internal/environment/clock.Clock",
		dst:  "internal/environment/clock.Timers",
		why:  "optional timer factory implemented by controllable clocks",
	},
	{
		file: "internal/environment/clock/timer.go",
		src:  "internal/environment/clock.Clock",
		dst:  "internal/environment/clock.TimersAt",
		why:  "optional deadline timer factory implemented by controllable clocks",
	},
	{
		file: "internal/process/halt/halt.go",
		src:  "error",
		dst:  "internal/process/halt.singleUnwrapper",
		why:  "standard library single-child error tree unwrapper",
	},
	{
		file: "internal/process/halt/halt.go",
		src:  "error",
		dst:  "internal/process/halt.multiUnwrapper",
		why:  "standard library multi-child error tree unwrapper",
	},
	{
		file: "internal/queryprocessor/sql/exec/group_scatter.go",
		src:  "internal/queryprocessor/sql/exec.ReadContext",
		dst:  "internal/queryprocessor/sql/exec.ShardedTxn",
		why:  "temporary allowance for cross-tenant scattered group reads",
	},
}

type ifaceAssertKey struct {
	file string
	src  string
	dst  string
}

func isProdNonHelperPath(relPkg string) bool {
	if relPkg == "cmd" || strings.HasPrefix(relPkg, "cmd/") {
		return true
	}
	if rel, ok := strings.CutPrefix(relPkg, "internal/"); ok {
		return !isTestOnly(rel)
	}
	return false
}

// checkIfaceAssertsPkgs checks repo-wide anonymous non-empty interface
// assertions and production interface-to-interface assertions (including
// two-step laundering through any). It returns findings and the allowlist keys
// observed across the loaded packages.
func checkIfaceAssertsPkgs(rootDir string, pkgs []*packages.Package, allowlist []ifaceAssertAllowEntry) ([]string, map[ifaceAssertKey]bool, error) {
	files, err := collectLoadedFiles(rootDir, pkgs)
	if err != nil {
		return nil, nil, err
	}
	allowed := make(map[ifaceAssertKey]ifaceAssertAllowEntry, len(allowlist))
	for _, entry := range allowlist {
		allowed[ifaceAssertKey{file: entry.file, src: entry.src, dst: entry.dst}] = entry
	}
	used := map[ifaceAssertKey]bool{}
	var findings []string
	for _, lf := range files {
		prod := !lf.isTestFile && isProdNonHelperPath(lf.relPkg)
		findings = append(findings, checkIfaceAssertsFile(lf, prod, allowed, used)...)
	}
	slices.Sort(findings)
	return findings, used, nil
}

func staleIfaceAssertAllowlistFindings(allowlist []ifaceAssertAllowEntry, used map[ifaceAssertKey]bool) []string {
	var findings []string
	for _, entry := range allowlist {
		k := ifaceAssertKey{file: entry.file, src: entry.src, dst: entry.dst}
		if !used[k] {
			findings = append(findings, fmt.Sprintf("ifaceAssertAllowlist contains stale entry %s: %s -> %s", entry.file, entry.src, entry.dst))
		}
	}
	slices.Sort(findings)
	return findings
}

func checkIfaceAssertsFile(lf loadedFile, prod bool, allowed map[ifaceAssertKey]ifaceAssertAllowEntry, used map[ifaceAssertKey]bool) []string {
	fset := lf.pkg.Fset
	info := lf.pkg.TypesInfo
	var findings []string
	add := func(pos token.Pos, msg string) {
		p := fset.PositionFor(pos, false)
		findings = append(findings, fmt.Sprintf("%s:%d: %s", lf.relFile, p.Line, msg))
	}

	checkTarget := func(pos token.Pos, srcExpr ast.Expr, dstExpr ast.Expr, localVars map[*types.Var][]ast.Expr) {
		dstUn := ast.Unparen(dstExpr)
		dstType := info.TypeOf(dstUn)
		if dstType == nil {
			return
		}
		if _, isAnon := dstUn.(*ast.InterfaceType); isAnon {
			if iface, ok := types.Unalias(dstType).Underlying().(*types.Interface); ok && iface.NumMethods() > 0 {
				add(pos, "type assertion or type-switch case uses a non-empty anonymous interface; use a named interface or method")
				return
			}
		}
		if !prod {
			return
		}
		dst := types.Unalias(dstType)
		if _, isTP := dst.(*types.TypeParam); isTP || !isNonEmptyInterface(dst) {
			return
		}

		rawSrc := info.TypeOf(ast.Unparen(srcExpr))
		if rawSrc == nil {
			return
		}
		rawSrc = types.Unalias(rawSrc)
		if _, isTP := rawSrc.(*types.TypeParam); isTP {
			return
		}

		if isNonEmptyInterface(rawSrc) {
			if isSamePackageSealedUnion(rawSrc, dst) {
				return
			}
			srcName, dstName := relTypeName(rawSrc), relTypeName(dst)
			k := ifaceAssertKey{file: lf.relFile, src: srcName, dst: dstName}
			if _, ok := allowed[k]; ok {
				used[k] = true
				return
			}
			add(pos, fmt.Sprintf("interface-to-interface assertion from %s to %s is forbidden; add a method or sealed union marker", srcName, dstName))
			return
		}

		if !isEmptyInterface(rawSrc) {
			return
		}
		if orig, ok := findLaunderedInterface(srcExpr, info, localVars, map[*types.Var]bool{}); ok {
			add(pos, fmt.Sprintf("laundered interface-to-interface assertion from %s via any to %s is forbidden; add a method or sealed union marker", relTypeName(orig), relTypeName(dst)))
		}
	}

	inspectScope := func(root ast.Node, localVars map[*types.Var][]ast.Expr) {
		ast.Inspect(root, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.TypeAssertExpr:
				if x.Type != nil {
					checkTarget(x.Pos(), x.X, x.Type, localVars)
				}
			case *ast.TypeSwitchStmt:
				srcExpr := typeSwitchExpr(x)
				if srcExpr == nil || x.Body == nil {
					return true
				}
				for _, stmt := range x.Body.List {
					cc, ok := stmt.(*ast.CaseClause)
					if !ok {
						continue
					}
					for _, caseExpr := range cc.List {
						checkTarget(caseExpr.Pos(), srcExpr, caseExpr, localVars)
					}
				}
			}
			return true
		})
	}

	for _, decl := range lf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body != nil {
				inspectScope(d.Body, collectLocalAnySources(d.Body, info))
			}
		case *ast.GenDecl:
			if d.Tok == token.VAR {
				for _, spec := range d.Specs {
					vs := spec.(*ast.ValueSpec)
					for _, val := range vs.Values {
						ast.Inspect(val, func(n ast.Node) bool {
							if fl, ok := n.(*ast.FuncLit); ok {
								inspectScope(fl.Body, collectLocalAnySources(fl.Body, info))
								return false
							}
							if ta, ok := n.(*ast.TypeAssertExpr); ok && ta.Type != nil {
								checkTarget(ta.Pos(), ta.X, ta.Type, nil)
							}
							return true
						})
					}
				}
			}
		}
	}
	return findings
}

func typeSwitchExpr(ts *ast.TypeSwitchStmt) ast.Expr {
	var ta *ast.TypeAssertExpr
	switch a := ts.Assign.(type) {
	case *ast.ExprStmt:
		ta, _ = a.X.(*ast.TypeAssertExpr)
	case *ast.AssignStmt:
		if len(a.Rhs) == 1 {
			ta, _ = a.Rhs[0].(*ast.TypeAssertExpr)
		}
	}
	if ta == nil {
		return nil
	}
	return ta.X
}

func collectLocalAnySources(body *ast.BlockStmt, info *types.Info) map[*types.Var][]ast.Expr {
	sources := map[*types.Var][]ast.Expr{}
	record := func(ident *ast.Ident, rhs ast.Expr) {
		if ident == nil || ident.Name == "_" || rhs == nil {
			return
		}
		var v *types.Var
		if obj, ok := info.Defs[ident].(*types.Var); ok {
			v = obj
		} else if obj, ok := info.Uses[ident].(*types.Var); ok {
			v = obj
		}
		if v == nil || !isEmptyInterface(types.Unalias(v.Type())) {
			return
		}
		sources[v] = append(sources[v], rhs)
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.ValueSpec:
			if len(x.Values) == len(x.Names) {
				for i, name := range x.Names {
					record(name, x.Values[i])
				}
			} else if len(x.Values) == 1 && len(x.Names) >= 1 {
				if ta, ok := ast.Unparen(x.Values[0]).(*ast.TypeAssertExpr); ok && ta.Type != nil {
					record(x.Names[0], ta.X)
				}
			}
		case *ast.AssignStmt:
			if len(x.Rhs) == len(x.Lhs) {
				for i, lhs := range x.Lhs {
					if id, ok := ast.Unparen(lhs).(*ast.Ident); ok {
						record(id, x.Rhs[i])
					}
				}
			} else if len(x.Rhs) == 1 && len(x.Lhs) >= 1 {
				if ta, ok := ast.Unparen(x.Rhs[0]).(*ast.TypeAssertExpr); ok && ta.Type != nil {
					if id, ok := ast.Unparen(x.Lhs[0]).(*ast.Ident); ok {
						record(id, ta.X)
					}
				}
			}
		}
		return true
	})
	return sources
}

// findLaunderedInterface follows empty-interface conversions (any(expr)),
// empty-interface assertions (expr.(any)), and assignments to local empty-
// interface variables to detect a non-type-parameter non-empty interface origin.
func findLaunderedInterface(expr ast.Expr, info *types.Info, localVars map[*types.Var][]ast.Expr, seen map[*types.Var]bool) (types.Type, bool) {
	e := ast.Unparen(expr)
	switch x := e.(type) {
	case *ast.CallExpr:
		if len(x.Args) != 1 {
			return nil, false
		}
		tv, ok := info.Types[x.Fun]
		if !ok || !tv.IsType() || !isEmptyInterface(types.Unalias(tv.Type)) {
			return nil, false
		}
		return checkLaunderedArg(x.Args[0], info, localVars, seen)
	case *ast.TypeAssertExpr:
		if x.Type == nil {
			return nil, false
		}
		dst := info.TypeOf(x.Type)
		if dst == nil || !isEmptyInterface(types.Unalias(dst)) {
			return nil, false
		}
		return checkLaunderedArg(x.X, info, localVars, seen)
	case *ast.Ident:
		v, ok := info.Uses[x].(*types.Var)
		if !ok || v == nil || seen[v] {
			return nil, false
		}
		seen[v] = true
		defer delete(seen, v)
		for _, rhs := range localVars[v] {
			if orig, found := checkLaunderedArg(rhs, info, localVars, seen); found {
				return orig, true
			}
		}
	}
	return nil, false
}

func checkLaunderedArg(arg ast.Expr, info *types.Info, localVars map[*types.Var][]ast.Expr, seen map[*types.Var]bool) (types.Type, bool) {
	t := info.TypeOf(ast.Unparen(arg))
	if t == nil {
		return nil, false
	}
	t = types.Unalias(t)
	if _, isTP := t.(*types.TypeParam); isTP {
		return nil, false
	}
	if isNonEmptyInterface(t) {
		return t, true
	}
	if isEmptyInterface(t) {
		return findLaunderedInterface(arg, info, localVars, seen)
	}
	return nil, false
}

func isEmptyInterface(t types.Type) bool {
	if t == nil {
		return false
	}
	iface, ok := types.Unalias(t).Underlying().(*types.Interface)
	return ok && iface.NumMethods() == 0
}

func isNonEmptyInterface(t types.Type) bool {
	if t == nil {
		return false
	}
	iface, ok := types.Unalias(t).Underlying().(*types.Interface)
	return ok && iface.NumMethods() > 0
}

// isSamePackageSealedUnion reports whether src and dst are named interfaces
// declared in the same package P, dst implements src, and src has an
// unexported 0-parameter, 0-result union-marker method declared in P.
func isSamePackageSealedUnion(src, dst types.Type) bool {
	srcNamed, ok := types.Unalias(src).(*types.Named)
	if !ok || srcNamed.Obj() == nil || srcNamed.Obj().Pkg() == nil {
		return false
	}
	dstNamed, ok := types.Unalias(dst).(*types.Named)
	if !ok || dstNamed.Obj() == nil || dstNamed.Obj().Pkg() == nil {
		return false
	}
	pkg := srcNamed.Obj().Pkg()
	if dstNamed.Obj().Pkg() != pkg {
		return false
	}
	srcIface, ok := srcNamed.Underlying().(*types.Interface)
	if !ok || !types.Implements(dstNamed, srcIface) {
		return false
	}
	for i := range srcIface.NumMethods() {
		m := srcIface.Method(i)
		sig, ok := m.Type().(*types.Signature)
		if !m.Exported() && m.Pkg() == pkg && ok && sig.Params().Len() == 0 && sig.Results().Len() == 0 {
			return true
		}
	}
	return false
}

func relTypeName(t types.Type) string {
	return types.TypeString(types.Unalias(t), func(p *types.Package) string {
		if p == nil {
			return ""
		}
		return strings.TrimPrefix(p.Path(), module+"/")
	})
}
