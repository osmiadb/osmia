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
		file: "internal/queryprocessor/sql/bind/statements.go",
		src:  "internal/queryprocessor/sql/syntax.Statement",
		dst:  "S",
		why:  "dispatches each statement kind to the binder method taking its concrete syntax tree type",
	},
	{
		file: "internal/queryprocessor/sql/exec/group_scatter.go",
		src:  "internal/queryprocessor/sql/exec.ReadContext",
		dst:  "internal/queryprocessor/sql/exec.ShardedTxn",
		why:  "optional capability checked on ReadContext to scatter group reads across tenant shard views",
	},
	{
		file: "internal/server/conns.go",
		src:  "any",
		dst:  "net.Conn",
		why:  "context.Context.Value returns any for the HTTP connection stored in ConnContext",
	},
	{
		file: "internal/server/errors.go",
		src:  "any",
		dst:  "google.golang.org/protobuf/reflect/protoreflect.MethodDescriptor",
		why:  "connect.Spec.Schema has type any in connectrpc",
	},
	{
		file: "internal/server/size.go",
		src:  "any",
		dst:  "google.golang.org/protobuf/reflect/protoreflect.ProtoMessage",
		why:  "connect.ServerStream.Receive accepts any in connectrpc",
	},
	{
		file: "internal/storage/filepool/filepool.go",
		src:  "io.Closer",
		dst:  "F",
		why:  "stores open files of heterogeneous caller types including interfaces such as vfs.File in one shared LRU pool",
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
// assertions and production interface-to-interface, empty-interface, and
// type-parameter assertions to non-empty interfaces. It returns findings and
// the allowlist keys observed across the loaded packages.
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

	checkTarget := func(pos token.Pos, srcExpr ast.Expr, dstExpr ast.Expr) {
		dstUn := ast.Unparen(dstExpr)
		dstType := info.TypeOf(dstUn)
		if dstType == nil {
			return
		}
		dst := types.Unalias(dstType)
		if _, isNamed := dst.(*types.Named); !isNamed {
			if iface, ok := dst.(*types.Interface); ok && iface.NumMethods() > 0 {
				add(pos, "type assertion or type-switch case uses a non-empty anonymous interface; use a named interface or method")
				return
			}
		}
		if !prod {
			return
		}
		dstTP, isDstTP := dst.(*types.TypeParam)
		if isDstTP {
			if isStrictlyConcreteTypeParam(dstTP) {
				return
			}
		} else if !isNonEmptyInterface(dst) {
			return
		}

		rawSrc := info.TypeOf(ast.Unparen(srcExpr))
		if rawSrc == nil {
			return
		}
		rawSrc = types.Unalias(rawSrc)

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
			if isDstTP {
				add(pos, fmt.Sprintf("assertion from %s to non-concrete type parameter %s is forbidden; constrain %s to concrete types or use a sealed union marker", srcName, dstName, dstName))
				return
			}
			add(pos, fmt.Sprintf("interface-to-interface assertion from %s to %s is forbidden; add a method or sealed union marker", srcName, dstName))
			return
		}

		_, isSrcTP := rawSrc.(*types.TypeParam)
		if !isSrcTP && !isEmptyInterface(rawSrc) {
			return
		}
		srcName, dstName := relTypeName(rawSrc), relTypeName(dst)
		k := ifaceAssertKey{file: lf.relFile, src: srcName, dst: dstName}
		if _, ok := allowed[k]; ok {
			used[k] = true
			return
		}
		if isDstTP {
			add(pos, fmt.Sprintf("assertion from %s to non-concrete type parameter %s is forbidden; constrain %s to concrete types or use a typed contract", srcName, dstName, dstName))
			return
		}
		add(pos, fmt.Sprintf("assertion from %s to non-empty interface %s is forbidden; use a typed contract or sealed union marker", srcName, dstName))
	}

	inspectScope := func(root ast.Node) {
		ast.Inspect(root, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.TypeAssertExpr:
				if x.Type != nil {
					checkTarget(x.Pos(), x.X, x.Type)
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
						checkTarget(caseExpr.Pos(), srcExpr, caseExpr)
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
				inspectScope(d.Body)
			}
		case *ast.GenDecl:
			if d.Tok == token.VAR {
				for _, spec := range d.Specs {
					vs := spec.(*ast.ValueSpec)
					for _, val := range vs.Values {
						ast.Inspect(val, func(n ast.Node) bool {
							if fl, ok := n.(*ast.FuncLit); ok {
								inspectScope(fl.Body)
								return false
							}
							if ta, ok := n.(*ast.TypeAssertExpr); ok && ta.Type != nil {
								checkTarget(ta.Pos(), ta.X, ta.Type)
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

// isStrictlyConcreteTypeParam reports whether tp's constraint restricts its
// type set strictly to non-interface concrete types (via an explicit concrete
// embedded type, a union whose every term is a non-interface type, or a nested
// embedded interface that is itself strictly concrete).
func isStrictlyConcreteTypeParam(tp *types.TypeParam) bool {
	iface, ok := types.Unalias(tp.Constraint()).Underlying().(*types.Interface)
	if !ok {
		return false
	}
	return isStrictlyConcreteInterface(iface, map[*types.Interface]bool{})
}

func isStrictlyConcreteInterface(iface *types.Interface, seen map[*types.Interface]bool) bool {
	if seen[iface] {
		return false
	}
	seen[iface] = true
	for i := range iface.NumEmbeddeds() {
		emb := types.Unalias(iface.EmbeddedType(i))
		if sub, ok := emb.Underlying().(*types.Interface); ok {
			if isStrictlyConcreteInterface(sub, seen) {
				return true
			}
			continue
		}
		if u, ok := emb.(*types.Union); ok {
			if u.Len() == 0 {
				continue
			}
			allConcrete := true
			for j := range u.Len() {
				if types.IsInterface(u.Term(j).Type()) {
					allConcrete = false
					break
				}
			}
			if allConcrete {
				return true
			}
			continue
		}
		if !types.IsInterface(emb) {
			return true
		}
	}
	return false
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
	u := types.Unalias(t)
	if iface, ok := u.(*types.Interface); ok && iface.NumMethods() == 0 {
		return "any"
	}
	return types.TypeString(u, func(p *types.Package) string {
		if p == nil {
			return ""
		}
		return strings.TrimPrefix(p.Path(), module+"/")
	})
}
