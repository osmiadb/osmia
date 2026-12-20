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

// hubRoots are the five hub packages whose own state, synchronization,
// goroutine spawns, mutable maps, unexported interface fields, and mutable
// package-level variables stay inside non-increasing ceilings.
var hubRoots = []string{
	"internal/node",
	"internal/adjudicator",
	"internal/server",
	"internal/queryprocessor",
	"test/harness/check",
}

// hubMetrics holds the counted state and concurrency primitives of one hub
// package in one build configuration.
type hubMetrics struct {
	SyncFields     int
	AtomicFields   int
	ChanFields     int
	MapFields      int
	UnexpIfaceFlds int
	MutablePkgVars int
	LocalSync      int
	LocalChan      int
	AtomicCalls    int
	OnceFuncCalls  int
	GoStmts        int
}

type hubKey struct {
	rel string
	tag string
}

// hubCeilings records the exact non-increasing baselines per (hub, build tag).
// Values are populated from live measurements and may only decrease.
var hubCeilings = map[hubKey]hubMetrics{
	{rel: "internal/adjudicator", tag: ""}: {
		SyncFields: 8, AtomicFields: 2, ChanFields: 3, MapFields: 25, MutablePkgVars: 5, LocalChan: 6,
	},
	{rel: "internal/adjudicator", tag: "osmiatest"}: {
		SyncFields: 8, AtomicFields: 2, ChanFields: 3, MapFields: 25, MutablePkgVars: 5, LocalChan: 6,
	},
	{rel: "internal/node", tag: ""}: {
		SyncFields: 13, AtomicFields: 10, ChanFields: 10, MapFields: 20, UnexpIfaceFlds: 1, MutablePkgVars: 2, LocalChan: 10,
	},
	{rel: "internal/node", tag: "osmiatest"}: {
		SyncFields: 13, AtomicFields: 21, ChanFields: 10, MapFields: 20, UnexpIfaceFlds: 1, MutablePkgVars: 3, LocalChan: 10,
	},
	{rel: "internal/queryprocessor", tag: ""}: {
		SyncFields: 11, AtomicFields: 9, ChanFields: 2, MapFields: 14, LocalChan: 2,
	},
	{rel: "internal/queryprocessor", tag: "osmiatest"}: {
		SyncFields: 11, AtomicFields: 9, ChanFields: 2, MapFields: 14, LocalChan: 2,
	},
	{rel: "internal/server", tag: ""}: {
		SyncFields: 3, AtomicFields: 5, ChanFields: 6, MapFields: 5, LocalChan: 6, GoStmts: 3,
	},
	{rel: "internal/server", tag: "osmiatest"}: {
		SyncFields: 3, AtomicFields: 5, ChanFields: 6, MapFields: 5, LocalChan: 6, GoStmts: 3,
	},
	{rel: "test/harness/check", tag: ""}: {
		MapFields: 137, MutablePkgVars: 16,
	},
	{rel: "test/harness/check", tag: "osmiatest"}: {
		MapFields: 137, MutablePkgVars: 16,
	},
}

// compareHubMetrics returns a finding for each metric in got that exceeds max.
func compareHubMetrics(rel, tag string, got, max hubMetrics) []string {
	type metricSpec struct {
		name string
		got  int
		max  int
	}
	checks := []metricSpec{
		{"sync_fields", got.SyncFields, max.SyncFields},
		{"atomic_fields", got.AtomicFields, max.AtomicFields},
		{"chan_fields", got.ChanFields, max.ChanFields},
		{"map_fields", got.MapFields, max.MapFields},
		{"unexp_iface_fields", got.UnexpIfaceFlds, max.UnexpIfaceFlds},
		{"mutable_pkg_vars", got.MutablePkgVars, max.MutablePkgVars},
		{"local_sync", got.LocalSync, max.LocalSync},
		{"local_chan", got.LocalChan, max.LocalChan},
		{"atomic_calls", got.AtomicCalls, max.AtomicCalls},
		{"once_func_calls", got.OnceFuncCalls, max.OnceFuncCalls},
		{"go_stmts", got.GoStmts, max.GoStmts},
	}
	label := rel
	if tag != "" {
		label += " (build tag " + tag + ")"
	}
	var findings []string
	for _, c := range checks {
		if c.got > c.max {
			findings = append(findings, fmt.Sprintf("hub %s %s = %d exceeds ceiling %d", label, c.name, c.got, c.max))
		}
	}
	return findings
}

// checkHubStateless loads all five hub root packages for each build tag in
// buildTags and checks their measured state/concurrency metrics against
// hubCeilings.
func checkHubStateless(rootDir string, buildTags []string) ([]string, error) {
	var findings []string
	for _, tag := range buildTags {
		got, err := measureHubs(rootDir, tag, hubRoots)
		if err != nil {
			return nil, err
		}
		for _, rel := range hubRoots {
			m, ok := got[rel]
			if !ok {
				return nil, fmt.Errorf("stateless: hub package %s (tag %q) was not loaded", rel, tag)
			}
			ceiling, has := hubCeilings[hubKey{rel: rel, tag: tag}]
			if !has {
				findings = append(findings, fmt.Sprintf("hub %s (tag %q) has no ceiling in hubCeilings (measured %+v)", rel, tag, m))
				continue
			}
			findings = append(findings, compareHubMetrics(rel, tag, m, ceiling)...)
		}
	}
	slices.Sort(findings)
	return findings, nil
}

// measureHubs loads each relative package path in rels under rootDir with the
// given build tag and analyzes its non-test files.
func measureHubs(rootDir, tag string, rels []string) (map[string]hubMetrics, error) {
	patterns := make([]string, len(rels))
	for i, rel := range rels {
		patterns[i] = module + "/" + rel
	}
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedImports | packages.NeedDeps | packages.NeedTypes |
			packages.NeedSyntax | packages.NeedTypesInfo,
		Dir:   rootDir,
		Tests: false,
	}
	if tag != "" {
		cfg.BuildFlags = []string{"-tags=" + tag}
	}
	pkgs, err := packages.Load(cfg, patterns...)
	if err != nil {
		return nil, fmt.Errorf("load hub packages (tag %q): %w", tag, err)
	}
	out := make(map[string]hubMetrics, len(pkgs))
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			return nil, fmt.Errorf("load %s (tag %q): %w", p.PkgPath, tag, p.Errors[0])
		}
		rel, ok := strings.CutPrefix(p.PkgPath, module+"/")
		if !ok {
			continue
		}
		out[rel] = analyzeHubPackage(p.Types, p.TypesInfo, p.Syntax)
	}
	return out, nil
}

// analyzeHubPackage inspects one hub package's type-checked non-test ASTs and
// returns its hubMetrics.
//
// Struct and package-level variable type walks expand aliases, pointers,
// slices, arrays, maps, channels, anonymous structs, named non-struct wrappers
// declared in the same hub package, and generic type arguments, while stopping
// at other named structs declared in the same hub package and descending only
// into exported fields of imported structs. That guarantees zero back-pointer
// explosion across intra-hub references.
func analyzeHubPackage(pkg *types.Package, info *types.Info, files []*ast.File) hubMetrics {
	var m hubMetrics
	mutated, aliased := collectPkgVarUsage(pkg, info, files)

	for _, f := range files {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				if d.Tok == token.VAR {
					for _, spec := range d.Specs {
						vs := spec.(*ast.ValueSpec)
						for i, name := range vs.Names {
							if name.Name == "_" {
								continue
							}
							obj, ok := info.Defs[name].(*types.Var)
							if !ok || obj == nil {
								continue
							}
							walkOwnedType(obj.Type(), pkg, &m, false, map[types.Type]bool{})
							rhs, hasRHS := valueSpecRHS(vs, i)
							if !isImmutablePkgVar(obj, rhs, hasRHS, len(vs.Names) > 1 && len(vs.Values) == 1, info, mutated, aliased) {
								m.MutablePkgVars++
							}
							if hasRHS {
								inspectExprAndBody(rhs, pkg, info, &m, false)
							}
						}
					}
				} else if d.Tok == token.TYPE {
					for _, spec := range d.Specs {
						ts := spec.(*ast.TypeSpec)
						obj, ok := info.Defs[ts.Name].(*types.TypeName)
						if !ok || obj == nil || obj.IsAlias() {
							continue
						}
						if st, ok := obj.Type().Underlying().(*types.Struct); ok {
							walkStructFields(st, pkg, &m, true)
						}
					}
				}
			case *ast.FuncDecl:
				if d.Body != nil {
					inspectStmt(d.Body, pkg, info, &m)
				}
			}
		}
	}
	return m
}

// walkStructFields walks every field of st. ownDecl is true when st is a named
// struct declared directly in the hub package (or a local named struct in the
// hub package); for imported structs only exported fields are walked.
func walkStructFields(st *types.Struct, hubPkg *types.Package, m *hubMetrics, ownDecl bool) {
	for i := range st.NumFields() {
		f := st.Field(i)
		if !ownDecl && !f.Exported() {
			continue
		}
		walkOwnedType(f.Type(), hubPkg, m, true, map[types.Type]bool{})
	}
}

// walkOwnedType inspects t for sync, x/sync, atomic, channel, map (when
// structField is true), and unexported same-package interface types.
func walkOwnedType(t types.Type, hubPkg *types.Package, m *hubMetrics, structField bool, seen map[types.Type]bool) {
	if t == nil {
		return
	}
	t = types.Unalias(t)
	if seen[t] {
		return
	}
	seen[t] = true

	switch u := t.(type) {
	case *types.Pointer:
		walkOwnedType(u.Elem(), hubPkg, m, structField, seen)
	case *types.Slice:
		walkOwnedType(u.Elem(), hubPkg, m, structField, seen)
	case *types.Array:
		walkOwnedType(u.Elem(), hubPkg, m, structField, seen)
	case *types.Chan:
		m.ChanFields++
		walkOwnedType(u.Elem(), hubPkg, m, structField, seen)
	case *types.Map:
		if structField {
			m.MapFields++
		}
		walkOwnedType(u.Key(), hubPkg, m, structField, seen)
		walkOwnedType(u.Elem(), hubPkg, m, structField, seen)
	case *types.Struct:
		// Anonymous struct field or variable type: descend all fields.
		for i := range u.NumFields() {
			walkOwnedType(u.Field(i).Type(), hubPkg, m, true, seen)
		}
	case *types.Interface:
		// Ignore empty interfaces (any) and anonymous interfaces here.
		return
	case *types.Signature:
		// Function parameters and return values do not own state on the struct.
		return
	case *types.Named:
		obj := u.Obj()
		if obj == nil {
			return
		}
		if p := obj.Pkg(); p != nil {
			pp := p.Path()
			switch {
			case pp == "sync" || strings.HasPrefix(pp, "golang.org/x/sync/"):
				m.SyncFields++
				walkTypeArgs(u, hubPkg, m, structField, seen)
				return
			case pp == "sync/atomic":
				m.AtomicFields++
				walkTypeArgs(u, hubPkg, m, structField, seen)
				return
			case p == hubPkg:
				if _, isIface := u.Underlying().(*types.Interface); isIface {
					if structField && !obj.Exported() {
						m.UnexpIfaceFlds++
					}
					return
				}
				walkTypeArgs(u, hubPkg, m, structField, seen)
				if _, isStruct := u.Underlying().(*types.Struct); isStruct {
					// Stop at other named structs declared in the same hub
					// package: each declaration's fields are walked once.
					return
				}
				walkOwnedType(u.Underlying(), hubPkg, m, structField, seen)
				return
			default:
				walkTypeArgs(u, hubPkg, m, structField, seen)
				if st, isStruct := u.Underlying().(*types.Struct); isStruct {
					for i := range st.NumFields() {
						f := st.Field(i)
						if !f.Exported() {
							continue
						}
						walkOwnedType(f.Type(), hubPkg, m, structField, seen)
					}
				}
				return
			}
		}
	}
}

func walkTypeArgs(u *types.Named, hubPkg *types.Package, m *hubMetrics, structField bool, seen map[types.Type]bool) {
	args := u.TypeArgs()
	for i := range args.Len() {
		walkOwnedType(args.At(i), hubPkg, m, structField, seen)
	}
}

// walkLocalSyncType counts sync, x/sync, and sync/atomic types allocated
// directly in a function body (zero-value var, composite literal, new(), or
// container element type). It stops at named structs in hubPkg.
func walkLocalSyncType(t types.Type, hubPkg *types.Package, m *hubMetrics, seen map[types.Type]bool) {
	if t == nil {
		return
	}
	t = types.Unalias(t)
	if seen[t] {
		return
	}
	seen[t] = true
	switch u := t.(type) {
	case *types.Pointer:
		walkLocalSyncType(u.Elem(), hubPkg, m, seen)
	case *types.Slice:
		walkLocalSyncType(u.Elem(), hubPkg, m, seen)
	case *types.Array:
		walkLocalSyncType(u.Elem(), hubPkg, m, seen)
	case *types.Map:
		walkLocalSyncType(u.Key(), hubPkg, m, seen)
		walkLocalSyncType(u.Elem(), hubPkg, m, seen)
	case *types.Struct:
		for i := range u.NumFields() {
			walkLocalSyncType(u.Field(i).Type(), hubPkg, m, seen)
		}
	case *types.Named:
		obj := u.Obj()
		if obj == nil || obj.Pkg() == nil {
			return
		}
		pp := obj.Pkg().Path()
		switch {
		case pp == "sync" || strings.HasPrefix(pp, "golang.org/x/sync/") || pp == "sync/atomic":
			m.LocalSync++
		case obj.Pkg() == hubPkg:
			args := u.TypeArgs()
			for i := range args.Len() {
				walkLocalSyncType(args.At(i), hubPkg, m, seen)
			}
			if _, isStruct := u.Underlying().(*types.Struct); !isStruct {
				walkLocalSyncType(u.Underlying(), hubPkg, m, seen)
			}
		}
	}
}

// inspectStmt walks a function body in a non-test hub file, counting local
// struct declarations, local sync/chan allocations, atomic free-function calls,
// sync.OnceFunc/OnceValue/OnceValues calls, and goroutine spawns.
func inspectStmt(root ast.Node, hubPkg *types.Package, info *types.Info, m *hubMetrics) {
	skipSel := map[*ast.Ident]bool{}
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		switch x := n.(type) {
		case *ast.GoStmt:
			m.GoStmts++
		case *ast.TypeSpec:
			if obj, ok := info.Defs[x.Name].(*types.TypeName); ok && obj != nil && !obj.IsAlias() {
				if st, ok := obj.Type().Underlying().(*types.Struct); ok {
					walkStructFields(st, hubPkg, m, true)
				}
			}
			// Keep inspecting nested expressions/types? Fields are already walked.
			return false
		case *ast.ValueSpec:
			if len(x.Values) == 0 {
				for _, name := range x.Names {
					if name.Name == "_" {
						continue
					}
					obj, ok := info.Defs[name].(*types.Var)
					if !ok || obj == nil {
						continue
					}
					t := types.Unalias(obj.Type())
					if _, isChan := t.Underlying().(*types.Chan); isChan {
						m.LocalChan++
					} else {
						walkLocalSyncType(t, hubPkg, m, map[types.Type]bool{})
					}
				}
			}
		case *ast.CompositeLit:
			if tv, ok := info.Types[x]; ok && tv.Type != nil {
				t := types.Unalias(tv.Type)
				// Skip named structs declared in hubPkg (their own declaration
				// is already counted), except their TypeArgs (e.g. box[sync.Mutex]{}).
				if named, ok := t.(*types.Named); ok && named.Obj().Pkg() == hubPkg {
					if _, isStruct := named.Underlying().(*types.Struct); isStruct {
						args := named.TypeArgs()
						for i := range args.Len() {
							walkLocalSyncType(args.At(i), hubPkg, m, map[types.Type]bool{})
						}
						break
					}
				}
				// Wait: avoid double-counting when a composite literal is a slice
				// or map holding composite literal elements (e.g. []sync.Mutex{{}}).
				// For slices/arrays/maps, their element CompositeLits are visited
				// individually below unless empty.
				switch u := t.Underlying().(type) {
				case *types.Slice, *types.Array, *types.Map:
					if len(x.Elts) == 0 {
						walkLocalSyncType(u, hubPkg, m, map[types.Type]bool{})
					}
				case *types.Struct:
					// Anonymous struct literal or sync/x/sync/atomic struct literal.
					walkLocalSyncType(t, hubPkg, m, map[types.Type]bool{})
				}
			}
		case *ast.CallExpr:
			inspectCall(x, hubPkg, info, m)
		case *ast.SelectorExpr:
			skipSel[x.Sel] = true
			inspectPkgSelector(x, info, m)
		case *ast.Ident:
			if skipSel[x] {
				return true
			}
			// Catch dot-imported sync/atomic free functions and sync.Once*.
			if fn, ok := info.Uses[x].(*types.Func); ok && fn.Pkg() != nil && fn.Signature().Recv() == nil {
				switch fn.Pkg().Path() {
				case "sync/atomic":
					m.AtomicCalls++
				case "sync":
					if isOnceFuncName(fn.Name()) {
						m.OnceFuncCalls++
					}
				}
			}
		}
		return true
	})
}

func inspectExprAndBody(expr ast.Expr, hubPkg *types.Package, info *types.Info, m *hubMetrics, includeLit bool) {
	if expr == nil {
		return
	}
	if includeLit {
		inspectStmt(expr, hubPkg, info, m)
		return
	}
	// At package level, skip top-level composite literals and var types
	// already counted by walkOwnedType, but still inspect embedded FuncLits,
	// atomic calls, OnceFunc calls, and GoStmts.
	skipSel := map[*ast.Ident]bool{}
	ast.Inspect(expr, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		switch x := n.(type) {
		case *ast.FuncLit:
			inspectStmt(x.Body, hubPkg, info, m)
			return false
		case *ast.GoStmt:
			m.GoStmts++
		case *ast.CallExpr:
			inspectCall(x, hubPkg, info, m)
		case *ast.SelectorExpr:
			skipSel[x.Sel] = true
			inspectPkgSelector(x, info, m)
		case *ast.Ident:
			if skipSel[x] {
				return true
			}
			if fn, ok := info.Uses[x].(*types.Func); ok && fn.Pkg() != nil && fn.Signature().Recv() == nil {
				switch fn.Pkg().Path() {
				case "sync/atomic":
					m.AtomicCalls++
				case "sync":
					if isOnceFuncName(fn.Name()) {
						m.OnceFuncCalls++
					}
				}
			}
		}
		return true
	})
}

func inspectCall(call *ast.CallExpr, hubPkg *types.Package, info *types.Info, m *hubMetrics) {
	fun := ast.Unparen(call.Fun)
	if id, ok := fun.(*ast.Ident); ok {
		if b, ok := info.Uses[id].(*types.Builtin); ok && len(call.Args) >= 1 {
			switch b.Name() {
			case "make":
				if tv, ok := info.Types[call.Args[0]]; ok && tv.Type != nil {
					t := types.Unalias(tv.Type)
					if _, isChan := t.Underlying().(*types.Chan); isChan {
						m.LocalChan++
					} else {
						walkLocalSyncType(t, hubPkg, m, map[types.Type]bool{})
					}
				}
			case "new":
				if tv, ok := info.Types[call.Args[0]]; ok && tv.Type != nil {
					walkLocalSyncType(tv.Type, hubPkg, m, map[types.Type]bool{})
				}
			}
		}
	}
	// Also count WaitGroup.Go, errgroup.Group.Go, and errgroup.Group.TryGo as
	// goroutine spawns so workers cannot evade *ast.GoStmt.
	selID := callSelectorIdent(fun)
	if selID == nil {
		return
	}
	fn, ok := info.Uses[selID].(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Signature().Recv() == nil {
		return
	}
	rt := types.Unalias(fn.Signature().Recv().Type())
	if ptr, ok := rt.(*types.Pointer); ok {
		rt = types.Unalias(ptr.Elem())
	}
	named, ok := rt.(*types.Named)
	if !ok {
		return
	}
	pp := fn.Pkg().Path()
	name := named.Obj().Name()
	if pp == "sync" && name == "WaitGroup" && fn.Name() == "Go" {
		m.GoStmts++
	} else if pp == "golang.org/x/sync/errgroup" && name == "Group" && (fn.Name() == "Go" || fn.Name() == "TryGo") {
		m.GoStmts++
	}
}

// inspectPkgSelector checks package-qualified references resolving via
// *types.PkgName to "sync/atomic" free functions or sync.OnceFunc/OnceValue/
// OnceValues. Method calls on atomic.* structs have a *types.Var receiver and
// are never double-counted.
func inspectPkgSelector(sel *ast.SelectorExpr, info *types.Info, m *hubMetrics) {
	pkgIdent, ok := ast.Unparen(sel.X).(*ast.Ident)
	if !ok {
		return
	}
	pkgName, ok := info.Uses[pkgIdent].(*types.PkgName)
	if !ok || pkgName.Imported() == nil {
		return
	}
	switch pkgName.Imported().Path() {
	case "sync/atomic":
		if fn, ok := info.Uses[sel.Sel].(*types.Func); ok && fn.Signature().Recv() == nil {
			m.AtomicCalls++
		}
	case "sync":
		if isOnceFuncName(sel.Sel.Name) {
			if fn, ok := info.Uses[sel.Sel].(*types.Func); ok && fn.Signature().Recv() == nil {
				m.OnceFuncCalls++
			}
		}
	}
}

func isOnceFuncName(name string) bool {
	return name == "OnceFunc" || name == "OnceValue" || name == "OnceValues"
}

func callSelectorIdent(fun ast.Expr) *ast.Ident {
	switch f := ast.Unparen(fun).(type) {
	case *ast.SelectorExpr:
		return f.Sel
	case *ast.IndexExpr:
		return callSelectorIdent(f.X)
	case *ast.IndexListExpr:
		return callSelectorIdent(f.X)
	}
	return nil
}

func valueSpecRHS(vs *ast.ValueSpec, i int) (ast.Expr, bool) {
	if len(vs.Values) == len(vs.Names) {
		return vs.Values[i], true
	}
	if len(vs.Values) == 1 && len(vs.Names) > 1 {
		return vs.Values[0], true
	}
	return nil, false
}

// collectPkgVarUsage finds package-level vars in pkg that are mutated directly
// or whose map/slice value escapes into an alias or function call that could
// mutate it.
func collectPkgVarUsage(pkg *types.Package, info *types.Info, files []*ast.File) (mutated, aliased map[*types.Var]bool) {
	mutated = map[*types.Var]bool{}
	aliased = map[*types.Var]bool{}

	isPkgVar := func(e ast.Expr) (*types.Var, bool) {
		id, ok := ast.Unparen(e).(*ast.Ident)
		if !ok {
			return nil, false
		}
		v, ok := info.Uses[id].(*types.Var)
		if !ok || v == nil || v.Pkg() != pkg || v.Parent() != pkg.Scope() {
			return nil, false
		}
		return v, true
	}

	rootVar := func(e ast.Expr) (*types.Var, bool) {
		cur := ast.Unparen(e)
		for {
			switch x := cur.(type) {
			case *ast.IndexExpr:
				cur = ast.Unparen(x.X)
			case *ast.SelectorExpr:
				cur = ast.Unparen(x.X)
			case *ast.StarExpr:
				cur = ast.Unparen(x.X)
			default:
				return isPkgVar(cur)
			}
		}
	}

	readOnlyAllowedArg := func(call *ast.CallExpr, arg ast.Expr) bool {
		fun := ast.Unparen(call.Fun)
		if id, ok := fun.(*ast.Ident); ok {
			if b, ok := info.Uses[id].(*types.Builtin); ok {
				return b.Name() == "len" || b.Name() == "cap"
			}
		}
		if sel := callSelectorIdent(fun); sel != nil {
			if fn, ok := info.Uses[sel].(*types.Func); ok && fn.Pkg() != nil && fn.Signature().Recv() == nil {
				switch fn.Pkg().Path() {
				case "slices":
					switch fn.Name() {
					case "Contains", "ContainsFunc", "Index", "IndexFunc", "Clone", "Equal", "EqualFunc", "Min", "Max", "BinarySearch":
						return true
					case "Concat":
						return true
					}
				case "maps":
					switch fn.Name() {
					case "Keys", "Values", "All", "Clone", "Equal", "EqualFunc":
						return true
					}
				}
			}
		}
		_ = arg
		return false
	}

	// safeUse marks AST identifiers that are only read safely (index target,
	// range target, selector target, or argument to a known read-only helper).
	safeUse := map[*ast.Ident]bool{}
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			if n == nil {
				return false
			}
			switch x := n.(type) {
			case *ast.AssignStmt:
				for _, lhs := range x.Lhs {
					if v, ok := rootVar(lhs); ok {
						mutated[v] = true
					}
				}
			case *ast.IncDecStmt:
				if v, ok := rootVar(x.X); ok {
					mutated[v] = true
				}
			case *ast.UnaryExpr:
				if x.Op == token.AND {
					if v, ok := rootVar(x.X); ok {
						mutated[v] = true
					}
				}
			case *ast.CallExpr:
				fun := ast.Unparen(x.Fun)
				if id, ok := fun.(*ast.Ident); ok {
					if b, ok := info.Uses[id].(*types.Builtin); ok {
						switch b.Name() {
						case "delete", "clear":
							if len(x.Args) > 0 {
								if v, ok := rootVar(x.Args[0]); ok {
									mutated[v] = true
								}
							}
						case "len", "cap":
							if len(x.Args) == 1 {
								if argID, ok := ast.Unparen(x.Args[0]).(*ast.Ident); ok {
									safeUse[argID] = true
								}
							}
						}
						return true
					}
				}
				for _, arg := range x.Args {
					if readOnlyAllowedArg(x, arg) {
						if argID, ok := ast.Unparen(arg).(*ast.Ident); ok {
							safeUse[argID] = true
						}
					}
				}
				if sel := callSelectorIdent(fun); sel != nil {
					if fn, ok := info.Uses[sel].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == "maps" && fn.Signature().Recv() == nil {
						switch fn.Name() {
						case "DeleteFunc", "Copy", "Insert":
							if len(x.Args) > 0 {
								if v, ok := rootVar(x.Args[0]); ok {
									mutated[v] = true
								}
							}
						}
					}
				}
			case *ast.IndexExpr:
				if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
					safeUse[id] = true
				}
			case *ast.RangeStmt:
				if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
					safeUse[id] = true
				}
			case *ast.SliceExpr:
				// Slicing a package-level slice creates an alias to its backing array.
			case *ast.SelectorExpr:
				if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
					safeUse[id] = true
				}
			}
			return true
		})
	}
	// Any reference to a map/slice package var outside safeUse marks it aliased.
	markAliased := func(root ast.Node) {
		ast.Inspect(root, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok || safeUse[id] {
				return true
			}
			v, ok := info.Uses[id].(*types.Var)
			if !ok || v == nil || v.Pkg() != pkg || v.Parent() != pkg.Scope() {
				return true
			}
			if hasMutableContainerType(v.Type()) {
				aliased[v] = true
			}
			return true
		})
	}
	for _, f := range files {
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Body != nil {
					markAliased(d.Body)
				}
			case *ast.GenDecl:
				if d.Tok != token.VAR {
					continue
				}
				for _, spec := range d.Specs {
					for _, val := range spec.(*ast.ValueSpec).Values {
						markAliased(val)
					}
				}
			}
		}
	}
	return mutated, aliased
}

// isImmutablePkgVar reports whether a package-level var is an immutable
// lookup table, sentinel error, or compiled regular expression rather than
// mutable global state.
func isImmutablePkgVar(obj *types.Var, rhs ast.Expr, hasRHS, multiReturn bool, info *types.Info, mutated, aliased map[*types.Var]bool) bool {
	if !hasRHS || multiReturn || mutated[obj] {
		return false
	}
	if hasMutableContainerType(obj.Type()) && aliased[obj] {
		return false
	}
	return isImmutableInit(obj.Type(), rhs, info)
}

func hasMutableContainerType(t types.Type) bool {
	switch types.Unalias(t).Underlying().(type) {
	case *types.Map, *types.Slice:
		return true
	}
	return false
}

func isImmutableInit(t types.Type, expr ast.Expr, info *types.Info) bool {
	expr = ast.Unparen(expr)
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *ast.CompositeLit:
		// Empty composite literals (map[K]V{} or []T{}) are never lookup tables.
		if len(e.Elts) == 0 {
			return false
		}
		return true
	case *ast.CallExpr:
		fun := ast.Unparen(e.Fun)
		sel := callSelectorIdent(fun)
		if sel == nil {
			// Disallow make(), new(), and arbitrary local/IIFE calls.
			return false
		}
		fn, ok := info.Uses[sel].(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Signature().Recv() != nil {
			return false
		}
		pp, name := fn.Pkg().Path(), fn.Name()
		switch {
		case pp == "errors" && name == "New":
			return true
		case pp == "errors" && name == "Join":
			return true
		case pp == "fmt" && name == "Errorf":
			return true
		case pp == "github.com/osmiadb/osmia/internal/dberr" && (name == "New" || name == "NewMsg"):
			return true
		case pp == "regexp" && (name == "MustCompile" || name == "MustCompilePOSIX"):
			return true
		case pp == "slices" && name == "Concat":
			return len(e.Args) > 0
		case pp == "strings" && name == "Split":
			return true
		case pp == "time" && (name == "Date" || name == "Unix"):
			return true
		}
		return false
	case *ast.BasicLit:
		return true
	}
	// Compile-time constant expressions (including type conversions of constants
	// such as int64(unsafe.Sizeof(...))) are immutable values when never mutated.
	if tv, ok := info.Types[expr]; ok && tv.Value != nil {
		return true
	}
	_ = t
	return false
}
