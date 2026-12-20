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

// hubCeilings records the exact baseline for each (hub, build tag).
// Every measured metric must equal its ceiling; lower the ceiling whenever a
// metric decreases, and remove entries for retired hubs or tags.
var hubCeilings = map[hubKey]hubMetrics{
	{rel: "internal/adjudicator", tag: ""}: {
		SyncFields: 8, AtomicFields: 2, ChanFields: 3, MapFields: 25, MutablePkgVars: 5, LocalChan: 6, GoStmts: 1,
	},
	{rel: "internal/adjudicator", tag: "osmiatest"}: {
		SyncFields: 8, AtomicFields: 2, ChanFields: 3, MapFields: 25, MutablePkgVars: 5, LocalChan: 6, GoStmts: 1,
	},
	{rel: "internal/node", tag: ""}: {
		SyncFields: 13, AtomicFields: 10, ChanFields: 10, MapFields: 20, UnexpIfaceFlds: 1, MutablePkgVars: 2, LocalChan: 10,
	},
	{rel: "internal/node", tag: "osmiatest"}: {
		SyncFields: 13, AtomicFields: 21, ChanFields: 10, MapFields: 20, UnexpIfaceFlds: 1, MutablePkgVars: 3, LocalChan: 10,
	},
	{rel: "internal/queryprocessor", tag: ""}: {
		SyncFields: 11, AtomicFields: 9, ChanFields: 2, MapFields: 14, LocalChan: 2, GoStmts: 1,
	},
	{rel: "internal/queryprocessor", tag: "osmiatest"}: {
		SyncFields: 11, AtomicFields: 9, ChanFields: 2, MapFields: 14, LocalChan: 2, GoStmts: 1,
	},
	{rel: "internal/server", tag: ""}: {
		SyncFields: 3, AtomicFields: 5, ChanFields: 6, MapFields: 5, LocalChan: 6, GoStmts: 3,
	},
	{rel: "internal/server", tag: "osmiatest"}: {
		SyncFields: 3, AtomicFields: 5, ChanFields: 6, MapFields: 5, LocalChan: 6, GoStmts: 3,
	},
	{rel: "test/harness/check", tag: ""}: {
		MapFields: 141, MutablePkgVars: 29,
	},
	{rel: "test/harness/check", tag: "osmiatest"}: {
		MapFields: 141, MutablePkgVars: 29,
	},
}

// compareHubMetrics returns a finding for each metric in got that differs from
// want (exceeding it or leaving slack below it).
func compareHubMetrics(rel, tag string, got, want hubMetrics) []string {
	type metricSpec struct {
		name string
		got  int
		want int
	}
	checks := []metricSpec{
		{"sync_fields", got.SyncFields, want.SyncFields},
		{"atomic_fields", got.AtomicFields, want.AtomicFields},
		{"chan_fields", got.ChanFields, want.ChanFields},
		{"map_fields", got.MapFields, want.MapFields},
		{"unexp_iface_fields", got.UnexpIfaceFlds, want.UnexpIfaceFlds},
		{"mutable_pkg_vars", got.MutablePkgVars, want.MutablePkgVars},
		{"local_sync", got.LocalSync, want.LocalSync},
		{"local_chan", got.LocalChan, want.LocalChan},
		{"atomic_calls", got.AtomicCalls, want.AtomicCalls},
		{"once_func_calls", got.OnceFuncCalls, want.OnceFuncCalls},
		{"go_stmts", got.GoStmts, want.GoStmts},
	}
	label := rel
	if tag != "" {
		label += " (build tag " + tag + ")"
	}
	var findings []string
	for _, c := range checks {
		switch {
		case c.got > c.want:
			findings = append(findings, fmt.Sprintf("hub %s %s = %d exceeds ceiling %d", label, c.name, c.got, c.want))
		case c.got < c.want:
			findings = append(findings, fmt.Sprintf("hub %s %s = %d is below ceiling %d; lower the ceiling to %d", label, c.name, c.got, c.want, c.got))
		}
	}
	return findings
}

func staleHubCeilingFindings(buildTags, roots []string, ceilings map[hubKey]hubMetrics) []string {
	expected := make(map[hubKey]bool, len(buildTags)*len(roots))
	for _, tag := range buildTags {
		for _, rel := range roots {
			expected[hubKey{rel: rel, tag: tag}] = true
		}
	}
	var findings []string
	for k := range ceilings {
		if !expected[k] {
			findings = append(findings, fmt.Sprintf("hubCeilings contains stale entry %s (build tag %q)", k.rel, k.tag))
		}
	}
	slices.Sort(findings)
	return findings
}

// checkHubStateless loads all five hub root packages for each build tag in
// buildTags and checks their measured state/concurrency metrics against
// hubCeilings.
func checkHubStateless(rootDir string, buildTags []string) ([]string, error) {
	findings := staleHubCeilingFindings(buildTags, hubRoots, hubCeilings)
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
	directMutated, methodMutated, ptrMethodMutated, aliased := collectPkgVarUsage(pkg, info, files)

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
							walkOwnedType(obj.Type(), pkg, &m, false, map[*types.Named]bool{})
							rhs, hasRHS := valueSpecRHS(vs, i)
							if !isImmutablePkgVar(obj, pkg, rhs, hasRHS, len(vs.Names) > 1 && len(vs.Values) == 1, info, directMutated, methodMutated, ptrMethodMutated, aliased) {
								m.MutablePkgVars++
							}
						}
						for _, val := range vs.Values {
							inspectExprAndBody(val, pkg, info, &m, false)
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
		walkOwnedType(f.Type(), hubPkg, m, true, map[*types.Named]bool{})
	}
}

// walkOwnedType inspects t for sync, x/sync, atomic, channel, map (when
// structField is true), and unexported same-package or non-empty anonymous
// interface types. seen guards only active *types.Named recursion cycles so
// sibling fields of the same type are each counted.
func walkOwnedType(t types.Type, hubPkg *types.Package, m *hubMetrics, structField bool, seen map[*types.Named]bool) {
	if t == nil {
		return
	}
	t = types.Unalias(t)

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
		// Empty interfaces (any / interface{}) carry no behavior to hide state behind.
		if structField && u.NumMethods() > 0 {
			m.UnexpIfaceFlds++
		}
		return
	case *types.Signature:
		// Function parameters and return values do not own state on the struct.
		return
	case *types.Named:
		if seen[u] {
			return
		}
		seen[u] = true
		defer delete(seen, u)

		obj := u.Obj()
		if obj == nil {
			return
		}
		if p := obj.Pkg(); p != nil {
			pp := p.Path()
			base := u
			if u.TypeArgs().Len() > 0 {
				walkTypeArgs(u, hubPkg, m, structField, seen)
				base = u.Origin()
			}
			switch {
			case pp == "sync" || strings.HasPrefix(pp, "golang.org/x/sync/"):
				m.SyncFields++
				return
			case pp == "sync/atomic":
				m.AtomicFields++
				return
			case p == hubPkg:
				if _, isIface := base.Underlying().(*types.Interface); isIface {
					if structField && !obj.Exported() {
						m.UnexpIfaceFlds++
					}
					return
				}
				if _, isStruct := base.Underlying().(*types.Struct); isStruct {
					// Stop at other named structs declared in the same hub
					// package: each declaration's fields are walked once.
					return
				}
				walkOwnedType(base.Underlying(), hubPkg, m, structField, seen)
				return
			default:
				switch under := base.Underlying().(type) {
				case *types.Struct:
					for i := range under.NumFields() {
						f := under.Field(i)
						if !f.Exported() {
							continue
						}
						walkOwnedType(f.Type(), hubPkg, m, structField, seen)
					}
				case *types.Map, *types.Chan, *types.Slice, *types.Array, *types.Pointer:
					walkOwnedType(under, hubPkg, m, structField, seen)
				}
				return
			}
		}
	}
}

func walkTypeArgs(u *types.Named, hubPkg *types.Package, m *hubMetrics, structField bool, seen map[*types.Named]bool) {
	args := u.TypeArgs()
	for i := range args.Len() {
		walkOwnedType(args.At(i), hubPkg, m, structField, seen)
	}
}

// walkLocalSyncType counts sync, x/sync, and sync/atomic types allocated
// directly in a function body (zero-value var, composite literal, new(),
// make(), or package-level constructor result). It stops at named structs in
// hubPkg. seen guards only active *types.Named recursion cycles.
func walkLocalSyncType(t types.Type, hubPkg *types.Package, m *hubMetrics, seen map[*types.Named]bool) {
	if t == nil {
		return
	}
	t = types.Unalias(t)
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
		if seen[u] {
			return
		}
		seen[u] = true
		defer delete(seen, u)

		obj := u.Obj()
		if obj == nil || obj.Pkg() == nil {
			return
		}
		pp := obj.Pkg().Path()
		switch {
		case pp == "sync" || strings.HasPrefix(pp, "golang.org/x/sync/") || pp == "sync/atomic":
			m.LocalSync++
		case obj.Pkg() == hubPkg:
			base := u
			if u.TypeArgs().Len() > 0 {
				args := u.TypeArgs()
				for i := range args.Len() {
					walkLocalSyncType(args.At(i), hubPkg, m, seen)
				}
				base = u.Origin()
			}
			if _, isStruct := base.Underlying().(*types.Struct); !isStruct {
				walkLocalSyncType(base.Underlying(), hubPkg, m, seen)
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
			// Fields are already walked; skip descending into the type declaration.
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
						walkLocalSyncType(t, hubPkg, m, map[*types.Named]bool{})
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
							walkLocalSyncType(args.At(i), hubPkg, m, map[*types.Named]bool{})
						}
						break
					}
				}
				// For non-empty slice, array, and map literals, element composite
				// literals are counted when visited below, so only empty literals
				// are walked here.
				switch u := t.Underlying().(type) {
				case *types.Slice, *types.Array, *types.Map:
					if len(x.Elts) == 0 {
						walkLocalSyncType(u, hubPkg, m, map[*types.Named]bool{})
					}
				case *types.Struct:
					// Anonymous struct literal or sync/x/sync/atomic struct literal.
					walkLocalSyncType(t, hubPkg, m, map[*types.Named]bool{})
				}
			}
		case *ast.CallExpr:
			inspectCall(x, hubPkg, info, m)
		case *ast.SelectorExpr:
			skipSel[x.Sel] = true
			inspectSelectorRef(x, info, m)
		case *ast.Ident:
			if skipSel[x] {
				return true
			}
			// Catch dot-imported sync/atomic, sync.Once*, and AfterFunc functions.
			if fn, ok := info.Uses[x].(*types.Func); ok {
				countFreeFuncRef(fn, m)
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
			inspectSelectorRef(x, info, m)
		case *ast.Ident:
			if skipSel[x] {
				return true
			}
			if fn, ok := info.Uses[x].(*types.Func); ok {
				countFreeFuncRef(fn, m)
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
						walkLocalSyncType(t, hubPkg, m, map[*types.Named]bool{})
					}
				}
			case "new":
				if tv, ok := info.Types[call.Args[0]]; ok && tv.Type != nil {
					walkLocalSyncType(tv.Type, hubPkg, m, map[*types.Named]bool{})
				}
			}
			return
		}
	}
	var fn *types.Func
	if id, ok := fun.(*ast.Ident); ok {
		fn, _ = info.Uses[id].(*types.Func)
	} else if selID := callSelectorIdent(fun); selID != nil {
		fn, _ = info.Uses[selID].(*types.Func)
	}
	if fn == nil || fn.Pkg() == nil || fn.Signature().Recv() != nil {
		return
	}
	pp := fn.Pkg().Path()
	if (pp == "sync" && !isOnceFuncName(fn.Name())) || strings.HasPrefix(pp, "golang.org/x/sync/") || pp == "sync/atomic" {
		walkCallResultSyncTypes(call, hubPkg, info, m)
	}
}

func walkCallResultSyncTypes(call *ast.CallExpr, hubPkg *types.Package, info *types.Info, m *hubMetrics) {
	tv, ok := info.Types[call]
	if !ok || tv.Type == nil {
		return
	}
	if tup, ok := tv.Type.(*types.Tuple); ok {
		for i := range tup.Len() {
			walkLocalSyncType(tup.At(i).Type(), hubPkg, m, map[*types.Named]bool{})
		}
		return
	}
	walkLocalSyncType(tv.Type, hubPkg, m, map[*types.Named]bool{})
}

// inspectSelectorRef counts goroutine-spawning method values/expressions
// (WaitGroup.Go, errgroup.Group.Go/TryGo, and interface or type-parameter
// methods with matching name and signature) via info.Selections and
// package-qualified free function references (sync/atomic, sync.Once*,
// time.AfterFunc, context.AfterFunc) via *types.PkgName. Method calls on
// atomic.* structs go through info.Selections and are never double-counted.
func inspectSelectorRef(sel *ast.SelectorExpr, info *types.Info, m *hubMetrics) {
	if s, ok := info.Selections[sel]; ok {
		if s.Kind() == types.MethodVal || s.Kind() == types.MethodExpr {
			if fn, ok := s.Obj().(*types.Func); ok && isGoroutineMethod(fn) {
				m.GoStmts++
			}
		}
		return
	}
	pkgIdent, ok := ast.Unparen(sel.X).(*ast.Ident)
	if !ok {
		return
	}
	pkgName, ok := info.Uses[pkgIdent].(*types.PkgName)
	if !ok || pkgName.Imported() == nil {
		return
	}
	if fn, ok := info.Uses[sel.Sel].(*types.Func); ok {
		countFreeFuncRef(fn, m)
	}
}

func countFreeFuncRef(fn *types.Func, m *hubMetrics) {
	if fn == nil || fn.Pkg() == nil || fn.Signature().Recv() != nil {
		return
	}
	switch fn.Pkg().Path() {
	case "sync/atomic":
		m.AtomicCalls++
	case "sync":
		if isOnceFuncName(fn.Name()) {
			m.OnceFuncCalls++
		}
	case "time", "context":
		if fn.Name() == "AfterFunc" {
			m.GoStmts++
		}
	}
}

func isGoroutineMethod(fn *types.Func) bool {
	if fn == nil || fn.Signature().Recv() == nil {
		return false
	}
	rt := types.Unalias(fn.Signature().Recv().Type())
	if _, isIface := rt.Underlying().(*types.Interface); isIface {
		return isGoroutineInterfaceMethod(fn.Name(), fn.Signature())
	}
	if fn.Pkg() == nil {
		return false
	}
	if ptr, ok := rt.(*types.Pointer); ok {
		rt = types.Unalias(ptr.Elem())
	}
	named, ok := rt.(*types.Named)
	if !ok || named.Obj() == nil {
		return false
	}
	pp, typeName, methodName := fn.Pkg().Path(), named.Obj().Name(), fn.Name()
	return (pp == "sync" && typeName == "WaitGroup" && methodName == "Go") ||
		(pp == "golang.org/x/sync/errgroup" && typeName == "Group" && (methodName == "Go" || methodName == "TryGo"))
}

func isGoroutineInterfaceMethod(name string, sig *types.Signature) bool {
	if sig.Variadic() || sig.Params().Len() != 1 {
		return false
	}
	arg, ok := types.Unalias(sig.Params().At(0).Type()).(*types.Signature)
	if !ok || arg.Params().Len() != 0 {
		return false
	}
	switch name {
	case "Go":
		if sig.Results().Len() != 0 {
			return false
		}
		if arg.Results().Len() == 0 {
			return true
		}
		return arg.Results().Len() == 1 && isErrorType(arg.Results().At(0).Type())
	case "TryGo":
		return sig.Results().Len() == 1 &&
			isBoolType(sig.Results().At(0).Type()) &&
			arg.Results().Len() == 1 &&
			isErrorType(arg.Results().At(0).Type())
	}
	return false
}

func isErrorType(t types.Type) bool {
	return types.Identical(t, types.Universe.Lookup("error").Type())
}

func isBoolType(t types.Type) bool {
	basic, ok := types.Unalias(t).(*types.Basic)
	return ok && basic.Kind() == types.Bool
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
