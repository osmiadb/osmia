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
	directMutated, methodMutated, aliased := collectPkgVarUsage(pkg, info, files)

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
							if !isImmutablePkgVar(obj, pkg, rhs, hasRHS, len(vs.Names) > 1 && len(vs.Values) == 1, info, directMutated, methodMutated, aliased) {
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
// (WaitGroup.Go, errgroup.Group.Go/TryGo) via info.Selections and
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
	if fn == nil || fn.Pkg() == nil || fn.Signature().Recv() == nil {
		return false
	}
	rt := types.Unalias(fn.Signature().Recv().Type())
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

type readOnlyMode int

const (
	readOnlyNone readOnlyMode = iota
	readOnlyScalar
	readOnlyKeys
	readOnlyElems
	readOnlyAll
)

// collectPkgVarUsage finds package-level vars in pkg that are mutated directly
// (assignment, inc/dec, address-of, delete/clear, or mutating maps helpers),
// mutated via a pointer-receiver or mutable-container method, or whose mutable
// or pointer-bearing value escapes into an alias or call.
func collectPkgVarUsage(pkg *types.Package, info *types.Info, files []*ast.File) (directMutated, methodMutated, aliased map[*types.Var]bool) {
	directMutated = map[*types.Var]bool{}
	methodMutated = map[*types.Var]bool{}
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
			case *ast.SliceExpr:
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

	callReadOnlyMode := func(call *ast.CallExpr) readOnlyMode {
		fun := ast.Unparen(call.Fun)
		if sel := callSelectorIdent(fun); sel != nil {
			if fn, ok := info.Uses[sel].(*types.Func); ok && fn.Pkg() != nil && fn.Signature().Recv() == nil {
				switch fn.Pkg().Path() {
				case "slices":
					switch fn.Name() {
					case "Contains", "Index", "Equal", "Min", "Max", "BinarySearch":
						return readOnlyScalar
					case "ContainsFunc", "IndexFunc", "Clone", "EqualFunc", "Concat":
						return readOnlyElems
					}
				case "maps":
					switch fn.Name() {
					case "Equal":
						return readOnlyScalar
					case "Keys":
						return readOnlyKeys
					case "Values":
						return readOnlyElems
					case "All", "Clone", "EqualFunc":
						return readOnlyAll
					}
				}
			}
		}
		return readOnlyNone
	}

	isSafeReadOnlyArg := func(mode readOnlyMode, arg ast.Expr) bool {
		switch mode {
		case readOnlyNone:
			return false
		case readOnlyScalar:
			return true
		case readOnlyKeys:
			if m, ok := types.Unalias(info.TypeOf(arg)).Underlying().(*types.Map); ok {
				return !containsMutableOrPointerType(m.Key(), map[*types.Named]bool{})
			}
			return false
		case readOnlyElems:
			switch u := types.Unalias(info.TypeOf(arg)).Underlying().(type) {
			case *types.Slice:
				return !containsMutableOrPointerType(u.Elem(), map[*types.Named]bool{})
			case *types.Map:
				return !containsMutableOrPointerType(u.Elem(), map[*types.Named]bool{})
			}
			return false
		case readOnlyAll:
			if m, ok := types.Unalias(info.TypeOf(arg)).Underlying().(*types.Map); ok {
				return !containsMutableOrPointerType(m.Key(), map[*types.Named]bool{}) &&
					!containsMutableOrPointerType(m.Elem(), map[*types.Named]bool{})
			}
			return false
		}
		return false
	}

	// safeUse marks AST identifiers that are only read safely (index returning
	// an immutable value, range binding immutable values, immutable FieldVal
	// selector, or argument to a read-only helper).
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
						directMutated[v] = true
					}
				}
			case *ast.IncDecStmt:
				if v, ok := rootVar(x.X); ok {
					directMutated[v] = true
				}
			case *ast.UnaryExpr:
				if x.Op == token.AND {
					if v, ok := rootVar(x.X); ok {
						directMutated[v] = true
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
									directMutated[v] = true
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
				mode := callReadOnlyMode(x)
				for _, arg := range x.Args {
					if isSafeReadOnlyArg(mode, arg) {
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
									directMutated[v] = true
								}
							}
						}
					}
				}
			case *ast.IndexExpr:
				resType := info.TypeOf(x)
				if resType != nil && containsMutableOrPointerType(resType, map[*types.Named]bool{}) {
					if v, ok := rootVar(x.X); ok {
						aliased[v] = true
					}
				} else if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
					safeUse[id] = true
				}
			case *ast.RangeStmt:
				exposesMutable := rangeExprExposesMutable(x.Key, info) || rangeExprExposesMutable(x.Value, info)
				if exposesMutable {
					if v, ok := rootVar(x.X); ok {
						aliased[v] = true
					}
				} else if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
					safeUse[id] = true
				}
			case *ast.SliceExpr:
				// Slicing a package-level slice or array creates an alias to its backing store.
				if resType := info.TypeOf(x); resType != nil {
					if _, isSlice := types.Unalias(resType).Underlying().(*types.Slice); isSlice {
						if v, ok := rootVar(x.X); ok {
							aliased[v] = true
						}
					}
				}
			case *ast.SelectorExpr:
				sel, ok := info.Selections[x]
				if !ok {
					return true
				}
				switch sel.Kind() {
				case types.FieldVal:
					if containsMutableOrPointerType(sel.Type(), map[*types.Named]bool{}) {
						if v, ok := rootVar(x.X); ok {
							aliased[v] = true
						}
					} else if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
						safeUse[id] = true
					}
				case types.MethodVal:
					fn, ok := sel.Obj().(*types.Func)
					if !ok {
						return true
					}
					recv := fn.Signature().Recv()
					if recv == nil {
						return true
					}
					recvType := types.Unalias(recv.Type())
					ptr, isPtr := recvType.(*types.Pointer)
					if isPtr && isRegexpType(ptr.Elem()) && fn.Name() == "Longest" {
						if v, ok := rootVar(x.X); ok {
							directMutated[v] = true
						}
					} else if isPtr || containsMutableOrPointerType(recvType, map[*types.Named]bool{}) {
						if v, ok := rootVar(x.X); ok {
							methodMutated[v] = true
						}
					} else if id, ok := ast.Unparen(x.X).(*ast.Ident); ok {
						safeUse[id] = true
					}
				case types.MethodExpr:
					// Receiver is a type expression; any variable passed to the
					// resulting function is analyzed at its argument site.
				}
			}
			return true
		})
	}
	// Any reference to a mutable or pointer-bearing package var outside
	// safeUse marks it aliased.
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
			if containsMutableOrPointerType(v.Type(), map[*types.Named]bool{}) {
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
	return directMutated, methodMutated, aliased
}

func isRegexpType(t types.Type) bool {
	named, ok := types.Unalias(t).(*types.Named)
	return ok && named.Obj() != nil && named.Obj().Pkg() != nil &&
		named.Obj().Pkg().Path() == "regexp" && named.Obj().Name() == "Regexp"
}

func rangeExprExposesMutable(expr ast.Expr, info *types.Info) bool {
	if expr == nil {
		return false
	}
	if id, ok := ast.Unparen(expr).(*ast.Ident); ok && id.Name == "_" {
		return false
	}
	t := info.TypeOf(expr)
	return t != nil && containsMutableOrPointerType(t, map[*types.Named]bool{})
}

type initKind int

const (
	initMutable initKind = iota
	initImmutableValue
	initImmutableHandle
)

// isImmutablePkgVar reports whether a package-level var is an immutable
// lookup table, sentinel error, or compiled regular expression rather than
// mutable global state.
func isImmutablePkgVar(obj *types.Var, pkg *types.Package, rhs ast.Expr, hasRHS, multiReturn bool, info *types.Info, directMutated, methodMutated, aliased map[*types.Var]bool) bool {
	if obj.Exported() || !hasRHS || multiReturn || directMutated[obj] {
		return false
	}
	kind := classifyImmutableInit(obj.Type(), pkg, rhs, info)
	switch kind {
	case initMutable:
		return false
	case initImmutableHandle:
		if _, isPtr := types.Unalias(obj.Type()).(*types.Pointer); !isPtr && methodMutated[obj] {
			return false
		}
		return true
	case initImmutableValue:
		return !methodMutated[obj] && !aliased[obj]
	}
	return false
}

// containsMutableOrPointerType reports whether t is or recursively contains a
// map, slice, pointer, unsafe.Pointer, chan, interface, or function type.
func containsMutableOrPointerType(t types.Type, seen map[*types.Named]bool) bool {
	if t == nil {
		return false
	}
	t = types.Unalias(t)
	switch u := t.(type) {
	case *types.Map, *types.Slice, *types.Pointer, *types.Chan, *types.Interface, *types.Signature:
		return true
	case *types.Basic:
		return u.Kind() == types.UnsafePointer
	case *types.Array:
		return containsMutableOrPointerType(u.Elem(), seen)
	case *types.Struct:
		for i := range u.NumFields() {
			if containsMutableOrPointerType(u.Field(i).Type(), seen) {
				return true
			}
		}
		return false
	case *types.Tuple:
		for i := range u.Len() {
			if containsMutableOrPointerType(u.At(i).Type(), seen) {
				return true
			}
		}
		return false
	case *types.Named:
		if seen[u] {
			return false
		}
		seen[u] = true
		defer delete(seen, u)
		base := u
		if u.TypeArgs().Len() > 0 {
			args := u.TypeArgs()
			for i := range args.Len() {
				if containsMutableOrPointerType(args.At(i), seen) {
					return true
				}
			}
			base = u.Origin()
		}
		return containsMutableOrPointerType(base.Underlying(), seen)
	}
	return false
}

// hasSamePkgMethods reports whether t or any type nested within t is a named
// type declared in pkg that has any method (value or pointer receiver).
func hasSamePkgMethods(t types.Type, pkg *types.Package, seen map[*types.Named]bool) bool {
	if t == nil {
		return false
	}
	t = types.Unalias(t)
	switch u := t.(type) {
	case *types.Array:
		return hasSamePkgMethods(u.Elem(), pkg, seen)
	case *types.Slice:
		return hasSamePkgMethods(u.Elem(), pkg, seen)
	case *types.Pointer:
		return hasSamePkgMethods(u.Elem(), pkg, seen)
	case *types.Map:
		return hasSamePkgMethods(u.Key(), pkg, seen) || hasSamePkgMethods(u.Elem(), pkg, seen)
	case *types.Struct:
		for i := range u.NumFields() {
			if hasSamePkgMethods(u.Field(i).Type(), pkg, seen) {
				return true
			}
		}
		return false
	case *types.Named:
		if seen[u] {
			return false
		}
		seen[u] = true
		defer delete(seen, u)
		if u.Obj() != nil && u.Obj().Pkg() == pkg && u.NumMethods() > 0 {
			return true
		}
		base := u
		if u.TypeArgs().Len() > 0 {
			args := u.TypeArgs()
			for i := range args.Len() {
				if hasSamePkgMethods(args.At(i), pkg, seen) {
					return true
				}
			}
			base = u.Origin()
		}
		return hasSamePkgMethods(base.Underlying(), pkg, seen)
	}
	return false
}

func isImmutableCompositeLit(t types.Type, lit *ast.CompositeLit, pkg *types.Package) bool {
	if len(lit.Elts) == 0 || hasSamePkgMethods(t, pkg, map[*types.Named]bool{}) {
		return false
	}
	switch u := types.Unalias(t).Underlying().(type) {
	case *types.Map:
		return !containsMutableOrPointerType(u.Key(), map[*types.Named]bool{}) &&
			!containsMutableOrPointerType(u.Elem(), map[*types.Named]bool{})
	case *types.Slice:
		return !containsMutableOrPointerType(u.Elem(), map[*types.Named]bool{})
	case *types.Array:
		return !containsMutableOrPointerType(u.Elem(), map[*types.Named]bool{})
	case *types.Struct:
		return !containsMutableOrPointerType(u, map[*types.Named]bool{})
	}
	return false
}

func classifyImmutableInit(t types.Type, pkg *types.Package, expr ast.Expr, info *types.Info) initKind {
	expr = ast.Unparen(expr)
	if expr == nil {
		return initMutable
	}
	switch e := expr.(type) {
	case *ast.CompositeLit:
		if isImmutableCompositeLit(t, e, pkg) {
			return initImmutableValue
		}
		return initMutable
	case *ast.CallExpr:
		fun := ast.Unparen(e.Fun)
		sel := callSelectorIdent(fun)
		if sel == nil {
			// Disallow make(), new(), and arbitrary local/IIFE calls.
			return initMutable
		}
		fn, ok := info.Uses[sel].(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Signature().Recv() != nil {
			return initMutable
		}
		pp, name := fn.Pkg().Path(), fn.Name()
		switch {
		case pp == "errors" && (name == "New" || name == "Join"):
			return initImmutableHandle
		case pp == "fmt" && name == "Errorf":
			return initImmutableHandle
		case pp == "github.com/osmiadb/osmia/internal/dberr" && (name == "New" || name == "NewMsg"):
			return initImmutableHandle
		case pp == "regexp" && (name == "MustCompile" || name == "MustCompilePOSIX"):
			return initImmutableHandle
		case pp == "time" && (name == "Date" || name == "Unix"):
			return initImmutableHandle
		case pp == "slices" && name == "Concat":
			if len(e.Args) == 0 {
				return initMutable
			}
			if sl, ok := types.Unalias(t).Underlying().(*types.Slice); ok &&
				!containsMutableOrPointerType(sl.Elem(), map[*types.Named]bool{}) {
				return initImmutableValue
			}
			return initMutable
		case pp == "strings" && name == "Split":
			return initImmutableValue
		}
		return initMutable
	case *ast.BasicLit:
		return initImmutableValue
	}
	// Compile-time constant expressions (including type conversions of constants
	// such as int64(unsafe.Sizeof(...))) are immutable values when never mutated.
	if tv, ok := info.Types[expr]; ok && tv.Value != nil {
		return initImmutableValue
	}
	return initMutable
}
