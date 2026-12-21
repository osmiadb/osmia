package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"
)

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
// invoked via a pointer-receiver method (ptrMethodMutated), invoked via any
// pointer-receiver or mutable/pointer-bearing value-receiver method
// (methodMutated), or whose mutable or pointer-bearing value escapes into an
// alias or call.
func collectPkgVarUsage(pkg *types.Package, info *types.Info, files []*ast.File) (directMutated, methodMutated, ptrMethodMutated, aliased map[*types.Var]bool) {
	directMutated = map[*types.Var]bool{}
	methodMutated = map[*types.Var]bool{}
	ptrMethodMutated = map[*types.Var]bool{}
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
					} else if isPtr {
						if v, ok := rootVar(x.X); ok {
							methodMutated[v] = true
							ptrMethodMutated[v] = true
						}
					} else if containsMutableOrPointerType(recvType, map[*types.Named]bool{}) {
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
	return directMutated, methodMutated, ptrMethodMutated, aliased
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
func isImmutablePkgVar(obj *types.Var, pkg *types.Package, rhs ast.Expr, hasRHS, multiReturn bool, info *types.Info, directMutated, methodMutated, ptrMethodMutated, aliased map[*types.Var]bool) bool {
	if obj.Exported() || !hasRHS || multiReturn || directMutated[obj] {
		return false
	}
	kind := classifyImmutableInit(obj.Type(), pkg, rhs, info)
	switch kind {
	case initMutable:
		return false
	case initImmutableHandle:
		if _, isPtr := types.Unalias(obj.Type()).(*types.Pointer); !isPtr && ptrMethodMutated[obj] {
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
		case isImmutableDefsTableCall(t, pp, name, e, info):
			return initImmutableHandle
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

// isImmutableDefsTableCall reports whether call constructs a package-level
// generated defs table struct from a Cases composite literal whose entries
// contain only immutable values (FuncLit closures that do not capture mutable
// state via address-of or bound method values, package-level functions,
// constants, nil, and recursively immutable composite literals) and an element
// type containing no mutable data.
func isImmutableDefsTableCall(t types.Type, pkgPath, name string, call *ast.CallExpr, info *types.Info) bool {
	if !strings.HasPrefix(pkgPath, defsPkgPrefix) {
		return false
	}
	if !strings.HasPrefix(name, "New") || !strings.HasSuffix(name, "Table") {
		return false
	}
	if len(call.Args) != 1 {
		return false
	}
	lit, ok := ast.Unparen(call.Args[0]).(*ast.CompositeLit)
	if !ok {
		return false
	}
	litType, ok := types.Unalias(info.TypeOf(lit)).(*types.Named)
	if !ok || litType.Obj() == nil || litType.Obj().Pkg() == nil ||
		litType.Obj().Pkg().Path() != pkgPath || litType.Obj().Name() != "Cases" {
		return false
	}
	if !compositeLitImmutable(lit, info) {
		return false
	}
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != pkgPath {
		return false
	}
	if _, isStruct := named.Underlying().(*types.Struct); !isStruct {
		return false
	}
	if named.TypeArgs().Len() != 1 {
		return false
	}
	return !containsMutableData(named.TypeArgs().At(0), map[*types.Named]bool{})
}

func compositeLitImmutable(lit *ast.CompositeLit, info *types.Info) bool {
	isStruct := false
	if t := info.TypeOf(lit); t != nil {
		_, isStruct = types.Unalias(t).Underlying().(*types.Struct)
	}
	for _, elt := range lit.Elts {
		if kv, ok := elt.(*ast.KeyValueExpr); ok {
			if !isStruct && !isImmutableTableExpr(kv.Key, info) {
				return false
			}
			if !isImmutableTableExpr(kv.Value, info) {
				return false
			}
			continue
		}
		if !isImmutableTableExpr(elt, info) {
			return false
		}
	}
	return true
}

func isImmutableTableExpr(expr ast.Expr, info *types.Info) bool {
	if expr == nil {
		return false
	}
	e := ast.Unparen(expr)
	switch x := e.(type) {
	case *ast.CallExpr:
		return false
	case *ast.UnaryExpr:
		if x.Op == token.AND {
			return false
		}
		if tv, ok := info.Types[e]; ok && tv.Value != nil {
			return true
		}
		return false
	case *ast.FuncLit:
		return funcLitDoesNotCaptureMutable(x, info)
	case *ast.CompositeLit:
		return compositeLitImmutable(x, info)
	case *ast.BasicLit:
		return true
	case *ast.Ident:
		if tv, ok := info.Types[x]; ok && (tv.IsNil() || tv.Value != nil) {
			return true
		}
		if fn, ok := info.Uses[x].(*types.Func); ok && fn.Signature().Recv() == nil {
			return true
		}
		return false
	case *ast.SelectorExpr:
		if sel, ok := info.Selections[x]; ok {
			// Bound method values capture their receiver value.
			if sel.Kind() == types.MethodVal {
				return false
			}
			// Method expressions refer to functions with no bound receiver.
			return sel.Kind() == types.MethodExpr
		}
		if tv, ok := info.Types[x]; ok && tv.Value != nil {
			return true
		}
		if fn, ok := info.Uses[x.Sel].(*types.Func); ok && fn.Signature().Recv() == nil {
			return true
		}
		return false
	case *ast.IndexExpr:
		// Instantiated package-level generic function values (e.g. f[int]).
		if fn, ok := info.Uses[callFuncIdent(x)].(*types.Func); ok && fn.Signature().Recv() == nil {
			return true
		}
	case *ast.IndexListExpr:
		if fn, ok := info.Uses[callFuncIdent(x)].(*types.Func); ok && fn.Signature().Recv() == nil {
			return true
		}
	}
	if tv, ok := info.Types[e]; ok && tv.Value != nil {
		return true
	}
	return false
}

// funcLitDoesNotCaptureMutable reports whether fl avoids taking the address of
// or binding a method value on any variable declared outside fl.
func funcLitDoesNotCaptureMutable(fl *ast.FuncLit, info *types.Info) bool {
	if fl.Body == nil {
		return true
	}
	start, end := fl.Pos(), fl.End()
	isLocal := func(v *types.Var) bool {
		return v != nil && v.Pos() >= start && v.Pos() <= end
	}
	rootIdent := func(e ast.Expr) *types.Var {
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
			case *ast.Ident:
				v, _ := info.Uses[x].(*types.Var)
				return v
			default:
				return nil
			}
		}
	}
	ok := true
	ast.Inspect(fl.Body, func(n ast.Node) bool {
		if n == nil || !ok {
			return false
		}
		switch x := n.(type) {
		case *ast.UnaryExpr:
			if x.Op == token.AND {
				if v := rootIdent(x.X); v != nil && !isLocal(v) {
					ok = false
					return false
				}
			}
		case *ast.SelectorExpr:
			if sel, found := info.Selections[x]; found && sel.Kind() == types.MethodVal {
				if v := rootIdent(x.X); v != nil && !isLocal(v) {
					ok = false
					return false
				}
			}
		}
		return true
	})
	return ok
}

// containsMutableData matches containsMutableOrPointerType except that
// *types.Signature is permitted for immutable code-dispatch table slots.
func containsMutableData(t types.Type, seen map[*types.Named]bool) bool {
	if t == nil {
		return false
	}
	t = types.Unalias(t)
	switch u := t.(type) {
	case *types.Signature:
		return false
	case *types.Map, *types.Slice, *types.Pointer, *types.Chan, *types.Interface:
		return true
	case *types.Basic:
		return u.Kind() == types.UnsafePointer
	case *types.Array:
		return containsMutableData(u.Elem(), seen)
	case *types.Struct:
		for i := range u.NumFields() {
			if containsMutableData(u.Field(i).Type(), seen) {
				return true
			}
		}
		return false
	case *types.Tuple:
		for i := range u.Len() {
			if containsMutableData(u.At(i).Type(), seen) {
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
				if containsMutableData(args.At(i), seen) {
					return true
				}
			}
			base = u.Origin()
		}
		return containsMutableData(base.Underlying(), seen)
	}
	return false
}
