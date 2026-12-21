package main

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// mapIterators are the functions of the package maps that yield entries of a
// map in map iteration order.
var mapIterators = []string{"Keys", "Values", "All"}

// mapCallbacks are functions of the package maps that invoke a caller
// function in map iteration order.
var mapCallbacks = []string{"DeleteFunc", "EqualFunc"}

// protoMarshalMethods are methods of proto.MarshalOptions whose output can
// depend on map iteration order unless Deterministic: true is set.
var protoMarshalMethods = []string{"Marshal", "MarshalAppend", "MarshalState"}

// reflectMapMethods are methods of reflect.Value that visit map entries in
// map iteration order.
var reflectMapMethods = []string{"MapRange", "MapKeys", "Seq", "Seq2"}

// randPkgs are standard library packages whose functions or methods draw from
// random or process-seeded sources.
var randPkgs = []string{"math/rand", "math/rand/v2", "crypto/rand", "hash/maphash"}

// jsonMarshalers are the functions of encoding/json/v2 that serialize Go
// values and default to non-deterministic map key order unless
// json.Deterministic(true) is in effect.
var jsonMarshalers = []string{"Marshal", "MarshalWrite", "MarshalEncode"}

// jsonSafeOptionSetters are the option constructors of encoding/json/v2 whose
// returned Options never modify the Deterministic property.
var jsonSafeOptionSetters = []string{
	"FormatNilMapAsNull",
	"FormatNilSliceAsNull",
	"MatchCaseInsensitiveNames",
	"OmitZeroStructFields",
	"RejectUnknownMembers",
	"StringifyNumbers",
	"WithMarshalers",
	"WithUnmarshalers",
}

// runtimeGCCallbacks are functions of package runtime whose callbacks run at
// garbage-collection time.
var runtimeGCCallbacks = []string{"SetFinalizer", "AddCleanup"}

// reflectAddrMethods are methods of reflect.Value that expose runtime memory
// addresses.
var reflectAddrMethods = []string{"Pointer", "UnsafeAddr"}

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	return strings.HasSuffix(position(pass, pos).Filename, "_test.go")
}

// position returns the file and the line of pos as they are in the file.
func position(pass *analysis.Pass, pos token.Pos) token.Position {
	return pass.Fset.PositionFor(pos, false)
}

// hasDeterministicMarshalOption reports whether fun is a selector whose
// receiver is a proto.MarshalOptions composite literal setting
// Deterministic: true.
func hasDeterministicMarshalOption(pass *analysis.Pass, fun ast.Expr) bool {
	sel, ok := ast.Unparen(fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	lit, ok := ast.Unparen(sel.X).(*ast.CompositeLit)
	if !ok {
		return false
	}
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "Deterministic" {
			if tv, ok := pass.TypesInfo.Types[kv.Value]; ok && tv.Value != nil {
				return constant.BoolVal(tv.Value)
			}
		}
	}
	return false
}

type jsonDetEffect uint8

const (
	jsonDetUnchanged jsonDetEffect = iota
	jsonDetTrue
	jsonDetMayUnset
)

// hasDeterministicJSONOption reports whether call, a call to an
// encoding/json/v2 marshaling function identified by id, sets
// json.Deterministic(true) without any later option argument able to override
// it.
func hasDeterministicJSONOption(pass *analysis.Pass, call *ast.CallExpr, id *ast.Ident) bool {
	if call.Ellipsis.IsValid() || id == nil {
		return false
	}
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	if !ok {
		return false
	}
	params := fn.Signature().Params()
	if params.Len() == 0 {
		return false
	}
	optStart := params.Len() - 1
	if len(call.Args) <= optStart {
		return false
	}
	det := false
	for _, arg := range call.Args[optStart:] {
		switch evalJSONOption(pass, arg) {
		case jsonDetTrue:
			det = true
		case jsonDetMayUnset:
			det = false
		case jsonDetUnchanged:
		}
	}
	return det
}

// evalJSONOption classifies how one encoding/json/v2 Options argument affects
// the Deterministic property under JoinOptions left-to-right precedence.
func evalJSONOption(pass *analysis.Pass, expr ast.Expr) jsonDetEffect {
	expr = ast.Unparen(expr)
	if tv, ok := pass.TypesInfo.Types[expr]; ok {
		if b, isBasic := tv.Type.(*types.Basic); isBasic && b.Kind() == types.UntypedNil {
			return jsonDetUnchanged
		}
	}
	call, ok := expr.(*ast.CallExpr)
	if !ok || call.Ellipsis.IsValid() {
		return jsonDetMayUnset
	}
	id := funcIdent(call.Fun)
	switch {
	case isFunc(pass, id, "encoding/json/v2", []string{"Deterministic"}):
		if len(call.Args) == 1 {
			if tv, ok := pass.TypesInfo.Types[call.Args[0]]; ok && tv.Value != nil && constant.BoolVal(tv.Value) {
				return jsonDetTrue
			}
		}
		return jsonDetMayUnset
	case isFunc(pass, id, "encoding/json/v2", []string{"JoinOptions"}):
		eff := jsonDetUnchanged
		for _, arg := range call.Args {
			switch evalJSONOption(pass, arg) {
			case jsonDetTrue:
				eff = jsonDetTrue
			case jsonDetMayUnset:
				eff = jsonDetMayUnset
			case jsonDetUnchanged:
			}
		}
		return eff
	case isFunc(pass, id, "encoding/json/v2", jsonSafeOptionSetters):
		return jsonDetUnchanged
	case id != nil:
		if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == "encoding/json/jsontext" && fn.Signature().Recv() == nil && !strings.HasPrefix(fn.Name(), "Default") {
			return jsonDetUnchanged
		}
	}
	return jsonDetMayUnset
}

// sortedIterator returns the map iterator that call passes directly to a
// total-order sorter: maps.Keys in slices.Sorted(maps.Keys(m)) or
// slices.SortedFunc(maps.Keys(m), cmp), and maps.Values in
// slices.Sorted(maps.Values(m)). It returns nil for any other call.
func sortedIterator(pass *analysis.Pass, call *ast.CallExpr) *ast.Ident {
	if len(call.Args) == 0 {
		return nil
	}
	arg, ok := ast.Unparen(call.Args[0]).(*ast.CallExpr)
	if !ok {
		return nil
	}
	id, argID := funcIdent(call.Fun), funcIdent(arg.Fun)
	if isFunc(pass, id, "slices", []string{"Sorted", "SortedFunc"}) && isFunc(pass, argID, "maps", []string{"Keys"}) ||
		isFunc(pass, id, "slices", []string{"Sorted"}) && isFunc(pass, argID, "maps", []string{"Values"}) {
		return argID
	}
	return nil
}

// containsIterator returns the maps.Keys or maps.Values identifier when call
// is slices.Contains(slices.Collect(maps.Keys|Values(m)), target) without
// ellipsis arguments. It returns nil for any other call.
func containsIterator(pass *analysis.Pass, call *ast.CallExpr) *ast.Ident {
	if call.Ellipsis.IsValid() || len(call.Args) != 2 {
		return nil
	}
	if !isFunc(pass, funcIdent(call.Fun), "slices", []string{"Contains"}) {
		return nil
	}
	collect, ok := ast.Unparen(call.Args[0]).(*ast.CallExpr)
	if !ok || collect.Ellipsis.IsValid() || len(collect.Args) != 1 {
		return nil
	}
	if !isFunc(pass, funcIdent(collect.Fun), "slices", []string{"Collect"}) {
		return nil
	}
	iterCall, ok := ast.Unparen(collect.Args[0]).(*ast.CallExpr)
	if !ok {
		return nil
	}
	iterID := funcIdent(iterCall.Fun)
	if isFunc(pass, iterID, "maps", []string{"Keys", "Values"}) {
		return iterID
	}
	return nil
}

// funcIdent returns the identifier that names the function of a call: f in
// f(x), pkg.f(x), and pkg.f[T](x). It returns nil for any other expression.
func funcIdent(fun ast.Expr) *ast.Ident {
	switch f := ast.Unparen(fun).(type) {
	case *ast.Ident:
		return f
	case *ast.SelectorExpr:
		return f.Sel
	case *ast.IndexExpr:
		return funcIdent(f.X)
	case *ast.IndexListExpr:
		return funcIdent(f.X)
	}
	return nil
}

// isCryptoRandVar reports whether id refers to a package-level variable of
// crypto/rand (such as crypto/rand.Reader).
func isCryptoRandVar(pass *analysis.Pass, id *ast.Ident) bool {
	if id == nil {
		return false
	}
	v, ok := pass.TypesInfo.Uses[id].(*types.Var)
	return ok && v.Pkg() != nil && v.Pkg().Path() == "crypto/rand" && v.Parent() == v.Pkg().Scope()
}

// isFunc reports whether id refers to one of the package-level functions
// names of the package with the path pkg.
func isFunc(pass *analysis.Pass, id *ast.Ident, pkg string, names []string) bool {
	if id == nil {
		return false
	}
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == pkg && fn.Signature().Recv() == nil && slices.Contains(names, fn.Name())
}

// isMethod reports whether id refers to one of the methods names on type recv
// (or *recv) of the package with the path pkg.
func isMethod(pass *analysis.Pass, id *ast.Ident, pkg, recv string, names []string) bool {
	if id == nil {
		return false
	}
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != pkg || fn.Signature().Recv() == nil || !slices.Contains(names, fn.Name()) {
		return false
	}
	t := fn.Signature().Recv().Type()
	if p, ok := t.(*types.Pointer); ok {
		t = p.Elem()
	}
	named, ok := t.(*types.Named)
	return ok && named.Obj().Name() == recv
}

// isMap reports whether ranging over a value of type t ranges over a map: t
// is a map, or a type parameter whose constraint has a map in its terms.
func isMap(t types.Type) bool {
	if tp, ok := types.Unalias(t).(*types.TypeParam); ok {
		return hasMapTerm(tp.Constraint())
	}
	_, ok := t.Underlying().(*types.Map)
	return ok
}

// hasMapTerm reports whether the type t of a constraint, or of one of its
// terms, is a map.
func hasMapTerm(t types.Type) bool {
	switch u := t.Underlying().(type) {
	case *types.Map:
		return true
	case *types.Union:
		for i := range u.Len() {
			if hasMapTerm(u.Term(i).Type()) {
				return true
			}
		}
	case *types.Interface:
		for i := range u.NumEmbeddeds() {
			if hasMapTerm(u.EmbeddedType(i)) {
				return true
			}
		}
	}
	return false
}
