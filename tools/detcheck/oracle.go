package main

import (
	"go/ast"
	"go/types"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// moduleTest is the prefix of test packages checked for oracle determinism.
const moduleTest = "github.com/osmiadb/osmia/test/"

// oracleRoots are the trees under test/ in which detcheck enforces the
// oracle determinism profile.
var oracleRoots = []string{
	"harness/sqlmodel",
	"harness/history",
	"harness/workload",
	"harness/check",
	"rangegen",
	"querygen",
}

// oracleAllowedRandFuncs are the package-level constructors of math/rand and
// math/rand/v2 that produce a caller-seeded generator.
var oracleAllowedRandFuncs = []string{"New", "NewPCG"}

// isOraclePkg reports whether pkgPath is a non-test oracle package under
// oracleRoots.
func isOraclePkg(pkgPath string) bool {
	if strings.HasSuffix(pkgPath, ".test") || strings.HasSuffix(pkgPath, "_test") {
		return false
	}
	rel, ok := strings.CutPrefix(pkgPath, moduleTest)
	if !ok {
		return false
	}
	return slices.ContainsFunc(oracleRoots, func(root string) bool {
		return rel == root || strings.HasPrefix(rel, root+"/")
	})
}

// isDisallowedOracleRandFunc reports whether fn is a disallowed function or
// method from randPkgs. For math/rand and math/rand/v2, methods and the
// explicit seeded constructors (oracleAllowedRandFuncs) are allowed; for
// crypto/rand and hash/maphash, every function and method is disallowed.
func isDisallowedOracleRandFunc(fn *types.Func) bool {
	if fn.Pkg() == nil {
		return false
	}
	pkg := fn.Pkg().Path()
	if !slices.Contains(randPkgs, pkg) {
		return false
	}
	if pkg == "math/rand" || pkg == "math/rand/v2" {
		if fn.Signature().Recv() != nil {
			return false
		}
		return !slices.Contains(oracleAllowedRandFuncs, fn.Name())
	}
	return true
}

// checkOracle checks non-test files of an oracle package so every failure
// reproduces identically from its seed. It forbids //detcheck:allow, rejects
// every *types.Map range statement, rejects unsorted maps.Keys/Values/All and
// map-order callbacks, rejects non-deterministic encoding/json/v2 and protobuf
// marshaling, and rejects crypto/rand, hash/maphash, and unseeded top-level
// math/rand or math/rand/v2 functions while allowing rand.New, rand.NewPCG,
// rand.PCG, and methods on *rand.Rand.
func checkOracle(pass *analysis.Pass) error {
	allowed, err := allowances(pass)
	if err != nil {
		return err
	}
	for _, a := range allowed {
		pass.Reportf(a.pos, "%s is not allowed in %s", directive, pass.Pkg.Path())
	}

	// sorted and checkedCallIdent are keyed by unique *ast.Ident pointers so
	// no mutable state is shared across sibling statements or branches.
	sorted := map[*ast.Ident]bool{}
	checkedCallIdent := map[*ast.Ident]bool{}

	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	filter := []ast.Node{
		(*ast.File)(nil),
		(*ast.RangeStmt)(nil),
		(*ast.CallExpr)(nil),
		(*ast.Ident)(nil),
	}
	insp.Nodes(filter, func(n ast.Node, push bool) bool {
		if !push {
			return true
		}
		switch n := n.(type) {
		case *ast.File:
			return !isTestFile(pass, n.Pos())
		case *ast.RangeStmt:
			if t := pass.TypesInfo.TypeOf(n.X); t != nil && isMap(t) {
				pass.Reportf(n.X.Pos(), "an oracle package ranges over no map, because the order of a map changes from run to run; range over the sorted keys, as in slices.Sorted(maps.Keys(m))")
			}
		case *ast.CallExpr:
			id := funcIdent(n.Fun)
			if it := sortedIterator(pass, n); it != nil {
				sorted[it] = true
			}
			if it := containsIterator(pass, n); it != nil {
				sorted[it] = true
			}
			switch {
			case isFunc(pass, id, "maps", mapCallbacks):
				checkedCallIdent[id] = true
				pass.Reportf(n.Pos(), "an oracle package calls no maps.%s, because it visits entries in map order", id.Name)
			case isMethod(pass, id, "sync", "Map", []string{"Range"}):
				checkedCallIdent[id] = true
				pass.Reportf(n.Pos(), "an oracle package calls no sync.Map.Range, because its iteration order changes from run to run")
			case isMethod(pass, id, "reflect", "Value", reflectMapMethods):
				checkedCallIdent[id] = true
				pass.Reportf(n.Pos(), "an oracle package calls no reflect.Value.%s, because the order of a map changes from run to run", id.Name)
			case isFunc(pass, id, "google.golang.org/protobuf/proto", []string{"Marshal"}):
				checkedCallIdent[id] = true
				pass.Reportf(n.Pos(), "an oracle package calls no proto.Marshal, because its output can change from run to run; use proto.MarshalOptions{Deterministic: true}.Marshal")
			case isMethod(pass, id, "google.golang.org/protobuf/proto", "MarshalOptions", protoMarshalMethods):
				checkedCallIdent[id] = true
				if !hasDeterministicMarshalOption(pass, n.Fun) {
					pass.Reportf(n.Pos(), "an oracle package calls proto.MarshalOptions only with Deterministic: true, because otherwise its output can change from run to run")
				}
			case isFunc(pass, id, "encoding/json/v2", jsonMarshalers):
				checkedCallIdent[id] = true
				if !hasDeterministicJSONOption(pass, n, id) {
					pass.Reportf(n.Pos(), "an oracle package calls encoding/json/v2.%s only with json.Deterministic(true), because otherwise map key order can change from run to run", id.Name)
				}
			case id != nil:
				if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && isDisallowedOracleRandFunc(fn) {
					checkedCallIdent[id] = true
					pass.Reportf(n.Pos(), "an oracle package calls no %s.%s, because its result changes from run to run", fn.Pkg().Path(), fn.Name())
				}
			}
		case *ast.Ident:
			if checkedCallIdent[n] {
				break
			}
			switch {
			case isFunc(pass, n, "maps", mapIterators) && !sorted[n]:
				pass.Reportf(n.Pos(), "an oracle package uses maps.%s only as slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp), slices.Sorted(maps.Values(m)), or slices.Contains(slices.Collect(maps.Keys|Values(m)), v), because the order of a map changes from run to run", n.Name)
			case isFunc(pass, n, "maps", mapCallbacks):
				pass.Reportf(n.Pos(), "an oracle package uses no maps.%s, because it visits entries in map order", n.Name)
			case isMethod(pass, n, "sync", "Map", []string{"Range"}):
				pass.Reportf(n.Pos(), "an oracle package uses no sync.Map.Range, because its iteration order changes from run to run")
			case isMethod(pass, n, "reflect", "Value", reflectMapMethods):
				pass.Reportf(n.Pos(), "an oracle package uses no reflect.Value.%s, because the order of a map changes from run to run", n.Name)
			case isFunc(pass, n, "encoding/json/v2", jsonMarshalers):
				pass.Reportf(n.Pos(), "an oracle package uses encoding/json/v2.%s only in a direct call with json.Deterministic(true), because otherwise map key order can change from run to run", n.Name)
			case isFunc(pass, n, "google.golang.org/protobuf/proto", []string{"Marshal"}):
				pass.Reportf(n.Pos(), "an oracle package uses no proto.Marshal, because its output can change from run to run; use proto.MarshalOptions{Deterministic: true}.Marshal")
			case isMethod(pass, n, "google.golang.org/protobuf/proto", "MarshalOptions", protoMarshalMethods):
				pass.Reportf(n.Pos(), "an oracle package uses proto.MarshalOptions.%s only in a direct call with Deterministic: true, because otherwise its output can change from run to run", n.Name)
			case isCryptoRandVar(pass, n):
				pass.Reportf(n.Pos(), "an oracle package uses no crypto/rand.%s, because its result changes from run to run", n.Name)
			default:
				if fn, ok := pass.TypesInfo.Uses[n].(*types.Func); ok && isDisallowedOracleRandFunc(fn) {
					pass.Reportf(n.Pos(), "an oracle package uses no %s.%s, because its result changes from run to run", fn.Pkg().Path(), fn.Name())
				}
			}
		}
		return true
	})
	return nil
}
