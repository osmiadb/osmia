package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// namedTypes are the types that may implement dberr.Named, by their package
// and their name, with the field from which their IdentName takes the name.
// Each entry is audited: every value of the type that its own package makes
// holds in that field only a name that errors and logs may hold.
//
// The tokens of the generated lists hold only the unexported index i of
// their entry, and IdentName returns the name of that entry of the list.
var namedTypes = map[pkgType]string{
	{moduleInternal + "gen/defs/functions", "Function"}: "i",
	{moduleInternal + "gen/defs/keys", "Kind"}:          "i",
	{moduleInternal + "gen/defs/operators", "Operator"}: "i",
	{moduleInternal + "gen/defs/reasons", "Error"}:      "i",
	{moduleInternal + "gen/defs/sqltypes", "Type"}:      "i",
	{moduleInternal + "gen/defs/statements", "Kind"}:    "i",
	{moduleInternal + "gen/defs/systemviews", "View"}:   "i",
}

// The messages of the findings of the origins of names.
const (
	notNamed  = "the type implements dberr.Named, which only the types of the audited list of tools/msgcheck do, because the name that its IdentName returns goes into errors and log lines"
	notOrigin = "a value of a type that implements dberr.Named is made only in its own package, because a composite literal, a conversion, or a write of its name field outside that package can put any string into the name"
)

// checkOrigins reports each type of the package outside named whose method
// set has IdentName, and so implements dberr.Named, also through an embedded
// field. Outside the package of a type of named, and outside internal/gen, it
// reports each composite literal of the type with an element, each
// conversion to it, and each write of the field that its IdentName returns,
// or each address of that field. No //msgcheck:allow silences these reports.
// It does not check test files.
func checkOrigins(pass *analysis.Pass, named map[pkgType]string) {
	gen := strings.HasPrefix(pass.Pkg.Path(), moduleInternal+"gen/")
	// guarded reports whether t is a type of named that another package
	// declares, or a pointer to one.
	guarded := func(t types.Type) bool {
		k, ok := namedKey(t)
		if !ok || k.pkg == pass.Pkg.Path() {
			return false
		}
		_, ok = named[k]
		return ok
	}
	// nameField reports whether e selects the field that IdentName of a type
	// of named that another package declares returns.
	nameField := func(e ast.Expr) bool {
		sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
		if !ok {
			return false
		}
		s := pass.TypesInfo.Selections[sel]
		if s == nil || s.Kind() != types.FieldVal || s.Obj().Pkg() == nil || s.Obj().Pkg() == pass.Pkg {
			return false
		}
		for k, field := range named {
			if k.pkg != s.Obj().Pkg().Path() || field != s.Obj().Name() {
				continue
			}
			tn, ok := s.Obj().Pkg().Scope().Lookup(k.name).(*types.TypeName)
			if !ok {
				continue
			}
			if st, ok := tn.Type().Underlying().(*types.Struct); ok {
				for f := range st.Fields() {
					if f == s.Obj() {
						return true
					}
				}
			}
		}
		return false
	}
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if ts, ok := n.(*ast.TypeSpec); ok {
				checkNamed(pass, named, ts)
				return true
			}
			if gen {
				return true
			}
			switch n := n.(type) {
			case *ast.CompositeLit:
				// T{} is the zero value, as var x T is, and holds no text.
				if len(n.Elts) > 0 && guarded(pass.TypesInfo.TypeOf(n)) {
					pass.Reportf(n.Pos(), "%s", notOrigin)
				}
			case *ast.CallExpr:
				if tv, ok := pass.TypesInfo.Types[n.Fun]; ok && tv.IsType() && guarded(tv.Type) {
					pass.Reportf(n.Pos(), "%s", notOrigin)
				}
			case *ast.AssignStmt:
				if n.Tok != token.DEFINE {
					for _, l := range n.Lhs {
						if nameField(l) {
							pass.Reportf(l.Pos(), "%s", notOrigin)
						}
					}
				}
			case *ast.RangeStmt:
				if n.Tok == token.ASSIGN {
					for _, l := range []ast.Expr{n.Key, n.Value} {
						if l != nil && nameField(l) {
							pass.Reportf(l.Pos(), "%s", notOrigin)
						}
					}
				}
			case *ast.IncDecStmt:
				if nameField(n.X) {
					pass.Reportf(n.X.Pos(), "%s", notOrigin)
				}
			case *ast.UnaryExpr:
				if n.Op == token.AND && nameField(n.X) {
					pass.Reportf(n.X.Pos(), "%s", notOrigin)
				}
			}
			return true
		})
	}
}

// checkNamed reports the type of ts when it is outside named and its method
// set has IdentName.
func checkNamed(pass *analysis.Pass, named map[pkgType]string, ts *ast.TypeSpec) {
	tn, ok := pass.TypesInfo.Defs[ts.Name].(*types.TypeName)
	if !ok || tn.IsAlias() || types.IsInterface(tn.Type()) {
		return
	}
	if _, ok := named[pkgType{pass.Pkg.Path(), tn.Name()}]; ok {
		return
	}
	if types.NewMethodSet(types.NewPointer(tn.Type())).Lookup(nil, "IdentName") != nil {
		pass.Reportf(ts.Name.Pos(), "%s: %s", tn.Name(), notNamed)
	}
}
