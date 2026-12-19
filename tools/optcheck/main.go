// Command optcheck rejects instantiations of internal/opt.Val whose type
// argument is unsafe.Pointer, a pointer, func, chan, map, interface, or a
// type parameter whose constraint allows only forbidden nilable types.
// Those types have nil as a zero value, so opt.Some(nil) would create a
// second way to represent an absent value. Slices such as []byte remain
// allowed because a nil slice and an empty slice can be distinguished or
// carry different meaning at storage boundaries.
//
// The check walks unaliased types recursively across generic instantiations
// (including generic type aliases, generic containers, composite return
// types, and uncalled instantiated generic wrappers) and non-instantiated
// call results.
//
//	go run ./tools/optcheck ./...
//
// To check the test-only build, set GOFLAGS=-tags=osmiatest.
// The exit code is 0 when no violation is found, 3 when a violation is
// reported, and 1 when the check cannot run.
package main

import (
	"cmp"
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/analysis/singlechecker"
	"golang.org/x/tools/go/ast/inspector"
)

const optPkgPath = "github.com/osmiadb/osmia/internal/opt"

// Analyzer checks that opt.Val, opt.Some, and opt.None are never instantiated
// with unsafe.Pointer, a pointer, func, chan, map, interface, or a type
// parameter constrained to only forbidden nilable types.
var Analyzer = &analysis.Analyzer{
	Name:     "optcheck",
	Doc:      "reject opt.Val instantiations with nilable reference, unsafe.Pointer, or interface types",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

func main() { singlechecker.Main(Analyzer) }

type finding struct {
	pos token.Pos
	msg string
}

func run(pass *analysis.Pass) (any, error) {
	var findings []finding
	reported := map[token.Pos]bool{}
	addFinding := func(pos token.Pos, msg string) {
		if reported[pos] || msg == "" {
			return
		}
		reported[pos] = true
		findings = append(findings, finding{pos: pos, msg: msg})
	}
	reportType := func(pos token.Pos, t types.Type) {
		if reported[pos] {
			return
		}
		if kind, bad := forbiddenOptKind(t); bad {
			addFinding(pos, formatOptMsg(t, kind))
		}
	}

	chk := &optChecker{
		cache:   map[types.Type]string{},
		onStack: map[types.Type]int{},
	}

	for ident, inst := range pass.TypesInfo.Instances {
		obj := pass.TypesInfo.ObjectOf(ident)
		if obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == optPkgPath {
			switch obj.Name() {
			case "Val", "Some", "None":
				if inst.TypeArgs.Len() == 1 {
					reportType(ident.Pos(), inst.TypeArgs.At(0))
				}
				continue
			}
		}
		msg, _ := chk.find(inst.Type)
		addFinding(ident.Pos(), msg)
	}

	// Catch non-instantiated calls returning opt.Val or a composite containing
	// opt.Val instantiated with a forbidden type.
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call := n.(*ast.CallExpr)
		if isInstantiatedCall(pass.TypesInfo, call) {
			return
		}
		tv, ok := pass.TypesInfo.Types[call]
		if !ok || tv.Type == nil {
			return
		}
		msg, _ := chk.find(tv.Type)
		addFinding(call.Pos(), msg)
	})

	slices.SortFunc(findings, func(a, b finding) int {
		if c := cmp.Compare(a.pos, b.pos); c != 0 {
			return c
		}
		return cmp.Compare(a.msg, b.msg)
	})
	for _, f := range findings {
		pass.Reportf(f.pos, "%s", f.msg)
	}
	return nil, nil
}

func formatOptMsg(t types.Type, kind string) string {
	return "opt.Val[" + types.TypeString(t, nil) + "] uses " + kind + " type; nil would be a second way to hold no value"
}

func isOptNamed(t *types.Named, name string) bool {
	obj := t.Obj()
	return obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == optPkgPath && obj.Name() == name
}

func isInstantiatedCall(info *types.Info, call *ast.CallExpr) bool {
	fun := ast.Unparen(call.Fun)
	switch f := fun.(type) {
	case *ast.IndexExpr:
		fun = ast.Unparen(f.X)
	case *ast.IndexListExpr:
		fun = ast.Unparen(f.X)
	}
	var ident *ast.Ident
	switch f := fun.(type) {
	case *ast.Ident:
		ident = f
	case *ast.SelectorExpr:
		ident = f.Sel
	default:
		return false
	}
	_, ok := info.Instances[ident]
	return ok
}

type optChecker struct {
	cache   map[types.Type]string
	onStack map[types.Type]int
	depth   int
}

// find returns a non-empty diagnostic message if any forbidden opt.Val
// instantiation is reachable from t, together with the minimum active stack
// depth of any cycle dependency (0 when none). A clean result is memoized only
// once it does not depend on any ancestor strictly above the current frame.
func (c *optChecker) find(t types.Type) (string, int) {
	if t == nil {
		return "", 0
	}
	t = types.Unalias(t)
	if msg, ok := c.cache[t]; ok {
		return msg, 0
	}
	if d, active := c.onStack[t]; active {
		return "", d
	}
	c.depth++
	myDepth := c.depth
	c.onStack[t] = myDepth
	defer func() {
		delete(c.onStack, t)
		c.depth--
	}()

	minDep := 0
	check := func(sub types.Type) string {
		msg, dep := c.find(sub)
		if msg != "" {
			return msg
		}
		if dep > 0 && (minDep == 0 || dep < minDep) {
			minDep = dep
		}
		return ""
	}

	msg := ""
	switch u := t.(type) {
	case *types.Named:
		if isOptNamed(u, "Val") && u.TypeArgs().Len() == 1 {
			arg := u.TypeArgs().At(0)
			if kind, bad := forbiddenOptKind(arg); bad {
				msg = formatOptMsg(arg, kind)
			} else {
				msg = check(arg)
			}
			break
		}
		for i := range u.TypeArgs().Len() {
			if msg = check(u.TypeArgs().At(i)); msg != "" {
				break
			}
		}
		if msg == "" {
			msg = check(u.Underlying())
		}
		if msg == "" {
			for m := range u.Methods() {
				if msg = check(m.Type()); msg != "" {
					break
				}
			}
		}
	case *types.Pointer:
		msg = check(u.Elem())
	case *types.Slice:
		msg = check(u.Elem())
	case *types.Array:
		msg = check(u.Elem())
	case *types.Chan:
		msg = check(u.Elem())
	case *types.Map:
		if msg = check(u.Key()); msg == "" {
			msg = check(u.Elem())
		}
	case *types.Struct:
		for f := range u.Fields() {
			if msg = check(f.Type()); msg != "" {
				break
			}
		}
	case *types.Tuple:
		for v := range u.Variables() {
			if msg = check(v.Type()); msg != "" {
				break
			}
		}
	case *types.Signature:
		if u.Recv() != nil {
			msg = check(u.Recv().Type())
		}
		if msg == "" {
			msg = check(u.Params())
		}
		if msg == "" {
			msg = check(u.Results())
		}
	case *types.Interface:
		for m := range u.Methods() {
			if msg = check(m.Type()); msg != "" {
				break
			}
		}
		if msg == "" {
			for e := range u.EmbeddedTypes() {
				if msg = check(e); msg != "" {
					break
				}
			}
		}
	case *types.Union:
		for term := range u.Terms() {
			if msg = check(term.Type()); msg != "" {
				break
			}
		}
	}

	if msg != "" {
		c.cache[t] = msg
		return msg, 0
	}
	if minDep == 0 || minDep >= myDepth {
		c.cache[t] = ""
		return "", 0
	}
	return "", minDep
}

func forbiddenOptKind(t types.Type) (string, bool) {
	if t == nil {
		return "", false
	}
	t = types.Unalias(t)
	if tp, isParam := t.(*types.TypeParam); isParam {
		return constraintForbiddenKind(tp.Constraint(), map[types.Type]bool{})
	}
	if _, isIface := t.Underlying().(*types.Interface); isIface {
		return "an interface", true
	}
	return nilableNonInterfaceKind(t.Underlying())
}

func nilableNonInterfaceKind(t types.Type) (string, bool) {
	switch u := t.(type) {
	case *types.Pointer:
		return "a pointer", true
	case *types.Basic:
		if u.Kind() == types.UnsafePointer {
			return "an unsafe.Pointer", true
		}
		return "", false
	case *types.Signature:
		return "a func", true
	case *types.Chan:
		return "a chan", true
	case *types.Map:
		return "a map", true
	default:
		return "", false
	}
}

func constraintForbiddenKind(t types.Type, seen map[types.Type]bool) (string, bool) {
	if t == nil {
		return "", false
	}
	t = types.Unalias(t)
	if seen[t] {
		return "", false
	}
	seen[t] = true
	defer delete(seen, t)

	if tp, isParam := t.(*types.TypeParam); isParam {
		return constraintForbiddenKind(tp.Constraint(), seen)
	}
	switch u := t.Underlying().(type) {
	case *types.Interface:
		for e := range u.EmbeddedTypes() {
			if kind, bad := constraintForbiddenKind(e, seen); bad {
				return kind, true
			}
		}
		return "", false
	case *types.Union:
		if u.Len() == 0 {
			return "", false
		}
		common := ""
		for term := range u.Terms() {
			kind, bad := constraintForbiddenKind(term.Type(), seen)
			if !bad {
				return "", false
			}
			if common == "" {
				common = kind
			} else if common != kind {
				common = "a nilable"
			}
		}
		return common, true
	default:
		return nilableNonInterfaceKind(u)
	}
}
