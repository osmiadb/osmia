package main

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Analyzer reports the code whose result changes from run to run, directly
// or transitively across internal dependencies.
var Analyzer = &analysis.Analyzer{
	Name:      "detcheck",
	Doc:       "report goroutines, select, map-order iteration, non-deterministic protobuf marshaling, and randomness directly or transitively reachable",
	Requires:  []*analysis.Analyzer{inspect.Analyzer},
	FactTypes: []analysis.Fact{(*nonDetFact)(nil), (*pkgNonDetFact)(nil)},
	Run:       run,
}

// nonDetFact marks a function or method that directly or transitively runs
// non-deterministic code without an explicit allowance.
type nonDetFact struct {
	Cause string
}

func (*nonDetFact) AFact()           {}
func (f *nonDetFact) String() string { return f.Cause }

// pkgNonDetFact marks a package whose init function or package-level
// variable initializer directly or transitively runs non-deterministic code.
type pkgNonDetFact struct {
	Cause string
}

func (*pkgNonDetFact) AFact()           {}
func (f *pkgNonDetFact) String() string { return f.Cause }

// moduleInternal is the prefix of internal packages checked for transitive
// determinism.
const moduleInternal = "github.com/osmiadb/osmia/internal/"

// directive begins the comment that allows an async coordination goroutine or
// select outside the state machine and format packages.
const directive = "//detcheck:allow"

// mapIterators are the functions of the package maps that yield entries of a
// map in map iteration order.
var mapIterators = []string{"Keys", "Values", "All"}

// mapCallbacks are functions of the package maps that invoke a caller
// function in map iteration order.
var mapCallbacks = []string{"DeleteFunc", "EqualFunc"}

// randPkgs are standard library packages whose functions draw from random or
// process-seeded sources.
var randPkgs = []string{"math/rand", "math/rand/v2", "crypto/rand", "hash/maphash"}

// place is a line of a file.
type place struct {
	file string
	line int
}

// allowance is one comment that begins with directive.
type allowance struct {
	pos   token.Pos
	alone bool
	used  bool
}

// isTrackedPkg reports whether pkgPath is an internal production package
// whose functions propagate determinism facts. Environment abstractions,
// test kits, generated code, and test-only helper packages are excluded.
func isTrackedPkg(pkgPath string) bool {
	if strings.HasSuffix(pkgPath, ".test") || strings.HasSuffix(pkgPath, "_test") {
		return false
	}
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	switch {
	case strings.HasPrefix(rel, "environment/"),
		strings.HasPrefix(rel, "testkit/"),
		strings.HasPrefix(rel, "gen/"),
		rel == "storage/kv/kvtest",
		rel == "storage/internal/fuzzcheck":
		return false
	}
	return true
}

// strictNoAllow reports whether pkgPath forbids //detcheck:allow even on
// goroutines and select statements.
func strictNoAllow(pkgPath string) bool {
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	return rel == "storage/statemachine" || strings.HasPrefix(rel, "storage/statemachine/") ||
		rel == "format" || strings.HasPrefix(rel, "format/")
}

func run(pass *analysis.Pass) (any, error) {
	if !isTrackedPkg(pass.Pkg.Path()) {
		return nil, nil
	}

	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}

	forbidAllow := strictNoAllow(pass.Pkg.Path())

	type finding struct {
		pos token.Pos
		msg string
	}
	directByFunc := map[*types.Func]finding{}
	var directInit finding

	funcDecls := map[*types.Func]*ast.FuncDecl{}
	var initDecls []*ast.FuncDecl
	var varSpecs []*ast.ValueSpec
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Body == nil {
					continue
				}
				if d.Recv == nil && d.Name.Name == "init" {
					initDecls = append(initDecls, d)
					continue
				}
				if fn, ok := pass.TypesInfo.Defs[d.Name].(*types.Func); ok {
					funcDecls[fn] = d
				}
			case *ast.GenDecl:
				if d.Tok != token.VAR {
					continue
				}
				for _, spec := range d.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						varSpecs = append(varSpecs, vs)
					}
				}
			}
		}
	}

	// sorted holds the identifiers of map iterators that are passed directly
	// to a total-order sorter: slices.Sorted(maps.Keys(m)),
	// slices.SortedFunc(maps.Keys(m), cmp), or slices.Sorted(maps.Values(m)).
	sorted := map[*ast.Ident]bool{}

	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{
		(*ast.FuncDecl)(nil),
		(*ast.GoStmt)(nil),
		(*ast.SelectStmt)(nil),
		(*ast.RangeStmt)(nil),
		(*ast.CallExpr)(nil),
		(*ast.Ident)(nil),
	}

	var curFunc *types.Func
	var inInit bool

	checkAndRecord := func(pos token.Pos, msg string, allowEligible bool) {
		p := position(pass, pos)
		if allowEligible && !forbidAllow {
			if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
				a.used = true
				return
			}
			if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
				a.used = true
				return
			}
		}
		pass.Reportf(pos, "%s", msg)
		if curFunc != nil {
			if _, exists := directByFunc[curFunc]; !exists {
				directByFunc[curFunc] = finding{pos: pos, msg: msg}
			}
		} else if inInit || curFunc == nil {
			if directInit.msg == "" {
				directInit = finding{pos: pos, msg: msg}
			}
		}
	}

	insp.Nodes(nodeFilter, func(n ast.Node, push bool) bool {
		if fd, ok := n.(*ast.FuncDecl); ok {
			if push {
				if isTestFile(pass, fd.Pos()) {
					return false
				}
				if fd.Recv == nil && fd.Name.Name == "init" {
					inInit = true
					curFunc = nil
				} else {
					curFunc, _ = pass.TypesInfo.Defs[fd.Name].(*types.Func)
					inInit = false
				}
			} else {
				curFunc = nil
				inInit = false
			}
			return true
		}
		if !push || isTestFile(pass, n.Pos()) {
			return false
		}
		switch n := n.(type) {
		case *ast.GoStmt:
			checkAndRecord(n.Pos(), "the state machine starts no goroutine, because the order in which goroutines run changes from run to run", true)
		case *ast.SelectStmt:
			checkAndRecord(n.Pos(), "the state machine has no select, because select picks among the ready cases at random", true)
		case *ast.RangeStmt:
			if t := pass.TypesInfo.TypeOf(n.X); t != nil && isMap(t) {
				checkAndRecord(n.X.Pos(), "the state machine ranges over no map, because the order of a map changes from run to run; range over the sorted keys, as in slices.Sorted(maps.Keys(m))", false)
			}
		case *ast.CallExpr:
			id := funcIdent(n.Fun)
			if len(n.Args) > 0 {
				if arg, ok := ast.Unparen(n.Args[0]).(*ast.CallExpr); ok {
					argID := funcIdent(arg.Fun)
					if isFunc(pass, id, "slices", []string{"Sorted", "SortedFunc"}) && isFunc(pass, argID, "maps", []string{"Keys"}) {
						sorted[argID] = true
					} else if isFunc(pass, id, "slices", []string{"Sorted"}) && isFunc(pass, argID, "maps", []string{"Values"}) {
						sorted[argID] = true
					}
				}
			}
			switch {
			case isMethod(pass, id, "sync", "WaitGroup", []string{"Go"}):
				checkAndRecord(n.Pos(), "the state machine starts no goroutine with sync.WaitGroup.Go, because the order in which goroutines run changes from run to run", true)
			case isMethod(pass, id, "golang.org/x/sync/errgroup", "Group", []string{"Go", "TryGo"}):
				checkAndRecord(n.Pos(), "the state machine starts no goroutine with errgroup.Group."+id.Name+", because the order in which goroutines run changes from run to run", true)
			case isFunc(pass, id, "reflect", []string{"Select"}):
				checkAndRecord(n.Pos(), "the state machine has no reflect.Select, because select picks among the ready cases at random", true)
			case isFunc(pass, id, "maps", mapCallbacks):
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no maps.%s, because it visits entries in map order", id.Name), false)
			case isFunc(pass, id, "google.golang.org/protobuf/proto", []string{"Marshal"}):
				checkAndRecord(n.Pos(), "the state machine calls no proto.Marshal, because its output can change from run to run; use proto.MarshalOptions{Deterministic: true}.Marshal", false)
			case isMethod(pass, id, "google.golang.org/protobuf/proto", "MarshalOptions", []string{"Marshal", "MarshalAppend"}):
				if !hasDeterministicMarshalOption(pass, n.Fun) {
					checkAndRecord(n.Pos(), "the state machine calls proto.MarshalOptions only with Deterministic: true, because otherwise its output can change from run to run", false)
				}
			case isMethod(pass, id, "sync", "Map", []string{"Range"}):
				checkAndRecord(n.Pos(), "the state machine calls no sync.Map.Range, because its iteration order changes from run to run", false)
			case isMethod(pass, id, "reflect", "Value", []string{"MapRange", "MapKeys"}):
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no reflect.Value.%s, because the order of a map changes from run to run", id.Name), false)
			case id != nil:
				if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil {
					if slices.Contains(randPkgs, fn.Pkg().Path()) {
						checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no %s.%s, because its result changes from run to run", fn.Pkg().Path(), fn.Name()), false)
					}
					if fn.Pkg().Path() == "uuid" && strings.HasPrefix(fn.Name(), "New") {
						checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no uuid.%s, because the leader generates UUIDs", fn.Name()), false)
					}
				}
			}
		case *ast.Ident:
			if isFunc(pass, n, "maps", mapIterators) && !sorted[n] {
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine uses maps.%s only as slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp), or slices.Sorted(maps.Values(m)), because the order of a map changes from run to run", n.Name), false)
			}
		}
		return true
	})

	// Check imported packages for non-deterministic package initialization.
	var pkgInitCause string
	if directInit.msg != "" {
		p := position(pass, directInit.pos)
		pkgInitCause = fmt.Sprintf("%s at %s:%d", shortReason(directInit.msg), shortPath(p.Filename), p.Line)
	}
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		for _, imp := range f.Imports {
			if pkgName, ok := pass.TypesInfo.Implicits[imp].(*types.PkgName); ok {
				var pf pkgNonDetFact
				if pass.ImportPackageFact(pkgName.Imported(), &pf) {
					pass.Reportf(imp.Pos(), "imports %s whose package initialization %s", pkgName.Imported().Path(), pf.Cause)
					if pkgInitCause == "" {
						pkgInitCause = fmt.Sprintf("imports %s -> %s", pkgName.Imported().Path(), pf.Cause)
					}
				}
			} else if imp.Name != nil {
				if pkgName, ok := pass.TypesInfo.Defs[imp.Name].(*types.PkgName); ok {
					var pf pkgNonDetFact
					if pass.ImportPackageFact(pkgName.Imported(), &pf) {
						pass.Reportf(imp.Pos(), "imports %s whose package initialization %s", pkgName.Imported().Path(), pf.Cause)
						if pkgInitCause == "" {
							pkgInitCause = fmt.Sprintf("imports %s -> %s", pkgName.Imported().Path(), pf.Cause)
						}
					}
				}
			}
		}
	}

	// Build local reference graph (calls and function/method values) and
	// propagate cross-package nonDetFact.
	causes := map[*types.Func]string{}
	for fn, f := range directByFunc {
		p := position(pass, f.pos)
		causes[fn] = fmt.Sprintf("%s at %s:%d", shortReason(f.msg), shortPath(p.Filename), p.Line)
	}

	type refSite struct {
		pos    token.Pos
		target *types.Func
	}
	collectRefs := func(node ast.Node) []refSite {
		var refs []refSite
		ast.Inspect(node, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			if target, ok := pass.TypesInfo.Uses[id].(*types.Func); ok {
				refs = append(refs, refSite{pos: id.Pos(), target: target})
			}
			return true
		})
		return refs
	}

	refsByFunc := map[*types.Func][]refSite{}
	for fn, fd := range funcDecls {
		refsByFunc[fn] = collectRefs(fd.Body)
	}

	var initRefs []refSite
	for _, fd := range initDecls {
		initRefs = append(initRefs, collectRefs(fd.Body)...)
	}
	for _, vs := range varSpecs {
		for _, v := range vs.Values {
			initRefs = append(initRefs, collectRefs(v)...)
		}
	}

	// Report cross-package references to non-deterministic functions and seed
	// local propagation.
	for fn, refs := range refsByFunc {
		for _, r := range refs {
			if r.target.Pkg() == nil || r.target.Pkg() == pass.Pkg {
				continue
			}
			var fact nonDetFact
			if pass.ImportObjectFact(r.target, &fact) {
				pass.Reportf(r.pos, "uses %s which %s", r.target.FullName(), fact.Cause)
				if _, exists := causes[fn]; !exists {
					causes[fn] = fmt.Sprintf("uses %s -> %s", r.target.Name(), fact.Cause)
				}
			}
		}
	}
	for _, r := range initRefs {
		if r.target.Pkg() == nil || r.target.Pkg() == pass.Pkg {
			continue
		}
		var fact nonDetFact
		if pass.ImportObjectFact(r.target, &fact) {
			pass.Reportf(r.pos, "uses %s which %s", r.target.FullName(), fact.Cause)
			if pkgInitCause == "" {
				pkgInitCause = fmt.Sprintf("uses %s -> %s", r.target.Name(), fact.Cause)
			}
		}
	}

	// Fixed-point intra-package propagation so exported wrappers inherit
	// nonDetFact from internal callees or referenced callbacks.
	for {
		changed := false
		for fn, refs := range refsByFunc {
			if _, exists := causes[fn]; exists {
				continue
			}
			for _, r := range refs {
				if r.target.Pkg() == pass.Pkg {
					if c, ok := causes[r.target]; ok {
						causes[fn] = fmt.Sprintf("uses %s -> %s", r.target.Name(), c)
						changed = true
						break
					}
				}
			}
		}
		if pkgInitCause == "" {
			for _, r := range initRefs {
				if r.target.Pkg() == pass.Pkg {
					if c, ok := causes[r.target]; ok {
						pkgInitCause = fmt.Sprintf("uses %s -> %s", r.target.Name(), c)
						changed = true
						break
					}
				}
			}
		}
		if !changed {
			break
		}
	}

	for fn, cause := range causes {
		pass.ExportObjectFact(fn, &nonDetFact{Cause: cause})
	}
	if pkgInitCause != "" {
		pass.ExportPackageFact(&pkgNonDetFact{Cause: pkgInitCause})
	}

	for _, a := range allowed {
		if !a.used {
			if forbidAllow {
				pass.Reportf(a.pos, "%s is not allowed in %s", directive, pass.Pkg.Path())
			} else {
				pass.Reportf(a.pos, "%s allows nothing here: no goroutine or select begins on this line or on the next line", directive)
			}
		}
	}
	return nil, nil
}

func shortReason(msg string) string {
	if before, _, ok := strings.Cut(msg, ","); ok {
		return before
	}
	return msg
}

func shortPath(filename string) string {
	if idx := strings.Index(filename, "/internal/"); idx >= 0 {
		return filename[idx+1:]
	}
	return filepath.Base(filename)
}

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	return strings.HasSuffix(position(pass, pos).Filename, "_test.go")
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

// allowances returns the comments of the non-test files of the package that
// begin with directive, by their place. It reports a comment with no reason.
func allowances(pass *analysis.Pass) (map[place]*allowance, error) {
	allowed := map[place]*allowance{}
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		var src []byte
		for _, group := range f.Comments {
			for _, c := range group.List {
				reason, ok := strings.CutPrefix(c.Text, directive)
				if !ok || reason != "" && !strings.HasPrefix(reason, " ") {
					continue
				}
				if strings.TrimSpace(reason) == "" {
					pass.Reportf(c.Pos(), "%s needs the reason after it", directive)
				}
				tf := pass.Fset.File(c.Pos())
				p := position(pass, c.Pos())
				if src == nil {
					b, err := pass.ReadFile(p.Filename)
					if err != nil {
						return nil, err
					}
					src = b
				}
				before := src[tf.Offset(tf.LineStart(p.Line)):tf.Offset(c.Pos())]
				allowed[place{p.Filename, p.Line}] = &allowance{pos: c.Pos(), alone: strings.TrimSpace(string(before)) == ""}
			}
		}
	}
	return allowed, nil
}

// position returns the file and the line of pos as they are in the file.
func position(pass *analysis.Pass, pos token.Pos) token.Position {
	return pass.Fset.PositionFor(pos, false)
}
