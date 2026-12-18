package main

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Analyzer reports the code whose result changes from run to run, directly
// or transitively across internal dependencies, and the goroutines that the
// product starts outside internal/background.
var Analyzer = &analysis.Analyzer{
	Name:      "detcheck",
	Doc:       "report goroutines, select, map-order iteration, non-deterministic protobuf or encoding/json/v2 marshaling, GC callbacks, weak pointers, reflect pointer addresses, runtime.NumGoroutine, randomness, and non-deterministic interface bindings directly or transitively reachable from the State Machine and the Adjudicator, and the goroutines that the rest of the product starts outside internal/background",
	Requires:  []*analysis.Analyzer{inspect.Analyzer},
	FactTypes: []analysis.Fact{(*nonDetFact)(nil), (*pkgNonDetFact)(nil), (*detRequiredFact)(nil), (*paramDetReqFact)(nil)},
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

// detRequiredFact marks an interface method invoked from deterministic code,
// requiring any concrete method bound to that interface to be deterministic.
type detRequiredFact struct {
	Caller string
}

func (*detRequiredFact) AFact()           {}
func (f *detRequiredFact) String() string { return "required deterministic by " + f.Caller }

// paramDetReqFact records interface methods from other tracked packages
// invoked on interface-typed parameters of a function or method.
type paramDetReqFact struct {
	Methods map[int][]string
}

func (*paramDetReqFact) AFact() {}
func (f *paramDetReqFact) String() string {
	parts := make([]string, 0, len(f.Methods))
	for _, idx := range slices.Sorted(maps.Keys(f.Methods)) {
		parts = append(parts, fmt.Sprintf("param %d:%s", idx, strings.Join(f.Methods[idx], ",")))
	}
	return "requires deterministic " + strings.Join(parts, ";")
}

// moduleInternal is the prefix of internal packages checked for transitive
// determinism.
const moduleInternal = "github.com/osmiadb/osmia/internal/"

// moduleCmd is the prefix of the commands of the module.
const moduleCmd = "github.com/osmiadb/osmia/cmd/"

// everyRuleRoots are the trees under internal/ in which detcheck reports
// every rule: the State Machine with its storage, the formats, and the
// Adjudicator.
var everyRuleRoots = []string{"storage", "format", "adjudicator"}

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

// isTestHelperRel reports whether internal/<rel> is a test-kit package or a
// test-only helper package whose directory name ends in "test".
func isTestHelperRel(rel string) bool {
	return rel == "testkit" || strings.HasPrefix(rel, "testkit/") ||
		strings.HasSuffix(path.Base(rel), "test")
}

// isTrackedPkg reports whether pkgPath is an internal production package
// whose functions propagate determinism facts. Environment abstractions,
// generated code, and test-helper packages are excluded.
func isTrackedPkg(pkgPath string) bool {
	if strings.HasSuffix(pkgPath, ".test") || strings.HasSuffix(pkgPath, "_test") {
		return false
	}
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	return !strings.HasPrefix(rel, "environment/") &&
		!strings.HasPrefix(rel, "gen/") &&
		!isTestHelperRel(rel)
}

// isProductPkg reports whether pkgPath is a package of the product, in
// internal/ or cmd/, in which detcheck reports the goroutines. Test packages
// and test-helper packages are not.
func isProductPkg(pkgPath string) bool {
	if strings.HasSuffix(pkgPath, ".test") || strings.HasSuffix(pkgPath, "_test") {
		return false
	}
	if strings.HasPrefix(pkgPath, moduleCmd) {
		return true
	}
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	return ok && !isTestHelperRel(rel)
}

// checksEveryRule reports whether pkgPath is in a tree of everyRuleRoots. In
// a tracked package outside them, detcheck reports only the goroutines, and
// the other findings of a function reach the reports only through the facts,
// where a package of everyRuleRoots uses the function.
func checksEveryRule(pkgPath string) bool {
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	return slices.ContainsFunc(everyRuleRoots, func(root string) bool {
		return rel == root || strings.HasPrefix(rel, root+"/")
	})
}

// outsideExecutor is the report of a goroutine that a package of the product
// starts with start, outside the packages of every rule.
func outsideExecutor(start string) string {
	return start + " starts a goroutine outside internal/background, which owns the goroutines of the product; run background work as a task or a stage of background.Executor, and the parts of a request with background.ForkJoin"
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

// allowLeaderCryptoRand reports whether pkgPath is the leader-side adjudicator
// package, which may annotate explicit crypto/rand calls (UUIDv7 random bits,
// delivery tokens, retry jitter) with //detcheck:allow while still forbidding
// map iteration, non-deterministic protobuf marshaling, and math/rand.
func allowLeaderCryptoRand(pkgPath string) bool {
	rel, ok := strings.CutPrefix(pkgPath, moduleInternal)
	if !ok {
		return false
	}
	return rel == "adjudicator" || strings.HasPrefix(rel, "adjudicator/")
}

func run(pass *analysis.Pass) (any, error) {
	if isTestHelperPkg(pass.Pkg.Path()) {
		return nil, checkHelper(pass)
	}
	tracked := isTrackedPkg(pass.Pkg.Path())
	if !tracked && !isProductPkg(pass.Pkg.Path()) {
		return nil, nil
	}
	// every says whether the package reports every rule. Another package of
	// the product reports only its goroutines.
	every := tracked && checksEveryRule(pass.Pkg.Path())

	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}

	forbidAllow := strictNoAllow(pass.Pkg.Path())
	leaderRand := allowLeaderCryptoRand(pass.Pkg.Path())

	type finding struct {
		pos token.Pos
		msg string
	}
	directByFunc := map[*types.Func]finding{}
	var directInit finding
	localDetRequired := map[*types.Func]string{}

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

	// sorted holds the identifiers of map iterators that sortedIterator
	// finds.
	sorted := map[*ast.Ident]bool{}
	// checkedCallIdent holds callee identifiers already inspected as direct
	// call expressions so *ast.Ident reports only uncalled function or method
	// values.
	checkedCallIdent := map[*ast.Ident]bool{}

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

	// checkAndRecord records a finding that no allowance silences for the
	// facts, and reports it where the package reports every rule. It returns
	// false when an allowance silences the finding.
	checkAndRecord := func(pos token.Pos, msg string, allowEligible bool) bool {
		p := position(pass, pos)
		if allowEligible && !forbidAllow {
			if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
				a.used = true
				return false
			}
			if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
				a.used = true
				return false
			}
		}
		if every {
			pass.Reportf(pos, "%s", msg)
		}
		if curFunc != nil {
			if _, exists := directByFunc[curFunc]; !exists {
				directByFunc[curFunc] = finding{pos: pos, msg: msg}
			}
		} else if inInit || curFunc == nil {
			if directInit.msg == "" {
				directInit = finding{pos: pos, msg: msg}
			}
		}
		return true
	}
	// startsGoroutine checks the start of a goroutine with start, which every
	// package of the product reports.
	startsGoroutine := func(pos token.Pos, msg, start string) {
		if checkAndRecord(pos, msg, true) && !every {
			pass.Reportf(pos, "%s", outsideExecutor(start))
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
			startsGoroutine(n.Pos(), "the state machine starts no goroutine, because the order in which goroutines run changes from run to run", "a go statement")
		case *ast.SelectStmt:
			if !forbidAllow && isProbe(n) {
				break
			}
			checkAndRecord(n.Pos(), "the state machine has no select, because select picks among the ready cases at random", true)
		case *ast.RangeStmt:
			if t := pass.TypesInfo.TypeOf(n.X); t != nil && isMap(t) {
				checkAndRecord(n.X.Pos(), "the state machine ranges over no map, because the order of a map changes from run to run; range over the sorted keys, as in slices.Sorted(maps.Keys(m))", false)
			}
		case *ast.CallExpr:
			id := funcIdent(n.Fun)
			if it := sortedIterator(pass, n); it != nil {
				sorted[it] = true
			}
			switch {
			case isMethod(pass, id, "sync", "WaitGroup", []string{"Go"}):
				startsGoroutine(n.Pos(), "the state machine starts no goroutine with sync.WaitGroup.Go, because the order in which goroutines run changes from run to run", "sync.WaitGroup.Go")
			case isMethod(pass, id, "golang.org/x/sync/errgroup", "Group", []string{"Go", "TryGo"}):
				startsGoroutine(n.Pos(), "the state machine starts no goroutine with errgroup.Group."+id.Name+", because the order in which goroutines run changes from run to run", "errgroup.Group."+id.Name)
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
			case isFunc(pass, id, "encoding/json/v2", jsonMarshalers):
				checkedCallIdent[id] = true
				if !hasDeterministicJSONOption(pass, n, id) {
					checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls encoding/json/v2.%s only with json.Deterministic(true), because otherwise map key order can change from run to run", id.Name), false)
				}
			case isFunc(pass, id, "runtime", runtimeGCCallbacks):
				checkedCallIdent[id] = true
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no runtime.%s, because garbage collection timing changes from run to run", id.Name), false)
			case isFunc(pass, id, "weak", []string{"Make"}):
				checkedCallIdent[id] = true
				checkAndRecord(n.Pos(), "the state machine calls no weak.Make, because garbage collection timing changes from run to run", false)
			case isFunc(pass, id, "runtime", []string{"NumGoroutine"}):
				checkedCallIdent[id] = true
				checkAndRecord(n.Pos(), "the state machine calls no runtime.NumGoroutine, because the number of goroutines changes from run to run", false)
			case isMethod(pass, id, "sync", "Map", []string{"Range"}):
				checkAndRecord(n.Pos(), "the state machine calls no sync.Map.Range, because its iteration order changes from run to run", false)
			case isMethod(pass, id, "reflect", "Value", []string{"MapRange", "MapKeys"}):
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no reflect.Value.%s, because the order of a map changes from run to run", id.Name), false)
			case isMethod(pass, id, "reflect", "Value", reflectAddrMethods):
				checkedCallIdent[id] = true
				checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no reflect.Value.%s, because memory addresses change from run to run", id.Name), false)
			case id != nil:
				if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil {
					if slices.Contains(randPkgs, fn.Pkg().Path()) {
						allowRand := leaderRand && fn.Pkg().Path() == "crypto/rand"
						checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no %s.%s, because its result changes from run to run", fn.Pkg().Path(), fn.Name()), allowRand)
					}
					if fn.Pkg().Path() == "uuid" && strings.HasPrefix(fn.Name(), "New") {
						checkAndRecord(n.Pos(), fmt.Sprintf("the state machine calls no uuid.%s, because the leader generates UUIDs", fn.Name()), false)
					}
				}
			}
		case *ast.Ident:
			if !checkedCallIdent[n] {
				switch {
				case isFunc(pass, n, "maps", mapIterators) && !sorted[n]:
					checkAndRecord(n.Pos(), fmt.Sprintf("the state machine uses maps.%s only as slices.Sorted(maps.Keys(m)), slices.SortedFunc(maps.Keys(m), cmp), or slices.Sorted(maps.Values(m)), because the order of a map changes from run to run", n.Name), false)
				case isFunc(pass, n, "encoding/json/v2", jsonMarshalers):
					checkAndRecord(n.Pos(), fmt.Sprintf("the state machine uses encoding/json/v2.%s only in a direct call with json.Deterministic(true), because otherwise map key order can change from run to run", n.Name), false)
				case isFunc(pass, n, "runtime", runtimeGCCallbacks):
					checkAndRecord(n.Pos(), fmt.Sprintf("the state machine uses no runtime.%s, because garbage collection timing changes from run to run", n.Name), false)
				case isFunc(pass, n, "weak", []string{"Make"}):
					checkAndRecord(n.Pos(), "the state machine uses no weak.Make, because garbage collection timing changes from run to run", false)
				case isFunc(pass, n, "runtime", []string{"NumGoroutine"}):
					checkAndRecord(n.Pos(), "the state machine uses no runtime.NumGoroutine, because the number of goroutines changes from run to run", false)
				case isMethod(pass, n, "reflect", "Value", reflectAddrMethods):
					checkAndRecord(n.Pos(), fmt.Sprintf("the state machine uses no reflect.Value.%s, because memory addresses change from run to run", n.Name), false)
				}
			}
			if im, ok := pass.TypesInfo.Uses[n].(*types.Func); ok && isTrackedIfaceMethod(im) {
				if _, exists := localDetRequired[im]; !exists {
					caller := pass.Pkg.Name()
					if curFunc != nil {
						caller = curFunc.FullName()
					} else if inInit {
						caller = pass.Pkg.Path() + ".init"
					}
					localDetRequired[im] = caller
				}
			}
		}
		return true
	})

	// A package that is not tracked has no facts.
	if !tracked {
		reportUnused(pass, allowed, forbidAllow, leaderRand)
		return nil, nil
	}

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
					if every {
						pass.Reportf(imp.Pos(), "imports %s whose package initialization %s", pkgName.Imported().Path(), pf.Cause)
					}
					if pkgInitCause == "" {
						pkgInitCause = fmt.Sprintf("imports %s -> %s", pkgName.Imported().Path(), pf.Cause)
					}
				}
			} else if imp.Name != nil {
				if pkgName, ok := pass.TypesInfo.Defs[imp.Name].(*types.PkgName); ok {
					var pf pkgNonDetFact
					if pass.ImportPackageFact(pkgName.Imported(), &pf) {
						if every {
							pass.Reportf(imp.Pos(), "imports %s whose package initialization %s", pkgName.Imported().Path(), pf.Cause)
						}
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
				if every {
					pass.Reportf(r.pos, "uses %s which %s", r.target.FullName(), fact.Cause)
				}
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
			if every {
				pass.Reportf(r.pos, "uses %s which %s", r.target.FullName(), fact.Cause)
			}
			if pkgInitCause == "" {
				pkgInitCause = fmt.Sprintf("uses %s -> %s", r.target.Name(), fact.Cause)
			}
		}
	}

	propagateCauses := func() {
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
	}
	propagateCauses()

	// Build paramDetReqFact for functions/methods in pass.Pkg that take
	// interface parameters from other tracked packages whose methods are
	// invoked in pass.Pkg.
	localParamReq := map[*types.Func]*paramDetReqFact{}
	for fn := range funcDecls {
		sig := fn.Signature()
		params := sig.Params()
		var methods map[int][]string
		for i := range params.Len() {
			pt := params.At(i).Type()
			if sig.Variadic() && i == params.Len()-1 {
				if sl, ok := pt.Underlying().(*types.Slice); ok {
					pt = sl.Elem()
				}
			}
			iface, ok := pt.Underlying().(*types.Interface)
			if !ok || iface.NumMethods() == 0 {
				continue
			}
			var names []string
			for m := range iface.NumMethods() {
				im := iface.Method(m)
				if im.Pkg() != nil && im.Pkg() != pass.Pkg && isTrackedPkg(im.Pkg().Path()) {
					if _, invoked := localDetRequired[im]; invoked {
						names = append(names, im.Name())
					}
				}
			}
			if len(names) > 0 {
				slices.Sort(names)
				if methods == nil {
					methods = map[int][]string{}
				}
				methods[i] = names
			}
		}
		if len(methods) > 0 {
			localParamReq[fn] = &paramDetReqFact{Methods: methods}
		}
	}

	// Check concrete-to-interface wiring sites across assignments, specs,
	// conversions, call arguments, returns, composite literals, and sends.
	checkWiringSites(pass, insp, every, causes, &pkgInitCause, localDetRequired, localParamReq)
	propagateCauses()

	for im, caller := range localDetRequired {
		if im.Pkg() == pass.Pkg {
			pass.ExportObjectFact(im, &detRequiredFact{Caller: caller})
		}
	}
	for fn, pf := range localParamReq {
		pass.ExportObjectFact(fn, pf)
	}
	for fn, cause := range causes {
		pass.ExportObjectFact(fn, &nonDetFact{Cause: cause})
	}
	if pkgInitCause != "" {
		pass.ExportPackageFact(&pkgNonDetFact{Cause: pkgInitCause})
	}

	reportUnused(pass, allowed, forbidAllow, leaderRand)
	return nil, nil
}

// isProbe reports whether s is a select of one channel case and a default.
// It has no choice to make and does not block, so its result is the same in
// every run that reaches it with the same state of the channel.
func isProbe(s *ast.SelectStmt) bool {
	channels, def := 0, false
	for _, c := range s.Body.List {
		if c.(*ast.CommClause).Comm != nil {
			channels++
		} else {
			def = true
		}
	}
	return channels == 1 && def
}

// reportUnused reports each allowance that no finding used.
func reportUnused(pass *analysis.Pass, allowed map[place]*allowance, forbidAllow, leaderRand bool) {
	for _, a := range allowed {
		if !a.used {
			if forbidAllow {
				pass.Reportf(a.pos, "%s is not allowed in %s", directive, pass.Pkg.Path())
			} else if leaderRand {
				pass.Reportf(a.pos, "%s allows nothing here: no goroutine, select, or crypto/rand call begins on this line or on the next line", directive)
			} else {
				pass.Reportf(a.pos, "%s allows nothing here: no goroutine or select begins on this line or on the next line", directive)
			}
		}
	}
}

// isTrackedIfaceMethod reports whether fn is an interface method belonging to
// a tracked internal package.
func isTrackedIfaceMethod(fn *types.Func) bool {
	if fn == nil || fn.Pkg() == nil || fn.Signature().Recv() == nil {
		return false
	}
	if !isTrackedPkg(fn.Pkg().Path()) {
		return false
	}
	_, ok := fn.Signature().Recv().Type().Underlying().(*types.Interface)
	return ok
}

// checkWiringSites inspects all non-test expressions that bind a concrete
// value to an interface type, finding where a required deterministic
// interface method is satisfied by a concrete method carrying nonDetFact. It
// reports what it finds when report is true.
func checkWiringSites(
	pass *analysis.Pass,
	insp *inspector.Inspector,
	report bool,
	causes map[*types.Func]string,
	pkgInitCause *string,
	localDetRequired map[*types.Func]string,
	localParamReq map[*types.Func]*paramDetReqFact,
) {
	lookupNonDet := func(cm *types.Func) (string, bool) {
		orig := cm.Origin()
		if orig.Pkg() == pass.Pkg {
			c, ok := causes[orig]
			return c, ok
		}
		if orig.Pkg() == nil {
			return "", false
		}
		var nd nonDetFact
		if pass.ImportObjectFact(orig, &nd) {
			return nd.Cause, true
		}
		return "", false
	}

	lookupDetRequired := func(im *types.Func) (string, bool) {
		if caller, ok := localDetRequired[im]; ok {
			return caller, true
		}
		if im.Pkg() == nil || im.Pkg() == pass.Pkg {
			return "", false
		}
		var rf detRequiredFact
		if pass.ImportObjectFact(im, &rf) {
			return rf.Caller, true
		}
		return "", false
	}

	var funcStack []*types.Func
	var sigStack []*types.Signature
	var inInit bool

	recordViolation := func(pos token.Pos, msg string) {
		if report {
			pass.Reportf(pos, "%s", msg)
		}
		if len(funcStack) > 0 {
			cur := funcStack[len(funcStack)-1]
			if cur != nil {
				if _, exists := causes[cur]; !exists {
					causes[cur] = msg
				}
				return
			}
		}
		if inInit || len(funcStack) == 0 {
			if *pkgInitCause == "" {
				*pkgInitCause = msg
			}
		}
	}

	checkBinding := func(pos token.Pos, dst, src types.Type, extraMethods []string, callerLabel string) {
		if dst == nil || src == nil {
			return
		}
		if basic, ok := src.Underlying().(*types.Basic); ok && basic.Kind() == types.UntypedNil {
			return
		}
		iface, ok := dst.Underlying().(*types.Interface)
		if !ok || iface.NumMethods() == 0 {
			return
		}
		if _, srcIsIface := src.Underlying().(*types.Interface); srcIsIface {
			return
		}
		reported := map[string]bool{}
		for i := range iface.NumMethods() {
			im := iface.Method(i)
			reqCaller, req := lookupDetRequired(im)
			if !req && slices.Contains(extraMethods, im.Name()) {
				req = true
				reqCaller = callerLabel
			}
			if !req {
				continue
			}
			obj, _, _ := types.LookupFieldOrMethod(src, true, im.Pkg(), im.Name())
			cm, ok := obj.(*types.Func)
			if !ok {
				continue
			}
			if ndCause, bad := lookupNonDet(cm); bad {
				if reported[im.Name()] {
					continue
				}
				reported[im.Name()] = true
				recordViolation(pos, fmt.Sprintf("binds %s.%s to deterministic interface method %s (required by %s), but %s %s",
					types.TypeString(src, types.RelativeTo(pass.Pkg)), cm.Name(), im.Name(), reqCaller, cm.Origin().FullName(), ndCause))
			}
		}
	}

	filter := []ast.Node{
		(*ast.FuncDecl)(nil),
		(*ast.FuncLit)(nil),
		(*ast.AssignStmt)(nil),
		(*ast.ValueSpec)(nil),
		(*ast.CallExpr)(nil),
		(*ast.ReturnStmt)(nil),
		(*ast.CompositeLit)(nil),
		(*ast.SendStmt)(nil),
	}

	insp.Nodes(filter, func(n ast.Node, push bool) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if push {
				if isTestFile(pass, node.Pos()) {
					return false
				}
				if node.Recv == nil && node.Name.Name == "init" {
					inInit = true
					funcStack = append(funcStack, nil)
					sigStack = append(sigStack, nil)
				} else {
					fn, _ := pass.TypesInfo.Defs[node.Name].(*types.Func)
					funcStack = append(funcStack, fn)
					var sig *types.Signature
					if fn != nil {
						sig = fn.Signature()
					}
					sigStack = append(sigStack, sig)
				}
			} else {
				inInit = false
				funcStack = funcStack[:len(funcStack)-1]
				sigStack = sigStack[:len(sigStack)-1]
			}
			return true
		case *ast.FuncLit:
			if push {
				if isTestFile(pass, node.Pos()) {
					return false
				}
				var cur *types.Func
				if len(funcStack) > 0 {
					cur = funcStack[len(funcStack)-1]
				}
				funcStack = append(funcStack, cur)
				sig, _ := pass.TypesInfo.TypeOf(node).(*types.Signature)
				sigStack = append(sigStack, sig)
			} else {
				funcStack = funcStack[:len(funcStack)-1]
				sigStack = sigStack[:len(sigStack)-1]
			}
			return true
		}

		if !push || isTestFile(pass, n.Pos()) {
			return false
		}

		switch node := n.(type) {
		case *ast.AssignStmt:
			if node.Tok != token.ASSIGN {
				return true
			}
			if len(node.Lhs) == len(node.Rhs) {
				for i, rhs := range node.Rhs {
					checkBinding(rhs.Pos(), pass.TypesInfo.TypeOf(node.Lhs[i]), pass.TypesInfo.TypeOf(rhs), nil, "")
				}
			} else if len(node.Rhs) == 1 {
				if tup, ok := pass.TypesInfo.TypeOf(node.Rhs[0]).(*types.Tuple); ok {
					for i := 0; i < len(node.Lhs) && i < tup.Len(); i++ {
						checkBinding(node.Rhs[0].Pos(), pass.TypesInfo.TypeOf(node.Lhs[i]), tup.At(i).Type(), nil, "")
					}
				}
			}
		case *ast.ValueSpec:
			if node.Type == nil {
				return true
			}
			dst := pass.TypesInfo.TypeOf(node.Type)
			if len(node.Names) == len(node.Values) {
				for _, val := range node.Values {
					checkBinding(val.Pos(), dst, pass.TypesInfo.TypeOf(val), nil, "")
				}
			} else if len(node.Values) == 1 {
				if tup, ok := pass.TypesInfo.TypeOf(node.Values[0]).(*types.Tuple); ok {
					for i := 0; i < len(node.Names) && i < tup.Len(); i++ {
						checkBinding(node.Values[0].Pos(), dst, tup.At(i).Type(), nil, "")
					}
				}
			}
		case *ast.CallExpr:
			if tv, ok := pass.TypesInfo.Types[node.Fun]; ok && tv.IsType() {
				if len(node.Args) == 1 {
					checkBinding(node.Args[0].Pos(), tv.Type, pass.TypesInfo.TypeOf(node.Args[0]), nil, "")
				}
				return true
			}
			ft := pass.TypesInfo.TypeOf(node.Fun)
			if ft == nil {
				return true
			}
			sig, ok := ft.Underlying().(*types.Signature)
			if !ok {
				return true
			}
			var pf *paramDetReqFact
			var calleeName string
			if id := funcIdent(node.Fun); id != nil {
				if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok {
					orig := fn.Origin()
					calleeName = orig.FullName()
					if orig.Pkg() == pass.Pkg {
						pf = localParamReq[orig]
					} else if orig.Pkg() != nil {
						var imported paramDetReqFact
						if pass.ImportObjectFact(orig, &imported) {
							pf = &imported
						}
					}
				}
			}
			params := sig.Params()
			if len(node.Args) == 1 && params.Len() > 1 {
				if tup, ok := pass.TypesInfo.TypeOf(node.Args[0]).(*types.Tuple); ok {
					for i := 0; i < tup.Len(); i++ {
						pt, pIdx := paramTypeAt(sig, i, false)
						var extra []string
						if pf != nil {
							extra = pf.Methods[pIdx]
						}
						checkBinding(node.Args[0].Pos(), pt, tup.At(i).Type(), extra, calleeName)
					}
					return true
				}
			}
			for i, arg := range node.Args {
				pt, pIdx := paramTypeAt(sig, i, node.Ellipsis.IsValid())
				var extra []string
				if pf != nil {
					extra = pf.Methods[pIdx]
				}
				checkBinding(arg.Pos(), pt, pass.TypesInfo.TypeOf(arg), extra, calleeName)
			}
		case *ast.ReturnStmt:
			if len(sigStack) == 0 {
				return true
			}
			sig := sigStack[len(sigStack)-1]
			if sig == nil || sig.Results().Len() == 0 {
				return true
			}
			results := sig.Results()
			if len(node.Results) == results.Len() {
				for i, res := range node.Results {
					checkBinding(res.Pos(), results.At(i).Type(), pass.TypesInfo.TypeOf(res), nil, "")
				}
			} else if len(node.Results) == 1 && results.Len() > 1 {
				if tup, ok := pass.TypesInfo.TypeOf(node.Results[0]).(*types.Tuple); ok {
					for i := 0; i < results.Len() && i < tup.Len(); i++ {
						checkBinding(node.Results[0].Pos(), results.At(i).Type(), tup.At(i).Type(), nil, "")
					}
				}
			}
		case *ast.CompositeLit:
			ct := pass.TypesInfo.TypeOf(node)
			if ct == nil {
				return true
			}
			switch u := ct.Underlying().(type) {
			case *types.Struct:
				for i, elt := range node.Elts {
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						if id, ok := kv.Key.(*ast.Ident); ok {
							if fld, ok := pass.TypesInfo.Uses[id].(*types.Var); ok {
								checkBinding(kv.Value.Pos(), fld.Type(), pass.TypesInfo.TypeOf(kv.Value), nil, "")
							}
						}
					} else if i < u.NumFields() {
						checkBinding(elt.Pos(), u.Field(i).Type(), pass.TypesInfo.TypeOf(elt), nil, "")
					}
				}
			case *types.Slice:
				for _, elt := range node.Elts {
					val := elt
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						val = kv.Value
					}
					checkBinding(val.Pos(), u.Elem(), pass.TypesInfo.TypeOf(val), nil, "")
				}
			case *types.Array:
				for _, elt := range node.Elts {
					val := elt
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						val = kv.Value
					}
					checkBinding(val.Pos(), u.Elem(), pass.TypesInfo.TypeOf(val), nil, "")
				}
			case *types.Map:
				for _, elt := range node.Elts {
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						checkBinding(kv.Key.Pos(), u.Key(), pass.TypesInfo.TypeOf(kv.Key), nil, "")
						checkBinding(kv.Value.Pos(), u.Elem(), pass.TypesInfo.TypeOf(kv.Value), nil, "")
					}
				}
			}
		case *ast.SendStmt:
			if ct := pass.TypesInfo.TypeOf(node.Chan); ct != nil {
				if ch, ok := ct.Underlying().(*types.Chan); ok {
					checkBinding(node.Value.Pos(), ch.Elem(), pass.TypesInfo.TypeOf(node.Value), nil, "")
				}
			}
		}
		return true
	})
}

func paramTypeAt(sig *types.Signature, argIdx int, ellipsis bool) (types.Type, int) {
	params := sig.Params()
	if params.Len() == 0 {
		return nil, -1
	}
	if sig.Variadic() && argIdx >= params.Len()-1 {
		lastIdx := params.Len() - 1
		pt := params.At(lastIdx).Type()
		if !ellipsis {
			if sl, ok := pt.Underlying().(*types.Slice); ok {
				return sl.Elem(), lastIdx
			}
		}
		return pt, lastIdx
	}
	if argIdx >= params.Len() {
		return nil, -1
	}
	return params.At(argIdx).Type(), argIdx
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
