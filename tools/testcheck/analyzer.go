package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// Analyzer reports the code with which test code runs something beside a
// test, or waits for it, by hand.
var Analyzer = &analysis.Analyzer{
	Name:     "testcheck",
	Doc:      "report goroutines, select between channels, time limits, real-time waits, and invalid TestMain in test code",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

// directive begins the comment that allows one place.
const directive = "//testcheck:allow"

// faultHelpers are the files, from the root of the module, where the
// directive may stand in test code. Their code makes a fault of a server
// process or of a load at a time, as a crash or a client that goes away
// does, and so starts a goroutine or waits on real time on purpose. Other
// test code moves such a place into a helper package, such as
// internal/testkit/procrunner or internal/testkit/testworkers, or into a
// bubble of testing/synctest.
var faultHelpers = []string{
	"test/harness/child.go",
	"test/harness/crashpoint_probe_osmiatest.go",
	"test/harness/crashpoint_server_osmiatest.go",
	"test/harness/race.go",
	"test/harness/selfstop_unix.go",
	"test/harness/server.go",
	"test/harness/serverfault.go",
	"test/harness/txload.go",
}

// mayAllow reports whether the directive may stand in the file rel, from
// the root of the module: a file of faultHelpers, or a file that is not a
// test file of a helper package, under internal/testkit/ or with a name
// that ends in test under internal/. testcheck checks no code of a helper
// package, so the directive there allows nothing.
func mayAllow(rel string) bool {
	if slices.Contains(faultHelpers, rel) {
		return true
	}
	if strings.HasSuffix(rel, "_test.go") {
		return false
	}
	dir := path.Dir(rel)
	return strings.HasPrefix(dir, "internal/testkit/") || strings.HasPrefix(dir, "internal/") && strings.HasSuffix(path.Base(dir), "test")
}

// relFile returns the file name, from the root of the module, of the file
// filename of the package pkg.
func relFile(pkg, filename string) string {
	dir := strings.TrimSuffix(strings.TrimPrefix(pkg, module+"/"), "_test")
	return dir + "/" + filepath.Base(filename)
}

// limits are the functions of the package context that give a context a
// time limit.
var limits = []string{"WithTimeout", "WithTimeoutCause", "WithDeadline", "WithDeadlineCause"}

// timeWaits are the functions of the package time that sleep or wait on real
// time.
var timeWaits = []string{"Sleep", "After", "Tick", "NewTimer", "NewTicker", "AfterFunc"}

// bubbles are the functions of the package testing/synctest that run a
// function in a bubble.
var bubbles = []string{"Test"}

// noGoroutine is the message for a place that starts a goroutine.
const noGoroutine = "test code starts no goroutine outside a bubble of testing/synctest, because a wait that a test writes for a goroutine can decide from an old state"

// noTimeWait is the message for a place that sleeps or starts a real-time
// timer in test code.
const noTimeWait = "test code waits on no real time outside a bubble of testing/synctest, because real-time sleeps and timers make tests slow and flaky"

// place is a line of a file.
type place struct {
	file string
	line int
}

// allowance is one comment that begins with the directive.
type allowance struct {
	pos token.Pos
	// alone says that the comment is the only text of its line. Such a
	// comment allows the line after it. A comment at the end of a line of
	// code allows that line.
	alone bool
	// used says that the comment allowed a place.
	used bool
}

// helperSuffix is the package and function suffix of the leakcheck helper of
// the module.
const helperSuffix = "/internal/testkit/leakcheck.Run"

// module is the module path of the repository. Its tests run through its
// internal/testkit/leakcheck.Run.
const module = "github.com/osmiadb/osmia"

// isRepoModule reports whether path belongs to this repository (or is empty in
// analyzer unit tests).
func isRepoModule(path string) bool {
	return path == "" || path == module || strings.HasPrefix(path, module+"/")
}

// helperPath returns the expected leakcheck.Run path for pass's module.
func helperPath(pass *analysis.Pass) string {
	if pass.Module != nil && pass.Module.Path != "" {
		return pass.Module.Path + helperSuffix
	}
	return module + helperSuffix
}

// isLeakcheckRun reports whether fn is the Run function of an
// internal/testkit/leakcheck package in this repository.
func isLeakcheckRun(fn *types.Func) bool {
	if fn == nil || fn.Name() != "Run" || fn.Signature().Recv() != nil || fn.Pkg() == nil {
		return false
	}
	p := fn.Pkg().Path()
	return p == module+"/internal/testkit/leakcheck" ||
		(strings.HasPrefix(p, module+"/") && strings.HasSuffix(p, "/internal/testkit/leakcheck"))
}

func run(pass *analysis.Pass) (any, error) {
	insp := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if pass.Pkg.Name() == "main" && strings.HasSuffix(pass.Pkg.Path(), ".test") {
		checkTestMain(pass)
		return nil, nil
	}
	// The packages under test/ hold only test code.
	suite := slices.Contains(strings.Split(pass.Pkg.Path(), "/"), "test")
	allowed, err := allowances(pass)
	if err != nil {
		return nil, err
	}

	// report reports the node n of test code with the message msg, unless a
	// comment allows it.
	report := func(n ast.Node, msg string) {
		p := position(pass, n.Pos())
		if !suite && !strings.HasSuffix(p.Filename, "_test.go") {
			return
		}
		if a := allowed[place{p.Filename, p.Line}]; a != nil && !a.alone {
			a.used = true
			return
		}
		if a := allowed[place{p.Filename, p.Line - 1}]; a != nil && a.alone {
			a.used = true
			return
		}
		pass.Reportf(n.Pos(), "%s; when this place needs it, write %s and the reason on the line above", msg, directive)
	}

	helper := helperPath(pass)
	pkgFuncs := map[*types.Func]*ast.FuncDecl{}
	var testMains []*ast.FuncDecl
	for _, f := range pass.Files {
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if fn, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func); ok {
				pkgFuncs[fn] = fd
			}
			if isTestMainDecl(pass, fd) {
				testMains = append(testMains, fd)
			}
		}
	}

	if pass.Module == nil || isRepoModule(pass.Module.Path) {
		for _, tm := range testMains {
			checkTestMainBody(pass, tm, pkgFuncs, helper, report)
		}
	}

	only := bubbleOnly(pass, insp)
	inBubble := func(stack []ast.Node) bool { return inBubble(pass, only, stack) }

	filter := []ast.Node{(*ast.GoStmt)(nil), (*ast.SelectStmt)(nil), (*ast.Ident)(nil)}
	insp.WithStack(filter, func(n ast.Node, push bool, stack []ast.Node) bool {
		if !push {
			return true
		}
		switch n := n.(type) {
		case *ast.GoStmt:
			if !inBubble(stack) {
				report(n, noGoroutine)
			}
		case *ast.SelectStmt:
			channels := 0
			for _, c := range n.Body.List {
				if c.(*ast.CommClause).Comm != nil {
					channels++
				}
			}
			if channels >= 2 {
				report(n, "test code has no select with two or more channel cases, because select picks among the ready cases at random")
			}
		case *ast.Ident:
			var msg string
			switch {
			case isFunc(pass, n, "context", limits):
				msg = "test code gives no context a time limit outside a bubble of testing/synctest, because a test does not wait on real time"
			case isFunc(pass, n, "time", timeWaits):
				msg = noTimeWait
			case isMethod(pass, n, "sync", "WaitGroup", "Go"),
				isMethod(pass, n, "golang.org/x/sync/errgroup", "Group", "Go"),
				isMethod(pass, n, "golang.org/x/sync/errgroup", "Group", "TryGo"):
				// The method starts a goroutine, as a go statement does.
				msg = noGoroutine
			case isMethod(pass, n, "testing", "M", "Run"):
				report(n, "test code runs the tests through "+helper+", because it checks that no goroutine remains after them")
			}
			if msg != "" && !inBubble(stack) {
				report(n, msg)
			}
		}
		return true
	})

	for _, a := range allowed {
		if !a.used {
			pass.Reportf(a.pos, "%s allows nothing here: no goroutine, select, time limit, or real-time wait of test code begins on this line or on the next line", directive)
		}
	}
	return nil, nil
}

// isTestMainDecl reports whether fd declares func TestMain(m *testing.M) in a
// *_test.go file.
func isTestMainDecl(pass *analysis.Pass, fd *ast.FuncDecl) bool {
	if fd.Recv != nil || fd.Name.Name != "TestMain" {
		return false
	}
	if !strings.HasSuffix(position(pass, fd.Pos()).Filename, "_test.go") {
		return false
	}
	fn, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func)
	if !ok {
		return false
	}
	sig := fn.Signature()
	if sig.Params().Len() != 1 || sig.Results().Len() != 0 {
		return false
	}
	ptr, ok := sig.Params().At(0).Type().(*types.Pointer)
	if !ok {
		return false
	}
	named, ok := ptr.Elem().(*types.Named)
	return ok && named.Obj().Name() == "M" && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == "testing"
}

// checkTestMainBody verifies that TestMain invokes leakcheck.Run (directly or
// through a same-package helper) and does not discard its return code.
func checkTestMainBody(pass *analysis.Pass, tm *ast.FuncDecl, pkgFuncs map[*types.Func]*ast.FuncDecl, helper string, report func(ast.Node, string)) {
	if tm.Body == nil {
		report(tm, "TestMain does not call "+helper+", because it checks that no goroutine remains after the tests")
		return
	}
	visited := map[*types.Func]bool{}
	called := false
	var discarded *ast.CallExpr

	var walkBody func(body *ast.BlockStmt)
	walkBody = func(body *ast.BlockStmt) {
		var stack []ast.Node
		ast.Inspect(body, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return false
			}
			var parent ast.Node
			if len(stack) > 0 {
				parent = stack[len(stack)-1]
			}
			stack = append(stack, n)

			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			id := funcIdent(call.Fun)
			if id == nil {
				return true
			}
			fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
			if !ok {
				return true
			}
			if isLeakcheckRun(fn) {
				called = true
				if isDiscardedCall(call, parent) && discarded == nil {
					discarded = call
				}
				return true
			}
			if helperDecl, ok := pkgFuncs[fn]; ok && helperDecl.Body != nil && !visited[fn] {
				visited[fn] = true
				walkBody(helperDecl.Body)
			}
			return true
		})
	}

	walkBody(tm.Body)
	if !called {
		report(tm, "TestMain does not call "+helper+"; write func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }, because it checks that no goroutine remains after the tests")
		return
	}
	if discarded != nil {
		report(discarded, "TestMain discards the exit code of "+helper+"; pass it to os.Exit")
	}
}

// isDiscardedCall reports whether call's return value is ignored by its
// immediate parent statement.
func isDiscardedCall(call *ast.CallExpr, parent ast.Node) bool {
	switch p := parent.(type) {
	case *ast.ExprStmt:
		return p.X == call
	case *ast.DeferStmt:
		return p.Call == call
	case *ast.AssignStmt:
		if len(p.Lhs) == 1 && len(p.Rhs) == 1 && p.Rhs[0] == call {
			id, ok := p.Lhs[0].(*ast.Ident)
			return ok && id.Name == "_"
		}
	}
	return false
}

// checkTestMain checks the generated main package of a test binary. It
// reports a test binary without TestMain, because only TestMain can run the
// tests through the helper. It reports at the first test of the binary.
func checkTestMain(pass *analysis.Pass) {
	if pass.Module != nil && !isRepoModule(pass.Module.Path) {
		return
	}
	at := token.NoPos
	for _, f := range pass.Files {
		for id, obj := range pass.TypesInfo.Uses {
			fn, ok := obj.(*types.Func)
			if !ok || fn.Pkg() == nil || fn.Pkg() == pass.Pkg || id.Pos() < f.Pos() || id.Pos() > f.End() {
				continue
			}
			if fn.Name() == "TestMain" {
				return
			}
			if strings.HasSuffix(pass.Fset.Position(fn.Pos()).Filename, "_test.go") && (at == token.NoPos || fn.Pos() < at) {
				at = fn.Pos()
			}
		}
	}
	if at == token.NoPos && len(pass.Files) > 0 {
		at = pass.Files[0].Package
	}
	helper := helperPath(pass)
	pass.Reportf(at, "the tests of %s have no TestMain; write func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }, because %s checks that no goroutine remains after the tests", strings.TrimSuffix(pass.Pkg.Path(), ".test"), helper)
}

// allowances returns the comments of the package that begin with the
// directive, by their place. It reports a comment that gives no reason.
func allowances(pass *analysis.Pass) (map[place]*allowance, error) {
	allowed := map[place]*allowance{}
	for _, f := range pass.Files {
		var src []byte
		for _, group := range f.Comments {
			for _, c := range group.List {
				reason, ok := strings.CutPrefix(c.Text, directive)
				if !ok || reason != "" && !strings.HasPrefix(reason, " ") {
					continue
				}
				p := position(pass, c.Pos())
				if rel := relFile(pass.Pkg.Path(), p.Filename); !mayAllow(rel) {
					pass.Reportf(c.Pos(), "%s may stand only in the fault helpers of test/harness (%s), and not in %s; move the place into a helper package, such as internal/testkit/procrunner or internal/testkit/testworkers, or into a bubble of testing/synctest", directive, strings.Join(faultHelpers, ", "), rel)
					continue
				}
				if strings.TrimSpace(reason) == "" {
					pass.Reportf(c.Pos(), "%s needs the reason after it", directive)
				}
				tf := pass.Fset.File(c.Pos())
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

// position returns the file and the line of pos as they are in the file. A
// line directive does not change them.
func position(pass *analysis.Pass, pos token.Pos) token.Position {
	return pass.Fset.PositionFor(pos, false)
}

// inBubble reports whether the node at the top of the stack runs only in a
// bubble: it is in the function literal that a function that runs a bubble
// runs, it names the function that such a function runs, or it is in the
// body of a function of only.
func inBubble(pass *analysis.Pass, only map[*types.Func]bool, stack []ast.Node) bool {
	for i := range stack {
		if fd, ok := stack[i].(*ast.FuncDecl); ok {
			if fn, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func); ok && only[fn] {
				return true
			}
		}
		if i > 0 && isBubbleArg(pass, stack[i-1], stack[i]) {
			return true
		}
	}
	return false
}

// isBubbleArg reports whether arg is the function that the call parent runs
// in a bubble: the last argument of the call, when it is a function literal
// or a name. The other arguments, and any other expression that makes the
// function, run before the bubble starts.
func isBubbleArg(pass *analysis.Pass, parent, arg ast.Node) bool {
	call, ok := parent.(*ast.CallExpr)
	if !ok || len(call.Args) == 0 || !isFunc(pass, funcIdent(call.Fun), "testing/synctest", bubbles) {
		return false
	}
	if arg != call.Args[len(call.Args)-1] {
		return false
	}
	switch arg.(type) {
	case *ast.FuncLit, *ast.Ident:
		return true
	}
	return false
}

// bubbleOnly returns the functions of the package that run only in a bubble.
// Such a function is unexported, so no other package calls it, and is not a
// method, which an interface can call with no use of its name. Each use of
// it is in a bubble: in a function literal that runs in a bubble, the
// function that a bubble runs, or the body of another such function. A function that only such functions use, with no use from a
// bubble at the end of the chain, is not one: nothing runs it in a bubble.
func bubbleOnly(pass *analysis.Pass, insp *inspector.Inspector) map[*types.Func]bool {
	decls := map[*types.Func]bool{}
	for _, f := range pass.Files {
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil || fd.Recv != nil || ast.IsExported(fd.Name.Name) {
				continue
			}
			if fn, ok := pass.TypesInfo.Defs[fd.Name].(*types.Func); ok {
				decls[fn] = true
			}
		}
	}
	// use is one use of a function: in a bubble, or in the body of the
	// function by, or outside both when by is nil.
	type use struct {
		bubble bool
		by     *types.Func
	}
	uses := map[*types.Func][]use{}
	insp.WithStack([]ast.Node{(*ast.Ident)(nil)}, func(n ast.Node, push bool, stack []ast.Node) bool {
		if !push {
			return true
		}
		fn, ok := pass.TypesInfo.Uses[n.(*ast.Ident)].(*types.Func)
		if !ok || !decls[fn.Origin()] {
			return true
		}
		u := use{bubble: inBubble(pass, nil, stack)}
		if !u.bubble {
			for _, a := range stack {
				if fd, ok := a.(*ast.FuncDecl); ok {
					u.by, _ = pass.TypesInfo.Defs[fd.Name].(*types.Func)
					break
				}
			}
		}
		uses[fn.Origin()] = append(uses[fn.Origin()], u)
		return true
	})
	// The largest set of used functions whose uses are all in a bubble or in
	// the set.
	only := map[*types.Func]bool{}
	for fn := range uses {
		only[fn] = true
	}
	for changed := true; changed; {
		changed = false
		for fn := range only {
			for _, u := range uses[fn] {
				if !u.bubble && !only[u.by] {
					delete(only, fn)
					changed = true
					break
				}
			}
		}
	}
	// Keep the functions that a bubble runs, directly or through others of
	// the set.
	reached := map[*types.Func]bool{}
	for changed := true; changed; {
		changed = false
		for fn := range only {
			if reached[fn] {
				continue
			}
			for _, u := range uses[fn] {
				if u.bubble || reached[u.by] {
					reached[fn] = true
					changed = true
					break
				}
			}
		}
	}
	return reached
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

// isFunc reports whether id refers to one of the package-level functions names
// of the package with the path pkg.
func isFunc(pass *analysis.Pass, id *ast.Ident, pkg string, names []string) bool {
	if id == nil {
		return false
	}
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	return ok && fn.Signature().Recv() == nil && fn.Pkg() != nil && fn.Pkg().Path() == pkg && slices.Contains(names, fn.Name())
}

// isMethod reports whether id refers to the method name of the type recv of
// the standard package with the path pkg, or of a pointer to that type.
func isMethod(pass *analysis.Pass, id *ast.Ident, pkg, recv, name string) bool {
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	if !ok || fn.Name() != name || fn.Signature().Recv() == nil {
		return false
	}
	t := fn.Signature().Recv().Type()
	if p, ok := t.(*types.Pointer); ok {
		t = p.Elem()
	}
	named, ok := t.(*types.Named)
	return ok && named.Obj().Name() == recv && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == pkg
}
