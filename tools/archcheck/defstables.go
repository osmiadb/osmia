package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

const (
	defsPkgPrefix            = module + "/internal/gen/defs/"
	minTaglessSwitchClauses  = 3
	minIfElseIfTokenBranches = 3
)

// defsToken identifies one table- or kernel-backed token type declared under
// internal/gen/defs/.
type defsToken struct {
	pkgPath string
	name    string
}

func (d defsToken) String() string {
	return strings.TrimPrefix(d.pkgPath, module+"/") + "." + d.name
}

// collectDefsTokens discovers every table- or kernel-backed token type across
// loaded packages and their imported internal/gen/defs/* packages. A named type
// T in defs package P qualifies when either:
//   - T has a Match method taking P's Cases type, or
//   - P declares a generic Kernels type whose Of method takes T.
func collectDefsTokens(loaded []*packages.Package) map[defsToken]bool {
	tokens := map[defsToken]bool{}
	seenPkgs := map[*types.Package]bool{}
	var visitPkg func(*types.Package)
	visitPkg = func(pkg *types.Package) {
		if pkg == nil || seenPkgs[pkg] {
			return
		}
		seenPkgs[pkg] = true
		if strings.HasPrefix(pkg.Path(), defsPkgPrefix) {
			scope := pkg.Scope()
			for _, name := range scope.Names() {
				tn, ok := scope.Lookup(name).(*types.TypeName)
				if !ok || tn.IsAlias() {
					continue
				}
				named, ok := tn.Type().(*types.Named)
				if !ok {
					continue
				}
				if hasCasesMatchMethod(named, pkg) {
					tokens[defsToken{pkgPath: pkg.Path(), name: name}] = true
				}
				if name == "Kernels" {
					for i := range named.NumMethods() {
						m := named.Method(i)
						if m.Name() != "Of" {
							continue
						}
						sig, ok := m.Type().(*types.Signature)
						if !ok || sig.Params().Len() != 1 {
							continue
						}
						if param, ok := types.Unalias(sig.Params().At(0).Type()).(*types.Named); ok && param.Obj() != nil && param.Obj().Pkg() == pkg {
							tokens[defsToken{pkgPath: pkg.Path(), name: param.Obj().Name()}] = true
						}
					}
				}
			}
		}
		for _, imp := range pkg.Imports() {
			visitPkg(imp)
		}
	}
	for _, p := range loaded {
		visitPkg(p.Types)
	}
	return tokens
}

func hasCasesMatchMethod(named *types.Named, pkg *types.Package) bool {
	for i := range named.NumMethods() {
		m := named.Method(i)
		if m.Name() != "Match" {
			continue
		}
		sig, ok := m.Type().(*types.Signature)
		if !ok || sig.Params().Len() != 1 {
			continue
		}
		param, ok := types.Unalias(sig.Params().At(0).Type()).(*types.Named)
		if ok && param.Obj() != nil && param.Obj().Pkg() == pkg && param.Obj().Name() == "Cases" {
			return true
		}
	}
	return false
}

func defsTokenOf(t types.Type, tokens map[defsToken]bool) (defsToken, bool) {
	if t == nil {
		return defsToken{}, false
	}
	named, ok := types.Unalias(t).(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil {
		return defsToken{}, false
	}
	key := defsToken{pkgPath: named.Obj().Pkg().Path(), name: named.Obj().Name()}
	return key, tokens[key]
}

// loadedFile is one non-generated Go source file to analyze once per build tag.
type loadedFile struct {
	relFile    string
	relPkg     string
	isTestFile bool
	pkg        *packages.Package
	file       *ast.File
}

var checkDirs = []string{"cmd", "internal", "tools", "test"}

func loadModulePackages(rootDir, tag string) ([]*packages.Package, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, err
	}
	var patterns []string
	for _, dir := range checkDirs {
		if info, err := os.Stat(filepath.Join(absRoot, dir)); err == nil && info.IsDir() {
			patterns = append(patterns, "./"+dir+"/...")
		}
	}
	if len(patterns) == 0 {
		return nil, nil
	}
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedImports | packages.NeedDeps | packages.NeedTypes |
			packages.NeedSyntax | packages.NeedTypesInfo,
		Dir:   absRoot,
		Tests: true,
	}
	if tag != "" {
		cfg.BuildFlags = []string{"-tags=" + tag}
	}
	pkgs, err := packages.Load(cfg, patterns...)
	if err != nil {
		return nil, fmt.Errorf("load module packages (tag %q): %w", tag, err)
	}
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			return nil, fmt.Errorf("load %s (tag %q): %w", p.PkgPath, tag, p.Errors[0])
		}
	}
	return pkgs, nil
}

func isGeneratorOwnedFile(relFile string) bool {
	return strings.HasPrefix(relFile, "internal/gen/")
}

func isDefsOrKeyspaceGeneratedFile(relFile string) bool {
	if isGeneratorOwnedFile(relFile) {
		return true
	}
	switch relFile {
	case "internal/format/keyspace/zz_generated.go",
		"internal/format/keyspace/consumerkey/zz_generated.go",
		"internal/format/keyspace/outboxkey/zz_generated.go",
		"internal/format/keyspace/streamkey/zz_generated.go",
		"internal/format/keyspace/tablekey/zz_generated.go":
		return true
	}
	return false
}

func collectLoadedFiles(rootDir string, pkgs []*packages.Package) ([]loadedFile, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, err
	}
	prefixSep := absRoot + string(filepath.Separator)
	var out []loadedFile
	seen := map[string]bool{}
	for _, p := range pkgs {
		if p.TypesInfo == nil || len(p.CompiledGoFiles) != len(p.Syntax) {
			continue
		}
		isTestPkg := p.ForTest != ""
		basePkgPath := p.PkgPath
		if isTestPkg {
			basePkgPath = p.ForTest
		}
		relPkg := strings.TrimPrefix(basePkgPath, module+"/")
		if relPkg == module {
			relPkg = "."
		}
		for i, filename := range p.CompiledGoFiles {
			if !strings.HasPrefix(filename, prefixSep) {
				continue
			}
			isTestFile := strings.HasSuffix(filename, "_test.go")
			if isTestPkg && !isTestFile {
				continue
			}
			relFile, err := filepath.Rel(absRoot, filename)
			if err != nil {
				return nil, err
			}
			relFile = filepath.ToSlash(relFile)
			file := p.Syntax[i]
			if file == nil || (isDefsOrKeyspaceGeneratedFile(relFile) && ast.IsGenerated(file)) {
				continue
			}
			if seen[relFile] {
				continue
			}
			seen[relFile] = true
			out = append(out, loadedFile{
				relFile:    relFile,
				relPkg:     relPkg,
				isTestFile: isTestFile,
				pkg:        p,
				file:       file,
			})
		}
	}
	return out, nil
}

func isProdPath(relPkg string) bool {
	return relPkg == "cmd" || strings.HasPrefix(relPkg, "cmd/") || strings.HasPrefix(relPkg, "internal/")
}

// checkDefsTablesPkgs checks all four table-backed defs token rules across
// loaded packages.
func checkDefsTablesPkgs(rootDir string, pkgs []*packages.Package) ([]string, error) {
	files, err := collectLoadedFiles(rootDir, pkgs)
	if err != nil {
		return nil, err
	}
	tokens := collectDefsTokens(pkgs)
	if len(tokens) == 0 {
		return nil, nil
	}
	var findings []string
	for _, lf := range files {
		prod := !lf.isTestFile && isProdPath(lf.relPkg)
		findings = append(findings, checkDefsTablesFile(lf, tokens, prod)...)
	}
	slices.Sort(findings)
	return findings, nil
}

func checkDefsTablesFile(lf loadedFile, tokens map[defsToken]bool, prod bool) []string {
	fset := lf.pkg.Fset
	info := lf.pkg.TypesInfo
	var findings []string
	add := func(pos token.Pos, msg string) {
		p := fset.PositionFor(pos, false)
		findings = append(findings, fmt.Sprintf("%s:%d: %s", lf.relFile, p.Line, msg))
	}

	// Track else-if child IfStmt pointers (including else { if ... }) and
	// sibling-run member IfStmt pointers so each chain or consecutive sibling
	// run is inspected once.
	elseIfChild := map[*ast.IfStmt]bool{}
	siblingChild := map[*ast.IfStmt]bool{}
	siblingRunLen := map[*ast.IfStmt][]*ast.IfStmt{}
	recordSiblings := func(stmts []ast.Stmt) {
		for i := 0; i < len(stmts); {
			first, ok := stmts[i].(*ast.IfStmt)
			if !ok {
				i++
				continue
			}
			j := i + 1
			for j < len(stmts) {
				if _, ok := stmts[j].(*ast.IfStmt); !ok {
					break
				}
				j++
			}
			if j-i >= 2 {
				run := make([]*ast.IfStmt, j-i)
				for k := range run {
					s := stmts[i+k].(*ast.IfStmt)
					run[k] = s
					if k > 0 {
						siblingChild[s] = true
					}
				}
				siblingRunLen[first] = run
			}
			i = j
		}
	}
	ast.Inspect(lf.file, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.IfStmt:
			if next := elseIfNext(s); next != nil {
				elseIfChild[next] = true
			}
		case *ast.BlockStmt:
			recordSiblings(s.List)
		case *ast.CaseClause:
			recordSiblings(s.Body)
		case *ast.CommClause:
			recordSiblings(s.Body)
		}
		return true
	})

	// Track idents allowed as direct call targets in package-level var
	// initializers or top-level func init() so function-value references are
	// rejected everywhere in production code.
	allowedUseIdents := map[*ast.Ident]bool{}
	// Track map type expressions already reported by an enclosing CompositeLit
	// or make() call to avoid duplicate findings at the same site.
	skipMapType := map[*ast.MapType]bool{}

	checkTaglessCounts := func(pos token.Pos, label string, sw *ast.SwitchStmt) {
		if sw.Body == nil {
			return
		}
		counts := map[defsToken]int{}
		for _, stmt := range sw.Body.List {
			cc, ok := stmt.(*ast.CaseClause)
			if !ok {
				continue
			}
			clauseTokens := map[defsToken]bool{}
			for _, expr := range cc.List {
				collectComparedDefsTokens(expr, info, tokens, clauseTokens)
			}
			for tok := range clauseTokens {
				counts[tok]++
			}
		}
		for _, tok := range sortedDefsTokens(counts) {
			if counts[tok] >= minTaglessSwitchClauses {
				add(pos, fmt.Sprintf("%s compares defs token %s in %d distinct case clauses; use its generated table, kernels, or Match at package level", label, tok, counts[tok]))
			}
		}
	}

	inspectNode := func(root ast.Node, inAllowedInit bool) {
		var walk func(n ast.Node, allowed bool)
		walk = func(n ast.Node, allowed bool) {
			if n == nil {
				return
			}
			switch x := n.(type) {
			case *ast.FuncLit:
				walk(x.Body, false)
				return
			case *ast.SwitchStmt:
				if x.Tag == nil {
					checkTaglessCounts(x.Switch, "tagless switch", x)
				} else if isBoolSwitchTag(x.Tag, info) {
					checkTaglessCounts(x.Switch, "bool-tagged switch", x)
				} else {
					reported := map[defsToken]bool{}
					if tok, ok := defsTokenOf(info.TypeOf(x.Tag), tokens); ok {
						reported[tok] = true
						add(x.Switch, fmt.Sprintf("switch over defs token %s; use its generated table, kernels, or Match at package level", tok))
					}
					if x.Body != nil {
						for _, stmt := range x.Body.List {
							cc, ok := stmt.(*ast.CaseClause)
							if !ok {
								continue
							}
							for _, expr := range cc.List {
								if tok, ok := defsTokenOf(info.TypeOf(expr), tokens); ok && !reported[tok] {
									reported[tok] = true
									add(x.Switch, fmt.Sprintf("switch matches defs token %s case; use its generated table, kernels, or Match at package level", tok))
								}
							}
						}
					}
				}
			case *ast.IfStmt:
				if !elseIfChild[x] && !siblingChild[x] {
					if run, ok := siblingRunLen[x]; ok {
						counts := map[defsToken]int{}
						for _, head := range run {
							countIfChain(head, info, tokens, counts)
						}
						for _, tok := range sortedDefsTokens(counts) {
							if counts[tok] >= minIfElseIfTokenBranches {
								add(x.If, fmt.Sprintf("if/else-if or consecutive sibling if chain compares defs token %s in %d branches; use its generated table, kernels, or Match at package level", tok, counts[tok]))
							}
						}
					} else {
						counts := map[defsToken]int{}
						countIfChain(x, info, tokens, counts)
						for _, tok := range sortedDefsTokens(counts) {
							if counts[tok] >= minIfElseIfTokenBranches {
								add(x.If, fmt.Sprintf("if/else-if chain compares defs token %s in %d branches; use its generated table, kernels, or Match at package level", tok, counts[tok]))
							}
						}
					}
				}
			case *ast.CallExpr:
				if prod {
					if id := callFuncIdent(x.Fun); id != nil {
						if desc, ok := defsDispatchFunc(info.Uses[id], tokens); ok {
							if allowed {
								allowedUseIdents[id] = true
							} else {
								allowedUseIdents[id] = true
								add(x.Pos(), fmt.Sprintf("local call to %s; construct defs tables and kernels only in package-level var initializers or top-level func init()", desc))
							}
						}
					}
					if tok, ok := makeDefsMapToken(x, info, tokens); ok {
						if mt, ok := ast.Unparen(x.Args[0]).(*ast.MapType); ok {
							skipMapType[mt] = true
						}
						add(x.Pos(), fmt.Sprintf("make(map[%s]...) in production code; use the generated table for %s", tok, tok))
					} else if tok, ok := exprDefsMapToken(x, info, tokens); ok {
						add(x.Pos(), fmt.Sprintf("map[%s] value returned by call in production code; use the generated table for %s", tok, tok))
					}
				}
			case *ast.CompositeLit:
				if prod {
					if tok, ok := exprDefsMapToken(x, info, tokens); ok {
						if mt, ok := ast.Unparen(x.Type).(*ast.MapType); ok {
							skipMapType[mt] = true
						}
						add(x.Pos(), fmt.Sprintf("map[%s] composite literal in production code; use the generated table for %s", tok, tok))
					}
				}
			case *ast.MapType:
				if prod && !skipMapType[x] {
					if tok, ok := exprDefsMapToken(x, info, tokens); ok {
						add(x.Pos(), fmt.Sprintf("map[%s] type in production code; use the generated table for %s", tok, tok))
					}
				}
			case *ast.Ident:
				if prod && !allowedUseIdents[x] {
					if desc, ok := defsDispatchFunc(info.Uses[x], tokens); ok {
						add(x.Pos(), fmt.Sprintf("reference to %s as a value; call defs table constructors, kernels, or Match only directly in package-level var initializers or top-level func init()", desc))
					}
				}
			}
			ast.Inspect(n, func(child ast.Node) bool {
				if child == n || child == nil {
					return true
				}
				walk(child, allowed)
				return false
			})
		}
		walk(root, inAllowedInit)
	}

	for _, decl := range lf.file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok == token.VAR {
				for _, spec := range d.Specs {
					vs := spec.(*ast.ValueSpec)
					if vs.Type != nil {
						inspectNode(vs.Type, false)
					}
					for _, val := range vs.Values {
						inspectNode(val, true)
					}
				}
			} else if d.Tok == token.TYPE && prod {
				for _, spec := range d.Specs {
					ts := spec.(*ast.TypeSpec)
					inspectNode(ts.Type, false)
				}
			}
		case *ast.FuncDecl:
			if prod && d.Recv != nil {
				inspectNode(d.Recv, false)
			}
			if prod && d.Type != nil {
				inspectNode(d.Type, false)
			}
			if d.Body != nil {
				isTopLevelInit := d.Recv == nil && d.Name.Name == "init"
				inspectNode(d.Body, isTopLevelInit)
			}
		}
	}
	return findings
}

func elseIfNext(s *ast.IfStmt) *ast.IfStmt {
	if s.Else == nil {
		return nil
	}
	if next, ok := s.Else.(*ast.IfStmt); ok {
		return next
	}
	if blk, ok := s.Else.(*ast.BlockStmt); ok && len(blk.List) == 1 {
		if next, ok := blk.List[0].(*ast.IfStmt); ok {
			return next
		}
	}
	return nil
}

func countIfChain(head *ast.IfStmt, info *types.Info, tokens map[defsToken]bool, counts map[defsToken]int) {
	for cur := head; cur != nil; cur = elseIfNext(cur) {
		branchTokens := map[defsToken]bool{}
		collectComparedDefsTokens(cur.Cond, info, tokens, branchTokens)
		for tok := range branchTokens {
			counts[tok]++
		}
	}
}

func isBoolSwitchTag(tag ast.Expr, info *types.Info) bool {
	t := info.TypeOf(tag)
	if t == nil {
		return false
	}
	b, ok := types.Unalias(t).Underlying().(*types.Basic)
	return ok && b.Kind() == types.Bool
}

func exprDefsMapToken(expr ast.Expr, info *types.Info, tokens map[defsToken]bool) (defsToken, bool) {
	t := info.TypeOf(expr)
	if t == nil {
		return defsToken{}, false
	}
	m, ok := types.Unalias(t).Underlying().(*types.Map)
	if !ok {
		return defsToken{}, false
	}
	return defsTokenOf(m.Key(), tokens)
}

// collectComparedDefsTokens records every table-backed defs token type compared
// with == or != inside expr, without descending into nested FuncLit bodies.
func collectComparedDefsTokens(expr ast.Expr, info *types.Info, tokens map[defsToken]bool, out map[defsToken]bool) {
	if expr == nil {
		return
	}
	ast.Inspect(expr, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		bin, ok := n.(*ast.BinaryExpr)
		if !ok || (bin.Op != token.EQL && bin.Op != token.NEQ) {
			return true
		}
		if tok, ok := defsTokenOf(info.TypeOf(bin.X), tokens); ok {
			out[tok] = true
		} else if tok, ok := defsTokenOf(info.TypeOf(bin.Y), tokens); ok {
			out[tok] = true
		}
		return true
	})
}

func sortedDefsTokens(m map[defsToken]int) []defsToken {
	keys := make([]defsToken, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b defsToken) int {
		return strings.Compare(a.String(), b.String())
	})
	return keys
}

func callFuncIdent(fun ast.Expr) *ast.Ident {
	switch f := ast.Unparen(fun).(type) {
	case *ast.Ident:
		return f
	case *ast.SelectorExpr:
		return f.Sel
	case *ast.IndexExpr:
		return callFuncIdent(f.X)
	case *ast.IndexListExpr:
		return callFuncIdent(f.X)
	}
	return nil
}

func defsDispatchFunc(obj types.Object, tokens map[defsToken]bool) (string, bool) {
	fn, ok := obj.(*types.Func)
	if !ok || fn == nil || fn.Pkg() == nil {
		return "", false
	}
	sig := fn.Signature()
	if sig.Recv() == nil {
		if !strings.HasPrefix(fn.Pkg().Path(), defsPkgPrefix) {
			return "", false
		}
		name := fn.Name()
		if (strings.HasPrefix(name, "New") && strings.HasSuffix(name, "Table")) || strings.HasSuffix(name, "Kernels") {
			return strings.TrimPrefix(fn.Pkg().Path(), module+"/") + "." + name, true
		}
		return "", false
	}
	if fn.Name() != "Match" {
		return "", false
	}
	recv := types.Unalias(sig.Recv().Type())
	if ptr, ok := recv.(*types.Pointer); ok {
		recv = types.Unalias(ptr.Elem())
	}
	if tok, ok := defsTokenOf(recv, tokens); ok {
		return tok.String() + ".Match", true
	}
	return "", false
}

func makeDefsMapToken(call *ast.CallExpr, info *types.Info, tokens map[defsToken]bool) (defsToken, bool) {
	if len(call.Args) == 0 {
		return defsToken{}, false
	}
	id, ok := ast.Unparen(call.Fun).(*ast.Ident)
	if !ok {
		return defsToken{}, false
	}
	b, ok := info.Uses[id].(*types.Builtin)
	if !ok || b.Name() != "make" {
		return defsToken{}, false
	}
	t := info.TypeOf(call.Args[0])
	if t == nil {
		return defsToken{}, false
	}
	m, ok := types.Unalias(t).Underlying().(*types.Map)
	if !ok {
		return defsToken{}, false
	}
	return defsTokenOf(m.Key(), tokens)
}
