package main

import (
	"go/token"
	"go/types"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

func TestAnalyzer(t *testing.T) {
	analysistest.Run(
		t,
		analysistest.TestData(),
		Analyzer,
		"github.com/osmiadb/osmia/internal/opt",
		"github.com/osmiadb/osmia/ext",
		"github.com/osmiadb/osmia/mid",
		"github.com/osmiadb/osmia/trans",
		"github.com/osmiadb/osmia/a",
	)
}

func TestCyclicGraph(t *testing.T) {
	optPkg := types.NewPackage(optPkgPath, "opt")
	tp := types.NewTypeParam(types.NewTypeName(token.NoPos, optPkg, "T", nil), types.Universe.Lookup("any").Type())
	valNamed := types.NewNamed(types.NewTypeName(token.NoPos, optPkg, "Val", nil), types.NewStruct(nil, nil), nil)
	valNamed.SetTypeParams([]*types.TypeParam{tp})
	optPkg.Scope().Insert(valNamed.Obj())

	pkg := types.NewPackage("github.com/osmiadb/osmia/cycle", "cycle")
	pkg.SetImports([]*types.Package{optPkg})

	newNamed := func(name string) *types.Named {
		n := types.NewNamed(types.NewTypeName(token.NoPos, pkg, name, nil), nil, nil)
		pkg.Scope().Insert(n.Obj())
		return n
	}
	setFields := func(n *types.Named, refs ...types.Type) {
		fields := make([]*types.Var, len(refs))
		for i, ref := range refs {
			fields[i] = types.NewField(token.NoPos, pkg, "F"+string(rune('A'+i)), ref, false)
		}
		n.SetUnderlying(types.NewStruct(fields, nil))
	}

	// Build a 40-node strongly connected diamond graph: each node points to the
	// root and the next two nodes. Without SCC finalization this re-walks
	// overlapping paths exponentially.
	const n = 40
	nodes := make([]*types.Named, n)
	for i := range n {
		nodes[i] = newNamed("N" + strconv.Itoa(i))
	}
	for i := range n {
		refs := []types.Type{types.NewPointer(nodes[0])}
		if i+1 < n {
			refs = append(refs, types.NewPointer(nodes[i+1]))
		}
		if i+2 < n {
			refs = append(refs, types.NewPointer(nodes[i+2]))
		}
		setFields(nodes[i], refs...)
	}

	badVal, err := types.Instantiate(nil, valNamed, []types.Type{types.NewPointer(types.Typ[types.Int])}, false)
	if err != nil {
		t.Fatalf("instantiate opt.Val[*int]: %v", err)
	}

	// Nested SCC with a forbidden opt.Val reachable from B, plus a clean
	// sub-SCC (F <-> G) reachable from C.
	a, b, c, d, e, f, g := newNamed("A"), newNamed("B"), newNamed("C"), newNamed("D"), newNamed("E"), newNamed("F"), newNamed("G")
	setFields(a, b)
	setFields(b, c, e)
	setFields(c, a, d, f)
	setFields(d, b)
	setFields(e, badVal)
	setFields(f, g)
	setFields(g, f)

	pkgOpt := map[*types.Package]bool{}
	if !pkgImportsOpt(pkg, pkgOpt) {
		t.Fatalf("expected %s to import %s", pkg.Path(), optPkgPath)
	}
	chk := &optChecker{
		cache:  map[types.Type]string{},
		index:  map[types.Type]int{},
		pkgOpt: pkgOpt,
	}

	if msg, _ := chk.find(nodes[0]); msg != "" {
		t.Fatalf("expected clean diamond cycle, got %q", msg)
	}
	for _, node := range []struct {
		name string
		typ  types.Type
		bad  bool
	}{
		{"A", a, true},
		{"B", b, true},
		{"C", c, true},
		{"D", d, true},
		{"E", e, true},
		{"F", f, false},
		{"G", g, false},
	} {
		msg, _ := chk.find(node.typ)
		if node.bad && !strings.Contains(msg, "uses a pointer type") {
			t.Fatalf("%s: expected pointer diagnostic, got %q", node.name, msg)
		}
		if !node.bad && msg != "" {
			t.Fatalf("%s: expected clean result, got %q", node.name, msg)
		}
		if len(chk.stack) != 0 || len(chk.index) != 0 {
			t.Fatalf("%s: leftover stack=%d index=%d", node.name, len(chk.stack), len(chk.index))
		}
	}
}
