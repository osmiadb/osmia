package main

import (
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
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

func TestIncompleteIndirectPackage(t *testing.T) {
	optPkg := types.NewPackage(optPkgPath, "opt")
	optTP := types.NewTypeParam(types.NewTypeName(token.NoPos, optPkg, "T", nil), types.Universe.Lookup("any").Type())
	valNamed := types.NewNamed(types.NewTypeName(token.NoPos, optPkg, "Val", nil), types.NewStruct(nil, nil), nil)
	valNamed.SetTypeParams([]*types.TypeParam{optTP})
	optPkg.Scope().Insert(valNamed.Obj())
	optPkg.MarkComplete()

	// deep mimics an indirect in-module package loaded from gcexportdata:
	// Complete() is false and Imports() is nil.
	deepPkg := types.NewPackage("github.com/osmiadb/osmia/deep", "deep")
	deepTP := types.NewTypeParam(types.NewTypeName(token.NoPos, deepPkg, "T", nil), types.Universe.Lookup("any").Type())
	deepVal, err := types.Instantiate(nil, valNamed, []types.Type{deepTP}, false)
	if err != nil {
		t.Fatalf("instantiate opt.Val[T]: %v", err)
	}
	deepBox := types.NewNamed(
		types.NewTypeName(token.NoPos, deepPkg, "DeepBox", nil),
		types.NewStruct([]*types.Var{types.NewField(token.NoPos, deepPkg, "V", deepVal, false)}, nil),
		nil,
	)
	deepBox.SetTypeParams([]*types.TypeParam{deepTP})
	deepPkg.Scope().Insert(deepBox.Obj())

	// mid does not directly import internal/opt; it only lists deep.
	midPkg := types.NewPackage("github.com/osmiadb/osmia/mid", "mid")
	midPkg.SetImports([]*types.Package{deepPkg})
	midTP := types.NewTypeParam(types.NewTypeName(token.NoPos, midPkg, "T", nil), types.Universe.Lookup("any").Type())
	deepBoxOfT, err := types.Instantiate(nil, deepBox, []types.Type{midTP}, false)
	if err != nil {
		t.Fatalf("instantiate deep.DeepBox[T]: %v", err)
	}
	midBox := types.NewNamed(
		types.NewTypeName(token.NoPos, midPkg, "MidBox", nil),
		types.NewStruct([]*types.Var{types.NewField(token.NoPos, midPkg, "V", deepBoxOfT, false)}, nil),
		nil,
	)
	midBox.SetTypeParams([]*types.TypeParam{midTP})
	midPkg.Scope().Insert(midBox.Obj())
	midPkg.MarkComplete()

	transPkg := types.NewPackage("github.com/osmiadb/osmia/trans", "trans")
	transPkg.SetImports([]*types.Package{midPkg})
	transPkg.MarkComplete()

	// ext is an external incomplete package; it cannot import internal/opt,
	// even if its underlying struct happened to mention a forbidden opt.Val.
	extPkg := types.NewPackage("example.com/ext", "ext")
	extTP := types.NewTypeParam(types.NewTypeName(token.NoPos, extPkg, "T", nil), types.Universe.Lookup("any").Type())
	extBadVal, err := types.Instantiate(nil, valNamed, []types.Type{types.NewPointer(types.Typ[types.Int])}, false)
	if err != nil {
		t.Fatalf("instantiate opt.Val[*int]: %v", err)
	}
	extBox := types.NewNamed(
		types.NewTypeName(token.NoPos, extPkg, "Box", nil),
		types.NewStruct([]*types.Var{
			types.NewField(token.NoPos, extPkg, "V", extTP, false),
			types.NewField(token.NoPos, extPkg, "Ignored", extBadVal, false),
		}, nil),
		nil,
	)
	extBox.SetTypeParams([]*types.TypeParam{extTP})
	extPkg.Scope().Insert(extBox.Obj())

	// A sibling module sharing the same prefix without a slash is also external.
	siblingPkg := types.NewPackage("github.com/osmiadb/osmia-other/pkg", "pkg")

	pkgOpt := map[*types.Package]bool{}
	for _, tc := range []struct {
		pkg  *types.Package
		want bool
	}{
		{deepPkg, true},
		{midPkg, true},
		{transPkg, true},
		{extPkg, false},
		{siblingPkg, false},
	} {
		if got := pkgImportsOpt(tc.pkg, pkgOpt); got != tc.want {
			t.Fatalf("pkgImportsOpt(%s) = %v, want %v", tc.pkg.Path(), got, tc.want)
		}
	}

	ptrInt := types.NewPointer(types.Typ[types.Int])
	midBoxPtr, err := types.Instantiate(nil, midBox, []types.Type{ptrInt}, false)
	if err != nil {
		t.Fatalf("instantiate mid.MidBox[*int]: %v", err)
	}
	extBoxMidPtr, err := types.Instantiate(nil, extBox, []types.Type{midBoxPtr}, false)
	if err != nil {
		t.Fatalf("instantiate ext.Box[mid.MidBox[*int]]: %v", err)
	}
	extBoxInt, err := types.Instantiate(nil, extBox, []types.Type{types.Typ[types.Int]}, false)
	if err != nil {
		t.Fatalf("instantiate ext.Box[int]: %v", err)
	}

	chk := &optChecker{
		cache:  map[types.Type]string{},
		index:  map[types.Type]int{},
		pkgOpt: pkgOpt,
	}
	if msg, _ := chk.find(midBoxPtr); !strings.Contains(msg, "uses a pointer type") {
		t.Fatalf("mid.MidBox[*int]: expected pointer diagnostic, got %q", msg)
	}
	if msg, _ := chk.find(extBoxMidPtr); !strings.Contains(msg, "uses a pointer type") {
		t.Fatalf("ext.Box[mid.MidBox[*int]]: expected pointer diagnostic, got %q", msg)
	}
	if msg, _ := chk.find(extBoxInt); msg != "" {
		t.Fatalf("ext.Box[int]: expected external body to be skipped, got %q", msg)
	}
}

func TestIndirectExportData(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "optcheck")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build optcheck: %v\n%s", err, out)
	}

	write := func(rel, content string) {
		t.Helper()
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	write("extmod/go.mod", "module example.com/ext\n\ngo 1.27\n")
	write("extmod/ext.go", `package ext

type Box[T any] struct{ V T }
`)
	write("mod/go.mod", `module github.com/osmiadb/osmia

go 1.27

require example.com/ext v0.0.0

replace example.com/ext => ../extmod
`)
	write("mod/internal/opt/opt.go", `package opt

type Val[T any] struct {
	val T
	ok  bool
}

func Some[T any](v T) Val[T] { return Val[T]{val: v, ok: true} }
`)
	write("mod/deep/deep.go", `package deep

import "github.com/osmiadb/osmia/internal/opt"

type DeepBox[T any] struct{ V opt.Val[T] }

func Wrap[T any](v T) DeepBox[T] { return DeepBox[T]{V: opt.Some(v)} }
`)
	write("mod/mid/mid.go", `package mid

import "github.com/osmiadb/osmia/deep"

type MidBox[T any] struct{ V deep.DeepBox[T] }

func Wrap[T any](v T) deep.DeepBox[T] { return deep.Wrap(v) }
`)
	write("mod/trans/trans.go", `package trans

import "github.com/osmiadb/osmia/mid"

var _ mid.MidBox[*int]

func bad(p *int) { _ = mid.Wrap(p) }
`)
	write("mod/extuse/extuse.go", `package extuse

import (
	"example.com/ext"
	"github.com/osmiadb/osmia/mid"
)

var _ ext.Box[mid.MidBox[*int]]
`)
	write("mod/clean/clean.go", `package clean

import (
	"example.com/ext"
	"github.com/osmiadb/osmia/mid"
)

var _ ext.Box[mid.MidBox[int]]
`)

	modDir := filepath.Join(root, "mod")
	runVet := func(pkg string, wantErr bool, wantCount int) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", "vet", "-vettool="+bin, pkg)
		cmd.Dir = modDir
		out, err := cmd.CombinedOutput()
		if wantErr && err == nil {
			t.Fatalf("go vet %s unexpectedly succeeded:\n%s", pkg, out)
		}
		if !wantErr && err != nil {
			t.Fatalf("go vet %s failed: %v\n%s", pkg, err, out)
		}
		if got := strings.Count(string(out), "uses a pointer type"); got != wantCount {
			t.Fatalf("go vet %s reported %d pointer diagnostics, want %d:\n%s", pkg, got, wantCount, out)
		}
	}

	runVet("./trans", true, 2)
	runVet("./extuse", true, 2)
	runVet("./clean", false, 0)
}
