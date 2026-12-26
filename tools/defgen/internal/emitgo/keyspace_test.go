package emitgo

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/bufbuild/protocompile"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func loadKeyList(t *testing.T, extra string) model.KeyList {
	t.Helper()
	repoRoot := filepath.Join("..", "..", "..", "..")
	protoPath := filepath.Join(repoRoot, "proto", "osmia", "defs", "v1", "keys.proto")
	protoBytes, err := os.ReadFile(protoPath)
	if err != nil {
		t.Fatalf("read keys.proto: %v", err)
	}
	compiler := protocompile.Compiler{
		Resolver: &protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{
				"osmia/defs/v1/keys.proto": string(protoBytes),
			}),
		},
	}
	compiled, err := compiler.Compile(t.Context(), "osmia/defs/v1/keys.proto")
	if err != nil {
		t.Fatalf("compile keys.proto: %v", err)
	}
	files := &protoregistry.Files{}
	if err := files.RegisterFile(compiled.FindFileByPath("osmia/defs/v1/keys.proto").(protoreflect.FileDescriptor)); err != nil {
		t.Fatalf("register keys.proto: %v", err)
	}
	keysBytes, err := os.ReadFile(filepath.Join(repoRoot, "defs", "keys.txtpb"))
	if err != nil {
		t.Fatalf("read keys.txtpb: %v", err)
	}
	src := string(keysBytes)
	if extra != "" {
		src += "\n" + extra
	}
	bundle, err := model.Load(fstest.MapFS{
		"defs/keys.txtpb": &fstest.MapFile{Data: []byte(src)},
	}, files)
	if err != nil {
		t.Fatalf("load keys bundle: %v", err)
	}
	kl, ok := bundle.Keys()
	if !ok {
		t.Fatal("loaded bundle has no key list")
	}
	return kl
}

func TestEmitTableKeyKindsAddsMethodForSyntheticTableKeyKind(t *testing.T) {
	t.Parallel()
	base := loadKeyList(t, "")
	baseOut, err := emitKeyspaceCodecsFor(base, keyPackages)
	if err != nil {
		t.Fatalf("emit base keyspace codecs: %v", err)
	}
	baseSrc := string(baseOut["internal/format/keyspace/tablekey/zz_generated.go"])
	if !strings.Contains(baseSrc, "type Kinds[T any] interface {\n") {
		t.Fatalf("base tablekey/zz_generated.go lacks Kinds interface:\n%s", baseSrc)
	}
	if strings.Contains(baseSrc, "RowCell() T") {
		t.Fatal("base tablekey/zz_generated.go unexpectedly declares RowCell() T")
	}

	synthetic := `kinds {
  name: "row_cell"
  tag: "7e"
  parts: "table ID"
  parts: "tenant ID"
  parts: "cell"
  value: "One synthetic cell value"
  description: "Synthetic table key kind for codegen test"
  encodings: "uint"
  encodings: "table_tenant"
  encodings: "opaque"
  class: KEY_CLASS_DATA
}
`
	kl := loadKeyList(t, synthetic)
	pkgs := maps.Clone(keyPackages)
	pkgs["row_cell"] = tableKeys
	out, err := emitKeyspaceCodecsFor(kl, pkgs)
	if err != nil {
		t.Fatalf("emit synthetic tablekey codecs: %v", err)
	}
	src := string(out["internal/format/keyspace/tablekey/zz_generated.go"])
	start := strings.Index(src, "type Kinds[T any] interface {")
	if start < 0 {
		t.Fatalf("generated tablekey/zz_generated.go lacks Kinds interface:\n%s", src)
	}
	end := strings.Index(src[start:], "\n}")
	if end < 0 {
		t.Fatalf("generated Kinds interface is unterminated:\n%s", src[start:])
	}
	iface := src[start : start+end]
	if !strings.Contains(iface, "\tRowCell() T") {
		t.Fatalf("Kinds interface lacks RowCell() T after adding synthetic tablekey kind:\n%s", iface)
	}
	for _, want := range []string{
		"{Kind: keys.RowCell, Value: k.RowCell()},",
		"case keys.RowCell:\n\t\treturn k.RowCell(), true",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("generated tablekey/zz_generated.go lacks %q", want)
		}
	}

	sharedPkgs := maps.Clone(keyPackages)
	sharedPkgs["row_cell"] = sharedKeys
	sharedOut, err := emitKeyspaceCodecsFor(kl, sharedPkgs)
	if err != nil {
		t.Fatalf("emit synthetic shared codecs: %v", err)
	}
	if strings.Contains(string(sharedOut["internal/format/keyspace/tablekey/zz_generated.go"]), "RowCell() T") {
		t.Fatal("shared kind row_cell must not add a method to tablekey.Kinds")
	}
}
