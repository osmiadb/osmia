//go:build osmiatest

package types

import (
	"go/ast"
	"go/parser"
	"go/token"
	"hash/maphash"
	"os"
	"slices"
	"strings"
	"testing"
)

func assertPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("%s did not panic on a hole Value", name)
		}
	}()
	fn()
}

func exprMentionsValue(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name == "Value"
	case *ast.ArrayType:
		return exprMentionsValue(e.Elt)
	case *ast.Ellipsis:
		return exprMentionsValue(e.Elt)
	case *ast.StarExpr:
		return exprMentionsValue(e.X)
	}
	return false
}

func TestEveryExportedValueOperationPanicsOnHole(t *testing.T) {
	hole := HoleValue(64)
	valid := Int64Value(42)
	var h maphash.Hash
	strType := Of(String)
	tenantType := NominalOf(NominalTarget{
		ID:       1,
		Schema:   "public",
		Name:     "tid",
		IsTenant: true,
	}, strType)

	cases := map[string]func(){
		"ArrayValue": func() {
			assertPanics(t, "ArrayValue([hole])", func() { _ = ArrayValue([]Value{hole}) })
			assertPanics(t, "ArrayValue([valid, hole])", func() { _ = ArrayValue([]Value{valid, hole}) })
		},
		"StructValue": func() {
			assertPanics(t, "StructValue([hole])", func() { _ = StructValue([]Value{hole}) })
			assertPanics(t, "StructValue([valid, hole])", func() { _ = StructValue([]Value{valid, hole}) })
		},
		"MapValue": func() {
			assertPanics(t, "MapValue([hole], [valid])", func() { _, _ = MapValue([]Value{hole}, []Value{valid}) })
			assertPanics(t, "MapValue([valid], [hole])", func() { _, _ = MapValue([]Value{valid}, []Value{hole}) })
			assertPanics(t, "MapValue([hole], [hole])", func() { _, _ = MapValue([]Value{hole}, []Value{hole}) })
		},
		"Value.IsNull":      func() { assertPanics(t, "Value.IsNull", func() { _ = hole.IsNull() }) },
		"Value.Kind":        func() { assertPanics(t, "Value.Kind", func() { _ = hole.Kind() }) },
		"Value.AsBool":      func() { assertPanics(t, "Value.AsBool", func() { _ = hole.AsBool() }) },
		"Value.AsInt64":     func() { assertPanics(t, "Value.AsInt64", func() { _ = hole.AsInt64() }) },
		"Value.AsUint64":    func() { assertPanics(t, "Value.AsUint64", func() { _ = hole.AsUint64() }) },
		"Value.AsFloat64":   func() { assertPanics(t, "Value.AsFloat64", func() { _ = hole.AsFloat64() }) },
		"Value.AsDecimal":   func() { assertPanics(t, "Value.AsDecimal", func() { _ = hole.AsDecimal() }) },
		"Value.AsString":    func() { assertPanics(t, "Value.AsString", func() { _ = hole.AsString() }) },
		"Value.AsBytes":     func() { assertPanics(t, "Value.AsBytes", func() { _ = hole.AsBytes() }) },
		"Value.AsUUID":      func() { assertPanics(t, "Value.AsUUID", func() { _ = hole.AsUUID() }) },
		"Value.AsTimestamp": func() { assertPanics(t, "Value.AsTimestamp", func() { _ = hole.AsTimestamp() }) },
		"Value.AsDate":      func() { assertPanics(t, "Value.AsDate", func() { _ = hole.AsDate() }) },
		"Value.AsInterval":  func() { assertPanics(t, "Value.AsInterval", func() { _ = hole.AsInterval() }) },
		"Value.AsJSON":      func() { assertPanics(t, "Value.AsJSON", func() { _ = hole.AsJSON() }) },
		"Value.Elems":       func() { assertPanics(t, "Value.Elems", func() { _ = hole.Elems() }) },
		"Value.Fields":      func() { assertPanics(t, "Value.Fields", func() { _ = hole.Fields() }) },
		"Value.Entries":     func() { assertPanics(t, "Value.Entries", func() { _ = hole.Entries() }) },
		"Value.Entry":       func() { assertPanics(t, "Value.Entry", func() { _, _ = hole.Entry(0) }) },
		"Value.Len":         func() { assertPanics(t, "Value.Len", func() { _ = hole.Len() }) },
		"Compare": func() {
			assertPanics(t, "Compare(hole, valid)", func() { _ = Compare(hole, valid) })
			assertPanics(t, "Compare(valid, hole)", func() { _ = Compare(valid, hole) })
			assertPanics(t, "Compare(hole, hole)", func() { _ = Compare(hole, hole) })
		},
		"Equal": func() {
			assertPanics(t, "Equal(hole, valid)", func() { _ = Equal(hole, valid) })
			assertPanics(t, "Equal(valid, hole)", func() { _ = Equal(valid, hole) })
			assertPanics(t, "Equal(hole, hole)", func() { _ = Equal(hole, hole) })
		},
		"Identical": func() {
			assertPanics(t, "Identical(hole, valid)", func() { _ = Identical(hole, valid) })
			assertPanics(t, "Identical(valid, hole)", func() { _ = Identical(valid, hole) })
			assertPanics(t, "Identical(hole, hole)", func() { _ = Identical(hole, hole) })
		},
		"SameStoredValue": func() {
			assertPanics(t, "SameStoredValue(hole, valid)", func() { _ = SameStoredValue(hole, valid) })
			assertPanics(t, "SameStoredValue(valid, hole)", func() { _ = SameStoredValue(valid, hole) })
			assertPanics(t, "SameStoredValue(hole, hole)", func() { _ = SameStoredValue(hole, hole) })
		},
		"WriteHash": func() {
			assertPanics(t, "WriteHash", func() { WriteHash(&h, hole) })
		},
		"Eq": func() {
			assertPanics(t, "Eq(hole, valid)", func() { _ = Eq(hole, valid) })
			assertPanics(t, "Eq(valid, hole)", func() { _ = Eq(valid, hole) })
			assertPanics(t, "Eq(hole, hole)", func() { _ = Eq(hole, hole) })
		},
		"TypeOf": func() {
			assertPanics(t, "TypeOf", func() { _, _ = TypeOf(hole) })
		},
		"Type.Check": func() {
			assertPanics(t, "Type.Check(strType, hole)", func() { _ = strType.Check(hole) })
			assertPanics(t, "Type.Check(tenantType, hole)", func() { _ = tenantType.Check(hole) })
		},
		"CheckTenantValue": func() {
			assertPanics(t, "CheckTenantValue", func() { _ = CheckTenantValue(tenantType, hole) })
		},
	}

	// Verify via go/ast that every exported function and method in this package
	// accepting Value or []Value (except HoleMemorySize) is covered above.
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, decl := range file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || !fd.Name.IsExported() {
				continue
			}
			key := fd.Name.Name
			usesValue := false
			if fd.Recv != nil && len(fd.Recv.List) > 0 {
				if id, ok := fd.Recv.List[0].Type.(*ast.Ident); ok {
					key = id.Name + "." + fd.Name.Name
					if id.Name == "Value" {
						usesValue = true
					}
				}
			}
			if !usesValue && fd.Type.Params != nil {
				for _, p := range fd.Type.Params.List {
					if exprMentionsValue(p.Type) {
						usesValue = true
						break
					}
				}
			}
			if !usesValue || key == "HoleMemorySize" || key == "ValueMemorySize" {
				continue
			}
			if !slices.Contains(found, key) {
				found = append(found, key)
			}
		}
	}
	slices.Sort(found)
	for _, key := range found {
		if _, ok := cases[key]; !ok {
			t.Errorf("exported function %s accepts Value but is missing from hole-panic test table", key)
		}
	}
	for key, run := range cases {
		if !slices.Contains(found, key) {
			t.Errorf("stale hole-panic test entry %s", key)
		}
		run()
	}

	if size, ok := HoleMemorySize(HoleValue(1234)); !ok || size != 1234 {
		t.Fatalf("HoleMemorySize(HoleValue(1234)) = (%d, %v), want (1234, true)", size, ok)
	}
	if size, ok := HoleMemorySize(valid); ok || size != 0 {
		t.Fatalf("HoleMemorySize(valid) = (%d, %v), want (0, false)", size, ok)
	}
	if got := ValueMemorySize(HoleValue(1234)); got != 1234 {
		t.Fatalf("ValueMemorySize(HoleValue(1234)) = %d, want 1234", got)
	}
}
