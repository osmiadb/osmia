package ddl

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// An instance has at most catalog.TenantTypesMax tenant types. The tenant
// type after them fails with INVALID_VALUE and writes no name or
// definition. A nominal type that is no tenant type does not count.
func TestCreateTypeChecksTheLimitOfTheTenantTypes(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
		t.Fatal(err)
	}
	for i := range catalog.TenantTypesMax {
		name := fmt.Sprintf("tk_%d", i)
		nt := &catalog.NominalType{ID: catalog.ObjectID(100 + i), Base: stringType, IsTenant: true}
		if err := CreateType(tx, catalog.PublicID, name, "public."+name, nt); err != nil {
			t.Fatalf("CreateType of the tenant type %d: %v", i+1, err)
		}
	}
	if err := CreateType(tx, catalog.PublicID, "plain", "public.plain", &catalog.NominalType{ID: 300, Base: stringType}); err != nil {
		t.Errorf("CreateType of a nominal type over the limit of the tenant types = %v, want nil", err)
	}
	err := CreateType(tx, catalog.PublicID, "over", "public.over", &catalog.NominalType{ID: 301, Base: stringType, IsTenant: true})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Fatalf("CreateType of the tenant type %d = %v, want INVALID_VALUE", catalog.TenantTypesMax+1, err)
	}
	if _, found, _ := tx.get(catalog.NameKey(catalog.PublicID, "over")); found {
		t.Errorf("the tenant type over the limit wrote its name")
	}
	if _, found, _ := tx.get(catalog.DescriptorKey(301)); found {
		t.Errorf("the tenant type over the limit wrote its definition")
	}
}

// DROP TYPE of a tenant type that a column uses inside Nullable, Array,
// Struct, or Map fails with DEPENDENTS_EXIST, and succeeds after the table
// goes.
func TestDropTypeFailsForATenantTypeThatAColumnUsesInside(t *testing.T) {
	tk := typestest.Tenant(stringType)
	arr := typestest.Must(types.ArrayOf(tk))
	str := typestest.Must(types.StructOf([]types.Field{{Name: "o", Type: tk}}))
	mp := typestest.Must(types.MapOf(tk, int64Type))
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"Nullable", typestest.Nullable(tk)}, {"Array", arr}, {"Struct", str}, {"Map", mp}} {
		tx := &memTxn{keys: map[string][]byte{}}
		if err := CreateNamespace(tx, "public", &catalog.Namespace{ID: catalog.PublicID}); err != nil {
			t.Fatal(err)
		}
		nt := &catalog.NominalType{ID: typestest.TenantTypeID, Base: stringType, IsTenant: true}
		if err := CreateType(tx, catalog.PublicID, "tk_string", "public.tk_string", nt); err != nil {
			t.Fatal(err)
		}
		tbl := catalog.NewTable(30)
		_, _ = tbl.AddColumn("id", int64Type)
		_, _ = tbl.AddColumn("c", c.typ)
		_ = tbl.SetPrimaryKey("_pk", []catalog.ColumnID{1})
		if err := CreateTable(tx, catalog.PublicID, "u", "public.u", tbl); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		err := DropType(tx, catalog.PublicID, "tk_string", "public.tk_string", typestest.TenantTypeID)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.DependentsExist {
			t.Errorf("%s: DropType in use = %v, want DEPENDENTS_EXIST", c.name, err)
		}
		if err := DropTable(tx, catalog.PublicID, "u", "public.u", 30); err != nil {
			t.Fatal(err)
		}
		if err := DropType(tx, catalog.PublicID, "tk_string", "public.tk_string", typestest.TenantTypeID); err != nil {
			t.Errorf("%s: DropType after the table went = %v", c.name, err)
		}
	}
}
