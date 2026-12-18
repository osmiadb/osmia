package catalog

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

var (
	int64Type    = types.Of(types.Int64)
	stringType   = types.Of(types.String)
	boolType     = types.Of(types.Bool)
	nullString   = typestest.Nullable(types.Of(types.String))
	nullInt64    = typestest.Nullable(types.Of(types.Int64))
	nullBoolType = typestest.Nullable(types.Of(types.Bool))
)

// accounts returns a table with the ID id, with a primary key of one INT64
// column, and a column of each type after it:
//
//	id INT64 (1), owner STRING (2), balance INT64 (3), active BOOL (4),
//	note Nullable(STRING) (5), PRIMARY KEY (id)
func accounts(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tbl := NewTable(id)
	for _, c := range []Column{{Name: "id", Type: int64Type}, {Name: "owner", Type: stringType}, {Name: "balance", Type: int64Type}, {Name: "active", Type: boolType}, {Name: "note", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("accounts_pk", []ColumnID{1}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return tbl
}

// withTenant makes the column col of tbl, of the base type of a tenant type,
// a column of the tenant type typeID, and the tenant column of tbl.
func withTenant(tbl *Table, col ColumnID, typeID ObjectID) *Table {
	pos, _ := tbl.ColumnIndex(col)
	c := &tbl.Columns[pos]
	c.Type = tenantType(typeID, c.Type)
	tbl.TenantColumn, tbl.TenantType = col, ids.TenantTypeID(typeID)
	return tbl
}

// tenantType returns the tenant type public.t<typeID> over base.
func tenantType(typeID ObjectID, base types.Type) types.Type {
	return types.NominalOf(types.NominalTarget{ID: uint64(typeID), Schema: "public", Name: "tenant_type", IsTenant: true}, base)
}

// composite returns a table with the ID id, with a primary key of three
// columns of three types:
//
//	region STRING (1), flag BOOL (2), n INT64 (3), v Nullable(BOOL) (4),
//	w Nullable(INT64) (5), PRIMARY KEY (region, flag, n)
func composite(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tbl := NewTable(id)
	for _, c := range []Column{{Name: "region", Type: stringType}, {Name: "flag", Type: boolType}, {Name: "n", Type: int64Type}, {Name: "v", Type: nullBoolType}, {Name: "w", Type: nullInt64}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("composite_pk", []ColumnID{1, 2, 3}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return tbl
}

// gaps returns a table whose columns are not in the order of their IDs, and
// whose highest IDs are above the IDs of its columns and its constraint, as
// after columns and constraints were dropped. Its primary key is not in the
// order of the columns either.
func gaps(id ObjectID) *Table {
	return &Table{
		ID: id,
		ColumnSchema: ColumnSchema{
			Columns: []Column{
				{ID: 7, Name: "c7", Type: nullInt64},
				{ID: 2, Name: "c2", Type: stringType},
				{ID: 9, Name: "c9", Type: int64Type},
				{ID: 4, Name: "c4", Type: boolType},
			},
			MaxColumnID:     11,
			MaxConstraintID: 5,
		},
		PrimaryKey: PrimaryKey{ID: 4, Name: "gaps_pk", Columns: []ColumnID{9, 2}},
		KeyVersion: KeyVersion1,
		MaxIndexID: 3,
	}
}

// someStrings are STRING values with the bytes 00 and 01, which the encoding
// of a string in a key treats apart, and with characters of more than one
// byte.
var someStrings = []string{"", "\x00", "\x00\x00", "\x01", "a", "a\x00", "a\x00b", "a\x01", "ab", "b", "é", "ÿ", "\U0010ffff"}
