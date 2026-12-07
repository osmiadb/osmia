package catalog

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// refTo returns REF(<name>) of the table id, whose key is INT64.
func refTo(id ObjectID, name string) types.Type {
	return types.RefOf(types.RefTarget{ID: uint64(id), Name: name}, int64Type)
}

// employees returns a table with the ID id, with links to the table 4 and
// to itself, and the links of the table 5 that point to it:
//
//	id INT64 (1), dept REF(public.depts) (2), manager Nullable(REF(public.employees)) (3),
//	PRIMARY KEY (id), the keys of dept (1) and manager (2)
func employees(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tbl := typed(t, id, refTo(4, "public.depts"), typestest.Nullable(refTo(id, "public.employees")))
	for _, c := range []ColumnID{2, 3} {
		mustAdd(t, func() error { return tbl.AddRefKey(c) })
	}
	tbl.AddIncomingLink(IncomingLink{Table: 5, Column: 2, TableName: "public.badges"})
	tbl.AddIncomingLink(IncomingLink{Table: id, Column: 3, TableName: "public.employees"})
	return tbl
}

// A table with links, the keys of its links, and the links that point to it
// decodes to its definition. The links that point to a table are in the
// order of their tables, whatever the order of AddIncomingLink.
func TestTheLinksOfATableDecodeToTheDefinitionThatWasEncoded(t *testing.T) {
	tbl := employees(t, 9)
	if want := []IncomingLink{{Table: 5, Column: 2, TableName: "public.badges"}, {Table: 9, Column: 3, TableName: "public.employees"}}; !reflect.DeepEqual(tbl.IncomingLinks, want) {
		t.Errorf("the links that point to the table = %v, want %v", tbl.IncomingLinks, want)
	}
	value, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	got, err := DecodeDescriptor(9, value)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	if !reflect.DeepEqual(got, tbl) {
		t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", tbl, got)
	}
	g := got.(*Table)
	if typ := g.Columns[1].Type; typ.String() != "REF(public.depts)" || typ.Target().ID != 4 || !typ.KeyType().Equal(int64Type) {
		t.Errorf("the type of dept after the decode = %s of the table %d with the key %s, want REF(public.depts) of the table 4 with the key INT64", typ, typ.Target().ID, typ.KeyType())
	}
	g.RemoveIncomingLinks(5)
	if want := []IncomingLink{{Table: 9, Column: 3, TableName: "public.employees"}}; !reflect.DeepEqual(g.IncomingLinks, want) {
		t.Errorf("the links after RemoveIncomingLinks(5) = %v, want %v", g.IncomingLinks, want)
	}
}

// The catalog refuses links that break the rules: a REF column without its
// key, a key of a column that is no REF or that the primary key begins
// with, a key with the ID of an index, a REF inside another type, a link of
// a table to itself that the table does not list, and links that point to
// the table out of their order or twice.
func TestTheCatalogRefusesLinksThatBreakTheRules(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*Table)
	}{
		{"a REF column without its key", func(t *Table) { t.RefKeys = t.RefKeys[1:] }},
		{"a key of a column that is no REF", func(t *Table) { t.RefKeys[0].Column = 1 }},
		{"a key of the column that the primary key begins with", func(t *Table) {
			t.PrimaryKey.Columns = []ColumnID{2}
		}},
		{"two keys of one column", func(t *Table) { t.RefKeys[1].Column = 2 }},
		{"a key with the ID of an index", func(t *Table) {
			t.Columns = append(t.Columns, Column{ID: 4, Name: "c4", Type: int64Type})
			t.MaxColumnID = 4
			t.Indexes = []Index{{ID: 1, Column: 4, KeyVersion: KeyVersion1}}
		}},
		{"an index on a REF column that already owns a RefKey", func(t *Table) {
			t.MaxIndexID = 3
			t.Indexes = []Index{{ID: 3, Column: 2, KeyVersion: KeyVersion1}}
		}},
		{"a key above the highest index ID", func(t *Table) { t.MaxIndexID = 1 }},
		{"a key with a key version that this build does not know", func(t *Table) { t.RefKeys[0].KeyVersion = 7 }},
		{"a REF in an Array", func(t *Table) {
			t.Columns = append(t.Columns, Column{ID: 4, Name: "c4", Type: mustArray(t, refTo(4, "public.depts"))})
			t.MaxColumnID = 4
		}},
		{"a link to the table that the table does not list", func(t *Table) { t.IncomingLinks = t.IncomingLinks[:1] }},
		{"links out of their order", func(t *Table) { t.IncomingLinks[0], t.IncomingLinks[1] = t.IncomingLinks[1], t.IncomingLinks[0] }},
		{"a link twice", func(t *Table) { t.IncomingLinks = append(t.IncomingLinks, t.IncomingLinks[1]) }},
		{"a link without the name of its table", func(t *Table) { t.IncomingLinks[0].TableName = "" }},
	} {
		tbl := employees(t, 9)
		c.change(tbl)
		if _, err := EncodeDescriptor(tbl); err == nil {
			t.Errorf("EncodeDescriptor of %s: no error", c.name)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tableMessage(tbl)}})
		if _, err := DecodeDescriptor(9, value); err == nil {
			t.Errorf("DecodeDescriptor of %s: no error", c.name)
		}
	}
	for name, msg := range map[string]*internalv1.ColumnType{
		"a REF without a table":             {Kind: internalv1.TypeKind_TYPE_KIND_REF, RefTableName: "public.t", Element: typeMessage(int64Type)},
		"a REF without the name of a table": {Kind: internalv1.TypeKind_TYPE_KIND_REF, RefTableId: 4, Element: typeMessage(int64Type)},
		"a REF without the type of its key": {Kind: internalv1.TypeKind_TYPE_KIND_REF, RefTableId: 4, RefTableName: "public.t"},
		"a REF with a key of JSON":          {Kind: internalv1.TypeKind_TYPE_KIND_REF, RefTableId: 4, RefTableName: "public.t", Element: typeMessage(types.Of(types.JSON))},
	} {
		if _, err := columnType(msg); err == nil {
			t.Errorf("the type of %s: no error", name)
		}
	}
}

// mustArray returns Array(elem).
func mustArray(t *Table, elem types.Type) types.Type {
	a, err := types.ArrayOf(elem)
	if err != nil {
		panic(err)
	}
	return a
}

// SetID gives a new table its ID, and its links to itself the same ID as
// their target, in their types and in the links that point to the table.
func TestSetIDGivesTheLinksOfATableToItselfItsID(t *testing.T) {
	tbl := typed(t, 0, typestest.Nullable(refTo(0, "public.t")), refTo(4, "public.depts"))
	mustAdd(t, func() error { return tbl.AddRefKey(2) })
	mustAdd(t, func() error { return tbl.AddRefKey(3) })
	tbl.AddIncomingLink(IncomingLink{Column: 2, TableName: "public.t"})
	tbl.SetID(8)
	if got := tbl.Columns[1].Type; got.Target().ID != 8 || !got.Nullable() {
		t.Errorf("the type of the link to the table itself = %s of the table %d, want Nullable of the table 8", got, got.Target().ID)
	}
	if got := tbl.Columns[2].Type.Target().ID; got != 4 {
		t.Errorf("the target of the link to another table = %d, want 4", got)
	}
	if got := tbl.IncomingLinks[0].Table; got != 8 {
		t.Errorf("the table of the link that points to the table = %d, want 8", got)
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Errorf("EncodeDescriptor after SetID: %v", err)
	}
}

// RemoveIncomingLink removes the link of one column, and keeps the other
// links of the same table and of the other tables, while
// RemoveIncomingLinks removes every link of a table.
func TestRemoveIncomingLinkKeepsTheOtherLinksOfTheSameTable(t *testing.T) {
	tbl := employees(t, 6)
	tbl.AddIncomingLink(IncomingLink{Table: 5, Column: 4, TableName: "public.badges"})
	tbl.RemoveIncomingLink(5, 2)
	want := []IncomingLink{{Table: 5, Column: 4, TableName: "public.badges"}, {Table: 6, Column: 3, TableName: "public.employees"}}
	if !reflect.DeepEqual(tbl.IncomingLinks, want) {
		t.Errorf("after RemoveIncomingLink(5, 2), the links = %+v, want %+v", tbl.IncomingLinks, want)
	}
	tbl.RemoveIncomingLink(5, 9)
	if !reflect.DeepEqual(tbl.IncomingLinks, want) {
		t.Errorf("RemoveIncomingLink of a column with no link changed the links to %+v", tbl.IncomingLinks)
	}
	tbl.RemoveIncomingLinks(5)
	if want := want[1:]; !reflect.DeepEqual(tbl.IncomingLinks, want) {
		t.Errorf("after RemoveIncomingLinks(5), the links = %+v, want %+v", tbl.IncomingLinks, want)
	}
}
