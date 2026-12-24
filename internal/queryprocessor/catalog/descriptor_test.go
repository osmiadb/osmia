package catalog

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// someDescriptors are definitions that a build can read and write: tables
// without a tenant column, with a STRING one, and with an INT64 one in the
// primary key, and a table with indexes and constraints.
func someDescriptors(t testing.TB) []Descriptor {
	byOwner := withTenant(accounts(t, 6), 2, 40)
	byN := withTenant(composite(t, 7), 3, 41)
	return []Descriptor{&Namespace{ID: PublicID}, &Namespace{ID: math.MaxUint64}, accounts(t, 5), composite(t, 0x1234), gaps(math.MaxUint64), byOwner, byN, articles(t, 9)}
}

func TestADescriptorDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	for _, d := range someDescriptors(t) {
		value, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", d, err)
		}
		got, err := DecodeDescriptor(d.Object().ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", d, err)
		}
		if !reflect.DeepEqual(got, d) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", d, got)
		}
	}
}

// TestTheValueOfTheRowsBeforeAnAddedColumnDecodesToWhatWasEncoded checks
// the columns that ADD COLUMN adds: with NULL, which has no bytes, with a
// value, and with an empty STRING, whose bytes are its header alone, apart
// from NULL.
func TestTheValueOfTheRowsBeforeAnAddedColumnDecodesToWhatWasEncoded(t *testing.T) {
	tbl := accounts(t, 5)
	for _, c := range []struct {
		name  string
		typ   types.Type
		value []byte
	}{
		{"added_null", nullString, nil},
		{"added_flag", boolType, []byte{2, 1}},
		{"added_empty", nullString, []byte{1}},
	} {
		id, err := tbl.AddColumn(c.name, c.typ)
		if err != nil {
			t.Fatal(err)
		}
		pos, _ := tbl.ColumnIndex(id)
		tbl.Columns[pos].HasOriginDefault, tbl.Columns[pos].OriginDefault = true, c.value
	}
	value, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeDescriptor(tbl.ID, value)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range got.(*Table).Columns {
		want := tbl.Columns[i]
		if c.HasOriginDefault != want.HasOriginDefault || !slices.Equal(c.OriginDefault, want.OriginDefault) {
			t.Errorf("the column %s decodes with %v %x, want %v %x", c.Name, c.HasOriginDefault, c.OriginDefault, want.HasOriginDefault, want.OriginDefault)
		}
	}
}

// invalidTables are changes to the table accounts that make a definition
// that a build cannot read and write.
var invalidTables = []struct {
	name   string
	change func(*Table)
}{
	{"the object ID 0", func(t *Table) { t.ID = 0 }},
	{"a key version that this build does not know", func(t *Table) { t.KeyVersion = 2 }},
	{"no key version", func(t *Table) { t.KeyVersion = 0 }},
	{"a column of Nullable(Array(INT64))", func(t *Table) {
		t.Columns[4].Type = typestest.Nullable(typestest.Must(types.ArrayOf(int64Type)))
	}},
	{"a field of Nullable(Map(STRING, INT64)) in a column", func(t *Table) {
		m := typestest.Nullable(typestest.Must(types.MapOf(stringType, int64Type)))
		t.Columns[4].Type = typestest.Must(types.StructOf([]types.Field{{Name: "m", ID: 1, Type: m}}))
		t.Columns[4].MaxFieldID = 1
	}},
	{"a column with the ID 0", func(t *Table) { t.Columns[1].ID = 0 }},
	{"a column ID above the highest column ID", func(t *Table) { t.MaxColumnID = 4 }},
	{"two columns with one ID", func(t *Table) { t.Columns[2].ID = t.Columns[1].ID }},
	{"two columns with one name", func(t *Table) { t.Columns[2].Name = t.Columns[1].Name }},
	{"a column with no name", func(t *Table) { t.Columns[3].Name = "" }},
	{"a column of no type", func(t *Table) { t.Columns[3].Type = types.Type{} }},
	{"a primary key with the constraint ID 0", func(t *Table) { t.PrimaryKey.ID = 0 }},
	{"a primary key above the highest constraint ID", func(t *Table) { t.MaxConstraintID = 0 }},
	{"a primary key with no name", func(t *Table) { t.PrimaryKey.Name = "" }},
	{"a primary key with no column", func(t *Table) { t.PrimaryKey.Columns = nil }},
	{"a primary key with a column that the table does not have", func(t *Table) { t.PrimaryKey.Columns = []ColumnID{6} }},
	{"a primary key with a column that allows NULL", func(t *Table) { t.PrimaryKey.Columns = []ColumnID{5} }},
	{"a primary key with a column twice", func(t *Table) { t.PrimaryKey.Columns = []ColumnID{1, 2, 1} }},
	{"a tenant column that the table does not have", func(t *Table) { t.TenantColumn, t.TenantType = 6, 40 }},
	{"a BOOL tenant column", func(t *Table) { t.TenantColumn, t.TenantType = 4, 40 }},
	{"a STRING tenant column of no tenant type", func(t *Table) { t.TenantColumn, t.TenantType = 2, 40 }},
	{"a tenant column of a nominal type that is no tenant type", func(t *Table) {
		t.Columns[1].Type = types.NominalOf(types.NominalTarget{ID: 40, Schema: "public", Name: "label"}, stringType)
		t.TenantColumn, t.TenantType = 2, 40
	}},
	{"a tenant column of another tenant type", func(t *Table) { withTenant(t, 2, 40).TenantType = 41 }},
	{"a tenant column without a tenant type", func(t *Table) { withTenant(t, 2, 40).TenantType = 0 }},
	{"a tenant type without a tenant column", func(t *Table) { t.TenantType = 40 }},
	{"a tenant column that allows NULL", func(t *Table) {
		t.Columns[4].Type = typestest.Nullable(tenantType(40, stringType))
		t.TenantColumn, t.TenantType = 5, 40
	}},
	{"a tenant column with AUTO_INCREMENT", func(t *Table) { withTenant(t, 3, 40).Columns[2].AutoIncrement = true }},
	{"a tenant column with DEFAULT", func(t *Table) {
		withTenant(t, 2, 40).Columns[1].Default = &Expression{SQL: "'a'"}
	}},
	{"a value of the rows before a column that ADD COLUMN did not add", func(t *Table) { t.Columns[3].OriginDefault = []byte{2, 1} }},
	{"a value of the rows before a column with no payload after its header", func(t *Table) {
		t.Columns[3].HasOriginDefault, t.Columns[3].OriginDefault = true, []byte{2}
	}},
	{"a value of the rows before a column with the header of NULL", func(t *Table) {
		t.Columns[4].HasOriginDefault, t.Columns[4].OriginDefault = true, []byte{0}
	}},
	{"a value of the rows before a column with bytes after its payload", func(t *Table) {
		t.Columns[3].HasOriginDefault, t.Columns[3].OriginDefault = true, []byte{2, 1, 0}
	}},
}

func TestEncodeDescriptorRefusesADefinitionThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidTables {
		tbl := accounts(t, 5)
		c.change(tbl)
		if _, err := EncodeDescriptor(tbl); err == nil {
			t.Errorf("%s: no error", c.name)
		}
	}
	for name, d := range map[string]Descriptor{
		"nil":                       nil,
		"a namespace with the ID 0": &Namespace{},
		"a table with no column":    NewTable(5),
	} {
		if _, err := EncodeDescriptor(d); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestDecodeDescriptorRefusesAValueThatIsNoDefinitionThatABuildCanUse(t *testing.T) {
	values := map[string][]byte{
		"bytes of no message": {0xff},
		"no kind":             {},
		// The field 4 of Descriptor is no kind of this build.
		"a kind that this build does not know": {0x22, 0x00},
	}
	for _, c := range invalidTables {
		tbl := accounts(t, 5)
		c.change(tbl)
		if tbl.ID == 0 {
			// The ID is in the key, not in the value.
			continue
		}
		tm, err := tableMessage(tbl)
		if err != nil {
			t.Fatal(err)
		}
		values[c.name] = mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tm}})
	}
	unknownType, err := tableMessage(accounts(t, 5))
	if err != nil {
		t.Fatal(err)
	}
	unknownType.Columns[1].Type.Kind = 99
	values["a type that this build does not know"] = mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: unknownType}})
	noPrimaryKey, err := tableMessage(accounts(t, 5))
	if err != nil {
		t.Fatal(err)
	}
	noPrimaryKey.PrimaryKey = nil
	values["no primary key"] = mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: noPrimaryKey}})
	for name, value := range values {
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", name, got)
		}
	}
	namespace := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Namespace{Namespace: &internalv1.NamespaceDescriptor{}}})
	if got, err := DecodeDescriptor(0, namespace); err == nil {
		t.Errorf("DecodeDescriptor of a namespace at the object ID 0 = %+v, want an error", got)
	}
}

func mustMarshal(t *testing.T, msg *internalv1.Descriptor) []byte {
	t.Helper()
	value, err := marshal(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return value
}

func TestATableGivesIDsAboveTheHighestIDs(t *testing.T) {
	tbl := NewTable(5)
	if tbl.KeyVersion != NewTableKeyVersion {
		t.Errorf("a new table has the key version %d, want %d", tbl.KeyVersion, NewTableKeyVersion)
	}
	// The table gave the IDs up to 7 to columns and up to 2 to constraints,
	// which it dropped.
	tbl.MaxColumnID, tbl.MaxConstraintID = 7, 2
	for i, want := range []ColumnID{8, 9} {
		got, err := tbl.AddColumn([]string{"a", "b"}[i], int64Type)
		if err != nil || got != want || tbl.MaxColumnID != want {
			t.Fatalf("AddColumn = %d, %v, and the highest column ID is %d, want %d", got, err, tbl.MaxColumnID, want)
		}
	}
	if err := tbl.SetPrimaryKey("pk", []ColumnID{9}); err != nil || tbl.PrimaryKey.ID != 3 || tbl.MaxConstraintID != 3 {
		t.Fatalf("SetPrimaryKey = %v, and the key has the constraint ID %d of the highest %d, want 3", err, tbl.PrimaryKey.ID, tbl.MaxConstraintID)
	}
	if err := tbl.SetPrimaryKey("pk2", []ColumnID{8}); err == nil || tbl.PrimaryKey.Name != "pk" {
		t.Errorf("a second SetPrimaryKey = %v, and the key has the name %q", err, tbl.PrimaryKey.Name)
	}

	// Dropping the column 8 keeps the highest column ID, so the next column
	// does not get the ID 8 again.
	tbl.Columns = slices.DeleteFunc(tbl.Columns, func(c Column) bool { return c.ID == 8 })
	value, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	d, err := DecodeDescriptor(5, value)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	decoded := d.(*Table)
	if decoded.MaxColumnID != 9 || decoded.MaxConstraintID != 3 {
		t.Errorf("the decoded table has the highest column ID %d and constraint ID %d, want 9 and 3", decoded.MaxColumnID, decoded.MaxConstraintID)
	}
	if got, err := decoded.AddColumn("c", stringType); err != nil || got != 10 {
		t.Errorf("AddColumn after a drop = %d, %v, want 10", got, err)
	}

	full := NewTable(5)
	full.MaxColumnID, full.MaxConstraintID = math.MaxUint32, math.MaxUint32
	if got, err := full.AddColumn("a", int64Type); err == nil || len(full.Columns) != 0 || full.MaxColumnID != math.MaxUint32 {
		t.Errorf("AddColumn after the highest column ID = %d, %v, and the table has %d columns", got, err, len(full.Columns))
	}
	if err := full.SetPrimaryKey("pk", []ColumnID{1}); err == nil || full.PrimaryKey.ID != 0 {
		t.Errorf("SetPrimaryKey after the highest constraint ID = %v, and the key has the constraint ID %d", err, full.PrimaryKey.ID)
	}
}

func TestATableFindsItsColumns(t *testing.T) {
	tbl := gaps(5)
	for pos, c := range tbl.Columns {
		if got, found := tbl.ColumnIndex(c.ID); !found || got != ColPos(pos) {
			t.Errorf("ColumnIndex(%d) = %d, %v, want %d", c.ID, got, found, pos)
		}
		if got, found := tbl.ColumnIndexByName(c.Name); !found || got != ColPos(pos) {
			t.Errorf("ColumnIndexByName(%q) = %d, %v, want %d", c.Name, got, found, pos)
		}
	}
	if _, found := tbl.ColumnIndex(3); found {
		t.Error("ColumnIndex finds the ID 3, which no column has")
	}
	if _, found := tbl.ColumnIndexByName("c3"); found {
		t.Error("ColumnIndexByName finds the name c3, which no column has")
	}
}

// FuzzDecodeDescriptor decodes the bytes as the value of a descriptor key.
// A definition that it takes encodes and decodes to the same definition.
func FuzzDecodeDescriptor(f *testing.F) {
	nt := &NominalType{ID: 7, Base: types.Of(types.UUID), Users: []TypeUser{{UserKind: KindTable, Table: 10, Column: 1, TableName: "public.t"}}}
	sharedWithLink := accounts(f, 7)
	sharedWithLink.Shared = true
	_, _ = sharedWithLink.AddLink(Link{Name: "parent", Columns: []ColumnID{2}, TargetTable: 7, TargetSchema: "public", TargetName: "accounts", Enforced: true})
	_, _ = sharedWithLink.AddIndex(2)
	sharedWithLink.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: 7, Link: 1, TableName: "public.accounts", LinkName: "parent", Enforced: true})
	pendingTbl := accounts(f, 7)
	jid, _ := parseTestJobID("01947c00-0000-7000-8000-000000000001")
	pendingTbl, err := BeginOnlineDDL(pendingTbl, jid, StartAddIndex{Column: 2, KeyVersion: KeyVersion1})
	if err != nil {
		f.Fatalf("BeginOnlineDDL: %v", err)
	}
	for _, d := range append(someDescriptors(f), nt, sharedWithLink, pendingTbl) {
		value, err := EncodeDescriptor(d)
		if err != nil {
			f.Fatalf("EncodeDescriptor: %v", err)
		}
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value []byte) {
		d, err := DecodeDescriptor(7, value)
		if err != nil {
			return
		}
		again, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatalf("EncodeDescriptor of the decoded %+v: %v", d, err)
		}
		got, err := DecodeDescriptor(7, again)
		if err != nil || !reflect.DeepEqual(got, d) {
			t.Errorf("the decoded %+v encodes and decodes to %+v, %v", d, got, err)
		}
	})
}

// typed returns a table with the ID id, with a primary key of one INT64
// column, and a column of each type of columns after it, named c1, c2, and
// so on. The table gives IDs to the fields of the types.
func typed(t testing.TB, id ObjectID, columns ...types.Type) *Table {
	t.Helper()
	tbl := NewTable(id)
	if _, err := tbl.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	for i, typ := range columns {
		if _, err := tbl.AddColumn(fmt.Sprintf("c%d", i+1), typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("pk", []ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// A table with columns of any type decodes to its definition: each type
// with its arguments, its parts, and the IDs of its fields, for types made
// at random up to four levels deep.
func TestEveryTypeDecodesToTheTypeThatWasEncoded(t *testing.T) {
	r := rand.New(rand.NewPCG(0x63617467, 1))
	for i := range 300 {
		tbl := typed(t, ObjectID(5+i), typestest.ColumnType(r, 4), typestest.ColumnType(r, 4), typestest.ColumnType(r, 1))
		value, err := EncodeDescriptor(tbl)
		if err != nil {
			t.Fatalf("EncodeDescriptor of the types %s, %s, %s: %v", tbl.Columns[1].Type, tbl.Columns[2].Type, tbl.Columns[3].Type, err)
		}
		got, err := DecodeDescriptor(tbl.ID, value)
		if err != nil || !reflect.DeepEqual(got, tbl) {
			t.Fatalf("the table of the types %s, %s, %s decodes to %+v, %v", tbl.Columns[1].Type, tbl.Columns[2].Type, tbl.Columns[3].Type, got, err)
		}
	}
}

// A column gives each field of a Struct in its type an ID, and the catalog
// refuses a type whose field IDs break the rules: an ID from 1 to the
// highest ID of the column, no ID twice in the column, and growing IDs in
// the order of the fields of a Struct. A primary key has no column of a
// type without an order.
func TestTheCatalogRefusesTheFieldIDsThatBreakTheRules(t *testing.T) {
	f := func(name string, id types.FieldID, t types.Type) types.Field {
		return types.Field{Name: name, ID: id, Type: t}
	}
	str := func(fields ...types.Field) types.Type { return typestest.Must(types.StructOf(fields)) }
	arr := func(t types.Type) types.Type { return typestest.Must(types.ArrayOf(t)) }
	tbl := typed(t, 5, arr(str(f("a", 0, int64Type), f("b", 0, str(f("c", 0, int64Type))))))
	if tbl.Columns[1].MaxFieldID != 3 {
		t.Fatalf("the column has the highest field ID %d, want 3", tbl.Columns[1].MaxFieldID)
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	for name, c := range map[string]struct {
		typ types.Type
		max types.FieldID
	}{
		"a field with the ID 0":                  {str(f("a", 0, int64Type)), 1},
		"a field ID above the highest":           {str(f("a", 2, int64Type)), 1},
		"one ID in two Structs":                  {str(f("a", 1, int64Type), f("b", 2, str(f("c", 1, int64Type)))), 2},
		"IDs out of the order of the fields":     {str(f("a", 2, int64Type), f("b", 1, int64Type)), 2},
		"one ID in two fields of one Struct":     {str(f("a", 1, int64Type), f("b", 1, int64Type)), 2},
		"an ID in a Map that the column did not": {typestest.Must(types.MapOf(stringType, str(f("a", 9, int64Type)))), 1},
	} {
		bad := typed(t, 5)
		bad.Columns = append(bad.Columns, Column{ID: 2, Name: "c", Type: c.typ, MaxFieldID: c.max})
		bad.MaxColumnID = 2
		if _, err := EncodeDescriptor(bad); err == nil {
			t.Errorf("%s: EncodeDescriptor has no error", name)
		}
		tm, err := tableMessage(bad)
		if err != nil {
			t.Fatal(err)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tm}})
		if _, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor has no error", name)
		}
	}
	for _, typ := range []types.Type{types.Of(types.JSON), arr(int64Type), str(f("a", 1, int64Type))} {
		bad := typed(t, 5, typ)
		bad.PrimaryKey.Columns = []ColumnID{2}
		if _, err := EncodeDescriptor(bad); err == nil {
			t.Errorf("EncodeDescriptor of a primary key of %s has no error", typ)
		}
	}
}

// The catalog refuses a type in a descriptor that is no type of the DB: a
// part without a type, a type that breaks a rule of the types, and a time
// zone that the server does not have. Such a descriptor is broken data, so
// the error has no reason of a request, such as INVALID_VALUE: the server
// reports it as a defect.
func TestDecodeDescriptorRefusesATypeThatIsNoTypeOfTheDB(t *testing.T) {
	kind := func(k internalv1.TypeKind) *internalv1.ColumnType { return &internalv1.ColumnType{Kind: k} }
	for name, typ := range map[string]*internalv1.ColumnType{
		"an Array of no type":                     kind(internalv1.TypeKind_TYPE_KIND_ARRAY),
		"a Map with no key":                       {Kind: internalv1.TypeKind_TYPE_KIND_MAP, Element: kind(internalv1.TypeKind_TYPE_KIND_INT64)},
		"a Map of JSON keys":                      {Kind: internalv1.TypeKind_TYPE_KIND_MAP, Key: kind(internalv1.TypeKind_TYPE_KIND_JSON), Element: kind(internalv1.TypeKind_TYPE_KIND_INT64)},
		"an Array of Nullable(INT64)":             {Kind: internalv1.TypeKind_TYPE_KIND_ARRAY, Element: &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64, Nullable: true}},
		"Nullable(Array(INT64))":                  {Kind: internalv1.TypeKind_TYPE_KIND_ARRAY, Nullable: true, Element: kind(internalv1.TypeKind_TYPE_KIND_INT64)},
		"a field of Nullable(Map(STRING, INT64))": {Kind: internalv1.TypeKind_TYPE_KIND_STRUCT, Fields: []*internalv1.StructField{{Id: 1, Name: "m", Type: &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_MAP, Nullable: true, Key: kind(internalv1.TypeKind_TYPE_KIND_STRING), Element: kind(internalv1.TypeKind_TYPE_KIND_INT64)}}}},
		"a Struct of no field":                    kind(internalv1.TypeKind_TYPE_KIND_STRUCT),
		"a field of no type":                      {Kind: internalv1.TypeKind_TYPE_KIND_STRUCT, Fields: []*internalv1.StructField{{Id: 1, Name: "a"}}},
		"a field with an uppercase name":          {Kind: internalv1.TypeKind_TYPE_KIND_STRUCT, Fields: []*internalv1.StructField{{Id: 1, Name: "A", Type: kind(internalv1.TypeKind_TYPE_KIND_INT64)}}},
		"DECIMAL(0, 0)":                           kind(internalv1.TypeKind_TYPE_KIND_DECIMAL),
		"DECIMAL(5, 6)":                           {Kind: internalv1.TypeKind_TYPE_KIND_DECIMAL, Precision: 5, Scale: 6},
		"a kind that this build lacks":            kind(99),
	} {
		msg, err := tableMessage(accounts(t, 5))
		if err != nil {
			t.Fatal(err)
		}
		msg.Columns[1].Type = typ
		msg.Columns[1].MaxFieldId = 1
		got, err := DecodeDescriptor(5, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}}))
		if err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", name, got)
		}
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			t.Errorf("%s: DecodeDescriptor fails with the reason %v, want an error without a reason", name, e.Reason())
		}
	}
}

// EventsOf gives the events of a Stream and of a Queue alone, and
// ColumnSchemaOf the columns of a table, a Stream, and a Queue alone: the
// ColumnSchema that each embeds.
func TestTheColumnsOfEachKindOfDefinition(t *testing.T) {
	tbl := accounts(t, 3)
	s, q := NewStream(4), newQueue(5)
	for _, c := range []struct {
		d          Descriptor
		events     *EventSchema
		columns    *ColumnSchema
		hasColumns bool
	}{
		{&Namespace{ID: 1}, nil, nil, false},
		{&NominalType{ID: 2}, nil, nil, false},
		{tbl, nil, &tbl.ColumnSchema, true},
		{s, &s.Schema, &s.Schema.ColumnSchema, true},
		{q, &q.Schema, &q.Schema.ColumnSchema, true},
		{newConsumer(6), nil, nil, false},
		{newSchedule(7), nil, nil, false},
	} {
		e, ok := EventsOf(c.d)
		if e != c.events || ok != (c.events != nil) {
			t.Errorf("EventsOf(the %s) = %p, %v, want %p", c.d.Object().Kind, e, ok, c.events)
		}
		cs, ok := ColumnSchemaOf(c.d)
		if cs != c.columns || ok != c.hasColumns {
			t.Errorf("ColumnSchemaOf(the %s) = %p, %v, want %p", c.d.Object().Kind, cs, ok, c.columns)
		}
	}
}

// TenantSpec gives the column and the tenant type of TENANT KEY, and false
// without TENANT KEY.
func TestTheTenantKeyOfAColumnSchema(t *testing.T) {
	tbl := withTenant(accounts(t, 3), 1, 40)
	if spec, has := tbl.TenantSpec(); !has || spec != (TenantKeySpec{Column: 1, Type: 40}) || !tbl.HasTenant() {
		t.Errorf("TenantSpec() = %+v, %v, want the column 1 of the tenant type 40", spec, has)
	}
	if spec, has := accounts(t, 4).TenantSpec(); has || accounts(t, 4).HasTenant() {
		t.Errorf("TenantSpec() of a table without TENANT KEY = %+v, true", spec)
	}
}

// Each kind of object has the type that an error and EXPLAIN name it by.
func TestTheObjectTypeOfEachKind(t *testing.T) {
	for k, want := range map[ObjectKind]string{
		KindNamespace: ObjectSchema, KindTable: ObjectTable, KindStream: ObjectStream, KindConsumer: ObjectConsumer,
		KindType: ObjectNominalType, KindQueue: ObjectQueue, KindSchedule: ObjectSchedule,
	} {
		if got := k.ObjectType(); got != want {
			t.Errorf("%s.ObjectType() = %q, want %q", k, got, want)
		}
	}
}
