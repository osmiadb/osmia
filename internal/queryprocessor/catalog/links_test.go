package catalog

import (
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func mustTestIdent(t testing.TB, kind dberr.ConstMsg, name string) dberr.Ident {
	t.Helper()
	vn, err := types.ParseName(kind, name)
	if err != nil {
		t.Fatal(err)
	}
	return dberr.IdentOf(vn)
}

func mustTestQualifiedIdent(t testing.TB, full string) dberr.Ident {
	t.Helper()
	s, o := splitIdent(full)
	return dberr.Qualified(s, o)
}

// employees returns a table with the ID id, with links to the table 4 and
// to itself, and the incoming links of the table 5 that point to it.
func employees(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tbl := typed(t, id, int64Type, typestest.Nullable(int64Type))
	if _, err := tbl.AddLink(Link{Name: "dept", Columns: []ColumnID{2}, TargetTable: 4, TargetSchema: "public", TargetName: "depts", TargetSchemaIdent: mustTestIdent(t, "schema", "public"), TargetNameIdent: mustTestIdent(t, "table", "depts"), Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddLink(Link{Name: "manager", Columns: []ColumnID{3}, TargetTable: id, TargetSchema: "public", TargetName: "employees", TargetSchemaIdent: mustTestIdent(t, "schema", "public"), TargetNameIdent: mustTestIdent(t, "table", "employees"), Enforced: true}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []ColumnID{2, 3} {
		mustAdd(t, func() error { _, err := tbl.AddIndex(c); return err })
	}
	tbl.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: 5, Link: 1, TableName: "public.badges", LinkName: "emp", TableIdent: mustTestQualifiedIdent(t, "public.badges"), LinkIdent: mustTestIdent(t, "link", "emp")})
	tbl.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: id, Link: 2, TableName: "public.employees", LinkName: "manager", TableIdent: mustTestQualifiedIdent(t, "public.employees"), LinkIdent: mustTestIdent(t, "link", "manager"), Enforced: true})
	return tbl
}

func TestTheLinksOfATableDecodeToTheDefinitionThatWasEncoded(t *testing.T) {
	tbl := employees(t, 9)
	wantIncoming := []IncomingTableLink{
		{ChildKind: KindTable, Table: 5, Link: 1, TableName: "public.badges", LinkName: "emp", TableIdent: mustTestQualifiedIdent(t, "public.badges"), LinkIdent: mustTestIdent(t, "link", "emp")},
		{ChildKind: KindTable, Table: 9, Link: 2, TableName: "public.employees", LinkName: "manager", TableIdent: mustTestQualifiedIdent(t, "public.employees"), LinkIdent: mustTestIdent(t, "link", "manager"), Enforced: true},
	}
	if !reflect.DeepEqual(tbl.IncomingTableLinks, wantIncoming) {
		t.Errorf("IncomingTableLinks = %v, want %v", tbl.IncomingTableLinks, wantIncoming)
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
	g.RemoveIncomingTableLinks(5)
	if want := wantIncoming[1:]; !reflect.DeepEqual(g.IncomingTableLinks, want) {
		t.Errorf("after RemoveIncomingTableLinks(5) = %v, want %v", g.IncomingTableLinks, want)
	}
}

func TestTheCatalogRefusesLinksThatBreakTheRules(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*Table)
	}{
		{"an ENFORCED non-PK-prefix link without its index", func(t *Table) { t.Indexes = t.Indexes[1:] }},
		{"a link above MaxLinkID", func(t *Table) { t.MaxLinkID = 1 }},
		{"a link with no name", func(t *Table) { t.Links[0].Name = "" }},
		{"a link with no columns", func(t *Table) { t.Links[0].Columns = nil }},
		{"a link with no target", func(t *Table) { t.Links[0].TargetTable = 0 }},
		{"a link sharing a column name", func(t *Table) { t.Links[0].Name = t.Columns[0].Name }},
		{"two links with one name", func(t *Table) { t.Links[1].Name = t.Links[0].Name }},
		{"a self-link not listed in IncomingTableLinks", func(t *Table) { t.IncomingTableLinks = t.IncomingTableLinks[:1] }},
		{"incoming links out of order", func(t *Table) {
			t.IncomingTableLinks[0], t.IncomingTableLinks[1] = t.IncomingTableLinks[1], t.IncomingTableLinks[0]
		}},
		{"duplicate incoming link", func(t *Table) {
			t.IncomingTableLinks = append(t.IncomingTableLinks, t.IncomingTableLinks[1])
		}},
		{"incoming link without table name", func(t *Table) { t.IncomingTableLinks[0].TableName = "" }},
		{"incoming link without link name", func(t *Table) { t.IncomingTableLinks[0].LinkName = "" }},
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
}

func TestSetIDGivesTheLinksOfATableToItselfItsID(t *testing.T) {
	tbl := typed(t, 0, typestest.Nullable(int64Type), int64Type)
	l1, err := tbl.AddLink(Link{Name: "self", Columns: []ColumnID{2}, TargetTable: 0, TargetSchema: "public", TargetName: "t", Enforced: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddLink(Link{Name: "dept", Columns: []ColumnID{3}, TargetTable: 4, TargetSchema: "public", TargetName: "depts", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, func() error { _, err := tbl.AddIndex(2); return err })
	mustAdd(t, func() error { _, err := tbl.AddIndex(3); return err })
	tbl.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: 0, Link: l1, TableName: "public.t", LinkName: "self", Enforced: true})
	tbl.SetID(8)
	if got := tbl.Links[0].TargetTable; got != 8 {
		t.Errorf("self-link target = %d, want 8", got)
	}
	if got := tbl.Links[1].TargetTable; got != 4 {
		t.Errorf("external link target = %d, want 4", got)
	}
	if got := tbl.IncomingTableLinks[0].Table; got != 8 {
		t.Errorf("incoming self-link table = %d, want 8", got)
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Errorf("EncodeDescriptor after SetID: %v", err)
	}
}

func TestRemoveIncomingTableLinkKeepsOtherLinks(t *testing.T) {
	tbl := employees(t, 6)
	tbl.AddIncomingTableLink(IncomingTableLink{ChildKind: KindTable, Table: 5, Link: 2, TableName: "public.badges", LinkName: "other", TableIdent: mustTestQualifiedIdent(t, "public.badges"), LinkIdent: mustTestIdent(t, "link", "other")})
	tbl.RemoveIncomingTableLink(5, 1)
	want := []IncomingTableLink{
		{ChildKind: KindTable, Table: 5, Link: 2, TableName: "public.badges", LinkName: "other", TableIdent: mustTestQualifiedIdent(t, "public.badges"), LinkIdent: mustTestIdent(t, "link", "other")},
		{ChildKind: KindTable, Table: 6, Link: 2, TableName: "public.employees", LinkName: "manager", TableIdent: mustTestQualifiedIdent(t, "public.employees"), LinkIdent: mustTestIdent(t, "link", "manager"), Enforced: true},
	}
	if !reflect.DeepEqual(tbl.IncomingTableLinks, want) {
		t.Errorf("after RemoveIncomingTableLink(5, 1) = %+v, want %+v", tbl.IncomingTableLinks, want)
	}
	tbl.RemoveIncomingTableLink(5, 9)
	if !reflect.DeepEqual(tbl.IncomingTableLinks, want) {
		t.Errorf("RemoveIncomingTableLink of missing link changed slice to %+v", tbl.IncomingTableLinks)
	}
	tbl.RemoveIncomingTableLinks(5)
	if want := want[1:]; !reflect.DeepEqual(tbl.IncomingTableLinks, want) {
		t.Errorf("after RemoveIncomingTableLinks(5) = %+v, want %+v", tbl.IncomingTableLinks, want)
	}
}

// The index rule of an ENFORCED link compares its columns and the primary key
// of its table without the tenant column of the table. A covered link reads
// the rows that point to one target row by a prefix of the primary key, with
// the tenant in the place of the tenant column.
func TestTheIndexesThatAnEnforcedLinkNeedsLeaveOutTheTenantColumn(t *testing.T) {
	// Columns: 1 id, 2 ws (tenant column), 3 a, 4 b.
	newTable := func(pk ...ColumnID) *Table {
		tbl := typed(t, 9, int64Type, int64Type, int64Type)
		tbl.PrimaryKey.Columns = pk
		return withTenant(tbl, 2, 40)
	}
	for _, c := range []struct {
		name    string
		pk      []ColumnID
		link    []ColumnID
		covered bool
		index   []ColumnID
		prefix  []int
	}{
		{"the tenant column alone", []ColumnID{1}, []ColumnID{2}, true, nil, nil},
		{"a prefix after the tenant column", []ColumnID{2, 3, 4}, []ColumnID{3}, true, nil, []int{-1, 0}},
		{"the tenant column and a prefix", []ColumnID{2, 3, 4}, []ColumnID{2, 3}, true, nil, []int{-1, 1}},
		{"a prefix with the tenant column inside the key", []ColumnID{3, 2, 4}, []ColumnID{3, 4}, true, nil, []int{0, -1, 1}},
		{"the whole key", []ColumnID{1}, []ColumnID{1}, true, nil, []int{0}},
		{"a column out of the key", []ColumnID{1}, []ColumnID{3}, false, []ColumnID{3}, nil},
		{"the tenant column and a column out of the key", []ColumnID{1}, []ColumnID{2, 3}, false, []ColumnID{3}, nil},
		{"the sole key column and a column out of the key", []ColumnID{1}, []ColumnID{1, 3}, false, []ColumnID{3}, nil},
		{"a key column that is no prefix", []ColumnID{3, 4}, []ColumnID{4}, false, []ColumnID{4}, nil},
		{"two columns, one of a composite key", []ColumnID{3, 4}, []ColumnID{3, 1}, false, []ColumnID{3, 1}, nil},
	} {
		tbl := newTable(c.pk...)
		l := Link{Columns: c.link, Enforced: true}
		if got := tbl.LinkCoveredByKey(l); got != c.covered {
			t.Errorf("%s: LinkCoveredByKey = %t, want %t", c.name, got, c.covered)
		}
		if got := tbl.LinkIndexColumns(l); !reflect.DeepEqual(got, c.index) {
			t.Errorf("%s: LinkIndexColumns = %v, want %v", c.name, got, c.index)
		}
		if got := tbl.LinkKeyPrefix(l); c.covered && !slices.Equal(got, c.prefix) {
			t.Errorf("%s: LinkKeyPrefix = %v, want %v", c.name, got, c.prefix)
		}
	}
}

// The links that point to a table are in the order of the kinds of their
// children, then of the children, and then of the links, and keep their
// kinds and whether they are ENFORCED through the encoding. Only a link of
// a table is ENFORCED.
func TestTheIncomingLinksOfATableKeepTheKindsOfTheirChildren(t *testing.T) {
	tbl := accounts(t, 9)
	for _, l := range []IncomingTableLink{
		{ChildKind: KindQueue, Table: 3, Link: 1, TableName: "public.jobs", LinkName: "account", TableIdent: mustTestQualifiedIdent(t, "public.jobs"), LinkIdent: mustTestIdent(t, "link", "account")},
		{ChildKind: KindTable, Table: 20, Link: 2, TableName: "public.orders", LinkName: "buyer", TableIdent: mustTestQualifiedIdent(t, "public.orders"), LinkIdent: mustTestIdent(t, "link", "buyer"), Enforced: true},
		{ChildKind: KindStream, Table: 4, Link: 1, TableName: "public.paid", LinkName: "account", TableIdent: mustTestQualifiedIdent(t, "public.paid"), LinkIdent: mustTestIdent(t, "link", "account")},
		{ChildKind: KindTable, Table: 20, Link: 1, TableName: "public.orders", LinkName: "seller", TableIdent: mustTestQualifiedIdent(t, "public.orders"), LinkIdent: mustTestIdent(t, "link", "seller")},
	} {
		tbl.AddIncomingTableLink(l)
	}
	var order []string
	for _, l := range tbl.IncomingTableLinks {
		order = append(order, l.TableName+"."+l.LinkName)
	}
	if want := []string{"public.orders.seller", "public.orders.buyer", "public.paid.account", "public.jobs.account"}; !reflect.DeepEqual(order, want) {
		t.Errorf("the incoming links are in the order %v, want %v", order, want)
	}
	value, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeDescriptor(9, value); err != nil || !reflect.DeepEqual(got, tbl) {
		t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v, %v", tbl, got, err)
	}
	for name, l := range map[string]IncomingTableLink{
		"an ENFORCED link of a Stream": {ChildKind: KindStream, Table: 5, Link: 1, TableName: "public.s", LinkName: "a", Enforced: true},
		"a link of no kind":            {Table: 5, Link: 1, TableName: "public.s", LinkName: "a"},
		"a link of a Consumer":         {ChildKind: KindConsumer, Table: 5, Link: 1, TableName: "public.c", LinkName: "a"},
	} {
		bad := tbl.Clone()
		bad.AddIncomingTableLink(l)
		if _, err := EncodeDescriptor(bad); err == nil {
			t.Errorf("EncodeDescriptor took %s", name)
		}
	}
}

// A link that points to a table and a user of a nominal type with no kind in
// the encoding are of a table.
func TestALinkAndAUserWithNoKindAreOfATable(t *testing.T) {
	tbl := accounts(t, 9)
	msg := tableMessage(tbl)
	msg.IncomingTableLinks = []*internalv1.IncomingTableLink{{TableId: 20, LinkId: 1, TableName: "public.orders", LinkName: "a"}}
	got, err := DecodeDescriptor(9, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}}))
	if err != nil {
		t.Fatal(err)
	}
	if l := got.(*Table).IncomingTableLinks[0]; l.ChildKind != KindTable || l.Enforced {
		t.Errorf("the incoming link %+v, want a default link of a table", l)
	}
	nt := &internalv1.TypeDescriptor{BaseType: typeMessage(int64Type), Users: []*internalv1.TypeUser{{TableId: 20, ColumnId: 1, TableName: "public.orders"}}}
	gotType, err := DecodeDescriptor(7, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_NominalType{NominalType: nt}}))
	if err != nil {
		t.Fatal(err)
	}
	if u := gotType.(*NominalType).Users[0]; u.UserKind != KindTable {
		t.Errorf("the user %+v, want a column of a table", u)
	}
}
