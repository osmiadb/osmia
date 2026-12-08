package catalog

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// employees returns a table with the ID id, with links to the table 4 and
// to itself, and the incoming links of the table 5 that point to it.
func employees(t testing.TB, id ObjectID) *Table {
	t.Helper()
	tbl := typed(t, id, int64Type, typestest.Nullable(int64Type))
	if _, err := tbl.AddLink("dept", []ColumnID{2}, 4, "public", "depts"); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddLink("manager", []ColumnID{3}, id, "public", "employees"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []ColumnID{2, 3} {
		mustAdd(t, func() error { _, err := tbl.AddLinkAutoIndex(c); return err })
	}
	tbl.AddIncomingTableLink(IncomingTableLink{Table: 5, Link: 1, TableName: "public.badges", LinkName: "emp"})
	tbl.AddIncomingTableLink(IncomingTableLink{Table: id, Link: 2, TableName: "public.employees", LinkName: "manager"})
	return tbl
}

func TestTheLinksOfATableDecodeToTheDefinitionThatWasEncoded(t *testing.T) {
	tbl := employees(t, 9)
	wantIncoming := []IncomingTableLink{
		{Table: 5, Link: 1, TableName: "public.badges", LinkName: "emp"},
		{Table: 9, Link: 2, TableName: "public.employees", LinkName: "manager"},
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
		{"a non-PK-prefix link without its auto index", func(t *Table) { t.Indexes = t.Indexes[1:] }},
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
	l1, err := tbl.AddLink("self", []ColumnID{2}, 0, "public", "t")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddLink("dept", []ColumnID{3}, 4, "public", "depts"); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, func() error { _, err := tbl.AddLinkAutoIndex(2); return err })
	mustAdd(t, func() error { _, err := tbl.AddLinkAutoIndex(3); return err })
	tbl.AddIncomingTableLink(IncomingTableLink{Table: 0, Link: l1, TableName: "public.t", LinkName: "self"})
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
	tbl.AddIncomingTableLink(IncomingTableLink{Table: 5, Link: 2, TableName: "public.badges", LinkName: "other"})
	tbl.RemoveIncomingTableLink(5, 1)
	want := []IncomingTableLink{
		{Table: 5, Link: 2, TableName: "public.badges", LinkName: "other"},
		{Table: 6, Link: 2, TableName: "public.employees", LinkName: "manager"},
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
