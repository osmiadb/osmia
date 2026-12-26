package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type multiTableCatalog map[string]*catalog.Table

func (m multiTableCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns == catalog.PublicID {
		if t, ok := m[name]; ok {
			return t.Object(), true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (m multiTableCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, t := range m {
		if t.ID == id {
			return t, true, nil
		}
	}
	return nil, false, nil
}

func TestPKLinkPathNeedSkipsUnreadColumns(t *testing.T) {
	cust := catalog.NewTable(41)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "name", Type: types.Of(types.String)},
		{Name: "secret", Type: types.Of(types.String)},
	} {
		if _, err := cust.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := cust.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	inv := catalog.NewTable(42)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "customer_id", Type: types.Of(types.Int64)},
	} {
		if _, err := inv.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := inv.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := inv.AddLink(catalog.Link{
		Name:         "customer",
		Columns:      []catalog.ColumnID{2},
		TargetTable:  cust.ID,
		TargetSchema: "public",
		TargetName:   "customers",
		Enforced:     true,
		Stage:        catalog.StagePublic,
	}); err != nil {
		t.Fatal(err)
	}

	cat := multiTableCatalog{
		"customers": cust,
		"invoices":  inv,
	}
	parsed, perr := syntax.Parse("SELECT i.customer.name FROM invoices AS i")
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	paths := plan.Paths(plan.Build(bound.Statement))
	if len(paths) != 1 {
		t.Fatalf("got %d paths, want 1", len(paths))
	}
	p := paths[0]
	if p.Key.Kind() != catalog.PrimaryKeyKind || p.AllColumns {
		t.Fatalf("path Key=%v AllColumns=%v, want primary key and !AllColumns", p.Key, p.AllColumns)
	}
	if got := pathColumns(p); got != nil {
		t.Fatalf("pathColumns(PK path) = %v, want nil (no covering scan)", got)
	}
	need := pathNeed(p)
	if got := need.Level(1); got != codec.NeedValue {
		t.Errorf("need.Level(name=1) = %v, want NeedValue", got)
	}
	if got := need.Level(2); got != codec.NeedNone {
		t.Errorf("need.Level(secret=2) = %v, want NeedNone (PK link path must not decode unread columns)", got)
	}
}
