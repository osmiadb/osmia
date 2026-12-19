package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestExistsFormIsNotBatchableCorrelatedSubquery(t *testing.T) {
	tbl := catalog.NewTable(1)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat := oneTable{t: tbl}
	p, perr := syntax.Parse("SELECT EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id) FROM t")
	if perr != nil {
		t.Fatal(perr)
	}
	b, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	item := b.Statement.(*bind.Select).Items[0]
	if _, ok := item.Form().(bind.ExistsForm); !ok {
		t.Fatalf("item form = %T, want ExistsForm", item.Form())
	}
	if isBatchableCorrelatedSubquery(item) {
		t.Fatalf("isBatchableCorrelatedSubquery(ExistsForm) = true, want false")
	}
}
