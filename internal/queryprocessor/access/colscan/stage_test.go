package colscan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestNewExcludesNonPublicColumnsWhenColumnsIsNil(t *testing.T) {
	def := catalog.NewTable(42)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("pub", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("del", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("wo", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	def.Columns[2].Stage = catalog.StageDeleteOnly
	def.Columns[3].Stage = catalog.StageWriteOnly
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	tx := &fakeScanSource{}
	sc, err := New(source.TransactionalScan(tx, tx), acct, tbl, nil, &Options{Columnar: source.TransactionalColumnar(tx)})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sc.cols, []ids.ColumnID{1, 2}) {
		t.Fatalf("sc.cols = %v, want [1 2] (non-StagePublic excluded when opts.Columns == nil)", sc.cols)
	}
	if sc.uses[2] != 0 || sc.uses[3] != 0 {
		t.Fatalf("sc.uses = %v, want 0 for non-StagePublic positions 2 and 3", sc.uses)
	}
}
