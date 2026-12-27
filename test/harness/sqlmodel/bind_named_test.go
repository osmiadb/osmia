package sqlmodel_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestBindNamedAndInsertSelectOnConflict(t *testing.T) {
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	src := &catalog.Table{
		ID: 1, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	dst := &catalog.Table{
		ID: 2, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns:    []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	if err := cat.PutTable("src", src); err != nil {
		t.Fatal(err)
	}
	if err := cat.PutTable("dst", dst); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(cat)
	if err := st.Put(src.ID, []history.Value{history.Int64Value(1), history.Int64Value(10)}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(src.ID, []history.Value{history.Int64Value(2), history.Int64Value(20)}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(dst.ID, []history.Value{history.Int64Value(1), history.Int64Value(99)}); err != nil {
		t.Fatal(err)
	}

	parsed, err := syntax.Parse("UPDATE dst SET n = $val WHERE id = $target AND n > $min_n OR n = $val")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqlmodel.BindNamed(cat, parsed, []history.Value{history.Int64Value(1)}); err == nil {
		t.Fatal("BindNamed with mismatched param count succeeded, want error")
	}
	bound, bindErr := sqlmodel.BindNamed(cat, parsed, []history.Value{history.Int64Value(42), history.Int64Value(1), history.Int64Value(50)})
	if bindErr != nil {
		t.Fatalf("BindNamed failed: %v", bindErr)
	}
	tx := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	if _, err := tx.Run(bound); err != nil {
		t.Fatalf("tx.Run(bound) failed: %v", err)
	}
	if got := tx.Changes(); len(got) != 1 || got[0].Values[1].Int64 == nil || *got[0].Values[1].Int64 != 42 {
		t.Fatalf("BindNamed update changes = %+v, want row 1 set to 42", got)
	}

	// INSERT ... SELECT ... ON CONFLICT DO NOTHING (unindexed input count).
	insParsed, err := syntax.Parse("INSERT INTO dst (id, n) SELECT id, n FROM src ON CONFLICT (id) DO NOTHING")
	if err != nil {
		t.Fatal(err)
	}
	insBound, insBindErr := sqlmodel.BindNamed(cat, insParsed, nil)
	if insBindErr != nil {
		t.Fatalf("BindNamed INSERT...SELECT failed: %v", insBindErr)
	}
	tx2 := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{})
	if _, err := tx2.Run(insBound); err != nil {
		t.Fatalf("INSERT ... SELECT ON CONFLICT failed: %v", err)
	}
	if got := tx2.Changes(); len(got) != 1 || *got[0].Values[0].Int64 != 2 {
		t.Fatalf("INSERT ... SELECT ON CONFLICT changes = %+v, want only row 2 inserted", got)
	}
}
