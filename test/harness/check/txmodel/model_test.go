package txmodel

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestModelApplyTracksTableVersionsAndCanBeNoOpDDL(t *testing.T) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	tbl := catalog.NewTable(42)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	ch := NewEntryChanges()
	ch.Names["t"] = 42
	ch.Tables[42] = tbl
	if err := m.Apply(1, ch, nil); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	v := m.Version("t", 1)
	if v == nil || v.Table == nil || v.Table.ID != 42 {
		t.Fatalf("Version(t, 1) = %+v, want table ID 42", v)
	}
	p, perr := syntax.Parse("CREATE TABLE IF NOT EXISTS t (k INT64, PRIMARY KEY (k))")
	if perr != nil {
		t.Fatal(perr)
	}
	if !CanBeNoOpDDL([]syntax.Statement{p.Statement}) {
		t.Fatal("CanBeNoOpDDL returned false for CREATE TABLE IF NOT EXISTS")
	}
	if EntryRowViolations(logentry.LSN(1), NewEntryChanges()) != nil {
		t.Fatal("EntryRowViolations returned violations for empty EntryChanges")
	}
	rawKey, err := RowRawKey(tbl, []history.Value{history.Int64Value(7)})
	if err != nil || len(rawKey) == 0 {
		t.Fatalf("RowRawKey = (%x, %v), want non-empty key", rawKey, err)
	}
}
