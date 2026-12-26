package txmodel

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestPurgeSpansIncludeJobKeySpansInOrder(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	m := NewModel(layout)
	typeID := layout.TypeOf("t1")

	tbl := catalog.NewTable(50)
	tCol, err := tbl.AddColumn("tn", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl.Columns[1].AutoIncrement = true
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.TenantColumn, tbl.TenantType = tCol, typeID
	m.tables[tbl.ID] = tbl

	b := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      NewEntryChanges(),
		EventHist:    nil,
		Tenant:       "t1",
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	got, err := b.purgeSpans("t1")
	if err != nil {
		t.Fatalf("purgeSpans: %v", err)
	}

	scope := layout.Keyspace("t1").Scope()
	mustSpan := func(sp keyspace.Span, err error) keyspace.Span {
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	want := []keyspace.Span{
		mustSpan(keyspace.IdempotencyKeySpan(scope)),
		mustSpan(keyspace.TenantStatsSpan(scope)),
		mustSpan(keyspace.TenantJobSpan(scope)),
		mustSpan(keyspace.ActiveDmlJobSpan(scope)),
		mustSpan(keyspace.JobDataSpan(scope)),
		mustSpan(tablekey.TableRowSpan(tbl.ID, scope)),
		mustSpan(tablekey.RowIdMapSpan(tbl.ID, scope)),
		mustSpan(tablekey.RowCellSpan(tbl.ID, scope)),
		mustSpan(tablekey.AutoIncrementSpan(tbl.ID, idCol, scope)),
		mustSpan(tablekey.RowIdCounterSpan(tbl.ID, scope)),
	}
	if len(got) != len(want) {
		t.Fatalf("len(purgeSpans) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].Start, want[i].Start) || !bytes.Equal(got[i].End, want[i].End) {
			t.Errorf("span[%d] = [%x, %x), want [%x, %x)", i, got[i].Start, got[i].End, want[i].Start, want[i].End)
		}
	}
}
