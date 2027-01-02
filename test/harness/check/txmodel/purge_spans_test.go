package txmodel

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

func TestEventPurgeSpansAndPostPurgeAbsence(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	m := NewModel(layout)
	typeID := layout.TypeOf("t1")

	evTen := catalog.NewEvent(81)
	evTen.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typeID})
	evGlob := catalog.NewEvent(82)
	evOtherType := catalog.NewEvent(83)
	evOtherType.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typeID + 1})
	m.eventLogDefs[evTen.ID] = evTen
	m.eventLogDefs[evGlob.ID] = evGlob
	m.eventLogDefs[evOtherType.ID] = evOtherType

	tn1 := layout.Keyspace("t1")
	tn2 := layout.Keyspace("t2")
	k1, err := eventkey.EventBySeqKey(evTen.ID, tn1, 1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := eventkey.EventBySeqKey(evTen.ID, tn2, 2)
	if err != nil {
		t.Fatal(err)
	}
	chSeed := NewEntryChanges()
	chSeed.EventEntries = []logentry.Mutation{
		logentry.TablePut{Key: k1, Value: eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 0, Size: 64})},
		logentry.TablePut{Key: k2, Value: eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 1, Size: 64})},
	}
	if err := m.Apply(1, chSeed, nil); err != nil {
		t.Fatal(err)
	}
	if !m.HasEventEntryKeysForTenant("t1") || !m.HasEventEntryKeysForTenant("t2") {
		t.Fatal("expected live 0x2e keys for t1 and t2 before purge")
	}

	bMissing := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      NewEntryChanges(),
		EventHist:    nil,
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		Tenant:       "t1",
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	wantSp, err := eventkey.EventEntrySpan(evTen.ID, tn1.Scope())
	if err != nil {
		t.Fatal(err)
	}
	gotSp, err := bMissing.eventPurgeSpans("t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotSp) != 1 || !bytes.Equal(gotSp[0].Start, wantSp.Start) || !bytes.Equal(gotSp[0].End, wantSp.End) {
		t.Fatalf("eventPurgeSpans = %+v, want [%x, %x)", gotSp, wantSp.Start, wantSp.End)
	}
	if err := bMissing.checkEventPurgeSpans("t1"); err == nil && len(bMissing.Wrong()) == 0 {
		t.Fatal("checkEventPurgeSpans accepted missing 0x2e purge span")
	}

	bRunMissing := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      NewEntryChanges(),
		EventHist:    nil,
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		Tenant:       "t1",
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	purgeStmt, perr := syntax.Parse("PURGE TENANT FORCE")
	if perr != nil {
		t.Fatal(perr)
	}
	if _, err := bRunMissing.Run(purgeStmt.Statement, nil); err != nil {
		t.Fatalf("BatchRun.Run(PURGE TENANT FORCE): %v", err)
	}
	if len(bRunMissing.Wrong()) == 0 {
		t.Fatal("BatchRun.Run(PURGE TENANT FORCE) did not check EVENT 0x2e purge spans")
	}

	chPurge := NewEntryChanges()
	chPurge.EventEntries = []logentry.Mutation{logentry.TableDeleteRange{Lower: wantSp.Start, Upper: wantSp.End}}
	bOK := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      chPurge,
		EventHist:    nil,
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		Tenant:       "t1",
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	if err := bOK.checkEventPurgeSpans("t1"); err != nil {
		t.Fatal(err)
	}
	if len(bOK.Wrong()) != 0 {
		t.Fatalf("unexpected wrong messages: %v", bOK.Wrong())
	}
	if err := m.Apply(2, chPurge, nil); err != nil {
		t.Fatal(err)
	}
	if m.HasEventEntryKeysForTenant("t1") {
		t.Fatal("expected zero 0x2e keys for purged tenant t1")
	}
	if !m.HasEventEntryKeysForTenant("t2") {
		t.Fatal("expected tenant t2 0x2e keys to survive purge of t1")
	}
}
