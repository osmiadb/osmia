package txmodel

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The projection of the SHARED tables holds the kinds that TRUNCATE TABLE
// removes.
func TestKeyFateProjectsTheKindsThatTruncateRemoves(t *testing.T) {
	var truncated []keys.Kind
	for _, sp := range truncateTableSpans(1) {
		kind, ok := keys.KindOf(sp.Start)
		if !ok {
			t.Fatalf("span start %x has no key kind", sp.Start)
		}
		truncated = append(truncated, kind)
	}
	for _, kind := range keys.Kinds() {
		if got, want := InProjection(kind), slices.Contains(truncated, kind); got != want {
			t.Errorf("kind %s: InProjection = %t, want %t", kind.Name(), got, want)
		}
	}
}

func TestKeyFateCoversDropTruncateAndPurgeRanges(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	m := NewModel(layout)
	typeID := layout.TypeOf("t1")
	otherTypeID := typeID + 1

	newTable := func(id catalog.ObjectID, tnType ids.TenantTypeID) (*catalog.Table, catalog.ColumnID, catalog.IndexID, catalog.ConstraintID) {
		t.Helper()
		tbl := catalog.NewTable(id)
		var tCol catalog.ColumnID
		if tnType != 0 {
			var err error
			tCol, err = tbl.AddColumn("tn", types.Of(types.String))
			if err != nil {
				t.Fatal(err)
			}
		}
		idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		pos, _ := tbl.ColumnIndex(idCol)
		tbl.Columns[pos].AutoIncrement = true
		valCol, err := tbl.AddColumn("val", types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		emailCol, err := tbl.AddColumn("email", types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
			t.Fatal(err)
		}
		if tnType != 0 {
			tbl.TenantColumn, tbl.TenantType = tCol, tnType
		}
		ixID, err := tbl.AddIndex(valCol)
		if err != nil {
			t.Fatal(err)
		}
		uID, err := tbl.AddUnique("uq_email", []catalog.ColumnID{emailCol})
		if err != nil {
			t.Fatal(err)
		}
		m.tables[id] = tbl
		return tbl, idCol, ixID, uID
	}

	tbl, idCol, ixID, uID := newTable(50, typeID)
	otherTbl, _, _, _ := newTable(51, otherTypeID)
	plainTbl, _, _, _ := newTable(52, 0)

	sameSpan := func(a, b keyspace.Span) bool {
		return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
	}
	assertSpans := func(name string, got, want []keyspace.Span) {
		t.Helper()
		if !slices.EqualFunc(got, want, sameSpan) {
			t.Fatalf("%s =\n got: %x\nwant: %x", name, got, want)
		}
	}
	mustSpan := func(sp keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	mustKey := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	kindsOf := func(spans []keyspace.Span) []keys.Kind {
		out := make([]keys.Kind, len(spans))
		for i, sp := range spans {
			k, ok := keys.KindOf(sp.Start)
			if !ok {
				t.Fatalf("span[%d] start %x has no key kind", i, sp.Start)
			}
			out[i] = k
		}
		return out
	}

	wantRowGroup := []keyspace.Span{
		tablekey.TableRowGroupSpan(tbl.ID),
		tablekey.IndexEntryGroupSpan(tbl.ID),
		tablekey.UniqueEntryGroupSpan(tbl.ID),
		tablekey.RowIdMapGroupSpan(tbl.ID),
		tablekey.RowCellGroupSpan(tbl.ID),
	}
	wantDropGroup := slices.Concat(wantRowGroup, []keyspace.Span{
		tablekey.AutoIncrementGroupSpan(tbl.ID),
		tablekey.RowIdCounterGroupSpan(tbl.ID),
	})

	gotDrop := dropTableSpans(tbl.ID)
	assertSpans("dropTableSpans", gotDrop, wantDropGroup)
	assertSpans("dropTableSpans vs catalog.TableSpans", gotDrop, catalog.TableSpans(tbl.ID))

	gotTruncTable, err := truncateSpans(layout, tbl, "")
	if err != nil {
		t.Fatalf("truncateSpans(table): %v", err)
	}
	assertSpans("truncateSpans(table)", gotTruncTable, wantRowGroup)
	assertSpans("truncateSpans(table) vs catalog.TruncateSpans", gotTruncTable, catalog.TruncateSpans(tbl.ID))

	gotTruncPlain, err := truncateSpans(layout, plainTbl, "t1")
	if err != nil {
		t.Fatalf("truncateSpans(plain): %v", err)
	}
	assertSpans("truncateSpans(plain)", gotTruncPlain, catalog.TruncateSpans(plainTbl.ID))

	t1 := layout.Keyspace("t1")
	t2 := layout.Keyspace("t2")
	scope := t1.Scope()
	wantTenantRow := []keyspace.Span{
		mustSpan(tablekey.TableRowSpan(tbl.ID, scope)),
		mustSpan(tablekey.IndexEntrySpan(tbl.ID, ixID, scope)),
		mustSpan(tablekey.UniqueEntrySpan(tbl.ID, uID, scope)),
		mustSpan(tablekey.RowIdMapSpan(tbl.ID, scope)),
		mustSpan(tablekey.RowCellSpan(tbl.ID, scope)),
	}
	gotTruncTenant, err := truncateSpans(layout, tbl, "t1")
	if err != nil {
		t.Fatalf("truncateSpans(tenant): %v", err)
	}
	assertSpans("truncateSpans(tenant)", gotTruncTenant, wantTenantRow)
	assertSpans("truncateSpans(tenant) vs catalog.TenantRowSpans", gotTruncTenant, func() []keyspace.Span {
		sp, err := catalog.TenantRowSpans(tbl, scope)
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}())

	t2Row := mustKey(tablekey.TableRowPrefix(tbl.ID, t2))
	for _, sp := range gotTruncTenant {
		if sp.Contains(t2Row) {
			t.Fatalf("tenant truncate span %x contains key of tenant t2", sp)
		}
	}
	truncKinds := kindsOf(gotTruncTenant)
	for _, k := range []keys.Kind{keys.AutoIncrement, keys.RowIdCounter, keys.ColumnarPart, keys.ColumnarWatermark, keys.ColumnarMark} {
		if slices.Contains(truncKinds, k) {
			t.Errorf("truncateSpans(tenant) unexpectedly includes %s", k.Name())
		}
	}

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
	gotPurge, err := b.purgeSpans("t1")
	if err != nil {
		t.Fatalf("purgeSpans: %v", err)
	}
	wantPurge := slices.Concat(
		[]keyspace.Span{
			mustSpan(keyspace.IdempotencyKeySpan(scope)),
			mustSpan(keyspace.TenantStatsSpan(scope)),
			mustSpan(keyspace.TenantJobSpan(scope)),
			mustSpan(keyspace.ActiveDmlJobSpan(scope)),
			mustSpan(keyspace.JobDataSpan(scope)),
		},
		wantTenantRow,
		[]keyspace.Span{
			mustSpan(tablekey.AutoIncrementSpan(tbl.ID, idCol, scope)),
			mustSpan(tablekey.RowIdCounterSpan(tbl.ID, scope)),
		},
	)
	assertSpans("purgeSpans", gotPurge, wantPurge)

	otherRow := mustKey(tablekey.TableRowPrefix(otherTbl.ID, keyspace.ForTenant(otherTypeID, "t1")))
	plainRow := mustKey(tablekey.TableRowPrefix(plainTbl.ID, keyspace.NoTenant()))
	for _, sp := range gotPurge {
		if sp.Contains(t2Row) {
			t.Errorf("purgeSpans contains tenant t2 key %x", t2Row)
		}
		if sp.Contains(otherRow) {
			t.Errorf("purgeSpans contains other tenant type table key %x", otherRow)
		}
		if sp.Contains(plainRow) {
			t.Errorf("purgeSpans contains non-tenanted table key %x", plainRow)
		}
	}
	dropKinds := kindsOf(gotDrop)
	purgeKinds := kindsOf(gotPurge)
	for _, k := range []keys.Kind{keys.ColumnarPart, keys.ColumnarWatermark, keys.ColumnarMark} {
		if slices.Contains(dropKinds, k) || slices.Contains(purgeKinds, k) {
			t.Errorf("columnar kind %s unexpectedly included in drop or purge spans", k.Name())
		}
	}
}
