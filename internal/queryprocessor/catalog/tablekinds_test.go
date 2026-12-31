package catalog_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func spanEqual(a, b keyspace.Span) bool {
	return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
}

func assertSpansEqual(t *testing.T, name string, got, want []keyspace.Span) {
	t.Helper()
	if !slices.EqualFunc(got, want, spanEqual) {
		t.Fatalf("%s =\n got: %x\nwant: %x", name, got, want)
	}
}

func spanKinds(t *testing.T, spans []keyspace.Span) []keys.Kind {
	t.Helper()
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

func TestCatalogTableKindsAgreeWithKeyrouteAndExactSpans(t *testing.T) {
	for _, k := range keys.Kinds() {
		r := keyroute.Of(k)
		wantRow := tablekey.IsRowDataKind(k)
		wantCounter := tablekey.IsCounterKind(k)
		if got := r.RowData(); got != wantRow {
			t.Errorf("kind %s: keyroute.RowData = %v, tablekey.IsRowDataKind = %v", k.Name(), got, wantRow)
		}
		if got := catalog.IsRowDataKind(k); got != wantRow {
			t.Errorf("kind %s: catalog.IsRowDataKind = %v, tablekey.IsRowDataKind = %v", k.Name(), got, wantRow)
		}
		if got := r.Placement == keyroute.TableCounter; got != wantCounter {
			t.Errorf("kind %s: keyroute.TableCounter = %v, tablekey.IsCounterKind = %v", k.Name(), got, wantCounter)
		}
		if got := catalog.IsCounterKind(k); got != wantCounter {
			t.Errorf("kind %s: catalog.IsCounterKind = %v, tablekey.IsCounterKind = %v", k.Name(), got, wantCounter)
		}
	}

	const (
		tblID  = catalog.ObjectID(42)
		typeID = ids.TenantTypeID(20)
	)
	tbl := catalog.NewTable(tblID)
	tCol, err := tbl.AddColumn("tn", types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(typeID), Schema: "public", Name: "t", IsTenant: true}, types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tbl.Columns[1].AutoIncrement = true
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
	tbl.TenantColumn, tbl.TenantType = tCol, typeID
	ixID, err := tbl.AddIndex(valCol)
	if err != nil {
		t.Fatal(err)
	}
	uID, err := tbl.AddUnique("uq_email", []catalog.ColumnID{emailCol})
	if err != nil {
		t.Fatal(err)
	}

	mustSpan := func(sp keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	scope := keyspace.ForTenant(typeID, "acme").Scope()

	wantRowDataGroup := []keyspace.Span{
		tablekey.TableRowGroupSpan(tblID),
		tablekey.IndexEntryGroupSpan(tblID),
		tablekey.UniqueEntryGroupSpan(tblID),
		tablekey.RowIdMapGroupSpan(tblID),
		tablekey.RowCellGroupSpan(tblID),
	}
	wantSecondaryGroup := wantRowDataGroup[1:]
	wantCounterGroup := []keyspace.Span{
		tablekey.AutoIncrementGroupSpan(tblID),
		tablekey.RowIdCounterGroupSpan(tblID),
	}
	wantTableGroup := slices.Concat(wantRowDataGroup, wantCounterGroup)
	wantTenantRow := []keyspace.Span{
		mustSpan(tablekey.TableRowSpan(tblID, scope)),
		mustSpan(tablekey.IndexEntrySpan(tblID, ixID, scope)),
		mustSpan(tablekey.UniqueEntrySpan(tblID, uID, scope)),
		mustSpan(tablekey.RowIdMapSpan(tblID, scope)),
		mustSpan(tablekey.RowCellSpan(tblID, scope)),
	}
	wantTenantCounter := []keyspace.Span{
		mustSpan(tablekey.AutoIncrementSpan(tblID, idCol, scope)),
		mustSpan(tablekey.RowIdCounterSpan(tblID, scope)),
	}

	if got := catalog.RowSpan(tblID); !spanEqual(got, tablekey.TableRowGroupSpan(tblID)) {
		t.Errorf("RowSpan = %x, want %x", got, tablekey.TableRowGroupSpan(tblID))
	}
	assertSpansEqual(t, "TruncateSpans", catalog.TruncateSpans(tblID), wantRowDataGroup)
	assertSpansEqual(t, "SharedSpans", catalog.SharedSpans(tblID), wantRowDataGroup)
	assertSpansEqual(t, "SecondaryRowSpans", catalog.SecondaryRowSpans(tblID), wantSecondaryGroup)
	assertSpansEqual(t, "TableSpans", catalog.TableSpans(tblID), wantTableGroup)

	gotTenantRow, err := catalog.TenantRowSpans(tbl, scope)
	if err != nil {
		t.Fatalf("TenantRowSpans: %v", err)
	}
	assertSpansEqual(t, "TenantRowSpans", gotTenantRow, wantTenantRow)

	gotTenantCounter, err := catalog.TenantCounterSpans(tbl, scope)
	if err != nil {
		t.Fatalf("TenantCounterSpans: %v", err)
	}
	assertSpansEqual(t, "TenantCounterSpans", gotTenantCounter, wantTenantCounter)

	truncKinds := spanKinds(t, catalog.TruncateSpans(tblID))
	sharedKinds := spanKinds(t, catalog.SharedSpans(tblID))
	tableKinds := spanKinds(t, catalog.TableSpans(tblID))
	tenantRowKinds := spanKinds(t, gotTenantRow)
	tenantCounterKinds := spanKinds(t, gotTenantCounter)
	secondaryKinds := spanKinds(t, catalog.SecondaryRowSpans(tblID))

	for _, k := range keys.Kinds() {
		r := keyroute.Of(k)
		if r.RowData() {
			for name, list := range map[string][]keys.Kind{
				"TruncateSpans":  truncKinds,
				"SharedSpans":    sharedKinds,
				"TableSpans":     tableKinds,
				"TenantRowSpans": tenantRowKinds,
			} {
				if !slices.Contains(list, k) {
					t.Errorf("%s omits row-data kind %s", name, k.Name())
				}
			}
			if k != keys.TableRow && !slices.Contains(secondaryKinds, k) {
				t.Errorf("SecondaryRowSpans omits non-row row-data kind %s", k.Name())
			}
		}
		if r.Placement == keyroute.TableCounter {
			if !slices.Contains(tableKinds, k) {
				t.Errorf("TableSpans omits counter kind %s", k.Name())
			}
			if !slices.Contains(tenantCounterKinds, k) {
				t.Errorf("TenantCounterSpans omits counter kind %s", k.Name())
			}
			for name, list := range map[string][]keys.Kind{
				"TruncateSpans":     truncKinds,
				"SharedSpans":       sharedKinds,
				"SecondaryRowSpans": secondaryKinds,
				"TenantRowSpans":    tenantRowKinds,
			} {
				if slices.Contains(list, k) {
					t.Errorf("%s unexpectedly includes counter kind %s", name, k.Name())
				}
			}
		}
	}
	for _, k := range []keys.Kind{keys.ColumnarPart, keys.ColumnarWatermark, keys.ColumnarMark} {
		if catalog.IsRowDataKind(k) || catalog.IsCounterKind(k) {
			t.Errorf("columnar kind %s classified as row-data or counter", k.Name())
		}
		if slices.Contains(tableKinds, k) || slices.Contains(tenantRowKinds, k) || slices.Contains(tenantCounterKinds, k) {
			t.Errorf("columnar kind %s unexpectedly included in table lifecycle spans", k.Name())
		}
	}
}

// A change that takes away every index, unique constraint, and AUTO_INCREMENT
// column of a SHARED table takes their spans and the row ID map, in key-list
// order, and keeps the rows and the row ID counter.
func TestDroppedSpansOrderAndBytes(t *testing.T) {
	const tblID = catalog.ObjectID(42)
	old := catalog.NewTable(tblID)
	old.Shared = true
	var cols []catalog.ColumnID
	for _, name := range []string{"id", "a", "b", "email"} {
		c, err := old.AddColumn(name, types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		cols = append(cols, c)
	}
	old.Columns[0].AutoIncrement = true
	if err := old.SetPrimaryKey("pk", cols[:1]); err != nil {
		t.Fatal(err)
	}
	ix1, err := old.AddIndex(cols[1])
	if err != nil {
		t.Fatal(err)
	}
	ix2, err := old.AddIndex(cols[2])
	if err != nil {
		t.Fatal(err)
	}
	uID, err := old.AddUnique("uq_email", cols[3:])
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(tblID)
	def.Shared = true
	def.Columns = slices.Clone(old.Columns)
	def.Columns[0].AutoIncrement = false

	got, err := catalog.DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	var want []keyspace.Span
	for _, part := range []func() (keyspace.Span, error){
		func() (keyspace.Span, error) { return tablekey.IndexEntrySpan(tblID, ix1, keyspace.AllTenants()) },
		func() (keyspace.Span, error) { return tablekey.IndexEntrySpan(tblID, ix2, keyspace.AllTenants()) },
		func() (keyspace.Span, error) { return tablekey.UniqueEntrySpan(tblID, uID, keyspace.AllTenants()) },
		func() (keyspace.Span, error) {
			return tablekey.AutoIncrementSpan(tblID, cols[0], keyspace.AllTenants())
		},
		func() (keyspace.Span, error) { return tablekey.RowIdMapGroupSpan(tblID), nil },
	} {
		sp, err := part()
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, sp)
	}
	assertSpansEqual(t, "DroppedSpans", got, want)

	same, err := catalog.DroppedSpans(old, old)
	if err != nil || len(same) != 0 {
		t.Fatalf("DroppedSpans of no change = (%x, %v), want none", same, err)
	}
}
