package keyroute_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
)

// Each kind has a placement, the kinds of the catalog are on Meta, and the
// keys of the data of the rows of a table begin with the ID of the table.
func TestEachKindHasAPlacementThatAgreesWithItsFacts(t *testing.T) {
	for _, k := range keys.Kinds() {
		r := keyroute.Of(k)
		if r.Placement == 0 {
			t.Errorf("the kind %s has no placement", k.Name())
		}
		if k.Catalog() && r.Placement != keyroute.Meta {
			t.Errorf("the kind %s of the catalog has the placement %d, want Meta", k.Name(), r.Placement)
		}
		if r.RowData() && !r.Object {
			t.Errorf("the keys of the kind %s of the data of rows do not begin with the ID of the table", k.Name())
		}
		if got, want := r.RowData(), tablekey.IsRowDataKind(k); got != want {
			t.Errorf("kind %s: RowData = %v, tablekey.IsRowDataKind = %v", k.Name(), got, want)
		}
		if got, want := r.Placement == keyroute.TableCounter, tablekey.IsCounterKind(k); got != want {
			t.Errorf("kind %s: TableCounter = %v, tablekey.IsCounterKind = %v", k.Name(), got, want)
		}
	}
	if r := keyroute.Of(keys.Kind{}); r != (keyroute.Route{}) {
		t.Errorf("the zero Kind has the route %+v, want none", r)
	}
	for _, k := range []keys.Kind{
		keys.IdempotencyKey,
		keys.Job,
		keys.StreamEnd,
		keys.ColumnarPart,
		keys.JobProgress,
		keys.JobData,
	} {
		if r := keyroute.Of(k); r.Placement != keyroute.ShardOwned || r.Object {
			t.Errorf("%s route = %+v, want {Placement: ShardOwned (%d), Object: false}", k.Name(), r, keyroute.ShardOwned)
		}
	}
	if r := keyroute.Of(keys.StatementStats); r.Placement != keyroute.PerShard {
		t.Errorf("StatementStats placement = %d, want PerShard (%d)", r.Placement, keyroute.PerShard)
	}
	if r := keyroute.Of(keys.TenantStats); r.Placement != keyroute.Stream {
		t.Errorf("TenantStats placement = %d, want Stream (%d)", r.Placement, keyroute.Stream)
	}
	if r := keyroute.Of(keys.CompletedEvent); r.Placement != keyroute.Stream {
		t.Errorf("CompletedEvent placement = %d, want Stream (%d)", r.Placement, keyroute.Stream)
	}
	if r := keyroute.Of(keys.TableJobLease); r.Placement != keyroute.Meta {
		t.Errorf("TableJobLease placement = %d, want Meta (%d)", r.Placement, keyroute.Meta)
	}
	if r := keyroute.Of(keys.TenantJob); r.Placement != keyroute.TenantOnly {
		t.Errorf("TenantJob placement = %d, want TenantOnly (%d)", r.Placement, keyroute.TenantOnly)
	}
	if r := keyroute.Of(keys.ActiveDmlJob); r.Placement != keyroute.TenantOrGlobal {
		t.Errorf("ActiveDmlJob placement = %d, want TenantOrGlobal (%d)", r.Placement, keyroute.TenantOrGlobal)
	}
}

// Object gives the ID at the start of a key whose kind begins with the ID of
// an object, and RowDataTable the table of a key of the data of rows alone.
func TestObjectAndRowDataTableReadTheIDAtTheStartOfAKey(t *testing.T) {
	tenant := keyspace.ForTenant(3, "t")
	must := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	for _, tc := range []struct {
		name    string
		key     []byte
		kind    keys.Kind
		object  ids.ObjectID
		rowData bool
	}{
		{"a row", must(tablekey.TableRowPrefix(42, tenant)), keys.TableRow, 42, true},
		{"a row ID map", must(tablekey.RowIdMapKey(42, tenant, 9)), keys.RowIdMap, 42, true},
		{"a counter", must(tablekey.AutoIncrementKey(42, 2, tenant)), keys.AutoIncrement, 0, false},
		{"a watermark", must(tablekey.ColumnarWatermarkKey(42, tenant)), keys.ColumnarWatermark, 0, false},
		{"an event", must(streamkey.StreamEventPrefix(7, tenant)), keys.StreamEvent, 7, false},
		{"a tag alone", keys.TableRow.Tag(), keys.TableRow, 0, false},
		{"no tag", []byte{0xff}, keys.Kind{}, 0, false},
	} {
		kind, object := keyroute.Object(tc.key)
		if kind != tc.kind || object != tc.object {
			t.Errorf("Object of %s = %s, %d, want %s, %d", tc.name, kind.Name(), object, tc.kind.Name(), tc.object)
		}
		table, ok := keyroute.RowDataTable(tc.key)
		if ok != tc.rowData || (ok && table != tc.object) {
			t.Errorf("RowDataTable of %s = %d, %v, want %d, %v", tc.name, table, ok, tc.object, tc.rowData)
		}
	}
}
