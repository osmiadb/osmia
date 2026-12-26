package check

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
)

// The checker takes the kinds of the projection from the model. It agrees
// with the model and with the row data of production on every kind outside
// the catalog.
func TestRefKVKeyAgreesWithRowDataKinds(t *testing.T) {
	const id = 7
	shared := map[uint64]bool{id: true}
	// Each kind that groups its keys by table holds the ID in the same form.
	suffix := tablekey.TableRowGroupSpan(id).Start[len(keys.TableRow.Tag()):]
	for _, kind := range keys.Kinds() {
		if kind.Catalog() {
			continue
		}
		key := append(kind.Tag(), suffix...)
		got := RefKVKey(key, shared)
		if want := catalog.IsRowDataKind(kind); got != want {
			t.Errorf("kind %s: RefKVKey = %t, catalog.IsRowDataKind = %t", kind.Name(), got, want)
		}
		if want := txmodel.InProjection(kind); got != want {
			t.Errorf("kind %s: RefKVKey = %t, txmodel.InProjection = %t", kind.Name(), got, want)
		}
		if RefKVKey(key, map[uint64]bool{id + 1: true}) {
			t.Errorf("kind %s: RefKVKey holds a key of a table that is not SHARED", kind.Name())
		}
	}
}
