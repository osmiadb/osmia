package logentry

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// key returns the tag of the kind k, and then rest: a key at the edge of
// the keys of k.
func key(k keys.Kind, rest ...byte) []byte { return append(k.Tag(), rest...) }

// The mutations that change the catalog are the writes and the deletes of
// the keys of the kinds of the catalog, and the deletes of the ranges that
// hold such a key. A range that ends at the tag of a kind of the catalog, or
// starts at its end, holds none of its keys.
func TestChangesCatalogLooksAtTheKindsOfTheKeys(t *testing.T) {
	// The tag of StatementStats comes right before the tag of Descriptor.
	if !keys.Name.Catalog() || !keys.Descriptor.Catalog() || keys.TableRow.Catalog() || keys.StatementStats.Catalog() || keys.ClusterState.Catalog() || keys.StreamEnd.Catalog() || !keys.TokenHash.Catalog() {
		t.Fatal("the classes of the kinds are not those that the test needs")
	}
	rows, names := tablekey.TableRowGroupSpan(1), keyspace.NameGroupSpan(1)
	row := append(append([]byte(nil), rows.Start...), 'r')
	tests := []struct {
		name string
		m    Mutation
		want bool
	}{
		{"a put of a name", TablePut{Key: keyspace.NameKey(1, "t"), Value: []byte("v")}, true},
		{"a delete of a descriptor", TableDelete{Key: keyspace.DescriptorKey(7)}, true},
		{"a put of the counter of the IDs", TablePut{Key: keyspace.IdCounterKey(), Value: []byte("v")}, true},
		{"a put of a row", TablePut{Key: row, Value: []byte("v")}, false},
		{"a delete of a row", TableDelete{Key: row}, false},
		{"a put of a key of no kind", TablePut{Key: []byte{0xff, 1}, Value: []byte("v")}, false},
		{"a range of rows", TableDeleteRange{Lower: rows.Start, Upper: rows.End}, false},
		{"a range of the names of a namespace", TableDeleteRange{Lower: names.Start, Upper: names.End}, true},
		{"a range that ends at the tag of the descriptors", TableDeleteRange{Lower: key(keys.StatementStats, 1), Upper: keys.Descriptor.Tag()}, false},
		{"a range that ends just after the tag of the descriptors", TableDeleteRange{Lower: key(keys.StatementStats, 1), Upper: key(keys.Descriptor, 0)}, true},
		{"a range of the kinds after the last kind of the catalog", TableDeleteRange{Lower: keys.ClusterState.Tag(), Upper: keys.StreamEnd.End()}, false},
		{"a range over every key", TableDeleteRange{Lower: []byte{0}, Upper: []byte{0xff}}, true},
		{"an append to a stream", StreamAppend{Stream: 1, Events: [][]byte{[]byte("e")}}, false},
	}
	for _, tt := range tests {
		if got := ChangesCatalog(tt.m); got != tt.want {
			t.Errorf("%s: ChangesCatalog = %v, want %v", tt.name, got, tt.want)
		}
	}
}
