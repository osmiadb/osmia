package txn

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// catalogOf returns the keys and the values of a catalog with the table name
// at the ID id in the namespace public.
func catalogOf(t *testing.T, name string, id catalog.ObjectID) []string {
	t.Helper()
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	tab := catalog.NewTable(id)
	if _, err := tab.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tab.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	descriptor, err := catalog.EncodeDescriptor(tab)
	if err != nil {
		t.Fatal(err)
	}
	return []string{string(catalog.NameKey(catalog.PublicID, name)), string(target), string(catalog.DescriptorKey(id)), string(descriptor)}
}

// tableIn returns the ID of the table name of the namespace public in c, or
// 0 when c has no such table.
func tableIn(t *testing.T, c catalog.Reader, name string) catalog.ObjectID {
	t.Helper()
	target, found, err := c.Name(catalog.PublicID, name)
	if err != nil {
		t.Fatalf("the name %s: %v", name, err)
	}
	if !found {
		return 0
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil || !found {
		t.Fatalf("the definition of %s: found %t, %v", name, found, err)
	}
	return d.Object().ID
}

// The statements of transactions on snapshots of one catalog version decode
// each object once: the second transaction reads no key of the catalog. A
// transaction that wrote a key of the catalog reads its own catalog from its
// writes, and the decoded catalog of the version does not get its writes. A
// write of data alone does not change where a transaction reads its catalog.
func TestTheCatalogIsDecodedOnceForEachVersion(t *testing.T) {
	versions := catalog.NewVersions()
	snapshotAt := func() *memSnapshot {
		s := newSnapshot(9, catalogOf(t, "t", 20)...)
		s.catalog = versions.Take(4)
		return s
	}

	first := snapshotAt()
	tx := New(first, &counter{highest: 30}, request(t))
	if err := tx.Put([]byte("\x7frow"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if id := tableIn(t, tx.Catalog(), "t"); id != 20 || first.gets != 2 {
		t.Fatalf("the first use of t gives the table %d after %d reads, want 20 after 2", id, first.gets)
	}

	second := snapshotAt()
	if id := tableIn(t, New(second, &counter{}, request(t)).Catalog(), "t"); id != 20 || second.gets != 0 {
		t.Errorf("a use of t on a second snapshot of the version gives the table %d after %d reads, want 20 after none", id, second.gets)
	}

	own := New(snapshotAt(), &counter{}, request(t))
	kv := catalogOf(t, "u", 31)
	for i := 0; i < len(kv); i += 2 {
		if err := own.Put([]byte(kv[i]), []byte(kv[i+1])); err != nil {
			t.Fatal(err)
		}
	}
	if id := tableIn(t, own.Catalog(), "u"); id != 31 {
		t.Errorf("the transaction that created u finds the table %d, want 31", id)
	}
	if id := tableIn(t, own.Catalog(), "t"); id != 20 {
		t.Errorf("the transaction that created u finds t as the table %d, want 20", id)
	}
	if id := tableIn(t, New(snapshotAt(), &counter{}, request(t)).Catalog(), "u"); id != 0 {
		t.Errorf("a transaction on the version finds the table %d that another transaction created, want none", id)
	}
}

// A request changes the catalog when a mutation or a mark of it writes or
// deletes a key of a kind of the catalog, and not for data alone. A
// transaction reads its catalog from its writes after it wrote or deleted
// such a key itself. The mark of the counter of the IDs is written at the
// commit, so it does not change where the transaction reads.
func TestARequestChangesTheCatalogWhenItWritesAKeyOfTheCatalog(t *testing.T) {
	for _, c := range []struct {
		name  string
		write func(t *testing.T, tx *Tx)
		// changes is true when the request changes the catalog, and own
		// when the transaction reads its catalog from its writes.
		changes, own bool
	}{
		{"a row", func(t *testing.T, tx *Tx) {
			if err := tx.Put([]byte("\x7frow"), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}, false, false},
		{"a delete of the rows of a table", func(t *testing.T, tx *Tx) {
			rows := tablekey.TableRowGroupSpan(20)
			deleteRange(t, tx, rows.Start, rows.End)
		}, false, false},
		{"a name", func(t *testing.T, tx *Tx) {
			if err := tx.Put(catalog.NameKey(catalog.PublicID, "t"), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}, true, true},
		{"a delete of a definition", func(t *testing.T, tx *Tx) {
			if err := tx.Delete(catalog.DescriptorKey(20)); err != nil {
				t.Fatal(err)
			}
		}, true, true},
		{"a delete of the range of the definitions", func(t *testing.T, tx *Tx) { deleteRange(t, tx, keys.Descriptor.Tag(), keys.Descriptor.End()) }, true, true},
		{"the mark of the counter of the IDs", func(t *testing.T, tx *Tx) {
			if err := tx.Put([]byte("\x7frow"), []byte("v")); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.NewObjectID(); err != nil {
				t.Fatal(err)
			}
		}, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := New(newSnapshot(3), &counter{}, request(t))
			c.write(t, tx)
			req, failure, err := tx.Request()
			if err != nil || failure != nil {
				t.Fatalf("Request: %v, %v", failure, err)
			}
			if req.CatalogChange.IsSome() != c.changes {
				t.Errorf("the request with %s changes the catalog %t, want %t", c.name, req.CatalogChange.IsSome(), c.changes)
			}
			if tx.WroteCatalog() != c.own {
				t.Errorf("the transaction with %s reads its catalog from its writes %t, want %t", c.name, tx.WroteCatalog(), c.own)
			}
		})
	}
}
