package txn

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// withDefinition returns s with a definition of size bytes at the object id.
// The size of the catalog counts the bytes of each definition, whatever it
// holds.
func withDefinition(s *memSnapshot, id catalog.ObjectID, size int) *memSnapshot {
	s.values[string(catalog.DescriptorKey(id))] = make([]byte, size)
	return s
}

// The size of the catalog of a transaction is the size at its snapshot,
// with the definitions that it wrote or deleted in place of those at the
// snapshot.
func TestTheCatalogOfATransactionHasTheSizeOfItsDefinitions(t *testing.T) {
	s := withDefinition(withDefinition(newSnapshot(3), 1, 100), 2, 50)
	tx := New(s, &counter{}, request(t))
	if n, err := tx.CatalogBytes(); err != nil || n != 150 {
		t.Fatalf("CatalogBytes of the snapshot = %d, %v, want 150", n, err)
	}
	tx.Put(catalog.DescriptorKey(3), make([]byte, 30))
	tx.Put(catalog.DescriptorKey(1), make([]byte, 10))
	tx.Delete(catalog.DescriptorKey(2))
	tx.Put([]byte("\x7frow"), make([]byte, 1000))
	if n, err := tx.CatalogBytes(); err != nil || n != 40 {
		t.Errorf("CatalogBytes after the writes = %d, %v, want 40", n, err)
	}
}

// A transaction that committed after the snapshot can have made the catalog
// larger, so BuildAgain checks the limit of the size of the catalog again.
// A transaction whose definitions make the catalog of the commit larger and
// over the limit fails with SIZE_LIMIT_EXCEEDED. One that makes it smaller
// builds again, also over the limit.
func TestBuildAgainChecksTheSizeOfTheCatalog(t *testing.T) {
	const half = catalog.MaxBytes / 2
	grow := New(withDefinition(newSnapshot(3), 1, half), &counter{}, request(t))
	grow.Put(catalog.DescriptorKey(2), make([]byte, 1000))
	req, _, err := grow.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grow.BuildAgain(req, withDefinition(withDefinition(newSnapshot(3), 1, half), 2, half), catalog.NewVersions().Take(6), shapes{}); err != nil {
		t.Errorf("BuildAgain of a change of a definition to a smaller size, on a catalog at the limit = %v, want the request", err)
	}
	_, err = grow.BuildAgain(req, withDefinition(withDefinition(newSnapshot(3), 1, half), 4, half), catalog.NewVersions().Take(6), shapes{})
	wantReason(t, "BuildAgain of a new definition on a catalog at the limit", err, reasons.SizeLimitExceeded)

	shrink := New(withDefinition(newSnapshot(3), 1, half), &counter{}, request(t))
	shrink.Delete(catalog.DescriptorKey(1))
	shrink.Put(catalog.DescriptorKey(2), make([]byte, 1000))
	req, _, err = shrink.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shrink.BuildAgain(req, withDefinition(withDefinition(newSnapshot(3), 1, half), 4, half+1), catalog.NewVersions().Take(6), shapes{}); err != nil {
		t.Errorf("BuildAgain of a transaction that makes a catalog over the limit smaller = %v, want the request", err)
	}
}
