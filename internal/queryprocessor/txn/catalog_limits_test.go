package txn

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// withDefinition returns s with a definition of size bytes at the object id.
// The size of the catalog counts the bytes of each definition, whatever it
// holds.
func withDefinition(s *memSnapshot, id catalog.ObjectID, size int) *memSnapshot {
	s.values[string(catalog.DescriptorKey(id))] = definitionOf(size)
	return s
}

// definitionOf returns a definition of size bytes, at least 3: a descriptor
// that holds one field that no build knows, of the bytes that fill it.
func definitionOf(size int) []byte {
	key := protowire.AppendTag(nil, 1000, protowire.BytesType)
	n := size - len(key) - 1
	for len(key)+protowire.SizeVarint(uint64(n))+n > size {
		n--
	}
	return protowire.AppendBytes(key, make([]byte, n))
}

// tenantTypeDefinition returns the definition of a tenant type over STRING.
func tenantTypeDefinition(t *testing.T, id catalog.ObjectID) []byte {
	t.Helper()
	v, err := catalog.EncodeDescriptor(&catalog.NominalType{ID: id, Base: types.Of(types.String), IsTenant: true})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// A transaction counts the tenant types of the catalog with the tenant
// types that it wrote or deleted. BuildAgain checks the limit of the number
// of the tenant types again on the catalog of the commit, when the
// transaction adds a tenant type, and fails with INVALID_VALUE over the
// limit.
func TestBuildAgainChecksTheNumberOfTheTenantTypes(t *testing.T) {
	full := newSnapshot(3)
	for id := range catalog.ObjectID(catalog.TenantTypesMax - 1) {
		full.values[string(catalog.DescriptorKey(100+id))] = tenantTypeDefinition(t, 100+id)
	}
	tx := New(full, &counter{}, request(t))
	if n, err := tx.TenantTypes(); err != nil || n != catalog.TenantTypesMax-1 {
		t.Fatalf("TenantTypes of the snapshot = %d, %v, want %d", n, err, catalog.TenantTypesMax-1)
	}
	if err := tx.Put(catalog.DescriptorKey(2), tenantTypeDefinition(t, 2)); err != nil {
		t.Fatal(err)
	}
	if n, err := tx.TenantTypes(); err != nil || n != catalog.TenantTypesMax {
		t.Fatalf("TenantTypes after a new tenant type = %d, %v, want %d", n, err, catalog.TenantTypesMax)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BuildAgain(req, full, catalog.NewVersions().Take(6), shapes{}); err != nil {
		t.Errorf("BuildAgain of the tenant type at the limit = %v, want the request", err)
	}
	over := newSnapshot(3)
	for id := range catalog.ObjectID(catalog.TenantTypesMax) {
		over.values[string(catalog.DescriptorKey(100+id))] = tenantTypeDefinition(t, 100+id)
	}
	_, err = tx.BuildAgain(req, over, catalog.NewVersions().Take(6), shapes{})
	wantReason(t, "BuildAgain of a tenant type over the limit", err, reasons.InvalidValue)

	drop := New(over, &counter{}, request(t))
	if err := drop.Delete(catalog.DescriptorKey(100)); err != nil {
		t.Fatal(err)
	}
	if err := drop.Put(catalog.DescriptorKey(2), definitionOf(10)); err != nil {
		t.Fatal(err)
	}
	req, _, err = drop.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := drop.BuildAgain(req, over, catalog.NewVersions().Take(6), shapes{}); err != nil {
		t.Errorf("BuildAgain of a transaction that drops a tenant type over the limit = %v, want the request", err)
	}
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
	if err := tx.Put(catalog.DescriptorKey(3), definitionOf(30)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.DescriptorKey(1), definitionOf(10)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete(catalog.DescriptorKey(2)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put([]byte("\x7frow"), make([]byte, 1000)); err != nil {
		t.Fatal(err)
	}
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
	if err := grow.Put(catalog.DescriptorKey(2), definitionOf(1000)); err != nil {
		t.Fatal(err)
	}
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
	if err := shrink.Delete(catalog.DescriptorKey(1)); err != nil {
		t.Fatal(err)
	}
	if err := shrink.Put(catalog.DescriptorKey(2), definitionOf(1000)); err != nil {
		t.Fatal(err)
	}
	req, _, err = shrink.Request()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shrink.BuildAgain(req, withDefinition(withDefinition(newSnapshot(3), 1, half), 4, half+1), catalog.NewVersions().Take(6), shapes{}); err != nil {
		t.Errorf("BuildAgain of a transaction that makes a catalog over the limit smaller = %v, want the request", err)
	}
}
