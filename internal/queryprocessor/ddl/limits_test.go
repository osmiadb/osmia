package ddl

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Each statement that writes a definition checks the size of the catalog:
// on a catalog at the limit, CREATE SCHEMA and CREATE TABLE fail with
// SIZE_LIMIT_EXCEEDED and write nothing. A drop makes the catalog smaller,
// so it runs, and then the new objects fit.
func TestEveryDefinitionCountsInTheSizeOfTheCatalog(t *testing.T) {
	m := &memTxn{keys: map[string][]byte{}}
	filler := oneColumnTable(t, 5)
	for _, kv := range []struct {
		k []byte
		v []byte
	}{
		{catalog.DescriptorKey(catalog.PublicID), nil},
		{catalog.DescriptorKey(filler.ID), paddedDescriptor(t, filler, catalog.MaxBytes)},
		{catalog.NameKey(catalog.PublicID, "filler"), nil},
	} {
		if err := m.Put(kv.k, kv.v); err != nil {
			t.Fatal(err)
		}
	}

	tbl := catalog.NewTable(7)
	id, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	ns := &catalog.Namespace{ID: 6}
	wantReason(t, "CREATE SCHEMA on a full catalog", CreateNamespace(m, "s", ns), reasons.SizeLimitExceeded)
	wantReason(t, "CREATE TABLE on a full catalog", CreateTable(m, catalog.PublicID, "t", "public.t", tbl), reasons.SizeLimitExceeded)
	if len(m.keys) != 3 {
		t.Fatalf("the failed statements left %d keys, want the 3 keys before them", len(m.keys))
	}

	if _, err := DropTable(m, catalog.PublicID, "filler", "public.filler", filler.ID, false); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}
	if err := CreateNamespace(m, "s", ns); err != nil {
		t.Errorf("CREATE SCHEMA after the drop: %v", err)
	}
	if err := CreateTable(m, catalog.PublicID, "t", "public.t", tbl); err != nil {
		t.Errorf("CREATE TABLE after the drop: %v", err)
	}
}

// oneColumnTable returns the definition of the table id with the column id
// of INT64 as its primary key.
func oneColumnTable(t *testing.T, id catalog.ObjectID) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	col, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{col}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// paddedDescriptor returns the descriptor of d with a field that no build
// knows, so that the descriptor has size bytes and still decodes to d.
func paddedDescriptor(t *testing.T, d catalog.Descriptor, size int) []byte {
	t.Helper()
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	const field = 1000
	head := len(protowire.AppendTag(nil, field, protowire.BytesType))
	pad := size - len(value) - head
	for pad+protowire.SizeVarint(uint64(pad))+head+len(value) > size {
		pad--
	}
	value = protowire.AppendTag(value, field, protowire.BytesType)
	return protowire.AppendBytes(value, make([]byte, pad))
}
