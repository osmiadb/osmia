package ddl

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// rangesTxn is a memTxn that keeps the ranges that DeleteRange removes.
type rangesTxn struct {
	*memTxn
	deleted []keyspace.Span
}

func (r *rangesTxn) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	end, _ := upper.Get()
	r.deleted = append(r.deleted, keyspace.Span{Start: lower, End: end})
	return nil
}

// indexed returns a table with the ID id, an index of the column name, a
// unique constraint on the column code, and the AUTO_INCREMENT column n:
//
//	id INT64 (1), name STRING (2), code STRING (3), n INT64 AUTO_INCREMENT (4),
//	PRIMARY KEY (id), INDEX (name), UNIQUE (code)
func indexed(t *testing.T, id catalog.ObjectID) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "name", Type: stringType}, {Name: "code", Type: stringType}, {Name: "n", Type: int64Type}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.Columns[3].AutoIncrement = true
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("code_key", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// DroppedSpans gives the entries of each index and unique constraint that
// the new definition does not have, the counters of each AUTO_INCREMENT
// column that it does not have, and the row ID map and counters when the
// last bitmap index of a SHARED table goes. A table that is not SHARED keeps
// its row IDs without an index. A change that keeps them drops nothing.
func TestDroppedSpansHoldTheKeysThatTheChangeTakesAway(t *testing.T) {
	old := indexed(t, 9)
	all := keyspace.AllTenants()
	span := func(s keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	index := span(tablekey.IndexEntrySpan(9, old.Indexes[0].ID, all))
	unique := span(tablekey.UniqueEntrySpan(9, old.Uniques[0].ID, all))
	counter := span(tablekey.AutoIncrementSpan(9, 4, all))
	rowIDs := []keyspace.Span{tablekey.RowIdMapGroupSpan(9), tablekey.RowIdCounterGroupSpan(9)}
	shared := old.Clone()
	shared.Shared = true
	without := func(from *catalog.Table, change func(*catalog.Table)) *catalog.Table {
		def := from.Clone()
		change(def)
		return def
	}
	for _, c := range []struct {
		name     string
		old, def *catalog.Table
		want     []keyspace.Span
	}{
		{"the same definition", old, old.Clone(), nil},
		{"a renamed column", old, without(old, func(d *catalog.Table) { d.Columns[1].Name = "title" }), nil},
		{"no index", old, without(old, func(d *catalog.Table) { d.Indexes = nil }), []keyspace.Span{index}},
		{"no index of a SHARED table", shared, without(shared, func(d *catalog.Table) { d.Indexes = nil }), append([]keyspace.Span{index}, rowIDs...)},
		{"no unique constraint", old, without(old, func(d *catalog.Table) { d.Uniques = nil }), []keyspace.Span{unique}},
		{"no AUTO_INCREMENT column", old, without(old, func(d *catalog.Table) { d.Columns = d.Columns[:3] }), []keyspace.Span{counter}},
		{"a column that is no longer AUTO_INCREMENT", old, without(old, func(d *catalog.Table) { d.Columns[3].AutoIncrement = false }), []keyspace.Span{counter}},
		{"nothing but the key", old, without(old, func(d *catalog.Table) { d.Indexes, d.Uniques, d.Columns = nil, nil, d.Columns[:3] }), []keyspace.Span{index, unique, counter}},
		{"nothing but the key of a SHARED table", shared, without(shared, func(d *catalog.Table) { d.Indexes, d.Uniques, d.Columns = nil, nil, d.Columns[:3] }), append([]keyspace.Span{index, unique, counter}, rowIDs...)},
	} {
		got, err := catalog.DroppedSpans(c.old, c.def)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !slices.EqualFunc(got, c.want, func(a, b keyspace.Span) bool {
			return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
		}) {
			t.Errorf("%s: DroppedSpans = %x, want %x", c.name, got, c.want)
		}
	}
}

// AlterTable writes the new definition and the definitions of its peers
// through the checks of the limits: a change that makes a full catalog
// larger fails with SIZE_LIMIT_EXCEEDED and the limit catalog, for the
// table and for a peer alike, and a change that makes it smaller passes.
// A definition over its limit fails with the limit definition. AlterTable
// removes the keys that the change takes away.
func TestAlterTableChecksTheLimitsOfEachDefinitionThatItWrites(t *testing.T) {
	old := indexed(t, 9)
	peer := oneColumnTable(t, 10)
	full := func() *rangesTxn {
		m := &memTxn{keys: map[string][]byte{}}
		for _, kv := range []struct {
			k []byte
			v []byte
		}{
			{catalog.DescriptorKey(catalog.PublicID), nil},
			{catalog.DescriptorKey(old.ID), encodedDefinition(t, old)},
			{catalog.DescriptorKey(peer.ID), encodedDefinition(t, peer)},
		} {
			if err := m.Put(kv.k, kv.v); err != nil {
				t.Fatal(err)
			}
		}
		filler := oneColumnTable(t, 5)
		used := len(m.keys[string(catalog.DescriptorKey(old.ID))]) + len(m.keys[string(catalog.DescriptorKey(peer.ID))])
		if err := m.Put(catalog.DescriptorKey(filler.ID), paddedDescriptor(t, filler, catalog.MaxBytes-used)); err != nil {
			t.Fatal(err)
		}
		return &rangesTxn{memTxn: m}
	}
	grown := old.Clone()
	if _, err := grown.AddColumn("extra", nullString); err != nil {
		t.Fatal(err)
	}
	grownPeer := peer.Clone()
	if _, err := grownPeer.AddColumn("extra", nullString); err != nil {
		t.Fatal(err)
	}
	m := full()
	err := AlterTable(m, old, grown, "public.indexed", nil, nil)
	wantLimit(t, "a larger table on a full catalog", err, "catalog")
	err = AlterTable(m, old, old.Clone(), "public.indexed", []catalog.TableDefinition{{Def: grownPeer, Name: "public.peer"}}, nil)
	wantLimit(t, "a larger peer on a full catalog", err, "catalog")

	smaller := old.Clone()
	smaller.Indexes = nil
	if err := AlterTable(m, old, smaller, "public.indexed", nil, nil); err != nil {
		t.Fatalf("a smaller table on a full catalog: %v", err)
	}
	if v, _, _ := m.get(catalog.DescriptorKey(old.ID)); !bytes.Equal(v, encodedDefinition(t, smaller)) {
		t.Error("AlterTable did not write the new definition")
	}
	if len(m.deleted) != 1 {
		t.Errorf("AlterTable removed %d ranges, want the entries of the index: a table that is not SHARED keeps its row IDs", len(m.deleted))
	}

	wide := old.Clone()
	if _, err := wide.AddColumn("wide", nullString); err != nil {
		t.Fatal(err)
	}
	wide.Columns[len(wide.Columns)-1].Default = &catalog.Expression{SQL: "'" + string(bytes.Repeat([]byte("x"), catalog.DefinitionMaxBytes)) + "'"}
	err = AlterTable(&rangesTxn{memTxn: &memTxn{keys: map[string][]byte{}}}, old, wide, "public.indexed", nil, nil)
	wantLimit(t, "a definition over its limit", err, "definition")
}

// CreateTable and AlterTable refuse a column of the type Nullable(Array) or
// Nullable(Map), or of a Struct with a field of such a type, with
// INVALID_REQUEST, and write nothing.
func TestCreateAndAlterTableRefuseATypeThatNoColumnCanHave(t *testing.T) {
	nullArray := typestest.Nullable(typestest.Must(types.ArrayOf(int64Type)))
	nullMap := typestest.Nullable(typestest.Must(types.MapOf(stringType, int64Type)))
	inStruct := typestest.Must(types.StructOf([]types.Field{{Name: "a", Type: nullArray}}))
	for _, typ := range []types.Type{nullArray, nullMap, inStruct} {
		tbl := oneColumnTable(t, 9)
		if _, err := tbl.AddColumn("bad", typ); err != nil {
			t.Fatal(err)
		}
		m := &memTxn{keys: map[string][]byte{}}
		if err := m.Put(catalog.DescriptorKey(catalog.PublicID), nil); err != nil {
			t.Fatal(err)
		}
		err := CreateTable(m, catalog.PublicID, "t", "public.t", tbl)
		wantReason(t, "CreateTable with a column of the type "+typ.String(), err, reasons.InvalidRequest)
		if len(m.keys) != 1 {
			t.Errorf("CreateTable with a column of the type %s wrote %d keys", typ, len(m.keys)-1)
		}

		old := oneColumnTable(t, 9)
		r := &rangesTxn{memTxn: &memTxn{keys: map[string][]byte{}}}
		if err := r.Put(catalog.DescriptorKey(old.ID), encodedDefinition(t, old)); err != nil {
			t.Fatal(err)
		}
		err = AlterTable(r, old, tbl, "public.t", nil, nil)
		wantReason(t, "AlterTable to a column of the type "+typ.String(), err, reasons.InvalidRequest)
		if v, _, _ := r.get(catalog.DescriptorKey(old.ID)); !bytes.Equal(v, encodedDefinition(t, old)) {
			t.Errorf("AlterTable to a column of the type %s wrote the definition", typ)
		}
	}
}

// wantLimit checks that err is SIZE_LIMIT_EXCEEDED with the limit limit.
func wantLimit(t *testing.T, what string, err error, limit string) {
	t.Helper()
	wantReason(t, what, err, reasons.SizeLimitExceeded)
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return
	}
	var got string
	for _, d := range e.Wire("t").Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			got = info.GetMetadata()[reasons.MetadataLimit.Name()]
		}
	}
	if got != limit {
		t.Errorf("%s: the limit is %q, want %q", what, got, limit)
	}
}

// encodedDefinition returns the encoded definition of d.
func encodedDefinition(t *testing.T, d catalog.Descriptor) []byte {
	t.Helper()
	v, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// RenameTable moves the name key of the table to the new name, with the same
// object.
func TestRenameTableMovesTheNameKey(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 9})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(catalog.NameKey(catalog.PublicID, "items"), target); err != nil {
		t.Fatal(err)
	}
	if err := RenameTable(tx, catalog.PublicID, catalog.PublicName, "items", "goods", 9); err != nil {
		t.Fatal(err)
	}
	if _, found := tx.keys[string(catalog.NameKey(catalog.PublicID, "items"))]; found {
		t.Errorf("the old name stays")
	}
	if got := tx.keys[string(catalog.NameKey(catalog.PublicID, "goods"))]; !bytes.Equal(got, target) {
		t.Errorf("the new name holds %x, want %x", got, target)
	}
}
