package access

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rangesTxn is a memTxn that keeps the ranges that DeleteRange removes.
type rangesTxn struct {
	*memTxn
	deleted []keyspace.Span
}

func (r *rangesTxn) DeleteRange(lower, upper []byte) {
	r.deleted = append(r.deleted, keyspace.Span{Start: lower, End: upper})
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
// last bitmap index goes. A change that keeps them drops nothing.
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
	index := span(keyspace.IndexEntrySpan(9, uint64(old.Indexes[0].ID), all))
	unique := span(keyspace.UniqueEntrySpan(9, uint64(old.Uniques[0].ID), all))
	counter := span(keyspace.AutoIncrementSpan(9, 4, all))
	rowIDs := []keyspace.Span{keyspace.RowIdMapGroupSpan(9), keyspace.RowIdCounterGroupSpan(9)}
	without := func(change func(*catalog.Table)) *catalog.Table {
		def := old.Clone()
		change(def)
		return def
	}
	for _, c := range []struct {
		name string
		def  *catalog.Table
		want []keyspace.Span
	}{
		{"the same definition", old.Clone(), nil},
		{"a renamed column", without(func(d *catalog.Table) { d.Columns[1].Name = "title" }), nil},
		{"no index", without(func(d *catalog.Table) { d.Indexes = nil }), append([]keyspace.Span{index}, rowIDs...)},
		{"no unique constraint", without(func(d *catalog.Table) { d.Uniques = nil }), []keyspace.Span{unique}},
		{"no AUTO_INCREMENT column", without(func(d *catalog.Table) { d.Columns = d.Columns[:3] }), []keyspace.Span{counter}},
		{"a column that is no longer AUTO_INCREMENT", without(func(d *catalog.Table) { d.Columns[3].AutoIncrement = false }), []keyspace.Span{counter}},
		{"nothing but the key", without(func(d *catalog.Table) { d.Indexes, d.Uniques, d.Columns = nil, nil, d.Columns[:3] }), append([]keyspace.Span{index, unique, counter}, rowIDs...)},
	} {
		got, err := catalog.DroppedSpans(old, c.def)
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
		m.Put(catalog.DescriptorKey(catalog.PublicID), nil)
		m.Put(catalog.DescriptorKey(old.ID), encodedDefinition(t, old))
		m.Put(catalog.DescriptorKey(peer.ID), encodedDefinition(t, peer))
		filler := oneColumnTable(t, 5)
		used := len(m.keys[string(catalog.DescriptorKey(old.ID))]) + len(m.keys[string(catalog.DescriptorKey(peer.ID))])
		m.Put(catalog.DescriptorKey(filler.ID), paddedDescriptor(t, filler, catalog.MaxBytes-used))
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
	err := AlterTable(m, old, grown, "public.indexed", nil)
	wantLimit(t, "a larger table on a full catalog", err, "catalog")
	err = AlterTable(m, old, old.Clone(), "public.indexed", []catalog.TableDefinition{{Def: grownPeer, Name: "public.peer"}})
	wantLimit(t, "a larger peer on a full catalog", err, "catalog")

	smaller := old.Clone()
	smaller.Indexes = nil
	if err := AlterTable(m, old, smaller, "public.indexed", nil); err != nil {
		t.Fatalf("a smaller table on a full catalog: %v", err)
	}
	if v, _, _ := m.get(catalog.DescriptorKey(old.ID)); !bytes.Equal(v, encodedDefinition(t, smaller)) {
		t.Error("AlterTable did not write the new definition")
	}
	if len(m.deleted) != 3 {
		t.Errorf("AlterTable removed %d ranges, want the entries of the index and the row ID map and counters", len(m.deleted))
	}

	wide := old.Clone()
	if _, err := wide.AddColumn("wide", nullString); err != nil {
		t.Fatal(err)
	}
	wide.Columns[len(wide.Columns)-1].Default = &catalog.Expression{SQL: "'" + string(bytes.Repeat([]byte("x"), catalog.DefinitionMaxBytes)) + "'"}
	err = AlterTable(&rangesTxn{memTxn: &memTxn{keys: map[string][]byte{}}}, old, wide, "public.indexed", nil)
	wantLimit(t, "a definition over its limit", err, "definition")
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

// OriginDefault gives the bytes of the value of the rows before a column
// that ADD COLUMN adds: a row without a field of the column decodes to the
// value, NULL included. NULL in a column that does not allow NULL fails
// with NOT_NULL_VIOLATION, as a write of the row does.
func TestOriginDefaultIsTheValueOfARowWithoutTheColumn(t *testing.T) {
	old := indexed(t, 9)
	tbl := Table{TableRef: catalog.TableRef{Def: old, Name: "public.items"}}
	key, value, err := tbl.EncodeRow([]types.Value{types.Int64Value(1), types.StringValue("a"), types.StringValue("b"), types.Int64Value(2)})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		typ types.Type
		v   types.Value
	}{
		{int64Type, types.Int64Value(7)},
		{stringType, types.StringValue("")},
		{nullInt64, types.Null()},
		{nullInt64, types.Int64Value(-3)},
	} {
		def := old.Clone()
		if _, err := def.AddColumn("extra", c.typ); err != nil {
			t.Fatal(err)
		}
		col := &def.Columns[len(def.Columns)-1]
		col.HasOriginDefault = true
		if col.OriginDefault, err = OriginDefault(Table{TableRef: catalog.TableRef{Def: def, Name: "public.items"}}, *col, c.v); err != nil {
			t.Fatalf("OriginDefault of %v: %v", c.v, err)
		}
		row, err := Prepare(catalog.TableRef{Def: def}).DecodeRow(key, value)
		if err != nil {
			t.Fatal(err)
		}
		if got := row[len(row)-1]; !types.Equal(got, c.v) {
			t.Errorf("a row before the column of the type %s with the value %v decodes to %v", c.typ, c.v, got)
		}
	}
	def := old.Clone()
	if _, err := def.AddColumn("extra", int64Type); err != nil {
		t.Fatal(err)
	}
	_, err = OriginDefault(Table{TableRef: catalog.TableRef{Def: def, Name: "public.items"}}, def.Columns[len(def.Columns)-1], types.Null())
	wantReason(t, "OriginDefault of NULL in a column without NULL", err, reasons.NotNullViolation)
}

// RenameTable moves the name key of the table to the new name, with the same
// object.
func TestRenameTableMovesTheNameKey(t *testing.T) {
	tx := &memTxn{keys: map[string][]byte{}}
	target, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 9})
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(catalog.NameKey(catalog.PublicID, "items"), target)
	if err := RenameTable(tx, catalog.PublicID, "items", "goods", 9); err != nil {
		t.Fatal(err)
	}
	if _, found := tx.keys[string(catalog.NameKey(catalog.PublicID, "items"))]; found {
		t.Errorf("the old name stays")
	}
	if got := tx.keys[string(catalog.NameKey(catalog.PublicID, "goods"))]; !bytes.Equal(got, target) {
		t.Errorf("the new name holds %x, want %x", got, target)
	}
}
