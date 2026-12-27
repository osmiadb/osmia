package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func assertNeedPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("%s did not panic", name)
		}
	}()
	fn()
}

func TestStoredRowZeroNeedPanics(t *testing.T) {
	def := catalog.NewTable(301)
	if _, err := def.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	keyOnly := Prepare(catalog.TableRef{Def: def, Name: "public.k", NameIdent: identOf("public", "k")})
	encKeyOnly, err := Encode(keyOnly, []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	stKeyOnly, err := keyOnly.DecodeStored(encKeyOnly.Key(), encKeyOnly.Value())
	if err != nil {
		t.Fatal(err)
	}
	assertNeedPanics(t, "Stored.Row(zero Need) on key-only table", func() {
		_, _ = stKeyOnly.Row(nil, Need{})
	})

	if _, err := def.AddColumn("v", stringType); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.kv", NameIdent: identOf("public", "kv")})
	enc, err := Encode(tbl, []types.Value{types.Int64Value(1), types.StringValue("x")})
	if err != nil {
		t.Fatal(err)
	}
	st, err := tbl.DecodeStored(enc.Key(), enc.Value())
	if err != nil {
		t.Fatal(err)
	}
	assertNeedPanics(t, "Stored.Row(zero Need)", func() {
		_, _ = st.Row(nil, Need{})
	})
	assertNeedPanics(t, "Need.Level(zero Need)", func() {
		_ = (Need{}).Level(0)
	})
}

func TestBitmapRowEntriesIgnoresHoles(t *testing.T) {
	def := catalog.NewTable(302)
	for _, c := range []catalog.Column{
		{Name: "id", Type: int64Type},
		{Name: "status", Type: stringType},
		{Name: "note", Type: stringType},
	} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.bm", NameIdent: identOf("public", "bm")})
	enc, err := Encode(tbl, []types.Value{types.Int64Value(7), types.StringValue("open"), types.StringValue("unread")})
	if err != nil {
		t.Fatal(err)
	}
	storedVal := PrependRowID(enc.Value(), ids.RowID(3))
	st, err := tbl.DecodeStored(enc.Key(), storedVal)
	if err != nil {
		t.Fatal(err)
	}
	// Request only status (pos 1); note (pos 2) is omitted (a hole in osmiatest).
	kv, err := st.Row(nil, NewNeed(len(def.Columns)).Value(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	entries, err := tbl.BitmapRowEntries(kv.Values(), kv.RowID())
	if err != nil {
		t.Fatalf("BitmapRowEntries with hole in unread column: %v", err)
	}
	if len(entries.ForwardKeys) != 1 || len(entries.Reverse) != 1 {
		t.Fatalf("BitmapRowEntries = (fwd=%d rev=%d), want (1, 1)", len(entries.ForwardKeys), len(entries.Reverse))
	}
}

func appendRawField(dst []byte, id catalog.ColumnID, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(id))
	dst = binary.AppendUvarint(dst, uint64(len(payload)+1))
	return append(dst, payload...)
}

func TestEncodeFromPreservesRawAndExcludesDroppedAndDeleteOnly(t *testing.T) {
	base := catalog.NewTable(303)
	for _, c := range []catalog.Column{
		{Name: "id", Type: int64Type},
		{Name: "x", Type: int64Type},
		{Name: "small", Type: stringType},
		{Name: "orig", Type: nullString},
		{Name: "del_only", Type: nullString},
	} {
		if _, err := base.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := base.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	base.Columns[3].HasOriginDefault = true
	base.Columns[3].OriginDefault = mustOrigin(t, base.Columns[3], types.StringValue("from-origin"))
	base.Columns[4].Stage = catalog.StageDeleteOnly
	base.Columns[4].HasOriginDefault = true
	base.MaxColumnID = 6

	tbl := Prepare(catalog.TableRef{Def: base, Name: "public.raw", NameIdent: identOf("public", "raw")})
	key, err := tbl.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}

	// Build raw row bytes: id=1 (in key), x=10, small="keep", orig absent,
	// del_only = huge string, dropped col 6 = huge string (together > rowMaxBytes).
	halfHuge := strings.Repeat("d", rowMaxBytes/2+1024)
	var rawVal []byte
	rawVal = appendField(rawVal, base.Columns[1], types.Int64Value(10))
	rawVal = appendField(rawVal, base.Columns[2], types.StringValue("keep"))
	rawVal = appendRawField(rawVal, base.Columns[4].ID, []byte(halfHuge))
	rawVal = appendRawField(rawVal, 6, []byte(halfHuge))
	if len(rawVal) <= rowMaxBytes {
		t.Fatalf("setup rawVal len = %d, want > %d", len(rawVal), rowMaxBytes)
	}

	st, err := tbl.DecodeStored(key, rawVal)
	if err != nil {
		t.Fatalf("DecodeStored: %v", err)
	}
	wantSmallRaw, ok := rawFieldInValue(t, tbl.Def.ID, rawVal, base.Columns[2].ID)
	if !ok {
		t.Fatal("missing raw field for small")
	}

	// Decode only x at NeedCompare; small, orig, and del_only stay outside Need.
	need := NewNeed(len(base.Columns)).Compare(1).Build()
	oldKV, err := st.Row(nil, need)
	if err != nil {
		t.Fatalf("Stored.Row: %v", err)
	}
	nextVals := slices.Clone(oldKV.Values())
	nextVals[1] = types.Int64Value(20)
	written := make([]bool, len(base.Columns))
	written[1] = true

	next, err := EncodeFrom(tbl, oldKV, nextVals, written, nil, nil)
	if err != nil {
		t.Fatalf("EncodeFrom with >32 MiB dropped+DELETE_ONLY residual bytes failed: %v", err)
	}
	gotSmallRaw, ok := rawFieldInValue(t, tbl.Def.ID, next.Value(), base.Columns[2].ID)
	if !ok || !bytes.Equal(gotSmallRaw, wantSmallRaw) {
		t.Fatalf("small raw bytes = (%x, %v), want %x", gotSmallRaw, ok, wantSmallRaw)
	}
	nextFields, err := RowFieldIDs(tbl.Def.ID, next.Value())
	if err != nil {
		t.Fatalf("RowFieldIDs(next): %v", err)
	}
	if !next.IsMissing(base.Columns[3].ID) || slices.Contains(nextFields, base.Columns[3].ID) {
		t.Fatalf("absent HasOriginDefault column was materialized: missing=%v fields=%v", next.Missing(), nextFields)
	}
	if slices.Contains(nextFields, base.Columns[4].ID) || slices.Contains(nextFields, 6) {
		t.Fatalf("EncodeFrom copied DELETE_ONLY or dropped field: fieldIDs=%v", nextFields)
	}
}

func rawFieldInValue(t *testing.T, tableID catalog.ObjectID, value []byte, wantID catalog.ColumnID) ([]byte, bool) {
	t.Helper()
	_, rest, err := DecodeRowIDPrefix(tableID, value)
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for len(rest) > 0 {
		start := rest
		f, after, err := rowvalue.CutField(value, rest, last)
		if err != nil {
			t.Fatal(err)
		}
		if catalog.ColumnID(f.ID) == wantID {
			return start[:len(start)-len(after)], true
		}
		last, rest = f.ID, after
	}
	return nil, false
}

func TestNeedBuilderBuildIsImmutable(t *testing.T) {
	b := NewNeed(4).Value(0)
	built := b.Build()
	b.Value(2)
	if got := built.Level(2); got != NeedNone {
		t.Fatalf("mutating NeedBuilder after Build altered built Need: Level(2)=%v, want NeedNone", got)
	}
	if got := built.Level(0); got != NeedValue {
		t.Fatalf("built.Level(0)=%v, want NeedValue", got)
	}
}

func TestKVRowOwnsBytesAcrossBufferReuse(t *testing.T) {
	def := catalog.NewTable(306)
	_, _ = def.AddColumn("id", int64Type)
	_, _ = def.AddColumn("x", int64Type)
	_, _ = def.AddColumn("note", stringType)
	_ = def.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.own", NameIdent: identOf("public", "own")})
	r1, err := Encode(tbl, []types.Value{types.Int64Value(1), types.Int64Value(10), types.StringValue("first-row")})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := Encode(tbl, []types.Value{types.Int64Value(2), types.Int64Value(20), types.StringValue("OTHER-ROW")})
	if err != nil {
		t.Fatal(err)
	}
	kbuf := slices.Clone(r1.Key())
	vbuf := slices.Clone(r1.Value())
	st, err := tbl.DecodeStored(kbuf, vbuf)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, NewNeed(3).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	// Overwrite the scan buffers with row 2.
	copy(kbuf, r2.Key())
	copy(vbuf, r2.Value())

	vals := slices.Clone(kv.Values())
	vals[1] = types.Int64Value(99)
	next, err := EncodeFrom(tbl, kv, vals, []bool{false, true, false}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(next.Key(), r1.Key()) {
		t.Fatalf("next key corrupted by buffer reuse: got %x want %x", next.Key(), r1.Key())
	}
	stNext, err := tbl.DecodeStored(next.Key(), next.Value())
	if err != nil {
		t.Fatal(err)
	}
	read, err := stNext.ReadRow(nil, Every())
	if err != nil {
		t.Fatal(err)
	}
	if got := read.Values[2].AsString(); got != "first-row" {
		t.Fatalf("unread column corrupted by buffer reuse: got %q want %q", got, "first-row")
	}
	if dropped := kv.WithoutRaw(); len(kv.raw) != 2 || dropped.raw != nil {
		t.Fatalf("raw fields = %d, and after WithoutRaw %d, want 2 and 0", len(kv.raw), len(dropped.raw))
	}
}

func TestEncodeFromStripsDroppedStructFieldsAndExcludesFromRowLimit(t *testing.T) {
	innerRaw := typestest.Must(types.StructOf([]types.Field{
		{Name: "keep", Type: types.Of(types.String)},
		{Name: "drop_inner", Type: types.Of(types.String)},
	}))
	arrRaw := typestest.Must(types.ArrayOf(innerRaw))
	mapRaw := typestest.Must(types.MapOf(types.Of(types.String), innerRaw))
	outerRaw := typestest.Must(types.StructOf([]types.Field{
		{Name: "keep_top", Type: types.Of(types.String)},
		{Name: "drop_top", Type: types.Of(types.String)},
		{Name: "nested", Type: innerRaw},
	}))

	defBefore := catalog.NewTable(307)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{
		{"id", int64Type},
		{"x", int64Type},
		{"s", outerRaw},
		{"a", arrRaw},
		{"m", mapRaw},
	} {
		if _, err := defBefore.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := defBefore.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	outerAfter, err := defBefore.Columns[2].Type.DropStructField([]string{"drop_top"})
	if err != nil {
		t.Fatal(err)
	}
	outerAfter, err = outerAfter.DropStructField([]string{"nested", "drop_inner"})
	if err != nil {
		t.Fatal(err)
	}
	arrAfter, err := defBefore.Columns[3].Type.DropStructField([]string{"drop_inner"})
	if err != nil {
		t.Fatal(err)
	}
	mapAfter, err := defBefore.Columns[4].Type.DropStructField([]string{"drop_inner"})
	if err != nil {
		t.Fatal(err)
	}
	tblBefore := Prepare(catalog.TableRef{Def: defBefore, Name: "public.st", NameIdent: identOf("public", "st")})
	huge := strings.Repeat("z", rowMaxBytes/2+1024)
	mv, err := types.MapValue(
		[]types.Value{types.StringValue("k")},
		[]types.Value{types.StructValue([]types.Value{types.StringValue("mv-keep"), types.StringValue("mv-drop")})},
	)
	if err != nil {
		t.Fatal(err)
	}
	key, rawVal, err := tblBefore.EncodeRow([]types.Value{
		types.Int64Value(1),
		types.Int64Value(10),
		types.StructValue([]types.Value{
			types.StringValue("top-keep"),
			types.StringValue(huge),
			types.StructValue([]types.Value{types.StringValue("in-keep"), types.StringValue(huge)}),
		}),
		types.ArrayValue([]types.Value{
			types.StructValue([]types.Value{types.StringValue("arr-keep"), types.StringValue("arr-drop")}),
		}),
		mv,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rawVal) <= rowMaxBytes {
		t.Fatalf("setup rawVal len = %d, want > %d", len(rawVal), rowMaxBytes)
	}

	defAfter := defBefore.Clone()
	defAfter.Columns[2].Type = outerAfter
	defAfter.Columns[3].Type = arrAfter
	defAfter.Columns[4].Type = mapAfter
	tblAfter := Prepare(catalog.TableRef{Def: defAfter, Name: "public.st", NameIdent: identOf("public", "st")})

	st, err := tblAfter.DecodeStored(key, rawVal)
	if err != nil {
		t.Fatalf("DecodeStored: %v", err)
	}
	oldKV, err := st.Row(nil, NewNeed(len(defAfter.Columns)).Compare(1).Build())
	if err != nil {
		t.Fatalf("Stored.Row: %v", err)
	}
	vals := slices.Clone(oldKV.Values())
	vals[1] = types.Int64Value(20)
	next, err := EncodeFrom(tblAfter, oldKV, vals, []bool{false, true, false, false, false}, nil, nil)
	if err != nil {
		t.Fatalf("EncodeFrom with >32 MiB dropped struct fields failed: %v", err)
	}
	for _, needle := range []string{"arr-drop", "mv-drop"} {
		if bytes.Contains(next.Value(), []byte(needle)) {
			t.Errorf("EncodeFrom retained dropped struct field bytes %q", needle)
		}
	}
	for _, pos := range []int{2, 3, 4} {
		if !next.KeptFromOld(pos) {
			t.Errorf("column %d KeptFromOld=false after stripping dropped struct fields, want true", pos)
		}
	}
	if len(next.Value()) >= 1024 {
		t.Fatalf("stripped row value len = %d, want < 1024", len(next.Value()))
	}
	stNext, err := tblAfter.DecodeStored(next.Key(), next.Value())
	if err != nil {
		t.Fatalf("DecodeStored(next): %v", err)
	}
	got, err := stNext.ReadRow(nil, Every())
	if err != nil {
		t.Fatalf("ReadRow(next): %v", err)
	}
	if got.Values[2].Fields()[0].AsString() != "top-keep" || got.Values[2].Fields()[1].Fields()[0].AsString() != "in-keep" {
		t.Errorf("struct live fields corrupted: %v", got.Values[2])
	}
	if got.Values[3].Elems()[0].Fields()[0].AsString() != "arr-keep" {
		t.Errorf("array struct live field corrupted: %v", got.Values[3])
	}
	if got.Values[4].Entries() != 1 {
		t.Fatalf("map entries = %d, want 1", got.Values[4].Entries())
	}
	_, mVal := got.Values[4].Entry(0)
	if mVal.Fields()[0].AsString() != "mv-keep" {
		t.Errorf("map struct live field corrupted: %v", mVal)
	}
}

// A column that lost only a nested field drops its bytes, also in an element or
// an entry that follows unchanged ones, and the dropped bytes do not count
// toward the row limit.
func TestEncodeFromStripsFieldsThatOnlyNestedStructsDropped(t *testing.T) {
	inner := typestest.Must(types.StructOf([]types.Field{
		{Name: "keep", Type: types.Of(types.String)},
		{Name: "drop_inner", Type: typestest.Must(types.NullableOf(types.Of(types.String)))},
	}))
	defBefore := catalog.NewTable(308)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{
		{"id", int64Type},
		{"x", int64Type},
		{"s", typestest.Must(types.StructOf([]types.Field{{Name: "nested", Type: inner}, {Name: "tail", Type: types.Of(types.String)}}))},
		{"a", typestest.Must(types.ArrayOf(inner))},
		{"m", typestest.Must(types.MapOf(types.Of(types.String), inner))},
	} {
		if _, err := defBefore.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := defBefore.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	defAfter := defBefore.Clone()
	for pos, path := range map[int][]string{2: {"nested", "drop_inner"}, 3: {"drop_inner"}, 4: {"drop_inner"}} {
		typ, err := defBefore.Columns[pos].Type.DropStructField(path)
		if err != nil {
			t.Fatal(err)
		}
		defAfter.Columns[pos].Type = typ
	}
	elem := func(keep string, drop types.Value) types.Value {
		return types.StructValue([]types.Value{types.StringValue(keep), drop})
	}
	huge := types.StringValue(strings.Repeat("z", rowMaxBytes+1024))
	m, err := types.MapValue(
		[]types.Value{types.StringValue("a"), types.StringValue("b"), types.StringValue("c")},
		[]types.Value{elem("m1", types.Null()), elem("m2", types.StringValue("map-drop")), elem("m3", types.Null())},
	)
	if err != nil {
		t.Fatal(err)
	}
	tblBefore := Prepare(catalog.TableRef{Def: defBefore, Name: "public.n", NameIdent: identOf("public", "n")})
	key, rawVal, err := tblBefore.EncodeRow([]types.Value{
		types.Int64Value(1),
		types.Int64Value(10),
		types.StructValue([]types.Value{elem("in-keep", huge), types.StringValue("tail-keep")}),
		types.ArrayValue([]types.Value{elem("a1", types.Null()), elem("a2", types.StringValue("arr-drop")), elem("a3", types.Null())}),
		m,
	})
	if err != nil {
		t.Fatal(err)
	}
	tblAfter := Prepare(catalog.TableRef{Def: defAfter, Name: "public.n", NameIdent: identOf("public", "n")})
	st, err := tblAfter.DecodeStored(key, rawVal)
	if err != nil {
		t.Fatal(err)
	}
	old, err := st.Row(nil, NewNeed(len(defAfter.Columns)).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	vals := slices.Clone(old.Values())
	vals[1] = types.Int64Value(20)
	next, err := EncodeFrom(tblAfter, old, vals, []bool{false, true, false, false, false}, nil, nil)
	if err != nil {
		t.Fatalf("EncodeFrom with more than the row limit of dropped nested fields: %v", err)
	}
	stNext, err := tblAfter.DecodeStored(next.Key(), next.Value())
	if err != nil {
		t.Fatal(err)
	}
	got, err := stNext.ReadRow(nil, Every())
	if err != nil {
		t.Fatal(err)
	}
	_, canonical, err := tblAfter.EncodeRow(got.Values)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(next.Value(), canonical) {
		t.Fatalf("stripped row value of %d bytes differs from the canonical %d bytes", len(next.Value()), len(canonical))
	}
}

func TestEncodeFromChecksPendingNotNullAndTenantType(t *testing.T) {
	// Pending SET NOT NULL rejects unread raw NULL.
	defNN := catalog.NewTable(304)
	_, _ = defNN.AddColumn("id", int64Type)
	_, _ = defNN.AddColumn("x", int64Type)
	_, _ = defNN.AddColumn("n", nullString)
	_ = defNN.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	defNN.PendingDDL = []catalog.PendingDDL{catalog.PendingSetNotNull{
		Header:   catalog.PendingDDLHeader{Stage: catalog.StageWriteOnly},
		ColumnID: 3,
	}}
	tblNN := Prepare(catalog.TableRef{Def: defNN, Name: "public.nn", NameIdent: identOf("public", "nn")})
	var rawNN []byte
	rawNN = appendField(rawNN, defNN.Columns[1], types.Int64Value(1))
	rawNN = appendField(rawNN, defNN.Columns[2], types.Null())
	keyNN, err := tblNN.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	stNN, err := tblNN.DecodeStored(keyNN, rawNN)
	if err != nil {
		t.Fatal(err)
	}
	oldNN, err := stNN.Row(nil, NewNeed(3).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	valsNN := slices.Clone(oldNN.Values())
	valsNN[1] = types.Int64Value(2)
	_, err = EncodeFrom(tblNN, oldNN, valsNN, []bool{false, true, false}, nil, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.NotNullViolation {
		t.Fatalf("EncodeFrom pending NOT NULL on unread NULL = %v, want NOT_NULL_VIOLATION", err)
	}

	// Pending SetColumnTenantType rejects unread invalid tenant STRING.
	defTT := catalog.NewTable(305)
	_, _ = defTT.AddColumn("id", int64Type)
	_, _ = defTT.AddColumn("x", int64Type)
	_, _ = defTT.AddColumn("tn", stringType)
	_ = defTT.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	defTT.PendingDDL = []catalog.PendingDDL{catalog.PendingSetColumnTenantType{
		Header:       catalog.PendingDDLHeader{Stage: catalog.StageWriteOnly},
		ColumnID:     3,
		TenantTypeID: typestest.TenantTypeID,
		Schema:       "public",
		Name:         "tid",
		NullChange:   catalog.TenantNullKeep,
	}}
	tblTT := Prepare(catalog.TableRef{Def: defTT, Name: "public.tt", NameIdent: identOf("public", "tt")})
	var rawTT []byte
	rawTT = appendField(rawTT, defTT.Columns[1], types.Int64Value(1))
	rawTT = appendField(rawTT, defTT.Columns[2], types.StringValue("INVALID TENANT!"))
	keyTT, err := tblTT.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	stTT, err := tblTT.DecodeStored(keyTT, rawTT)
	if err != nil {
		t.Fatal(err)
	}
	oldTT, err := stTT.Row(nil, NewNeed(3).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	valsTT := slices.Clone(oldTT.Values())
	valsTT[1] = types.Int64Value(2)
	_, err = EncodeFrom(tblTT, oldTT, valsTT, []bool{false, true, false}, nil, nil)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("EncodeFrom pending tenant type on unread invalid string = %v, want INVALID_VALUE", err)
	}

	// Pending SET NOT NULL rejects absent HasOriginDefault column whose origin default is NULL.
	defOrigNN := catalog.NewTable(308)
	_, _ = defOrigNN.AddColumn("id", int64Type)
	_, _ = defOrigNN.AddColumn("x", int64Type)
	_, _ = defOrigNN.AddColumn("n", nullString)
	_ = defOrigNN.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	defOrigNN.Columns[2].HasOriginDefault = true
	defOrigNN.PendingDDL = []catalog.PendingDDL{catalog.PendingSetNotNull{
		Header:   catalog.PendingDDLHeader{Stage: catalog.StageWriteOnly},
		ColumnID: 3,
	}}
	tblOrigNN := Prepare(catalog.TableRef{Def: defOrigNN, Name: "public.onn", NameIdent: identOf("public", "onn")})
	var rawOrigNN []byte
	rawOrigNN = appendField(rawOrigNN, defOrigNN.Columns[1], types.Int64Value(1))
	keyOrigNN, err := tblOrigNN.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	stOrigNN, err := tblOrigNN.DecodeStored(keyOrigNN, rawOrigNN)
	if err != nil {
		t.Fatal(err)
	}
	oldOrigNN, err := stOrigNN.Row(nil, NewNeed(3).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	valsOrigNN := slices.Clone(oldOrigNN.Values())
	valsOrigNN[1] = types.Int64Value(2)
	_, err = EncodeFrom(tblOrigNN, oldOrigNN, valsOrigNN, []bool{false, true, false}, nil, nil)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.NotNullViolation {
		t.Fatalf("EncodeFrom pending NOT NULL on absent NULL origin default = %v, want NOT_NULL_VIOLATION", err)
	}

	// Pending SetColumnTenantType rejects absent HasOriginDefault column with invalid tenant string.
	defOrigTT := catalog.NewTable(309)
	_, _ = defOrigTT.AddColumn("id", int64Type)
	_, _ = defOrigTT.AddColumn("x", int64Type)
	_, _ = defOrigTT.AddColumn("tn", stringType)
	_ = defOrigTT.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	defOrigTT.Columns[2].HasOriginDefault = true
	defOrigTT.Columns[2].OriginDefault = mustOrigin(t, defOrigTT.Columns[2], types.StringValue("INVALID TENANT!"))
	defOrigTT.PendingDDL = []catalog.PendingDDL{catalog.PendingSetColumnTenantType{
		Header:       catalog.PendingDDLHeader{Stage: catalog.StageWriteOnly},
		ColumnID:     3,
		TenantTypeID: typestest.TenantTypeID,
		Schema:       "public",
		Name:         "tid",
		NullChange:   catalog.TenantNullKeep,
	}}
	tblOrigTT := Prepare(catalog.TableRef{Def: defOrigTT, Name: "public.ott", NameIdent: identOf("public", "ott")})
	var rawOrigTT []byte
	rawOrigTT = appendField(rawOrigTT, defOrigTT.Columns[1], types.Int64Value(1))
	keyOrigTT, err := tblOrigTT.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	stOrigTT, err := tblOrigTT.DecodeStored(keyOrigTT, rawOrigTT)
	if err != nil {
		t.Fatal(err)
	}
	oldOrigTT, err := stOrigTT.Row(nil, NewNeed(3).Compare(1).Build())
	if err != nil {
		t.Fatal(err)
	}
	valsOrigTT := slices.Clone(oldOrigTT.Values())
	valsOrigTT[1] = types.Int64Value(2)
	_, err = EncodeFrom(tblOrigTT, oldOrigTT, valsOrigTT, []bool{false, true, false}, nil, nil)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("EncodeFrom pending tenant type on absent invalid origin default = %v, want INVALID_VALUE", err)
	}
}

func mustOrigin(t *testing.T, c catalog.Column, v types.Value) []byte {
	t.Helper()
	b, err := OriginDefaultIdent(catalog.KindTable, "public.raw", identOf("public", "raw"), c, v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
