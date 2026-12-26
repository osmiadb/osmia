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
	wantSmallRaw, ok := st.RawField(base.Columns[2].ID)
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

	next, err := EncodeFrom(tbl, oldKV, nextVals, written, nil)
	if err != nil {
		t.Fatalf("EncodeFrom with >32 MiB dropped+DELETE_ONLY residual bytes failed: %v", err)
	}
	nextSt, err := tbl.DecodeStored(next.Key(), next.Value())
	if err != nil {
		t.Fatalf("DecodeStored(next): %v", err)
	}
	gotSmallRaw, ok := nextSt.RawField(base.Columns[2].ID)
	if !ok || !bytes.Equal(gotSmallRaw, wantSmallRaw) {
		t.Fatalf("small raw bytes = (%x, %v), want %x", gotSmallRaw, ok, wantSmallRaw)
	}
	if !next.IsMissing(base.Columns[3].ID) || nextSt.HasField(base.Columns[3].ID) {
		t.Fatalf("absent HasOriginDefault column was materialized: missing=%v hasField=%v", next.Missing(), nextSt.HasField(base.Columns[3].ID))
	}
	if nextSt.HasField(base.Columns[4].ID) || nextSt.HasField(6) {
		t.Fatalf("EncodeFrom copied DELETE_ONLY or dropped field: fieldIDs=%v", nextSt.FieldIDs())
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
	_, err = EncodeFrom(tblNN, oldNN, valsNN, []bool{false, true, false}, nil)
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
	_, err = EncodeFrom(tblTT, oldTT, valsTT, []bool{false, true, false}, nil)
	de, ok = errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.InvalidValue {
		t.Fatalf("EncodeFrom pending tenant type on unread invalid string = %v, want INVALID_VALUE", err)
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
