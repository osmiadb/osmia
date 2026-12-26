//go:build osmiatest

package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestVerifyRowCellsWrappingAndPrefix(t *testing.T) {
	restore := SetCellSplitForTest(int(CellMinimum))
	defer restore()

	def := catalog.NewTable(99)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	strCol, err := def.AddColumn("s", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.vr"})
	fullStr := strings.Repeat("p", int(CellMinimum)+32)
	row, err := Encode(tbl, []types.Value{types.Int64Value(1), types.StringValue(fullStr)})
	if err != nil {
		t.Fatal(err)
	}
	ck, err := rowvalue.CellKey(row.Key(), uint32(strCol))
	if err != nil {
		t.Fatal(err)
	}
	cellPayload := row.Cells()[0].Payload

	scanFrom := func(kv map[string][]byte) func(lo, hi []byte, fn func(k, v []byte) error) error {
		return func(lo, hi []byte, fn func(k, v []byte) error) error {
			for k, v := range kv {
				kb := []byte(k)
				if bytes.Compare(kb, lo) >= 0 && (hi == nil || bytes.Compare(kb, hi) < 0) {
					if err := fn(kb, v); err != nil {
						return err
					}
				}
			}
			return nil
		}
	}

	// Corrupt table_row mark framing must return diskerr.ErrDataCorrupted.
	truncated := row.Value()[:len(row.Value())-3]
	badKV := map[string][]byte{string(row.Key()): truncated, string(ck): cellPayload}
	if err := VerifyRowCells(scanFrom(badKV), func(k []byte) ([]byte, bool, error) {
		v, ok := badKV[string(k)]
		return v, ok, nil
	}); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("corrupt table_row framing err = %v, want ErrDataCorrupted", err)
	}

	// I/O error from get must NOT be wrapped as ErrDataCorrupted.
	ioErr := errors.New("simulated read error")
	goodKV := map[string][]byte{string(row.Key()): row.Value(), string(ck): cellPayload}
	if err := VerifyRowCells(scanFrom(goodKV), func([]byte) ([]byte, bool, error) {
		return nil, false, ioErr
	}); !errors.Is(err, ioErr) || errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("get I/O err = %v, want unwrapped %v", err, ioErr)
	}

	// Valid cell with corrupted StringPrefix inside the table_row mark must fail
	// specifically on prefix comparison (not SHA-256).
	badMark := row.Cells()[0].Mark
	badMark.StringPrefix[5] ^= 0xff
	badRowVal := rowvalue.EncodeMarkField(nil, uint32(strCol), badMark)
	pfxKV := map[string][]byte{string(row.Key()): badRowVal, string(ck): cellPayload}
	err = VerifyRowCells(scanFrom(pfxKV), func(k []byte) ([]byte, bool, error) {
		v, ok := pfxKV[string(k)]
		return v, ok, nil
	})
	if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), "prefix") {
		t.Fatalf("corrupt mark prefix err = %v, want ErrDataCorrupted mentioning prefix", err)
	}
	if !bytes.Equal(row.Key()[:1], keys.TableRow.Tag()) {
		t.Fatal("unexpected table_row tag")
	}
}

func TestDecodeEventColumnsRejectsMarkHeader(t *testing.T) {
	cols := []catalog.Column{
		{ID: 1, Name: "a", Type: types.Of(types.Bytes)},
		{ID: 2, Name: "b", Type: typestest.Nullable(types.Of(types.Int64)), HasOriginDefault: true},
	}
	markPayload := []byte("hello")
	var data []byte
	data = binary.AppendUvarint(data, 1)
	data = binary.AppendUvarint(data, rowvalue.MarkHeaderBase+uint64(len(markPayload)))
	data = append(data, markPayload...)

	out := make([]types.Value, 2)
	if err := DecodeEventColumnsInto(cols, nil, data, out); err == nil || !strings.Contains(err.Error(), "mark") {
		t.Fatalf("DecodeEventColumnsInto(projected) err = %v, want mark rejection", err)
	}
	// Must also reject mark headers on unprojected columns.
	out1 := make([]types.Value, 1)
	if err := DecodeEventColumnsInto(cols, []int{1}, data, out1); err == nil || !strings.Contains(err.Error(), "mark") {
		t.Fatalf("DecodeEventColumnsInto(unprojected) err = %v, want mark rejection", err)
	}
}

func TestEncodeAndEncodeFromEnforce32MiBCountedLimitWithCells(t *testing.T) {
	restore := SetCellSplitForTest(int(CellMinimum))
	defer restore()

	def := catalog.NewTable(100)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("b", typestest.Nullable(types.Of(types.Bytes))); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.lim"})
	over := types.BytesValue(string(make([]byte, rowMaxBytes+1)))

	_, err = Encode(tbl, []types.Value{types.Int64Value(1), over})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("Encode err = %v, want SIZE_LIMIT_EXCEEDED", err)
	} else if lim, ok := e.Value(reasons.MetadataLimit); !ok || lim != "row" {
		t.Fatalf("Encode limit metadata = (%q, %t), want row", lim, ok)
	}

	baseRow, err := Encode(tbl, []types.Value{types.Int64Value(1), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	st, err := tbl.DecodeStored(baseRow.Key(), baseRow.Value())
	if err != nil {
		t.Fatal(err)
	}
	oldKV, err := st.Row(nil, Every())
	if err != nil {
		t.Fatal(err)
	}
	_, err = EncodeFrom(tbl, oldKV, []types.Value{types.Int64Value(1), over}, []bool{false, true}, nil, nil)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("EncodeFrom err = %v, want SIZE_LIMIT_EXCEEDED", err)
	} else if lim, ok := e.Value(reasons.MetadataLimit); !ok || lim != "row" {
		t.Fatalf("EncodeFrom limit metadata = (%q, %t), want row", lim, ok)
	}
}

func TestRowMarksPopulatedOnEncodeAndEncodeFrom(t *testing.T) {
	restore := SetCellSplitForTest(int(CellMinimum))
	defer restore()

	def := catalog.NewTable(101)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	colB, err := def.AddColumn("b", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("n", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.mk"})
	big := types.BytesValue(string(bytes.Repeat([]byte("x"), int(CellMinimum)+10)))
	r, err := Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	m, ok := r.Mark(colB)
	if !ok || m != r.Cells()[0].Mark {
		t.Fatalf("Encode Row.Mark = (%+v, %t), want %+v", m, ok, r.Cells()[0].Mark)
	}
	st, err := tbl.DecodeStored(r.Key(), r.Value())
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, NewNeed(3).Value(0).Value(2).Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := kv.Row().Mark(colB); !ok || len(kv.Row().Marks()) != 1 {
		t.Fatalf("KVRow.Row() lost marks: %+v", kv.Row().Marks())
	}
	next, err := EncodeFrom(tbl, kv, []types.Value{types.Int64Value(1), types.HoleValue(0), types.Int64Value(6)}, []bool{false, false, true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	m2, ok := next.Mark(colB)
	if !ok || m2 != m {
		t.Fatalf("EncodeFrom copied Row.Mark = (%+v, %t), want %+v", m2, ok, m)
	}
}

// The row that EncodeFrom gives has the mark of each cell of a column that it
// writes, which what counts the writes of a delete of that row reads.
func TestRowMarksOfAWrittenColumnOfEncodeFrom(t *testing.T) {
	restore := SetCellSplitForTest(int(CellMinimum))
	defer restore()

	def := catalog.NewTable(102)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "b", Type: types.Of(types.Bytes)}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.mkw"})
	r, err := Encode(tbl, []types.Value{types.Int64Value(1), types.BytesValue("tiny")})
	if err != nil {
		t.Fatal(err)
	}
	st, err := tbl.DecodeStored(r.Key(), r.Value())
	if err != nil {
		t.Fatal(err)
	}
	old, err := st.Row(nil, NewNeed(2).Value(0).Build())
	if err != nil {
		t.Fatal(err)
	}
	big := types.BytesValue(string(bytes.Repeat([]byte("y"), int(CellMinimum)+10)))
	next, err := EncodeFrom(tbl, old, []types.Value{types.Int64Value(1), big}, []bool{false, true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.Cells()) != 1 {
		t.Fatalf("EncodeFrom gave %d cells, want 1", len(next.Cells()))
	}
	want := []ColumnMark{{ColumnID: 2, Mark: next.Cells()[0].Mark}}
	if got := next.Marks(); !slices.Equal(got, want) {
		t.Errorf("EncodeFrom marks = %+v, want %+v", got, want)
	}
}
