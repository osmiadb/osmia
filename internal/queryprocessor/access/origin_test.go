package access

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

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
