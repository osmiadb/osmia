package access

import (
	"bytes"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// eventColumns returns columns of the types types, with the IDs from 1 up in
// a shuffled order of definition, so that the order of the IDs is not the
// order of the columns.
func eventColumns(t testing.TB, r *rand.Rand, typs []types.Type) []catalog.Column {
	t.Helper()
	cols := make([]catalog.Column, len(typs))
	for i, typ := range typs {
		typ, maxField, err := typ.GiveFieldIDs(0)
		if err != nil {
			t.Fatal(err)
		}
		cols[i] = catalog.Column{ID: catalog.ColumnID(i + 1), Name: "c" + string(rune('a'+i%26)) + strings.Repeat("x", i/26), Type: typ, MaxFieldID: maxField}
	}
	r.Shuffle(len(cols), func(i, j int) { cols[i], cols[j] = cols[j], cols[i] })
	return cols
}

// decodeAll decodes every column of cols from data.
func decodeAll(t testing.TB, cols []catalog.Column, data []byte) []types.Value {
	t.Helper()
	out := make([]types.Value, len(cols))
	if err := DecodeEventColumnsInto(cols, nil, data, out); err != nil {
		t.Fatalf("DecodeEventColumnsInto: %v", err)
	}
	return out
}

// The columns of an event of random types decode to the values that were
// encoded, also through a projection in any order. The bytes do not depend
// on the order of the definition of the columns, only on their IDs. A
// column that the definition dropped is skipped, and a column that ADD
// COLUMN added after the event reads the value of its OriginDefault.
func TestTheColumnsOfAnEventDecodeToTheValuesThatWereEncoded(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 0x746c76))
	for range 300 {
		typs := make([]types.Type, 1+r.IntN(8))
		for i := range typs {
			typs[i] = typestest.ColumnType(r, 2)
		}
		cols := eventColumns(t, r, typs)
		row := make([]types.Value, len(cols))
		for i, c := range cols {
			row[i] = typestest.Value(r, c.Type)
		}
		data, err := EncodeEventColumns(cols, row)
		if err != nil {
			t.Fatalf("EncodeEventColumns(%v): %v", row, err)
		}
		for i, v := range decodeAll(t, cols, data) {
			if !types.Identical(v, row[i]) {
				t.Fatalf("the column %q of the type %s decodes to %v, want %v", cols[i].Name, cols[i].Type, v, row[i])
			}
		}

		sorted := make([]catalog.Column, len(cols))
		sortedRow := make([]types.Value, len(row))
		for i, pos := range byColumnID(cols) {
			sorted[i], sortedRow[i] = cols[pos], row[pos]
		}
		if again, err := EncodeEventColumns(sorted, sortedRow); err != nil || string(again) != string(data) {
			t.Fatalf("the bytes depend on the order of the definition: %x, %v, want %x", again, err, data)
		}

		project := r.Perm(len(cols))[:r.IntN(len(cols)+1)]
		out := make([]types.Value, len(project))
		if err := DecodeEventColumnsInto(cols, project, data, out); err != nil {
			t.Fatalf("DecodeEventColumnsInto with the projection %v: %v", project, err)
		}
		for i, pos := range project {
			if !types.Identical(out[i], row[pos]) {
				t.Fatalf("the projected column %q decodes to %v, want %v", cols[pos].Name, out[i], row[pos])
			}
		}

		// Drop a column, and add one with the next ID and the value of its
		// OriginDefault.
		drop := r.IntN(len(cols))
		later := append(append([]catalog.Column{}, cols[:drop]...), cols[drop+1:]...)
		wantLater := append(append([]types.Value{}, row[:drop]...), row[drop+1:]...)
		addedType := typestest.ColumnType(r, 1)
		if !addedType.Nullable() {
			addedType = typestest.Nullable(addedType)
		}
		addedType, maxField, err := addedType.GiveFieldIDs(0)
		if err != nil {
			t.Fatal(err)
		}
		added := catalog.Column{ID: catalog.ColumnID(len(cols) + 1), Name: "added", Type: addedType, MaxFieldID: maxField, HasOriginDefault: true}
		origin := typestest.Value(r, addedType)
		added.OriginDefault = originOf(added, origin)
		later, wantLater = append(later, added), append(wantLater, origin)
		for i, v := range decodeAll(t, later, data) {
			if !types.Identical(v, wantLater[i]) {
				t.Fatalf("after DROP COLUMN and ADD COLUMN, the column %q decodes to %v, want %v", later[i].Name, v, wantLater[i])
			}
		}
		// A projection may name a position more than once.
		repeated := make([]int, 1+r.IntN(2*len(later)))
		for i := range repeated {
			repeated[i] = r.IntN(len(later))
		}
		out = make([]types.Value, len(repeated))
		if err := DecodeEventColumnsInto(later, repeated, data, out); err != nil {
			t.Fatalf("DecodeEventColumnsInto with the projection %v: %v", repeated, err)
		}
		for i, pos := range repeated {
			if !types.Identical(out[i], wantLater[pos]) {
				t.Fatalf("the projection %v puts %v at %d, want %v", repeated, out[i], i, wantLater[pos])
			}
		}
	}
}

// A change of the type of a column that keeps its payload reads the bytes
// of an event as they are: T to Nullable(T), a nominal type to its base type
// and back, and a DECIMAL to one with more integer digits. A field that a
// Struct no longer has is skipped, and a field that it added reads NULL.
func TestAChangeOfTheTypeOfAColumnReadsTheBytesOfAnEventAsTheyAre(t *testing.T) {
	uuid := types.Of(types.UUID)
	nominal := types.NominalOf(types.NominalTarget{ID: 40, Schema: "public", Name: "invoice_id"}, uuid)
	id := [16]byte{0x01, 0x93, 15: 7}
	amount, err := decimal.Parse("1234.50")
	if err != nil {
		t.Fatal(err)
	}
	str := types.Of(types.String)
	nullStr := typestest.Nullable(str)
	before := structOf(types.Field{Name: "a", Type: nullStr, ID: 1}, types.Field{Name: "b", Type: nullStr, ID: 2})
	after := structOf(types.Field{Name: "a", Type: nullStr, ID: 1}, types.Field{Name: "c", Type: nullStr, ID: 3})
	for _, c := range []struct {
		name           string
		before, after  types.Type
		maxField       types.FieldID
		value, decoded types.Value
	}{
		{"T to Nullable(T)", int64Type, nullInt64, 0, types.Int64Value(-9), types.Int64Value(-9)},
		{"a nominal type to its base type", nominal, uuid, 0, types.UUIDValue(id), types.UUIDValue(id)},
		{"a base type to a nominal type", uuid, nominal, 0, types.UUIDValue(id), types.UUIDValue(id)},
		{"DECIMAL(6, 2) to DECIMAL(12, 2)", decimalOf(6, 2), decimalOf(12, 2), 0, types.DecimalValue(amount), types.DecimalValue(amount)},
		{"a Struct that drops a field and adds one", before, after, 3,
			types.StructValue([]types.Value{types.StringValue("x"), types.StringValue("y")}),
			types.StructValue([]types.Value{types.StringValue("x"), types.Null()})},
	} {
		old := []catalog.Column{{ID: 1, Name: "v", Type: c.before, MaxFieldID: 2}}
		data, err := EncodeEventColumns(old, []types.Value{c.value})
		if err != nil {
			t.Fatalf("%s: EncodeEventColumns: %v", c.name, err)
		}
		changed := []catalog.Column{{ID: 1, Name: "v", Type: c.after, MaxFieldID: max(c.maxField, 2)}}
		if got := decodeAll(t, changed, data); !types.Identical(got[0], c.decoded) {
			t.Errorf("%s: the value decodes to %v, want %v", c.name, got[0], c.decoded)
		}
	}
	// A DECIMAL with fewer integer digits does not read a value that does
	// not fit it.
	data, err := EncodeEventColumns([]catalog.Column{{ID: 1, Name: "v", Type: decimalOf(6, 2)}}, []types.Value{types.DecimalValue(amount)})
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeEventColumnsInto([]catalog.Column{{ID: 1, Name: "v", Type: decimalOf(5, 2)}}, nil, data, make([]types.Value, 1)); err == nil {
		t.Error("DECIMAL(5, 2) read the value 1234.50")
	}
}

// EncodeEventColumns refuses values that do not fit their columns, and
// DecodeEventColumnsInto refuses bytes that EncodeEventColumns does not
// write and a column that the event lacks and ADD COLUMN did not add.
func TestTheCodecOfTheColumnsOfAnEventRefusesWhatItDoesNotWrite(t *testing.T) {
	cols := []catalog.Column{{ID: 2, Name: "n", Type: int64Type}, {ID: 5, Name: "s", Type: nullString}}
	for name, row := range map[string][]types.Value{
		"too few values":                 {types.Int64Value(1)},
		"NULL in a column without NULL":  {types.Null(), types.Null()},
		"a value of another type":        {types.StringValue("x"), types.Null()},
		"a value of another type, later": {types.Int64Value(1), types.Int64Value(2)},
	} {
		if data, err := EncodeEventColumns(cols, row); err == nil {
			t.Errorf("%s: EncodeEventColumns = %x, want an error", name, data)
		}
	}
	join := func(fields ...[]byte) []byte { return bytes.Join(fields, nil) }
	n, s := field(2, 2, 20), field(5, 2, 'x')
	for name, data := range map[string][]byte{
		"a column ID 0":                     join(field(0, 0), n, s),
		"the columns out of order":          join(s, n),
		"a column twice":                    join(n, n, s),
		"a value longer than the bytes":     join(n, field(5, 4, 'x')),
		"no field of a column":              s,
		"NULL in a column without NULL":     join(field(2, 0), s),
		"an INT64 not in its shortest form": join(field(2, 3, 0x80, 0x00), s),
	} {
		if err := DecodeEventColumnsInto(cols, nil, data, make([]types.Value, 2)); err == nil {
			t.Errorf("%s: DecodeEventColumnsInto took %x", name, data)
		}
	}
	if err := DecodeEventColumnsInto(cols, []int{2}, join(n, s), make([]types.Value, 1)); err == nil {
		t.Error("DecodeEventColumnsInto took a projection of a position that the columns do not have")
	}
	if err := DecodeEventColumnsInto(cols, []int{0}, join(n, s), make([]types.Value, 2)); err == nil {
		t.Error("DecodeEventColumnsInto took an output of another size than the projection")
	}
	// A field of a column that the definition no longer has is skipped.
	got := decodeAll(t, cols, join(field(1, 2, 9), n, field(3, 0), field(4, 2, 1), s, field(7, 0)))
	if !types.Identical(got[0], types.Int64Value(10)) || !types.Identical(got[1], types.StringValue("x")) {
		t.Errorf("the columns with the fields of dropped columns around them = %v, want [10 x]", got)
	}
}

// An event of a Stream with no column has no bytes, and decodes to no value.
func TestAnEventWithNoColumnHasNoBytes(t *testing.T) {
	data, err := EncodeEventColumns(nil, nil)
	if err != nil || len(data) != 0 {
		t.Fatalf("EncodeEventColumns of no column = %x, %v, want no bytes", data, err)
	}
	if err := DecodeEventColumnsInto(nil, nil, data, nil); err != nil {
		t.Errorf("DecodeEventColumnsInto of no column: %v", err)
	}
}

// Each output of a position that a projection repeats gets the value of the
// column: the value of its field, or the value that ADD COLUMN gave to the
// events before the column.
func TestAProjectionThatRepeatsAPositionGetsTheValueAtEachOutput(t *testing.T) {
	stored := catalog.Column{ID: 1, Name: "n", Type: int64Type}
	data, err := EncodeEventColumns([]catalog.Column{stored}, []types.Value{types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	added := catalog.Column{ID: 2, Name: "a", Type: nullInt64, HasOriginDefault: true}
	added.OriginDefault = originOf(added, types.Int64Value(7))
	cols := []catalog.Column{stored, added}
	values := []types.Value{types.Int64Value(5), types.Int64Value(7)}
	for _, project := range [][]int{{0, 0}, {1, 1}, {1, 0, 1}, {0, 1, 0, 1}} {
		out := make([]types.Value, len(project))
		if err := DecodeEventColumnsInto(cols, project, data, out); err != nil {
			t.Fatalf("DecodeEventColumnsInto with the projection %v: %v", project, err)
		}
		for i, pos := range project {
			if !types.Identical(out[i], values[pos]) {
				t.Errorf("the projection %v puts %v at %d, want %v", project, out[i], i, values[pos])
			}
		}
	}
}
