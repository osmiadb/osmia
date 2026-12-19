package access

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func arrayOf(t types.Type) types.Type      { return typestest.Must(types.ArrayOf(t)) }
func mapOf(k, v types.Type) types.Type     { return typestest.Must(types.MapOf(k, v)) }
func decimalOf(p, s int) types.Type        { return typestest.Must(types.DecimalOf(p, s)) }
func structOf(f ...types.Field) types.Type { return typestest.Must(types.StructOf(f)) }

// tableOf returns a table with the ID id and a column of each type of
// columns, named c1, c2, and so on, with the primary key of the columns pk,
// counted from 0.
func tableOf(t testing.TB, id catalog.ObjectID, columns []types.Type, pk ...int) Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for i, typ := range columns {
		if _, err := tbl.AddColumn(fmt.Sprintf("c%d", i+1), typ); err != nil {
			t.Fatalf("AddColumn: %v", err)
		}
	}
	ids := make([]catalog.ColumnID, len(pk))
	for i, p := range pk {
		ids[i] = tbl.Columns[p].ID
	}
	if err := tbl.SetPrimaryKey("pk", ids); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatalf("the table is not valid: %v", err)
	}
	return Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.t"}}
}

// everyType returns a table with a column of each type, and composite types
// in each other.
func everyType(t testing.TB, id catalog.ObjectID) Table {
	t.Helper()
	nullString := typestest.Nullable(types.Of(types.String))
	columns := []types.Type{
		types.Of(types.Int64),
		types.Of(types.Bool), types.Of(types.Uint64), types.Of(types.Float64), decimalOf(12, 2), decimalOf(38, 0), decimalOf(38, 38),
		types.Of(types.String), types.Of(types.Bytes), types.Of(types.UUID), types.Of(types.Timestamp),
		types.Of(types.Date), types.Of(types.Interval), types.Of(types.JSON), typestest.Nullable(types.Of(types.JSON)),
		arrayOf(structOf(types.Field{Name: "x", Type: types.Of(types.Int64)}, types.Field{Name: "y", Type: nullString})),
		mapOf(types.Of(types.String), arrayOf(types.Of(types.Int64))),
		typestest.Nullable(structOf(types.Field{Name: "p", Type: decimalOf(5, 1)}, types.Field{Name: "q", Type: mapOf(types.Of(types.Date), types.Of(types.Bytes))})),
		mapOf(decimalOf(5, 2), structOf(types.Field{Name: "z", Type: typestest.Nullable(arrayOf(types.Of(types.UUID)).NonNull().Elem())})),
	}
	return tableOf(t, id, columns, 0)
}

// A row of a column of each type decodes to its values, and encodes to the
// same bytes again.
func TestARowOfEveryTypeDecodesToItsValues(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 20))
	tbl := everyType(t, 5)
	for range 500 {
		checkRoundTrip(t, tbl, randomRow(r, tbl))
	}
}

// checkRoundTrip checks that the row of tbl decodes to its values from its
// key and its value, and encodes to the same bytes again.
func checkRoundTrip(t *testing.T, tbl Table, row []types.Value) {
	t.Helper()
	key, value, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatalf("EncodeRow: %v", err)
	}
	got, err := tbl.DecodeRow(key, value)
	if err != nil || !slices.EqualFunc(got, row, types.Equal) {
		t.Fatalf("the row of the types %v decodes with %v, or to other values", columnTypes(tbl), err)
	}
	key2, value2, err := tbl.EncodeRow(got)
	if err != nil || !bytes.Equal(key2, key) || !bytes.Equal(value2, value) {
		t.Fatalf("the decoded row of the types %v encodes to other bytes: %v", columnTypes(tbl), err)
	}
}

// columnTypes returns the names of the types of the columns of tbl.
func columnTypes(tbl Table) []string {
	names := make([]string, len(tbl.Def.Columns))
	for i, c := range tbl.Def.Columns {
		names[i] = c.Type.String()
	}
	return names
}

// A row of a column of any type decodes to its values, for types made at
// random up to three levels deep.
func TestARowOfAnyTypeDecodesToItsValues(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 21))
	for i := range 300 {
		tbl := tableOf(t, catalog.ObjectID(5+i), []types.Type{types.Of(types.Int64), typestest.ColumnType(r, 3), typestest.ColumnType(r, 3)}, 0)
		for range 10 {
			checkRoundTrip(t, tbl, randomRow(r, tbl))
		}
	}
}

// The keys of a primary key of each type that a key can hold are in the
// order of types.Compare of their values, alone and after another column,
// and decode to their values.
func TestTheKeysOfEachTypeKeepTheOrderOfCompare(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 22))
	for _, k := range typestest.KeyKinds {
		for range 3 {
			typ := typestest.KeyType(r, k)
			second := typestest.KeyType(r, typestest.KeyKinds[r.IntN(len(typestest.KeyKinds))])
			tbl := tableOf(t, 5, []types.Type{typ, second, typestest.Nullable(types.Of(types.String))}, 0, 1)
			var pks [][]types.Value
			for range 60 {
				pks = append(pks, primaryKey(tbl, randomRow(r, tbl)))
			}
			for _, a := range pks {
				ka, err := tbl.RowKey(a)
				if err != nil {
					t.Fatalf("%s: RowKey: %v", typ, err)
				}
				if got, err := decodedKey(tbl, ka); err != nil || !slices.EqualFunc(got, a, types.Equal) {
					t.Errorf("%s, %s: the key decodes with %v, or to other values", typ, second, err)
				}
				for _, b := range pks {
					kb, err := tbl.RowKey(b)
					if err != nil {
						t.Fatalf("%s: RowKey: %v", typ, err)
					}
					want := types.Compare(a[0], b[0])
					if want == 0 {
						want = types.Compare(a[1], b[1])
					}
					if got := sign(bytes.Compare(ka, kb)); got != want {
						t.Errorf("%s, %s: the keys compare as %d, and the values as %d", typ, second, got, want)
					}
				}
			}
		}
	}
}

// The value of DECIMAL has the same bytes in a key and in a row for each
// precision with the same scale, so a wider precision reads the same bytes.
func TestADecimalHasTheSameBytesForEachPrecision(t *testing.T) {
	d, err := decimal.Parse("-123.45")
	if err != nil {
		t.Fatal(err)
	}
	v := types.DecimalValue(d)
	narrow := tableOf(t, 5, []types.Type{decimalOf(5, 2), decimalOf(5, 2)}, 0)
	wide := tableOf(t, 5, []types.Type{decimalOf(30, 2), decimalOf(30, 2)}, 0)
	k1, v1, err1 := narrow.EncodeRow([]types.Value{v, v})
	k2, v2, err2 := wide.EncodeRow([]types.Value{v, v})
	if err1 != nil || err2 != nil || !bytes.Equal(k1, k2) || !bytes.Equal(v1, v2) {
		t.Fatalf("the row of DECIMAL(5, 2) is %x, %x, %v, and of DECIMAL(30, 2) %x, %x, %v", k1, v1, err1, k2, v2, err2)
	}
	if got, err := wide.DecodeRow(k1, v1); err != nil || !slices.EqualFunc(got, []types.Value{v, v}, types.Equal) {
		t.Errorf("DECIMAL(30, 2) reads the row of DECIMAL(5, 2) with %v", err)
	}
	if _, err := narrow.DecodeRow(mustKey(t, wide, decOf(t, "123456.78")), v1); err == nil {
		t.Error("DECIMAL(5, 2) reads a key of a value that does not fit it")
	}
}

func decOf(t testing.TB, s string) types.Value {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.DecimalValue(d)
}

func mustKey(t testing.TB, tbl Table, pk ...types.Value) []byte {
	t.Helper()
	key, err := tbl.RowKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// A range on a DECIMAL column holds the keys of the values in it and no
// other key, also when its bounds have more digits after the point than the
// column, or more digits before it, and is empty when no value of the
// column can be in it.
func TestARangeOnADecimalHoldsTheKeysOfItsValues(t *testing.T) {
	tbl := tableOf(t, 5, []types.Type{decimalOf(4, 2)}, 0)
	var keys [][]byte
	var vals []decimal.Decimal
	for n := -9999; n <= 9999; n += 37 {
		v := decOf(t, fmt.Sprintf("%d.%02d", n/100, abs(n%100)))
		if n < 0 && n > -100 {
			v = decOf(t, fmt.Sprintf("-0.%02d", -n))
		}
		keys = append(keys, mustKey(t, tbl, v))
		vals = append(vals, v.AsDecimal())
	}
	bounds := []string{"-100000", "-99.995", "-12.345", "-0.001", "0", "0.005", "1.2", "12.344", "12.345", "99.99", "99.991", "99.999", "100", "1e5"}
	for _, b := range bounds {
		if b == "1e5" {
			b = "100000"
		}
		bv := decOf(t, b)
		for _, op := range []string{">", ">=", "<", "<=", "="} {
			var c Column
			switch op {
			case ">", ">=":
				c.Lower = []scanplan.Bound[types.Value]{{Value: bv, Inclusive: op == ">="}}
			case "<", "<=":
				c.Upper = []scanplan.Bound[types.Value]{{Value: bv, Inclusive: op == "<="}}
			default:
				c.Equal = [][]types.Value{{bv}}
			}
			var spans []keyspace.Span
			err := Range{Columns: []Column{c}}.ranges(tbl, statementAccount(t), func(s keyspace.Span) error {
				spans = append(spans, s)
				return nil
			})
			if err != nil {
				t.Fatalf("c1 %s %s: ranges: %v", op, b, err)
			}
			for i, k := range keys {
				cmp := vals[i].Compare(bv.AsDecimal())
				holds := map[string]bool{">": cmp > 0, ">=": cmp >= 0, "<": cmp < 0, "<=": cmp <= 0, "=": cmp == 0}[op]
				in := slices.ContainsFunc(spans, func(s keyspace.Span) bool { return s.Contains(k) })
				if holds != in {
					t.Errorf("c1 %s %s: the ranges %x hold the key of %s: %v, want %v", op, b, spans, vals[i].Format(2), in, holds)
				}
			}
		}
	}
}

func abs(n int) int { return max(n, -n) }

// EncodeRow and Encode refuse a value that does not fit its column: a
// DECIMAL with more digits than its type with VALUE_OUT_OF_RANGE, and NULL
// in a field of a Struct that does not allow NULL with INVALID_VALUE.
func TestEncodeRefusesAValueThatDoesNotFitItsType(t *testing.T) {
	row := structOf(types.Field{Name: "x", Type: types.Of(types.Int64)})
	tbl := tableOf(t, 5, []types.Type{types.Of(types.Int64), decimalOf(4, 2), arrayOf(row)}, 0)
	valid := []types.Value{types.Int64Value(1), decOf(t, "1.5"), types.ArrayValue(nil)}
	if _, err := Encode(tbl, valid); err != nil {
		t.Fatalf("Encode of a valid row: %v", err)
	}
	for _, c := range []struct {
		name string
		pos  int
		v    types.Value
		want reasons.Error
	}{
		{"a DECIMAL with 3 digits after the point", 1, decOf(t, "1.234"), reasons.ValueOutOfRange},
		{"a DECIMAL with 3 digits before the point", 1, decOf(t, "123"), reasons.ValueOutOfRange},
		{"NULL in a field of a Struct", 2, types.ArrayValue([]types.Value{types.StructValue([]types.Value{types.Null()})}), reasons.InvalidValue},
		{"NULL as an element of an Array", 2, types.ArrayValue([]types.Value{types.Null()}), reasons.InvalidValue},
	} {
		values := slices.Clone(valid)
		values[c.pos] = c.v
		_, err := Encode(tbl, values)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.want {
			t.Errorf("Encode of %s: %v, want the reason %v", c.name, err, c.want)
		}
		if _, _, err := tbl.EncodeRow(values); err == nil {
			t.Errorf("EncodeRow of %s: no error", c.name)
		}
	}
}

// A value of a Struct holds each field under its ID. A reader skips the ID
// of a field that its type does not have, which was dropped, and reads NULL
// for a field that the value does not have, which was added. Neither needs
// to write the row again.
func TestAStructReadsItsValueAfterAFieldIsAddedOrDropped(t *testing.T) {
	nullInt := typestest.Nullable(types.Of(types.Int64))
	f := func(name string, id types.FieldID, t types.Type) types.Field {
		return types.Field{Name: name, ID: id, Type: t}
	}
	table := func(typ types.Type, maxField types.FieldID) Table {
		return Table{TableRef: catalog.TableRef{Name: "public.t", Def: &catalog.Table{
			ID: 5,
			ColumnSchema: catalog.ColumnSchema{
				MaxColumnID:     2,
				MaxConstraintID: 1,
				Columns:         []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}, {ID: 2, Name: "s", Type: typ, MaxFieldID: maxField}},
			},
			KeyVersion: catalog.KeyVersion1,
			PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		}}}
	}
	before := table(structOf(f("a", 1, types.Of(types.Int64)), f("b", 2, nullInt)), 2)
	key, value, err := before.EncodeRow([]types.Value{types.Int64Value(1), types.StructValue([]types.Value{types.Int64Value(7), types.Int64Value(8)})})
	if err != nil {
		t.Fatal(err)
	}
	dropped := table(structOf(f("a", 1, types.Of(types.Int64))), 2)
	if got, err := dropped.DecodeRow(key, value); err != nil || got[1].Fields()[0].AsInt64() != 7 || len(got[1].Fields()) != 1 {
		t.Errorf("the row after the drop of b = %v, %v, want the field a of 7", got, err)
	}
	added := table(structOf(f("a", 1, types.Of(types.Int64)), f("b", 2, nullInt), f("c", 3, nullInt)), 3)
	got, err := added.DecodeRow(key, value)
	if err != nil || !types.Equal(got[1], types.StructValue([]types.Value{types.Int64Value(7), types.Int64Value(8), types.Null()})) {
		t.Errorf("the row after the addition of c = %v, %v, want the fields 7, 8, and NULL", got, err)
	}
	again := table(structOf(f("a", 1, types.Of(types.Int64)), f("b", 3, nullInt)), 3)
	got, err = again.DecodeRow(key, value)
	if err != nil || !types.Equal(got[1], types.StructValue([]types.Value{types.Int64Value(7), types.Null()})) {
		t.Errorf("the row after b is dropped and added again = %v, %v, want the fields 7 and NULL", got, err)
	}
}

// withSize returns the payload p with the varint of its size in front.
func withSize(p ...byte) []byte { return append(binary.AppendUvarint(nil, uint64(len(p))), p...) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// The decoding of a row refuses each payload that the encoding does not
// write, for each type, so that each value has one encoding.
func TestDecodeRowRefusesPayloadsThatEncodeRowDoesNotWrite(t *testing.T) {
	nullInt := typestest.Nullable(types.Of(types.Int64))
	row := structOf(types.Field{Name: "x", Type: types.Of(types.Int64)}, types.Field{Name: "y", Type: nullInt})
	cases := []struct {
		name    string
		typ     types.Type
		valid   []byte
		invalid map[string][]byte
	}{
		{"UINT64", types.Of(types.Uint64), []byte{0x7f}, map[string][]byte{
			"not in its shortest form": {0x80, 0x00},
			"with a byte after it":     {0x01, 0x00},
		}},
		{"FLOAT64", types.Of(types.Float64), binary.BigEndian.AppendUint64(nil, math.Float64bits(1.5)), map[string][]byte{
			"NaN":        binary.BigEndian.AppendUint64(nil, math.Float64bits(math.NaN())),
			"-0.0":       binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1))),
			"Infinity":   binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Inf(1))),
			"of 7 bytes": make([]byte, 7),
		}},
		{"DECIMAL(5, 2)", decimalOf(5, 2), []byte{0xff, 0x7f}, map[string][]byte{
			"with a byte of the sign too many": {0xff, 0xff, 0x80},
			"with a zero byte too many":        {0x00, 0x01},
			"of no bytes":                      {},
			"of 17 bytes":                      make([]byte, 17),
			"with more digits than the type":   {0x01, 0x86, 0xa0},
		}},
		{"TIMESTAMP", types.Of(types.Timestamp), binary.AppendVarint(nil, 0), map[string][]byte{
			"before the year 1":   binary.AppendVarint(nil, -62135596800000001),
			"not in its shortest": {0x80, 0x00},
		}},
		{"DATE", types.Of(types.Date), binary.AppendVarint(nil, 0), map[string][]byte{
			"after 9999-12-31": binary.AppendVarint(nil, 2932897),
		}},
		{"INTERVAL", types.Of(types.Interval), binary.AppendVarint(nil, timeval.MaxIntervalMicros), map[string][]byte{
			"after the longest":     binary.AppendVarint(nil, timeval.MaxIntervalMicros+1),
			"before the shortest":   binary.AppendVarint(nil, -timeval.MaxIntervalMicros-1),
			"of the smallest INT64": binary.AppendVarint(nil, math.MinInt64),
		}},
		{"UUID", types.Of(types.UUID), make([]byte, 16), map[string][]byte{
			"of 15 bytes": make([]byte, 15),
		}},
		{"JSON", types.Of(types.JSON), []byte(`{"a":1}`), map[string][]byte{
			"not in its text form": []byte(`{ "a": 1 }`),
			"not JSON":             []byte(`{"a":`),
		}},
		{"Array(INT64)", arrayOf(types.Of(types.Int64)), cat([]byte{2}, withSize(2), withSize(4)), map[string][]byte{
			"with more elements than bytes": {3, 0, 0},
			"with a byte after it":          cat([]byte{1}, withSize(2), []byte{0}),
			"with an element too short":     cat([]byte{1}, []byte{2, 2}),
			"with an empty element":         cat([]byte{1}, withSize()),
		}},
		{"Map(INT64, BOOL)", mapOf(types.Of(types.Int64), types.Of(types.Bool)), cat([]byte{2}, withSize(2), withSize(1), withSize(4), withSize(0)), map[string][]byte{
			"with keys out of order": cat([]byte{2}, withSize(4), withSize(1), withSize(2), withSize(0)),
			"with a key twice":       cat([]byte{2}, withSize(2), withSize(1), withSize(2), withSize(0)),
			"with no value":          cat([]byte{1}, withSize(2)),
		}},
		{"Struct(x INT64, y Nullable(INT64))", row, cat([]byte{1}, withSize(2), []byte{2}, withSize(4)), map[string][]byte{
			"with the field ID 0":                 cat([]byte{0}, withSize(2), []byte{1}, withSize(2)),
			"with a field ID above the highest":   cat([]byte{1}, withSize(2), []byte{3}, withSize(4)),
			"with fields out of order":            cat([]byte{2}, withSize(4), []byte{1}, withSize(2)),
			"with no field x, which is not NULL":  cat([]byte{2}, withSize(4)),
			"with a field that does not end":      cat([]byte{1}, []byte{5, 2}),
			"with a field ID not in its shortest": cat([]byte{0x81, 0x00}, withSize(2)),
		}},
	}
	for _, c := range cases {
		tbl := tableOf(t, 5, []types.Type{types.Of(types.Int64), c.typ}, 0)
		key := mustKey(t, tbl, types.Int64Value(1))
		value := func(payload []byte) []byte { return field(2, uint64(len(payload))+1, payload...) }
		if _, err := tbl.DecodeRow(key, value(c.valid)); err != nil {
			t.Errorf("%s: the valid payload %x does not decode: %v", c.name, c.valid, err)
		}
		for name, p := range c.invalid {
			got, err := tbl.DecodeRow(key, value(p))
			if err == nil {
				t.Errorf("%s %s: DecodeRow of the payload %x = %v, want an error", c.name, name, p, got)
			}
			// The bytes are broken data, so the error has no reason of a
			// request: the server reports it as a defect.
			if e, ok := errors.AsType[*dberr.Error](err); ok {
				t.Errorf("%s %s: DecodeRow fails with the reason %v, want an error without a reason", c.name, name, e.Reason())
			}
		}
	}
}

// A key that holds an INTERVAL outside the range of INTERVAL is broken
// data: its decoding fails with an error without a reason.
func TestDecodeRowRefusesAKeyOfAnIntervalOutsideItsRange(t *testing.T) {
	tbl := tableOf(t, 5, []types.Type{types.Of(types.Interval)}, 0)
	for _, micros := range []int64{timeval.MaxIntervalMicros, -timeval.MaxIntervalMicros, timeval.MaxIntervalMicros + 1, -timeval.MaxIntervalMicros - 1} {
		key, err := tablekey.TableRowKey(5, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(micros)})
		if err != nil {
			t.Fatalf("TableRowKey: %v", err)
		}
		got, err := tbl.DecodeRow(key, nil)
		inRange := micros >= -timeval.MaxIntervalMicros && micros <= timeval.MaxIntervalMicros
		switch {
		case inRange && err != nil:
			t.Errorf("DecodeRow of the key of %d µs: %v, want the row", micros, err)
		case !inRange && err == nil:
			t.Errorf("DecodeRow of the key of %d µs = %v, want an error", micros, got)
		}
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			t.Errorf("DecodeRow of the key of %d µs fails with the reason %v, want an error without a reason", micros, e.Reason())
		}
	}
}

// FuzzDecodeRowOfEveryType decodes the bytes as a key and a value of a row
// of a table with a column of each type. A row that it takes, with its
// row ID, encodes to the same bytes.
func FuzzDecodeRowOfEveryType(f *testing.F) {
	tbl := everyType(f, 5)
	r := rand.New(rand.NewPCG(seed, 23))
	for range 8 {
		// Half of the seeds have the row ID prefix.
		key, value, err := tbl.EncodeRowWithID(randomRow(r, tbl), ids.RowID(r.Uint64N(2)*(r.Uint64()>>1+1)))
		if err != nil {
			f.Fatalf("EncodeRowWithID: %v", err)
		}
		f.Add(key, value)
	}
	f.Fuzz(func(t *testing.T, key, value []byte) {
		row, rowID, err := tbl.DecodeRowWithID(key, value)
		if err != nil {
			return
		}
		gotKey, gotValue, err := tbl.EncodeRowWithID(row, rowID)
		if err != nil || !bytes.Equal(gotKey, key) || !bytes.Equal(gotValue, value) {
			t.Errorf("the row of the key %x and the value %x encodes to %x, %x, %v", key, value, gotKey, gotValue, err)
		}
	})
}

// keyTypes returns a table whose primary key has a column of each type that
// a key can hold.
func keyTypes(t testing.TB, id catalog.ObjectID) Table {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, 24))
	columns := make([]types.Type, len(typestest.KeyKinds))
	pk := make([]int, len(columns))
	for i, k := range typestest.KeyKinds {
		columns[i] = typestest.KeyType(r, k)
		pk[i] = i
	}
	return tableOf(t, id, columns, pk...)
}

// FuzzDecodeRowKey decodes the bytes as the key of a row of a table whose
// primary key has a column of each type that a key can hold. A key that it
// takes is the key of its values.
func FuzzDecodeRowKey(f *testing.F) {
	tbl := keyTypes(f, 5)
	r := rand.New(rand.NewPCG(seed, 25))
	for range 8 {
		f.Add(mustKey(f, tbl, primaryKey(tbl, randomRow(r, tbl))...))
	}
	f.Fuzz(func(t *testing.T, key []byte) {
		pk, err := decodedKey(tbl, key)
		if err != nil {
			return
		}
		if got, err := tbl.RowKey(pk); err != nil || !bytes.Equal(got, key) {
			t.Errorf("the primary key of the key %x has the key %x, %v", key, got, err)
		}
	})
}

// The size of the values of a row of a result of each type is the size of
// its field less the ID of its column, for a DECIMAL whose type has the
// scale of the value, and for a Struct whose field IDs have one byte.
func TestValuesSizeCountsEachType(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 26))
	for range 300 {
		typ := typestest.Type(r, 3)
		v := typestest.Value(r, typ)
		if !sameScale(typ, v) {
			continue
		}
		c := catalog.Column{ID: 300, Type: typ}
		if typed, _, err := typ.GiveFieldIDs(0); err == nil {
			c.Type = typed
		}
		field := appendField(nil, c, v)
		if got, want := ValuesSize([]types.Value{v}), len(field)-2; got != want {
			t.Errorf("ValuesSize of a value of %s = %d, want %d", typ, got, want)
		}
	}
}

// sameScale reports whether each DECIMAL in v has the scale of its type in
// t, so that ValuesSize counts its bytes as the row does.
func sameScale(t types.Type, v types.Value) bool {
	if v.IsNull() {
		return true
	}
	// The other kinds hold no DECIMAL.
	switch t.Kind() {
	case types.Decimal:
		return v.AsDecimal().Scale() == t.Scale()
	case types.Array:
		return !slices.ContainsFunc(v.Elems(), func(e types.Value) bool { return !sameScale(t.Elem(), e) })
	case types.Map:
		for i := range v.Entries() {
			k, e := v.Entry(i)
			if !sameScale(t.Key(), k) || !sameScale(t.Value(), e) {
				return false
			}
		}
	case types.Struct:
		for i, f := range t.Fields() {
			if !sameScale(f.Type, v.Fields()[i]) {
				return false
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval,
		types.JSON, types.Nominal:
	}
	return true
}
