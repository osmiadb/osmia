package codec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestARowDecodesToTheValuesThatWereEncoded(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 1))
	for _, tbl := range []Table{accounts(t, 5), composite(t, 0x1234), gaps(math.MaxUint64), Prepare(accounts(t, 5).TableRef), Prepare(composite(t, 0x1234).TableRef), Prepare(gaps(math.MaxUint64).TableRef)} {
		for range 500 {
			row := randomRow(r, tbl)
			key, value, err := tbl.EncodeRow(row)
			if err != nil {
				t.Fatalf("table %d: EncodeRow: %v", tbl.Def.ID, err)
			}
			if !catalog.RowSpan(tbl.Def.ID).Contains(key) {
				t.Errorf("table %d: the key %x is not in the span of the rows of the table", tbl.Def.ID, key)
			}
			got, err := decodeRowAll(tbl, key, value)
			if err != nil || !slices.EqualFunc(got, row, types.Equal) {
				t.Errorf("table %d: DecodeRow(EncodeRow(%#v)) = %#v, %v", tbl.Def.ID, row, got, err)
			}
			pk, err := decodedKey(tbl, key)
			if err != nil || !slices.EqualFunc(pk, primaryKey(tbl, row), types.Equal) {
				t.Errorf("table %d: DecodeRowKey of the row %#v = %#v, %v", tbl.Def.ID, row, pk, err)
			}
			if again, err := tbl.RowKey(pk); err != nil || !bytes.Equal(again, key) {
				t.Errorf("table %d: RowKey of the primary key of the row %#v = %x, %v, want %x", tbl.Def.ID, row, again, err, key)
			}
		}
	}
}

func TestTheValueOfARowHoldsNoColumnOfThePrimaryKey(t *testing.T) {
	tbl := accounts(t, 5)
	row := []types.Value{types.Int64Value(1), types.StringValue("o"), types.Int64Value(10), types.BoolValue(true), types.Null()}
	_, value, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatalf("EncodeRow: %v", err)
	}
	// The fields of the columns 2 to 5: the ID, the header, and the bytes of
	// the value.
	want := []byte{2, 2, 'o', 3, 2, 20, 4, 2, 1, 5, 0}
	if !bytes.Equal(value, want) {
		t.Errorf("the value of the row is %x, want %x", value, want)
	}
	row[0] = types.Int64Value(2)
	if _, other, err := tbl.EncodeRow(row); err != nil || !bytes.Equal(other, value) {
		t.Errorf("the value of the row with another primary key is %x, %v, want %x", other, err, value)
	}
}

func TestTheKeysOfTheRowsKeepTheOrderOfThePrimaryKey(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 2))
	tbl := composite(t, 5)
	var pks [][]types.Value
	for range 300 {
		pks = append(pks, primaryKey(tbl, randomRow(r, tbl)))
	}
	for _, a := range pks {
		ka, err := tbl.RowKey(a)
		if err != nil {
			t.Fatalf("RowKey: %v", err)
		}
		for _, b := range pks {
			kb, err := tbl.RowKey(b)
			if err != nil {
				t.Fatalf("RowKey: %v", err)
			}
			want := 0
			for i := range a {
				if want = types.Compare(a[i], b[i]); want != 0 {
					break
				}
			}
			if got := sign(bytes.Compare(ka, kb)); got != want {
				t.Errorf("the keys of the primary keys %#v and %#v compare as %d, and the values as %d", a, b, got, want)
			}
		}
	}
}

func TestTheSpanOfTheFirstValuesOfAPrimaryKeyHoldsTheRowsThatBeginWithThem(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 3))
	tbl := composite(t, 5)
	var pks [][]types.Value
	for range 200 {
		pks = append(pks, primaryKey(tbl, randomRow(r, tbl)))
	}
	for _, p := range pks {
		for n := range len(p) + 1 {
			s, err := tbl.KeySpan(p[:n])
			if err != nil {
				t.Fatalf("keySpan: %v", err)
			}
			for _, k := range pks {
				key, err := tbl.RowKey(k)
				if err != nil {
					t.Fatalf("RowKey: %v", err)
				}
				if got, want := s.Contains(key), slices.EqualFunc(k[:n], p[:n], types.Equal); got != want {
					t.Errorf("the span of the values %#v holds the primary key %#v: %v, want %v", p[:n], k, got, want)
				}
			}
		}
	}
	if all, err := tbl.KeySpan(nil); err != nil || !bytes.Equal(all.Start, catalog.RowSpan(5).Start) || !bytes.Equal(all.End, catalog.RowSpan(5).End) {
		t.Errorf("keySpan(nil) = [%x, %x), %v, want the span of the rows [%x, %x)", all.Start, all.End, err, catalog.RowSpan(5).Start, catalog.RowSpan(5).End)
	}
}

func TestDecodeRowSkipsTheValueOfADroppedColumn(t *testing.T) {
	for _, dropped := range []string{"owner", "note"} {
		before := accounts(t, 5)
		row := []types.Value{types.Int64Value(1), types.StringValue("o"), types.Int64Value(-3), types.BoolValue(false), types.StringValue("n")}
		key, value, err := before.EncodeRow(row)
		if err != nil {
			t.Fatalf("EncodeRow: %v", err)
		}
		after := accounts(t, 5)
		pos, _ := after.Def.ColumnIndexByName(dropped)
		after.Def.Columns = slices.Delete(after.Def.Columns, int(pos), int(pos)+1)
		got, err := decodeRowAll(after, key, value)
		if want := slices.Delete(slices.Clone(row), int(pos), int(pos)+1); err != nil || !slices.EqualFunc(got, want, types.Equal) {
			t.Errorf("after the drop of the column %s: DecodeRow = %#v, %v, want %#v", dropped, got, err, want)
		}
	}
}

func TestEncodeRowRefusesAValueThatDoesNotFitItsColumn(t *testing.T) {
	tbl := accounts(t, 5)
	valid := []types.Value{types.Int64Value(1), types.StringValue("o"), types.Int64Value(10), types.BoolValue(true), types.Null()}
	for name, change := range map[string]func([]types.Value) []types.Value{
		"one value too few":                    func(row []types.Value) []types.Value { return row[:4] },
		"one value too many":                   func(row []types.Value) []types.Value { return append(row, types.Null()) },
		"NULL in the primary key":              func(row []types.Value) []types.Value { row[0] = types.Null(); return row },
		"a STRING value in the primary key":    func(row []types.Value) []types.Value { row[0] = types.StringValue("1"); return row },
		"NULL in a column that does not allow": func(row []types.Value) []types.Value { row[1] = types.Null(); return row },
		"an INT64 value in a STRING column":    func(row []types.Value) []types.Value { row[1] = types.Int64Value(1); return row },
		"a BOOL value in an INT64 column":      func(row []types.Value) []types.Value { row[2] = types.BoolValue(true); return row },
		"a STRING that is not UTF-8":           func(row []types.Value) []types.Value { row[4] = types.StringValue("\xff"); return row },
	} {
		row := change(slices.Clone(valid))
		if key, value, err := tbl.EncodeRow(row); err == nil {
			t.Errorf("%s: EncodeRow = %x, %x, want an error", name, key, value)
		}
	}
	c := composite(t, 6)
	for name, pk := range map[string][]types.Value{
		"no value":                   nil,
		"one value too few":          {types.StringValue("a"), types.BoolValue(true)},
		"a STRING that is not UTF-8": {types.StringValue("\xc3"), types.BoolValue(true), types.Int64Value(1)},
		"values out of order":        {types.BoolValue(true), types.StringValue("a"), types.Int64Value(1)},
	} {
		if key, err := c.RowKey(pk); err == nil {
			t.Errorf("RowKey with %s = %x, want an error", name, key)
		}
	}
	tooMany := []types.Value{types.StringValue("a"), types.BoolValue(true), types.Int64Value(1), types.Int64Value(1)}
	if s, err := c.KeySpan(tooMany); err == nil {
		t.Errorf("keySpan with more values than the primary key = [%x, %x), want an error", s.Start, s.End)
	}
}

// field returns the field of a value of a row with the column ID id, the
// header, and the bytes of the value.
func field(id, header uint64, payload ...byte) []byte {
	return append(binary.AppendUvarint(binary.AppendUvarint(nil, id), header), payload...)
}

func TestDecodeRowRefusesBytesThatEncodeRowDoesNotWrite(t *testing.T) {
	tbl := accounts(t, 5)
	key, err := tbl.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatalf("RowKey: %v", err)
	}
	owner, balance, active, note := field(2, 2, 'o'), field(3, 2, 20), field(4, 2, 1), field(5, 0)
	join := func(fields ...[]byte) []byte { return bytes.Join(fields, nil) }
	if _, err := decodeRowAll(tbl, key, join(owner, balance, active, note)); err != nil {
		t.Fatalf("DecodeRow of the valid value: %v", err)
	}
	for name, value := range map[string][]byte{
		"a field with the column ID 0":              join(field(0, 0), owner, balance, active, note),
		"a field above the highest column ID":       join(owner, balance, active, note, field(6, 0)),
		"fields out of the order of their IDs":      join(balance, owner, active, note),
		"two fields of one column":                  join(owner, owner, balance, active, note),
		"a column ID not in its shortest form":      join([]byte{0x82, 0x00, 2, 'o'}, balance, active, note),
		"a header not in its shortest form":         join([]byte{2, 0x82, 0x00, 'o'}, balance, active, note),
		"a column ID that does not end":             join(owner, balance, active, note, []byte{0x86}),
		"a header that does not end":                join(owner, balance, active, []byte{5, 0x80}),
		"a value longer than the rest of the bytes": join(owner, balance, active, field(5, 3, 'n')),
		"a field of the column of the primary key":  join(field(1, 2, 2), owner, balance, active, note),
		"NULL in a column that does not allow NULL": join(field(2, 0), balance, active, note),
		"an INT64 value not in its shortest form":   join(owner, field(3, 3, 0x80, 0x00), active, note),
		"an INT64 value with a byte after it":       join(owner, field(3, 3, 20, 0), active, note),
		"an INT64 value that does not end":          join(owner, field(3, 2, 0x80), active, note),
		"an INT64 value of no bytes":                join(owner, field(3, 1), active, note),
		"a BOOL value of 02":                        join(owner, balance, field(4, 2, 2), note),
		"a BOOL value of two bytes":                 join(owner, balance, field(4, 3, 1, 0), note),
		"a STRING value that is not UTF-8":          join(field(2, 2, 0xff), balance, active, note),
		"no field of a column":                      join(owner, balance, note),
		"no field of the last column":               join(owner, balance, active),
		"no field of any column":                    nil,
	} {
		if got, err := decodeRowAll(tbl, key, value); err == nil {
			t.Errorf("%s: DecodeRow of %x = %#v, want an error", name, value, got)
		}
	}

	c := composite(t, 6)
	cKey, err := c.RowKey([]types.Value{types.StringValue("a"), types.BoolValue(true), types.Int64Value(1)})
	if err != nil {
		t.Fatalf("RowKey: %v", err)
	}
	cValue := join(field(4, 0), field(5, 0))
	prefix := catalog.RowSpan(6).Start
	// rawKey returns the key of a row of the table 6 with the values, which
	// need not fit the columns of the primary key.
	rawKey := func(values ...tablekey.Value) []byte {
		key, err := tablekey.TableRowKey(6, keyspace.NoTenant(), values)
		if err != nil {
			t.Fatalf("TableRowKey: %v", err)
		}
		return key
	}
	a, aTrue := rawKey(tablekey.String("a")), rawKey(tablekey.String("a"), tablekey.Bool(true))
	one := rawKey(tablekey.String("a"), tablekey.Bool(true), tablekey.Int64(1))[len(aTrue):]
	for name, k := range map[string][]byte{
		"a key of another kind":                   catalog.DescriptorKey(6),
		"a key of another table":                  append(catalog.RowSpan(7).Start, cKey[len(prefix):]...),
		"a key with a byte after the primary key": append(slices.Clone(cKey), 0),
		"a key that ends in the primary key":      cKey[:len(cKey)-1],
		"a key with no primary key":               prefix,
		"a key whose STRING is not UTF-8":         rawKey(tablekey.String("\xff"), tablekey.Bool(true), tablekey.Int64(1)),
		"a key with a BOOL value of 02":           append(append(slices.Clone(a), 2), one...),
	} {
		if got, err := decodeRowAll(c, k, cValue); err == nil {
			t.Errorf("%s: DecodeRow of the key %x = %#v, want an error", name, k, got)
		}
		if got, err := decodedKey(c, k); err == nil {
			t.Errorf("%s: the decode of the key %x = %#v, want an error", name, k, got)
		}
	}
}

type fuzzCellMap map[string][]byte

func (m fuzzCellMap) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := m[string(key)]
	return v, ok, nil
}

// FuzzDecodeRow decodes the bytes as a key and a value of a row of a table
// whose columns have every column ID up to the highest, including external
// cell marks backed by a Lookup map. A row that it takes, with its row ID,
// encodes to the same bytes when stored inline.
func FuzzDecodeRow(f *testing.F) {
	tbl := accounts(f, 5)
	r := rand.New(rand.NewPCG(seed, 4))
	for range 8 {
		// Half of the seeds have the row ID prefix.
		key, value, err := tbl.encodeRowWithID(randomRow(r, tbl), ids.RowID(r.Uint64N(2)*(r.Uint64()>>1+1)))
		if err != nil {
			f.Fatalf("encodeRowWithID: %v", err)
		}
		f.Add(key, value, []byte(nil))
	}
	// Seed with an external cell mark on column 2 (STRING).
	bigRow := []types.Value{types.Int64Value(42), types.StringValue(string(bytes.Repeat([]byte("a"), 80))), types.Int64Value(9), types.BoolValue(true), types.Null()}
	bigKey, bigVal, err := tbl.encodeRowWithID(bigRow, 7)
	if err != nil {
		f.Fatalf("encodeRowWithID: %v", err)
	}
	stBig, err := tbl.DecodeStored(bigKey, bigVal)
	if err != nil {
		f.Fatalf("DecodeStored: %v", err)
	}
	_ = stBig
	payload := append(binary.AppendUvarint(nil, 81), bytes.Repeat([]byte("a"), 80)...)
	m := rowvalue.Mark{EncodedLength: uint64(len(payload)), MemorySize: uint64(types.ValueSlotBytes + len(payload)), SHA256: sha256.Sum256(payload), HasPrefix: true}
	copy(m.StringPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])
	markVal := rowvalue.AppendRowIDPrefix(nil, 7)
	markVal = rowvalue.EncodeMarkField(markVal, 2, m)
	markVal = appendField(markVal, tbl.Def.Columns[2], bigRow[2])
	markVal = appendField(markVal, tbl.Def.Columns[3], bigRow[3])
	markVal = appendField(markVal, tbl.Def.Columns[4], bigRow[4])
	f.Add(bigKey, markVal, payload)

	f.Fuzz(func(t *testing.T, key, value, cellPayload []byte) {
		st, err := tbl.DecodeStored(key, value)
		if err != nil {
			return
		}
		var look Lookup
		if len(st.Marks()) > 0 && len(cellPayload) > 0 {
			entries := map[string][]byte{}
			for _, cm := range st.Marks() {
				if ck, kerr := rowvalue.CellKey(key, uint32(cm.ColumnID)); kerr == nil {
					entries[string(ck)] = cellPayload
				}
			}
			look = fuzzCellMap(entries)
		}
		kv, err := st.Row(look, Every())
		if err != nil {
			return
		}
		row, rowID := kv.Values(), kv.RowID()
		gotKey, gotValue, err := tbl.encodeRowWithID(row, rowID)
		if err != nil || !bytes.Equal(gotKey, key) {
			t.Errorf("the row %#v of the key %x and the value %x encodes key %x, %v", row, key, value, gotKey, err)
			return
		}
		if len(st.Marks()) == 0 && !bytes.Equal(gotValue, value) {
			t.Errorf("the row %#v of the key %x and the value %x encodes to %x, %x, %v", row, key, value, gotKey, gotValue, err)
		}
		if len(st.Marks()) > 0 {
			if gotCount, inlineLen := rowvalue.CountedValueSize(value), int64(len(gotValue)); gotCount != inlineLen {
				// Only check when marks match the decoded payload length (always true here).
				t.Errorf("marked row CountedValueSize = %d, inline len = %d", gotCount, inlineLen)
			}
		}
	})
}

func decodeRowAll(tbl Table, key, value []byte) ([]types.Value, error) {
	st, err := tbl.DecodeStored(key, value)
	if err != nil {
		return nil, err
	}
	kv, err := st.Row(nil, Every())
	if err != nil {
		return nil, err
	}
	return kv.Values(), nil
}

// The size of the values of a row of a result is the size of the fields
// that the value of a row of a table stores for them, less the IDs of
// their columns.
func TestValuesSizeIsTheSizeOfTheFieldsWithoutTheirColumnIDs(t *testing.T) {
	values := []types.Value{
		types.Null(), types.Int64Value(0), types.Int64Value(-1), types.Int64Value(math.MaxInt64), types.Int64Value(math.MinInt64),
		types.StringValue(""), types.StringValue("x"), types.StringValue(string(make([]byte, 300))),
		types.BoolValue(true), types.BoolValue(false),
	}
	for _, v := range values {
		kind := v.Kind()
		if v.IsNull() {
			kind = types.Int64
		}
		c := catalog.Column{ID: 300, Type: typestest.Nullable(types.Of(kind))}
		field := appendField(nil, c, v)
		id := len(binary.AppendUvarint(nil, uint64(c.ID)))
		if got, want := ValuesSize([]types.Value{v}), len(field)-id; got != want {
			t.Errorf("ValuesSize(%v) = %d, want %d", v, got, want)
		}
	}
	if got, want := ValuesSize(values[:3]), ValuesSize(values[:1])+ValuesSize(values[1:2])+ValuesSize(values[2:3]); got != want {
		t.Errorf("ValuesSize of three values = %d, want the sum %d", got, want)
	}
}

// bytesSize gives the size of a STRING or a BYTES value of n bytes as
// ValuesSize counts it, also where the varint of the size takes one more
// byte.
func TestBytesSizeIsTheSizeOfAStringOrBytesValue(t *testing.T) {
	for _, n := range []int{0, 1, 126, 127, 128, 16382, 16383, 16384, 2097150, 2097151, 2097152} {
		s := string(make([]byte, n))
		for _, v := range []types.Value{types.StringValue(s), types.BytesValue(s)} {
			if got, want := bytesSize(n), ValuesSize([]types.Value{v}); got != want {
				t.Errorf("bytesSize(%d) = %d, want %d for %s", n, got, want, v.Kind())
			}
		}
	}
}

func TestPrepareAndDecodeReturnInvalidSchemaErrorDirectly(t *testing.T) {
	def := accounts(t, 5).Def.Clone()
	def.PrimaryKey.Columns = []catalog.ColumnID{999}
	tbl := Prepare(catalog.TableRef{Def: def})
	if _, err := tbl.DecodeStored(nil, nil); err == nil {
		t.Fatal("DecodeStored with missing primary key column succeeded, want error")
	}
	def2 := accounts(t, 5).Def.Clone()
	def2.TenantColumn = 999
	def2.TenantType = 1
	tbl2 := Prepare(catalog.TableRef{Def: def2})
	if _, err := tbl2.DecodeStored(nil, nil); err == nil {
		t.Fatal("DecodeStored with missing tenant column succeeded, want error")
	}
}

func TestEncodeWideTableUsesPrecomputedWriteTypes(t *testing.T) {
	def := catalog.NewTable(77)
	vals := make([]types.Value, catalog.ColumnsMax)
	for i := range catalog.ColumnsMax {
		name := fmt.Sprintf("c%d", i)
		colType := typestest.Nullable(types.Of(types.String))
		if i == 0 {
			colType = types.Of(types.String)
		}
		if _, err := def.AddColumn(name, colType); err != nil {
			t.Fatal(err)
		}
		vals[i] = types.StringValue("ok")
	}
	if err := def.SetPrimaryKey("_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	ref := catalog.TableRef{Def: def, Name: "public.wide"}
	plain := Prepare(ref)
	if len(preparedTypes(plain)) != 0 {
		t.Fatalf("plain Prepare populated writeTypes len=%d, want 0", len(preparedTypes(plain)))
	}
	allocsPlain := testing.AllocsPerRun(50, func() {
		if _, err := Encode(plain, vals); err != nil {
			t.Fatal(err)
		}
	})

	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000077")
	if err != nil {
		t.Fatal(err)
	}
	withNotNull, err := catalog.BeginOnlineDDL(def, jid, catalog.StartSetNotNull{Column: 2})
	if err != nil {
		t.Fatal(err)
	}
	preparedNN := Prepare(catalog.TableRef{Def: withNotNull, Name: "public.wide"})
	if len(preparedTypes(preparedNN)) != len(withNotNull.Columns) {
		t.Fatalf("pending NOT NULL Prepare writeTypes len=%d, want %d", len(preparedTypes(preparedNN)), len(withNotNull.Columns))
	}
	allocsNN := testing.AllocsPerRun(50, func() {
		if _, err := Encode(preparedNN, vals); err != nil {
			t.Fatal(err)
		}
	})
	// O(1) constant overhead on a 1000-column table; a per-column scan adds
	// O(ColumnsMax) allocations (~1000). Allow a small constant slack for
	// race-detector/runtime noise across repeated stress passes.
	const maxExtraAllocs = 10
	if allocsNN > allocsPlain+maxExtraAllocs {
		t.Fatalf("allocs/Encode plain=%v pendingNotNull=%v, want <= %v (zero per-column scan allocs)", allocsPlain, allocsNN, allocsPlain+maxExtraAllocs)
	}

	withPending, err := catalog.BeginOnlineDDL(def, jid, catalog.StartSetColumnTenantType{
		Column: 2, TenantTypeID: 90, Schema: "public", Name: "org_id", NullChange: catalog.TenantNullForbid,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared := Prepare(catalog.TableRef{Def: withPending, Name: "public.wide"})
	if len(preparedTypes(prepared)) != len(withPending.Columns) {
		t.Fatalf("pending Prepare writeTypes len=%d, want %d", len(preparedTypes(prepared)), len(withPending.Columns))
	}
	allocsPending := testing.AllocsPerRun(50, func() {
		if _, err := Encode(prepared, vals); err != nil {
			t.Fatal(err)
		}
	})
	// CheckTenantValue allocates a constant 3 objects for the single altered
	// column's error context; per-column scans across the 1000 columns add 0.
	if allocsPending > allocsPlain+maxExtraAllocs {
		t.Fatalf("allocs/Encode plain=%v pending=%v, want <= %v (zero per-column scan allocs)", allocsPlain, allocsPending, allocsPlain+maxExtraAllocs)
	}

	// Verify both prepared and unprepared tables enforce NOT_NULL and tenant type rules identically.
	unprepared := Table{TableRef: catalog.TableRef{Def: withPending, Name: "public.wide"}}
	badNull := slices.Clone(vals)
	badNull[1] = types.Null()
	if _, err := Encode(prepared, badNull); err == nil {
		t.Fatal("prepared Encode accepted NULL under TenantNullForbid")
	}
	if _, err := Encode(unprepared, badNull); err == nil {
		t.Fatal("unprepared Encode accepted NULL under TenantNullForbid")
	}
	badTenant := slices.Clone(vals)
	badTenant[1] = types.StringValue("bad space")
	if _, err := Encode(prepared, badTenant); err == nil {
		t.Fatal("prepared Encode accepted invalid tenant string")
	}
	if _, err := Encode(unprepared, badTenant); err == nil {
		t.Fatal("unprepared Encode accepted invalid tenant string")
	}
}

func preparedTypes(t Table) []types.Type {
	p, _ := t.prepared.Get()
	return p.types
}

// A prepared Table that gets another definition checks writes against that
// definition.
func TestEncodeAfterTheDefinitionChangesChecksTheNewWriteTypes(t *testing.T) {
	def := catalog.NewTable(78)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("ns", typestest.Nullable(types.Of(types.String))); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000078")
	if err != nil {
		t.Fatal(err)
	}
	pending, err := catalog.BeginOnlineDDL(def, jid, catalog.StartSetNotNull{Column: 2})
	if err != nil {
		t.Fatal(err)
	}
	row := []types.Value{types.Int64Value(1), types.Null()}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	if _, err := Encode(tbl, row); err != nil {
		t.Fatalf("Encode of NULL before SET NOT NULL = %v, want nil", err)
	}
	tbl.Def = pending
	if _, err := Encode(tbl, row); err == nil {
		t.Fatal("Encode of NULL under pending SET NOT NULL succeeded, want NOT_NULL_VIOLATION")
	}
}
