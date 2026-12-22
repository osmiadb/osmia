package colproj_test

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// memState is a state in memory: the keys of the KV Store, and the
// watermarks of the tenants of the tables.
type memState struct {
	kv  map[string][]byte
	wms map[ids.ObjectID]*internalv1.ColumnarWatermark
	// fail, when it is not nil, fails each read.
	fail error
}

func newState() *memState {
	return &memState{kv: map[string][]byte{}, wms: map[ids.ObjectID]*internalv1.ColumnarWatermark{}}
}

func (s *memState) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.fail != nil {
		return s.fail
	}
	for _, k := range slices.Sorted(maps.Keys(s.kv)) {
		if k < string(lower) || k >= string(upper) {
			continue
		}
		if err := fn([]byte(k), s.kv[k]); err != nil {
			return err
		}
	}
	return nil
}

func (s *memState) Get(key []byte) ([]byte, bool, error) {
	if s.fail != nil {
		return nil, false, s.fail
	}
	v, ok := s.kv[string(key)]
	return v, ok, nil
}

func (s *memState) ColumnarWatermark(tableID ids.ObjectID, _ keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	if wm := s.wms[tableID]; wm != nil {
		return wm, nil
	}
	return &internalv1.ColumnarWatermark{}, nil
}

// putTable puts the definition of def.
func (s *memState) putTable(t *testing.T, def *catalog.Table) {
	t.Helper()
	value, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	s.kv[string(catalog.DescriptorKey(def.ID))] = value
}

// putRows sets the row ID counter of the global table id to highest, and
// puts the row ID map entry of each of live.
func (s *memState) putRows(t *testing.T, id ids.ObjectID, highest uint64, live ...uint64) {
	t.Helper()
	tn := keyspace.NoTenant()
	key, err := tablekey.RowIdCounterKey(id, tn)
	if err != nil {
		t.Fatal(err)
	}
	value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: highest})
	if err != nil {
		t.Fatal(err)
	}
	s.kv[string(key)] = value
	for _, r := range live {
		key, err := tablekey.RowIdMapKey(id, tn, ids.RowID(r))
		if err != nil {
			t.Fatal(err)
		}
		s.kv[string(key)] = []byte{byte(r)}
	}
}

// table returns a global table id with a primary key of one INT64 column
// and a column of each type that follows, with the IDs in that order.
func table(t *testing.T, id ids.ObjectID, cols ...types.Type) *catalog.Table {
	t.Helper()
	def := catalog.NewTable(id)
	for i, typ := range append([]types.Type{types.Of(types.Int64)}, cols...) {
		if _, err := def.AddColumn(string(rune('a'+i)), typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return def
}

func nullable(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// The projection holds each column whose type has a layout, in increasing
// order of the IDs of the columns, also when the order of the columns in a
// row differs, with the scale of a DECIMAL column. It leaves out the other
// columns.
func TestTheProjectionHoldsTheColumnsWithALayoutInOrderOfTheirIDs(t *testing.T) {
	dec, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	def := table(t, 7, types.Of(types.Bool), types.Of(types.JSON), types.Of(types.Timestamp), types.Of(types.Date), types.Of(types.Interval),
		types.Of(types.Uint64), types.Of(types.Float64), dec, types.Of(types.UUID), types.Of(types.String), types.Of(types.Bytes))
	cols := slices.Clone(def.Columns)
	cols[1], cols[5] = cols[5], cols[1]
	def.Columns = cols
	want := []colpart.Column{
		{ID: 1, Kind: colpart.KindInt64},
		{ID: 2, Kind: colpart.KindBool},
		{ID: 4, Kind: colpart.KindInt64},
		{ID: 5, Kind: colpart.KindInt64},
		{ID: 6, Kind: colpart.KindInt64},
		{ID: 7, Kind: colpart.KindUint64},
		{ID: 8, Kind: colpart.KindFloat64},
		{ID: 9, Kind: colpart.KindDecimal, Scale: 2},
		{ID: 10, Kind: colpart.KindBytes16},
		{ID: 11, Kind: colpart.KindString},
	}
	if got := colproj.New(def).Columns(); !slices.Equal(got, want) {
		t.Errorf("the projection holds %v, want %v", got, want)
	}
}

// Fill gives the value of a row in each column of the projection, with
// TIMESTAMP and INTERVAL in microseconds, DATE in days, and DECIMAL as its
// coefficient at the scale of its column, and the size of the row in the
// working memory of a statement. A row whose Row ID is not the one that the
// row ID map names fails.
func TestFillGivesTheValuesOfARowInTheLayoutsOfTheProjection(t *testing.T) {
	dec, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	def := table(t, 7, types.Of(types.Bool), types.Of(types.Timestamp), types.Of(types.Date), types.Of(types.Interval),
		types.Of(types.Uint64), types.Of(types.Float64), dec, types.Of(types.String), nullable(t, types.Of(types.String)), nullable(t, types.Of(types.JSON)))
	d, err := decimal.Parse("12.5")
	if err != nil {
		t.Fatal(err)
	}
	ts, _ := timeval.TimestampFromMicros(1_700_000_000_000_000)
	date, _ := timeval.DateFromDays(19_000)
	iv, _ := timeval.IntervalFromMicros(-90_000_000)
	row := []types.Value{
		types.Int64Value(-3), types.BoolValue(true), types.TimestampValue(ts), types.DateValue(date), types.IntervalValue(iv),
		types.Uint64Value(1 << 63), types.Float64Value(0.25), types.DecimalValue(d), types.StringValue("text"), types.Null(), types.Null(),
	}
	key, value, err := codec.Prepare(catalog.TableRef{Def: def}).EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	value = codec.PrependRowID(value, 5)
	p := colproj.New(def)
	r := &colpart.Row{RowID: 5, Values: []colpart.Value{{Int64: 99}}}
	if ok, err := p.Fill(r, key, value); !ok || err != nil {
		t.Fatalf("Fill = %t, %v, want true and no error", ok, err)
	}
	hi, lo, _ := d.Unscaled(2)
	want := []colpart.Value{
		{Int64: -3}, {Bool: true}, {Int64: ts.Micros()}, {Int64: 19_000}, {Int64: -90_000_000},
		{Uint64: 1 << 63}, {Float64: 0.25}, {Decimal: colpart.Decimal128{Hi: hi, Lo: lo}}, {String: []byte("text")}, {Null: true},
	}
	if len(r.Values) != len(want) {
		t.Fatalf("Fill gives %d values, want %d", len(r.Values), len(want))
	}
	for i := range want {
		g, w := r.Values[i], want[i]
		if g.Null != w.Null || g.Bool != w.Bool || g.Int64 != w.Int64 || g.Uint64 != w.Uint64 || g.Float64 != w.Float64 || g.Decimal != w.Decimal || string(g.String) != string(w.String) {
			t.Errorf("the value of the column %d is %+v, want %+v", p.Columns()[i].ID, g, w)
		}
	}
	if lo != 1250 || hi != 0 {
		t.Errorf("the coefficient of 12.5 at the scale 2 is %d, %d, want 1250", hi, lo)
	}
	if want := uint32(account.RowMemorySize(len(key)+len(value), row)); r.KVBytes != want {
		t.Errorf("KVBytes = %d, want %d", r.KVBytes, want)
	}
	if ok, err := p.Fill(&colpart.Row{RowID: 6}, key, value); ok || err == nil {
		t.Errorf("Fill of a row with another Row ID = %t, %v, want an error", ok, err)
	}
	if _, err := p.Fill(&colpart.Row{RowID: 5}, key, value[:len(value)/2]); err == nil {
		t.Error("Fill of a row that does not decode succeeded, want an error")
	}
}

// Tables lists the tables that are not SHARED, in the order of their IDs,
// and no other object.
func TestTablesListsTheTablesThatAreNotShared(t *testing.T) {
	s := newState()
	shared := table(t, 3)
	shared.Shared = true
	for _, def := range []*catalog.Table{table(t, 9), shared, table(t, 4)} {
		s.putTable(t, def)
	}
	stream, err := catalog.EncodeDescriptor(catalog.NewStream(5))
	if err != nil {
		t.Fatal(err)
	}
	s.kv[string(catalog.DescriptorKey(5))] = stream
	defs, err := colproj.Tables(s)
	if err != nil {
		t.Fatal(err)
	}
	var got []ids.ObjectID
	for _, d := range defs {
		got = append(got, d.ID)
	}
	if want := []ids.ObjectID{4, 9}; !slices.Equal(got, want) {
		t.Errorf("Tables = %v, want %v", got, want)
	}
	s.kv[string(catalog.DescriptorKey(12))] = []byte{0xff}
	if _, err := colproj.Tables(s); err == nil || !strings.Contains(err.Error(), "object 12") {
		t.Errorf("Tables over corrupt descriptor = %v, want error naming object 12", err)
	}
	// Outer-valid Table with corrupt inner payload must fail IsSharedTableDescriptor / DecodeDescriptor.
	s.kv[string(catalog.DescriptorKey(12))] = []byte{0x12, 0x01, 0xff}
	if _, err := colproj.Tables(s); err == nil || !strings.Contains(err.Error(), "object 12") {
		t.Errorf("Tables over corrupt inner table payload = %v, want error naming object 12", err)
	}
}

// A table is sealable when its live rows after the sealed watermark are
// the threshold or more: a row that the row ID map no longer names is not
// live, a sealed row does not count, and a tenant whose purge left rows in
// a file waits. FirstSealable finds the first sealable table by ID.
func TestASealTakesATableWithThresholdLiveUnsealedRows(t *testing.T) {
	for _, c := range []struct {
		name    string
		highest uint64
		live    []uint64
		wm      *internalv1.ColumnarWatermark
		want    bool
	}{
		{"enough live rows", 4, []uint64{1, 2, 3}, nil, true},
		{"too few live rows", 4, []uint64{1, 3}, nil, false},
		{"too few rows", 2, []uint64{1, 2}, nil, false},
		{"rows below the watermark", 5, []uint64{1, 2, 3, 4, 5}, &internalv1.ColumnarWatermark{SealedRowId: 3}, false},
		{"rows above the watermark", 6, []uint64{1, 4, 5, 6}, &internalv1.ColumnarWatermark{SealedRowId: 3}, true},
		{"a purge in a file", 4, []uint64{1, 2, 3, 4}, &internalv1.ColumnarWatermark{PurgedUpToRowId: 1}, false},
	} {
		s := newState()
		def := table(t, 8)
		s.putTable(t, def)
		s.putRows(t, 8, c.highest, c.live...)
		if c.wm != nil {
			s.wms[8] = c.wm
		}
		tenants, err := colproj.Sealable(s, def, 3)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := len(tenants) > 0; got != c.want {
			t.Errorf("%s: Sealable = %v, want sealable %t", c.name, tenants, c.want)
		}
		if c.want && (len(tenants) != 1 || tenants[0].UpTo != ids.RowID(c.highest)) {
			t.Errorf("%s: Sealable = %v, want the global tenant up to %d", c.name, tenants, c.highest)
		}
		got, found, err := colproj.FirstSealable(s, 3)
		if err != nil || found != c.want || (found && got.ID != 8) {
			t.Errorf("%s: FirstSealable = %v, %t, %v, want found %t", c.name, got, found, err, c.want)
		}
	}
}

// A failed read of the state fails each function, and is not taken for no
// table or no row.
func TestAFailedReadFails(t *testing.T) {
	s := newState()
	def := table(t, 8)
	s.putTable(t, def)
	s.putRows(t, 8, 4, 1, 2, 3, 4)
	s.fail = errors.New("the disk failed")
	if _, err := colproj.Tables(s); !errors.Is(err, s.fail) {
		t.Errorf("Tables = %v, want the error of the read", err)
	}
	if _, _, err := colproj.FirstSealable(s, 1); !errors.Is(err, s.fail) {
		t.Errorf("FirstSealable = %v, want the error of the read", err)
	}
	if _, err := colproj.Sealable(s, def, 1); !errors.Is(err, s.fail) {
		t.Errorf("Sealable = %v, want the error of the read", err)
	}
	if _, _, err := colproj.TableDef(s, 8); !errors.Is(err, s.fail) {
		t.Errorf("TableDef = %v, want the error of the read", err)
	}
}

// TableDef returns the definition of a table, false for an object with no
// descriptor, and fails for the descriptor of another object.
func TestTableDefReadsTheDefinitionOfATable(t *testing.T) {
	s := newState()
	s.putTable(t, table(t, 8))
	stream, err := catalog.EncodeDescriptor(catalog.NewStream(5))
	if err != nil {
		t.Fatal(err)
	}
	s.kv[string(catalog.DescriptorKey(5))] = stream
	if def, found, err := colproj.TableDef(s, 8); err != nil || !found || def.ID != 8 {
		t.Errorf("TableDef(8) = %v, %t, %v, want the table 8", def, found, err)
	}
	if _, found, err := colproj.TableDef(s, 6); err != nil || found {
		t.Errorf("TableDef(6) = %t, %v, want not found", found, err)
	}
	if _, _, err := colproj.TableDef(s, 5); err == nil {
		t.Error("TableDef of a stream succeeded, want an error")
	}
}
