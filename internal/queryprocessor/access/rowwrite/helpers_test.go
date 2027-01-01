package rowwrite

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sort"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const seed = 0x636174616c6f67

func arrayOf(t types.Type) types.Type { return typestest.Must(types.ArrayOf(t)) }
func decimalOf(p, s int) types.Type   { return typestest.Must(types.DecimalOf(p, s)) }
func decOf(t testing.TB, s string) types.Value {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.DecimalValue(d)
}
func identOf(schema, name string) dberr.Ident {
	sv, _ := types.ParseName("schema", schema)
	nv, _ := types.ParseName("object", name)
	return dberr.Qualified(dberr.IdentOf(sv), dberr.IdentOf(nv))
}
func statementAccount(*testing.T) *account.Statement {
	return account.NewRequest(context.Background(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
}
func tenantID(t testing.TB, s string) tenant.Key {
	t.Helper()
	id, err := tenant.Parse(typestest.TenantTypeID, s, "the tenant ID")
	if err != nil {
		t.Fatalf("parse the tenant ID %q: %v", s, err)
	}
	return id
}
func tenanted(t testing.TB, id catalog.ObjectID, kind types.Kind, inKey bool) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "tenant_id", Type: typestest.Tenant(types.Of(kind))}, {Name: "id", Type: int64Type}, {Name: "note", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	pk := []catalog.ColumnID{2}
	if inKey {
		pk = []catalog.ColumnID{1, 2}
	}
	if err := tbl.SetPrimaryKey("_pkey", pk); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatalf("the definition of the table: %v", err)
	}
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.tenanted"}}
}
func composite(t testing.TB, id catalog.ObjectID) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "region", Type: stringType}, {Name: "flag", Type: boolType}, {Name: "n", Type: int64Type}, {Name: "v", Type: nullBoolType}, {Name: "w", Type: nullInt64}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("composite_pk", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.composite"}}
}
func decodeAll(t testing.TB, cols []catalog.Column, data []byte) []types.Value {
	t.Helper()
	out := make([]types.Value, len(cols))
	if err := codec.DecodeEventColumnsInto(cols, nil, data, out); err != nil {
		t.Fatal(err)
	}
	return out
}

type accessTestSnap struct {
	values map[string][]byte
	lsn    logentry.LSN
	taken  time.Time
}

func (*accessTestSnap) Columnar() (txn.ColumnarReader, bool) { return nil, false }
func (s *accessTestSnap) Get(key []byte) ([]byte, bool, error) {
	v, ok := s.values[string(key)]
	return bytes.Clone(v), ok, nil
}
func (s *accessTestSnap) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range slices.Sorted(maps.Keys(s.values)) {
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *accessTestSnap) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	ks := slices.Sorted(maps.Keys(s.values))
	for i := len(ks) - 1; i >= 0; i-- {
		k := ks[i]
		if k < string(lower) || (upper != nil && k >= string(upper)) {
			continue
		}
		if err := fn([]byte(k), bytes.Clone(s.values[k])); err != nil {
			return err
		}
	}
	return nil
}
func (s *accessTestSnap) LSN() logentry.LSN                   { return s.lsn }
func (s *accessTestSnap) Taken() time.Time                    { return s.taken }
func (s *accessTestSnap) Catalog() *catalog.Version           { return catalog.NewVersions().Take(0) }
func (s *accessTestSnap) Check() error                        { return nil }
func (s *accessTestSnap) Cursor() (cursor.RangeCursor, error) { return accessTestCursor{s}, nil }
func (s *accessTestSnap) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("the snapshot of the test holds no event")
}
func (s *accessTestSnap) Close() error { return nil }

type accessTestCursor struct{ s *accessTestSnap }

func (c accessTestCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.Scan(lower, upper, fn)
}
func (c accessTestCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.ScanReverse(lower, upper, fn)
}
func (c accessTestCursor) Close() error { return nil }

type bitmapMemTxn struct {
	memTxn
	counters    map[string]uint64
	readSources []catalog.ReadSource
	puts        map[string]int
	bitmapOps   map[string]int
}

func newBitmapMemTxn() *bitmapMemTxn {
	return &bitmapMemTxn{
		memTxn:    memTxn{keys: map[string][]byte{}},
		counters:  map[string]uint64{},
		puts:      map[string]int{},
		bitmapOps: map[string]int{},
	}
}
func (m *bitmapMemTxn) resetCounters() {
	m.readSources = nil
	m.puts = map[string]int{}
	m.bitmapOps = map[string]int{}
}
func (m *bitmapMemTxn) Put(key, value []byte) error {
	m.puts[string(key)]++
	return m.memTxn.Put(key, value)
}
func (m *bitmapMemTxn) PutRow(key, value []byte, _ txn.Rows) error {
	return m.Put(key, value)
}
func (m *bitmapMemTxn) Wrote(key []byte) bool { return m.puts[string(key)] > 0 }
func (m *bitmapMemTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	m.readSources = append(m.readSources, src)
	return m.memTxn.Get(src, key)
}
func (m *bitmapMemTxn) RecordReadKey(src catalog.ReadSource, _ []byte) error {
	m.readSources = append(m.readSources, src)
	return nil
}
func (m *bitmapMemTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.readSources = append(m.readSources, src)
	return m.memTxn.Scan(src, lower, upper, fn)
}
func (m *bitmapMemTxn) SetBitmapBit(chunkKey []byte, offset uint16) error {
	m.bitmapOps[string(chunkKey)]++
	var ch bitmap.Chunk
	if raw, ok := m.keys[string(chunkKey)]; ok {
		var err error
		if ch, err = bitmap.DecodeChunk(raw); err != nil {
			return err
		}
	}
	ch.Set(offset)
	return m.Put(chunkKey, ch.Encode())
}
func (m *bitmapMemTxn) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	m.bitmapOps[string(chunkKey)]++
	raw, ok := m.keys[string(chunkKey)]
	if !ok {
		return nil
	}
	ch, err := bitmap.DecodeChunk(raw)
	if err != nil {
		return err
	}
	ch.Clear(offset)
	if ch.IsEmpty() {
		delete(m.keys, string(chunkKey))
		return nil
	}
	return m.Put(chunkKey, ch.Encode())
}

var (
	int64Type    = types.Of(types.Int64)
	stringType   = types.Of(types.String)
	boolType     = types.Of(types.Bool)
	nullString   = typestest.Nullable(types.Of(types.String))
	nullInt64    = typestest.Nullable(types.Of(types.Int64))
	nullBoolType = typestest.Nullable(types.Of(types.Bool))
)

type accessTestLeader struct{ counters map[string]uint64 }

func (l *accessTestLeader) NewObjectID() (uint64, error) { return 1, nil }
func (l *accessTestLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, _ uint64, _ logentry.LSN) (uint64, error) {
	cur := l.counters[string(m.Key)]
	if cur >= limit {
		return 0, nil
	}
	cur++
	l.counters[string(m.Key)] = cur
	return cur, nil
}

func (l *accessTestLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	outcome := commitrequest.SimulateCounterTakes(takes, l.counters, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			l.counters[k] = max(l.counters[k], n)
		}
	}
	return outcome, nil
}

type memTxn struct{ keys map[string][]byte }

func (m *memTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	v, ok := m.keys[string(key)]
	return v, ok, nil
}

func (m *memTxn) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := m.keys[string(key)]
	return v, ok, nil
}

func (m *memTxn) RecordReadKey(catalog.ReadSource, []byte) error { return nil }

func (m *memTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range m.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	sort.Strings(in)
	for _, k := range in {
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m *memTxn) Put(key, value []byte) error                { m.keys[string(key)] = value; return nil }
func (m *memTxn) Delete(key []byte) error                    { delete(m.keys, string(key)); return nil }
func (m *memTxn) PutRow(key, value []byte, _ txn.Rows) error { return m.Put(key, value) }
func (m *memTxn) DeleteRow(key []byte, _ txn.Rows) error     { return m.Delete(key) }
func (m *memTxn) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	up, hasUpper := upper.Get()
	for k := range m.keys {
		if k >= string(lower) && (!hasUpper || k < string(up)) {
			delete(m.keys, k)
		}
	}
	return nil
}
func (m *memTxn) SetBitmapBit([]byte, uint16) error              { return nil }
func (m *memTxn) ClearBitmapBit([]byte, uint16) error            { return nil }
func (m *memTxn) Wrote([]byte) bool                              { return false }
func (m *memTxn) Require(_ txn.Precondition)                     {}
func (m *memTxn) Truncated(*catalog.Table, tenant.Key)           {}
func (m *memTxn) HasTruncated(catalog.ObjectID, tenant.Key) bool { return false }

func (m *memTxn) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	key, err := tablekey.RowIdCounterKey(tableID, ten)
	if err != nil {
		return 0, err
	}
	var cur uint64
	if v, ok := m.keys[string(key)]; ok {
		cur, err = codec.DecodeRowIDCounter(v)
		if err != nil {
			return 0, err
		}
	}
	if cur == math.MaxUint64 {
		return 0, dberr.New(reasons.ValueOutOfRange, "the row ID counter gave its highest number")
	}
	cur++
	buf, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: cur})
	if err != nil {
		return 0, err
	}
	m.keys[string(key)] = buf
	return cur, nil
}

func accounts(t testing.TB, id catalog.ObjectID) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(id)
	for _, c := range []catalog.Column{{Name: "id", Type: int64Type}, {Name: "owner", Type: stringType}, {Name: "balance", Type: int64Type}, {Name: "active", Type: boolType}, {Name: "note", Type: nullString}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	if err := tbl.SetPrimaryKey("accounts_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatalf("SetPrimaryKey: %v", err)
	}
	return codec.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.accounts"}}
}

func encodedDefinition(t *testing.T, d catalog.Descriptor) []byte {
	t.Helper()
	v, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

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
