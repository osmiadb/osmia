package cells

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type stubSource struct {
	data    map[string][]byte
	lookups int
}

func (s *stubSource) Get(catalog.ReadSource, []byte) ([]byte, bool, error) {
	return nil, false, nil
}
func (s *stubSource) Scan(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (s *stubSource) ScanReverse(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (s *stubSource) Lookup(key []byte) ([]byte, bool, error) {
	s.lookups++
	v, ok := s.data[string(key)]
	return v, ok, nil
}
func (s *stubSource) LookupRange([]byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (s *stubSource) LookupRangeReverse([]byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (s *stubSource) Cursor() (txn.ReadCursor, error)       { return nil, nil }
func (s *stubSource) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (s *stubSource) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	return nil
}
func (s *stubSource) RecordReadKey(catalog.ReadSource, []byte) error { return nil }
func (s *stubSource) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (s *stubSource) RemainingReadRecord() int64 { return 1 << 20 }
func (s *stubSource) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func TestReaderLookupAccountsBytesAndRejectsNilSource(t *testing.T) {
	if _, _, err := New(nil, nil).Lookup([]byte("k")); err == nil {
		t.Fatal("New(nil, nil).Lookup returned nil error, want error")
	}
	src := &stubSource{data: map[string][]byte{"k": []byte("hello")}}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	r := New(source.TransactionalScan(src, src), acct)
	val, found, err := r.Lookup([]byte("k"))
	if err != nil || !found || string(val) != "hello" {
		t.Fatalf("Lookup(k) = (%q, %v, %v), want (hello, true, nil)", val, found, err)
	}
	if src.lookups != 1 || acct.ScannedBytes() != 6 {
		t.Fatalf("lookups=%d scanBytes=%d, want 1 and 6", src.lookups, acct.ScannedBytes())
	}
	_, found, err = r.Lookup([]byte("missing"))
	if err != nil || found {
		t.Fatalf("Lookup(missing) = (%v, %v), want (false, nil)", found, err)
	}
	if acct.ScannedBytes() != 6 {
		t.Fatalf("missing lookup changed scanBytes to %d, want 6", acct.ScannedBytes())
	}
}

func TestReaderDecodeHonorsNeed(t *testing.T) {
	def := catalog.NewTable(1)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("v", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	enc, err := codec.Encode(tbl, []types.Value{types.Int64Value(7), types.StringValue("abc")})
	if err != nil {
		t.Fatal(err)
	}
	kv, err := New(nil, nil).Decode(tbl, enc.Key(), enc.Value(), codec.NewNeed(2).Value(0).Build())
	if err != nil {
		t.Fatal(err)
	}
	if got := kv.Values()[0].AsInt64(); got != 7 {
		t.Fatalf("id = %d, want 7", got)
	}
	if got := account.ValueMemorySize(kv.Values()[1]); got != account.ValueSlotBytes+3 {
		t.Fatalf("ValueMemorySize(v) = %d, want %d", got, account.ValueSlotBytes+3)
	}
}
