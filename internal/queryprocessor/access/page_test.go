package access

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type pageMemTxn struct {
	memTxn
	recordedRanges [][2][]byte
	recordedKeys   [][]byte
	getCount       int
	lookupCount    int
}

func (*pageMemTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*pageMemTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func newPageMemTxn() *pageMemTxn {
	return &pageMemTxn{memTxn: memTxn{keys: map[string][]byte{}}}
}

func (m *pageMemTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	m.getCount++
	m.recordedKeys = append(m.recordedKeys, bytes.Clone(key))
	return m.memTxn.Get(src, key)
}

func (m *pageMemTxn) Lookup(key []byte) ([]byte, bool, error) {
	m.lookupCount++
	return m.memTxn.Lookup(key)
}

func (m *pageMemTxn) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	m.recordedRanges = append(m.recordedRanges, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return m.LookupRangeReverse(lower, upper, fn)
}

func (m *pageMemTxn) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	m.recordedRanges = append(m.recordedRanges, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return nil
}

func (m *pageMemTxn) RecordReadKey(_ catalog.ReadSource, key []byte) error {
	m.recordedKeys = append(m.recordedKeys, bytes.Clone(key))
	return nil
}

func pageTestTable(t *testing.T) codec.Table {
	t.Helper()
	def := catalog.NewTable(42)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("pad", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("_k_key", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
}

func TestScanReversePrimaryAndUnique(t *testing.T) {
	tx := newPageMemTxn()
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	tbl := pageTestTable(t)

	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(20), types.StringValue("a")},
		{types.Int64Value(2), types.Int64Value(10), types.StringValue("b")},
		{types.Int64Value(3), types.Int64Value(25), types.StringValue("c")},
		{types.Int64Value(4), types.Int64Value(30), types.StringValue("d")},
	} {
		row, err := codec.Encode(tbl, r)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}

	var pkIDs []int64
	if err := ScanReverse(source.TransactionalScan(tx, tx), acct, tbl, Range{}, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
		pkIDs = append(pkIDs, row.Values[0].AsInt64())
		return true, nil
	}); err != nil {
		t.Fatalf("ScanReverse PK: %v", err)
	}
	if !slices.Equal(pkIDs, []int64{4, 3, 2, 1}) {
		t.Fatalf("ScanReverse PK = %v, want [4 3 2 1]", pkIDs)
	}

	var uniqIDs []int64
	uniqKey := catalog.UniqueKey(tbl.Def.Uniques[0].ID)
	if err := ScanReverse(source.TransactionalScan(tx, tx), acct, tbl, Range{Key: uniqKey}, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
		uniqIDs = append(uniqIDs, row.Values[0].AsInt64())
		return true, nil
	}); err != nil {
		t.Fatalf("ScanReverse Unique: %v", err)
	}
	if !slices.Equal(uniqIDs, []int64{4, 3, 1, 2}) {
		t.Fatalf("ScanReverse Unique = %v, want [4 3 1 2]", uniqIDs)
	}
}

func TestScanPageCutoffLookaheadAndOCCBounds(t *testing.T) {
	tx := newPageMemTxn()
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	tbl := pageTestTable(t)

	for i := int64(1); i <= 5; i++ {
		row, err := codec.Encode(tbl, []types.Value{types.Int64Value(i), types.Int64Value(i * 10), types.StringValue(strings.Repeat("x", 200))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &tbl, "VALUES", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Single first entry exceeding ScanLimit is read unconditionally.
	tx.recordedRanges = nil
	tx.recordedKeys = nil
	tx.lookupCount = 0
	var got []int64
	res, err := ScanPage(source.TransactionalScan(tx, tx), acct, tbl, Range{}, codec.Every(), nil, PageScanOptions{ScanLimit: mustBytesLimit(t, 50)}, func(row codec.Row, _ int) (PageAction, error) {
		got = append(got, row.Values[0].AsInt64())
		return PageContinue, nil
	})
	if err != nil {
		t.Fatalf("ScanPage unconditional first entry: %v", err)
	}
	if !slices.Equal(got, []int64{1}) || !res.HasMore || !res.CutOff {
		t.Fatalf("got=%v res=%+v, want [1] HasMore=true CutOff=true", got, res)
	}
	if res.LastScannedRow[0].AsInt64() != 1 {
		t.Fatalf("LastScannedRow id = %d, want 1", res.LastScannedRow[0].AsInt64())
	}

	// 2. Lookahead on unique constraint does NOT fetch the lookahead base row and
	// is excluded from ScanLimit, while extending the OCC range to the lookahead key.
	tx.recordedRanges = nil
	tx.recordedKeys = nil
	tx.lookupCount = 0
	uniqKey := catalog.UniqueKey(tbl.Def.Uniques[0].ID)
	got = nil
	res, err = ScanPage(source.TransactionalScan(tx, tx), acct, tbl, Range{Key: uniqKey}, codec.Every(), nil, PageScanOptions{ScanLimit: mustBytesLimit(t, 50)}, func(row codec.Row, _ int) (PageAction, error) {
		got = append(got, row.Values[0].AsInt64())
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatalf("ScanPage unique lookahead: %v", err)
	}
	if !slices.Equal(got, []int64{1}) || !res.HasMore || res.CutOff {
		t.Fatalf("unique lookahead got=%v res=%+v, want [1] HasMore=true CutOff=false", got, res)
	}
	if tx.lookupCount != 1 || len(tx.recordedKeys) != 1 {
		t.Fatalf("unique lookahead fetched %d base rows and recorded %d point reads, want 1 and 1", tx.lookupCount, len(tx.recordedKeys))
	}
	if len(tx.recordedRanges) != 1 {
		t.Fatalf("recordedRanges = %d, want 1", len(tx.recordedRanges))
	}
	// Verify key 2 (lookahead) is inside recorded range and key 3 is outside.
	e, err := tbl.EntryKeysOf(uniqKey)
	if err != nil {
		t.Fatal(err)
	}
	entryKeyFor := func(id int64) []byte {
		k, err := boundarySpan(tbl, uniqKey, &PageBoundary{
			ColValues: []types.Value{types.Int64Value(id), types.Int64Value(id * 10), types.Null()},
			HasCol:    []bool{true, true, false},
		})
		if err != nil {
			t.Fatal(err)
		}
		return k.Start
	}
	_ = e
	rng := tx.recordedRanges[0]
	if bytes.Compare(entryKeyFor(2), rng[0]) < 0 || bytes.Compare(entryKeyFor(2), rng[1]) >= 0 {
		t.Fatalf("lookahead entry key 2 is outside recorded OCC range")
	}
	if bytes.Compare(entryKeyFor(3), rng[1]) < 0 {
		t.Fatalf("entry key 3 (beyond lookahead) is inside recorded OCC range")
	}
}
