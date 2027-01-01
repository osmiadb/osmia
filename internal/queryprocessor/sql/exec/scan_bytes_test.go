package exec

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type colByteTotals struct {
	rawAll      uint64
	memAll      uint64
	bmDeltaForK map[int64]uint64
}

// sealedColWorld builds a sealed projection with zero unsealed/dirty rows and
// returns the exact raw KV byte totals and RowMemorySize totals matching
// colpart.Row.KVBytes.
func sealedColWorld(t *testing.T, n int) (*pageTestTxn, *colTestTxn, codec.Table, colByteTotals) {
	t.Helper()
	tbl := colTable(t)
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	r := rand.New(rand.NewPCG(99, 7))
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	totals := colByteTotals{bmDeltaForK: map[int64]uint64{}}
	for id := range int64(n) {
		k := int64(r.IntN(5))
		vals := []types.Value{
			types.Int64Value(id),
			types.Int64Value(k),
			types.Int64Value(int64(r.IntN(1000))),
			types.Float64Value(float64(r.IntN(100))),
			types.StringValue(strings.Repeat("s", 128)),
			typestest.JSON(`"` + strings.Repeat("j", 64) + `"`),
		}
		row, err := codec.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	// Read stored KV rows after rowwrite.Apply so raw bytes include the rowID
	// prefix written by rowwrite.
	var storedRaw uint64
	if err := access.Scan(source.TransactionalScan(kv, kv), acct, at, access.Range{Key: catalog.PKKey()}, nil, codec.Every(), nil, func(row codec.Row, size int) (bool, error) {
		raw := uint64(size)
		mem := uint64(account.RowMemorySize(size, row.Values))
		storedRaw += raw
		totals.memAll += mem
		totals.bmDeltaForK[row.Values[1].AsInt64()] += mem - raw
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	totals.rawAll = storedRaw
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 200, colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}, at, totals
}

func runColScanned(t *testing.T, tx Txn, sql string) uint64 {
	t.Helper()
	var m *pageTestTxn
	switch tx := tx.(type) {
	case *pageTestTxn:
		m = tx
	case *colTestTxn:
		m = tx.pageTestTxn
	}
	p := planSQL(t, m, sql, nil, false)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := Execute(tx, acct, p, bind.Values(), &pageTestLeader{}); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return acct.ScannedBytes()
}

func TestScannedBytesAccountingAcrossKVAndColumnar(t *testing.T) {
	kv, col, at, totals := sealedColWorld(t, 400)

	// Unbatched direct Scan (raw KV bytes) vs ScanColumnar (colpart.KVBytes == RowMemorySize).
	kvAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if err := access.Scan(source.TransactionalScan(kv, kv), kvAcct, at, access.Range{Key: catalog.PKKey()}, nil, codec.Every(), nil, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if kvAcct.ScannedBytes() != totals.rawAll {
		t.Errorf("KV Scan ScannedBytes=%d, want raw %d", kvAcct.ScannedBytes(), totals.rawAll)
	}

	colAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	req, err := (access.Range{Key: catalog.PKKey()}).SpanRequest(at, colAcct)
	if err != nil {
		t.Fatal(err)
	}
	colSrc, ok, err := Transactional(col).Columnar()
	if err != nil || !ok {
		t.Fatalf("Transactional(col).Columnar() = (%v, %v, %v)", colSrc, ok, err)
	}
	col.proj.Batches = 0
	if err := colscan.ScanColumnar(source.TransactionalScan(col, col), colAcct, at, req, codec.Every(), nil, &colscan.Options{
		Columnar: colSrc,
		Columns:  []int{0, 1, 2, 3, 4},
	}, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if col.proj.Batches == 0 {
		t.Fatal("expected ScanColumnar to read .cpart batches")
	}
	if colAcct.ScannedBytes() != totals.memAll {
		t.Errorf("unbatched ScanColumnar ScannedBytes=%d, want RowMemorySize sum %d", colAcct.ScannedBytes(), totals.memAll)
	}

	// Batched GROUP BY over KV vs .cpart.
	sql := "SELECT k, count(*) AS c FROM t GROUP BY k"
	kvBytes := runColScanned(t, kv, sql)
	if kvBytes != totals.rawAll {
		t.Errorf("KV GROUP BY ScannedBytes=%d, want raw %d", kvBytes, totals.rawAll)
	}
	col.proj.Batches = 0
	colBytes := runColScanned(t, col, sql)
	if col.proj.Batches == 0 {
		t.Fatal("expected GROUP BY to read .cpart batches")
	}
	if colBytes != totals.memAll {
		t.Errorf("batched GROUP BY .cpart ScannedBytes=%d, want RowMemorySize sum %d", colBytes, totals.memAll)
	}

	// Bitmap scan with .cpart vs KV: index and row_id_map bytes cancel out, leaving exactly sum(RowMemorySize - rawRowBytes).
	bmSQL := "SELECT id, s FROM t WHERE k = 2"
	bmKV := runColScanned(t, kv, bmSQL)
	col.proj.Batches = 0
	bmCol := runColScanned(t, col, bmSQL)
	if col.proj.Batches == 0 {
		t.Fatal("expected bitmap scan to read .cpart batches")
	}
	if bmKV == 0 || bmCol <= bmKV || bmCol-bmKV != totals.bmDeltaForK[2] {
		t.Errorf("bitmap .cpart (%d) - KV (%d) = %d, want RowMemorySize-raw delta %d", bmCol, bmKV, bmCol-bmKV, totals.bmDeltaForK[2])
	}
}

func TestScannedBytesWideUnsealedColumnarAndSemiJoinEvalBitmap(t *testing.T) {
	// 1. Wide unsealed KV path in colscan.ScanBitmapColumnar (no double-count of raw row bytes).
	kv, col, at, _ := sealedColWorld(t, 100)
	setupAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	var unsealedRaw, unsealedMap uint64
	rowPrefix, err := tablekey.TableRowPrefix(at.Def.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	bm := bitmap.NewRoaring()
	for id := int64(1000); id < 1070; id++ {
		vals := []types.Value{
			types.Int64Value(id),
			types.Int64Value(2),
			types.Int64Value(id),
			types.Float64Value(1.5),
			types.StringValue(strings.Repeat("u", 128)),
			typestest.JSON(`"j"`),
		}
		row, err := codec.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, setupAcct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
		val, ok := kv.keys[string(row.Key())]
		if !ok {
			t.Fatalf("missing inserted row %d", id)
		}
		rid, _, err := codec.DecodeRowIDPrefix(at.Def.ID, val)
		if err != nil {
			t.Fatal(err)
		}
		bm.Add(uint64(rid))
		mk, err := tablekey.RowIdMapKey(at.Def.ID, keyspace.NoTenant(), rid)
		if err != nil {
			t.Fatal(err)
		}
		unsealedMap += uint64(len(mk) + len(row.Key()) - len(rowPrefix))
		unsealedRaw += uint64(len(row.Key()) + len(val))
	}
	setUsed(t, kv, at.Def, kv.nextNum)
	colSrc, ok, err := Transactional(col).Columnar()
	if err != nil || !ok {
		t.Fatalf("Transactional(col).Columnar() = (%v, %v, %v)", colSrc, ok, err)
	}
	wideAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	var emitted int
	if err := colscan.ScanBitmapColumnar(
		source.TransactionalScan(col, col),
		wideAcct,
		at,
		keyspace.NoTenant(),
		codec.Every(),
		nil,
		&colscan.Options{Columnar: colSrc, Columns: []int{0, 1, 4}},
		true,
		bm,
		func(ids.RowID) (bool, error) { return true, nil },
		func(ids.RowID) (bool, error) { return false, nil },
		func(codec.Row, int) (bool, error) {
			emitted++
			return true, nil
		},
	); err != nil {
		t.Fatalf("ScanBitmapColumnar wide: %v", err)
	}
	wantWide := unsealedMap + unsealedRaw
	if emitted != 70 || wideAcct.ScannedBytes() != wantWide {
		t.Errorf("wide ScanBitmapColumnar emit=%d ScannedBytes=%d, want 70 and %d (map=%d raw=%d)", emitted, wideAcct.ScannedBytes(), wantWide, unsealedMap, unsealedRaw)
	}

	// 2. Semi-join EvalBitmap candidate count in exec/scan.go.
	tDef := catalog.NewTable(701)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "k", Type: types.Of(types.Int64)},
		{Name: "m", Type: types.Of(types.Int64)},
		{Name: "s", Type: types.Of(types.String)},
	} {
		if _, err := tDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	kIdx, err := tDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tDef.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	uDef := catalog.NewTable(702)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "ref", Type: types.Of(types.Int64)}} {
		if _, err := uDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := uDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := uDef.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(newMultiCatalog(namedTable{"t", tDef}, namedTable{"u", uDef}))
	tCodec := codec.Prepare(catalog.TableRef{Def: tDef, Name: "public.t"})
	uCodec := codec.Prepare(catalog.TableRef{Def: uDef, Name: "public.u"})
	sAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for id := range int64(20) {
		row, err := codec.Encode(tCodec, []types.Value{types.Int64Value(id), types.Int64Value(id % 2), types.Int64Value(id), types.StringValue(strings.Repeat("x", 32))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, sAcct, &tCodec, "VALUES", rowwrite.Change{New: checkedRow(t, tCodec, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range int64(5) {
		row, err := codec.Encode(uCodec, []types.Value{types.Int64Value(id), types.Int64Value(id * 2)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, sAcct, &uCodec, "VALUES", rowwrite.Change{New: checkedRow(t, uCodec, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, tx, tDef, tx.nextNum)
	setUsed(t, tx, uDef, tx.nextNum)

	evalRes, err := access.EvalBitmap(source.TransactionalScan(tx, tx), account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement(), tCodec, access.EqPred{IndexID: kIdx, Value: types.Int64Value(0)})
	if err != nil {
		t.Fatal(err)
	}
	defer evalRes.Release()
	if evalRes.ScannedBytes <= 0 {
		t.Fatalf("expected EvalBitmap ScannedBytes > 0, got %d", evalRes.ScannedBytes)
	}

	// Measure the matching outer scan without the semi-join count (k = 0 AND m IN (0,2,4,6,8)).
	plainP := planSQL(t, tx, "SELECT s FROM t WHERE k = 0 AND m IN (0, 2, 4, 6, 8)", nil, false)
	plainAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := Execute(tx, plainAcct, plainP, bind.Values(), &pageTestLeader{}); err != nil {
		t.Fatal(err)
	}
	// Measure the inner u scan bytes (PullUpTo + Pullback).
	var uBytes uint64
	if err := access.Scan(source.TransactionalScan(tx, tx), account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement(), uCodec, access.Range{Key: catalog.PKKey()}, nil, codec.Every(), nil, func(_ codec.Row, size int) (bool, error) {
		uBytes += uint64(size)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Run semi-join query; chooseBitmap calls EvalBitmap for candidate count.
	p := planSQL(t, tx, "SELECT s FROM t WHERE k = 0 AND m IN (SELECT ref FROM u)", nil, false)
	sjAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	res, err := Execute(tx, sjAcct, p, bind.Values(), &pageTestLeader{})
	if err != nil {
		t.Fatalf("semi-join query: %v", err)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("semi-join rows = %d, want 5", len(res.Rows))
	}
	wantSJ := plainAcct.ScannedBytes() + 2*uBytes + uint64(evalRes.ScannedBytes)
	if sjAcct.ScannedBytes() != wantSJ {
		t.Errorf("semi-join ScannedBytes=%d, want exact %d (plain=%d 2*uBytes=%d evalBitmap=%d)", sjAcct.ScannedBytes(), wantSJ, plainAcct.ScannedBytes(), 2*uBytes, evalRes.ScannedBytes)
	}
}
