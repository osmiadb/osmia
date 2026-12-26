package colscan

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type fakeScanSource struct {
	kv      map[string][]byte
	written map[string]bool
}

func (f *fakeScanSource) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := f.kv[string(key)]
	return bytes.Clone(v), ok, nil
}

func (f *fakeScanSource) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	keys := make([]string, 0, len(f.kv))
	for k := range f.kv {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fn([]byte(k), bytes.Clone(f.kv[k])); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeScanSource) LookupRangeReverse([]byte, []byte, func(key, value []byte) error) error {
	return nil
}
func (f *fakeScanSource) Cursor() (txn.ReadCursor, error) { return nil, nil }
func (f *fakeScanSource) Scan(catalog.ReadSource, []byte, []byte, func([]byte, []byte) error) error {
	return nil
}
func (f *fakeScanSource) ScanReverse(catalog.ReadSource, []byte, []byte, func([]byte, []byte) error) error {
	return nil
}
func (f *fakeScanSource) Get(catalog.ReadSource, []byte) ([]byte, bool, error) {
	return nil, false, nil
}
func (f *fakeScanSource) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	return nil
}
func (f *fakeScanSource) RecordReadKey(catalog.ReadSource, []byte) error { return nil }
func (f *fakeScanSource) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (f *fakeScanSource) RemainingReadRecord() int64 { return account.ReadRecordMax }

func (f *fakeScanSource) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (f *fakeScanSource) ColumnarView(ids.ObjectID, keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return nil, false, nil
}
func (f *fakeScanSource) Projected(ids.ObjectID) (bool, error) { return false, nil }
func (f *fakeScanSource) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	up, hasUpper := upper.Get()
	keys := make([]string, 0, len(f.written))
	for k := range f.written {
		if k >= string(lower) && (!hasUpper || k < string(up)) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fn([]byte(k), f.written[k]); err != nil {
			return false, err
		}
	}
	return false, nil
}

type fakeColumnarSource struct {
	*fakeScanSource
	reader txn.ColumnarReader
}

func (f fakeColumnarSource) ColumnarView(ids.ObjectID, keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return f.reader, true, nil
}
func (f fakeColumnarSource) Projected(ids.ObjectID) (bool, error) { return true, nil }

type fakeColumnarReader struct {
	proj   colpart.TableProjection
	sealed uint64
}

func (r *fakeColumnarReader) TableProjection(ids.ObjectID) (colpart.TableProjection, error) {
	return r.proj, nil
}
func (r *fakeColumnarReader) ColumnarWatermark(ids.ObjectID, keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	return &internalv1.ColumnarWatermark{SealedRowId: r.sealed}, nil
}
func (r *fakeColumnarReader) ColumnarMarks(ids.ObjectID, keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	return bitmap.NewRoaring(), nil
}

type fakeProjection struct{ parts []colpart.PartView }

func (p fakeProjection) Parts() []colpart.PartView { return p.parts }

type fakePart struct {
	pk  []byte
	rid ids.RowID
	val int64
}

func (p fakePart) Hash() [sha256.Size]byte                           { return [sha256.Size]byte{} }
func (p fakePart) RowGroups() int                                    { return 1 }
func (p fakePart) ZoneMap(int, ids.ColumnID) (colpart.ZoneMap, bool) { return colpart.ZoneMap{}, false }
func (p fakePart) Tenants(int) []colpart.TenantSpan {
	return []colpart.TenantSpan{{StartRow: 0, RowCount: 1, MinRowID: p.rid, MaxRowID: p.rid}}
}
func (p fakePart) RowGroup(int) (colpart.RowGroupReader, error) { return p, nil }
func (p fakePart) Rows() int                                    { return 1 }
func (p fakePart) Read(dst *colpart.ColBatch, _, _ int, cols []ids.ColumnID, sys colpart.Sys) error {
	dst.Reset()
	dst.Len = 1
	if sys&colpart.SysRowIDs != 0 {
		dst.RowIDs = append(dst.RowIDs, p.rid)
	}
	if sys&colpart.SysPKs != 0 {
		dst.PKs.Append(p.pk)
	}
	if sys&colpart.SysKVBytes != 0 {
		dst.KVBytes = append(dst.KVBytes, 16)
	}
	for _, cid := range cols {
		if cid == 2 {
			dst.Cols = append(dst.Cols, &colpart.Vec{ID: 2, Kind: colpart.KindInt64, Int64s: []int64{p.val}})
		}
	}
	return nil
}

func unitTable(t *testing.T) codec.Table {
	t.Helper()
	def := catalog.NewTable(41)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("val", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.u"})
}

func TestSpanRequestValidation(t *testing.T) {
	noop := func(func(keyspace.Span) error) error { return nil }
	keepAll := func(tenant.Key) (bool, error) { return true, nil }

	if _, err := NewSpanRequest(41, catalog.UniqueKey(1), 0, noop); err == nil {
		t.Errorf("NewSpanRequest accepted a unique key")
	}
	if _, err := NewSpanRequest(41, catalog.PKKey(), 1, noop); err == nil {
		t.Errorf("NewSpanRequest accepted colCount > 0")
	}
	if _, err := NewSpanRequest(41, catalog.PKKey(), 0, nil); err == nil {
		t.Errorf("NewSpanRequest accepted nil ranges")
	}
	if _, err := NewFilteredSpanRequest(41, catalog.PKKey(), 0, nil, noop); err == nil {
		t.Errorf("NewFilteredSpanRequest accepted nil keep")
	}
	if _, err := NewFilteredSpanRequest(41, catalog.UniqueKey(1), 0, keepAll, noop); err == nil {
		t.Errorf("NewFilteredSpanRequest accepted a unique key")
	}

	tbl := unitTable(t)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	tx := &fakeScanSource{}
	scanTx := source.TransactionalScan(tx, tx)
	colTx := source.TransactionalColumnar(tx)
	if err := ScanColumnar(scanTx, acct, tbl, SpanRequest{}, codec.Every(), nil, &Options{Columnar: colTx}, func(codec.Row, int) (bool, error) { return true, nil }); err == nil {
		t.Errorf("ScanColumnar accepted zero SpanRequest")
	}
}

func TestScanColumnarReturnsUncommittedPutOverSealedRow(t *testing.T) {
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	prefix, err := tablekey.TableRowPrefix(tbl.Def.ID, kt)
	if err != nil {
		t.Fatal(err)
	}
	key, val, err := tbl.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(99)})
	if err != nil {
		t.Fatal(err)
	}
	val = codec.PrependRowID(val, 1)
	pk := key[len(prefix):]

	mapKey, err := tablekey.RowIdMapKey(tbl.Def.ID, kt, 1)
	if err != nil {
		t.Fatal(err)
	}
	src := &fakeScanSource{
		kv: map[string][]byte{
			string(key):    val,
			string(mapKey): pk,
		},
		written: map[string]bool{
			string(key): false, // uncommitted put
		},
	}
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader: &fakeColumnarReader{
			proj:   fakeProjection{parts: []colpart.PartView{fakePart{pk: pk, rid: 1, val: 10}}},
			sealed: 1,
		},
	}
	span, err := tablekey.TableRowSpan(tbl.Def.ID, kt.Scope())
	if err != nil {
		t.Fatal(err)
	}
	req, err := NewSpanRequest(tbl.Def.ID, catalog.PKKey(), 0, func(fn func(keyspace.Span) error) error {
		return fn(span)
	})
	if err != nil {
		t.Fatal(err)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()

	scanSrc := source.TransactionalScan(src, src)
	colSrc := source.TransactionalColumnar(col)
	var got []int64
	if err := ScanColumnar(scanSrc, acct, tbl, req, codec.Every(), nil, &Options{Columnar: colSrc}, func(row codec.Row, _ int) (bool, error) {
		got = append(got, row.Values[1].AsInt64())
		return true, nil
	}); err != nil {
		t.Fatalf("ScanColumnar: %v", err)
	}
	if !slices.Equal(got, []int64{99}) {
		t.Fatalf("ScanColumnar values = %v, want [99] from uncommitted put", got)
	}

	// FilterInFiles must also exclude the row with an uncommitted put from fileBM.
	s, err := NewMeta(scanSrc, acct, tbl, nil, colSrc, nil)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := s.OpenTenant(kt)
	if err != nil {
		t.Fatal(err)
	}
	cand := bitmap.NewRoaring()
	cand.Add(1)
	fileBM, kvBM, err := s.FilterInFiles(ct, prefix, cand)
	if err != nil {
		t.Fatal(err)
	}
	if fileBM.Contains(1) || !kvBM.Contains(1) {
		t.Fatalf("FilterInFiles(1): fileBM=%v kvBM=%v, want excluded from fileBM and present in kvBM", fileBM.Contains(1), kvBM.Contains(1))
	}
}

func TestReadPKsSkipsDirtyPK(t *testing.T) {
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	prefix, err := tablekey.TableRowPrefix(tbl.Def.ID, kt)
	if err != nil {
		t.Fatal(err)
	}
	key1, _, err := tbl.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	key2, _, err := tbl.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20)})
	if err != nil {
		t.Fatal(err)
	}
	pk1 := key1[len(prefix):]
	pk2 := key2[len(prefix):]

	src := &fakeScanSource{
		kv: map[string][]byte{},
		written: map[string]bool{
			string(key1): true, // uncommitted delete stays in fileBM and must be skipped by ReadPKs
		},
	}
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader: &fakeColumnarReader{
			proj: fakeProjection{parts: []colpart.PartView{
				fakePart{pk: pk1, rid: 1, val: 10},
				fakePart{pk: pk2, rid: 2, val: 20},
			}},
			sealed: 2,
		},
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	s, err := NewMeta(source.TransactionalScan(src, src), acct, tbl, nil, source.TransactionalColumnar(col), nil)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := s.OpenTenant(kt)
	if err != nil {
		t.Fatal(err)
	}
	gs, err := s.Groups(ct)
	if err != nil {
		t.Fatal(err)
	}
	bm := bitmap.NewRoaring()
	bm.Add(1)
	bm.Add(2)
	var got []ids.RowID
	for _, g := range gs {
		if err := s.ReadPKs(ct, g, bm, func(rid ids.RowID, _ []byte) error {
			got = append(got, rid)
			return nil
		}); err != nil {
			t.Fatalf("ReadPKs: %v", err)
		}
	}
	if !slices.Equal(got, []ids.RowID{2}) {
		t.Fatalf("ReadPKs got row IDs %v, want [2] (dirty row 1 must be skipped)", got)
	}
}

type batchCountingPart struct {
	rows      int
	rowGroups int
	rowIDStep ids.RowID
	kvBytes   uint32
	reads     int
}

type batchCountingRG struct {
	p  *batchCountingPart
	rg int
}

func (p *batchCountingPart) rgCount() int { return max(p.rowGroups, 1) }

func (p *batchCountingPart) step() ids.RowID { return max(p.rowIDStep, 1) }

func (p *batchCountingPart) rowBytes() uint32 {
	if p.kvBytes == 0 {
		return 16
	}
	return p.kvBytes
}

func (p *batchCountingPart) Hash() [sha256.Size]byte { return [sha256.Size]byte{} }
func (p *batchCountingPart) RowGroups() int          { return p.rgCount() }
func (p *batchCountingPart) ZoneMap(int, ids.ColumnID) (colpart.ZoneMap, bool) {
	return colpart.ZoneMap{}, false
}
func (p *batchCountingPart) Tenants(rg int) []colpart.TenantSpan {
	step := p.step()
	base := ids.RowID(rg * p.rows)
	return []colpart.TenantSpan{{
		StartRow: 0,
		RowCount: uint32(p.rows),
		MinRowID: step * (base + 1),
		MaxRowID: step * (base + ids.RowID(p.rows)),
	}}
}
func (p *batchCountingPart) RowGroup(rg int) (colpart.RowGroupReader, error) {
	return batchCountingRG{p: p, rg: rg}, nil
}
func (p *batchCountingPart) Rows() int { return p.rows * p.rgCount() }
func (r batchCountingRG) Rows() int    { return r.p.rows }
func (r batchCountingRG) Read(dst *colpart.ColBatch, start, n int, _ []ids.ColumnID, sys colpart.Sys) error {
	p := r.p
	p.reads++
	step := p.step()
	kvBytes := p.rowBytes()
	base := ids.RowID(r.rg * p.rows)
	dst.Reset()
	dst.Len = n
	var pk [8]byte
	for i := range n {
		rid := step * (base + ids.RowID(start+i+1))
		if sys&colpart.SysRowIDs != 0 {
			dst.RowIDs = append(dst.RowIDs, rid)
		}
		if sys&colpart.SysPKs != 0 {
			binary.BigEndian.PutUint64(pk[:], uint64(rid))
			dst.PKs.Append(pk[:])
		}
		if sys&colpart.SysKVBytes != 0 {
			dst.KVBytes = append(dst.KVBytes, kvBytes)
		}
	}
	return nil
}

func TestPartsCountsBatchRowsOnEmptyBatches(t *testing.T) {
	const (
		batches   = 10
		totalRows = batches * colpart.MaxBatchRows
	)
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	part := &batchCountingPart{rows: totalRows}
	src := &fakeScanSource{kv: map[string][]byte{}, written: map[string]bool{}}
	// Mark every sealed row ID changed so b.Sel is empty on every batch.
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader:         &fakeColumnarReader{proj: fakeProjection{parts: []colpart.PartView{part}}, sealed: totalRows},
	}
	marks := bitmap.NewRoaring()
	marks.AddRange(1, totalRows+1)
	markedReader := &markedColumnarReader{fakeColumnarReader: col.reader.(*fakeColumnarReader), marks: marks}
	col.reader = markedReader

	checks := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return nil
	}).Statement()
	s, err := newScan(source.TransactionalScan(src, src), acct, tbl, nil, codec.Every(), &Options{Columnar: source.TransactionalColumnar(col)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.tenant(kt, func(codec.Row, int) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("tenant: %v", err)
	}
	if part.reads != batches || checks < batches {
		t.Errorf("tenant read %d batches with %d checks, want %d batches and >= %d checks", part.reads, checks, batches, batches)
	}

	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	part.reads = 0
	expChecks := 0
	expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		expChecks++
		return expired
	}).Statement()
	sExp, err := newScan(source.TransactionalScan(src, src), expAcct, tbl, nil, codec.Every(), &Options{Columnar: source.TransactionalColumnar(col)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sExp.tenant(kt, func(codec.Row, int) (bool, error) { return true, nil }); !errors.Is(err, expired) {
		t.Fatalf("tenant after expiry = %v, want %v", err, expired)
	}
	if part.reads != 0 || expChecks != 1 {
		t.Errorf("tenant after expiry: reads=%d checks=%d, want reads=0 checks=1", part.reads, expChecks)
	}
}

type markedColumnarReader struct {
	*fakeColumnarReader
	marks *bitmap.RoaringBitmap
}

func (r *markedColumnarReader) ColumnarMarks(ids.ObjectID, keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	return r.marks, nil
}

func TestDeliverCountsBatchBytes(t *testing.T) {
	const (
		rowGroups = 10
		batchSize = 1 << 20
	)
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	part := &batchCountingPart{rows: 1, rowGroups: rowGroups, kvBytes: batchSize}
	src := &fakeScanSource{kv: map[string][]byte{}, written: map[string]bool{}}
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader:         &fakeColumnarReader{proj: fakeProjection{parts: []colpart.PartView{part}}, sealed: rowGroups},
	}

	checks := 0
	batchCalls := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return nil
	}).Statement()
	s, err := newScan(source.TransactionalScan(src, src), acct, tbl, nil, codec.Every(), &Options{
		Columnar: source.TransactionalColumnar(col),
		Batch: func(*ColBatch) (bool, error) {
			batchCalls++
			return true, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.tenant(kt, func(codec.Row, int) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("tenant: %v", err)
	}
	if batchCalls != rowGroups || checks < rowGroups {
		t.Errorf("deliver ran %d batches with %d checks, want %d batches and >= %d checks", batchCalls, checks, rowGroups, rowGroups)
	}

	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	batchCalls = 0
	expChecks := 0
	expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		expChecks++
		return expired
	}).Statement()
	sExp, err := newScan(source.TransactionalScan(src, src), expAcct, tbl, nil, codec.Every(), &Options{
		Columnar: source.TransactionalColumnar(col),
		Batch: func(*ColBatch) (bool, error) {
			batchCalls++
			return true, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sExp.tenant(kt, func(codec.Row, int) (bool, error) { return true, nil }); !errors.Is(err, expired) {
		t.Fatalf("tenant after expiry = %v, want %v", err, expired)
	}
	if batchCalls != 0 || expChecks != 1 {
		t.Errorf("deliver after expiry: batchCalls=%d checks=%d, want batchCalls=0 checks=1", batchCalls, expChecks)
	}
}

func TestColCursorSeekCountsBatchRows(t *testing.T) {
	const (
		batches   = 10
		totalRows = batches * colpart.MaxBatchRows
	)
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	// Even row IDs force seek of an odd row ID near the end to read every batch.
	part := &batchCountingPart{rows: totalRows, rowIDStep: 2}
	target := ids.RowID(totalRows*2 - 1)
	src := &fakeScanSource{kv: map[string][]byte{}, written: map[string]bool{}}
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader:         &fakeColumnarReader{proj: fakeProjection{parts: []colpart.PartView{part}}, sealed: totalRows * 2},
	}

	checks := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return nil
	}).Statement()
	s, err := newScan(source.TransactionalScan(src, src), acct, tbl, nil, codec.Every(), &Options{Columnar: source.TransactionalColumnar(col)})
	if err != nil {
		t.Fatal(err)
	}
	ct, err := s.OpenTenant(kt)
	if err != nil {
		t.Fatal(err)
	}
	cur := colCursor{c: s, ct: ct}
	if _, ok, err := cur.seek(target); err != nil || ok {
		t.Fatalf("seek(%d) = (ok=%v, err=%v), want (false, nil)", target, ok, err)
	}
	if part.reads != batches || checks < batches {
		t.Errorf("seek read %d batches with %d checks, want %d batches and >= %d checks", part.reads, checks, batches, batches)
	}

	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	part.reads = 0
	expChecks := 0
	expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		expChecks++
		return expired
	}).Statement()
	sExp, err := newScan(source.TransactionalScan(src, src), expAcct, tbl, nil, codec.Every(), &Options{Columnar: source.TransactionalColumnar(col)})
	if err != nil {
		t.Fatal(err)
	}
	ctExp, err := sExp.OpenTenant(kt)
	if err != nil {
		t.Fatal(err)
	}
	curExp := colCursor{c: sExp, ct: ctExp}
	if _, _, err := curExp.seek(target); !errors.Is(err, expired) {
		t.Fatalf("seek after expiry = %v, want %v", err, expired)
	}
	if part.reads != 0 || expChecks != 1 {
		t.Errorf("seek after expiry: reads=%d checks=%d, want reads=0 checks=1", part.reads, expChecks)
	}
}

func TestReadGroupRowsCountsBatchRows(t *testing.T) {
	const (
		batches   = 10
		totalRows = batches * colpart.MaxBatchRows
	)
	tbl := unitTable(t)
	kt := keyspace.NoTenant()
	part := &batchCountingPart{rows: totalRows}
	src := &fakeScanSource{kv: map[string][]byte{}, written: map[string]bool{}}
	col := fakeColumnarSource{
		fakeScanSource: src,
		reader:         &fakeColumnarReader{proj: fakeProjection{parts: []colpart.PartView{part}}, sealed: totalRows},
	}
	emptyBM := bitmap.NewRoaring()

	for _, tc := range []struct {
		name string
		run  func(s *MetaScan, ct *Tenant, g Group, visited *int) error
	}{
		{
			name: "ReadGroup",
			run: func(s *MetaScan, ct *Tenant, g Group, visited *int) error {
				return s.ReadGroup(ct, g, emptyBM, 0, func(ids.RowID, *colpart.Vec, int, *MetaBatch) error {
					*visited++
					return nil
				})
			},
		},
		{
			name: "ReadPKs",
			run: func(s *MetaScan, ct *Tenant, g Group, visited *int) error {
				return s.ReadPKs(ct, g, emptyBM, func(ids.RowID, []byte) error {
					*visited++
					return nil
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part.reads = 0
			checks := 0
			visited := 0
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				checks++
				return nil
			}).Statement()
			s, err := NewMeta(source.TransactionalScan(src, src), acct, tbl, nil, source.TransactionalColumnar(col), nil)
			if err != nil {
				t.Fatal(err)
			}
			ct, err := s.OpenTenant(kt)
			if err != nil {
				t.Fatal(err)
			}
			gs, err := s.Groups(ct)
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.run(s, ct, gs[0], &visited); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if visited != 0 || part.reads != batches || checks < batches {
				t.Errorf("%s: visited=%d reads=%d checks=%d, want 0, %d, >= %d", tc.name, visited, part.reads, checks, batches, batches)
			}

			expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
			part.reads = 0
			expChecks := 0
			expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				expChecks++
				return expired
			}).Statement()
			sExp, err := NewMeta(source.TransactionalScan(src, src), expAcct, tbl, nil, source.TransactionalColumnar(col), nil)
			if err != nil {
				t.Fatal(err)
			}
			ctExp, err := sExp.OpenTenant(kt)
			if err != nil {
				t.Fatal(err)
			}
			gsExp, err := sExp.Groups(ctExp)
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.run(sExp, ctExp, gsExp[0], &visited); !errors.Is(err, expired) {
				t.Fatalf("%s after expiry = %v, want %v", tc.name, err, expired)
			}
			if part.reads != 0 || expChecks != 1 {
				t.Errorf("%s after expiry: reads=%d checks=%d, want reads=0 checks=1", tc.name, part.reads, expChecks)
			}
		})
	}
}
