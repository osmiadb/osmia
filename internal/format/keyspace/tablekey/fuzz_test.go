package tablekey_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

var allValueKinds = []tablekey.ValueKind{
	tablekey.Int64Kind,
	tablekey.StringKind,
	tablekey.BoolKind,
	tablekey.Uint64Kind,
	tablekey.Float64Kind,
	tablekey.Int128Kind,
	tablekey.Bytes16Kind,
}

func fuzzKeyKinds(flags byte) (tenantType uint64, kind tablekey.ValueKind, cols []tablekey.EntryColumn, pk []tablekey.ValueKind) {
	if flags&1 != 0 {
		tenantType = testTenantType
	}
	kind = allValueKinds[int(flags>>1)%len(allValueKinds)]
	kind2 := allValueKinds[int(flags>>4)%len(allValueKinds)]
	desc1 := flags&0x08 != 0
	desc2 := flags&0x80 != 0
	cols = []tablekey.EntryColumn{
		{Kind: kind, Descending: desc1},
		{Kind: kind2, Descending: desc2},
	}
	pk = []tablekey.ValueKind{kind}
	return tenantType, kind, cols, pk
}

// FuzzDecodeTableKeys feeds arbitrary bytes to every KV key and prefix
// decoder in package tablekey, checking bounded allocation and strict
// canonical re-encoding.
func FuzzDecodeTableKeys(f *testing.F) {
	tenant := keyspace.ForTenant(testTenantType, "tenant-a")
	noTenant := keyspace.NoTenant()
	addErr := func(flags byte, fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatalf("seed build: %v", err)
		}
		f.Add(flags, b)
	}

	addErr(0, func() ([]byte, error) { return tablekey.TableRowKey(1, noTenant, []tablekey.Value{tablekey.Int64(-5)}) })
	addErr(1, func() ([]byte, error) { return tablekey.TableRowKey(2, tenant, []tablekey.Value{tablekey.Int64(42)}) })
	addErr(0, func() ([]byte, error) { return tablekey.IndexEntryPrefix(1, 2, noTenant) })
	addErr(0x09, func() ([]byte, error) {
		return tablekey.UniqueEntryKey(1, 2, tenant, []tablekey.EntryValue{tablekey.EntryOf(tablekey.Int64(7), true), tablekey.EntryOf(tablekey.Int64(8), false)}, []tablekey.Value{tablekey.Int64(9)})
	})
	addErr(1, func() ([]byte, error) {
		return tablekey.BitmapForwardKey(1, 2, tenant, tablekey.BitmapOf(tablekey.Int64(5)), 3)
	})
	addErr(1, func() ([]byte, error) { return tablekey.BitmapReverseKey(1, 2, tenant, 99) })
	addErr(1, func() ([]byte, error) { return tablekey.AutoIncrementKey(1, 2, tenant) })
	addErr(1, func() ([]byte, error) { return tablekey.RowIdCounterKey(1, tenant) })
	addErr(1, func() ([]byte, error) { return tablekey.RowIdMapKey(1, tenant, 55) })
	f.Add(byte(0), tablekey.ColumnarPartKey(1, [32]byte{1, 2, 3}))
	addErr(1, func() ([]byte, error) { return tablekey.ColumnarWatermarkKey(1, tenant) })
	addErr(0, func() ([]byte, error) { return tablekey.ColumnarWatermarkKey(1, noTenant) })
	addErr(1, func() ([]byte, error) { return tablekey.ColumnarMarkKey(1, tenant, 3) })
	addErr(1, func() ([]byte, error) {
		span, err := tablekey.ColumnarMarkSpan(1, tenant.Scope())
		return span.Start, err
	})
	addErr(0, func() ([]byte, error) {
		rk, err := tablekey.TableRowKey(1, noTenant, []tablekey.Value{tablekey.Int64(7)})
		if err != nil {
			return nil, err
		}
		return append([]byte{0x2c}, append(rk[1:], 0, 0, 0, 2)...), nil
	})
	addErr(1, func() ([]byte, error) { return tablekey.RowCellPrefix(2, tenant) })
	f.Add(byte(0), []byte{})
	f.Add(byte(1), []byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, flags byte, data []byte) {
		tenantType, kind, cols, pk := fuzzKeyKinds(flags)
		fuzzTableKeyDecoders(t, data, tenantType, kind, cols, pk)
	})
}

func fuzzTableKeyDecoders(t *testing.T, data []byte, tenantType uint64, kind tablekey.ValueKind, cols []tablekey.EntryColumn, pk []tablekey.ValueKind) {
	t.Helper()
	n := len(data)
	{
		var id ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { id, tn, rest, err = tablekey.DecodeTableRowPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "table_row prefix", data, rest, func() ([]byte, error) { return tablekey.TableRowPrefix(id, tn) })
		}
	}
	{
		var id ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { id, tn, rest, err = tablekey.DecodeRowCellPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "row_cell prefix", data, rest, func() ([]byte, error) { return tablekey.RowCellPrefix(id, tn) })
		}
	}
	{
		var iid ids.IndexID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rest, err = tablekey.DecodeIndexEntryPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "index_entry prefix", data, rest, func() ([]byte, error) { return tablekey.IndexEntryPrefix(tid, iid, tn) })
		}
	}
	{
		var tid ids.ObjectID
		var cid ids.ConstraintID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, rest, err = tablekey.DecodeUniqueEntryPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "unique_entry prefix", data, rest, func() ([]byte, error) {
				return tablekey.UniqueEntryPrefix(tid, cid, tn)
			})
		}
	}
	{
		var cid ids.ColumnID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, cid, tn, err = tablekey.DecodeAutoIncrementKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "auto_increment key", data, func() ([]byte, error) { return tablekey.AutoIncrementKey(tid, cid, tn) })
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = tablekey.DecodeRowIdCounterKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "row_id_counter key", data, func() ([]byte, error) { return tablekey.RowIdCounterKey(tid, tn) })
		}
	}
	{
		var rid ids.RowID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rid, err = tablekey.DecodeRowIdMapKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "row_id_map key", data, func() ([]byte, error) { return tablekey.RowIdMapKey(tid, tn, rid) })
		}
	}
	{
		var tid ids.ObjectID
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, rest, err = tablekey.DecodeColumnarPartPrefix(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part prefix", data[:n-len(rest)], tablekey.ColumnarPartPrefix(tid))
		}
	}
	{
		var tid ids.ObjectID
		var digest [32]byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, digest, err = tablekey.DecodeColumnarPartKey(data) })
		if err == nil {
			fuzzcheck.SameBytes(t, "columnar_part key", data, tablekey.ColumnarPartKey(tid, digest))
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, err = tablekey.DecodeColumnarWatermarkKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "columnar_watermark key", data, func() ([]byte, error) { return tablekey.ColumnarWatermarkKey(tid, tn) })
		}
	}
	{
		var cid ids.ChunkID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, cid, err = tablekey.DecodeColumnarMarkKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "columnar_mark key", data, func() ([]byte, error) { return tablekey.ColumnarMarkKey(tid, tn, cid) })
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = tablekey.DecodeColumnarMarkPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "columnar_mark prefix", data, rest, func() ([]byte, error) {
				span, err := tablekey.ColumnarMarkSpan(tid, tn.Scope())
				return span.Start, err
			})
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var vals []tablekey.Value
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, vals, err = tablekey.DecodeTableRowKey(data, ids.TenantTypeID(tenantType), pk) })
		if err == nil {
			checkCanonicalKey(t, "table_row key", data, func() ([]byte, error) { return tablekey.TableRowKey(tid, tn, vals) })
		}
	}
	{
		var cid ids.ConstraintID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var vals []tablekey.EntryValue
		var pkv []tablekey.Value
		var err error
		fuzzcheck.Alloc(t, n, func() {
			tid, cid, tn, vals, pkv, err = tablekey.DecodeUniqueEntryKey(data, ids.TenantTypeID(tenantType), cols, pk)
		})
		if err == nil {
			checkCanonicalKey(t, "unique_entry key", data, func() ([]byte, error) {
				return tablekey.UniqueEntryKey(tid, cid, tn, vals, pkv)
			})
		}
	}
	{
		var chunkID ids.ChunkID
		var tid ids.ObjectID
		var iid ids.IndexID
		var tn keyspace.Tenant
		var val tablekey.BitmapValue
		var err error
		fuzzcheck.Alloc(t, n, func() {
			tid, iid, tn, val, chunkID, err = tablekey.DecodeBitmapForwardKey(data, ids.TenantTypeID(tenantType), kind)
		})
		if err == nil {
			checkCanonicalKey(t, "bitmap forward key", data, func() ([]byte, error) {
				return tablekey.BitmapForwardKey(tid, iid, tn, val, chunkID)
			})
		}
	}
	{
		var rid ids.RowID
		var iid ids.IndexID
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, iid, tn, rid, err = tablekey.DecodeBitmapReverseKey(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalKey(t, "bitmap reverse key", data, func() ([]byte, error) {
				return tablekey.BitmapReverseKey(tid, iid, tn, rid)
			})
		}
	}
	{
		var rid ids.RowID
		var ok bool
		fuzzcheck.Alloc(t, n, func() { rid, ok = tablekey.DecodeBitmapReverseSuffix(data) })
		if ok {
			checkCanonicalKey(t, "bitmap reverse suffix", data, func() ([]byte, error) {
				return tablekey.BitmapReverseRowSpan(nil, rid, rid).Start, nil
			})
		}
	}
	{
		var tid ids.ObjectID
		var tn keyspace.Tenant
		var rest []byte
		var err error
		fuzzcheck.Alloc(t, n, func() { tid, tn, rest, err = tablekey.DecodeRowIdMapPrefix(data, ids.TenantTypeID(tenantType)) })
		if err == nil {
			checkCanonicalPrefix(t, "row_id_map prefix", data, rest, func() ([]byte, error) {
				full, err := tablekey.RowIdMapKey(tid, tn, 0)
				if err != nil {
					return nil, err
				}
				return full[:len(full)-1], nil
			})
		}
	}
}

// FuzzDecodeTableValues feeds arbitrary bytes to every KV value decoder in
// package tablekey, checking bounded allocation and strict canonical
// re-encoding.
func FuzzDecodeTableValues(f *testing.F) {
	if b, err := tablekey.EncodeBitmapValue(tablekey.BitmapNull()); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.Int64(42))); err == nil {
		f.Add(byte(0), b)
	}
	if b, err := tablekey.EncodeBitmapReverseArrayValues([]tablekey.Value{tablekey.Int64(1), tablekey.Int64(9)}); err == nil {
		f.Add(byte(0), b)
	}
	for _, step := range []uint16{1000, 1, 2} {
		var c bitmap.Chunk
		for o := uint16(0); o < 600; o += step {
			c.Set(o)
		}
		f.Add(byte(0), tablekey.EncodeColumnarMarkValue(-3, c))
	}
	f.Add(byte(0), []byte{})
	f.Add(byte(0), append(make([]byte, 36), 0x80, 0x00, 0x00))

	f.Fuzz(func(t *testing.T, flags byte, data []byte) {
		kind := allValueKinds[int(flags)%len(allValueKinds)]
		n := len(data)

		{
			var v tablekey.BitmapValue
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { v, rest, err = tablekey.DecodeBitmapValue(data, kind) })
			if err == nil {
				checkCanonicalPrefix(t, "bitmap value", data, rest, func() ([]byte, error) { return tablekey.EncodeBitmapValue(v) })
			}
		}
		{
			var v tablekey.BitmapValue
			var err error
			fuzzcheck.Alloc(t, n, func() { v, err = tablekey.DecodeBitmapScalarValue(data, kind) })
			if err == nil {
				checkCanonicalKey(t, "bitmap scalar value", data, func() ([]byte, error) { return tablekey.EncodeBitmapValue(v) })
			}
		}
		{
			var raw [][]byte
			var err error
			fuzzcheck.Alloc(t, n, func() { raw, err = tablekey.DecodeBitmapReverseArrayEncoded(data) })
			if err == nil {
				for i, elem := range raw {
					if len(elem) < 2 || elem[0] != 0x00 {
						t.Fatalf("DecodeBitmapReverseArrayEncoded returned invalid element %d", i)
					}
					if i > 0 && bytes.Compare(raw[i-1], elem) >= 0 {
						t.Fatalf("DecodeBitmapReverseArrayEncoded returned unsorted element %d", i)
					}
				}
			}
		}
		{
			var vals []tablekey.Value
			var err error
			fuzzcheck.AllocPerByte(t, n, 32, func() { vals, err = tablekey.DecodeBitmapReverseArrayValues(data, kind) })
			if err == nil {
				checkCanonicalKey(t, "bitmap reverse array value", data, func() ([]byte, error) { return tablekey.EncodeBitmapReverseArrayValues(vals) })
			}
		}
		{
			var at ids.EpochMicros
			var c bitmap.Chunk
			var err error
			fuzzcheck.Alloc(t, n, func() { at, c, err = tablekey.DecodeColumnarMarkValue(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "columnar_mark value", data, tablekey.EncodeColumnarMarkValue(at, c))
			}
		}
	})
}

func checkCanonicalKey(t *testing.T, what string, data []byte, reencode func() ([]byte, error)) {
	t.Helper()
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, data, again)
}

func checkCanonicalPrefix(t *testing.T, what string, data, rest []byte, reencode func() ([]byte, error)) {
	t.Helper()
	consumed := data[:len(data)-len(rest)]
	again, err := reencode()
	if err != nil {
		t.Fatalf("%s: re-encode failed: %v", what, err)
	}
	fuzzcheck.SameBytes(t, what, consumed, again)
}
