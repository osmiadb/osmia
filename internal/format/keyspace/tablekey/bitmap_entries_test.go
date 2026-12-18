package tablekey_test

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func TestRowIDCounterAndMapKeyRoundTrips(t *testing.T) {
	key := must[[]byte](t)
	span := must[keyspace.Span](t)

	// Shared table (no tenant) row_id_counter.
	sharedCtr := key(tablekey.RowIdCounterKey(7, keyspace.NoTenant()))
	wantSharedCtr := []byte{0x18, 0x07}
	if !bytes.Equal(sharedCtr, wantSharedCtr) {
		t.Fatalf("shared RowIdCounterKey = %x, want %x", sharedCtr, wantSharedCtr)
	}
	tableID, kt, err := tablekey.DecodeRowIdCounterKey(sharedCtr, 0)
	if err != nil || tableID != 7 || kt.HasTenant() {
		t.Fatalf("DecodeRowIdCounterKey(shared) = %d, %v, %v", tableID, kt, err)
	}

	// TENANT KEY table row_id_counter.
	tenantCtr := key(tablekey.RowIdCounterKey(7, keyspace.ForTenant(testTenantType, "t1")))
	wantTenantCtr := bucketedTenantID(t, []byte{0x18, 0x07}, "t1")
	if !bytes.Equal(tenantCtr, wantTenantCtr) {
		t.Fatalf("tenant RowIdCounterKey = %x, want %x", tenantCtr, wantTenantCtr)
	}
	tableID, kt, err = tablekey.DecodeRowIdCounterKey(tenantCtr, testTenantType)
	if id, ok := kt.ID(); err != nil || tableID != 7 || !ok || id != "t1" {
		t.Fatalf("DecodeRowIdCounterKey(tenant) = %d, %q (%v), %v", tableID, id, ok, err)
	}
	if !span(tablekey.RowIdCounterSpan(7, keyspace.ForTenant(testTenantType, "t1").Scope())).Contains(tenantCtr) {
		t.Fatalf("RowIdCounterSpan(t1) does not contain tenantCtr")
	}
	if span(tablekey.RowIdCounterSpan(7, keyspace.ForTenant(testTenantType, "t2").Scope())).Contains(tenantCtr) {
		t.Fatalf("RowIdCounterSpan(t2) contains t1 counter")
	}
	if !tablekey.RowIdCounterGroupSpan(7).Contains(tenantCtr) || tablekey.RowIdCounterGroupSpan(8).Contains(tenantCtr) {
		t.Fatalf("RowIdCounterGroupSpan mismatch")
	}

	// Shared and TENANT KEY row_id_map, verifying ordering across uint64 boundaries.
	rowIDs := []uint64{0, 1, 247, 248, 4095, 4096, 1 << 20, math.MaxUint64 - 1, math.MaxUint64}
	for _, tc := range []struct {
		name      string
		tenant    keyspace.Tenant
		hasTenant bool
	}{
		{"shared", keyspace.NoTenant(), false},
		{"tenant", keyspace.ForTenant(testTenantType, "acme"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prev []byte
			s := span(tablekey.RowIdMapSpan(11, tc.tenant.Scope()))
			g := tablekey.RowIdMapGroupSpan(11)
			// DecodeRowIdMapPrefix must accept both the span start (no row ID) and full keys.
			pTable, pTenant, pRest, err := tablekey.DecodeRowIdMapPrefix(s.Start, tc.tenant.TypeID())
			if err != nil || pTable != 11 || pTenant != tc.tenant || len(pRest) != 0 {
				t.Fatalf("DecodeRowIdMapPrefix(span.Start) = %d, %v, %x, %v", pTable, pTenant, pRest, err)
			}
			for _, rid := range rowIDs {
				k := key(tablekey.RowIdMapKey(11, tc.tenant, ids.RowID(rid)))
				if !s.Contains(k) || !g.Contains(k) {
					t.Fatalf("RowIdMapKey(%d) outside span", rid)
				}
				if prev != nil && bytes.Compare(prev, k) >= 0 {
					t.Fatalf("RowIdMapKey(%d) did not sort after previous key", rid)
				}
				prev = k
				gotTable, gotTenant, gotRowID, err := tablekey.DecodeRowIdMapKey(k, tc.tenant.TypeID())
				if err != nil || gotTable != 11 || gotTenant != tc.tenant || gotRowID != ids.RowID(rid) {
					t.Fatalf("DecodeRowIdMapKey(%d) = %d, %v, %d, %v", rid, gotTable, gotTenant, gotRowID, err)
				}
				pTable, pTenant, pRest, err = tablekey.DecodeRowIdMapPrefix(k, tc.tenant.TypeID())
				if err != nil || pTable != 11 || pTenant != tc.tenant || len(pRest) == 0 {
					t.Fatalf("DecodeRowIdMapPrefix(full) = %d, %v, %x, %v", pTable, pTenant, pRest, err)
				}
			}
		})
	}

	// Corrupt row_id_counter and row_id_map keys are rejected.
	if _, _, err := tablekey.DecodeRowIdCounterKey(append(sharedCtr, 0x00), 0); err == nil {
		t.Fatal("DecodeRowIdCounterKey accepted trailing byte")
	}
	if _, _, _, err := tablekey.DecodeRowIdMapKey(span(tablekey.RowIdMapSpan(11, keyspace.NoTenant().Scope())).Start, 0); err == nil {
		t.Fatal("DecodeRowIdMapKey accepted key without row ID")
	}
	fullMap := key(tablekey.RowIdMapKey(11, keyspace.NoTenant(), 5))
	if _, _, _, err := tablekey.DecodeRowIdMapKey(append(fullMap, 0x01), 0); err == nil {
		t.Fatal("DecodeRowIdMapKey accepted trailing byte")
	}
	if _, _, _, err := tablekey.DecodeRowIdMapPrefix(keys.TableRow.Tag(), 0); err == nil {
		t.Fatal("DecodeRowIdMapPrefix accepted wrong tag")
	}
}

func TestBitmapForwardAndReverseKeyRoundTrips(t *testing.T) {
	key := must[[]byte](t)
	span := must[keyspace.Span](t)

	// Verify chunk math helpers.
	for _, rid := range []uint64{0, 1, 4095, 4096, 4097, 1<<32 + 1234, math.MaxUint64} {
		cid := tablekey.BitmapChunkID(ids.RowID(rid))
		off := tablekey.BitmapChunkOffset(ids.RowID(rid))
		if off >= tablekey.BitmapChunkBits {
			t.Fatalf("BitmapChunkOffset(%d) = %d >= %d", rid, off, tablekey.BitmapChunkBits)
		}
		if got := tablekey.BitmapRowID(cid, off); got != ids.RowID(rid) {
			t.Fatalf("BitmapRowID(%d, %d) = %d, want %d", cid, off, got, rid)
		}
	}

	// Exact byte layout check (guards against silent format drift).
	fwdInt := key(tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 5))
	wantFwdInt := []byte{0x02, 0x07, 0x02, 0x00, 0x00, 0x80, 0, 0, 0, 0, 0, 0, 0x01, 0x05}
	if !bytes.Equal(fwdInt, wantFwdInt) {
		t.Fatalf("BitmapForwardKey(Int64(1), chunk 5) = %x, want %x", fwdInt, wantFwdInt)
	}
	fwdNull := key(tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapNull(), 5))
	wantFwdNull := []byte{0x02, 0x07, 0x02, 0x00, 0x01, 0x05}
	if !bytes.Equal(fwdNull, wantFwdNull) {
		t.Fatalf("BitmapForwardKey(NULL, chunk 5) = %x, want %x", fwdNull, wantFwdNull)
	}
	revKey := key(tablekey.BitmapReverseKey(7, 2, keyspace.NoTenant(), 42))
	wantRevKey := []byte{0x02, 0x07, 0x02, 0x01, 42}
	if !bytes.Equal(revKey, wantRevKey) {
		t.Fatalf("BitmapReverseKey(42) = %x, want %x", revKey, wantRevKey)
	}

	// Ordering: non-NULL values sort ascending, NULL sorts after non-NULL,
	// and reverse (0x01) keys sort strictly after all forward (0x00) keys.
	vals := []tablekey.BitmapValue{
		tablekey.BitmapOf(tablekey.String("")),
		tablekey.BitmapOf(tablekey.String("\x00")),
		tablekey.BitmapOf(tablekey.String("a")),
		tablekey.BitmapOf(tablekey.String("a\x00b")),
		tablekey.BitmapOf(tablekey.String("ab")),
		tablekey.BitmapOf(tablekey.String("z")),
		tablekey.BitmapNull(),
	}
	chunks := []uint64{0, 1, 248, 1 << 20}
	for _, tc := range []struct {
		name      string
		tenant    keyspace.Tenant
		hasTenant bool
	}{
		{"shared", keyspace.NoTenant(), false},
		{"tenant", keyspace.ForTenant(testTenantType, "t1"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fwdSpan := span(tablekey.BitmapForwardSpan(9, 3, tc.tenant))
			revSpan := span(tablekey.BitmapReverseSpan(9, 3, tc.tenant))
			idxSpan := span(tablekey.IndexEntrySpan(9, 3, tc.tenant.Scope()))
			if bytes.Compare(fwdSpan.End, revSpan.Start) > 0 {
				t.Fatalf("forward span %x..%x overlaps reverse span %x..%x", fwdSpan.Start, fwdSpan.End, revSpan.Start, revSpan.End)
			}

			var prev []byte
			for _, v := range vals {
				valSpan := span(tablekey.BitmapForwardValueSpan(9, 3, tc.tenant, v))
				for _, cid := range chunks {
					k := key(tablekey.BitmapForwardKey(9, 3, tc.tenant, v, ids.ChunkID(cid)))
					if !fwdSpan.Contains(k) || !valSpan.Contains(k) || !idxSpan.Contains(k) {
						t.Fatalf("forward key outside expected spans")
					}
					if revSpan.Contains(k) {
						t.Fatalf("forward key inside reverse span")
					}
					if prev != nil && bytes.Compare(prev, k) >= 0 {
						t.Fatalf("forward key order violated: %x >= %x", prev, k)
					}
					prev = k
					gotTable, gotIdx, gotTenant, gotVal, gotCID, err := tablekey.DecodeBitmapForwardKey(k, tc.tenant.TypeID(), tablekey.StringKind)
					if err != nil || gotTable != 9 || gotIdx != 3 || gotTenant != tc.tenant || gotVal != v || gotCID != ids.ChunkID(cid) {
						t.Fatalf("DecodeBitmapForwardKey = %d, %d, %v, %v, %d, %v", gotTable, gotIdx, gotTenant, gotVal, gotCID, err)
					}
				}
			}

			for _, rid := range []uint64{1, 4096, math.MaxUint64} {
				rk := key(tablekey.BitmapReverseKey(9, 3, tc.tenant, ids.RowID(rid)))
				if !revSpan.Contains(rk) || !idxSpan.Contains(rk) {
					t.Fatalf("reverse key outside expected spans")
				}
				if fwdSpan.Contains(rk) {
					t.Fatalf("reverse key inside forward span")
				}
				if bytes.Compare(prev, rk) >= 0 {
					t.Fatalf("reverse key did not sort after forward keys")
				}
				prev = rk
				gotTable, gotIdx, gotTenant, gotRID, err := tablekey.DecodeBitmapReverseKey(rk, tc.tenant.TypeID())
				if err != nil || gotTable != 9 || gotIdx != 3 || gotTenant != tc.tenant || gotRID != ids.RowID(rid) {
					t.Fatalf("DecodeBitmapReverseKey = %d, %d, %v, %d, %v", gotTable, gotIdx, gotTenant, gotRID, err)
				}
			}
		})
	}

	// Range span checks: excludes NULL and reverse keys, obeys inclusive/exclusive bounds.
	allNonNull := span(tablekey.BitmapForwardRangeSpan(9, 3, keyspace.ForTenant(testTenantType, "t1"), nil, nil))
	if !allNonNull.Contains(key(tablekey.BitmapForwardKey(9, 3, keyspace.ForTenant(testTenantType, "t1"), tablekey.BitmapOf(tablekey.Int64(0)), 0))) {
		t.Fatal("BitmapForwardRangeSpan(nil, nil) missed non-NULL key")
	}
	if allNonNull.Contains(key(tablekey.BitmapForwardKey(9, 3, keyspace.ForTenant(testTenantType, "t1"), tablekey.BitmapNull(), 0))) {
		t.Fatal("BitmapForwardRangeSpan(nil, nil) included NULL key")
	}
	if allNonNull.Contains(key(tablekey.BitmapReverseKey(9, 3, keyspace.ForTenant(testTenantType, "t1"), 1))) {
		t.Fatal("BitmapForwardRangeSpan(nil, nil) included reverse key")
	}

	bounded := span(tablekey.BitmapForwardRangeSpan(
		9, 3, keyspace.NoTenant(),
		[]tablekey.EntryBound{{Value: tablekey.Int64(10), Inclusive: false}},
		[]tablekey.EntryBound{{Value: tablekey.Int64(20), Inclusive: true}},
	))
	for _, tc := range []struct {
		v    int64
		want bool
	}{
		{9, false},
		{10, false},
		{11, true},
		{20, true},
		{21, false},
	} {
		k := key(tablekey.BitmapForwardKey(9, 3, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(tc.v)), 7))
		if got := bounded.Contains(k); got != tc.want {
			t.Errorf("bounded range Contains(%d) = %v, want %v", tc.v, got, tc.want)
		}
	}

	// Cross-direction and malformed keys are rejected.
	if _, _, _, _, _, err := tablekey.DecodeBitmapForwardKey(revKey, 0, tablekey.Int64Kind); err == nil {
		t.Fatal("DecodeBitmapForwardKey accepted reverse key")
	}
	if _, _, _, _, err := tablekey.DecodeBitmapReverseKey(fwdInt, 0); err == nil {
		t.Fatal("DecodeBitmapReverseKey accepted forward key")
	}
	if _, _, _, _, _, err := tablekey.DecodeBitmapForwardKey(append(fwdInt, 0x00), 0, tablekey.Int64Kind); err == nil {
		t.Fatal("DecodeBitmapForwardKey accepted trailing byte")
	}
	if _, _, _, _, err := tablekey.DecodeBitmapReverseKey(append(revKey, 0x00), 0); err == nil {
		t.Fatal("DecodeBitmapReverseKey accepted trailing byte")
	}
	if _, err := tablekey.BitmapForwardKeyEncoded(7, 2, keyspace.NoTenant(), nil, 0); err == nil {
		t.Fatal("BitmapForwardKeyEncoded accepted empty encodedVal")
	}
	if _, err := tablekey.BitmapForwardKeyEncoded(7, 2, keyspace.NoTenant(), []byte{0x01, 0x02}, 0); err == nil {
		t.Fatal("BitmapForwardKeyEncoded accepted trailing byte on NULL")
	}
	if _, err := tablekey.BitmapForwardKeyEncoded(7, 2, keyspace.NoTenant(), []byte{0x02, 0x00}, 0); err == nil {
		t.Fatal("BitmapForwardKeyEncoded accepted invalid value mark")
	}
}

func TestBitmapReverseScalarAndArrayValueCodecs(t *testing.T) {
	// Scalar round-trip (non-NULL and NULL).
	for _, bv := range []tablekey.BitmapValue{
		tablekey.BitmapOf(tablekey.Int64(-42)),
		tablekey.BitmapOf(tablekey.String("hello\x00world")),
		tablekey.BitmapNull(),
	} {
		enc, err := tablekey.EncodeBitmapValue(bv)
		if err != nil {
			t.Fatalf("EncodeBitmapValue(%v): %v", bv, err)
		}
		kind := tablekey.Int64Kind
		if !bv.IsNull() {
			kind = bv.Value().Kind()
		}
		got, err := tablekey.DecodeBitmapScalarValue(enc, kind)
		if err != nil || got != bv {
			t.Fatalf("DecodeBitmapScalarValue = %v, %v, want %v", got, err, bv)
		}
		if _, err := tablekey.DecodeBitmapScalarValue(append(enc, 0x00), kind); err == nil {
			t.Fatalf("DecodeBitmapScalarValue accepted trailing byte")
		}
	}

	// Empty Array(T).
	emptyEnc, err := tablekey.EncodeBitmapReverseArrayValues(nil)
	if err != nil {
		t.Fatalf("EncodeBitmapReverseArrayValues(nil): %v", err)
	}
	gotEmpty, err := tablekey.DecodeBitmapReverseArrayValues(emptyEnc, tablekey.StringKind)
	if err != nil || len(gotEmpty) != 0 {
		t.Fatalf("DecodeBitmapReverseArrayValues(empty) = %v, %v", gotEmpty, err)
	}

	// Unsorted Array(T) with duplicates -> sorted distinct output.
	input := []tablekey.Value{
		tablekey.String("c"),
		tablekey.String("a"),
		tablekey.String("b"),
		tablekey.String("a"),
		tablekey.String(""),
		tablekey.String("b"),
	}
	arrEnc, err := tablekey.EncodeBitmapReverseArrayValues(input)
	if err != nil {
		t.Fatalf("EncodeBitmapReverseArrayValues: %v", err)
	}
	gotVals, err := tablekey.DecodeBitmapReverseArrayValues(arrEnc, tablekey.StringKind)
	if err != nil {
		t.Fatalf("DecodeBitmapReverseArrayValues: %v", err)
	}
	wantVals := []tablekey.Value{
		tablekey.String(""),
		tablekey.String("a"),
		tablekey.String("b"),
		tablekey.String("c"),
	}
	if !slices.Equal(gotVals, wantVals) {
		t.Fatalf("DecodeBitmapReverseArrayValues = %v, want %v", gotVals, wantVals)
	}

	// Raw encoded slices match EncodeBitmapValue for each distinct element.
	gotRaw, err := tablekey.DecodeBitmapReverseArrayEncoded(arrEnc)
	if err != nil || len(gotRaw) != len(wantVals) {
		t.Fatalf("DecodeBitmapReverseArrayEncoded = %d elems, %v", len(gotRaw), err)
	}
	for i, w := range wantVals {
		we, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(w))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotRaw[i], we) {
			t.Fatalf("raw elem %d = %x, want %x", i, gotRaw[i], we)
		}
	}

	// Corrupt Array(T) encodings must be rejected.
	elemA, _ := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.String("a")))
	elemB, _ := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.String("b")))
	buildRaw := func(elems ...[]byte) []byte {
		b := keyenc.AppendUint(nil, uint64(len(elems)))
		for _, e := range elems {
			b = keyenc.AppendUint(b, uint64(len(e)))
			b = append(b, e...)
		}
		return b
	}
	corrupt := []struct {
		name string
		data []byte
	}{
		{"empty input", nil},
		{"trailing byte after empty array", []byte{0x00, 0x01}},
		{"count larger than buffer", []byte{0x05, 0x01}},
		{"unsorted elements", buildRaw(elemB, elemA)},
		{"duplicate elements", buildRaw(elemA, elemA)},
		{"NULL element inside array", buildRaw([]byte{0x01})},
		{"truncated element", arrEnc[:len(arrEnc)-1]},
		{"trailing byte after valid array", append(slices.Clone(arrEnc), 0x00)},
	}
	for _, tc := range corrupt {
		if _, err := tablekey.DecodeBitmapReverseArrayEncoded(tc.data); err == nil {
			t.Errorf("DecodeBitmapReverseArrayEncoded accepted corrupt case %q", tc.name)
		}
	}
}

// MayBeBitmapForwardKey is true for each forward key, with a tenant or
// without one, and false for the keys of other kinds and for the reverse keys
// that no forward key can be.
func TestMayBeBitmapForwardKey(t *testing.T) {
	key := must[[]byte](t)
	r := rand.New(rand.NewPCG(1, 2))
	tenants := []keyspace.Tenant{keyspace.NoTenant()}
	for i := range 40 {
		tenants = append(tenants, keyspace.ForTenant(testTenantType, fmt.Sprintf("t%d", i)))
	}
	chunks := []uint64{0, 1, 0xf7, 0xf8, 4095, 1 << 40, uint64(tablekey.BitmapChunkID(math.MaxUint64))}
	for range 3000 {
		var val tablekey.BitmapValue
		switch r.IntN(3) {
		case 0:
			val = tablekey.BitmapNull()
		case 1:
			val = tablekey.BitmapOf(tablekey.Int64(int64(r.Uint64())))
		default:
			b := make([]byte, r.IntN(6))
			for i := range b {
				b[i] = byte(r.IntN(3))
			}
			val = tablekey.BitmapOf(tablekey.String(string(b)))
		}
		tn := tenants[r.IntN(len(tenants))]
		fwd := key(tablekey.BitmapForwardKey(ids.ObjectID(r.Uint64N(300)), ids.IndexID(r.Uint64N(300)), tn, val, ids.ChunkID(chunks[r.IntN(len(chunks))])))
		if !tablekey.MayBeBitmapForwardKey(fwd) {
			t.Fatalf("MayBeBitmapForwardKey(%x) = false for a forward key", fwd)
		}
	}
	notForward := [][]byte{
		key(tablekey.TableRowKey(7, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})),
		key(tablekey.RowIdMapKey(7, keyspace.NoTenant(), 1)),
		key(tablekey.RowIdCounterKey(7, keyspace.NoTenant())),
		keys.IndexEntry.Tag(),
	}
	for _, tn := range tenants {
		if id, ok := tn.ID(); ok && keyspace.BucketOf(testTenantType, id) < 2 {
			continue
		}
		for _, row := range []uint64{0, 42, 0xf8, 4095, 1<<20 + 3, math.MaxUint64} {
			notForward = append(notForward, key(tablekey.BitmapReverseKey(7, 2, tn, ids.RowID(row))))
		}
	}
	for _, k := range notForward {
		if tablekey.MayBeBitmapForwardKey(k) {
			t.Errorf("MayBeBitmapForwardKey(%x) = true, want false", k)
		}
	}
}
