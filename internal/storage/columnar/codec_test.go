package columnar

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// TestPackedArraysGiveBackEachValue packs random values of each width, and
// reads them back.
func TestPackedArraysGiveBackEachValue(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for width := range uint8(65) {
		for _, n := range []int{0, 1, 7, 8, 9, 63, 64, 65, 1000} {
			vs := make([]uint64, n)
			for i := range vs {
				vs[i] = r.Uint64()
				if width < 64 {
					vs[i] &= 1<<width - 1
				}
			}
			b := appendPacked([]byte{0xAA}, vs, width)
			if len(b) != 1+packedLen(n, width) {
				t.Fatalf("%d values of %d bits take %d bytes, want %d", n, width, len(b)-1, packedLen(n, width))
			}
			if err := checkPacked(b[1:], n, width); err != nil {
				t.Fatalf("%d values of %d bits: %v", n, width, err)
			}
			u := unpacker{b: b[1:], width: width}
			for i, v := range vs {
				if got := u.next(); got != v {
					t.Fatalf("the value %d of %d bits is %#x, want %#x", i, width, got, v)
				}
			}
			if rem := n * int(width) % 8; rem != 0 {
				b[len(b)-1] |= 1 << 7
				if err := checkPacked(b[1:], n, width); err == nil {
					t.Fatalf("%d values of %d bits with a bit set after the last value pass the check", n, width)
				}
			}
		}
	}
}

// randomBlock returns a block of rows rows of the codec c, with NULL values
// and, for STRING, oversized values, as a writer fills it.
func randomBlock(r *rand.Rand, c codec, rows, distinct int) *block {
	b := &block{codec: c, rows: rows}
	sys := c == codecRowID || c == codecPK || c == codecKVBytes
	var prev ids.RowID
	for i := range rows {
		null := !sys && r.IntN(8) == 0
		if null {
			b.nulls.set(i)
			b.nullCount++
		}
		switch c {
		case codecBool:
			b.bools = append(b.bools, !null && r.IntN(2) == 0)
		case codecInt64:
			b.i64 = append(b.i64, nonNull(int64(r.Uint64()>>uint(r.IntN(64))), null))
		case codecUint64:
			b.u64 = append(b.u64, nonNull(r.Uint64()>>uint(r.IntN(64)), null))
		case codecKVBytes:
			b.u64 = append(b.u64, uint64(r.Uint32()>>uint(r.IntN(32))))
		case codecRowID:
			prev += 1 + ids.RowID(r.IntN(5))
			if r.IntN(100) == 0 {
				prev = 1 + ids.RowID(r.IntN(10))
			}
			b.rowIDs = append(b.rowIDs, prev)
		case codecFloat64:
			b.f64 = append(b.f64, nonNull(float64(r.IntN(100000))/100, null))
		case codecDecimal:
			b.scale = 4
			b.dec = append(b.dec, nonNull(colpart.Decimal128{Hi: int64(r.Uint64()), Lo: r.Uint64()}, null))
		case codecBytes16:
			b.b16 = append(b.b16, nonNull([16]byte{byte(r.Uint32()), 1, 2, byte(i)}, null))
		case codecString, codecPK:
			switch {
			case null:
				appendStr(b, nil)
			case c == codecString && r.IntN(20) == 0:
				b.oversized.set(i)
				b.oversizedCount++
				appendStr(b, nil)
			default:
				appendStr(b, []byte(fmt.Sprintf("v%d", r.IntN(distinct))))
			}
		}
	}
	return b
}

// sameBlock reports whether two blocks hold the same rows.
func sameBlock(a, b *block) bool {
	if a.codec != b.codec || a.rows != b.rows || a.nulls != b.nulls || a.oversized != b.oversized || a.scale != b.scale {
		return false
	}
	for i := range a.rows {
		switch a.codec {
		case codecBool:
			if a.bools[i] != b.bools[i] {
				return false
			}
		case codecInt64:
			if a.i64[i] != b.i64[i] {
				return false
			}
		case codecUint64, codecKVBytes:
			if a.u64[i] != b.u64[i] {
				return false
			}
		case codecRowID:
			if a.rowIDs[i] != b.rowIDs[i] {
				return false
			}
		case codecFloat64:
			if math.Float64bits(a.f64[i]) != math.Float64bits(b.f64[i]) {
				return false
			}
		case codecDecimal:
			if a.dec[i] != b.dec[i] {
				return false
			}
		case codecBytes16:
			if a.b16[i] != b.b16[i] {
				return false
			}
		case codecString, codecPK:
			if !bytes.Equal(a.str(i), b.str(i)) {
				return false
			}
		}
	}
	return true
}

var allCodecs = []codec{codecBool, codecInt64, codecUint64, codecFloat64, codecDecimal, codecBytes16, codecString, codecRowID, codecPK, codecKVBytes}

// TestEachCodecGivesBackEachRow encodes random blocks of each codec, decodes
// them, and checks the rows and that a second encoding gives the same bytes.
func TestEachCodecGivesBackEachRow(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 2))
	for _, c := range allCodecs {
		for _, rows := range []int{1, 2, 100, colpart.RowGroupRows} {
			for _, distinct := range []int{1, 3, 1 << 20} {
				want := randomBlock(r, c, rows, distinct)
				raw, err := appendBlock(nil, want)
				if err != nil {
					t.Fatal(err)
				}
				var got block
				if err := decodeBlock(raw, c, rows, &got); err != nil {
					t.Fatalf("codec %d, %d rows, %d distinct: %v", c, rows, distinct, err)
				}
				if !sameBlock(want, &got) {
					t.Fatalf("codec %d, %d rows, %d distinct: the rows differ", c, rows, distinct)
				}
				again, err := appendBlock(nil, &got)
				if err != nil || !bytes.Equal(again, raw) {
					t.Fatalf("codec %d, %d rows: a second encoding gives other bytes (%v)", c, rows, err)
				}
			}
		}
	}
}

// TestStringsTakeTheDictionaryWhenItIsSmaller checks the choice of the
// encoding of strings, and that the decoder refuses the other one.
func TestStringsTakeTheDictionaryWhenItIsSmaller(t *testing.T) {
	strs := func(vs ...string) *block {
		b := &block{codec: codecString, rows: len(vs)}
		for _, v := range vs {
			appendStr(b, []byte(v))
		}
		return b
	}
	for _, tc := range []struct {
		vs   []string
		mode byte
	}{
		{[]string{"a", "b", "a", "a", "a"}, strDict},
		{[]string{"a", "b", "a", "b"}, strPlain},
		{[]string{"a"}, strPlain},
		{[]string{"x", "x", "x"}, strDict},
	} {
		raw, err := appendBlock(nil, strs(tc.vs...))
		if err != nil {
			t.Fatal(err)
		}
		if raw[1] != tc.mode {
			t.Errorf("the strings %q take the mode %d, want %d", tc.vs, raw[1], tc.mode)
		}
		other := appendStrings([]byte{0}, toBytes(tc.vs), tc.mode == strPlain)
		if tc.mode == strDict {
			other = appendStrings([]byte{0}, toBytes(tc.vs), false)
		}
		if bytes.Equal(other, raw) {
			continue
		}
		var b block
		if err := decodeBlock(other, codecString, len(tc.vs), &b); err == nil {
			t.Errorf("the decoder takes the strings %q in the mode %d", tc.vs, other[1])
		}
	}
	// The primary keys never take the dictionary.
	pks := strs("k", "k", "k", "k")
	pks.codec = codecPK
	raw, _ := appendBlock(nil, pks)
	if raw[1] != strPlain {
		t.Errorf("four equal primary keys take the mode %d, want strPlain", raw[1])
	}
	dict := appendStrings([]byte{0}, toBytes([]string{"k", "k", "k", "k"}), true)
	var b block
	if err := decodeBlock(dict, codecPK, 4, &b); err == nil {
		t.Error("the decoder takes primary keys in a dictionary")
	}
}

func toBytes(vs []string) [][]byte {
	out := make([][]byte, len(vs))
	for i, v := range vs {
		out[i] = []byte(v)
	}
	return out
}

// TestAStringOfMoreThan256BytesIsOversized writes STRING values of 256 and
// 257 bytes, and checks that the file holds the first and marks the second,
// whose 64-byte prefix still bounds the ZoneMap.
func TestAStringOfMoreThan256BytesIsOversized(t *testing.T) {
	at256 := bytes.Repeat([]byte("m"), colpart.MaxStringBytes)
	low := append(bytes.Repeat([]byte("a"), 100), bytes.Repeat([]byte("z"), 157)...)
	high := append(bytes.Repeat([]byte("y"), 100), bytes.Repeat([]byte("b"), 157)...)
	cols := []colpart.Column{{ID: 7, Kind: colpart.KindString}}
	rows := []colpart.Row{
		{RowID: 1, PK: []byte("1"), Values: []colpart.Value{{String: at256}}},
		{RowID: 2, PK: []byte("2"), Values: []colpart.Value{{String: low}}},
		{RowID: 3, PK: []byte("3"), Values: []colpart.Value{{String: high}}},
		{RowID: 4, PK: []byte("4"), Values: []colpart.Value{{Null: true}}},
	}
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	seal(t, s, 10, cols, rows)
	snap := s.Snapshot()
	defer snap.Close()
	got := readTable(t, snap, 10, []ids.ColumnID{7})
	if !bytes.Equal(got[0].Values[0].String, at256) || got[0].oversized[0] {
		t.Errorf("a value of 256 bytes reads as %d bytes, oversized %v", len(got[0].Values[0].String), got[0].oversized[0])
	}
	for i := 1; i <= 2; i++ {
		if !got[i].oversized[0] || len(got[i].Values[0].String) != 0 {
			t.Errorf("a value of 257 bytes reads as %d bytes, oversized %v", len(got[i].Values[0].String), got[i].oversized[0])
		}
	}
	if !got[3].Values[0].Null || got[3].oversized[0] {
		t.Error("a NULL STRING does not read as NULL")
	}
	z, ok := snap.TableProjection(10).Parts()[0].ZoneMap(0, 7)
	wantMax := append(bytes.Repeat([]byte("y"), 64-1), 'z')
	if !ok || !z.MinMax.IsSome() || z.NullCount != 1 || z.OversizedCount != 2 || !bytes.Equal(zoneRange(z).Min, low[:64]) || !bytes.Equal(zoneRange(z).Max, wantMax) {
		t.Errorf("the ZoneMap is %+v, want the Min %q and the Max %q", z, low[:64], wantMax)
	}

	// A Row Group of only oversized values and NULL values still has a
	// Min and a Max.
	only := []colpart.Row{{RowID: 1, PK: []byte("1"), Values: []colpart.Value{{String: high}}}, {RowID: 2, PK: []byte("2"), Values: []colpart.Value{{Null: true}}}}
	seal(t, s, 11, cols, only)

	// A 64-byte prefix marked Oversized (from an external row_cell mark) must
	// raise its last non-0xFF byte so actual strings stay <= ZoneMap.Max.
	prefix64 := bytes.Repeat([]byte("a"), colpart.ZoneStringBoundBytes)
	fullOversized := append(bytes.Clone(prefix64), bytes.Repeat([]byte("z"), 300)...)
	seal(t, s, 13, cols, []colpart.Row{
		{RowID: 1, PK: []byte("1"), Values: []colpart.Value{{Oversized: true, String: prefix64}}},
	})
	snapZ := s.Snapshot()
	defer snapZ.Close()
	z13, ok := snapZ.TableProjection(13).Parts()[0].ZoneMap(0, 7)
	want13 := append(bytes.Repeat([]byte("a"), colpart.ZoneStringBoundBytes-1), 'b')
	if !ok || !z13.MinMax.IsSome() || z13.OversizedCount != 1 || !bytes.Equal(zoneRange(z13).Min, prefix64) || !bytes.Equal(zoneRange(z13).Max, want13) {
		t.Fatalf("oversized mark prefix ZoneMap = %+v, want Min=%q Max=%q", z13, prefix64, want13)
	}
	if bytes.Compare(fullOversized, zoneRange(z13).Max) > 0 {
		t.Fatalf("actual oversized string exceeds ZoneMap.Max %q", zoneRange(z13).Max)
	}
	snap2 := s.Snapshot()
	defer snap2.Close()
	z, _ = snap2.TableProjection(11).Parts()[0].ZoneMap(0, 7)
	if !z.MinMax.IsSome() || !bytes.Equal(zoneRange(z).Min, high[:64]) || !bytes.Equal(zoneRange(z).Max, wantMax) {
		t.Errorf("the ZoneMap of an oversized value alone is %+v", z)
	}
	// A Row Group of only NULL values has none.
	seal(t, s, 12, cols, only[1:])
	snap3 := s.Snapshot()
	defer snap3.Close()
	if z, _ = snap3.TableProjection(12).Parts()[0].ZoneMap(0, 7); z.MinMax.IsSome() || z.NullCount != 1 {
		t.Errorf("the ZoneMap of a NULL value alone is %+v", z)
	}
}

// TestZoneMapsOrderFloatsAsSQL checks that -0 and +0 give one bound, so that
// a filter on 0 does not skip a Row Group of -0.
func TestZoneMapsOrderFloatsAsSQL(t *testing.T) {
	cols := []colpart.Column{{ID: 4, Kind: colpart.KindFloat64}}
	rows := []colpart.Row{{RowID: 1, PK: []byte("1"), Values: []colpart.Value{{Float64: math.Copysign(0, -1)}}}}
	var h halts
	s := openStore(t, vfs.NewMem(), nil, h.options())
	seal(t, s, 10, cols, rows)
	snap := s.Snapshot()
	defer snap.Close()
	z, _ := snap.TableProjection(10).Parts()[0].ZoneMap(0, 4)
	if zero := colpart.Float64Bound(0); !bytes.Equal(zoneRange(z).Min, zero) || !bytes.Equal(zoneRange(z).Max, zero) {
		t.Errorf("a Row Group of -0 has the bounds %x and %x, want %x", zoneRange(z).Min, zoneRange(z).Max, zero)
	}
	got := readTable(t, snap, 10, []ids.ColumnID{4})
	if !math.Signbit(got[0].Values[0].Float64) {
		t.Error("-0 reads back without its sign")
	}
}

// TestReadIsTheSameWithAndWithoutTheCache reads a table twice through one
// cache, and through a cache too small for any chunk, and compares.
func TestReadIsTheSameWithAndWithoutTheCache(t *testing.T) {
	rows := genRows(rand.New(rand.NewPCG(3, 1)), genOptions{tenants: 2, perTenant: 5000, distinct: 10, longEvery: 50})
	for _, capacity := range []int64{DefaultCacheBytes, 1} {
		var h halts
		opts := h.options()
		opts.Cache = NewChunkCache(capacity)
		s := openStore(t, vfs.NewMem(), nil, opts)
		seal(t, s, 10, allColumns, rows)
		snap := s.Snapshot()
		first := readTable(t, snap, 10, columnIDs(allColumns))
		cached := opts.Cache.Bytes()
		second := readTable(t, snap, 10, columnIDs(allColumns))
		snap.Close()
		checkRows(t, rows, first)
		checkRows(t, rows, second)
		if capacity == 1 && cached != 0 {
			t.Errorf("a cache of 1 byte holds %d bytes", cached)
		}
		if capacity > 1 && (cached == 0 || opts.Cache.Bytes() != cached) {
			t.Errorf("a second read changed the bytes of the cache from %d to %d", cached, opts.Cache.Bytes())
		}
	}
}
