package tablekey_test

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// reverseRowIDs are row IDs at the edges of the lengths of their encodings,
// where a byte range between two keys is easiest to map to the wrong rows.
var reverseRowIDs = []uint64{
	0, 1, 2, 0xf6, 0xf7, 0xf8, 0xf9, 0xff, 0x100, 0x101, 0xfffe, 0xffff, 0x10000, 0x10001,
	1<<24 - 1, 1 << 24, 1<<32 - 1, 1 << 32, 1<<56 - 1, 1 << 56, math.MaxUint64 - 1, math.MaxUint64,
}

// The reverse prefix is the start of each reverse key of its table, index,
// and tenant, and of no other key. The span of the rows from one row ID up
// to another holds the keys of those rows, and not the keys of the rows next
// to them.
func TestTheReversePrefixAndTheSpanOfRowsHoldTheReverseKeys(t *testing.T) {
	for _, tn := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant(testTenantType, "acme")} {
		prefix, err := tablekey.BitmapReversePrefix(7, 3, tn)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := tablekey.IndexEntryPrefix(7, 3, tn)
		if err != nil {
			t.Fatal(err)
		}
		if want := append(bytes.Clone(entry), 0x01); !bytes.Equal(prefix, want) {
			t.Fatalf("the reverse prefix is %x, want %x", prefix, want)
		}
		whole, err := tablekey.BitmapReverseSpan(7, 3, tn)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(whole.Start, prefix) {
			t.Fatalf("the reverse span starts at %x, want the reverse prefix %x", whole.Start, prefix)
		}
		key := func(rowID uint64) []byte {
			k, err := tablekey.BitmapReverseKey(7, 3, tn, ids.RowID(rowID))
			if err != nil {
				t.Fatal(err)
			}
			return k
		}
		for i, lo := range reverseRowIDs {
			for _, hi := range reverseRowIDs[i:] {
				span := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
				for _, r := range reverseRowIDs {
					k := key(r)
					if got, want := span.Contains(k), r >= lo && r <= hi; got != want {
						t.Fatalf("the span of the rows %d to %d holds the key of row %d: %t, want %t", lo, hi, r, got, want)
					}
					if !bytes.HasPrefix(k, prefix) {
						t.Fatalf("the reverse key %x does not begin with the reverse prefix %x", k, prefix)
					}
				}
			}
		}
		forward, err := tablekey.BitmapForwardKey(7, 3, tn, tablekey.BitmapOf(tablekey.Int64(1)), 0)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.HasPrefix(forward, prefix) {
			t.Fatalf("the forward key %x begins with the reverse prefix %x", forward, prefix)
		}
	}
	if _, err := tablekey.BitmapReversePrefix(7, 3, keyspace.ForTenant(testTenantType, "a\x00b")); err == nil {
		t.Fatal("a reverse prefix of a tenant ID with the end byte got no error")
	}
}

// The suffix of a reverse key decodes to its row ID. Bytes that are not the
// encoding of one row ID alone do not decode: no bytes, a cut encoding, an
// encoding with more bytes than its value needs, and an encoding with bytes
// after it.
func TestTheSuffixOfAReverseKeyDecodesToItsRowID(t *testing.T) {
	for _, r := range reverseRowIDs {
		suffix := tablekey.BitmapReverseRowSpan(nil, ids.RowID(r), ids.RowID(r)).Start
		got, ok := tablekey.DecodeBitmapReverseSuffix(suffix)
		if !ok || got != ids.RowID(r) {
			t.Fatalf("the suffix %x decodes to (%d, %t), want (%d, true)", suffix, got, ok, r)
		}
		if _, ok := tablekey.DecodeBitmapReverseSuffix(append(bytes.Clone(suffix), 0)); ok {
			t.Fatalf("the suffix %x with a byte after it decodes", suffix)
		}
		if len(suffix) > 1 {
			if _, ok := tablekey.DecodeBitmapReverseSuffix(suffix[:len(suffix)-1]); ok {
				t.Fatalf("the cut suffix %x decodes", suffix[:len(suffix)-1])
			}
		}
	}
	for _, bad := range [][]byte{nil, {}, {0xf8, 0x05}, {0xf9, 0x00, 0xff}, {0xff}} {
		if r, ok := tablekey.DecodeBitmapReverseSuffix(bad); ok {
			t.Fatalf("the bytes %x decode to the row %d", bad, r)
		}
	}
}

// The row IDs of the reverse keys in a range of bytes are exactly those
// from the first to the last that BitmapReverseRowRange gives, also when
// the ends of the range are bytes that no key has: a key cut short, a key
// with bytes after it, a key whose last byte grew, and bytes before or after
// every key of the prefix.
func TestTheRowsOfARangeOfBytesAreExact(t *testing.T) {
	prefix, err := tablekey.BitmapReversePrefix(9, 4, keyspace.ForTenant(testTenantType, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := tablekey.BitmapReversePrefix(9, 5, keyspace.ForTenant(testTenantType, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	key := func(r uint64) []byte { return tablekey.BitmapReverseRowSpan(prefix, ids.RowID(r), ids.RowID(r)).Start }
	rng := rand.New(rand.NewPCG(1519, 1))
	rows := append([]uint64(nil), reverseRowIDs...)
	for range 40 {
		rows = append(rows, rng.Uint64()>>(rng.IntN(64)))
	}
	var ends [][]byte
	ends = append(ends, nil, prefix[:len(prefix)-1], prefix, other, append(bytes.Clone(prefix), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff))
	for _, r := range rows {
		k := key(r)
		grown := bytes.Clone(k)
		grown[len(grown)-1]++
		ends = append(ends, k, k[:len(k)-1], append(bytes.Clone(k), 0), append(bytes.Clone(k), 0xff), grown)
	}
	in := func(k, lower, upper []byte) bool {
		return bytes.Compare(k, lower) >= 0 && (upper == nil || bytes.Compare(k, upper) < 0)
	}
	for _, lower := range ends {
		for _, upper := range ends {
			lo, hi, ok := tablekey.BitmapReverseRowRange(prefix, lower, upper)
			if ok {
				// The rows from lo to hi are in the range, and the rows
				// next to them are not. The order of the keys is the order
				// of the row IDs, so no other row is in it.
				if !in(key(uint64(lo)), lower, upper) || !in(key(uint64(hi)), lower, upper) || lo > hi {
					t.Fatalf("the range %x to %x gives the rows %d to %d, whose keys are not all in it", lower, upper, lo, hi)
				}
				if lo > 0 && in(key(uint64(lo-1)), lower, upper) {
					t.Fatalf("the range %x to %x holds the row %d before the first row %d that it gives", lower, upper, lo-1, lo)
				}
				if hi < math.MaxUint64 && in(key(uint64(hi+1)), lower, upper) {
					t.Fatalf("the range %x to %x holds the row %d after the last row %d that it gives", lower, upper, hi+1, hi)
				}
			}
			for _, r := range rows {
				if got, want := ok && ids.RowID(r) >= lo && ids.RowID(r) <= hi, in(key(r), lower, upper); got != want {
					t.Fatalf("the range %x to %x gives (%d, %d, %t), and holds the row %d: %t", lower, upper, lo, hi, ok, r, want)
				}
			}
		}
	}
}
