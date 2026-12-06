package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// partKey is one columnar_part key and the parts that built it.
type partKey struct {
	table uint64
	day   int32
	hash  [sha256.Size]byte
	key   []byte
}

// someParts returns the keys of the parts of the tables around 0xf7, where
// the encoding of a table ID gets one byte longer, for days at the ends of
// the range of a day and around 0, each with a few hashes.
func someParts() []partKey {
	var out []partKey
	for _, table := range []uint64{1, 0xf7, 0xf8} {
		for _, day := range []int32{math.MinInt32, -1, 0, 1, 20_000, math.MaxInt32} {
			for _, h := range []string{"", "a", "b"} {
				hash := sha256.Sum256([]byte(h))
				out = append(out, partKey{table, day, hash, keyspace.ColumnarPartKey(table, day, hash)})
			}
		}
	}
	return out
}

func TestAColumnarPartKeyDecodesToItsParts(t *testing.T) {
	for _, p := range someParts() {
		table, day, hash, err := keyspace.DecodeColumnarPartKey(p.key)
		if err != nil || table != p.table || day != p.day || hash != p.hash {
			t.Errorf("DecodeColumnarPartKey(%x) = %d, %d, %x, %v, want %d, %d, %x", p.key, table, day, hash, err, p.table, p.day, p.hash)
		}
		if kind, id, ok := keyspace.GroupID(p.key); kind != keys.ColumnarPart || id != p.table || !ok {
			t.Errorf("GroupID(%x) = %s, %d, %v, want columnar_part, %d", p.key, kind.Name(), id, ok, p.table)
		}
		if got, want := p.key[:keyspace.Group(p.key)], keyspace.ColumnarPartPrefix(p.table); !bytes.Equal(got, want) {
			t.Errorf("the group of %x is %x, want the prefix of the table %x", p.key, got, want)
		}
	}
}

// The keys of the parts are in the order of the table, then of the day, and
// then of the hash, so the parts of one day are next to each other.
func TestTheColumnarPartKeysAreInTheOrderOfTheirDays(t *testing.T) {
	parts := someParts()
	byKey := slices.Clone(parts)
	slices.SortFunc(byKey, func(a, b partKey) int { return bytes.Compare(a.key, b.key) })
	byParts := slices.Clone(parts)
	slices.SortFunc(byParts, func(a, b partKey) int {
		switch {
		case a.table != b.table:
			return cmpUint(a.table, b.table)
		case a.day != b.day:
			return cmpUint(uint64(int64(a.day)-math.MinInt32), uint64(int64(b.day)-math.MinInt32))
		}
		return bytes.Compare(a.hash[:], b.hash[:])
	})
	for i := range byKey {
		if !bytes.Equal(byKey[i].key, byParts[i].key) {
			t.Fatalf("position %d: the order of the keys has the part (%d, %d, %x), and the order of the parts has (%d, %d, %x)", i, byKey[i].table, byKey[i].day, byKey[i].hash, byParts[i].table, byParts[i].day, byParts[i].hash)
		}
	}
}

func cmpUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func TestTheRangeOfADayHoldsOnlyTheColumnarPartsOfTheDay(t *testing.T) {
	parts := someParts()
	for _, own := range parts {
		span := keyspace.ColumnarPartDaySpan(own.table, own.day)
		for _, p := range parts {
			if got, want := span.Contains(p.key), p.table == own.table && p.day == own.day; got != want {
				t.Errorf("the range of the day %d of the table %d holds the part of the day %d of the table %d: %v, want %v", own.day, own.table, p.day, p.table, got, want)
			}
		}
		if group := keyspace.ColumnarPartGroupSpan(own.table); !group.Contains(span.Start) || bytes.Compare(span.End, group.End) > 0 {
			t.Errorf("the range of the day %d of the table %d is not in the range of the table", own.day, own.table)
		}
	}
}

func TestDecodeColumnarPartKeyRefusesAKeyOfAnotherShape(t *testing.T) {
	hash := sha256.Sum256(nil)
	good := keyspace.ColumnarPartKey(7, 3, hash)
	outOfRange := append(keyenc.AppendInt64(keyspace.ColumnarPartPrefix(7), math.MaxInt32+1), hash[:]...)
	belowRange := append(keyenc.AppendInt64(keyspace.ColumnarPartPrefix(7), math.MinInt32-1), hash[:]...)
	tests := []struct {
		name string
		key  []byte
		want string
	}{
		{"a key of another kind", keyspace.DescriptorKey(7), "the key does not begin with the tag of the kind"},
		{"a key with no table ID", keys.ColumnarPart.Tag(), "decode a columnar_part key"},
		{"a key that ends inside its day", good[:5], "decode a columnar_part key"},
		{"a key with a day above the range", outOfRange, "outside the range of a 32-bit day"},
		{"a key with a day below the range", belowRange, "outside the range of a 32-bit day"},
		{"a key with a short hash", good[:len(good)-1], "the key has 31 bytes after the day"},
		{"a key with a byte after its hash", append(slices.Clone(good), 0), "the key has 33 bytes after the day"},
		{"a key with no hash", good[:len(good)-sha256.Size], "the key has 0 bytes after the day"},
	}
	for _, tt := range tests {
		_, _, _, err := keyspace.DecodeColumnarPartKey(tt.key)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: the error is %v, want one with %q", tt.name, err, tt.want)
		}
	}
}

// The tenant of a tombstone is at the same place in its key and in the start
// of the range of the tombstones of its tenant, which has no LSN.
func TestDecodeColumnarTombstoneTenantReadsAKeyAndTheStartOfARange(t *testing.T) {
	key := must[[]byte](t)
	span := must[keyspace.Span](t)
	for _, want := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant("t1")} {
		full := key(keyspace.ColumnarTombstoneKey(7, want, 300))
		start := span(keyspace.ColumnarTombstoneSpan(7, want.Scope())).Start
		for name, tt := range map[string]struct {
			key  []byte
			rest []byte
		}{
			"a key":                {full, keyenc.AppendUint(nil, 300)},
			"the start of a range": {start, nil},
		} {
			table, got, rest, err := keyspace.DecodeColumnarTombstoneTenant(tt.key)
			if err != nil || table != 7 || got != want || !bytes.Equal(rest, tt.rest) {
				t.Errorf("DecodeColumnarTombstoneTenant of %s of %v = %d, %v, %x, %v, want 7 and the bytes %x after the tenant", name, want, table, got, rest, err, tt.rest)
			}
		}
	}
	for _, bad := range [][]byte{keyspace.DescriptorKey(7), {0x16, 0x07}, {0x16, 0x07, 0x04, 0x00}} {
		if _, _, _, err := keyspace.DecodeColumnarTombstoneTenant(bad); err == nil {
			t.Errorf("DecodeColumnarTombstoneTenant(%x) gave no error", bad)
		}
	}
}
