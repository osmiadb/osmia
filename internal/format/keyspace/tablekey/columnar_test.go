package tablekey_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func TestColumnarKeysHaveTheBytesOfTheirParts(t *testing.T) {
	key := must[[]byte](t)
	digest := sha256.Sum256([]byte("part"))
	tn := keyspace.ForTenant(testTenantType, "t1")
	tests := []struct {
		name      string
		got, want []byte
	}{
		{"a part", tablekey.ColumnarPartKey(300, digest), append(keyenc.AppendUint([]byte{0x15}, 300), digest[:]...)},
		{"a watermark with no tenant column", key(tablekey.ColumnarWatermarkKey(7, keyspace.NoTenant())), []byte{0x16, 0x07}},
		{"a watermark of a tenant", key(tablekey.ColumnarWatermarkKey(7, tn)), bucketedTenantID(t, []byte{0x16, 0x07}, "t1")},
		{"a mark chunk of a tenant", key(tablekey.ColumnarMarkKey(7, tn, 300)), keyenc.AppendUint(bucketedTenantID(t, []byte{0x1a, 0x07}, "t1"), 300)},
		{"a mark chunk with no tenant column", key(tablekey.ColumnarMarkKey(7, keyspace.NoTenant(), 2)), []byte{0x1a, 0x07, 0x02}},
	}
	for _, tt := range tests {
		if !bytes.Equal(tt.got, tt.want) {
			t.Errorf("%s: the key is %x, want %x", tt.name, tt.got, tt.want)
		}
	}
}

func TestColumnarPartKeyRoundTrips(t *testing.T) {
	for _, id := range []uint64{0, 1, 0xf7, 0xf8, math.MaxUint64} {
		digest := sha256.Sum256(binary.BigEndian.AppendUint64(nil, id))
		key := tablekey.ColumnarPartKey(ids.ObjectID(id), digest)
		gotID, gotDigest, err := tablekey.DecodeColumnarPartKey(key)
		if err != nil || gotID != ids.ObjectID(id) || gotDigest != digest {
			t.Errorf("DecodeColumnarPartKey(ColumnarPartKey(%d, %x)) = %d, %x, %v", id, digest, gotID, gotDigest, err)
		}
		if !tablekey.ColumnarPartGroupSpan(ids.ObjectID(id)).Contains(key) {
			t.Errorf("the range of the parts of the table %d does not hold the key %x", id, key)
		}
		if kind, gid, ok := keyspace.GroupID(key); kind != keys.ColumnarPart || gid != id || !ok {
			t.Errorf("GroupID(%x) = %s, %d, %v, want columnar_part, %d, true", key, kind.Name(), gid, ok, id)
		}
	}
}

func TestDecodeColumnarPartKeyRefusesAHashOfAnotherLength(t *testing.T) {
	digest := sha256.Sum256([]byte("part"))
	full := tablekey.ColumnarPartKey(7, digest)
	for name, key := range map[string][]byte{
		"no hash":               tablekey.ColumnarPartPrefix(7),
		"a hash of 31 bytes":    full[:len(full)-1],
		"a hash of 33 bytes":    append(bytes.Clone(full), 0),
		"a key of another kind": keyspace.DescriptorKey(7),
	} {
		if _, _, err := tablekey.DecodeColumnarPartKey(key); err == nil {
			t.Errorf("DecodeColumnarPartKey read a key with %s", name)
		}
	}
}

func TestColumnarWatermarkAndMarkKeysRoundTrip(t *testing.T) {
	for _, tn := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant(testTenantType, ""), keyspace.ForTenant(testTenantType, "t1")} {
		typeID := tn.TypeID()
		w := must[[]byte](t)(tablekey.ColumnarWatermarkKey(9, tn))
		if id, got, err := tablekey.DecodeColumnarWatermarkKey(w, typeID); err != nil || id != 9 || got != tn {
			t.Errorf("DecodeColumnarWatermarkKey = %d, %v, %v, want 9, %v", id, got, err, tn)
		}
		for _, rowID := range []uint64{1, bitmap.ChunkBits - 1, bitmap.ChunkBits, math.MaxUint64} {
			chunkID := rowID >> bitmap.ChunkShift
			m := must[[]byte](t)(tablekey.ColumnarMarkKey(9, tn, ids.ChunkID(chunkID)))
			id, got, gotChunk, err := tablekey.DecodeColumnarMarkKey(m, typeID)
			if err != nil || id != 9 || got != tn || gotChunk != ids.ChunkID(chunkID) {
				t.Errorf("DecodeColumnarMarkKey = %d, %v, %d, %v, want 9, %v, %d", id, got, gotChunk, err, tn, chunkID)
			}
			span := must[keyspace.Span](t)(tablekey.ColumnarMarkSpan(9, tn.Scope()))
			if !span.Contains(m) {
				t.Errorf("the range of the marks of %v does not hold the key %x", tn, m)
			}
			for _, k := range [][]byte{m, span.Start} {
				if id, got, _, err := tablekey.DecodeColumnarMarkPrefix(k, typeID); err != nil || id != 9 || got != tn {
					t.Errorf("DecodeColumnarMarkPrefix(%x) = %d, %v, %v, want 9, %v", k, id, got, err, tn)
				}
			}
		}
	}
}

// TestColumnarMarkValueRoundTrips encodes random chunks of each canonical
// encoding, and reads them back, also into a RoaringBitmap.
func TestColumnarMarkValueRoundTrips(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 300 {
		var c bitmap.Chunk
		switch i % 3 {
		case 0: // a few bits: Array
			for range 1 + r.IntN(200) {
				c.Set(uint16(r.IntN(bitmap.ChunkBits)))
			}
		case 1: // a few runs: Run
			start := uint16(r.IntN(bitmap.ChunkBits - 1000))
			for o := start; o < start+uint16(300+r.IntN(700)); o++ {
				c.Set(o)
			}
		default: // many scattered bits: Bitmap
			for range 1000 + r.IntN(2000) {
				c.Set(uint16(r.IntN(bitmap.ChunkBits)))
			}
		}
		at := r.Int64() - math.MaxInt64/2
		val := tablekey.EncodeColumnarMarkValue(ids.EpochMicros(at), c)
		gotAt, got, err := tablekey.DecodeColumnarMarkValue(val)
		if err != nil || gotAt != ids.EpochMicros(at) || got != c {
			t.Fatalf("DecodeColumnarMarkValue(EncodeColumnarMarkValue(%d, chunk)) = %d, %v", at, gotAt, err)
		}
		chunkID := r.Uint64N(1 << 40)
		var want, b bitmap.RoaringBitmap
		b.AddDecodedChunk(chunkID, &got)
		c.ForEach(func(o uint16) bool {
			want.Add(chunkID<<bitmap.ChunkShift | uint64(o))
			return true
		})
		if b.Cardinality() != want.Cardinality() || b.CountRange(chunkID<<bitmap.ChunkShift, (chunkID+1)<<bitmap.ChunkShift) != uint64(c.Cardinality()) {
			t.Fatalf("the chunk read into a RoaringBitmap has %d rows, want %d", b.Cardinality(), want.Cardinality())
		}
	}
}

func TestColumnarMarkValueOfAnEmptyChunkIsNil(t *testing.T) {
	if val := tablekey.EncodeColumnarMarkValue(5, bitmap.Chunk{}); val != nil {
		t.Errorf("EncodeColumnarMarkValue of an empty chunk = %x, want nil", val)
	}
}

func TestDecodeColumnarMarkValueRefusesABrokenValue(t *testing.T) {
	var c bitmap.Chunk
	c.Set(7)
	good := tablekey.EncodeColumnarMarkValue(5, c)
	withVersion := func(v byte) []byte { b := bytes.Clone(good); b[0] = v; return b }
	tests := []struct {
		name string
		val  []byte
		want string
	}{
		{"an empty value", nil, "the value has 0 bytes"},
		{"a value with no chunk", good[:9], "the value has 9 bytes"},
		{"a value of version 0", withVersion(0), "the version is 0"},
		{"a value of version 2", withVersion(2), "the version is 2"},
		{"a chunk that is not canonical", append(bytes.Clone(good[:9]), bitmap.TagRun, 7, 0, 0, 0), "non-canonical"},
		{"a chunk with bytes after it", append(bytes.Clone(good), 0), "invalid payload length"},
	}
	for _, tt := range tests {
		_, _, err := tablekey.DecodeColumnarMarkValue(tt.val)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: the error is %v, want one with %q", tt.name, err, tt.want)
		}
	}
}
