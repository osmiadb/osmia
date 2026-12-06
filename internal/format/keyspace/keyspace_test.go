package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// bucketedTenantID appends [2B bucket_id][tenant_id][0x00] for a tenant ID
// that has no byte 00.
func bucketedTenantID(t *testing.T, dst []byte, id string) []byte {
	t.Helper()
	dst = binary.BigEndian.AppendUint16(dst, keyspace.BucketOf(id))
	out, err := keyenc.AppendTenantID(dst, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// must returns the key or the span of a call that must not fail.
func must[T any](t *testing.T) func(v T, err error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// TestTheKeysHaveTheBytesOfTheirParts builds a key of each shape, and
// compares it with the tag and the encodings of its parts, written here by
// hand. So a change of the generator that changes the bytes of a key fails.
func TestTheKeysHaveTheBytesOfTheirParts(t *testing.T) {
	uint := keyenc.AppendUint
	key := must[[]byte](t)
	tests := []struct {
		name      string
		got, want []byte
	}{
		{"a descriptor", keyspace.DescriptorKey(5), []byte{0x08, 0x05}},
		{"a descriptor with a large ID", keyspace.DescriptorKey(300), []byte{0x08, 0xf9, 0x01, 0x2c}},
		{"a name", keyspace.NameKey(1, "a"), []byte{0x09, 0x01, 'a', 0x00, 0x01}},
		{"the counter of the IDs", keyspace.IdCounterKey(), []byte{0x0a}},
		{"a row of a table with no tenant column", key(keyspace.TableRowPrefix(7, keyspace.NoTenant())), []byte{0x01, 0x07}},
		{"a row of a tenant", key(keyspace.TableRowPrefix(7, keyspace.ForTenant("t1"))), bucketedTenantID(t, []byte{0x01, 0x07}, "t1")},
		{"an index entry of a tenant", key(keyspace.IndexEntryPrefix(7, 2, keyspace.ForTenant("t1"))), bucketedTenantID(t, uint(uint(keys.IndexEntry.Tag(), 7), 2), "t1")},
		{"a unique entry with no tenant column", key(keyspace.UniqueEntryPrefix(7, 3, keyspace.NoTenant())), uint(uint(keys.UniqueEntry.Tag(), 7), 3)},
		{"a counter of a column of a tenant", key(keyspace.AutoIncrementKey(7, 4, keyspace.ForTenant("t1"))), bucketedTenantID(t, uint(uint(keys.AutoIncrement.Tag(), 7), 4), "t1")},
		{"an idempotency key with no tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())), []byte{0x05, 0xff, 0xfe}},
		{"an idempotency key of an empty tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(""))), bucketedTenantID(t, []byte{0x05}, "")},
		{"an idempotency key of a tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.ForTenant("t1"))), bucketedTenantID(t, []byte{0x05}, "t1")},
		{"the state of a Consumer with no tenant", key(keyspace.ConsumerStatePrefix(9, keyspace.NoTenant())), []byte{0x0b, 0x09, 0xff, 0xfe}},
		{"the state of a Consumer of a tenant", key(keyspace.ConsumerStatePrefix(9, keyspace.ForTenant("t1"))), bucketedTenantID(t, []byte{0x0b, 0x09}, "t1")},
		{"a columnar tombstone with no tenant", key(keyspace.ColumnarTombstoneKey(7, keyspace.NoTenant(), 300)), []byte{0x16, 0x07, 0xff, 0xfe, 0xf9, 0x01, 0x2c}},
		{"a columnar tombstone of a tenant", key(keyspace.ColumnarTombstoneKey(7, keyspace.ForTenant("t1"), 5)), append(bucketedTenantID(t, []byte{0x16, 0x07}, "t1"), 0x05)},
		{"a columnar sequence counter with no tenant column", key(keyspace.ColumnarSeqKey(7, keyspace.NoTenant())), []byte{0x1a, 0x07}},
		{"a columnar sequence counter of a tenant", key(keyspace.ColumnarSeqKey(7, keyspace.ForTenant("t1"))), bucketedTenantID(t, []byte{0x1a, 0x07}, "t1")},
		{"a columnar part", keyspace.ColumnarPartKey(7, -1, [32]byte{0: 0xaa, 31: 0xbb}), append([]byte{0x15, 0x07, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xaa}, append(make([]byte, 30), 0xbb)...)},
		{"the end of a Stream", keyspace.StreamEndKey(9), []byte{0x14, 0x09}},
		{"the shard map", keyspace.ShardMapKey(), []byte{0x17}},
		{"a kind whose parts the list does not describe", keyspace.RolePrefix(), []byte{0x0d}},
	}
	for _, tt := range tests {
		if !bytes.Equal(tt.got, tt.want) {
			t.Errorf("%s: the key is %x, want %x", tt.name, tt.got, tt.want)
		}
	}
}

// TestDecodeReturnsThePartsOfAKey reads back the parts of the keys.
func TestDecodeReturnsThePartsOfAKey(t *testing.T) {
	key := must[[]byte](t)
	if id, err := keyspace.DecodeDescriptorKey(keyspace.DescriptorKey(300)); err != nil || id != 300 {
		t.Errorf("DecodeDescriptorKey = %d, %v, want 300", id, err)
	}
	if ns, name, err := keyspace.DecodeNameKey(keyspace.NameKey(2, "a\x00b")); err != nil || ns != 2 || name != "a\x00b" {
		t.Errorf("DecodeNameKey = %d, %q, %v, want 2 and the name", ns, name, err)
	}
	row := append(key(keyspace.TableRowPrefix(7, keyspace.ForTenant("t1"))), "pk"...)
	table, tenant, rest, err := keyspace.DecodeTableRowPrefix(row, true)
	if id, ok := tenant.ID(); err != nil || table != 7 || !ok || id != "t1" || string(rest) != "pk" {
		t.Errorf("DecodeTableRowPrefix with a tenant column = %d, %q, %v, %q, %v", table, id, ok, rest, err)
	}
	row = append(key(keyspace.TableRowPrefix(7, keyspace.NoTenant())), "pk"...)
	table, tenant, rest, err = keyspace.DecodeTableRowPrefix(row, false)
	if _, ok := tenant.ID(); err != nil || table != 7 || ok || string(rest) != "pk" {
		t.Errorf("DecodeTableRowPrefix with no tenant column = %d, a tenant %v, %q, %v", table, ok, rest, err)
	}
	for _, want := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant(""), keyspace.ForTenant("t1")} {
		got, rest, err := keyspace.DecodeIdempotencyKeyPrefix(append(key(keyspace.IdempotencyKeyPrefix(want)), 'k'))
		if err != nil || got != want || string(rest) != "k" {
			t.Errorf("DecodeIdempotencyKeyPrefix = %v, %q, %v, want %v", got, rest, err, want)
		}
		table, got, lsn, err := keyspace.DecodeColumnarTombstoneKey(key(keyspace.ColumnarTombstoneKey(7, want, 300)))
		if err != nil || table != 7 || got != want || lsn != 300 {
			t.Errorf("DecodeColumnarTombstoneKey = %d, %v, %d, %v, want 7, %v, 300", table, got, lsn, err, want)
		}
	}
	for _, want := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant("t1")} {
		table, got, err := keyspace.DecodeColumnarSeqKey(key(keyspace.ColumnarSeqKey(7, want)), want.HasTenant())
		if err != nil || table != 7 || got != want {
			t.Errorf("DecodeColumnarSeqKey = %d, %v, %v, want 7, %v", table, got, err, want)
		}
	}
}

// TestDecodeRefusesAKeyOfAnotherShape gives the decoders keys that they must
// not read: a key of another kind, a key that ends inside a part, and a
// whole key with bytes after its last part.
func TestDecodeRefusesAKeyOfAnotherShape(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"a key of another kind", second(keyspace.DecodeDescriptorKey(keyspace.NameKey(1, "a"))), "the key does not begin with the tag of the kind"},
		{"a key that ends before its ID", second(keyspace.DecodeDescriptorKey(keys.Descriptor.Tag())), "decode a descriptor key"},
		{"a key with bytes after its last part", second(keyspace.DecodeDescriptorKey(append(keyspace.DescriptorKey(5), 0))), "the key has 1 bytes after the object ID"},
		{"a name key with no name", third(keyspace.DecodeNameKey(keyspace.NameGroupSpan(1).Start)), "decode a name key"},
		{"a row key with no end of its tenant ID", fourth(keyspace.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x00, 0x00, 't'}, true)), "decode a table_row key"},
		{"a row key truncated before bucket ID", fourth(keyspace.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x00}, true)), "decode a table_row key"},
		{"a row key with out-of-range bucket ID", fourth(keyspace.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x04, 0x00, 't', 0x00}, true)), "decode a table_row key"},
		{"a row key with noBucket marker", fourth(keyspace.DecodeTableRowPrefix([]byte{0x01, 0x07, 0xff, 0xfe}, true)), "decode a table_row key"},
		{"a row key with wrong bucket ID", fourth(keyspace.DecodeTableRowPrefix(append(binary.BigEndian.AppendUint16([]byte{0x01, 0x07}, (keyspace.BucketOf("t1")+1)%keyspace.BucketCount), 't', '1', 0x00), true)), "decode a table_row key"},
		{"an idempotency key truncated before bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix([]byte{0x05, 0x00})), "decode a idempotency_key key"},
		{"an idempotency key with out-of-range bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix([]byte{0x05, 0x04, 0x00, 't', 0x00})), "decode a idempotency_key key"},
		{"an idempotency key with wrong bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix(append(binary.BigEndian.AppendUint16([]byte{0x05}, (keyspace.BucketOf("t1")+1)%keyspace.BucketCount), 't', '1', 0x00))), "decode a idempotency_key key"},
		{"a columnar tombstone key with no LSN", fourth(keyspace.DecodeColumnarTombstoneKey([]byte{0x16, 0x07, 0xff, 0xfe})), "decode a columnar_tombstone key"},
		{"a columnar tombstone key with bytes after its LSN", fourth(keyspace.DecodeColumnarTombstoneKey([]byte{0x16, 0x07, 0xff, 0xfe, 0x05, 0x00})), "the key has 1 bytes after the LSN"},
		{"a columnar sequence key of a tenant read with no tenant column", third(keyspace.DecodeColumnarSeqKey(must[[]byte](t)(keyspace.ColumnarSeqKey(7, keyspace.ForTenant("t1"))), false)), "bytes after the tenant ID"},
		{"a columnar sequence key with no tenant read with a tenant column", third(keyspace.DecodeColumnarSeqKey([]byte{0x1a, 0x07}, true)), "decode a columnar_seq key"},
	}
	for _, tt := range tests {
		if tt.err == nil || !strings.Contains(tt.err.Error(), tt.want) {
			t.Errorf("%s: the error is %v, want one with %q", tt.name, tt.err, tt.want)
		}
	}
}

func second[A any](_ A, err error) error                 { return err }
func third[A, B any](_ A, _ B, err error) error          { return err }
func fourth[A, B, C any](_ A, _ B, _ C, err error) error { return err }

// TestATenantIDWithTheEndByteIsRefused checks that no key and no range takes
// a tenant ID with the byte that ends a tenant ID in a key. Such an ID would
// give a key that reads as a key of a shorter tenant ID.
func TestATenantIDWithTheEndByteIsRefused(t *testing.T) {
	bad := keyspace.ForTenant("a\x00b")
	errs := map[string]error{
		"TableRowPrefix":       second(keyspace.TableRowPrefix(1, bad)),
		"IndexEntryPrefix":     second(keyspace.IndexEntryPrefix(1, 2, bad)),
		"UniqueEntryPrefix":    second(keyspace.UniqueEntryPrefix(1, 2, bad)),
		"AutoIncrementKey":     second(keyspace.AutoIncrementKey(1, 2, bad)),
		"IdempotencyKeyPrefix": second(keyspace.IdempotencyKeyPrefix(bad)),
		"ConsumerStatePrefix":  second(keyspace.ConsumerStatePrefix(1, bad)),
		"TableRowSpan":         second(keyspace.TableRowSpan(1, bad.Scope())),
		"IdempotencyKeySpan":   second(keyspace.IdempotencyKeySpan(bad.Scope())),
	}
	for name, err := range errs {
		if err == nil {
			t.Errorf("%s took a tenant ID with the byte 00", name)
		}
	}
}

// TestTheRangeOfATenantHoldsOnlyItsKeys checks, for each kind with a tenant
// ID, that the range of one tenant holds each key of that tenant and no key
// of another, also when one tenant ID begins the other, and that the range of
// every tenant holds them all.
func TestTheRangeOfATenantHoldsOnlyItsKeys(t *testing.T) {
	type kind struct {
		name   string
		prefix func(keyspace.Tenant) ([]byte, error)
		span   func(keyspace.Scope) (keyspace.Span, error)
	}
	kinds := []kind{
		{"table_row", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.TableRowPrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.TableRowSpan(7, s) }},
		{"index_entry", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.IndexEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.IndexEntrySpan(7, 2, s) }},
		{"unique_entry", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.UniqueEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.UniqueEntrySpan(7, 2, s) }},
		{"auto_increment", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.AutoIncrementKey(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.AutoIncrementSpan(7, 2, s) }},
		{"idempotency_key", keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ConsumerStatePrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ConsumerStateSpan(7, s) }},
		{"columnar_tombstone", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ColumnarTombstoneKey(7, tn, 5) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ColumnarTombstoneSpan(7, s) }},
		{"columnar_seq", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ColumnarSeqKey(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ColumnarSeqSpan(7, s) }},
	}
	// Each ID begins the next one, or is next to it in the order of the bytes.
	ids := []string{"a", "a\x01", "aa", "ab", "b", "\xff", "\xff\xff"}
	tails := [][]byte{nil, {0x00}, {0x01}, {0xff, 0xff}}
	for _, k := range kinds {
		all, err := k.span(keyspace.AllTenants())
		if err != nil {
			t.Fatal(err)
		}
		for _, own := range ids {
			span, err := k.span(keyspace.ForTenant(own).Scope())
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range ids {
				prefix, err := k.prefix(keyspace.ForTenant(id))
				if err != nil {
					t.Fatal(err)
				}
				for _, tail := range tails {
					key := append(bytes.Clone(prefix), tail...)
					if got, want := span.Contains(key), id == own; got != want {
						t.Errorf("%s: the range of the tenant %q holds the key %x of the tenant %q: %v, want %v", k.name, own, key, id, got, want)
					}
					if !all.Contains(key) {
						t.Errorf("%s: the range of every tenant does not hold the key %x of the tenant %q", k.name, key, id)
					}
				}
			}
		}
	}
}

// TestTheRangeOfAnObjectHoldsOnlyItsKeys checks that the range of one table
// holds the keys of each of its tenants, and no key of the tables next to it,
// also at the IDs where the encoding of an ID gets one byte longer.
func TestTheRangeOfAnObjectHoldsOnlyItsKeys(t *testing.T) {
	key := must[[]byte](t)
	for _, id := range []uint64{1, 0xf6, 0xf7, 0xf8, 0xff, 0x100, 0xffff, 0x10000} {
		span := keyspace.TableRowGroupSpan(id)
		for _, other := range []uint64{id - 1, id, id + 1} {
			for _, tn := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant("a"), keyspace.ForTenant("\xff")} {
				k := append(key(keyspace.TableRowPrefix(other, tn)), 0xff)
				if got, want := span.Contains(k), other == id; got != want {
					t.Errorf("the range of the table %d holds the key %x of the table %d: %v, want %v", id, k, other, got, want)
				}
			}
		}
		if index := keyspace.IndexEntryGroupSpan(id); index.Contains(span.Start) || span.Contains(index.Start) {
			t.Errorf("the range of the rows and the range of the index entries of the table %d share a key", id)
		}
	}
}

// TestGroupIDReturnsTheIDAtTheStartOfAKey reads the first part of keys of
// kinds that begin with an ID, and of kinds that do not.
func TestGroupIDReturnsTheIDAtTheStartOfAKey(t *testing.T) {
	row, err := keyspace.TableRowPrefix(300, keyspace.ForTenant("t"))
	if err != nil {
		t.Fatal(err)
	}
	if kind, id, ok := keyspace.GroupID(row); kind != keys.TableRow || id != 300 || !ok {
		t.Errorf("GroupID of a row key = %s, %d, %v, want table_row, 300, true", kind.Name(), id, ok)
	}
	for name, key := range map[string][]byte{
		"a key of a kind with no part":         keyspace.IdCounterKey(),
		"a key that begins with a tenant ID":   {0x05, 0xff, 0xfe},
		"a key that ends before its ID":        keys.TableRow.Tag(),
		"a key that no tag begins":             {0xee},
		"a key with an ID that is not minimal": {0x01, 0xf8, 0x01},
	} {
		if _, id, ok := keyspace.GroupID(key); ok || id != 0 {
			t.Errorf("GroupID of %s = %d, %v, want 0, false", name, id, ok)
		}
	}
}

func TestBucketOfDeterminismAndZeroAllocations(t *testing.T) {
	inputs := []string{
		"",
		"a",
		"t1",
		"tenant-alpha",
		strings.Repeat("long-tenant-id-", 40),
	}
	for _, id := range inputs {
		sum := sha256.Sum256([]byte(id))
		want := binary.BigEndian.Uint16(sum[:2]) & 0x3ff
		got := keyspace.BucketOf(id)
		if got != want {
			t.Errorf("BucketOf(%q) = %d, want %d", id, got, want)
		}
		if got >= keyspace.BucketCount {
			t.Errorf("BucketOf(%q) = %d, outside 0..%d", id, got, keyspace.BucketCount-1)
		}
		if again := keyspace.BucketOf(id); again != got {
			t.Errorf("BucketOf(%q) is not deterministic: %d != %d", id, again, got)
		}
	}
	for _, id := range inputs {
		allocs := testing.AllocsPerRun(100, func() {
			_ = keyspace.BucketOf(id)
		})
		if allocs != 0 {
			t.Errorf("BucketOf(len=%d) allocated %.1f times/op, want 0", len(id), allocs)
		}
	}
}

func TestPrefixFreenessAcrossNoTenantEmptyTenantAndNUL(t *testing.T) {
	// ForTenant("a\x00") must be rejected by every tenant-bearing encoder.
	if _, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant("a\x00")); err == nil {
		t.Error("IdempotencyKeyPrefix accepted ForTenant(\"a\\x00\")")
	}
	if _, err := keyspace.TableRowPrefix(7, keyspace.ForTenant("a\x00")); err == nil {
		t.Error("TableRowPrefix accepted ForTenant(\"a\\x00\")")
	}

	// For encTenant kinds, NoTenant(), ForTenant(""), and ForTenant("a") must
	// produce mutually prefix-free encodings and disjoint spans.
	tenants := []keyspace.Tenant{
		keyspace.NoTenant(),
		keyspace.ForTenant(""),
		keyspace.ForTenant("a"),
		keyspace.ForTenant("aa"),
	}
	type encTenantKind struct {
		name   string
		prefix func(keyspace.Tenant) ([]byte, error)
		span   func(keyspace.Scope) (keyspace.Span, error)
	}
	kinds := []encTenantKind{
		{"idempotency_key", keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ConsumerStatePrefix(9, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ConsumerStateSpan(9, s) }},
		{"columnar_tombstone", func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ColumnarTombstoneKey(7, tn, 5) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ColumnarTombstoneSpan(7, s) }},
	}
	for _, k := range kinds {
		prefixes := make([][]byte, len(tenants))
		spans := make([]keyspace.Span, len(tenants))
		for i, tn := range tenants {
			var err error
			if prefixes[i], err = k.prefix(tn); err != nil {
				t.Fatalf("%s prefix(%v): %v", k.name, tn, err)
			}
			if spans[i], err = k.span(tn.Scope()); err != nil {
				t.Fatalf("%s span(%v): %v", k.name, tn, err)
			}
		}
		for i := range tenants {
			for j := range tenants {
				if i != j && bytes.HasPrefix(prefixes[j], prefixes[i]) {
					t.Errorf("%s: prefix %x of %v begins prefix %x of %v", k.name, prefixes[i], tenants[i], prefixes[j], tenants[j])
				}
				sample := append(bytes.Clone(prefixes[j]), 0x00, 0xff)
				if got, want := spans[i].Contains(sample), i == j; got != want {
					t.Errorf("%s: span(%v).Contains(key(%v)) = %v, want %v", k.name, tenants[i], tenants[j], got, want)
				}
			}
		}
	}
}

func TestBucketSpansCoverHalfOpenBucketRanges(t *testing.T) {
	// Generate tenant IDs spanning many distinct buckets including boundary
	// buckets (0, 127, 128, 255, 256, 1023).
	samples := make(map[uint16]string, keyspace.BucketCount)
	for i := 0; len(samples) < keyspace.BucketCount; i++ {
		id := fmt.Sprintf("tenant-%d", i)
		b := keyspace.BucketOf(id)
		if _, exists := samples[b]; !exists {
			samples[b] = id
		}
	}

	type kind struct {
		name      string
		encTenant bool
		prefix    func(keyspace.Tenant) ([]byte, error)
		span      func(keyspace.Scope) (keyspace.Span, error)
	}
	kinds := []kind{
		{"table_row", false, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.TableRowPrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.TableRowSpan(7, s) }},
		{"index_entry", false, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.IndexEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.IndexEntrySpan(7, 2, s) }},
		{"unique_entry", false, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.UniqueEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.UniqueEntrySpan(7, 2, s) }},
		{"auto_increment", false, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.AutoIncrementKey(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.AutoIncrementSpan(7, 2, s) }},
		{"idempotency_key", true, keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", true, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ConsumerStatePrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ConsumerStateSpan(7, s) }},
		{"columnar_tombstone", true, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ColumnarTombstoneKey(7, tn, 5) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ColumnarTombstoneSpan(7, s) }},
		{"columnar_seq", false, func(tn keyspace.Tenant) ([]byte, error) { return keyspace.ColumnarSeqKey(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return keyspace.ColumnarSeqSpan(7, s) }},
	}

	windows := [][2]uint16{{0, 1}, {0, 128}, {128, 256}, {511, 513}, {1023, 1024}, {0, 1024}}
	for _, k := range kinds {
		all, err := k.span(keyspace.AllTenants())
		if err != nil {
			t.Fatalf("%s AllTenants: %v", k.name, err)
		}
		for _, w := range windows {
			sp, err := k.span(keyspace.Buckets(w[0], w[1]))
			if err != nil {
				t.Fatalf("%s Buckets(%d, %d): %v", k.name, w[0], w[1], err)
			}
			for b := range uint16(keyspace.BucketCount) {
				p, err := k.prefix(keyspace.ForTenant(samples[b]))
				if err != nil {
					t.Fatal(err)
				}
				full := append(bytes.Clone(p), 0xaa)
				want := b >= w[0] && b < w[1]
				if got := sp.Contains(full); got != want {
					t.Fatalf("%s Buckets(%d, %d).Contains(bucket %d) = %v, want %v", k.name, w[0], w[1], b, got, want)
				}
				if !all.Contains(full) {
					t.Fatalf("%s AllTenants does not contain bucket %d", k.name, b)
				}
			}
			if k.encTenant {
				noTn, err := k.prefix(keyspace.NoTenant())
				if err != nil {
					t.Fatal(err)
				}
				noTnKey := append(bytes.Clone(noTn), 0xaa)
				if sp.Contains(noTnKey) {
					t.Errorf("%s Buckets(%d, %d) unexpectedly contains NoTenant key %x", k.name, w[0], w[1], noTnKey)
				}
				if !all.Contains(noTnKey) {
					t.Errorf("%s AllTenants does not contain NoTenant key %x", k.name, noTnKey)
				}
			}
		}
		for _, bad := range [][2]uint16{{0, 0}, {128, 128}, {200, 100}, {0, 1025}, {1024, 1025}} {
			if _, err := k.span(keyspace.Buckets(bad[0], bad[1])); err == nil {
				t.Errorf("%s Buckets(%d, %d) succeeded, want error", k.name, bad[0], bad[1])
			}
		}
	}
}
