package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// bucketedTenantID appends [2B bucket_id][tenant_id][0x00] for a tenant ID
// that has no byte 00.
func bucketedTenantID(t *testing.T, dst []byte, id string) []byte {
	t.Helper()
	dst = binary.BigEndian.AppendUint16(dst, keyspace.BucketOf(testTenantType, id))
	out, err := keyenc.AppendTenantID(dst, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// typedTenantID appends [8B tenant_type_id][2B bucket_id][tenant_id][0x00]
// of the tenant type testTenantType, for a tenant ID that has no byte 00.
func typedTenantID(t *testing.T, dst []byte, id string) []byte {
	t.Helper()
	return bucketedTenantID(t, binary.BigEndian.AppendUint64(dst, testTenantType), id)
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
		{"a row of a table with no tenant column", key(tablekey.TableRowPrefix(7, keyspace.NoTenant())), []byte{0x01, 0x07}},
		{"a row of a tenant", key(tablekey.TableRowPrefix(7, keyspace.ForTenant(testTenantType, "t1"))), bucketedTenantID(t, []byte{0x01, 0x07}, "t1")},
		{"an index entry of a tenant", key(tablekey.IndexEntryPrefix(7, 2, keyspace.ForTenant(testTenantType, "t1"))), bucketedTenantID(t, uint(uint(keys.IndexEntry.Tag(), 7), 2), "t1")},
		{"a unique entry with no tenant column", key(tablekey.UniqueEntryPrefix(7, 3, keyspace.NoTenant())), uint(uint(keys.UniqueEntry.Tag(), 7), 3)},
		{"a counter of a column of a tenant", key(tablekey.AutoIncrementKey(7, 4, keyspace.ForTenant(testTenantType, "t1"))), bucketedTenantID(t, uint(uint(keys.AutoIncrement.Tag(), 7), 4), "t1")},
		{"an idempotency key with no tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())), []byte{0x05, 0xff, 0xfe}},
		{"an idempotency key of an empty tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(testTenantType, ""))), typedTenantID(t, []byte{0x05}, "")},
		{"an idempotency key of a tenant", key(keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(testTenantType, "t1"))), typedTenantID(t, []byte{0x05}, "t1")},
		{"the state of a Consumer with no tenant", key(consumerkey.ConsumerStatePrefix(9, keyspace.NoTenant())), []byte{0x0b, 0x09, 0xff, 0xfe}},
		{"the state of a Consumer of a tenant", key(consumerkey.ConsumerStatePrefix(9, keyspace.ForTenant(testTenantType, "t1"))), typedTenantID(t, []byte{0x0b, 0x09}, "t1")},
		{"the end of a Stream", streamkey.StreamEndKey(9), []byte{0x14, 0x09}},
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
	row := append(key(tablekey.TableRowPrefix(7, keyspace.ForTenant(testTenantType, "t1"))), "pk"...)
	table, tenant, rest, err := tablekey.DecodeTableRowPrefix(row, testTenantType)
	if id, ok := tenant.ID(); err != nil || table != 7 || !ok || id != "t1" || string(rest) != "pk" {
		t.Errorf("DecodeTableRowPrefix with a tenant column = %d, %q, %v, %q, %v", table, id, ok, rest, err)
	}
	row = append(key(tablekey.TableRowPrefix(7, keyspace.NoTenant())), "pk"...)
	table, tenant, rest, err = tablekey.DecodeTableRowPrefix(row, 0)
	if _, ok := tenant.ID(); err != nil || table != 7 || ok || string(rest) != "pk" {
		t.Errorf("DecodeTableRowPrefix with no tenant column = %d, a tenant %v, %q, %v", table, ok, rest, err)
	}
	for _, want := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant(testTenantType, ""), keyspace.ForTenant(testTenantType, "t1")} {
		got, rest, err := keyspace.DecodeIdempotencyKeyPrefix(append(key(keyspace.IdempotencyKeyPrefix(want)), 'k'))
		if err != nil || got != want || string(rest) != "k" {
			t.Errorf("DecodeIdempotencyKeyPrefix = %v, %q, %v, want %v", got, rest, err, want)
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
		{"a row key with no end of its tenant ID", fourth(tablekey.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x00, 0x00, 't'}, testTenantType)), "decode a table_row key"},
		{"a row key truncated before bucket ID", fourth(tablekey.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x00}, testTenantType)), "decode a table_row key"},
		{"a row key with out-of-range bucket ID", fourth(tablekey.DecodeTableRowPrefix([]byte{0x01, 0x07, 0x04, 0x00, 't', 0x00}, testTenantType)), "decode a table_row key"},
		{"a row key with noBucket marker", fourth(tablekey.DecodeTableRowPrefix([]byte{0x01, 0x07, 0xff, 0xfe}, testTenantType)), "decode a table_row key"},
		{"a row key with wrong bucket ID", fourth(tablekey.DecodeTableRowPrefix(append(binary.BigEndian.AppendUint16([]byte{0x01, 0x07}, (keyspace.BucketOf(testTenantType, "t1")+1)%keyspace.BucketCount), 't', '1', 0x00), testTenantType)), "decode a table_row key"},
		{"a row key with the bucket ID of another tenant type", fourth(tablekey.DecodeTableRowPrefix(rowKeyOf(t, otherTenantType, "t1"), testTenantType)), "does not match the tenant bucket"},
		{"a row key of a table with a tenant type at the bound", fourth(tablekey.DecodeTableRowPrefix(rowKeyOf(t, testTenantType, "t1"), keyspace.MaxTenantTypeID)), "tenant type ID"},
		{"an idempotency key truncated before tenant type ID", third(keyspace.DecodeIdempotencyKeyPrefix([]byte{0x05, 0x00})), "decode a idempotency_key key"},
		{"an idempotency key truncated before bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix(binary.BigEndian.AppendUint64([]byte{0x05}, testTenantType))), "decode a idempotency_key key"},
		{"an idempotency key with the tenant type ID 0", third(keyspace.DecodeIdempotencyKeyPrefix(idemKeyOf(0, keyspace.BucketOf(0, "t1"), "t1"))), "tenant type ID"},
		{"an idempotency key with a tenant type ID above the bound", third(keyspace.DecodeIdempotencyKeyPrefix(idemKeyOf(0xffff_0000_0000_0000, keyspace.BucketOf(0xffff_0000_0000_0000, "t1"), "t1"))), "tenant type ID"},
		{"an idempotency key with out-of-range bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix(idemKeyOf(testTenantType, 0x0400, "t"))), "decode a idempotency_key key"},
		{"an idempotency key with wrong bucket ID", third(keyspace.DecodeIdempotencyKeyPrefix(idemKeyOf(testTenantType, (keyspace.BucketOf(testTenantType, "t1")+1)%keyspace.BucketCount, "t1"))), "decode a idempotency_key key"},
		{"an idempotency key with the bucket ID of another tenant type", third(keyspace.DecodeIdempotencyKeyPrefix(idemKeyOf(testTenantType, keyspace.BucketOf(ids.TenantTypeID(otherTenantType), "t1"), "t1"))), "does not match the tenant bucket"},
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
	bad := keyspace.ForTenant(testTenantType, "a\x00b")
	errs := map[string]error{
		"TableRowPrefix":       second(tablekey.TableRowPrefix(1, bad)),
		"IndexEntryPrefix":     second(tablekey.IndexEntryPrefix(1, 2, bad)),
		"UniqueEntryPrefix":    second(tablekey.UniqueEntryPrefix(1, 2, bad)),
		"AutoIncrementKey":     second(tablekey.AutoIncrementKey(1, 2, bad)),
		"IdempotencyKeyPrefix": second(keyspace.IdempotencyKeyPrefix(bad)),
		"ConsumerStatePrefix":  second(consumerkey.ConsumerStatePrefix(1, bad)),
		"ColumnarWatermarkKey": second(tablekey.ColumnarWatermarkKey(1, bad)),
		"ColumnarMarkKey":      second(tablekey.ColumnarMarkKey(1, bad, 2)),
		"ColumnarMarkSpan":     second(tablekey.ColumnarMarkSpan(1, bad.Scope())),
		"TableRowSpan":         second(tablekey.TableRowSpan(1, bad.Scope())),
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
		{"table_row", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.TableRowPrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.TableRowSpan(7, s) }},
		{"index_entry", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.IndexEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.IndexEntrySpan(7, 2, s) }},
		{"unique_entry", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.UniqueEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.UniqueEntrySpan(7, 2, s) }},
		{"auto_increment", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.AutoIncrementKey(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.AutoIncrementSpan(7, 2, s) }},
		{"idempotency_key", keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", func(tn keyspace.Tenant) ([]byte, error) { return consumerkey.ConsumerStatePrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return consumerkey.ConsumerStateSpan(7, s) }},
		{"columnar_watermark", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.ColumnarWatermarkKey(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.ColumnarWatermarkSpan(7, s) }},
		{"columnar_mark", func(tn keyspace.Tenant) ([]byte, error) { return tablekey.ColumnarMarkKey(7, tn, 3) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.ColumnarMarkSpan(7, s) }},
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
			span, err := k.span(keyspace.ForTenant(testTenantType, own).Scope())
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range ids {
				prefix, err := k.prefix(keyspace.ForTenant(testTenantType, id))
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
		span := tablekey.TableRowGroupSpan(ids.ObjectID(id))
		for _, other := range []uint64{id - 1, id, id + 1} {
			for _, tn := range []keyspace.Tenant{keyspace.NoTenant(), keyspace.ForTenant(testTenantType, "a"), keyspace.ForTenant(testTenantType, "\xff")} {
				k := append(key(tablekey.TableRowPrefix(ids.ObjectID(other), tn)), 0xff)
				if got, want := span.Contains(k), other == id; got != want {
					t.Errorf("the range of the table %d holds the key %x of the table %d: %v, want %v", id, k, other, got, want)
				}
			}
		}
		if index := tablekey.IndexEntryGroupSpan(ids.ObjectID(id)); index.Contains(span.Start) || span.Contains(index.Start) {
			t.Errorf("the range of the rows and the range of the index entries of the table %d share a key", id)
		}
	}
}

// TestGroupIDReturnsTheIDAtTheStartOfAKey reads the first part of keys of
// kinds that begin with an ID, and of kinds that do not.
func TestGroupIDReturnsTheIDAtTheStartOfAKey(t *testing.T) {
	row, err := tablekey.TableRowPrefix(300, keyspace.ForTenant(testTenantType, "t"))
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
		strings.Repeat("x", 1016),
		strings.Repeat("x", 1017),
	}
	for _, typeID := range []uint64{testTenantType, otherTenantType, uint64(keyspace.MaxTenantTypeID - 1)} {
		for _, id := range inputs {
			sum := sha256.Sum256(append(binary.BigEndian.AppendUint64(nil, typeID), id...))
			want := binary.BigEndian.Uint16(sum[:2]) & 0x3ff
			got := keyspace.BucketOf(ids.TenantTypeID(typeID), id)
			if got != want {
				t.Errorf("BucketOf(%d, %q) = %d, want %d", typeID, id, got, want)
			}
			if got >= keyspace.BucketCount {
				t.Errorf("BucketOf(%d, %q) = %d, outside 0..%d", typeID, id, got, keyspace.BucketCount-1)
			}
			if again := keyspace.BucketOf(ids.TenantTypeID(typeID), id); again != got {
				t.Errorf("BucketOf(%d, %q) is not deterministic: %d != %d", typeID, id, again, got)
			}
		}
	}
	for _, id := range inputs {
		if len(id) > 1016 {
			continue
		}
		allocs := testing.AllocsPerRun(100, func() {
			_ = keyspace.BucketOf(testTenantType, id)
		})
		if allocs != 0 {
			t.Errorf("BucketOf(len=%d) allocated %.1f times/op, want 0", len(id), allocs)
		}
	}
}

func TestPrefixFreenessAcrossNoTenantEmptyTenantAndNUL(t *testing.T) {
	// ForTenant("a\x00") must be rejected by every tenant-bearing encoder.
	if _, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(testTenantType, "a\x00")); err == nil {
		t.Error("IdempotencyKeyPrefix accepted ForTenant(\"a\\x00\")")
	}
	if _, err := tablekey.TableRowPrefix(7, keyspace.ForTenant(testTenantType, "a\x00")); err == nil {
		t.Error("TableRowPrefix accepted ForTenant(\"a\\x00\")")
	}

	// For encTenant kinds, NoTenant(), ForTenant(""), and ForTenant("a") must
	// produce mutually prefix-free encodings and disjoint spans.
	tenants := []keyspace.Tenant{
		keyspace.NoTenant(),
		keyspace.ForTenant(testTenantType, ""),
		keyspace.ForTenant(testTenantType, "a"),
		keyspace.ForTenant(testTenantType, "aa"),
	}
	type encTenantKind struct {
		name   string
		prefix func(keyspace.Tenant) ([]byte, error)
		span   func(keyspace.Scope) (keyspace.Span, error)
	}
	kinds := []encTenantKind{
		{"idempotency_key", keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", func(tn keyspace.Tenant) ([]byte, error) { return consumerkey.ConsumerStatePrefix(9, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return consumerkey.ConsumerStateSpan(9, s) }},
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
		b := keyspace.BucketOf(testTenantType, id)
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
		{"table_row", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.TableRowPrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.TableRowSpan(7, s) }},
		{"index_entry", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.IndexEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.IndexEntrySpan(7, 2, s) }},
		{"unique_entry", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.UniqueEntryPrefix(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.UniqueEntrySpan(7, 2, s) }},
		{"auto_increment", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.AutoIncrementKey(7, 2, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.AutoIncrementSpan(7, 2, s) }},
		{"idempotency_key", true, keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", true, func(tn keyspace.Tenant) ([]byte, error) { return consumerkey.ConsumerStatePrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return consumerkey.ConsumerStateSpan(7, s) }},
		{"row_id_counter", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.RowIdCounterKey(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.RowIdCounterSpan(7, s) }},
		{"row_id_map", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.RowIdMapKey(7, tn, 1) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.RowIdMapSpan(7, s) }},
		{"columnar_watermark", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.ColumnarWatermarkKey(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.ColumnarWatermarkSpan(7, s) }},
		{"columnar_mark", false, func(tn keyspace.Tenant) ([]byte, error) { return tablekey.ColumnarMarkKey(7, tn, 1) }, func(s keyspace.Scope) (keyspace.Span, error) { return tablekey.ColumnarMarkSpan(7, s) }},
	}

	windows := [][2]uint16{{0, 1}, {0, 128}, {128, 256}, {511, 513}, {1023, 1024}, {0, 1024}}
	for _, k := range kinds {
		all, err := k.span(keyspace.AllTenants())
		if err != nil {
			t.Fatalf("%s AllTenants: %v", k.name, err)
		}
		for _, w := range windows {
			sp, err := k.span(keyspace.BucketsForType(testTenantType, w[0], w[1]))
			if err != nil {
				t.Fatalf("%s Buckets(%d, %d): %v", k.name, w[0], w[1], err)
			}
			for b := range uint16(keyspace.BucketCount) {
				p, err := k.prefix(keyspace.ForTenant(testTenantType, samples[b]))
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
			if _, err := k.span(keyspace.BucketsForType(testTenantType, bad[0], bad[1])); err == nil {
				t.Errorf("%s Buckets(%d, %d) succeeded, want error", k.name, bad[0], bad[1])
			}
		}
		for _, bad := range []uint64{0, uint64(keyspace.MaxTenantTypeID), math.MaxUint64} {
			if _, err := k.span(keyspace.BucketsForType(ids.TenantTypeID(bad), 0, keyspace.BucketCount)); err == nil {
				t.Errorf("%s BucketsForType(%d, ...) succeeded, want an error", k.name, bad)
			}
		}
	}
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// otherTenantType is a tenant type ID of the tests whose bucket of the
// tenant ID "t1" is not the bucket of "t1" of testTenantType.
const otherTenantType uint64 = 2

// idemKeyOf returns the start of an idempotency key with the tenant type ID
// typeID, the bucket ID bucket, and the tenant ID id, in the bytes of the
// layout, whether they agree or not.
func idemKeyOf(typeID uint64, bucket uint16, id string) []byte {
	b := binary.BigEndian.AppendUint64([]byte{0x05}, typeID)
	b = binary.BigEndian.AppendUint16(b, bucket)
	return append(append(b, id...), 0x00)
}

// rowKeyOf returns the start of a key of a row of the table 7 for the tenant
// ID id of the tenant type typeID.
func rowKeyOf(t *testing.T, typeID uint64, id string) []byte {
	t.Helper()
	k, err := tablekey.TableRowPrefix(7, keyspace.ForTenant(ids.TenantTypeID(typeID), id))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// For a kind whose keys always have a tenant part, the keys of many tenant
// types share one range. BucketsForType holds the keys of its tenant type in
// its bucket range and no other key, the keys with no tenant sort after the
// keys of every tenant, and a scope of a type that is not a tenant type
// fails.
func TestBucketsForTypeHoldsTheKeysOfOneTenantType(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	typeIDs := []uint64{testTenantType, otherTenantType, 1 << 40, uint64(keyspace.MaxTenantTypeID - 1)}
	type tenantKey struct {
		tn  keyspace.Tenant
		key []byte
	}
	kinds := []struct {
		name   string
		prefix func(keyspace.Tenant) ([]byte, error)
		span   func(keyspace.Scope) (keyspace.Span, error)
	}{
		{"idempotency_key", keyspace.IdempotencyKeyPrefix, keyspace.IdempotencyKeySpan},
		{"consumer_state", func(tn keyspace.Tenant) ([]byte, error) { return consumerkey.ConsumerStatePrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return consumerkey.ConsumerStateSpan(7, s) }},
		{"stream_event", func(tn keyspace.Tenant) ([]byte, error) { return streamkey.StreamEventPrefix(7, tn) }, func(s keyspace.Scope) (keyspace.Span, error) { return streamkey.StreamEventSpan(7, s) }},
	}
	for _, k := range kinds {
		var all []tenantKey
		for range 400 {
			tn := keyspace.ForTenant(ids.TenantTypeID(typeIDs[r.IntN(len(typeIDs))]), fmt.Sprintf("t-%d", r.IntN(1000)))
			p, err := k.prefix(tn)
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, tenantKey{tn, append(p, 0xaa, 0xff)})
		}
		none, err := k.prefix(keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		none = append(none, 0x00)
		for _, tk := range all {
			if bytes.Compare(tk.key, none) >= 0 {
				t.Fatalf("%s: the key %x of a tenant sorts at or after the key %x with no tenant", k.name, tk.key, none)
			}
		}
		for range 200 {
			typeID := typeIDs[r.IntN(len(typeIDs))]
			start := uint16(r.IntN(keyspace.BucketCount))
			end := start + 1 + uint16(r.IntN(keyspace.BucketCount-int(start)))
			sp, err := k.span(keyspace.BucketsForType(ids.TenantTypeID(typeID), start, end))
			if err != nil {
				t.Fatalf("%s BucketsForType(%d, %d, %d): %v", k.name, typeID, start, end, err)
			}
			if sp.Contains(none) {
				t.Fatalf("%s BucketsForType(%d, %d, %d) holds the key with no tenant", k.name, typeID, start, end)
			}
			for _, tk := range all {
				want := tk.tn.TypeID() == ids.TenantTypeID(typeID) && tk.tn.Bucket() >= start && tk.tn.Bucket() < end
				if got := sp.Contains(tk.key); got != want {
					t.Fatalf("%s BucketsForType(%d, %d, %d).Contains(type %d, bucket %d) = %t, want %t", k.name, typeID, start, end, tk.tn.TypeID(), tk.tn.Bucket(), got, want)
				}
			}
		}
		for _, bad := range []uint64{0, uint64(keyspace.MaxTenantTypeID), math.MaxUint64} {
			if _, err := k.span(keyspace.BucketsForType(ids.TenantTypeID(bad), 0, keyspace.BucketCount)); err == nil {
				t.Errorf("%s BucketsForType(%d, ...) succeeded, want an error", k.name, bad)
			}
			if _, err := k.prefix(keyspace.ForTenant(ids.TenantTypeID(bad), "t")); err == nil {
				t.Errorf("%s: the key of the tenant type ID %d encoded, want an error", k.name, bad)
			}
		}
	}
}

// A table has one tenant type, so the key of a row does not hold the type:
// the decode takes it from the table, and refuses a key whose bucket is the
// bucket of the tenant ID in another type.
func TestTheKeyOfARowTakesItsTenantTypeFromTheTable(t *testing.T) {
	for _, typeID := range []uint64{testTenantType, otherTenantType} {
		tn := keyspace.ForTenant(ids.TenantTypeID(typeID), "t1")
		k, err := tablekey.TableRowPrefix(7, tn)
		if err != nil {
			t.Fatal(err)
		}
		if want := bucketedTenantID(t, []byte{0x01, 0x07}, "t1")[:2]; !bytes.Equal(k[:2], want) {
			t.Fatalf("the key %x does not start with the tag and the table ID %x", k, want)
		}
		if got := binary.BigEndian.Uint16(k[2:4]); got != keyspace.BucketOf(ids.TenantTypeID(typeID), "t1") {
			t.Errorf("the key of type %d has the bucket %d, want %d", typeID, got, keyspace.BucketOf(ids.TenantTypeID(typeID), "t1"))
		}
		_, got, _, err := tablekey.DecodeTableRowPrefix(k, ids.TenantTypeID(typeID))
		if err != nil || got != tn {
			t.Errorf("DecodeTableRowPrefix(type %d) = %+v, %v, want %+v", typeID, got, err, tn)
		}
		if _, _, rest, err := tablekey.DecodeTableRowPrefix(k, 0); err != nil || !bytes.Equal(rest, k[2:]) {
			t.Errorf("DecodeTableRowPrefix(no tenant) = %x, %v, want the bytes after the table ID", rest, err)
		}
	}
}

var objectCatalogSink bool

func TestIsObjectCatalogKey(t *testing.T) {
	for _, k := range keys.Kinds() {
		want := k == keys.Descriptor || k == keys.Name
		longKey := append(k.Tag(), make([]byte, 48)...)
		for _, sample := range [][]byte{k.Tag(), append(k.Tag(), 0x01, 0xff), longKey} {
			if got := keyspace.IsObjectCatalogKey(sample); got != want {
				t.Errorf("IsObjectCatalogKey(%x) for %s = %t, want %t", sample, k.Name(), got, want)
			}
		}
	}
	for _, sample := range [][]byte{nil, {}, {0x00}, {0x07}, {0x0a}, {0xff}, append([]byte{0x07}, make([]byte, 48)...), append([]byte{0x0a}, make([]byte, 48)...)} {
		if keyspace.IsObjectCatalogKey(sample) {
			t.Errorf("IsObjectCatalogKey(%x) = true, want false", sample)
		}
	}
	longMatch := append(keys.Name.Tag(), make([]byte, 48)...)
	longMiss := append(keys.IdCounter.Tag(), make([]byte, 48)...)
	if allocs := testing.AllocsPerRun(100, func() { objectCatalogSink = keyspace.IsObjectCatalogKey(longMatch) }); allocs != 0 {
		t.Errorf("IsObjectCatalogKey(match, len>32) allocated %.1f times/op, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() { objectCatalogSink = keyspace.IsObjectCatalogKey(longMiss) }); allocs != 0 {
		t.Errorf("IsObjectCatalogKey(miss, len>32) allocated %.1f times/op, want 0", allocs)
	}
}

func TestOverlapsObjectCatalog(t *testing.T) {
	pad := make([]byte, 48)
	longDescLo := append(keys.Descriptor.Tag(), pad...)
	longDescHi := append(append(keys.Descriptor.Tag(), pad...), 0x01)
	longNameLo := append(keys.Name.Tag(), pad...)
	longNameHi := append(append(keys.Name.Tag(), pad...), 0x01)
	longMissLo := append(keys.IdCounter.Tag(), pad...)
	longMissHi := append(append(keys.IdCounter.Tag(), pad...), 0x01)

	tests := []struct {
		name         string
		lower, upper []byte
		want         bool
	}{
		{"before descriptor", []byte{0x07}, []byte{0x08}, false},
		{"nil lower before descriptor", nil, []byte{0x08}, false},
		{"nil lower into descriptor", nil, []byte{0x08, 0x00}, true},
		{"exact descriptor", keys.Descriptor.Tag(), keys.Descriptor.End(), true},
		{"subrange descriptor", []byte{0x08, 0x05}, []byte{0x08, 0x06}, true},
		{"descriptor high boundary", []byte{0x08, 0xff}, []byte{0x09}, true},
		{"exact name", keys.Name.Tag(), keys.Name.End(), true},
		{"subrange name", []byte{0x09, 0x01}, []byte{0x09, 0x02}, true},
		{"name high boundary", []byte{0x09, 0xff}, []byte{0x0a}, true},
		{"both descriptor and name", keys.Descriptor.Tag(), keys.Name.End(), true},
		{"spanning both from before", []byte{0x07}, []byte{0x0b}, true},
		{"spanning midpoint", []byte{0x08, 0x50}, []byte{0x09, 0x50}, true},
		{"unbounded from nil", nil, nil, true},
		{"unbounded from descriptor", keys.Descriptor.Tag(), nil, true},
		{"unbounded from name", keys.Name.Tag(), nil, true},
		{"unbounded from inside name", []byte{0x09, 0x50}, nil, true},
		{"unbounded from before", []byte{0x07}, nil, true},
		{"unbounded after name", keys.Name.End(), nil, false},
		{"unbounded far after name", []byte{0x0a, 0x00}, nil, false},
		{"after name", []byte{0x0a}, []byte{0x0b}, false},
		{"empty at descriptor", keys.Descriptor.Tag(), keys.Descriptor.Tag(), false},
		{"empty inside name", []byte{0x09, 0x01}, []byte{0x09, 0x01}, false},
		{"empty nil to empty slice", nil, []byte{}, false},
		{"empty slice to empty slice", []byte{}, []byte{}, false},
		{"inverted descriptor to empty slice", keys.Descriptor.Tag(), []byte{}, false},
		{"inverted name before descriptor", keys.Name.Tag(), keys.Descriptor.Tag(), false},
		{"inverted inside descriptor", []byte{0x08, 0x05}, []byte{0x08, 0x04}, false},
		{"inverted after to before", []byte{0x0a}, []byte{0x07}, false},
		{"long descriptor overlap", longDescLo, longDescHi, true},
		{"long name overlap", longNameLo, longNameHi, true},
		{"long miss disjoint", longMissLo, longMissHi, false},
	}
	for _, tc := range tests {
		if got := keyspace.OverlapsObjectCatalog(tc.lower, tc.upper); got != tc.want {
			t.Errorf("%s: OverlapsObjectCatalog(%x, %x) = %t, want %t", tc.name, tc.lower, tc.upper, got, tc.want)
		}
	}

	allocChecks := []struct {
		name         string
		lower, upper []byte
	}{
		{"overlap_gt32", longNameLo, longNameHi},
		{"miss_gt32", longMissLo, longMissHi},
		{"unbounded_gt32", longMissLo, nil},
	}
	for _, tc := range allocChecks {
		if allocs := testing.AllocsPerRun(100, func() {
			objectCatalogSink = keyspace.OverlapsObjectCatalog(tc.lower, tc.upper)
		}); allocs != 0 {
			t.Errorf("%s allocated %.1f times/op, want 0", tc.name, allocs)
		}
	}
}
