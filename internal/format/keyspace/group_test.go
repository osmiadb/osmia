package keyspace_test

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// TestTheGroupIsTheTagAndTheFirstPart checks the group of keys of each kind
// of first part: the keys of one table share a group, and the keys of
// another table or of another kind are in other groups.
func TestTheGroupIsTheTagAndTheFirstPart(t *testing.T) {
	row := func(table uint64, pk string) []byte {
		return keyenc.AppendString(keyenc.AppendUint(keys.TableRow.Tag(), table), pk)
	}
	tenant, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(testTenantType, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	emptyTenant, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(testTenantType, ""))
	if err != nil {
		t.Fatal(err)
	}
	noTenant, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	wrongBucket := append(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint64(keys.IdempotencyKey.Tag(), testTenantType), (keyspace.BucketOf(testTenantType, "acme")+1)%keyspace.BucketCount), "acme\x00k1"...)
	cases := []struct {
		name string
		key  []byte
		want int
	}{
		{"a row of a table with a one-byte ID", row(7, "a"), 2},
		{"a row of a table with a three-byte ID", row(1000, "a"), 4},
		{"the prefix of the rows of a table", keyenc.AppendUint(keys.TableRow.Tag(), 1000), 4},
		{"an index entry", keyenc.AppendString(keyenc.AppendUint(keyenc.AppendUint(keys.IndexEntry.Tag(), 9), 2), "v"), 2},
		{"a descriptor", keyenc.AppendUint(keys.Descriptor.Tag(), 300), 4},
		{"the end of a Stream", keyenc.AppendUint(keys.StreamEnd.Tag(), 300), 4},
		{"an idempotency key with a tenant ID", append(bytes.Clone(tenant), "k1"...), 16},
		{"an idempotency key with an empty tenant ID", append(bytes.Clone(emptyTenant), "k1"...), 12},
		{"an idempotency key with no tenant ID", append(bytes.Clone(noTenant), "k1"...), 3},
		{"the id_counter key", keys.IdCounter.Tag(), 1},
		{"the shard_map key", keys.ShardMap.Tag(), 1},
		{"a role", append(keys.Role.Tag(), "admin"...), 1},
		{"a key of statement statistics", append(keys.StatementStats.Tag(), 1, 2, 3), 1},
		{"a key that ends inside its ID", append(keys.TableRow.Tag(), 0xf9, 1), 1},
		{"a key with an ID that is longer than its value needs", append(keys.TableRow.Tag(), 0xf8, 1, 'a'), 1},
		{"an idempotency key that ends inside its tenant type ID", append(keys.IdempotencyKey.Tag(), 0x00), 1},
		{"an idempotency key that ends inside its bucket ID", append(binary.BigEndian.AppendUint64(keys.IdempotencyKey.Tag(), testTenantType), 0x00), 1},
		{"an idempotency key that ends inside its tenant ID", append(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint64(keys.IdempotencyKey.Tag(), testTenantType), keyspace.BucketOf(testTenantType, "acme")), "acme"...), 1},
		{"an idempotency key with a mismatched bucket ID", wrongBucket, 1},
		{"a key that no tag begins", []byte{0xff, 1, 2}, 0},
		{"the empty key", nil, 0},
	}
	for _, c := range cases {
		if got := keyspace.Group(c.key); got != c.want {
			t.Errorf("the group of %s, % x, is %d bytes, want %d", c.name, c.key, got, c.want)
		}
	}
	// Idempotency group prefix equals [tag][8B tenant_type_id][2B bucket_id][tenant_id][0x00] so
	// both PURGE TENANT and bucket-range deletions cover the whole group.
	k1 := append(bytes.Clone(tenant), "k1"...)
	k2 := append(bytes.Clone(tenant), "k2"...)
	g1, g2 := keyspace.Group(k1), keyspace.Group(k2)
	if !bytes.Equal(k1[:g1], tenant) || !bytes.Equal(k2[:g2], tenant) {
		t.Errorf("idempotency group prefix = %x / %x, want %x", k1[:g1], k2[:g2], tenant)
	}
	purgeSpan, err := keyspace.IdempotencyKeySpan(keyspace.ForTenant(testTenantType, "acme").Scope())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(purgeSpan.Start, k1[:g1]) {
		t.Errorf("PURGE TENANT span start %x != group prefix %x", purgeSpan.Start, k1[:g1])
	}
	b := keyspace.BucketOf(testTenantType, "acme")
	bSpan, err := keyspace.IdempotencyKeySpan(keyspace.BucketsForType(testTenantType, b, b+1))
	if err != nil {
		t.Fatal(err)
	}
	if !bSpan.Contains(k1[:g1]) || bytes.Compare(keyenc.PrefixEnd(k1[:g1]), bSpan.End) > 0 {
		t.Errorf("bucket span [%x, %x) does not cover whole idempotency group %x", bSpan.Start, bSpan.End, k1[:g1])
	}

	a, bRow, other := row(1000, "a"), row(1000, "zz"), row(1001, "a")
	if ga, gb := keyspace.Group(a), keyspace.Group(bRow); !bytes.Equal(a[:ga], bRow[:gb]) {
		t.Errorf("two rows of one table have the groups % x and % x, want one group", a[:ga], bRow[:gb])
	}
	if ga, gOther := keyspace.Group(a), keyspace.Group(other); bytes.Equal(a[:ga], other[:gOther]) {
		t.Errorf("the rows of two tables have the same group % x", a[:ga])
	}
}

// TestTheGroupIsAPrefixOfTheKey checks random keys: Group returns a length
// from 0 to the length of the key, the same for the same key.
func TestTheGroupIsAPrefixOfTheKey(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 10000 {
		key := make([]byte, r.IntN(12))
		for i := range key {
			key[i] = byte(r.IntN(256))
			if i == 0 {
				key[i] = byte(r.IntN(0x16))
			}
		}
		n := keyspace.Group(key)
		if n < 0 || n > len(key) || keyspace.Group(bytes.Clone(key)) != n {
			t.Fatalf("the group of % x is %d bytes, want the same length from 0 to %d", key, n, len(key))
		}
	}
}
