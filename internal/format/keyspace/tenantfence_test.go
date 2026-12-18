package keyspace_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func tenantFenceSeeds() []keyspace.TenantFence {
	return []keyspace.TenantFence{
		{},
		{FenceID: [16]byte{1, 15: 2}, TokenDigest: [32]byte{3, 31: 4}, FencedAtMicros: 1_700_000_000_000_000},
		{FenceID: [16]byte{0: 0xff, 15: 0xff}, TokenDigest: [32]byte{0: 0xff, 31: 0xff}, FencedAtMicros: math.MinInt64},
		{FencedAtMicros: math.MaxInt64},
	}
}

func TestTenantFenceRoundTrips(t *testing.T) {
	for _, f := range tenantFenceSeeds() {
		v := keyspace.EncodeTenantFence(f)
		if len(v) != 57 {
			t.Fatalf("EncodeTenantFence(%+v) has %d bytes, want 57", f, len(v))
		}
		got, err := keyspace.DecodeTenantFence(v)
		if err != nil || got != f {
			t.Fatalf("DecodeTenantFence(EncodeTenantFence(%+v)) = %+v, %v", f, got, err)
		}
	}
}

func TestTenantFenceHasItsLayout(t *testing.T) {
	f := tenantFenceSeeds()[1]
	want := []byte{0}
	want = append(want, f.FenceID[:]...)
	want = append(want, f.TokenDigest[:]...)
	want = binary.BigEndian.AppendUint64(want, 1_700_000_000_000_000)
	if v := keyspace.EncodeTenantFence(f); !bytes.Equal(v, want) {
		t.Fatalf("EncodeTenantFence = %x, want %x", v, want)
	}
}

// A value of another size, or with a flag, does not decode: each fence has
// one encoding.
func TestDecodeTenantFenceRefusesOtherValues(t *testing.T) {
	valid := keyspace.EncodeTenantFence(tenantFenceSeeds()[1])
	for n := range len(valid) {
		if f, err := keyspace.DecodeTenantFence(valid[:n]); err == nil {
			t.Errorf("the first %d bytes decoded as %+v", n, f)
		}
	}
	if f, err := keyspace.DecodeTenantFence(append(bytes.Clone(valid), 0)); err == nil {
		t.Errorf("the value with a byte after its last field decoded as %+v", f)
	}
	for _, flags := range []byte{1, 0x80, 0xff} {
		bad := bytes.Clone(valid)
		bad[0] = flags
		if f, err := keyspace.DecodeTenantFence(bad); err == nil {
			t.Errorf("the value with the flags %#02x decoded as %+v", flags, f)
		}
	}
}

// The key of the fence of a tenant has the tag 1e and the tenant, and the
// span of a tenant type holds the keys of its tenants and of no other type.
func TestTenantFenceKeyAndSpans(t *testing.T) {
	tn := keyspace.ForTenant(testTenantType, "acme")
	k, err := keyspace.TenantFenceKey(tn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(k, keys.TenantFence.Tag()) || !bytes.Equal(keys.TenantFence.Tag(), []byte{0x1e}) {
		t.Fatalf("TenantFenceKey = %x, want the tag 1e", k)
	}
	if got, err := keyspace.DecodeTenantFenceKey(k); err != nil || got != tn {
		t.Fatalf("DecodeTenantFenceKey(%x) = %v, %v, want %v", k, got, err, tn)
	}
	span, err := keyspace.TenantFenceTypeSpan(testTenantType)
	if err != nil {
		t.Fatal(err)
	}
	other, err := keyspace.TenantFenceKey(keyspace.ForTenant(testTenantType+1, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	if !span.Contains(k) || span.Contains(other) {
		t.Errorf("TenantFenceTypeSpan(%d) = [%x, %x): holds %x %t, holds %x of another type %t", testTenantType, span.Start, span.End, k, span.Contains(k), other, span.Contains(other))
	}
	all, err := keyspace.TenantFenceSpan(keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	if !all.Contains(k) || !all.Contains(other) || bytes.Compare(all.Start, span.Start) > 0 || bytes.Compare(all.End, span.End) < 0 {
		t.Errorf("TenantFenceSpan(AllTenants()) = [%x, %x) does not hold the span of a type", all.Start, all.End)
	}
	for _, typeID := range []uint64{0, uint64(keyspace.MaxTenantTypeID)} {
		if s, err := keyspace.TenantFenceTypeSpan(ids.TenantTypeID(typeID)); err == nil {
			t.Errorf("TenantFenceTypeSpan(%d) = %+v, want an error", typeID, s)
		}
	}
}
