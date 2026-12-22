package keyspace_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

func mustFenceCaller(tb testing.TB, tokenName, issuerName opt.Val[string]) keyspace.FenceCaller {
	tb.Helper()
	c, err := keyspace.NewFenceCaller(tokenName, issuerName, opt.None[string]())
	if err != nil {
		tb.Fatalf("NewFenceCaller(%+v, %+v): %v", tokenName, issuerName, err)
	}
	return c
}

func tenantFenceSeeds() []keyspace.TenantFence {
	maxASCII := strings.Repeat("a", 63)
	maxUTF8 := strings.Repeat("é", 31) + "z" // 63 UTF-8 bytes
	return []keyspace.TenantFence{
		{},
		{FenceID: [16]byte{1, 15: 2}, TokenDigest: [32]byte{3, 31: 4}, FencedAtMicros: 1_700_000_000_000_000},
		{FenceID: [16]byte{0: 0xff, 15: 0xff}, TokenDigest: [32]byte{0: 0xff, 31: 0xff}, FencedAtMicros: math.MinInt64},
		{FencedAtMicros: math.MaxInt64},
		{
			FenceID:        [16]byte{1, 2, 3},
			TokenDigest:    [32]byte{4, 5, 6},
			FencedAtMicros: 42,
			Caller:         mustFenceCallerOrPanic(opt.Some("ops_token"), opt.None[string]()),
		},
		{
			FenceID:        [16]byte{7, 8, 9},
			TokenDigest:    [32]byte{10, 11, 12},
			FencedAtMicros: 99,
			Caller:         mustFenceCallerOrPanic(opt.None[string](), opt.Some("oidc_issuer")),
		},
		{
			FenceID:        [16]byte{13, 14, 15},
			TokenDigest:    [32]byte{16, 17, 18},
			FencedAtMicros: 123,
			Caller:         mustFenceCallerOrPanic(opt.Some(maxASCII), opt.Some(maxUTF8)),
		},
	}
}

func mustFenceCallerOrPanic(tokenName, issuerName opt.Val[string]) keyspace.FenceCaller {
	c, err := keyspace.NewFenceCaller(tokenName, issuerName, opt.None[string]())
	if err != nil {
		panic(err)
	}
	return c
}

func TestTenantFenceRoundTrips(t *testing.T) {
	for _, f := range tenantFenceSeeds() {
		v := keyspace.EncodeTenantFence(f)
		if f.Caller == (keyspace.FenceCaller{}) && len(v) != 57 {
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
	withBoth := keyspace.TenantFence{
		FenceID:        f.FenceID,
		TokenDigest:    f.TokenDigest,
		FencedAtMicros: f.FencedAtMicros,
		Caller:         mustFenceCaller(t, opt.Some("tok"), opt.Some("iss")),
	}
	wantBoth := append([]byte{0x03}, want[1:]...)
	wantBoth = append(wantBoth, 3, 't', 'o', 'k', 3, 'i', 's', 's')
	if v := keyspace.EncodeTenantFence(withBoth); !bytes.Equal(v, wantBoth) {
		t.Fatalf("EncodeTenantFence(with caller) = %x, want %x", v, wantBoth)
	}
}

func TestNewFenceCallerValidation(t *testing.T) {
	c := mustFenceCaller(t, opt.Some("ops"), opt.Some("idp"))
	if got, ok := c.TokenName().Get(); !ok || got != "ops" {
		t.Fatalf("TokenName = %q, %t, want ops, true", got, ok)
	}
	if got, ok := c.IssuerName().Get(); !ok || got != "idp" {
		t.Fatalf("IssuerName = %q, %t, want idp, true", got, ok)
	}
	if c.Subject().IsSome() {
		t.Fatalf("Subject = %+v, want None", c.Subject())
	}
	zero := keyspace.FenceCaller{}
	if zero.TokenName().IsSome() || zero.IssuerName().IsSome() || zero.Subject().IsSome() {
		t.Fatalf("zero FenceCaller has present fields: %+v", zero)
	}
	cases := []struct {
		name       string
		tokenName  opt.Val[string]
		issuerName opt.Val[string]
		subject    opt.Val[string]
	}{
		{"empty token name", opt.Some(""), opt.None[string](), opt.None[string]()},
		{"empty issuer name", opt.None[string](), opt.Some(""), opt.None[string]()},
		{"invalid utf8 token name", opt.Some("\xff"), opt.None[string](), opt.None[string]()},
		{"invalid utf8 issuer name", opt.None[string](), opt.Some("a\xfe"), opt.None[string]()},
		{"token name 64 bytes", opt.Some(strings.Repeat("a", 64)), opt.None[string](), opt.None[string]()},
		{"issuer name 64 bytes", opt.None[string](), opt.Some(strings.Repeat("é", 32)), opt.None[string]()},
		{"empty subject present", opt.None[string](), opt.None[string](), opt.Some("")},
		{"non-empty subject present", opt.None[string](), opt.Some("idp"), opt.Some("alice")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := keyspace.NewFenceCaller(tc.tokenName, tc.issuerName, tc.subject); err == nil {
				t.Fatalf("NewFenceCaller succeeded with %+v, want error", got)
			}
		})
	}
}

// A value of another size, with unknown flags, or with malformed caller
// fields does not decode: each fence has one encoding.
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
	for _, flags := range []byte{0x04, 0x05, 0x08, 0x80, 0xff} {
		bad := bytes.Clone(valid)
		bad[0] = flags
		if f, err := keyspace.DecodeTenantFence(bad); err == nil {
			t.Errorf("the value with the flags %#02x decoded as %+v", flags, f)
		}
	}
	base := valid[1:57]
	withFlags := func(flags byte, tail ...byte) []byte {
		b := make([]byte, 0, 57+len(tail))
		b = append(b, flags)
		b = append(b, base...)
		return append(b, tail...)
	}
	badValues := []struct {
		name string
		data []byte
	}{
		{"flag 0x01 missing length", withFlags(0x01)},
		{"flag 0x01 length 0", withFlags(0x01, 0x00)},
		{"flag 0x01 non-canonical varint len 1", withFlags(0x01, 0x81, 0x00, 'a')},
		{"flag 0x01 non-canonical varint len 0", withFlags(0x01, 0x80, 0x00)},
		{"flag 0x01 truncated varint", withFlags(0x01, 0x81)},
		{"flag 0x01 overflow varint", withFlags(0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02)},
		{"flag 0x01 length 64", withFlags(0x01, append([]byte{64}, bytes.Repeat([]byte{'a'}, 64)...)...)},
		{"flag 0x01 length 127", withFlags(0x01, append([]byte{127}, bytes.Repeat([]byte{'a'}, 127)...)...)},
		{"flag 0x01 truncated name", withFlags(0x01, 3, 'a', 'b')},
		{"flag 0x01 invalid utf8", withFlags(0x01, 2, 'a', 0xff)},
		{"flag 0x01 trailing byte", withFlags(0x01, 1, 'a', 0x00)},
		{"flag 0x02 length 0", withFlags(0x02, 0x00)},
		{"flag 0x02 non-canonical varint len 1", withFlags(0x02, 0x81, 0x00, 'i')},
		{"flag 0x02 length 64", withFlags(0x02, append([]byte{64}, bytes.Repeat([]byte{'i'}, 64)...)...)},
		{"flag 0x02 invalid utf8", withFlags(0x02, 1, 0xfe)},
		{"flag 0x03 missing second field", withFlags(0x03, 1, 'a')},
		{"flag 0x03 trailing byte", withFlags(0x03, 1, 'a', 1, 'b', 0x00)},
		{"flag 0x03 second length 0", withFlags(0x03, 1, 'a', 0x00)},
	}
	for _, tc := range badValues {
		if f, err := keyspace.DecodeTenantFence(tc.data); err == nil {
			t.Errorf("%s decoded as %+v, want error", tc.name, f)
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
