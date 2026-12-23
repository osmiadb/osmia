package keyspace_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

func mustFenceCaller(tb testing.TB, tokenName, issuerName, subject opt.Val[string]) keyspace.FenceCaller {
	tb.Helper()
	c, err := keyspace.NewFenceCaller(tokenName, issuerName, subject)
	if err != nil {
		tb.Fatalf("NewFenceCaller(%+v, %+v, %+v): %v", tokenName, issuerName, subject, err)
	}
	return c
}

func tenantFenceSeeds() []keyspace.TenantFence {
	maxASCII := strings.Repeat("a", 63)
	maxUTF8 := strings.Repeat("é", 31) + "z" // 63 UTF-8 bytes
	sub127 := strings.Repeat("s", 127)
	sub128 := strings.Repeat("u", 128)
	subMax := strings.Repeat("é", keyspace.FenceCallerSubjectMaxBytes/2) // 1024 UTF-8 bytes
	return []keyspace.TenantFence{
		{},
		{FenceID: [16]byte{1, 15: 2}, TokenDigest: [32]byte{3, 31: 4}, FencedAtMicros: 1_700_000_000_000_000},
		{FenceID: [16]byte{0: 0xff, 15: 0xff}, TokenDigest: [32]byte{0: 0xff, 31: 0xff}, FencedAtMicros: math.MinInt64},
		{FencedAtMicros: math.MaxInt64},
		{
			FenceID:        [16]byte{1, 2, 3},
			TokenDigest:    [32]byte{4, 5, 6},
			FencedAtMicros: 42,
			Caller:         mustFenceCallerOrPanic(opt.Some("ops_token"), opt.None[string](), opt.None[string]()),
		},
		{
			FenceID:        [16]byte{7, 8, 9},
			TokenDigest:    [32]byte{10, 11, 12},
			FencedAtMicros: 99,
			Caller:         mustFenceCallerOrPanic(opt.None[string](), opt.Some("oidc_issuer"), opt.Some("user-123")),
		},
		{
			FenceID:        [16]byte{13, 14, 15},
			TokenDigest:    [32]byte{16, 17, 18},
			FencedAtMicros: 123,
			Caller:         mustFenceCallerOrPanic(opt.Some(maxASCII), opt.None[string](), opt.None[string]()),
		},
		{
			FenceID:        [16]byte{19, 20, 21},
			TokenDigest:    [32]byte{22, 23, 24},
			FencedAtMicros: 456,
			Caller:         mustFenceCallerOrPanic(opt.None[string](), opt.Some(maxUTF8), opt.Some(sub127)),
		},
		{
			FenceID:        [16]byte{25, 26, 27},
			TokenDigest:    [32]byte{28, 29, 30},
			FencedAtMicros: 789,
			Caller:         mustFenceCallerOrPanic(opt.None[string](), opt.Some("idp"), opt.Some(sub128)),
		},
		{
			FenceID:        [16]byte{31, 32, 33},
			TokenDigest:    [32]byte{34, 35, 36},
			FencedAtMicros: 999,
			Caller:         mustFenceCallerOrPanic(opt.None[string](), opt.Some("idp"), opt.Some(subMax)),
		},
	}
}

func mustFenceCallerOrPanic(tokenName, issuerName, subject opt.Val[string]) keyspace.FenceCaller {
	c, err := keyspace.NewFenceCaller(tokenName, issuerName, subject)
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
	withTok := keyspace.TenantFence{
		FenceID:        f.FenceID,
		TokenDigest:    f.TokenDigest,
		FencedAtMicros: f.FencedAtMicros,
		Caller:         mustFenceCaller(t, opt.Some("tok"), opt.None[string](), opt.None[string]()),
	}
	wantTok := append([]byte{0x01}, want[1:]...)
	wantTok = append(wantTok, 3, 't', 'o', 'k')
	if v := keyspace.EncodeTenantFence(withTok); !bytes.Equal(v, wantTok) {
		t.Fatalf("EncodeTenantFence(with token) = %x, want %x", v, wantTok)
	}
	sub128 := strings.Repeat("x", 128)
	withJWT := keyspace.TenantFence{
		FenceID:        f.FenceID,
		TokenDigest:    f.TokenDigest,
		FencedAtMicros: f.FencedAtMicros,
		Caller:         mustFenceCaller(t, opt.None[string](), opt.Some("iss"), opt.Some(sub128)),
	}
	wantJWT := append([]byte{0x06}, want[1:]...)
	wantJWT = append(wantJWT, 3, 'i', 's', 's')
	wantJWT = binary.AppendUvarint(wantJWT, 128)
	wantJWT = append(wantJWT, sub128...)
	if v := keyspace.EncodeTenantFence(withJWT); !bytes.Equal(v, wantJWT) {
		t.Fatalf("EncodeTenantFence(with jwt) = %x, want %x", v, wantJWT)
	}
}

func TestNewFenceCallerValidation(t *testing.T) {
	cTok := mustFenceCaller(t, opt.Some("ops"), opt.None[string](), opt.None[string]())
	if got, ok := cTok.TokenName().Get(); !ok || got != "ops" {
		t.Fatalf("TokenName = %q, %t, want ops, true", got, ok)
	}
	if cTok.IssuerName().IsSome() || cTok.Subject().IsSome() {
		t.Fatalf("token caller has unexpected jwt fields: %+v", cTok)
	}
	cJWT := mustFenceCaller(t, opt.None[string](), opt.Some("idp"), opt.Some("alice"))
	if cJWT.TokenName().IsSome() {
		t.Fatalf("TokenName = %+v, want None", cJWT.TokenName())
	}
	if got, ok := cJWT.IssuerName().Get(); !ok || got != "idp" {
		t.Fatalf("IssuerName = %q, %t, want idp, true", got, ok)
	}
	if got, ok := cJWT.Subject().Get(); !ok || got != "alice" {
		t.Fatalf("Subject = %q, %t, want alice, true", got, ok)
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
		{"empty issuer name", opt.None[string](), opt.Some(""), opt.Some("alice")},
		{"empty subject", opt.None[string](), opt.Some("idp"), opt.Some("")},
		{"invalid utf8 token name", opt.Some("\xff"), opt.None[string](), opt.None[string]()},
		{"invalid utf8 issuer name", opt.None[string](), opt.Some("a\xfe"), opt.Some("alice")},
		{"invalid utf8 subject", opt.None[string](), opt.Some("idp"), opt.Some("a\xff")},
		{"token name 64 bytes", opt.Some(strings.Repeat("a", 64)), opt.None[string](), opt.None[string]()},
		{"issuer name 64 bytes", opt.None[string](), opt.Some(strings.Repeat("é", 32)), opt.Some("alice")},
		{"subject 1025 bytes", opt.None[string](), opt.Some("idp"), opt.Some(strings.Repeat("a", keyspace.FenceCallerSubjectMaxBytes+1))},
		{"issuer without subject (0x02)", opt.None[string](), opt.Some("idp"), opt.None[string]()},
		{"token and issuer (0x03)", opt.Some("ops"), opt.Some("idp"), opt.None[string]()},
		{"subject only (0x04)", opt.None[string](), opt.None[string](), opt.Some("alice")},
		{"token and subject (0x05)", opt.Some("ops"), opt.None[string](), opt.Some("alice")},
		{"all three (0x07)", opt.Some("ops"), opt.Some("idp"), opt.Some("alice")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := keyspace.NewFenceCaller(tc.tokenName, tc.issuerName, tc.subject); err == nil {
				t.Fatalf("NewFenceCaller succeeded with %+v, want error", got)
			}
		})
	}
}

func TestFenceCallerSubjectRedaction(t *testing.T) {
	secretSub := "SECRETSUB-fence-caller"
	c1 := mustFenceCaller(t, opt.None[string](), opt.Some("idp"), opt.Some(secretSub))
	c2 := mustFenceCaller(t, opt.None[string](), opt.Some("idp"), opt.Some(strings.Clone(secretSub)))
	cOther := mustFenceCaller(t, opt.None[string](), opt.Some("idp"), opt.Some("other-subject"))
	if got, ok := c1.Subject().Get(); !ok || got != secretSub {
		t.Fatalf("Subject() = %q, %t, want %q, true", got, ok, secretSub)
	}
	if c1 != c2 {
		t.Fatal("distinct NewFenceCaller calls with the same subject must compare equal")
	}
	if c1 == cOther {
		t.Fatal("FenceCaller values with distinct subjects must not compare equal")
	}
	if (keyspace.FenceCaller{}).Subject().IsSome() {
		t.Fatal("zero FenceCaller must have no subject")
	}
	fence := keyspace.TenantFence{Caller: c1}
	for _, tc := range []struct {
		name string
		val  any
	}{
		{"FenceCaller", c1},
		{"TenantFence", fence},
	} {
		for _, verb := range []string{"%v", "%+v", "%#v"} {
			if out := fmt.Sprintf(verb, tc.val); strings.Contains(out, secretSub) {
				t.Errorf("%s formatted with %s leaked raw subject: %q", tc.name, verb, out)
			}
		}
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
	for _, flags := range []byte{0x02, 0x03, 0x04, 0x05, 0x07, 0x08, 0x80, 0xff} {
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
	sub1025 := binary.AppendUvarint(nil, keyspace.FenceCallerSubjectMaxBytes+1)
	sub1025 = append(sub1025, bytes.Repeat([]byte{'s'}, keyspace.FenceCallerSubjectMaxBytes+1)...)
	nonCanon127 := append([]byte{0xff, 0x00}, bytes.Repeat([]byte{'s'}, 127)...)
	nonCanon128 := append([]byte{0x80, 0x81, 0x00}, bytes.Repeat([]byte{'s'}, 128)...)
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
		{"flag 0x02 issuer only", withFlags(0x02, 1, 'i')},
		{"flag 0x03 token and issuer", withFlags(0x03, 1, 'a', 1, 'b')},
		{"flag 0x04 subject only", withFlags(0x04, 1, 's')},
		{"flag 0x05 token and subject", withFlags(0x05, 1, 'a', 1, 's')},
		{"flag 0x07 all three", withFlags(0x07, 1, 'a', 1, 'i', 1, 's')},
		{"flag 0x06 missing subject", withFlags(0x06, 1, 'i')},
		{"flag 0x06 issuer length 0", withFlags(0x06, 0x00, 1, 's')},
		{"flag 0x06 issuer length 64", withFlags(0x06, append(append([]byte{64}, bytes.Repeat([]byte{'i'}, 64)...), 1, 's')...)},
		{"flag 0x06 subject length 0", withFlags(0x06, 1, 'i', 0x00)},
		{"flag 0x06 subject non-canonical varint len 1", withFlags(0x06, 1, 'i', 0x81, 0x00, 's')},
		{"flag 0x06 subject non-canonical varint len 127", withFlags(0x06, append([]byte{1, 'i'}, nonCanon127...)...)},
		{"flag 0x06 subject non-canonical varint len 128", withFlags(0x06, append([]byte{1, 'i'}, nonCanon128...)...)},
		{"flag 0x06 subject truncated varint", withFlags(0x06, 1, 'i', 0x81)},
		{"flag 0x06 subject overflow varint", withFlags(0x06, 1, 'i', 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02)},
		{"flag 0x06 subject length 1025", withFlags(0x06, append([]byte{1, 'i'}, sub1025...)...)},
		{"flag 0x06 subject truncated", withFlags(0x06, 1, 'i', 3, 'a', 'b')},
		{"flag 0x06 subject invalid utf8", withFlags(0x06, 1, 'i', 2, 'a', 0xff)},
		{"flag 0x06 issuer invalid utf8", withFlags(0x06, 1, 0xfe, 1, 's')},
		{"flag 0x06 trailing byte", withFlags(0x06, 1, 'i', 1, 's', 0x00)},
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
