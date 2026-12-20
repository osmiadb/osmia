package streamkey_test

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// A receipt decodes to what built it, and a string that decodes is the one
// string of what it decodes to. Any other string fails with ErrReceipt.
func FuzzReceipt(f *testing.F) {
	f.Add(byte(1), uint64(7), []byte("event-id"), uint64(0), uint64(42), true, "tenant-a", "")
	f.Add(byte(2), uint64(math.MaxUint64), []byte{}, uint64(math.MaxUint64), uint64(0), false, "", "AQ")
	f.Add(byte(3), uint64(0), []byte{0xff}, uint64(1), uint64(1), true, "", "not a receipt")
	f.Fuzz(func(t *testing.T, kind byte, object uint64, rawID []byte, epoch, token uint64, hasTenant bool, tid string, other string) {
		r := streamkey.Receipt{Kind: streamkey.ReceiptKind(kind), ObjectID: ids.ObjectID(object), SeekEpoch: streamkey.SeekEpoch(epoch), Token: streamkey.NewReceiptToken(token)}
		copy(r.EventID[:], rawID)
		if hasTenant {
			r.Tenant = keyspace.ForTenant(testTenantType, tid)
		}
		s, err := streamkey.EncodeReceipt(r)
		valid := (kind == 1 || kind == 2) && (!hasTenant || tid != "")
		if (err == nil) != valid {
			t.Fatalf("EncodeReceipt(%+v) = %q, %v", r, s, err)
		}
		if valid {
			if got, err := streamkey.DecodeReceipt(s); err != nil || got != r {
				t.Fatalf("DecodeReceipt(%q) = %+v, %v, want %+v", s, got, err, r)
			}
		}
		var got streamkey.Receipt
		fuzzcheck.Alloc(t, len(other), func() {
			got, err = streamkey.DecodeReceipt(other)
		})
		if err != nil {
			if !errors.Is(err, streamkey.ErrReceipt) {
				t.Fatalf("DecodeReceipt(%q) fails with %v, which has no ErrReceipt", other, err)
			}
		} else {
			again, err := streamkey.EncodeReceipt(got)
			if err != nil {
				t.Fatalf("EncodeReceipt(%+v): %v", got, err)
			}
			fuzzcheck.SameBytes(t, "receipt", []byte(other), []byte(again))
		}
		// Bypass the base64url + 32-bit CRC-32C wall to reach post-CRC field validation.
		patched := withCRC([]byte(other))
		fuzzcheck.Alloc(t, len(patched), func() {
			got, err = streamkey.DecodeReceipt(patched)
		})
		if err != nil {
			if !errors.Is(err, streamkey.ErrReceipt) {
				t.Fatalf("DecodeReceipt(withCRC) fails with %v, which has no ErrReceipt", err)
			}
			return
		}
		again, err := streamkey.EncodeReceipt(got)
		if err != nil {
			t.Fatalf("EncodeReceipt(withCRC %+v): %v", got, err)
		}
		fuzzcheck.SameBytes(t, "CRC-patched receipt", []byte(patched), []byte(again))
	})
}

// receiptBytes returns the bytes of a receipt with a tenant.
func receiptBytes(t *testing.T) []byte {
	t.Helper()
	s, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 9, EventID: [16]byte{1, 2, 3}, Token: streamkey.NewReceiptToken(77), Tenant: keyspace.ForTenant(testTenantType, "tenant-a")})
	if err != nil {
		t.Fatal(err)
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// withCRC returns body with its CRC-32C after it, as a receipt string.
func withCRC(body []byte) string {
	b := binary.BigEndian.AppendUint32(append([]byte(nil), body...), crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)))
	return base64.RawURLEncoding.EncodeToString(b)
}

// The CRC catches every change of one bit and every cut, and a receipt with
// a right CRC still fails when its version, kind, or flags have no meaning,
// or its tenant type ID or tenant ID does not agree with its flags.
func TestABrokenReceiptDoesNotDecode(t *testing.T) {
	good := receiptBytes(t)
	for i := range len(good) * 8 {
		b := append([]byte(nil), good...)
		b[i/8] ^= 1 << (i % 8)
		if _, err := streamkey.DecodeReceipt(base64.RawURLEncoding.EncodeToString(b)); !errors.Is(err, streamkey.ErrReceipt) {
			t.Fatalf("the receipt with the bit %d changed decodes: %v", i, err)
		}
	}
	for n := range len(good) {
		if _, err := streamkey.DecodeReceipt(base64.RawURLEncoding.EncodeToString(good[:n])); !errors.Is(err, streamkey.ErrReceipt) {
			t.Fatalf("the first %d bytes of a receipt decode: %v", n, err)
		}
	}
	body := good[:len(good)-4]
	change := func(at int, v byte) []byte {
		b := append([]byte(nil), body...)
		b[at] = v
		return b
	}
	// The tenant type ID is at the bytes 1 to 8, the kind at the byte 9, and
	// the flags at the byte 50.
	if got := binary.BigEndian.Uint64(body[1:9]); got != testTenantType {
		t.Fatalf("the receipt has the tenant type ID %d after its version, want %d", got, testTenantType)
	}
	withType := func(b []byte, typeID uint64) []byte {
		b = append([]byte(nil), b...)
		binary.BigEndian.PutUint64(b[1:9], typeID)
		return b
	}
	noTenant := append(withType(body[:50], 0), 0)
	urlOnly := withCRC(append(withType(body[:50], 0), 1, 0xfb, 0xff, 0xfe))
	if !strings.ContainsAny(urlOnly, "-_") {
		t.Fatalf("the receipt %q has no character of base64url alone", urlOnly)
	}
	for name, s := range map[string]string{
		"version 2":                         withCRC(change(0, 2)),
		"kind 0":                            withCRC(change(9, 0)),
		"kind 3":                            withCRC(change(9, 3)),
		"a flag with no meaning":            withCRC(change(50, 0x03)),
		"a tenant ID and no flag":           withCRC(withType(change(50, 0), 0)),
		"a tenant type ID and no flag":      withCRC(append(append([]byte(nil), body[:50]...), 0)),
		"the flag and the tenant type ID 0": withCRC(withType(body, 0)),
		"a tenant type ID above the bound":  withCRC(withType(body, uint64(keyspace.MaxTenantTypeID))),
		"the flag and no tenant ID":         withCRC(append(append([]byte(nil), body[:50]...), 1)),
		"padding":                           base64.RawURLEncoding.EncodeToString(good) + "=",
		"standard base64":                   strings.NewReplacer("-", "+", "_", "/").Replace(urlOnly),
		"a newline":                         withCRC(noTenant) + "\n",
		"the empty string":                  "",
		"a receipt with trailing data":      base64.RawURLEncoding.EncodeToString(append(append([]byte(nil), good...), 0)),
	} {
		if _, err := streamkey.DecodeReceipt(s); !errors.Is(err, streamkey.ErrReceipt) {
			t.Errorf("%s: the receipt decodes: %v", name, err)
		}
	}
	if r, err := streamkey.DecodeReceipt(withCRC(noTenant)); err != nil || r.Tenant.HasTenant() {
		t.Errorf("a receipt with no tenant decodes to %+v, %v", r, err)
	}
}

// A receipt of no tenant, of the kind of a delivery, and of a long tenant ID
// keeps its fields, and the string is base64url with no padding.
func TestAReceiptKeepsItsFields(t *testing.T) {
	for _, r := range []streamkey.Receipt{
		{Kind: streamkey.ReceiptScheduled, ObjectID: 1, EventID: [16]byte{0xff}, Token: streamkey.NewReceiptToken(math.MaxUint64)},
		{Kind: streamkey.ReceiptDelivery, ObjectID: math.MaxUint64, SeekEpoch: 3, Tenant: keyspace.ForTenant(testTenantType, "t")},
		{Kind: streamkey.ReceiptScheduled, Tenant: keyspace.ForTenant(testTenantType, strings.Repeat("x", 128))},
		{Kind: streamkey.ReceiptDelivery, Tenant: keyspace.ForTenant(keyspace.MaxTenantTypeID-1, "t")},
	} {
		s, err := streamkey.EncodeReceipt(r)
		if err != nil {
			t.Fatal(err)
		}
		if strings.ContainsAny(s, "+/=") {
			t.Errorf("the receipt %q is not base64url with no padding", s)
		}
		if got, err := streamkey.DecodeReceipt(s); err != nil || got != r {
			t.Errorf("DecodeReceipt(%q) = %+v, %v, want %+v", s, got, err, r)
		}
	}
	if _, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, Tenant: keyspace.ForTenant(testTenantType, "")}); err == nil {
		t.Error("EncodeReceipt took a tenant with an empty tenant ID")
	}
	if _, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, Tenant: keyspace.ForTenant(keyspace.MaxTenantTypeID, "t")}); err == nil {
		t.Error("EncodeReceipt took a tenant with a tenant type ID at the bound")
	}
}
