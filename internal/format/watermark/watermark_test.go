package watermark_test

import (
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/opt"
)

var testCRC32C = crc32.MakeTable(crc32.Castagnoli)

func mustDBID(t *testing.T, s string) ids.DatabaseID {
	t.Helper()
	id, err := ids.ParseDatabaseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func sealRaw(raw []byte) string {
	buf := append([]byte(nil), raw...)
	sum := crc32.Checksum(buf, testCRC32C)
	buf = binary.BigEndian.AppendUint32(buf, sum)
	return base64.RawURLEncoding.Strict().EncodeToString(buf)
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	dbID := mustDBID(t, "019512ef-0000-7000-8000-000000000001")
	maxTenantID := strings.Repeat("aZ0._:-", 18) + "ab"
	if len(maxTenantID) != watermark.MaxTenantIDBytes {
		t.Fatalf("len(maxTenantID) = %d, want %d", len(maxTenantID), watermark.MaxTenantIDBytes)
	}
	cases := []struct {
		name string
		tok  watermark.Token
		want int
	}{
		{
			name: "no tenant no ref",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.NoTenant(),
				Pos: watermark.Pos{
					LSN:            0,
					RefLSN:         opt.None[logentry.LSN](),
					CatalogVersion: 0,
					ShardMapEpoch:  0,
				},
			},
			want: 74,
		},
		{
			name: "no tenant with zero ref",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.NoTenant(),
				Pos: watermark.Pos{
					LSN:            42,
					RefLSN:         opt.Some(logentry.LSN(0)),
					CatalogVersion: 7,
					ShardMapEpoch:  3,
				},
			},
			want: 74,
		},
		{
			name: "tenant short with max counters",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(1, "t"),
				Pos: watermark.Pos{
					LSN:            math.MaxUint64,
					RefLSN:         opt.Some(logentry.LSN(math.MaxUint64)),
					CatalogVersion: math.MaxUint64,
					ShardMapEpoch:  math.MaxUint64,
				},
			},
		},
		{
			name: "tenant max length hits exact 256 byte cap",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(keyspace.MaxTenantTypeID-1, maxTenantID),
				Pos: watermark.Pos{
					LSN:            123456,
					RefLSN:         opt.Some(logentry.LSN(789)),
					CatalogVersion: 99,
					ShardMapEpoch:  5,
				},
			},
			want: watermark.MaxEncodedBytes,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := watermark.Encode(tc.tok)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if tc.want != 0 && len(enc) != tc.want {
				t.Fatalf("len(enc) = %d, want %d", len(enc), tc.want)
			}
			if len(enc) > watermark.MaxEncodedBytes {
				t.Fatalf("len(enc) = %d exceeds MaxEncodedBytes %d", len(enc), watermark.MaxEncodedBytes)
			}
			got, err := watermark.Decode(enc)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if got != tc.tok {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", got, tc.tok)
			}
		})
	}
}

func TestEncodeValidation(t *testing.T) {
	dbID := mustDBID(t, "019512ef-0000-7000-8000-000000000001")
	basePos := watermark.Pos{
		LSN:            1,
		RefLSN:         opt.None[logentry.LSN](),
		CatalogVersion: 1,
		ShardMapEpoch:  1,
	}
	cases := []struct {
		name      string
		tok       watermark.Token
		forbidden string
	}{
		{
			name: "zero database ID",
			tok: watermark.Token{
				DatabaseID: ids.DatabaseID{},
				Partition:  keyspace.NoTenant(),
				Pos:        basePos,
			},
		},
		{
			name: "zero tenant type ID",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(0, "t1"),
				Pos:        basePos,
			},
			forbidden: "t1",
		},
		{
			name: "tenant type ID at MaxTenantTypeID",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(keyspace.MaxTenantTypeID, "t1"),
				Pos:        basePos,
			},
			forbidden: "t1",
		},
		{
			name: "empty tenant ID",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(1, ""),
				Pos:        basePos,
			},
		},
		{
			name: "tenant ID too long",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(1, strings.Repeat("a", watermark.MaxTenantIDBytes+1)),
				Pos:        basePos,
			},
			forbidden: strings.Repeat("a", 16),
		},
		{
			name: "tenant ID invalid byte",
			tok: watermark.Token{
				DatabaseID: dbID,
				Partition:  keyspace.ForTenant(1, "secret/tenant"),
				Pos:        basePos,
			},
			forbidden: "secret/tenant",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := watermark.Encode(tc.tok); err == nil {
				t.Fatalf("Encode succeeded, want error")
			} else if tc.forbidden != "" && strings.Contains(err.Error(), tc.forbidden) {
				t.Fatalf("error %q leaked input %q", err.Error(), tc.forbidden)
			}
		})
	}
}

func TestDecodeRejectsMalformedInputs(t *testing.T) {
	dbID := mustDBID(t, "019512ef-0000-7000-8000-000000000001")
	validNoTenant, err := watermark.Encode(watermark.Token{
		DatabaseID: dbID,
		Partition:  keyspace.NoTenant(),
		Pos: watermark.Pos{
			LSN:            10,
			RefLSN:         opt.None[logentry.LSN](),
			CatalogVersion: 2,
			ShardMapEpoch:  1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawValid, err := base64.RawURLEncoding.Strict().DecodeString(validNoTenant)
	if err != nil {
		t.Fatal(err)
	}
	payloadValid := rawValid[:len(rawValid)-4]

	makeTenantPayload := func(typeID uint64, id string, hasRef byte, ref uint64) []byte {
		var buf []byte
		buf = append(buf, watermark.Version)
		db := dbID.Bytes()
		buf = append(buf, db[:]...)
		buf = append(buf, 0x01)
		buf = binary.BigEndian.AppendUint64(buf, typeID)
		buf = append(buf, byte(len(id)))
		buf = append(buf, id...)
		buf = binary.BigEndian.AppendUint64(buf, 10)
		buf = append(buf, hasRef)
		buf = binary.BigEndian.AppendUint64(buf, ref)
		buf = binary.BigEndian.AppendUint64(buf, 2)
		buf = binary.BigEndian.AppendUint64(buf, 1)
		return buf
	}

	flipByte := func(src []byte, idx int, val byte) []byte {
		cp := append([]byte(nil), src...)
		cp[idx] = val
		return cp
	}

	// Build a token with non-zero unused base64 padding bits in its last char.
	chars := []byte(validNoTenant)
	lastIdx := strings.IndexByte("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_", chars[len(chars)-1])
	chars[len(chars)-1] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"[lastIdx^1]
	nonCanonicalB64 := string(chars)

	// Flip a bit in the trailing CRC.
	badCRC := append([]byte(nil), rawValid...)
	badCRC[len(badCRC)-1] ^= 0x01

	// Build standard-base64 / padded variants.
	padded := validNoTenant + "=="

	cases := []struct {
		name      string
		input     string
		forbidden string
	}{
		{name: "empty", input: ""},
		{name: "too short", input: validNoTenant[:10], forbidden: validNoTenant[:10]},
		{name: "over max encoded bytes", input: strings.Repeat("A", watermark.MaxEncodedBytes+1), forbidden: "AAAA"},
		{name: "padded base64", input: padded, forbidden: validNoTenant},
		{name: "embedded CR", input: validNoTenant[:10] + "\r" + validNoTenant[10:], forbidden: "\r"},
		{name: "embedded LF", input: validNoTenant[:10] + "\n" + validNoTenant[10:], forbidden: "\n"},
		{name: "invalid base64 char", input: "!" + validNoTenant[1:], forbidden: "!"},
		{name: "non-canonical padding bits", input: nonCanonicalB64, forbidden: nonCanonicalB64},
		{name: "checksum mismatch", input: base64.RawURLEncoding.Strict().EncodeToString(badCRC)},
		{name: "version 0", input: sealRaw(flipByte(payloadValid, 0, 0))},
		{name: "version 2", input: sealRaw(flipByte(payloadValid, 0, 2))},
		{name: "zero database ID", input: sealRaw(append([]byte{watermark.Version}, append(make([]byte, 16), payloadValid[17:]...)...))},
		{name: "invalid partition flag", input: sealRaw(flipByte(payloadValid, 17, 0x02))},
		{name: "zero tenant type ID", input: sealRaw(makeTenantPayload(0, "t1", 0, 0))},
		{name: "tenant type ID at bound", input: sealRaw(makeTenantPayload(uint64(keyspace.MaxTenantTypeID), "t1", 0, 0))},
		{name: "tenant ID length 0", input: sealRaw(makeTenantPayload(1, "", 0, 0))},
		{name: "tenant ID length 129", input: sealRaw(makeTenantPayload(1, strings.Repeat("x", 129), 0, 0))},
		{name: "tenant ID invalid byte", input: sealRaw(makeTenantPayload(1, "secret!id", 0, 0)), forbidden: "secret!id"},
		{name: "tenant ID NUL byte", input: sealRaw(makeTenantPayload(1, "bad\x00id", 0, 0))},
		{name: "tenant ID non-ASCII byte", input: sealRaw(makeTenantPayload(1, "bad\xffid", 0, 0))},
		{name: "absent ref flag with non-zero ref LSN", input: sealRaw(makeTenantPayload(1, "t1", 0, 1))},
		{name: "invalid ref flag", input: sealRaw(makeTenantPayload(1, "t1", 2, 0))},
		{name: "no tenant absent ref non-zero", input: sealRaw(flipByte(payloadValid, 1+16+1+8+1, 1))},
		{name: "no tenant invalid ref flag", input: sealRaw(flipByte(payloadValid, 1+16+1+8, 2))},
		{name: "truncated tenant header", input: sealRaw(payloadValid[:17])},
		{name: "trailing byte", input: sealRaw(append(append([]byte(nil), payloadValid...), 0x00))},
		{name: "tenant trailing byte", input: sealRaw(append(makeTenantPayload(1, "t1", 0, 0), 0x00))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := watermark.Decode(tc.input); err == nil {
				t.Fatalf("Decode accepted malformed input %s", tc.name)
			} else if tc.forbidden != "" && strings.Contains(err.Error(), tc.forbidden) {
				t.Fatalf("Decode error %q echoed input %q", err.Error(), tc.forbidden)
			}
		})
	}
}

func TestDecodeLengthGuardZeroAlloc(t *testing.T) {
	tooLong := strings.Repeat("A", watermark.MaxEncodedBytes+1)
	muchTooLong := strings.Repeat("A", 16384)
	validNoTenant, err := watermark.Encode(watermark.Token{
		DatabaseID: mustDBID(t, "019512ef-0000-7000-8000-000000000001"),
		Partition:  keyspace.NoTenant(),
		Pos: watermark.Pos{
			LSN:            5,
			RefLSN:         opt.Some(logentry.LSN(3)),
			CatalogVersion: 9,
			ShardMapEpoch:  2,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "just over limit", input: tooLong},
		{name: "far over limit", input: muchTooLong},
		{name: "valid no tenant", input: validNoTenant},
		{name: "invalid base64", input: strings.Repeat("!", 80)},
	} {
		allocs := testing.AllocsPerRun(100, func() {
			_, _ = watermark.Decode(tc.input)
		})
		if allocs != 0 {
			t.Errorf("%s: Decode allocated %.2f times per call, want 0", tc.name, allocs)
		}
	}
}

func TestTokenAndPosDoNotImplementNamed(t *testing.T) {
	var zeroTok watermark.Token
	var tok any = zeroTok
	if _, ok := tok.(dberr.Named); ok {
		t.Fatal("watermark.Token must not implement dberr.Named")
	}
	var zeroPos watermark.Pos
	var pos any = zeroPos
	if _, ok := pos.(dberr.Named); ok {
		t.Fatal("watermark.Pos must not implement dberr.Named")
	}
}
