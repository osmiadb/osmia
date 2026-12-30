package keyenc_test

import (
	"encoding/hex"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecode decodes the bytes as each kind of part. When a Decode function
// takes a value, the encoding of the value is the bytes that it read.
func FuzzDecode(f *testing.F) {
	for _, s := range []string{"", "00", "f7", "f8f8", "ffffffffffffffffff", "8000000000000000", "01", "610001", "6100ff0001", "612d00"} {
		f.Add(mustHexF(f, s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzPart(t, uintPart, data)
		fuzzPart(t, uint16Part, data)
		fuzzPart(t, tenantTypeIDPart, data)
		fuzzPart(t, int64Part, data)
		fuzzPart(t, boolPart, data)
		fuzzPart(t, stringPart, data)
		fuzzPart(t, shardIDPart, data)
		fuzzPart(t, tenantPart, data)
		fuzzPart(t, floatPart, data)
		fuzzPart(t, int128Part, data)
		fuzzPart(t, bytesPart, data)
		fuzzPart(t, objectIDPart, data)
		fuzzPart(t, rowIDPart, data)
		fuzzPart(t, chunkIDPart, data)
		fuzzPart(t, indexIDPart, data)
		fuzzPart(t, constraintIDPart, data)
		fuzzPart(t, columnIDPart, data)
		fuzzPart(t, epochMicrosPart, data)
	})
}

func fuzzPart[T any](t *testing.T, p part[T], data []byte) {
	var v T
	var rest []byte
	var err error
	fuzzcheck.Alloc(t, len(data), func() {
		v, rest, err = p.decode(data)
	})
	if err != nil {
		return
	}
	read := data[:len(data)-len(rest)]
	fuzzcheck.SameBytes(t, p.name, read, p.append(nil, v))
}

// FuzzDecodeTenant decodes the bytes as each kind of tenant part, and as
// the times of a value and of a key. When a Decode function takes the bytes,
// the encoding of what it returns is the bytes that it read. typeID is the
// tenant type of the table of a tenant part that holds no type.
func FuzzDecodeTenant(f *testing.F) {
	tenant := keyenc.ForTenant(1, "t1")
	typed, err := keyenc.AppendTenant(nil, tenant)
	if err != nil {
		f.Fatal(err)
	}
	bucketed, err := keyenc.AppendTableTenant(nil, tenant)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(uint64(1), typed)
	f.Add(uint64(1), bucketed)
	f.Add(uint64(0), bucketed)
	f.Add(uint64(1), keyenc.NoTenantMarker[:])
	f.Add(uint64(keyenc.MaxTenantTypeID), bucketed)
	f.Add(uint64(1), keyenc.AppendTimeSeq(nil, -1, 2))
	f.Add(uint64(1), keyenc.AppendPlaceSeq(nil, 10, -1, 2))
	f.Add(uint64(1), []byte{})
	f.Fuzz(func(t *testing.T, typeID uint64, data []byte) {
		n := len(data)
		{
			var tn keyenc.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = keyenc.DecodeTenant(data) })
			if err == nil {
				again, err := keyenc.AppendTenant(nil, tn)
				if err != nil {
					t.Fatalf("tenant part: re-encode failed: %v", err)
				}
				fuzzcheck.SameBytes(t, "tenant part", data[:n-len(rest)], again)
			}
		}
		{
			var tn keyenc.Tenant
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { tn, rest, err = keyenc.DecodeTableTenant(data, ids.TenantTypeID(typeID)) })
			if err == nil {
				again, err := keyenc.AppendTableTenant(nil, tn)
				if err != nil {
					t.Fatalf("table tenant part: re-encode failed: %v", err)
				}
				fuzzcheck.SameBytes(t, "table tenant part", data[:n-len(rest)], again)
			}
		}
		if n >= 8 {
			var at ids.EpochMicros
			var d ids.DurationMicros
			var st ids.Stamp
			fuzzcheck.Alloc(t, n, func() {
				at, d = keyenc.DecodeTime(data), keyenc.DecodeDuration(data)
				st = keyenc.DecodeStamp(data)
			})
			fuzzcheck.SameBytes(t, "time", data[:8], keyenc.AppendTime(nil, at))
			fuzzcheck.SameBytes(t, "duration", data[:8], keyenc.AppendDuration(nil, d))
			fuzzcheck.SameBytes(t, "stamp", data[:8], keyenc.AppendStamp(nil, st))
		}
		{
			var st ids.Stamp
			var rest []byte
			var err error
			fuzzcheck.Alloc(t, n, func() { st, rest, err = keyenc.DecodeStampKey(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "stamp key", data[:n-len(rest)], keyenc.AppendInt64Of(nil, st))
			}
		}
		{
			var at ids.EpochMicros
			var seq ids.StreamSeq
			var err error
			fuzzcheck.Alloc(t, n, func() { at, seq, err = keyenc.DecodeTimeSeq(data, "of the test") })
			if err == nil {
				fuzzcheck.SameBytes(t, "time and sequence number", data, keyenc.AppendTimeSeq(nil, at, seq))
			}
		}
		{
			var st ids.Stamp
			var at ids.EpochMicros
			var seq ids.StreamSeq
			var err error
			fuzzcheck.Alloc(t, n, func() { st, at, seq, err = keyenc.DecodePlaceSeq(data, "of the test") })
			if err == nil {
				fuzzcheck.SameBytes(t, "place and sequence number", data, keyenc.AppendPlaceSeq(nil, st, at, seq))
			}
		}
	})
}

func mustHexF(f *testing.F, s string) []byte {
	f.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		f.Fatal(err)
	}
	return b
}
