package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func mustTag(t *testing.T, s string) ids.Tag {
	t.Helper()
	tag, err := ids.ParseTag(s)
	if err != nil {
		t.Fatalf("ParseTag(%q): %v", s, err)
	}
	return tag
}

func TestStatementStatsCodecRoundTripAndInvariants(t *testing.T) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	fp := ids.StatementFingerprint(sha256.Sum256([]byte("SELECT * FROM t WHERE id = ?")))
	tag := mustTag(t, "checkout.create_order")

	validKeys := []keyspace.StatementStatsKey{
		{PeriodStart: period, Row: keyspace.StatementStatsShape{Tag: opt.Some(tag), Fingerprint: fp}, GRPCCode: 0},
		{PeriodStart: period, Row: keyspace.StatementStatsShape{Fingerprint: fp}, GRPCCode: 3, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period, Row: keyspace.StatementStatsOther{}, GRPCCode: 0}, // other row (OK)
		{PeriodStart: period, Row: keyspace.StatementStatsOther{}, GRPCCode: 2, Reason: opt.Some("INTERNAL")},
		{PeriodStart: ids.StatsPeriodStart(-ids.StatsPeriodMicros), Row: keyspace.StatementStatsShape{Fingerprint: fp}, GRPCCode: 14},
	}
	for i, k := range validKeys {
		enc, err := keyspace.EncodeStatementStatsKey(k)
		if err != nil {
			t.Fatalf("case %d EncodeStatementStatsKey: %v", i, err)
		}
		if !keyspace.StatementStatsSpan().Contains(enc) {
			t.Errorf("case %d key %x outside StatementStatsSpan", i, enc)
		}
		pspan, err := keyspace.StatementStatsPeriodSpan(k.PeriodStart)
		if err != nil || !pspan.Contains(enc) {
			t.Errorf("case %d key %x outside StatementStatsPeriodSpan(%d) (err=%v)", i, enc, k.PeriodStart, err)
		}
		dec, err := keyspace.DecodeStatementStatsKey(enc)
		if err != nil || dec != k {
			t.Fatalf("case %d DecodeStatementStatsKey = (%+v, %v), want %+v", i, dec, err, k)
		}
		if k.IsOther() != (i == 2 || i == 3) {
			t.Errorf("case %d IsOther() = %t", i, k.IsOther())
		}
	}

	cutoffKey := keyspace.StatementStatsMinVisiblePeriodKey()
	if want := []byte{0x07, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}; !bytes.Equal(cutoffKey, want) {
		t.Fatalf("minVisiblePeriod key = %x, want %x", cutoffKey, want)
	}
	if err := keyspace.DecodeStatementStatsMinVisiblePeriodKey(cutoffKey); err != nil {
		t.Fatalf("DecodeStatementStatsMinVisiblePeriodKey: %v", err)
	}
	if _, err := keyspace.DecodeStatementStatsKey(cutoffKey); err == nil {
		t.Error("DecodeStatementStatsKey accepted minVisiblePeriod cutoff key")
	}
	// Cutoff sorts strictly after all valid period keys.
	maxValidEnc, err := keyspace.EncodeStatementStatsKey(validKeys[0])
	if err != nil || bytes.Compare(maxValidEnc, cutoffKey) >= 0 {
		t.Errorf("cutoff %x does not sort after row key %x (err=%v)", cutoffKey, maxValidEnc, err)
	}

	// Reject invalid shapes.
	invalidKeys := []keyspace.StatementStatsKey{
		{PeriodStart: period + 1, Row: keyspace.StatementStatsShape{Fingerprint: fp}},
		{PeriodStart: math.MaxInt64, Row: keyspace.StatementStatsShape{Fingerprint: fp}},
		{PeriodStart: period, Row: nil},
		{PeriodStart: period, Row: keyspace.StatementStatsShape{Fingerprint: fp}, GRPCCode: 0, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period, Row: keyspace.StatementStatsShape{Fingerprint: fp}, GRPCCode: 3, Reason: opt.Some("")},
	}
	for i, k := range invalidKeys {
		if _, err := keyspace.EncodeStatementStatsKey(k); err == nil {
			t.Errorf("invalid key %d (%+v) unexpectedly encoded", i, k)
		}
	}

	// Value round-trip & invariants.
	for _, v := range []keyspace.StatementStatsValue{
		{
			Statement: opt.Some("SELECT * FROM t WHERE id = ?"), StatementTruncated: false,
			ExecutionCount: 10, TotalTimeUs: 5000, MaxTimeUs: 900, MaxTimeTraceID: "0123456789abcdef0123456789abcdef",
			TotalMatchedCount: 40, TotalChangedCount: 3, RowErrorCount: 2,
			MaxValueBytes: 128, MaxMemoryBytes: 1024, MaxScanBytes: 4096,
			MaxPageOrderKeyBytes: 64, MaxWriteBytes: 2048, MaxReadRecordBytes: 512,
		},
		{Statement: opt.None[string](), ExecutionCount: 1}, // other row
		{Statement: opt.Some(strings.Repeat("a", keyspace.StatementStatsMaxStatementBytes)), StatementTruncated: true},
	} {
		enc, err := keyspace.EncodeStatementStatsValue(v)
		if err != nil {
			t.Fatalf("EncodeStatementStatsValue: %v", err)
		}
		dec, err := keyspace.DecodeStatementStatsValue(enc)
		if err != nil || dec != v {
			t.Fatalf("DecodeStatementStatsValue = (%+v, %v), want %+v", dec, err, v)
		}
	}
	for _, bad := range []keyspace.StatementStatsValue{
		{StatementTruncated: true},
		{Statement: opt.Some(strings.Repeat("x", keyspace.StatementStatsMaxStatementBytes+1))},
		{Statement: opt.Some("\xff")},
	} {
		if _, err := keyspace.EncodeStatementStatsValue(bad); err == nil {
			t.Errorf("invalid StatementStatsValue unexpectedly encoded: %+v", bad)
		}
	}

	// Period cutoff value round-trip.
	pv, err := keyspace.EncodeStatsPeriodValue(period)
	if err != nil {
		t.Fatal(err)
	}
	gotP, err := keyspace.DecodeStatsPeriodValue(pv)
	if err != nil || gotP != period {
		t.Fatalf("DecodeStatsPeriodValue = (%d, %v), want %d", gotP, err, period)
	}
	if _, err := keyspace.EncodeStatsPeriodValue(period + 1); err == nil {
		t.Error("EncodeStatsPeriodValue accepted unaligned period")
	}
}

func TestTenantStatsCodecPrefixSpansAndInvariants(t *testing.T) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	tnA := keyspace.ForTenant(testTenantType, "a")
	tnAA := keyspace.ForTenant(testTenantType, "aa")
	tnOtherType := keyspace.ForTenant(ids.TenantTypeID(otherTenantType), "a")

	kA, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tnA, PeriodStart: period})
	if err != nil {
		t.Fatal(err)
	}
	kAA, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tnAA, PeriodStart: period})
	if err != nil {
		t.Fatal(err)
	}
	kOT, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tnOtherType, PeriodStart: period})
	if err != nil {
		t.Fatal(err)
	}
	kNone, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: period})
	if err != nil {
		t.Fatal(err)
	}
	kOther, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: period})
	if err != nil {
		t.Fatal(err)
	}
	kCutoff := keyspace.TenantStatsMinVisiblePeriodKey()

	spanA, err := keyspace.TenantStatsSpan(tnA.Scope())
	if err != nil {
		t.Fatal(err)
	}
	if !spanA.Contains(kA) || spanA.Contains(kAA) || spanA.Contains(kOT) || spanA.Contains(kNone) || spanA.Contains(kOther) || spanA.Contains(kCutoff) {
		t.Fatal("TenantStatsSpan(tnA) did not isolate tnA")
	}
	allSpan, err := keyspace.TenantStatsSpan(keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range [][]byte{kA, kAA, kOT, kNone, kOther, kCutoff} {
		if !allSpan.Contains(k) {
			t.Errorf("AllTenants span missing %x", k)
		}
	}
	for _, want := range []keyspace.TenantStatsRow{
		keyspace.TenantStatsTenantRow{Tenant: tnA, PeriodStart: period},
		keyspace.TenantStatsTenantlessRow{PeriodStart: period},
		keyspace.TenantStatsOtherRow{PeriodStart: period},
	} {
		enc, err := keyspace.EncodeTenantStatsRowKey(want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := keyspace.DecodeTenantStatsRowKey(enc)
		if err != nil || got != want {
			t.Fatalf("DecodeTenantStatsRowKey = (%#v, %v), want %#v", got, err, want)
		}
	}
	if err := keyspace.DecodeTenantStatsMinVisiblePeriodKey(kCutoff); err != nil {
		t.Fatalf("DecodeTenantStatsMinVisiblePeriodKey: %v", err)
	}
	if _, err := keyspace.DecodeTenantStatsRowKey(kCutoff); err == nil {
		t.Error("DecodeTenantStatsRowKey accepted cutoff key")
	}
	if _, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: keyspace.NoTenant(), PeriodStart: period}); err == nil {
		t.Error("EncodeTenantStatsRowKey accepted NoTenant on TenantStatsTenantRow")
	}
	// Group prefix isolates per-tenant keys.
	pfxA, err := keyspace.TenantStatsPrefix(tnA)
	if err != nil {
		t.Fatal(err)
	}
	if g := keyspace.Group(kA); !bytes.Equal(kA[:g], pfxA) {
		t.Errorf("Group(kA) = %x, want %x", kA[:g], pfxA)
	}

	val := keyspace.TenantStatsValue{
		QueryCount: 1, TxCommitCount: 2, TxAbortCount: 3, TxConflictCount: 4,
		ExecutionTimeUs: 5, ScanBytes: 6, WriteBytes: 7,
		EmittedEventCount: 8, DeliveredEventCount: 9, SettledEventCount: 10,
	}
	encV := keyspace.EncodeTenantStatsValue(val)
	gotV, err := keyspace.DecodeTenantStatsValue(encV)
	if err != nil || gotV != val {
		t.Fatalf("DecodeTenantStatsValue = (%+v, %v), want %+v", gotV, err, val)
	}
}

func TestStatsDecodeMalformedRawBytes(t *testing.T) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	fp := ids.StatementFingerprint(sha256.Sum256([]byte("SELECT 1")))
	tag := mustTag(t, "api.read")

	periodBytes := binary.BigEndian.AppendUint64(nil, uint64(period)^0x8000_0000_0000_0000)
	appendRawStr := func(dst []byte, s string) []byte {
		for i := range len(s) {
			if s[i] == 0x00 {
				dst = append(dst, 0x00, 0xff)
			} else {
				dst = append(dst, s[i])
			}
		}
		return append(dst, 0x00, 0x01)
	}
	appendKeyencUint := func(dst []byte, v uint64) []byte {
		const maxOneByte = 0xf7
		if v <= maxOneByte {
			return append(dst, byte(v))
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], v)
		n := 8
		for buf[8-n] == 0 {
			n--
		}
		dst = append(dst, byte(maxOneByte+n))
		return append(dst, buf[8-n:]...)
	}
	stmtRaw := func(p []byte, tagPart, fpPart []byte, code uint64, reasonPart []byte) []byte {
		out := append(keys.StatementStats.Tag(), p...)
		out = append(out, tagPart...)
		out = append(out, fpPart...)
		out = appendKeyencUint(out, code)
		return append(out, reasonPart...)
	}
	someTag := appendRawStr([]byte{0x01}, tag.String())
	someFP := append([]byte{0x01}, fp[:]...)
	none := []byte{0x00}
	someReason := appendRawStr([]byte{0x01}, "INVALID_VALUE")
	emptyReason := appendRawStr([]byte{0x01}, "")

	// Cross-check the raw wire builder against EncodeStatementStatsKey at both 0 and MaxUint32.
	validEnc, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
		PeriodStart: period,
		Row:         keyspace.StatementStatsShape{Tag: opt.Some(tag), Fingerprint: fp},
		GRPCCode:    math.MaxUint32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stmtRaw(periodBytes, someTag, someFP, math.MaxUint32, none), validEnc) {
		t.Fatalf("stmtRaw helper mismatch: got %x, want %x", stmtRaw(periodBytes, someTag, someFP, math.MaxUint32, none), validEnc)
	}

	for _, tc := range []struct {
		name    string
		raw     []byte
		wantErr string
	}{
		{"tag_without_fingerprint", stmtRaw(periodBytes, someTag, none, 0, none), "tag is set without fingerprint"},
		{"grpc_code_overflow_uint32", stmtRaw(periodBytes, none, someFP, math.MaxUint32+1, none), "overflows uint32"},
		{"grpc_code_zero_with_reason", stmtRaw(periodBytes, none, someFP, 0, someReason), "gRPC code 0 cannot have a reason"},
		{"empty_reason", stmtRaw(periodBytes, none, someFP, 3, emptyReason), "reason is present and empty"},
		{"invalid_tag_flag", stmtRaw(periodBytes, []byte{0x02}, someFP, 0, none), "invalid tag flag"},
		{"invalid_fp_flag", stmtRaw(periodBytes, none, []byte{0x02}, 0, none), "invalid fingerprint flag"},
		{"invalid_reason_flag", stmtRaw(periodBytes, none, someFP, 0, []byte{0x02}), "invalid reason flag"},
		{"short_fingerprint", stmtRaw(periodBytes, none, []byte{0x01, 0xaa, 0xbb}, 0, none), "fingerprint has"},
		{"trailing_byte", append(bytes.Clone(validEnc), 0x42), "trailing bytes"},
		{"unaligned_period", stmtRaw(binary.BigEndian.AppendUint64(nil, uint64(period+1)^0x8000_0000_0000_0000), none, someFP, 0, none), "not aligned"},
	} {
		if _, err := keyspace.DecodeStatementStatsKey(tc.raw); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("DecodeStatementStatsKey(%s) err = %v, want %q", tc.name, err, tc.wantErr)
		}
	}

	// StatementStatsValue malformed raw bytes.
	truncatedWithoutStmt := make([]byte, 1+12*8+1)
	truncatedWithoutStmt[0] = 1 << 1
	if _, err := keyspace.DecodeStatementStatsValue(truncatedWithoutStmt); err == nil || !strings.Contains(err.Error(), "truncated is set without statement") {
		t.Errorf("DecodeStatementStatsValue(truncated without stmt) err = %v", err)
	}
	overLimit := keyspace.StatementStatsMaxStatementBytes + 1
	tooLongStmt := make([]byte, 1+12*8)
	tooLongStmt[0] = 1 << 0
	tooLongStmt = binary.AppendUvarint(tooLongStmt, uint64(overLimit))
	tooLongStmt = append(tooLongStmt, bytes.Repeat([]byte{'a'}, overLimit)...)
	tooLongStmt = binary.AppendUvarint(tooLongStmt, 0)
	if _, err := keyspace.DecodeStatementStatsValue(tooLongStmt); err == nil || !strings.Contains(err.Error(), "over limit") {
		t.Errorf("DecodeStatementStatsValue(over limit) err = %v", err)
	}
	badUTF8 := make([]byte, 1+12*8)
	badUTF8[0] = 1 << 0
	badUTF8 = binary.AppendUvarint(badUTF8, 1)
	badUTF8 = append(badUTF8, 0xff)
	badUTF8 = binary.AppendUvarint(badUTF8, 0)
	if _, err := keyspace.DecodeStatementStatsValue(badUTF8); err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
		t.Errorf("DecodeStatementStatsValue(invalid UTF-8) err = %v", err)
	}

	// DecodeStatsPeriodValue rejects wrong length and unaligned period.
	if _, err := keyspace.DecodeStatsPeriodValue([]byte{1, 2, 3}); err == nil {
		t.Error("DecodeStatsPeriodValue accepted 3-byte value")
	}
	if _, err := keyspace.DecodeStatsPeriodValue(binary.BigEndian.AppendUint64(nil, uint64(period+1)^0x8000_0000_0000_0000)); err == nil || !strings.Contains(err.Error(), "not aligned") {
		t.Errorf("DecodeStatsPeriodValue(unaligned) err = %v", err)
	}
	if err := keyspace.DecodeStatementStatsMinVisiblePeriodKey(append(keyspace.StatementStatsMinVisiblePeriodKey(), 0x00)); err == nil {
		t.Error("DecodeStatementStatsMinVisiblePeriodKey accepted trailing byte")
	}

	// TenantStatsRow malformed raw bytes: Other row carrying a tenant, bad mark, bad length, unaligned period.
	tn := keyspace.ForTenant(testTenantType, "tenant-a")
	tnPfx, err := keyspace.TenantStatsPrefix(tn)
	if err != nil {
		t.Fatal(err)
	}
	noTnPfx, err := keyspace.TenantStatsPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		raw     []byte
		wantErr string
	}{
		{"other_with_tenant", append(append(bytes.Clone(tnPfx), 0x01), periodBytes...), "other row cannot carry a tenant"},
		{"unexpected_mark", append(append(bytes.Clone(noTnPfx), 0x02), periodBytes...), "unexpected mark"},
		{"short_after_mark", append(bytes.Clone(noTnPfx), 0x00, 1, 2, 3), "want 8"},
		{"unaligned_period", append(append(bytes.Clone(noTnPfx), 0x00), binary.BigEndian.AppendUint64(nil, uint64(period+1)^0x8000_0000_0000_0000)...), "not aligned"},
	} {
		if _, err := keyspace.DecodeTenantStatsRowKey(tc.raw); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("DecodeTenantStatsRowKey(%s) err = %v, want %q", tc.name, err, tc.wantErr)
		}
	}
	if err := keyspace.DecodeTenantStatsMinVisiblePeriodKey(append(bytes.Clone(tnPfx), 0x10)); err == nil {
		t.Error("DecodeTenantStatsMinVisiblePeriodKey accepted key carrying a tenant")
	}
	if err := keyspace.DecodeTenantStatsMinVisiblePeriodKey(append(bytes.Clone(noTnPfx), 0x01)); err == nil {
		t.Error("DecodeTenantStatsMinVisiblePeriodKey accepted wrong mark")
	}
}

func FuzzDecodeStatementStatsKey(f *testing.F) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	fp := ids.StatementFingerprint(sha256.Sum256([]byte("SELECT 1")))
	tag, err := ids.ParseTag("api.read")
	if err != nil {
		f.Fatal(err)
	}
	for _, k := range []keyspace.StatementStatsKey{
		{PeriodStart: period, Row: keyspace.StatementStatsShape{Tag: opt.Some(tag), Fingerprint: fp}},
		{PeriodStart: period, Row: keyspace.StatementStatsOther{}, GRPCCode: 3, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period, Row: keyspace.StatementStatsOther{}},
	} {
		b, err := keyspace.EncodeStatementStatsKey(k)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add(keyspace.StatementStatsMinVisiblePeriodKey())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var k keyspace.StatementStatsKey
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			k, err = keyspace.DecodeStatementStatsKey(data)
		})
		if err == nil {
			checkCanonicalKey(t, "statement_stats key", data, func() ([]byte, error) {
				return keyspace.EncodeStatementStatsKey(k)
			})
		}
		var cerr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			cerr = keyspace.DecodeStatementStatsMinVisiblePeriodKey(data)
		})
		if cerr == nil {
			fuzzcheck.SameBytes(t, "statement_stats cutoff key", data, keyspace.StatementStatsMinVisiblePeriodKey())
		}
	})
}

func FuzzDecodeStatementStatsValue(f *testing.F) {
	for _, v := range []keyspace.StatementStatsValue{
		{Statement: opt.Some("SELECT 1"), ExecutionCount: 1, MaxTimeTraceID: "abc"},
		{ExecutionCount: 2},
	} {
		b, err := keyspace.EncodeStatementStatsValue(v)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	pv, err := keyspace.EncodeStatsPeriodValue(0)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(pv)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var v keyspace.StatementStatsValue
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			v, err = keyspace.DecodeStatementStatsValue(data)
		})
		if err == nil {
			checkCanonicalKey(t, "statement_stats value", data, func() ([]byte, error) {
				return keyspace.EncodeStatementStatsValue(v)
			})
		}
		var p ids.StatsPeriodStart
		var perr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			p, perr = keyspace.DecodeStatsPeriodValue(data)
		})
		if perr == nil {
			checkCanonicalKey(t, "stats period value", data, func() ([]byte, error) {
				return keyspace.EncodeStatsPeriodValue(p)
			})
		}
	})
}

func FuzzDecodeTenantStatsKey(f *testing.F) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	for _, r := range []keyspace.TenantStatsRow{
		keyspace.TenantStatsTenantRow{Tenant: keyspace.ForTenant(testTenantType, "tenant-a"), PeriodStart: period},
		keyspace.TenantStatsTenantlessRow{PeriodStart: period},
		keyspace.TenantStatsOtherRow{PeriodStart: period},
	} {
		b, err := keyspace.EncodeTenantStatsRowKey(r)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add(keyspace.TenantStatsMinVisiblePeriodKey())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var row keyspace.TenantStatsRow
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			row, err = keyspace.DecodeTenantStatsRowKey(data)
		})
		if err == nil {
			checkCanonicalKey(t, "tenant_stats key", data, func() ([]byte, error) {
				return keyspace.EncodeTenantStatsRowKey(row)
			})
		}
		var cerr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			cerr = keyspace.DecodeTenantStatsMinVisiblePeriodKey(data)
		})
		if cerr == nil {
			fuzzcheck.SameBytes(t, "tenant_stats cutoff key", data, keyspace.TenantStatsMinVisiblePeriodKey())
		}
		var tn keyspace.Tenant
		var rest []byte
		var perr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			tn, rest, perr = keyspace.DecodeTenantStatsPrefix(data)
		})
		if perr == nil {
			checkCanonicalPrefix(t, "tenant_stats prefix", data, rest, func() ([]byte, error) {
				return keyspace.TenantStatsPrefix(tn)
			})
		}
	})
}

func FuzzDecodeTenantStatsValue(f *testing.F) {
	f.Add(keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1, SettledEventCount: 2}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var v keyspace.TenantStatsValue
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			v, err = keyspace.DecodeTenantStatsValue(data)
		})
		if err == nil {
			fuzzcheck.SameBytes(t, "tenant_stats value", data, keyspace.EncodeTenantStatsValue(v))
		}
	})
}
