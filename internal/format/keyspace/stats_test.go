package keyspace_test

import (
	"bytes"
	"crypto/sha256"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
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
		{PeriodStart: period, Tag: opt.Some(tag), Fingerprint: opt.Some(fp), GRPCCode: 0},
		{PeriodStart: period, Fingerprint: opt.Some(fp), GRPCCode: 3, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period, GRPCCode: 0}, // other row (OK)
		{PeriodStart: period, GRPCCode: 2, Reason: opt.Some("INTERNAL")},
		{PeriodStart: ids.StatsPeriodStart(-ids.StatsPeriodMicros), Fingerprint: opt.Some(fp), GRPCCode: 14},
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
		{PeriodStart: period + 1, Fingerprint: opt.Some(fp)},
		{PeriodStart: math.MaxInt64, Fingerprint: opt.Some(fp)},
		{PeriodStart: period, Tag: opt.Some(tag)}, // tag without fingerprint
		{PeriodStart: period, Fingerprint: opt.Some(fp), GRPCCode: 0, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period, Fingerprint: opt.Some(fp), GRPCCode: 3, Reason: opt.Some("")},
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

func FuzzDecodeStatementStatsKey(f *testing.F) {
	period := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	fp := ids.StatementFingerprint(sha256.Sum256([]byte("SELECT 1")))
	tag, err := ids.ParseTag("api.read")
	if err != nil {
		f.Fatal(err)
	}
	for _, k := range []keyspace.StatementStatsKey{
		{PeriodStart: period, Tag: opt.Some(tag), Fingerprint: opt.Some(fp)},
		{PeriodStart: period, GRPCCode: 3, Reason: opt.Some("INVALID_VALUE")},
		{PeriodStart: period},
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
