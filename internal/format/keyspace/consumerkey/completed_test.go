package consumerkey_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestCompletedEventKeysSpansAndValues(t *testing.T) {
	tn := keyspace.ForTenant(testTenantType, "secret-tenant-name")
	otherTn := keyspace.ForTenant(testTenantType, "secret-tenant-name-2")
	noTn := keyspace.NoTenant()
	evID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	const objID ids.ObjectID = 42
	const completedAt ids.EpochMicros = 1_700_000_000_000_000
	bucket := tn.Bucket()

	// Shard-local 0x00, 0x10, 0x11 keys carry zero tenant_id bytes.
	shardCountsKey := consumerkey.CompletedShardCountsKey(objID)
	bucketAgeKey, err := consumerkey.CompletedBucketAgeKey(objID, completedAt, bucket)
	if err != nil {
		t.Fatal(err)
	}
	bucketByIDKey, err := consumerkey.CompletedBucketByIDKey(objID, bucket)
	if err != nil {
		t.Fatal(err)
	}
	for name, k := range map[string][]byte{
		"0x00 shard counts": shardCountsKey,
		"0x10 bucket age":   bucketAgeKey,
		"0x11 bucket by ID": bucketByIDKey,
	} {
		if bytes.Contains(k, []byte("secret-tenant-name")) {
			t.Errorf("%s key %x contains tenant_id bytes", name, k)
		}
	}
	if len(bucketAgeKey) != 1+1+2+1+8+2 {
		t.Errorf("len(bucketAgeKey) = %d, want 15", len(bucketAgeKey))
	}
	if len(bucketByIDKey) != 1+1+2+1+2 {
		t.Errorf("len(bucketByIDKey) = %d, want 7", len(bucketByIDKey))
	}
	if gotID, err := consumerkey.DecodeCompletedShardCountsKey(shardCountsKey); err != nil || gotID != objID {
		t.Fatalf("DecodeCompletedShardCountsKey = (%d, %v), want %d", gotID, err, objID)
	}
	if gotID, gotAt, gotB, err := consumerkey.DecodeCompletedBucketAgeKey(bucketAgeKey); err != nil || gotID != objID || gotAt != completedAt || gotB != bucket {
		t.Fatalf("DecodeCompletedBucketAgeKey = (%d, %d, %d, %v)", gotID, gotAt, gotB, err)
	}
	if gotID, gotB, err := consumerkey.DecodeCompletedBucketByIDKey(bucketByIDKey); err != nil || gotID != objID || gotB != bucket {
		t.Fatalf("DecodeCompletedBucketByIDKey = (%d, %d, %v)", gotID, gotB, err)
	}
	if _, err := consumerkey.CompletedBucketAgeKey(objID, completedAt, keyspace.BucketCount); err == nil {
		t.Error("CompletedBucketAgeKey accepted bucketID == BucketCount")
	}
	if _, err := consumerkey.CompletedBucketByIDKey(objID, keyspace.BucketCount); err == nil {
		t.Error("CompletedBucketByIDKey accepted bucketID == BucketCount")
	}

	// Per-tenant and global-object 0x01, 0x02, 0x03 keys and spans.
	countsKey, err := consumerkey.CompletedCountsKey(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	recKey, err := consumerkey.CompletedRecordKey(objID, tn, evID)
	if err != nil {
		t.Fatal(err)
	}
	timeKey, err := consumerkey.CompletedByTimeKey(objID, tn, completedAt, evID)
	if err != nil {
		t.Fatal(err)
	}
	otherRecKey, err := consumerkey.CompletedRecordKey(objID, otherTn, evID)
	if err != nil {
		t.Fatal(err)
	}
	globalRecKey, err := consumerkey.CompletedRecordKey(objID, noTn, evID)
	if err != nil {
		t.Fatal(err)
	}

	tnStateSpan, err := consumerkey.CompletedTenantStateSpan(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range [][]byte{countsKey, recKey, timeKey} {
		if !tnStateSpan.Contains(k) {
			t.Errorf("CompletedTenantStateSpan(tn) missing %x", k)
		}
	}
	for _, k := range [][]byte{otherRecKey, globalRecKey, shardCountsKey, bucketAgeKey, bucketByIDKey} {
		if tnStateSpan.Contains(k) {
			t.Errorf("CompletedTenantStateSpan(tn) unexpectedly contains %x", k)
		}
	}
	noTnStateSpan, err := consumerkey.CompletedTenantStateSpan(objID, noTn)
	if err != nil {
		t.Fatal(err)
	}
	if !noTnStateSpan.Contains(globalRecKey) || noTnStateSpan.Contains(shardCountsKey) || noTnStateSpan.Contains(bucketAgeKey) || noTnStateSpan.Contains(bucketByIDKey) {
		t.Fatal("CompletedTenantStateSpan(NoTenant) must exclude 0x00/0x10/0x11 shard metadata")
	}
	evSpan, err := consumerkey.CompletedEventSpan(objID, tn.Scope())
	if err != nil || !evSpan.Contains(recKey) || evSpan.Contains(otherRecKey) || evSpan.Contains(shardCountsKey) {
		t.Fatalf("CompletedEventSpan(tn) isolation failed (err=%v)", err)
	}
	if !consumerkey.CompletedBucketAgeSpan(objID).Contains(bucketAgeKey) || !consumerkey.CompletedBucketByIDSpan(objID).Contains(bucketByIDKey) {
		t.Fatal("bucket spans do not contain their keys")
	}
	// GroupPrefix checks.
	if g := keyspace.Group(recKey); !bytes.Equal(recKey[:g], consumerkey.CompletedEventGroupSpan(objID).Start) {
		t.Errorf("Group(recKey) = %x, want %x", recKey[:g], consumerkey.CompletedEventGroupSpan(objID).Start)
	}

	// CompletedOutcome 4-value sealed enum and CompletedRecord round-trip.
	outcomes := []struct {
		o    consumerkey.CompletedOutcome
		want string
	}{
		{consumerkey.CompletedOutcomeAck, "ACK"},
		{consumerkey.CompletedOutcomeTerm, "TERM"},
		{consumerkey.CompletedOutcomeMaxDeliver, "MAX_DELIVER"},
		{consumerkey.CompletedOutcomeMaxDefer, "MAX_DEFER"},
	}
	for i, tc := range outcomes {
		if !tc.o.Valid() || tc.o.String() != tc.want {
			t.Errorf("outcome %v: valid=%t string=%q, want %q", tc.o, tc.o.Valid(), tc.o.String(), tc.want)
		}
		rec := consumerkey.CompletedRecord{
			Seq: ids.StreamSeq(i + 1), CompletedAt: completedAt + ids.EpochMicros(i),
			Outcome: tc.o, DeliverCount: uint64(i + 1), DeferCount: uint64(i), RedriveCount: 1,
			LastError: opt.Some("err"),
		}
		enc, err := consumerkey.EncodeCompletedRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		dec, err := consumerkey.DecodeCompletedRecord(enc)
		if err != nil || dec != rec {
			t.Fatalf("DecodeCompletedRecord = (%+v, %v), want %+v", dec, err, rec)
		}
		// CompletedRecordBytes counts 0x02 key+value only and rejects 0x03/metadata keys.
		gotBytes, err := consumerkey.CompletedRecordBytes(recKey, enc)
		if err != nil || gotBytes != uint64(len(recKey)+len(enc)) {
			t.Fatalf("CompletedRecordBytes = (%d, %v), want %d", gotBytes, err, len(recKey)+len(enc))
		}
		if _, err := consumerkey.CompletedRecordBytes(timeKey, enc); err == nil {
			t.Error("CompletedRecordBytes accepted 0x03 index key")
		}
		if _, err := consumerkey.CompletedRecordBytes(bucketAgeKey, enc); err == nil {
			t.Error("CompletedRecordBytes accepted 0x10 bucket age key")
		}
	}
	if _, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Outcome: 0}); err == nil {
		t.Error("EncodeCompletedRecord accepted zero outcome")
	}
	if _, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Outcome: 5}); err == nil {
		t.Error("EncodeCompletedRecord accepted out-of-range outcome")
	}

	// CompletedCounts round-trip & invariants.
	for _, c := range []consumerkey.CompletedCounts{
		{Count: 0, SizeBytes: 0, OldestCompletedAt: opt.None[ids.EpochMicros]()},
		{Count: 3, SizeBytes: 300, OldestCompletedAt: opt.Some(completedAt)},
	} {
		enc, err := consumerkey.EncodeCompletedCounts(c)
		if err != nil {
			t.Fatal(err)
		}
		dec, err := consumerkey.DecodeCompletedCounts(enc)
		if err != nil || dec != c {
			t.Fatalf("DecodeCompletedCounts = (%+v, %v), want %+v", dec, err, c)
		}
	}
	for _, bad := range []consumerkey.CompletedCounts{
		{Count: 0, SizeBytes: 1},
		{Count: 0, OldestCompletedAt: opt.Some(completedAt)},
		{Count: 1, SizeBytes: 10},
	} {
		if _, err := consumerkey.EncodeCompletedCounts(bad); err == nil {
			t.Errorf("EncodeCompletedCounts accepted invalid counts %+v", bad)
		}
	}
	// Reject extra tenant bytes appended to 0x10 / 0x11.
	badAge := append(bytes.Clone(bucketAgeKey), 'x')
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(badAge); err == nil {
		t.Error("DecodeCompletedBucketAgeKey accepted trailing bytes")
	}
	badByID := append(bytes.Clone(bucketByIDKey), 'x')
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(badByID); err == nil {
		t.Error("DecodeCompletedBucketByIDKey accepted trailing bytes")
	}
	// Reject wrong mark for shard metadata.
	badTenantShard := append(binary.BigEndian.AppendUint16(append(bytes.Clone(shardCountsKey[:1+1+2]), 0, 0), 0), 'a', 0, 0x00)
	if _, err := consumerkey.DecodeCompletedShardCountsKey(badTenantShard); err == nil {
		t.Error("DecodeCompletedShardCountsKey accepted tenant-prefixed key")
	}

	// Malformed raw-byte decode rejections for CompletedCounts, bucket IDs, and records.
	makeCounts := func(count, size uint64, flag byte, extra []byte) []byte {
		out := binary.BigEndian.AppendUint64(nil, count)
		out = binary.BigEndian.AppendUint64(out, size)
		out = append(out, flag)
		return append(out, extra...)
	}
	atBytes := binary.BigEndian.AppendUint64(nil, uint64(completedAt)^0x8000_0000_0000_0000)
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"zero_count_nonzero_size", makeCounts(0, 1, 0, nil)},
		{"nonzero_count_no_oldest", makeCounts(1, 0, 0, nil)},
		{"zero_count_with_oldest", makeCounts(0, 0, 1, atBytes)},
		{"flag_0_with_trailing_bytes", makeCounts(0, 0, 0, atBytes)},
		{"flag_1_missing_oldest", makeCounts(1, 10, 1, nil)},
		{"invalid_flag", makeCounts(0, 0, 2, nil)},
		{"short_value", []byte{1, 2, 3}},
	} {
		if _, err := consumerkey.DecodeCompletedCounts(tc.raw); err == nil {
			t.Errorf("DecodeCompletedCounts(%s) succeeded, want error", tc.name)
		}
	}
	oobBucketAge := binary.BigEndian.AppendUint16(bytes.Clone(bucketAgeKey[:len(bucketAgeKey)-2]), keyspace.BucketCount)
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(oobBucketAge); err == nil {
		t.Error("DecodeCompletedBucketAgeKey accepted bucket ID == BucketCount")
	}
	oobBucketByID := binary.BigEndian.AppendUint16(bytes.Clone(bucketByIDKey[:len(bucketByIDKey)-2]), keyspace.BucketCount)
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(oobBucketByID); err == nil {
		t.Error("DecodeCompletedBucketByIDKey accepted bucket ID == BucketCount")
	}
	tnPrefix, err := consumerkey.CompletedEventPrefix(objID, tn)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(append(bytes.Clone(tnPrefix), 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1)); err == nil {
		t.Error("DecodeCompletedBucketAgeKey accepted tenant-prefixed key")
	}
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(append(bytes.Clone(tnPrefix), 0x11, 0, 1)); err == nil {
		t.Error("DecodeCompletedBucketByIDKey accepted tenant-prefixed key")
	}
	validRec, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: completedAt, Outcome: consumerkey.CompletedOutcomeAck})
	if err != nil {
		t.Fatal(err)
	}
	for _, badOutcome := range []byte{0, 5} {
		raw := bytes.Clone(validRec)
		raw[16] = badOutcome
		if _, err := consumerkey.DecodeCompletedRecord(raw); err == nil {
			t.Errorf("DecodeCompletedRecord accepted outcome %d", badOutcome)
		}
	}
	if _, err := consumerkey.DecodeCompletedRecord(append(bytes.Clone(validRec), 0x99)); err == nil {
		t.Error("DecodeCompletedRecord accepted trailing byte")
	}
}

func FuzzDecodeCompletedEventKey(f *testing.F) {
	tn := keyspace.ForTenant(testTenantType, "tenant-a")
	evID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	addErr := func(fn func() ([]byte, error)) {
		b, err := fn()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	addErr(func() ([]byte, error) { return consumerkey.CompletedRecordKey(4, tn, evID) })
	addErr(func() ([]byte, error) { return consumerkey.CompletedRecordKey(4, keyspace.NoTenant(), evID) })
	addErr(func() ([]byte, error) { return consumerkey.CompletedByTimeKey(4, tn, 100, evID) })
	addErr(func() ([]byte, error) { return consumerkey.CompletedEventPrefix(4, tn) })
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var oid ids.ObjectID
			var tn keyspace.Tenant
			var rest []byte
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, tn, rest, err = consumerkey.DecodeCompletedEventPrefix(data) })
			if err == nil {
				checkCanonicalPrefix(t, "completed_event prefix", data, rest, func() ([]byte, error) {
					return consumerkey.CompletedEventPrefix(oid, tn)
				})
			}
		}
		{
			var oid ids.ObjectID
			var tn keyspace.Tenant
			var id [16]byte
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, tn, id, err = consumerkey.DecodeCompletedRecordKey(data) })
			if err == nil {
				checkCanonicalKey(t, "completed_event record key", data, func() ([]byte, error) {
					return consumerkey.CompletedRecordKey(oid, tn, id)
				})
			}
		}
		{
			var oid ids.ObjectID
			var tn keyspace.Tenant
			var at ids.EpochMicros
			var id [16]byte
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, tn, at, id, err = consumerkey.DecodeCompletedByTimeKey(data) })
			if err == nil {
				checkCanonicalKey(t, "completed_event time key", data, func() ([]byte, error) {
					return consumerkey.CompletedByTimeKey(oid, tn, at, id)
				})
			}
		}
	})
}

func FuzzDecodeCompletedEventValue(f *testing.F) {
	for _, r := range []consumerkey.CompletedRecord{
		{Seq: 1, CompletedAt: 100, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1},
		{Seq: 2, CompletedAt: -5, Outcome: consumerkey.CompletedOutcomeMaxDefer, DeliverCount: 2, DeferCount: 3, RedriveCount: 1, LastError: opt.Some("timeout")},
	} {
		b, err := consumerkey.EncodeCompletedRecord(r)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec consumerkey.CompletedRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = consumerkey.DecodeCompletedRecord(data)
		})
		if err == nil {
			checkCanonicalKey(t, "completed_event record value", data, func() ([]byte, error) {
				return consumerkey.EncodeCompletedRecord(rec)
			})
		}
	})
}

func FuzzDecodeCompletedMetaKey(f *testing.F) {
	tn := keyspace.ForTenant(testTenantType, "tenant-a")
	f.Add(consumerkey.CompletedShardCountsKey(4))
	for _, fn := range []func() ([]byte, error){
		func() ([]byte, error) { return consumerkey.CompletedCountsKey(4, tn) },
		func() ([]byte, error) { return consumerkey.CompletedCountsKey(4, keyspace.NoTenant()) },
		func() ([]byte, error) { return consumerkey.CompletedBucketAgeKey(4, 100, 7) },
		func() ([]byte, error) { return consumerkey.CompletedBucketByIDKey(4, 7) },
	} {
		b, err := fn()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var oid ids.ObjectID
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, err = consumerkey.DecodeCompletedShardCountsKey(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "completed shard counts key", data, consumerkey.CompletedShardCountsKey(oid))
			}
		}
		{
			var oid ids.ObjectID
			var tn keyspace.Tenant
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, tn, err = consumerkey.DecodeCompletedCountsKey(data) })
			if err == nil {
				checkCanonicalKey(t, "completed counts key", data, func() ([]byte, error) {
					return consumerkey.CompletedCountsKey(oid, tn)
				})
			}
		}
		{
			var oid ids.ObjectID
			var at ids.EpochMicros
			var b uint16
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, at, b, err = consumerkey.DecodeCompletedBucketAgeKey(data) })
			if err == nil {
				checkCanonicalKey(t, "completed bucket age key", data, func() ([]byte, error) {
					return consumerkey.CompletedBucketAgeKey(oid, at, b)
				})
			}
		}
		{
			var oid ids.ObjectID
			var b uint16
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { oid, b, err = consumerkey.DecodeCompletedBucketByIDKey(data) })
			if err == nil {
				checkCanonicalKey(t, "completed bucket by id key", data, func() ([]byte, error) {
					return consumerkey.CompletedBucketByIDKey(oid, b)
				})
			}
		}
	})
}

func FuzzDecodeCompletedMetaValue(f *testing.F) {
	for _, c := range []consumerkey.CompletedCounts{
		{},
		{Count: 5, SizeBytes: 1200, OldestCompletedAt: opt.Some(ids.EpochMicros(100))},
	} {
		b, err := consumerkey.EncodeCompletedCounts(c)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add(consumerkey.EncodeCompletedBucketOldestAt(100))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		n := len(data)
		{
			var c consumerkey.CompletedCounts
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { c, err = consumerkey.DecodeCompletedCounts(data) })
			if err == nil {
				checkCanonicalKey(t, "completed counts value", data, func() ([]byte, error) {
					return consumerkey.EncodeCompletedCounts(c)
				})
			}
		}
		{
			var at ids.EpochMicros
			var err error
			fuzzcheck.AllocPerByte(t, n, 128, func() { at, err = consumerkey.DecodeCompletedBucketOldestAt(data) })
			if err == nil {
				fuzzcheck.SameBytes(t, "completed bucket oldest time value", data, consumerkey.EncodeCompletedBucketOldestAt(at))
			}
		}
	})
}
