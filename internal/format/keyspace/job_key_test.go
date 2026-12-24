package keyspace_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func TestJobKeyUUIDRoundTripAndOrder(t *testing.T) {
	lo, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	hi, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000002")
	if err != nil {
		t.Fatal(err)
	}
	kLo := keyspace.JobKey(lo)
	kHi := keyspace.JobKey(hi)
	if len(kLo) != 17 || kLo[0] != 0x06 {
		t.Fatalf("JobKey = %x (len %d), want tag 0x06 and 17 bytes", kLo, len(kLo))
	}
	if bytes.Compare(kLo, kHi) >= 0 {
		t.Fatalf("JobKey ordering wrong: %x >= %x", kLo, kHi)
	}
	got, err := keyspace.DecodeJobKey(kLo)
	if err != nil || got != lo {
		t.Fatalf("DecodeJobKey = (%v, %v), want (%v, nil)", got, err, lo)
	}
	if _, err := keyspace.DecodeJobKey(keyspace.JobKey(ids.JobID{})); err == nil {
		t.Error("DecodeJobKey accepted zero JobID")
	}
	if _, err := keyspace.DecodeJobKey(kLo[:16]); err == nil {
		t.Error("DecodeJobKey accepted 16-byte truncated key")
	}
	if _, err := keyspace.DecodeJobKey(append(bytes.Clone(kLo), 0)); err == nil {
		t.Error("DecodeJobKey accepted 18-byte trailing-byte key")
	}
	if _, err := keyspace.DecodeJobKey(append([]byte{keys.JobProgress.Tag()[0]}, kLo[1:]...)); err == nil {
		t.Error("DecodeJobKey accepted wrong tag")
	}
	if g := keyspace.Group(kLo); g != 1 {
		t.Errorf("Group(JobKey) = %d, want 1", g)
	}
	if _, _, ok := keyspace.GroupID(kLo); ok {
		t.Error("GroupID(JobKey) returned ok=true, want false")
	}
}

func TestJobProgressKeyRoundTripAndOrder(t *testing.T) {
	j1, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	j2, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000002")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		tt     ids.TenantTypeID
		bucket uint16
		id     ids.JobID
	}{
		{ids.NoTenantType, 0, j1},
		{ids.NoTenantType, 0, j2},
		{1, 0, j1},
		{1, keyspace.BucketCount - 1, j1},
		{70000, 0, j1},
		{70000, keyspace.BucketCount - 1, j2},
		{keyspace.MaxTenantTypeID - 1, keyspace.BucketCount - 1, j2},
	}
	var prev []byte
	for _, tc := range cases {
		k := keyspace.JobProgressKey(tc.tt, tc.bucket, tc.id)
		if len(k) != 27 || k[0] != 0x27 {
			t.Fatalf("JobProgressKey(%d, %d, %s) = %x (len %d), want tag 0x27 and 27 bytes", tc.tt, tc.bucket, tc.id, k, len(k))
		}
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("JobProgressKey order violated: %x >= %x", prev, k)
		}
		prev = k
		gotTT, gotBucket, gotID, err := keyspace.DecodeJobProgressKey(k)
		if err != nil || gotTT != tc.tt || gotBucket != tc.bucket || gotID != tc.id {
			t.Fatalf("DecodeJobProgressKey(%x) = (%d, %d, %v, %v), want (%d, %d, %v, nil)", k, gotTT, gotBucket, gotID, err, tc.tt, tc.bucket, tc.id)
		}
	}
	if _, _, _, err := keyspace.DecodeJobProgressKey(keyspace.JobProgressKey(1, 2, ids.JobID{})); err == nil {
		t.Error("DecodeJobProgressKey accepted zero JobID")
	}
	sample := keyspace.JobProgressKey(70000, 2, j1)
	if _, _, _, err := keyspace.DecodeJobProgressKey(sample[:26]); err == nil {
		t.Error("DecodeJobProgressKey accepted 26-byte truncated key")
	}
	if _, _, _, err := keyspace.DecodeJobProgressKey(append(bytes.Clone(sample), 0)); err == nil {
		t.Error("DecodeJobProgressKey accepted 28-byte trailing-byte key")
	}
	if _, _, _, err := keyspace.DecodeJobProgressKey(append([]byte{keys.Job.Tag()[0]}, sample[1:]...)); err == nil {
		t.Error("DecodeJobProgressKey accepted wrong tag")
	}
	if g := keyspace.Group(sample); g != 1 {
		t.Errorf("Group(JobProgressKey) = %d, want 1", g)
	}
	if _, _, ok := keyspace.GroupID(sample); ok {
		t.Error("GroupID(JobProgressKey) returned ok=true, want false")
	}
}
