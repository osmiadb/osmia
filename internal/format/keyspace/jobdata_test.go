package keyspace_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func TestDMLJobKeyCodecsRoundTripOrderAndRejections(t *testing.T) {
	j1, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000011")
	if err != nil {
		t.Fatal(err)
	}
	j2, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000012")
	if err != nil {
		t.Fatal(err)
	}
	tn := keyspace.ForTenant(testTenantType, "tenant-a")
	noTn := keyspace.NoTenant()

	t.Run("tenant_job 0x28", func(t *testing.T) {
		k1, err := keyspace.TenantJobKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		k2, err := keyspace.TenantJobKey(tn, j2)
		if err != nil {
			t.Fatal(err)
		}
		if k1[0] != 0x28 || bytes.Compare(k1, k2) >= 0 {
			t.Fatalf("TenantJobKey tag/order invalid: %x vs %x", k1, k2)
		}
		gotTn, gotID, err := keyspace.DecodeTenantJobKey(k1)
		if err != nil || gotTn != tn || gotID != j1 {
			t.Fatalf("DecodeTenantJobKey = (%v, %v, %v), want (%v, %v, nil)", gotTn, gotID, err, tn, j1)
		}
		sp, err := keyspace.TenantJobSpan(tn.Scope())
		if err != nil || !sp.Contains(k1) || !sp.Contains(k2) {
			t.Fatalf("TenantJobSpan failed: err=%v", err)
		}
		if gotTn, rest, err := keyspace.DecodeTenantJobPrefix(sp.Start); err != nil || gotTn != tn || len(rest) != 0 {
			t.Fatalf("DecodeTenantJobPrefix(span.Start) = (%v, %x, %v), want (%v, empty, nil)", gotTn, rest, err, tn)
		}
		if gotTn, rest, err := keyspace.DecodeTenantJobPrefix(k1); err != nil || gotTn != tn || len(rest) != 16 {
			t.Fatalf("DecodeTenantJobPrefix(key) = (%v, len=%d, %v), want (%v, 16, nil)", gotTn, len(rest), err, tn)
		}
		if _, _, err := keyspace.DecodeTenantJobPrefix([]byte{0x28}); err == nil {
			t.Error("DecodeTenantJobPrefix accepted tag-only key")
		}
		if zeroKey, err := keyspace.TenantJobKey(tn, ids.JobID{}); err == nil {
			if _, _, derr := keyspace.DecodeTenantJobKey(zeroKey); derr == nil {
				t.Error("DecodeTenantJobKey accepted zero JobID")
			}
		}
		if _, _, err := keyspace.DecodeTenantJobKey(k1[:len(k1)-1]); err == nil {
			t.Error("DecodeTenantJobKey accepted truncated key")
		}
		if _, _, err := keyspace.DecodeTenantJobKey(append(bytes.Clone(k1), 0)); err == nil {
			t.Error("DecodeTenantJobKey accepted trailing byte")
		}
		if _, _, err := keyspace.DecodeTenantJobKey(append([]byte{keys.ActiveDmlJob.Tag()[0]}, k1[1:]...)); err == nil {
			t.Error("DecodeTenantJobKey accepted wrong tag")
		}
		if g := keyspace.Group(k1); g <= 1 {
			t.Errorf("Group(TenantJobKey) = %d, want > 1 (tenant-grouped)", g)
		}
	})

	t.Run("table_job_lease 0x29", func(t *testing.T) {
		k1 := keyspace.TableJobLeaseKey(10, ids.ShardID("global"))
		k2 := keyspace.TableJobLeaseKey(10, ids.ShardID("shard_1"))
		k3 := keyspace.TableJobLeaseKey(11, ids.ShardID("global"))
		if k1[0] != 0x29 || bytes.Compare(k1, k2) >= 0 || bytes.Compare(k2, k3) >= 0 {
			t.Fatalf("TableJobLeaseKey tag/order invalid: %x, %x, %x", k1, k2, k3)
		}
		gotTbl, gotShard, err := keyspace.DecodeTableJobLeaseKey(k2)
		if err != nil || gotTbl != 10 || gotShard != ids.ShardID("shard_1") {
			t.Fatalf("DecodeTableJobLeaseKey = (%d, %q, %v), want (10, shard_1, nil)", gotTbl, gotShard, err)
		}
		sp := keyspace.TableJobLeaseGroupSpan(10)
		if !sp.Contains(k1) || !sp.Contains(k2) || sp.Contains(k3) {
			t.Fatal("TableJobLeaseGroupSpan mismatch")
		}
		if _, _, err := keyspace.DecodeTableJobLeaseKey(keyspace.TableJobLeaseKey(10, "")); err == nil {
			t.Error("DecodeTableJobLeaseKey accepted empty ShardID")
		}
		if _, _, err := keyspace.DecodeTableJobLeaseKey(append(bytes.Clone(k1), 0)); err == nil {
			t.Error("DecodeTableJobLeaseKey accepted trailing byte")
		}
		val, err := keyspace.EncodeTableJobLeaseEpoch(ids.LeaseEpoch(42))
		if err != nil || len(val) != keyspace.TableJobLeaseValueSize {
			t.Fatalf("EncodeTableJobLeaseEpoch = (%x, %v)", val, err)
		}
		if gotEpoch, err := keyspace.DecodeTableJobLeaseEpoch(val); err != nil || gotEpoch != 42 {
			t.Fatalf("DecodeTableJobLeaseEpoch = (%d, %v), want (42, nil)", gotEpoch, err)
		}
		if _, err := keyspace.EncodeTableJobLeaseEpoch(0); err == nil {
			t.Error("EncodeTableJobLeaseEpoch accepted zero epoch")
		}
		if _, err := keyspace.DecodeTableJobLeaseEpoch(make([]byte, 8)); err == nil {
			t.Error("DecodeTableJobLeaseEpoch accepted zero epoch")
		}
		if _, err := keyspace.DecodeTableJobLeaseEpoch(val[:7]); err == nil {
			t.Error("DecodeTableJobLeaseEpoch accepted short value")
		}
		if _, _, ok := keyspace.GroupID(k1); !ok {
			t.Error("GroupID(TableJobLeaseKey) returned ok=false, want true")
		}
	})

	t.Run("active_dml_job 0x2a", func(t *testing.T) {
		kTn, err := keyspace.ActiveDmlJobKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		kGlobal, err := keyspace.ActiveDmlJobKey(noTn, j1)
		if err != nil {
			t.Fatal(err)
		}
		if kTn[0] != 0x2a || bytes.Compare(kTn, kGlobal) >= 0 {
			t.Fatalf("ActiveDmlJobKey tag/order invalid: %x vs %x", kTn, kGlobal)
		}
		gotTn, gotID, err := keyspace.DecodeActiveDmlJobKey(kGlobal)
		if err != nil || gotTn.HasTenant() || gotID != j1 {
			t.Fatalf("DecodeActiveDmlJobKey(global) = (%v, %v, %v)", gotTn, gotID, err)
		}
		if _, _, err := keyspace.DecodeActiveDmlJobKey(append(bytes.Clone(kTn), 0)); err == nil {
			t.Error("DecodeActiveDmlJobKey accepted trailing byte")
		}
		if _, _, err := keyspace.DecodeActiveDmlJobKey(append([]byte{keys.TenantJob.Tag()[0]}, kTn[1:]...)); err == nil {
			t.Error("DecodeActiveDmlJobKey accepted wrong tag")
		}
		if gotTn, rest, err := keyspace.DecodeActiveDmlJobPrefix(kGlobal); err != nil || gotTn.HasTenant() || len(rest) != 16 {
			t.Fatalf("DecodeActiveDmlJobPrefix(global key) = (%v, len=%d, %v)", gotTn, len(rest), err)
		}
		noTnSpan, err := keyspace.ActiveDmlJobSpan(noTn.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if gotTn, rest, err := keyspace.DecodeActiveDmlJobPrefix(noTnSpan.Start); err != nil || gotTn.HasTenant() || len(rest) != 0 {
			t.Fatalf("DecodeActiveDmlJobPrefix(noTn span.Start) = (%v, %x, %v)", gotTn, rest, err)
		}
		if _, _, err := keyspace.DecodeActiveDmlJobPrefix([]byte{0x2a}); err == nil {
			t.Error("DecodeActiveDmlJobPrefix accepted tag-only key")
		}
	})

	t.Run("job_data 0x2b subkeys", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			enc  func(keyspace.Tenant, ids.JobID) ([]byte, error)
			dec  func([]byte) (keyspace.Tenant, ids.JobID, error)
		}{
			{"payload", keyspace.JobPayloadKey, keyspace.DecodeJobPayloadKey},
			{"cursor", keyspace.JobRowCursorKey, keyspace.DecodeJobRowCursorKey},
			{"statement", keyspace.JobStatementKey, keyspace.DecodeJobStatementKey},
		} {
			t.Run(tc.name, func(t *testing.T) {
				k, err := tc.enc(tn, j1)
				if err != nil {
					t.Fatal(err)
				}
				if k[0] != 0x2b {
					t.Fatalf("tag = %#02x, want 0x2b", k[0])
				}
				gotTn, gotID, err := tc.dec(k)
				if err != nil || gotTn != tn || gotID != j1 {
					t.Fatalf("decode = (%v, %v, %v), want (%v, %v, nil)", gotTn, gotID, err, tn, j1)
				}
				if _, err := tc.enc(tn, ids.JobID{}); err == nil {
					t.Error("encode accepted zero JobID")
				}
				if _, _, err := tc.dec(append(bytes.Clone(k), 0)); err == nil {
					t.Error("decode accepted trailing byte")
				}
				sp, err := keyspace.JobDataSpan(tn.Scope())
				if err != nil || !sp.Contains(k) {
					t.Fatalf("JobDataSpan did not contain %s key", tc.name)
				}
			})
		}
		kPay, err := keyspace.JobPayloadKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		kCur, err := keyspace.JobRowCursorKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		kStmt, err := keyspace.JobStatementKey(tn, j1)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(kPay, kCur) >= 0 || bytes.Compare(kCur, kStmt) >= 0 {
			t.Fatalf("subkey ordering violated: %x, %x, %x", kPay, kCur, kStmt)
		}
		if _, _, err := keyspace.DecodeJobPayloadKey(kCur); err == nil {
			t.Error("DecodeJobPayloadKey accepted cursor subkey")
		}
		if _, _, err := keyspace.DecodeJobRowCursorKey(kStmt); err == nil {
			t.Error("DecodeJobRowCursorKey accepted statement subkey")
		}
		if _, _, err := keyspace.DecodeJobStatementKey(kPay); err == nil {
			t.Error("DecodeJobStatementKey accepted payload subkey")
		}
	})
}
