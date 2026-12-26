package check

import (
	"bytes"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func checkJobProgressPlacement(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
	if shardID == shardmap.MetaID {
		return []history.Violation{ShardViolation("SH-1", "job_progress key %x placed on %q (%s)", key, shardID, where)}
	}
	tt, bucket, _, derr := keyspace.DecodeJobProgressKey(key)
	if derr != nil {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has job_progress key %x, which does not decode: %v", shardID, where, key, derr)}
	}
	if shardID == shardmap.GlobalID {
		if tt != ids.NoTenantType || bucket != 0 {
			return []history.Violation{ShardViolation("SH-1", "global shard %q (%s) has job_progress key %x with non-zero prefix (%d, %d)", shardID, where, key, tt, bucket)}
		}
		return nil
	}
	if tt == ids.NoTenantType || tt >= keyspace.MaxTenantTypeID || bucket >= keyspace.BucketCount {
		return []history.Violation{ShardViolation("SH-1", "tenant shard %q (%s) has job_progress key %x with invalid prefix (%d, %d)", shardID, where, key, tt, bucket)}
	}
	if !shardOwnsJobProgressBucket(sm, shardID, tt, bucket) {
		return []history.Violation{ShardViolation("SH-1", "tenant shard %q (%s) does not own job_progress key %x for tenant type %d bucket %d", shardID, where, key, tt, bucket)}
	}
	if v, hasVal := value.Get(); hasVal {
		prog, perr := jobfmt.DecodeJobProgress(v)
		if perr != nil {
			return []history.Violation{ShardViolation("SH-1", "tenant shard %q (%s) has undecodable job_progress value for key %x: %v", shardID, where, key, perr)}
		}
		if cur, ok := prog.Cursor.(jobfmt.CursorAfterRow); ok && len(cur.PrimaryKey) > 0 {
			return []history.Violation{ShardViolation("SH-1", "tenant shard %q (%s) wrote primary key bytes to job_progress key %x; store mid-tenant PK cursor in job_data (0x2b)", shardID, where, key)}
		}
	}
	return nil
}

func checkDMLJobPlacement(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) (handled bool, vs []history.Violation) {
	switch {
	case bytes.HasPrefix(key, keys.Job.Tag()):
		if shardID != shardmap.MetaID && shardID != shardmap.GlobalID {
			return true, []history.Violation{ShardViolation("SH-1", "job key %x placed on %q (%s), want %q or %q", key, shardID, where, shardmap.MetaID, shardmap.GlobalID)}
		}
		return true, nil
	case bytes.HasPrefix(key, keys.TenantJob.Tag()):
		tn, _, derr := keyspace.DecodeTenantJobKey(key)
		if derr != nil {
			return true, []history.Violation{ShardViolation("SH-1", "shard %q (%s) has tenant_job key %x, which does not decode: %v", shardID, where, key, derr)}
		}
		tenantID, hasTenant := tn.ID()
		if !hasTenant {
			return true, []history.Violation{ShardViolation("SH-1", "tenant_job key %x on shard %q (%s) has no tenant", key, shardID, where)}
		}
		if want := sm.ShardForTenant(tn.TypeID(), tenantID); shardID != want {
			return true, []history.Violation{ShardViolation("SH-1", "tenant_job key %x for tenant %q is on shard %q (%s), want %q", key, tenantID, shardID, where, want)}
		}
		return true, nil
	case bytes.HasPrefix(key, keys.TableJobLease.Tag()):
		if shardID != shardmap.MetaID {
			return true, []history.Violation{ShardViolation("SH-1", "table_job_lease key %x is on shard %q (%s), want %q", key, shardID, where, shardmap.MetaID)}
		}
		if _, _, derr := keyspace.DecodeTableJobLeaseKey(key); derr != nil {
			return true, []history.Violation{ShardViolation("SH-1", "shard %q (%s) has table_job_lease key %x, which does not decode: %v", shardID, where, key, derr)}
		}
		if v, hasVal := value.Get(); hasVal {
			if _, verr := keyspace.DecodeTableJobLeaseEpoch(v); verr != nil {
				return true, []history.Violation{ShardViolation("SH-1", "table_job_lease key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return true, nil
	case bytes.HasPrefix(key, keys.ActiveDmlJob.Tag()):
		if shardID == shardmap.MetaID {
			return true, []history.Violation{ShardViolation("SH-1", "active_dml_job key %x placed on %q (%s)", key, shardID, where)}
		}
		tn, _, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return true, []history.Violation{ShardViolation("SH-1", "shard %q (%s) has active_dml_job key %x, which does not decode: %v", shardID, where, key, derr)}
		}
		want := shardmap.GlobalID
		tenantID, hasTenant := tn.ID()
		if hasTenant {
			want = sm.ShardForTenant(tn.TypeID(), tenantID)
		}
		if shardID != want {
			return true, []history.Violation{ShardViolation("SH-1", "active_dml_job key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want)}
		}
		return true, nil
	case bytes.HasPrefix(key, keys.JobData.Tag()):
		tn, _, derr := keyspace.DecodeJobDataPrefix(key)
		if derr != nil {
			return true, []history.Violation{ShardViolation("SH-1", "shard %q (%s) has job_data key %x, which does not decode: %v", shardID, where, key, derr)}
		}
		tenantID, hasTenant := tn.ID()
		if hasTenant {
			if want := sm.ShardForTenant(tn.TypeID(), tenantID); shardID != want {
				return true, []history.Violation{ShardViolation("SH-1", "job_data key %x for tenant %q is on shard %q (%s), want %q", key, tenantID, shardID, where, want)}
			}
			return true, nil
		}
		if shardID != shardmap.GlobalID && shardID != shardmap.MetaID {
			return true, []history.Violation{ShardViolation("SH-1", "tenantless job_data key %x is on shard %q (%s), want %q or %q", key, shardID, where, shardmap.GlobalID, shardmap.MetaID)}
		}
		return true, nil
	default:
		return false, nil
	}
}

func isMetaJobDataKey(key []byte) bool {
	tn, _, err := keyspace.DecodeJobDataPrefix(key)
	return err == nil && !tn.HasTenant()
}

// allowCatalogSyncJobPut permits Data-Shard drop-sync entries to write terminal
// KILLED summaries for single-partition DML jobs: 0x28 on Tenant Shards and
// 0x06 on the Global Shard, with FinishedAt equal to leaderTime.
func allowCatalogSyncJobPut(shardID ids.ShardID, m logentry.TablePut, leaderTime time.Time) bool {
	isGlobal := shardID == shardmap.GlobalID
	var jid ids.JobID
	switch {
	case !isGlobal && bytes.HasPrefix(m.Key, keys.TenantJob.Tag()):
		tn, id, err := keyspace.DecodeTenantJobKey(m.Key)
		if err != nil || !tn.HasTenant() {
			return false
		}
		jid = id
	case isGlobal && bytes.HasPrefix(m.Key, keys.Job.Tag()):
		id, err := keyspace.DecodeJobKey(m.Key)
		if err != nil {
			return false
		}
		jid = id
	default:
		return false
	}
	rec, err := jobfmt.DecodeJobRecord(m.Value)
	if err != nil || rec.ID != jid {
		return false
	}
	killed, ok := rec.Status.(jobfmt.StatusKilled)
	if !ok {
		return false
	}
	if !leaderTime.IsZero() && killed.FinishedAt != ids.EpochMicrosOf(leaderTime) {
		return false
	}
	dml, ok := rec.Spec.(jobfmt.DMLJobSpec)
	if !ok {
		return false
	}
	if isGlobal {
		_, ok = dml.Scope.(jobfmt.DMLGlobal)
		return ok
	}
	_, ok = dml.Scope.(jobfmt.DMLSingleTenant)
	return ok
}

// allowCatalogSyncJobDelete permits Data-Shard drop-sync entries to delete
// 0x2a active_dml_job and 0x2b job_data subkeys 0x01 (payload) and 0x02 (row
// cursor) belonging to the shard's scope. Subkey 0x03 (statement) and Meta
// 0x29 leases are rejected.
func allowCatalogSyncJobDelete(shardID ids.ShardID, m logentry.TableDelete) bool {
	isGlobal := shardID == shardmap.GlobalID
	switch {
	case bytes.HasPrefix(m.Key, keys.ActiveDmlJob.Tag()):
		tn, _, err := keyspace.DecodeActiveDmlJobKey(m.Key)
		return err == nil && tn.HasTenant() != isGlobal
	case bytes.HasPrefix(m.Key, keys.JobData.Tag()):
		if tn, _, err := keyspace.DecodeJobPayloadKey(m.Key); err == nil {
			return tn.HasTenant() != isGlobal
		}
		if tn, _, err := keyspace.DecodeJobRowCursorKey(m.Key); err == nil {
			return tn.HasTenant() != isGlobal
		}
		return false
	default:
		return false
	}
}
