package check

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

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
