package check

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func isShardLocalStatementStatsKey(key []byte) bool {
	if keyspace.DecodeStatementStatsMinVisiblePeriodKey(key) == nil {
		return true
	}
	_, err := keyspace.DecodeStatementStatsKey(key)
	return err == nil
}

func isShardLocalTenantStatsKey(key []byte) bool {
	if keyspace.DecodeTenantStatsMinVisiblePeriodKey(key) == nil {
		return true
	}
	row, err := keyspace.DecodeTenantStatsRowKey(key)
	if err != nil {
		return false
	}
	switch row.(type) {
	case keyspace.TenantStatsTenantlessRow, keyspace.TenantStatsOtherRow:
		return true
	case keyspace.TenantStatsTenantRow:
		return false
	}
	return false
}

func isShardLocalCompletedEventKey(key []byte) bool {
	if _, err := consumerkey.DecodeCompletedShardCountsKey(key); err == nil {
		return true
	}
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(key); err == nil {
		return true
	}
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(key); err == nil {
		return true
	}
	return false
}

// isShardLocalStatsOrCompletedKey reports whether key is a valid shard-local
// statement_stats (0x07), tenant_stats (0x25 NoTenant 0x00/0x01/0x10), or
// completed_event (0x26 NoTenant 0x00/0x10/0x11) key that each shard holds
// under the same bytes and that MergeShardLayers excludes from cross-shard
// duplicate detection. Per-tenant 0x25/0x26 keys and global-object 0x26
// NoTenant 0x01/0x02/0x03 keys return false so SH-1 duplicate detection runs
// on them.
func isShardLocalStatsOrCompletedKey(key []byte) bool {
	class, _ := checkcore.ClassifyStatsOrCompleted(key)
	switch class {
	case checkcore.StatsOrCompletedStatement:
		return isShardLocalStatementStatsKey(key)
	case checkcore.StatsOrCompletedTenant:
		return isShardLocalTenantStatsKey(key)
	case checkcore.StatsOrCompletedEvent:
		return isShardLocalCompletedEventKey(key)
	case checkcore.StatsOrCompletedNone:
		return false
	}
	return false
}

// checkStatsOrCompletedPlacement validates raw statement_stats (0x07),
// tenant_stats (0x25), and completed_event (0x26) keys and values on shardID
// before MergeShardLayers excludes shard-local keys.
func checkStatsOrCompletedPlacement(sm shardmap.Map, shardID ids.ShardID, key, value []byte, hasValue bool, where string) []history.Violation {
	class, kind := checkcore.ClassifyStatsOrCompleted(key)
	if class == checkcore.StatsOrCompletedNone {
		return nil
	}
	if shardID == shardmap.MetaID {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x is on %q (%s)", kind.Name(), key, shardID, where)}
	}
	switch class {
	case checkcore.StatsOrCompletedStatement:
		return checkStatementStatsKey(shardID, key, value, hasValue, where)
	case checkcore.StatsOrCompletedTenant:
		return checkTenantStatsKey(sm, shardID, key, value, hasValue, where)
	case checkcore.StatsOrCompletedEvent:
		return checkCompletedEventKey(sm, shardID, key, value, hasValue, where)
	case checkcore.StatsOrCompletedNone:
		return nil
	}
	return nil
}

func checkStatementStatsKey(shardID ids.ShardID, key, value []byte, hasValue bool, where string) []history.Violation {
	if err := keyspace.DecodeStatementStatsMinVisiblePeriodKey(key); err == nil {
		if hasValue {
			if _, verr := keyspace.DecodeStatsPeriodValue(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "statement_stats cutoff key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, err := keyspace.DecodeStatementStatsKey(key); err != nil {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has malformed statement_stats key %x: %v", shardID, where, key, err)}
	}
	if hasValue {
		if _, err := keyspace.DecodeStatementStatsValue(value); err != nil {
			return []history.Violation{ShardViolation("SH-1", "statement_stats key %x on shard %q (%s) has invalid value: %v", key, shardID, where, err)}
		}
	}
	return nil
}

func checkTenantStatsKey(sm shardmap.Map, shardID ids.ShardID, key, value []byte, hasValue bool, where string) []history.Violation {
	if err := keyspace.DecodeTenantStatsMinVisiblePeriodKey(key); err == nil {
		if hasValue {
			if _, verr := keyspace.DecodeStatsPeriodValue(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "tenant_stats cutoff key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	row, err := keyspace.DecodeTenantStatsRowKey(key)
	if err != nil {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has malformed tenant_stats key %x: %v", shardID, where, key, err)}
	}
	switch r := row.(type) {
	case keyspace.TenantStatsTenantlessRow:
		if shardID != shardmap.GlobalID {
			return []history.Violation{ShardViolation("SH-1", "tenantless tenant_stats key %x is on shard %q (%s), want %q", key, shardID, where, shardmap.GlobalID)}
		}
	case keyspace.TenantStatsOtherRow:
		// Allowed on any non-Meta shard.
	case keyspace.TenantStatsTenantRow:
		tenantID, hasTenant := r.Tenant.ID()
		if !hasTenant {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats tenant row key %x on shard %q (%s) has no tenant", key, shardID, where)}
		}
		if want := sm.ShardForTenant(r.Tenant.TypeID(), tenantID); shardID != want {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(true, tenantID), shardID, where, want)}
		}
	}
	if hasValue {
		if _, err := keyspace.DecodeTenantStatsValue(value); err != nil {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats key %x on shard %q (%s) has invalid value: %v", key, shardID, where, err)}
		}
	}
	return nil
}

func checkCompletedEventKey(sm shardmap.Map, shardID ids.ShardID, key, value []byte, hasValue bool, where string) []history.Violation {
	if _, err := consumerkey.DecodeCompletedShardCountsKey(key); err == nil {
		if hasValue {
			if _, verr := consumerkey.DecodeCompletedCounts(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event shard counts key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(key); err == nil {
		if hasValue && len(value) != 0 {
			return []history.Violation{ShardViolation("SH-1", "completed_event bucket age key %x on shard %q (%s) has %d value bytes, want 0", key, shardID, where, len(value))}
		}
		return nil
	}
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(key); err == nil {
		if hasValue {
			if _, verr := consumerkey.DecodeCompletedBucketOldestAt(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event bucket lookup key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, err := consumerkey.DecodeCompletedCountsKey(key); err == nil {
		if v := checkCompletedTenantShard(sm, shardID, key, tn, where); v != nil {
			return v
		}
		if hasValue {
			if _, verr := consumerkey.DecodeCompletedCounts(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event counts key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
		if v := checkCompletedTenantShard(sm, shardID, key, tn, where); v != nil {
			return v
		}
		if hasValue {
			if _, verr := consumerkey.DecodeCompletedRecord(value); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event record key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, _, _, err := consumerkey.DecodeCompletedByTimeKey(key); err == nil {
		if v := checkCompletedTenantShard(sm, shardID, key, tn, where); v != nil {
			return v
		}
		if hasValue && len(value) != 0 {
			return []history.Violation{ShardViolation("SH-1", "completed_event time index key %x on shard %q (%s) has %d value bytes, want 0", key, shardID, where, len(value))}
		}
		return nil
	}
	return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has malformed completed_event key %x", shardID, where, key)}
}

func checkCompletedTenantShard(sm shardmap.Map, shardID ids.ShardID, key []byte, tn keyspace.Tenant, where string) []history.Violation {
	want := shardmap.GlobalID
	tenantID, hasTenant := tn.ID()
	if hasTenant {
		want = sm.ShardForTenant(tn.TypeID(), tenantID)
	}
	if shardID != want {
		return []history.Violation{ShardViolation("SH-1", "completed_event key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want)}
	}
	return nil
}

func allDroppedCompletedRanges(muts []logentry.Mutation, dropped []catalog.ObjectID) bool {
	if len(dropped) == 0 {
		return false
	}
	for _, m := range muts {
		r, ok := m.(logentry.TableDeleteRange)
		if !ok {
			return false
		}
		matched := false
		for _, id := range dropped {
			sp := consumerkey.CompletedEventGroupSpan(id)
			if bytes.Equal(r.Lower, sp.Start) && bytes.Equal(r.Upper, sp.End) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}
