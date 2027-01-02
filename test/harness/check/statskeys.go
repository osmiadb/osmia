package check

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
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
	case keyspace.TenantStatsOtherRow:
		return true
	case keyspace.TenantStatsTenantlessRow, keyspace.TenantStatsTenantRow:
		return false
	}
	return false
}

type statsRule struct {
	shardLocal func(key []byte) bool
	check      func(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation
}

func statsRuleFor(kind keys.Kind) statsRule {
	var none statsRule
	// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
	return kind.Match(keys.Cases[statsRule]{
		TableRow:       none,
		IndexEntry:     none,
		UniqueEntry:    none,
		AutoIncrement:  none,
		IdempotencyKey: none,
		Job:            none,
		StatementStats: statsRule{
			shardLocal: isShardLocalStatementStatsKey,
			check:      checkStatementStatsKey,
		},
		Descriptor:        none,
		Name:              none,
		IdCounter:         none,
		ConsumerState:     none,
		Role:              none,
		Grant:             none,
		Token:             none,
		Issuer:            none,
		TokenHash:         none,
		ClusterState:      none,
		StreamEnd:         none,
		ColumnarPart:      none,
		ColumnarWatermark: none,
		ShardMap:          none,
		RowIdCounter:      none,
		RowIdMap:          none,
		ColumnarMark:      none,
		StreamEvent:       none,
		StreamMeta:        none,
		ScheduleState:     none,
		TenantFence:       none,
		OutboxMeta:        none,
		OutboxPayload:     none,
		InboxDedup:        none,
		RetiredDedup:      none,
		ControlState:      none,
		DatabaseId:        none,
		TenantStats: statsRule{
			shardLocal: isShardLocalTenantStatsKey,
			check:      checkTenantStatsKey,
		},
		JobProgress:     none,
		TenantJob:       none,
		TableJobLease:   none,
		ActiveDmlJob:    none,
		JobData:         none,
		RowCell:         none,
		StampSigningKey: none,
		EventEntry:      none,
		EventMeta:       none,
	})
}

// isShardLocalStatsKey reports whether key is a valid shard-local
// statement_stats (0x07) or tenant_stats (0x25 NoTenant 0x01/0x10) key that
// each shard holds under the same bytes and that MergeShardLayers excludes
// from cross-shard duplicate detection. Tenantless 0x25 (0x00) and per-tenant
// 0x25 keys return false so SH-1 duplicate detection runs on them.
func isShardLocalStatsKey(key []byte) bool {
	kind, ok := keys.KindOf(key)
	if !ok {
		return false
	}
	fn := statsRuleFor(kind).shardLocal
	return fn != nil && fn(key)
}

// checkStatsPlacement validates raw statement_stats (0x07) and tenant_stats
// (0x25) keys and values on shardID before MergeShardLayers excludes
// shard-local keys. Statement stats are valid on Meta, Global, and Data
// Shards; tenant_stats is forbidden on Meta.
func checkStatsPlacement(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
	kind, ok := keys.KindOf(key)
	if !ok {
		return nil
	}
	fn := statsRuleFor(kind).check
	if fn == nil {
		return nil
	}
	return fn(sm, shardID, key, value, where)
}

func checkStatementStatsKey(_ shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
	if err := keyspace.DecodeStatementStatsMinVisiblePeriodKey(key); err == nil {
		if v, ok := value.Get(); ok {
			if _, verr := keyspace.DecodeStatsPeriodValue(v); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "statement_stats cutoff key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, err := keyspace.DecodeStatementStatsKey(key); err != nil {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has malformed statement_stats key %x: %v", shardID, where, key, err)}
	}
	if v, ok := value.Get(); ok {
		if _, err := keyspace.DecodeStatementStatsValue(v); err != nil {
			return []history.Violation{ShardViolation("SH-1", "statement_stats key %x on shard %q (%s) has invalid value: %v", key, shardID, where, err)}
		}
	}
	return nil
}

func checkTenantStatsKey(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
	if shardID == shardmap.MetaID {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x is on %q (%s)", keys.TenantStats.Name(), key, shardID, where)}
	}
	if err := keyspace.DecodeTenantStatsMinVisiblePeriodKey(key); err == nil {
		if v, ok := value.Get(); ok {
			if _, verr := keyspace.DecodeStatsPeriodValue(v); verr != nil {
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
		if !shardmap.IsValidDataShardID(shardID) {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats other row key %x is on shard %q (%s), want a Data Shard", key, shardID, where)}
		}
	case keyspace.TenantStatsTenantRow:
		tenantID, hasTenant := r.Tenant.ID()
		if !hasTenant {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats tenant row key %x on shard %q (%s) has no tenant", key, shardID, where)}
		}
		if want := sm.ShardForTenant(r.Tenant.TypeID(), tenantID); shardID != want {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(true, tenantID), shardID, where, want)}
		}
	}
	if v, ok := value.Get(); ok {
		if _, err := keyspace.DecodeTenantStatsValue(v); err != nil {
			return []history.Violation{ShardViolation("SH-1", "tenant_stats key %x on shard %q (%s) has invalid value: %v", key, shardID, where, err)}
		}
	}
	return nil
}
