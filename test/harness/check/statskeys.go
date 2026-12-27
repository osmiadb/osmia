package check

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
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

func isShardLocalCompletedEventKey(key []byte) bool {
	info, ok := checkcore.DecodeCompletedKey(key)
	if !ok {
		return false
	}
	switch info.Kind {
	case checkcore.CompletedKeyShardCounts, checkcore.CompletedKeyBucketAge, checkcore.CompletedKeyBucketByID:
		return true
	case checkcore.CompletedKeyCounts, checkcore.CompletedKeyRecord, checkcore.CompletedKeyByTime:
		return false
	default:
		return false
	}
}

type statsOrCompletedRule struct {
	shardLocal func(key []byte) bool
	check      func(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation
}

func statsRuleFor(kind keys.Kind) statsOrCompletedRule {
	var none statsOrCompletedRule
	// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
	return kind.Match(keys.Cases[statsOrCompletedRule]{
		TableRow:       none,
		IndexEntry:     none,
		UniqueEntry:    none,
		AutoIncrement:  none,
		IdempotencyKey: none,
		Job:            none,
		StatementStats: statsOrCompletedRule{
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
		TenantStats: statsOrCompletedRule{
			shardLocal: isShardLocalTenantStatsKey,
			check:      checkTenantStatsKey,
		},
		CompletedEvent: statsOrCompletedRule{
			shardLocal: isShardLocalCompletedEventKey,
			check:      checkCompletedEventKey,
		},
		JobProgress:   none,
		TenantJob:     none,
		TableJobLease: none,
		ActiveDmlJob:  none,
		JobData:       none,
		RowCell:       none,
	})
}

// isShardLocalStatsOrCompletedKey reports whether key is a valid shard-local
// statement_stats (0x07), tenant_stats (0x25 NoTenant 0x01/0x10), or
// completed_event (0x26 NoTenant 0x00/0x10/0x11) key that each shard holds
// under the same bytes and that MergeShardLayers excludes from cross-shard
// duplicate detection. Tenantless 0x25 (0x00), per-tenant 0x25/0x26 keys, and
// global-object 0x26 NoTenant 0x01/0x02/0x03 keys return false so SH-1
// duplicate detection runs on them.
func isShardLocalStatsOrCompletedKey(key []byte) bool {
	kind, ok := keys.KindOf(key)
	if !ok {
		return false
	}
	fn := statsRuleFor(kind).shardLocal
	return fn != nil && fn(key)
}

// checkStatsOrCompletedPlacement validates raw statement_stats (0x07),
// tenant_stats (0x25), and completed_event (0x26) keys and values on shardID
// before MergeShardLayers excludes shard-local keys. Statement stats are
// valid on Meta, Global, and Data Shards; tenant_stats and completed_event are
// forbidden on Meta.
func checkStatsOrCompletedPlacement(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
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

func checkCompletedEventKey(sm shardmap.Map, shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) []history.Violation {
	if shardID == shardmap.MetaID {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x is on %q (%s)", keys.CompletedEvent.Name(), key, shardID, where)}
	}
	if _, err := consumerkey.DecodeCompletedShardCountsKey(key); err == nil {
		if v, ok := value.Get(); ok {
			if _, verr := consumerkey.DecodeCompletedCounts(v); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event shard counts key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, _, _, err := consumerkey.DecodeCompletedBucketAgeKey(key); err == nil {
		if v, ok := value.Get(); ok && len(v) != 0 {
			return []history.Violation{ShardViolation("SH-1", "completed_event bucket age key %x on shard %q (%s) has %d value bytes, want 0", key, shardID, where, len(v))}
		}
		return nil
	}
	if _, _, err := consumerkey.DecodeCompletedBucketByIDKey(key); err == nil {
		if v, ok := value.Get(); ok {
			if _, verr := consumerkey.DecodeCompletedBucketOldestAt(v); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event bucket lookup key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, err := consumerkey.DecodeCompletedCountsKey(key); err == nil {
		if vs := checkCompletedTenantShard(sm, shardID, key, tn, where); vs != nil {
			return vs
		}
		if v, ok := value.Get(); ok {
			if _, verr := consumerkey.DecodeCompletedCounts(v); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event counts key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
		if vs := checkCompletedTenantShard(sm, shardID, key, tn, where); vs != nil {
			return vs
		}
		if v, ok := value.Get(); ok {
			if _, verr := consumerkey.DecodeCompletedRecord(v); verr != nil {
				return []history.Violation{ShardViolation("SH-1", "completed_event record key %x on shard %q (%s) has invalid value: %v", key, shardID, where, verr)}
			}
		}
		return nil
	}
	if _, tn, _, _, err := consumerkey.DecodeCompletedByTimeKey(key); err == nil {
		if vs := checkCompletedTenantShard(sm, shardID, key, tn, where); vs != nil {
			return vs
		}
		if v, ok := value.Get(); ok && len(v) != 0 {
			return []history.Violation{ShardViolation("SH-1", "completed_event time index key %x on shard %q (%s) has %d value bytes, want 0", key, shardID, where, len(v))}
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

func authorizedMarkerlessCompleted(ch *txmodel.EntryChanges) bool {
	if allDroppedCompletedRanges(ch.Completed, ch.DroppedObjects) {
		return true
	}
	if ch.HasNonConsumerUpkeepEffects() {
		return false
	}
	var objID ids.ObjectID
	haveObj := false
	hasRecordDelete := false
	hasRecordPut := false
	setObj := func(id ids.ObjectID) bool {
		if !haveObj {
			objID, haveObj = id, true
			return true
		}
		return id == objID
	}
	for _, m := range ch.Completed {
		var key []byte
		var isPut bool
		switch m := m.(type) {
		case logentry.TablePut:
			key, isPut = m.Key, true
		case logentry.TableDelete:
			key = m.Key
		default:
			return false
		}
		info, ok := checkcore.DecodeCompletedKey(key)
		if !ok || !setObj(info.ObjectID) {
			return false
		}
		if info.Kind == checkcore.CompletedKeyRecord || info.Kind == checkcore.CompletedKeyByTime {
			if isPut {
				hasRecordPut = true
			} else if info.Kind == checkcore.CompletedKeyRecord {
				hasRecordDelete = true
			}
		}
	}
	for _, m := range ch.CState {
		var key []byte
		switch m := m.(type) {
		case logentry.TablePut:
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		default:
			return false
		}
		cid, _, _, err := consumerkey.DecodeConsumerStatePrefix(key)
		if err != nil || !setObj(cid) {
			return false
		}
	}
	for _, m := range ch.SchedState {
		var key []byte
		switch m := m.(type) {
		case logentry.TablePut:
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		default:
			return false
		}
		sid, err := streamkey.DecodeScheduleStateKey(key)
		if err != nil || !setObj(sid) {
			return false
		}
	}
	// Without any consumer_state mutation, only age/size expiry can write 0x26
	// keys, and each expiry step deletes at least one 0x02 record without
	// writing new 0x02/0x03 records.
	if len(ch.CState) == 0 && (!hasRecordDelete || hasRecordPut) {
		return false
	}
	return haveObj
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
