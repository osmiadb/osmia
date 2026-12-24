package check

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func statsTestPeriod() ids.StatsPeriodStart {
	return ids.StatsPeriodStart(ids.StatsPeriodMicros * 100)
}

func mustEncodeEntry(t *testing.T, lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	raw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        lsn,
		LeaderTime: time.Unix(1, 0),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry(%d): %v", lsn, err)
	}
	return history.Commit{LSN: lsn, Data: raw}
}

func TestTxModelClassifiesStatsCompletedAndCrossKindRanges(t *testing.T) {
	p := statsTestPeriod()
	stmtKey, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
		PeriodStart: p,
		Row:         keyspace.StatementStatsOther{},
		GRPCCode:    0,
	})
	if err != nil {
		t.Fatal(err)
	}
	tenantKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: p})
	if err != nil {
		t.Fatal(err)
	}
	completedKey := consumerkey.CompletedShardCountsKey(7)
	crossStatsRange := logentry.TableDeleteRange{Lower: keys.StatementStats.Tag(), Upper: keys.Name.Tag()}
	crossTenantCompletedRange := logentry.TableDeleteRange{Lower: keys.TenantStats.Tag(), Upper: []byte{keys.CompletedEvent.Tag()[0] + 1}}
	pureStatsRange := logentry.TableDeleteRange{Lower: keys.TenantStats.Tag(), Upper: keys.TenantStats.End()}
	pureCompletedRange := logentry.TableDeleteRange{Lower: keys.CompletedEvent.Tag(), Upper: keys.CompletedEvent.End()}

	entry := logentry.Entry{
		LSN:        1,
		LeaderTime: time.Unix(1, 0),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: stmtKey, Value: []byte("v1")},
			logentry.TableDelete{Key: tenantKey},
			logentry.TablePut{Key: completedKey, Value: []byte("v2")},
			pureStatsRange,
			pureCompletedRange,
			crossStatsRange,
			crossTenantCompletedRange,
		},
	}
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	ch, err := m.Decode(entry)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(ch.Stats) != 5 {
		t.Fatalf("len(ch.Stats) = %d, want 5", len(ch.Stats))
	}
	if len(ch.Completed) != 3 {
		t.Fatalf("len(ch.Completed) = %d, want 3", len(ch.Completed))
	}
	// Cross-kind ranges must remain in ch.Ranges so they are never swallowed.
	if len(ch.Ranges) != 2 {
		t.Fatalf("len(ch.Ranges) = %d, want 2 (cross-kind ranges)", len(ch.Ranges))
	}
	if ch.NoDataOrCatalogEffects() {
		t.Fatal("NoDataOrCatalogEffects() = true, want false")
	}
	if !ch.HasNonStatsEffects() {
		t.Fatal("HasNonStatsEffects() = false, want true")
	}

	// Verify pure stats changes report HasNonStatsEffects() == false.
	pure := txmodel.NewEntryChanges()
	pure.Stats = append(pure.Stats, logentry.TablePut{Key: stmtKey, Value: []byte("v1")})
	if pure.HasNonStatsEffects() {
		t.Fatal("pure stats HasNonStatsEffects() = true, want false")
	}
	if pure.NoDataOrCatalogEffects() {
		t.Fatal("pure stats NoDataOrCatalogEffects() = true, want false")
	}
	pure.Records["idem"] = []byte("x")
	if !pure.HasNonStatsEffects() {
		t.Fatal("stats + idempotency record HasNonStatsEffects() = false, want true")
	}

	// Verify CheckRowWrites rejects puts/deletes and unauthorized ranges in
	// ch.Stats and ch.Completed as TX-2.
	batchCh := txmodel.NewEntryChanges()
	batchCh.Stats = []logentry.Mutation{
		logentry.TablePut{Key: stmtKey, Value: []byte("v")},
		logentry.TableDelete{Key: tenantKey},
		pureStatsRange,
	}
	batchCh.Completed = []logentry.Mutation{
		logentry.TablePut{Key: completedKey, Value: []byte("v")},
		pureCompletedRange,
	}
	var got []string
	txmodel.CheckRowWrites(&txmodel.BatchRun{}, batchCh, func(inv, format string, _ ...any) {
		got = append(got, inv+":"+format)
	})
	if len(got) != 5 {
		t.Fatalf("CheckRowWrites reported %d violations (%v), want 5 TX-2 violations", len(got), got)
	}
	for _, msg := range got {
		if !strings.HasPrefix(msg, "TX-2:") {
			t.Errorf("unexpected invariant %q, want TX-2", msg)
		}
	}

	// Cross-kind range present in ch.Stats, ch.Completed, and ch.Ranges reports
	// one unexpected-range TX-2 violation rather than duplicates.
	dedupCh := txmodel.NewEntryChanges()
	dedupCh.Stats = []logentry.Mutation{crossTenantCompletedRange}
	dedupCh.Completed = []logentry.Mutation{crossTenantCompletedRange}
	dedupCh.Ranges = []logentry.TableDeleteRange{crossTenantCompletedRange}
	var dedup []string
	txmodel.CheckRowWrites(&txmodel.BatchRun{}, dedupCh, func(inv, format string, _ ...any) {
		dedup = append(dedup, inv+":"+format)
	})
	if len(dedup) != 1 || !strings.HasPrefix(dedup[0], "TX-2:") {
		t.Fatalf("cross-kind range reported %v, want 1 TX-2 violation", dedup)
	}
}

func TestTxCheckStatsAndCompletedMarkerlessRules(t *testing.T) {
	p := statsTestPeriod()
	stmtKey, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{PeriodStart: p, Row: keyspace.StatementStatsOther{}, GRPCCode: 0})
	if err != nil {
		t.Fatal(err)
	}
	stmtVal, err := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{ExecutionCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	completedKey := consumerkey.CompletedShardCountsKey(42)
	completedVal, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{})
	if err != nil {
		t.Fatal(err)
	}
	descKey := catalog.DescriptorKey(42)
	dropSpan := consumerkey.CompletedEventGroupSpan(42)

	t.Run("pure markerless stats flush allowed", func(t *testing.T) {
		vs, err := CheckTransactions(nil, []history.Commit{
			mustEncodeEntry(t, 1, logentry.TablePut{Key: stmtKey, Value: stmtVal}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(vs) != 0 {
			t.Fatalf("pure markerless stats flush reported %v, want none", vs)
		}
	})

	t.Run("mixed markerless stats and user table rejected as TX-2", func(t *testing.T) {
		mixed := mustEncodeEntry(t, 1,
			logentry.TablePut{Key: stmtKey, Value: stmtVal},
			logentry.TablePut{Key: keys.ClusterState.Tag(), Value: []byte("x")},
		)
		vs, err := CheckTransactions(nil, []history.Commit{mixed})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-2" && strings.Contains(v.Message, "mixes")
		}) {
			t.Fatalf("mixed markerless stats flush reported %v, want TX-2 mixed violation", vs)
		}
	})

	t.Run("markerless stray completed_event rejected as TX-2", func(t *testing.T) {
		stray := mustEncodeEntry(t, 1, logentry.TablePut{Key: completedKey, Value: completedVal})
		vs, err := CheckTransactions(nil, []history.Commit{stray})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-2" && strings.Contains(v.Message, "completed_event")
		}) {
			t.Fatalf("stray completed_event reported %v, want TX-2 completed_event violation", vs)
		}
	})

	t.Run("markerless completed_event drop range matching dropped object allowed", func(t *testing.T) {
		dropEntry := mustEncodeEntry(t, 1,
			logentry.TableDelete{Key: descKey},
			logentry.TableDeleteRange{Lower: dropSpan.Start, Upper: dropSpan.End},
		)
		vs, err := CheckTransactions(nil, []history.Commit{dropEntry})
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(vs, func(v history.Violation) bool {
			return strings.Contains(v.Message, "completed_event")
		}) {
			t.Fatalf("drop completed_event range reported %v, want no completed_event violation", vs)
		}
	})

	t.Run("markerless completed_event range without matching drop rejected as TX-2", func(t *testing.T) {
		otherSpan := consumerkey.CompletedEventGroupSpan(99)
		badDrop := mustEncodeEntry(t, 1,
			logentry.TableDelete{Key: descKey},
			logentry.TableDeleteRange{Lower: otherSpan.Start, Upper: otherSpan.End},
		)
		vs, err := CheckTransactions(nil, []history.Commit{badDrop})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-2" && strings.Contains(v.Message, "completed_event")
		}) {
			t.Fatalf("mismatched completed_event drop range reported %v, want TX-2 completed_event violation", vs)
		}
	})
}

func TestMergeShardLayersAndPlacementForStatsAndCompletedKeys(t *testing.T) {
	sm := shardmap.Default()
	smBytes, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	const tnID = "tenant-a"
	right := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tnID)
	wrong := shardmap.GlobalID
	if wrong == right {
		wrong = shardmap.DataShardID(1)
	}
	tn := keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tnID)
	noTn := keyspace.NoTenant()
	p := statsTestPeriod()
	periodVal, err := keyspace.EncodeStatsPeriodValue(p)
	if err != nil {
		t.Fatal(err)
	}
	stmtKey, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{PeriodStart: p, Row: keyspace.StatementStatsOther{}, GRPCCode: 0})
	if err != nil {
		t.Fatal(err)
	}
	stmtVal, err := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{ExecutionCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	stmtCutoff := keyspace.StatementStatsMinVisiblePeriodKey()
	tsTenantKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: p})
	if err != nil {
		t.Fatal(err)
	}
	tsTenantlessKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: p})
	if err != nil {
		t.Fatal(err)
	}
	tsOtherKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: p})
	if err != nil {
		t.Fatal(err)
	}
	tsCutoff := keyspace.TenantStatsMinVisiblePeriodKey()
	tsVal := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})

	var eventID [16]byte
	eventID[0] = 7
	ceShardCounts := consumerkey.CompletedShardCountsKey(5)
	ceBucketAge, err := consumerkey.CompletedBucketAgeKey(5, ids.EpochMicros(100), 3)
	if err != nil {
		t.Fatal(err)
	}
	ceBucketByID, err := consumerkey.CompletedBucketByIDKey(5, 3)
	if err != nil {
		t.Fatal(err)
	}
	ceCountsTn, err := consumerkey.CompletedCountsKey(5, tn)
	if err != nil {
		t.Fatal(err)
	}
	ceRecordTn, err := consumerkey.CompletedRecordKey(5, tn, eventID)
	if err != nil {
		t.Fatal(err)
	}
	ceTimeTn, err := consumerkey.CompletedByTimeKey(5, tn, ids.EpochMicros(100), eventID)
	if err != nil {
		t.Fatal(err)
	}
	ceCountsNoTn, err := consumerkey.CompletedCountsKey(5, noTn)
	if err != nil {
		t.Fatal(err)
	}
	ceRecordNoTn, err := consumerkey.CompletedRecordKey(5, noTn, eventID)
	if err != nil {
		t.Fatal(err)
	}
	ceTimeNoTn, err := consumerkey.CompletedByTimeKey(5, noTn, ids.EpochMicros(100), eventID)
	if err != nil {
		t.Fatal(err)
	}
	ceCountsVal, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
		Count:             1,
		SizeBytes:         40,
		OldestCompletedAt: opt.Some(ids.EpochMicros(100)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ceBucketVal := consumerkey.EncodeCompletedBucketOldestAt(ids.EpochMicros(100))
	ceRecordVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{
		Seq:         1,
		CompletedAt: ids.EpochMicros(100),
		Outcome:     consumerkey.CompletedOutcomeAck,
	})
	if err != nil {
		t.Fatal(err)
	}

	// MergeShardLayers excludes valid shard-local keys from SH-1 duplicate checks.
	shardLocal := map[string]string{
		string(stmtKey):       string(stmtVal),
		string(stmtCutoff):    string(periodVal),
		string(tsCutoff):      string(periodVal),
		string(ceShardCounts): string(ceCountsVal),
		string(ceBucketAge):   "",
		string(ceBucketByID):  string(ceBucketVal),
	}
	layers := func() map[ids.ShardID]history.Model {
		return map[ids.ShardID]history.Model{
			shardmap.MetaID:         {Tables: map[string]string{string(keyspace.ShardMapKey()): string(smBytes)}},
			shardmap.GlobalID:       {Tables: map[string]string{}},
			shardmap.DataShardID(1): {Tables: map[string]string{}},
			shardmap.DataShardID(2): {Tables: map[string]string{}},
			right:                   {Tables: map[string]string{}},
			wrong:                   {Tables: map[string]string{}},
		}
	}
	mergedLocal := layers()
	for k, v := range shardLocal {
		mergedLocal[shardmap.GlobalID].Tables[k] = v
		mergedLocal[shardmap.DataShardID(1)].Tables[k] = v
	}
	mergedLocal[shardmap.DataShardID(1)].Tables[string(tsOtherKey)] = string(tsVal)
	mergedLocal[shardmap.DataShardID(2)].Tables[string(tsOtherKey)] = string(tsVal)
	if _, vs := MergeShardLayers(mergedLocal); len(vs) != 0 {
		t.Fatalf("MergeShardLayers with shard-local keys on two shards reported %v, want none", vs)
	}

	// MergeShardLayers MUST still detect SH-1 duplicates for tenantless 0x25,
	// per-tenant 0x25/0x26 keys, and global-object 0x26 NoTenant 0x01/0x02/0x03 keys.
	for _, tc := range []struct {
		name string
		key  []byte
		val  []byte
	}{
		{"tenant_stats_tenantless", tsTenantlessKey, tsVal},
		{"tenant_stats_per_tenant", tsTenantKey, tsVal},
		{"completed_counts_tenant", ceCountsTn, ceCountsVal},
		{"completed_record_tenant", ceRecordTn, ceRecordVal},
		{"completed_time_tenant", ceTimeTn, nil},
		{"completed_counts_global", ceCountsNoTn, ceCountsVal},
		{"completed_record_global", ceRecordNoTn, ceRecordVal},
		{"completed_time_global", ceTimeNoTn, nil},
	} {
		t.Run("dup/"+tc.name, func(t *testing.T) {
			l := layers()
			l[shardmap.GlobalID].Tables[string(tc.key)] = string(tc.val)
			l[shardmap.DataShardID(1)].Tables[string(tc.key)] = string(tc.val)
			_, vs := MergeShardLayers(l)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" || !strings.Contains(vs[0].Message, "appears on both") {
				t.Fatalf("MergeShardLayers dup %s reported %v, want 1 SH-1 duplicate violation", tc.name, vs)
			}
		})
	}

	// Honest placement passes CheckShardPlacement (including valid 0x07 on MetaID).
	honest := layers()
	honest[shardmap.MetaID].Tables[string(stmtKey)] = string(stmtVal)
	honest[shardmap.MetaID].Tables[string(stmtCutoff)] = string(periodVal)
	honest[right].Tables[string(stmtKey)] = string(stmtVal)
	honest[right].Tables[string(stmtCutoff)] = string(periodVal)
	honest[right].Tables[string(tsTenantKey)] = string(tsVal)
	honest[right].Tables[string(tsOtherKey)] = string(tsVal)
	honest[right].Tables[string(tsCutoff)] = string(periodVal)
	honest[shardmap.GlobalID].Tables[string(tsTenantlessKey)] = string(tsVal)
	honest[right].Tables[string(ceShardCounts)] = string(ceCountsVal)
	honest[right].Tables[string(ceBucketAge)] = ""
	honest[right].Tables[string(ceBucketByID)] = string(ceBucketVal)
	honest[right].Tables[string(ceCountsTn)] = string(ceCountsVal)
	honest[right].Tables[string(ceRecordTn)] = string(ceRecordVal)
	honest[right].Tables[string(ceTimeTn)] = ""
	honest[shardmap.GlobalID].Tables[string(ceCountsNoTn)] = string(ceCountsVal)
	honest[shardmap.GlobalID].Tables[string(ceRecordNoTn)] = string(ceRecordVal)
	honest[shardmap.GlobalID].Tables[string(ceTimeNoTn)] = ""
	if vs := CheckShardPlacement(honest, nil); len(vs) != 0 {
		t.Fatalf("honest CheckShardPlacement reported %v, want none", vs)
	}

	// Corrupt tenant_id stuffed into a 0x26 0x10 key must be rejected by SH-1.
	tnPrefix, err := consumerkey.CompletedEventPrefix(5, tn)
	if err != nil {
		t.Fatal(err)
	}
	tenantBucketAge := append(append([]byte{}, tnPrefix...), 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1)

	for _, tc := range []struct {
		name  string
		shard ids.ShardID
		key   []byte
		val   string
	}{
		{"0x07_bad_key_on_meta", shardmap.MetaID, []byte{keys.StatementStats.Tag()[0], 0x01}, string(stmtVal)},
		{"0x07_bad_value_on_meta", shardmap.MetaID, stmtKey, "bad"},
		{"0x07_bad_key", right, []byte{keys.StatementStats.Tag()[0], 0x01}, string(stmtVal)},
		{"0x07_bad_value", right, stmtKey, "bad"},
		{"0x07_bad_cutoff_value", right, stmtCutoff, "bad"},
		{"0x25_on_meta", shardmap.MetaID, tsTenantlessKey, string(tsVal)},
		{"0x25_tenantless_on_non_global", shardmap.DataShardID(1), tsTenantlessKey, string(tsVal)},
		{"0x25_other_on_meta", shardmap.MetaID, tsOtherKey, string(tsVal)},
		{"0x25_other_on_global", shardmap.GlobalID, tsOtherKey, string(tsVal)},
		{"0x25_cutoff_bad_value", right, tsCutoff, "bad"},
		{"0x25_tenant_wrong_shard", wrong, tsTenantKey, string(tsVal)},
		{"0x25_bad_value", right, tsTenantKey, "bad"},
		{"0x26_shard_counts_on_meta", shardmap.MetaID, ceShardCounts, string(ceCountsVal)},
		{"0x26_shard_counts_bad_value", right, ceShardCounts, "bad"},
		{"0x26_bucket_age_non_empty_value", right, ceBucketAge, "x"},
		{"0x26_bucket_age_with_tenant", right, tenantBucketAge, ""},
		{"0x26_bucket_lookup_bad_value", right, ceBucketByID, "bad"},
		{"0x26_counts_tenant_wrong_shard", wrong, ceCountsTn, string(ceCountsVal)},
		{"0x26_record_tenant_wrong_shard", wrong, ceRecordTn, string(ceRecordVal)},
		{"0x26_time_tenant_non_empty_value", right, ceTimeTn, "x"},
		{"0x26_counts_global_on_non_global", shardmap.DataShardID(1), ceCountsNoTn, string(ceCountsVal)},
	} {
		t.Run("place/"+tc.name, func(t *testing.T) {
			l := layers()
			l[tc.shard].Tables[string(tc.key)] = tc.val
			vs := CheckShardPlacement(l, nil)
			if len(vs) != 1 || vs[0].Invariant != "SH-1" {
				t.Fatalf("CheckShardPlacement(%s) reported %v, want 1 SH-1 violation", tc.name, vs)
			}
		})
	}

	// WAL commits validate TablePut values and skip value decoding on TableDelete.
	for _, tc := range []struct {
		name      string
		mut       logentry.Mutation
		wantCount int
	}{
		{"0x07_put_corrupt", logentry.TablePut{Key: stmtKey, Value: []byte("bad")}, 1},
		{"0x25_put_corrupt", logentry.TablePut{Key: tsTenantKey, Value: []byte("bad")}, 1},
		{"0x26_put_corrupt", logentry.TablePut{Key: ceRecordTn, Value: []byte("bad")}, 1},
		{"0x07_delete_valid", logentry.TableDelete{Key: stmtKey}, 0},
		{"0x25_delete_valid", logentry.TableDelete{Key: tsTenantKey}, 0},
		{"0x26_delete_valid", logentry.TableDelete{Key: ceRecordTn}, 0},
	} {
		t.Run("commit/"+tc.name, func(t *testing.T) {
			commits := map[ids.ShardID][]history.Commit{
				right: {mustEncodeEntry(t, 1, tc.mut)},
			}
			vs := CheckShardPlacement(layers(), commits)
			if len(vs) != tc.wantCount {
				t.Fatalf("CheckShardPlacement(commit %s) reported %v, want %d SH-1 violations", tc.name, vs, tc.wantCount)
			}
			if tc.wantCount == 1 && vs[0].Invariant != "SH-1" {
				t.Fatalf("CheckShardPlacement(commit %s) invariant = %q, want SH-1", tc.name, vs[0].Invariant)
			}
		})
	}

	// Verify state.go decodeState excludes 0x07, 0x25, and 0x26 from s.other.
	model := history.Model{
		Tables: map[string]string{
			string(stmtKey):       string(stmtVal),
			string(tsTenantKey):   string(tsVal),
			string(ceRecordNoTn):  string(ceRecordVal),
			string(ceShardCounts): string(ceCountsVal),
		},
	}
	if !checkcore.IsStatsKey(stmtKey) || !checkcore.IsStatsKey(tsTenantKey) || !checkcore.IsCompletedKey(ceRecordNoTn) {
		t.Fatal("checkcore classifiers returned false for valid stats/completed keys")
	}
	ds, vs := decodeState(model, sqlmodel.DefaultTenantLayout())
	if len(vs) != 0 {
		t.Fatalf("decodeState reported %v, want none", vs)
	}
	if len(ds.other) != 0 {
		t.Fatalf("decodeState placed stats/completed keys in s.other: %v", ds.other)
	}
	if keyspace.StatementStatsMaxStatementBytes != syntax.MaxNormalizedSQLBytes {
		t.Fatalf("StatementStatsMaxStatementBytes = %d, want syntax.MaxNormalizedSQLBytes (%d)", keyspace.StatementStatsMaxStatementBytes, syntax.MaxNormalizedSQLBytes)
	}
}
