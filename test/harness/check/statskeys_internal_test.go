package check

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
		LeaderTime: ids.StampOf(time.Unix(1, 0)),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry(%d): %v", lsn, err)
	}
	return history.Commit{LSN: lsn, Data: raw}
}

func TestTxModelClassifiesStatsAndCrossKindRanges(t *testing.T) {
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
	crossStatsRange := logentry.TableDeleteRange{Lower: keys.StatementStats.Tag(), Upper: keys.Name.Tag()}
	pureStatsRange := logentry.TableDeleteRange{Lower: keys.TenantStats.Tag(), Upper: keys.TenantStats.End()}

	entry := logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1, 0)),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: stmtKey, Value: []byte("v1")},
			logentry.TableDelete{Key: tenantKey},
			pureStatsRange,
			crossStatsRange,
		},
	}
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	ch, err := m.Decode(entry)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(ch.Stats) != 4 {
		t.Fatalf("len(ch.Stats) = %d, want 4", len(ch.Stats))
	}
	// Cross-kind ranges must remain in ch.Ranges so they are never swallowed.
	if len(ch.Ranges) != 1 {
		t.Fatalf("len(ch.Ranges) = %d, want 1 (cross-kind range)", len(ch.Ranges))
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
	// ch.Stats as TX-2.
	batchCh := txmodel.NewEntryChanges()
	batchCh.Stats = []logentry.Mutation{
		logentry.TablePut{Key: stmtKey, Value: []byte("v")},
		logentry.TableDelete{Key: tenantKey},
		pureStatsRange,
	}
	var got []string
	txmodel.CheckRowWrites(&txmodel.BatchRun{}, batchCh, func(inv, format string, _ ...any) {
		got = append(got, inv+":"+format)
	})
	if len(got) != 3 {
		t.Fatalf("CheckRowWrites reported %d violations (%v), want 3 TX-2 violations", len(got), got)
	}
	for _, msg := range got {
		if !strings.HasPrefix(msg, "TX-2:") {
			t.Errorf("unexpected invariant %q, want TX-2", msg)
		}
	}

	// Cross-kind range present in ch.Stats and ch.Ranges reports one
	// unexpected-range TX-2 violation rather than duplicates.
	dedupCh := txmodel.NewEntryChanges()
	dedupCh.Stats = []logentry.Mutation{crossStatsRange}
	dedupCh.Ranges = []logentry.TableDeleteRange{crossStatsRange}
	var dedup []string
	txmodel.CheckRowWrites(&txmodel.BatchRun{}, dedupCh, func(inv, format string, _ ...any) {
		dedup = append(dedup, inv+":"+format)
	})
	if len(dedup) != 1 || !strings.HasPrefix(dedup[0], "TX-2:") {
		t.Fatalf("cross-kind range reported %v, want 1 TX-2 violation", dedup)
	}
}

func TestTxCheckStatsMarkerlessRules(t *testing.T) {
	p := statsTestPeriod()
	stmtKey, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{PeriodStart: p, Row: keyspace.StatementStatsOther{}, GRPCCode: 0})
	if err != nil {
		t.Fatal(err)
	}
	stmtVal, err := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{ExecutionCount: 1})
	if err != nil {
		t.Fatal(err)
	}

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
}

func TestMergeShardLayersAndPlacementForStatsKeys(t *testing.T) {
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

	// MergeShardLayers excludes valid shard-local keys from SH-1 duplicate checks.
	shardLocal := map[string]string{
		string(stmtKey):    string(stmtVal),
		string(stmtCutoff): string(periodVal),
		string(tsCutoff):   string(periodVal),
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

	// MergeShardLayers MUST still detect SH-1 duplicates for tenantless 0x25 and
	// per-tenant 0x25 keys.
	for _, tc := range []struct {
		name string
		key  []byte
		val  []byte
	}{
		{"tenant_stats_tenantless", tsTenantlessKey, tsVal},
		{"tenant_stats_per_tenant", tsTenantKey, tsVal},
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
	if vs := CheckShardPlacement(honest, nil); len(vs) != 0 {
		t.Fatalf("honest CheckShardPlacement reported %v, want none", vs)
	}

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
		{"0x07_delete_valid", logentry.TableDelete{Key: stmtKey}, 0},
		{"0x25_delete_valid", logentry.TableDelete{Key: tsTenantKey}, 0},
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

	// Verify state.go decodeState excludes 0x07 and 0x25 from s.other.
	model := history.Model{
		Tables: map[string]string{
			string(stmtKey):     string(stmtVal),
			string(tsTenantKey): string(tsVal),
		},
	}
	if !checkcore.IsStatsKey(stmtKey) || !checkcore.IsStatsKey(tsTenantKey) {
		t.Fatal("checkcore classifiers returned false for valid stats keys")
	}
	ds, vs := decodeState(model, sqlmodel.DefaultTenantLayout())
	if len(vs) != 0 {
		t.Fatalf("decodeState reported %v, want none", vs)
	}
	if len(ds.other) != 0 {
		t.Fatalf("decodeState placed stats keys in s.other: %v", ds.other)
	}
	if keyspace.StatementStatsMaxStatementBytes != syntax.MaxNormalizedSQLBytes {
		t.Fatalf("StatementStatsMaxStatementBytes = %d, want syntax.MaxNormalizedSQLBytes (%d)", keyspace.StatementStatsMaxStatementBytes, syntax.MaxNormalizedSQLBytes)
	}
}
