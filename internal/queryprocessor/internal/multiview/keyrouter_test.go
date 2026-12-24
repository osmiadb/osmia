package multiview

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

type stubShard struct{ id ids.ShardID }

func (s stubShard) ID() ids.ShardID                                { return s.id }
func (stubShard) Storage() snapshots.Storage                       { return nil }
func (stubShard) Journal() snapshots.Journal                       { return nil }
func (stubShard) LeaderTime() time.Time                            { return time.Time{} }
func (stubShard) BeginInFlight(slotgate.Admission) (func(), error) { return func() {}, nil }
func (stubShard) Snapshots() (*snapshots.Registry, bool)           { return nil, false }
func (stubShard) WaitAllRefTickets(context.Context) error          { return nil }

type stubRouter struct {
	meta   Shard
	global Shard
	data   []Shard
	route  map[string]Shard
}

func (r stubRouter) Meta() Shard         { return r.meta }
func (r stubRouter) Global() Shard       { return r.global }
func (r stubRouter) DataShards() []Shard { return r.data }
func (r stubRouter) ShardForTenant(_ ids.TenantTypeID, tenantID string) (Shard, error) {
	sh, ok := r.route[tenantID]
	if !ok {
		return nil, errors.New("unknown tenant")
	}
	return sh, nil
}
func (stubRouter) MetaCatalogVersion(context.Context) (logentry.LSN, error)           { return 0, nil }
func (stubRouter) CatchUpCatalog(context.Context, logentry.LSN, ...ids.ShardID) error { return nil }

func TestColumnarKeysOfATenantRouteToItsShard(t *testing.T) {
	sh1, sh2 := stubShard{id: "shard_1"}, stubShard{id: "shard_2"}
	router := stubRouter{
		data:  []Shard{sh1, sh2},
		route: map[string]Shard{"a": sh1, "tn_0001": sh2, "tn_0042": sh1},
	}
	typeID := ids.TenantTypeID(7)
	byID := map[ids.ShardID]*shardSnap{
		sh1.id: {id: sh1.id, shard: sh1},
		sh2.id: {id: sh2.id, shard: sh2},
	}
	mv := &MultiView{router: router, byID: byID, tableType: map[catalog.ObjectID]ids.TenantTypeID{9: typeID}}
	for _, tn := range []string{"a", "tn_0001", "tn_0042"} {
		kt := keyspace.ForTenant(typeID, tn)
		sh, err := router.ShardForTenant(typeID, tn)
		if err != nil {
			t.Fatal(err)
		}
		w, _ := tablekey.ColumnarWatermarkKey(9, kt)
		m, _ := tablekey.ColumnarMarkKey(9, kt, 3)
		for _, key := range [][]byte{w, m} {
			if sn, err := mv.shardForKey(key); err != nil || sn != byID[sh.ID()] {
				t.Fatalf("the key %x of the tenant %s goes to %v (%v), want %s", key, tn, sn, err, sh.ID())
			}
		}
		ws, _ := tablekey.ColumnarWatermarkSpan(9, kt.Scope())
		ms, _ := tablekey.ColumnarMarkSpan(9, kt.Scope())
		for k, span := range map[keys.Kind]keyspace.Span{keys.ColumnarWatermark: ws, keys.ColumnarMark: ms} {
			if got, single := singleTenantRange(k, span.Start, span.End, typeID); !single || got != kt {
				t.Fatalf("the range of the %s keys of the tenant %s is in the tenant: %t", k.Name(), tn, single)
			}
		}
	}
}

func TestShardViewsReturnsNilUnlessCrossTenantWithMultipleShards(t *testing.T) {
	snaps := []*shardSnap{{id: "shard_1"}, {id: "shard_2"}}
	single := &MultiView{ctx: t.Context(), cross: true, dataShards: snaps[:1]}
	nonCross := &MultiView{ctx: t.Context(), cross: false, dataShards: snaps}
	if single.ShardViews() != nil {
		t.Fatal("single-shard CROSS TENANT MultiView must return nil ShardViews")
	}
	if nonCross.ShardViews() != nil {
		t.Fatal("non-CROSS TENANT MultiView must return nil ShardViews")
	}
}

func TestExpireClosesUnlockedShardAndRecordsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	sn := &shardSnap{id: "shard_1", view: closingView{}}
	mv := &MultiView{ctx: ctx, cancel: cancel, all: []*shardSnap{sn}}
	boom := errors.New("expired")
	mv.expire(boom)
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("after expire: ctx.Err() = %v, want context.Canceled", ctx.Err())
	}
	if !sn.closed || !errors.Is(sn.err, boom) {
		t.Fatalf("after expire: closed=%t err=%v, want true, %v", sn.closed, sn.err, boom)
	}
	if err := mv.checkExpired(); !errors.Is(err, boom) {
		t.Fatalf("checkExpired = %v, want %v", err, boom)
	}
}

func TestStatsAndCompletedKeyAndScanRouting(t *testing.T) {
	meta := stubShard{id: shardmap.MetaID}
	global := stubShard{id: shardmap.GlobalID}
	sh1 := stubShard{id: shardmap.DataShardID(1)}
	sh2 := stubShard{id: shardmap.DataShardID(2)}
	router := stubRouter{
		meta:   meta,
		global: global,
		data:   []Shard{sh1, sh2},
		route:  map[string]Shard{"t1": sh1, "t2": sh2},
	}
	metaSnap := &shardSnap{id: meta.id, shard: meta}
	globalSnap := &shardSnap{id: global.id, shard: global}
	sh1Snap := &shardSnap{id: sh1.id, shard: sh1}
	sh2Snap := &shardSnap{id: sh2.id, shard: sh2}
	mv := &MultiView{
		router:     router,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{sh1Snap, sh2Snap},
		byID: map[ids.ShardID]*shardSnap{
			meta.id:   metaSnap,
			global.id: globalSnap,
			sh1.id:    sh1Snap,
			sh2.id:    sh2Snap,
		},
	}
	const typeID ids.TenantTypeID = 7
	const objID ids.ObjectID = 42
	tn1 := keyspace.ForTenant(typeID, "t1")
	tn2 := keyspace.ForTenant(typeID, "t2")
	noTn := keyspace.NoTenant()
	period := ids.StatsPeriodStart(ids.StatsPeriodMicros * 100)
	evID := [16]byte{1, 2, 3}

	mustBytes := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustSpan := func(sp keyspace.Span, err error) keyspace.Span {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}

	stmtRow := mustBytes(keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
		PeriodStart: period,
		Row:         keyspace.StatementStatsOther{},
	}))
	stmtCutoff := keyspace.StatementStatsMinVisiblePeriodKey()
	tsTenant1 := mustBytes(keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn1, PeriodStart: period}))
	tsTenant2 := mustBytes(keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn2, PeriodStart: period}))
	tsTenantless := mustBytes(keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: period}))
	tsOther := mustBytes(keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: period}))
	tsCutoff := keyspace.TenantStatsMinVisiblePeriodKey()
	ceShardCounts := consumerkey.CompletedShardCountsKey(objID)
	ceBucketAge := mustBytes(consumerkey.CompletedBucketAgeKey(objID, 100, 3))
	ceBucketByID := mustBytes(consumerkey.CompletedBucketByIDKey(objID, 3))
	ceCountsNoTn := mustBytes(consumerkey.CompletedCountsKey(objID, noTn))
	ceRecordNoTn := mustBytes(consumerkey.CompletedRecordKey(objID, noTn, evID))
	ceTimeNoTn := mustBytes(consumerkey.CompletedByTimeKey(objID, noTn, 100, evID))
	ceCountsTn1 := mustBytes(consumerkey.CompletedCountsKey(objID, tn1))
	ceRecordTn1 := mustBytes(consumerkey.CompletedRecordKey(objID, tn1, evID))
	ceTimeTn2 := mustBytes(consumerkey.CompletedByTimeKey(objID, tn2, 100, evID))
	ceCorruptAge := append(mustBytes(consumerkey.CompletedEventPrefix(objID, noTn)), 0x10, 0x01)

	// Point reads on shard-local keys fail with the same contract as StreamMeta.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"0x07_row", stmtRow},
		{"0x07_cutoff", stmtCutoff},
		{"0x25_other", tsOther},
		{"0x25_cutoff", tsCutoff},
		{"0x26_shard_counts", ceShardCounts},
		{"0x26_bucket_age", ceBucketAge},
		{"0x26_bucket_by_id", ceBucketByID},
	} {
		if sn, err := mv.shardForKey(tc.key); err == nil || sn != nil || !strings.Contains(err.Error(), "belongs to each shard") {
			t.Errorf("shardForKey(%s) = (%v, %v), want shard-local error", tc.name, sn, err)
		}
	}
	// Malformed 0x25/0x26 point reads fail instead of defaulting to Global.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"0x25_malformed", []byte{keys.TenantStats.Tag()[0], 0x00, 0x00, 0x02}},
		{"0x26_corrupt_bucket_age", ceCorruptAge},
	} {
		if sn, err := mv.shardForKey(tc.key); err == nil || sn != nil {
			t.Errorf("shardForKey(%s) = (%v, %v), want error", tc.name, sn, err)
		}
	}

	// Point reads on single-owner keys route to Global or the tenant's Data Shard.
	for _, tc := range []struct {
		name string
		key  []byte
		want *shardSnap
	}{
		{"0x25_tenantless", tsTenantless, globalSnap},
		{"0x25_tenant1", tsTenant1, sh1Snap},
		{"0x25_tenant2", tsTenant2, sh2Snap},
		{"0x26_global_counts", ceCountsNoTn, globalSnap},
		{"0x26_global_record", ceRecordNoTn, globalSnap},
		{"0x26_global_time", ceTimeNoTn, globalSnap},
		{"0x26_tenant1_counts", ceCountsTn1, sh1Snap},
		{"0x26_tenant1_record", ceRecordTn1, sh1Snap},
		{"0x26_tenant2_time", ceTimeTn2, sh2Snap},
	} {
		if sn, err := mv.shardForKey(tc.key); err != nil || sn != tc.want {
			t.Errorf("shardForKey(%s) = (%v, %v), want %v", tc.name, sn, err, tc.want.id)
		}
	}

	// Range scans cover every owning shard.
	wantIDs := func(name string, got []*shardSnap, err error, want ...ids.ShardID) {
		t.Helper()
		if err != nil {
			t.Errorf("scanShards(%s): unexpected error %v", name, err)
			return
		}
		gotIDs := make([]ids.ShardID, len(got))
		for i, sn := range got {
			gotIDs[i] = sn.id
		}
		if !slices.Equal(gotIDs, want) {
			t.Errorf("scanShards(%s) = %v, want %v", name, gotIDs, want)
		}
	}
	stmtPeriod := mustSpan(keyspace.StatementStatsPeriodSpan(period))
	got, err := mv.scanShards(keyspace.StatementStatsSpan().Start, keyspace.StatementStatsSpan().End)
	wantIDs("0x07_full", got, err, meta.id, global.id, sh1.id, sh2.id)
	got, err = mv.scanShards(stmtPeriod.Start, stmtPeriod.End)
	wantIDs("0x07_period", got, err, meta.id, global.id, sh1.id, sh2.id)

	// Restricted ShardViews child keeps 0x07 scan scoped to mv.only.
	restricted := &MultiView{
		router:     router,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{sh1Snap},
		only:       sh1Snap,
		cross:      true,
		byID:       mv.byID,
	}
	got, err = restricted.scanShards(keyspace.StatementStatsSpan().Start, keyspace.StatementStatsSpan().End)
	wantIDs("0x07_restricted", got, err, sh1.id)

	// Per-shard scan with mv.only == nil fails closed when Meta, Global, or a Data Shard is missing.
	for _, tc := range []struct {
		name string
		view *MultiView
	}{
		{"0x07_missing_meta", &MultiView{router: router, global: globalSnap, dataShards: []*shardSnap{sh1Snap, sh2Snap}, byID: mv.byID}},
		{"0x07_missing_global", &MultiView{router: router, meta: metaSnap, dataShards: []*shardSnap{sh1Snap, sh2Snap}, byID: mv.byID}},
		{"0x07_missing_data", &MultiView{router: router, meta: metaSnap, global: globalSnap, dataShards: []*shardSnap{sh1Snap}, byID: mv.byID}},
		{"0x07_meta_only", &MultiView{router: router, meta: metaSnap, byID: map[ids.ShardID]*shardSnap{meta.id: metaSnap}}},
	} {
		if got, err := tc.view.scanShards(keyspace.StatementStatsSpan().Start, keyspace.StatementStatsSpan().End); err == nil {
			t.Errorf("scanShards(%s) = %v, want error for missing shard", tc.name, got)
		}
	}

	// Deduplicates when Meta and Global share one snapshot.
	singleMetaGlobal := &MultiView{
		router:     router,
		meta:       metaSnap,
		global:     metaSnap,
		dataShards: []*shardSnap{sh1Snap, sh2Snap},
		byID:       mv.byID,
	}
	got, err = singleMetaGlobal.scanShards(keyspace.StatementStatsSpan().Start, keyspace.StatementStatsSpan().End)
	wantIDs("0x07_meta_eq_global", got, err, meta.id, sh1.id, sh2.id)

	// Cross-tenant parent scan over TenantStats still includes Global for tenantless rows,
	// fails closed when Global is missing, and restricted ShardViews child never reads Global.
	crossParent := &MultiView{
		router:     router,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{sh1Snap, sh2Snap},
		cross:      true,
		byID:       mv.byID,
	}
	tsAll := mustSpan(keyspace.TenantStatsSpan(keyspace.AllTenants()))
	got, err = crossParent.scanShards(tsAll.Start, tsAll.End)
	wantIDs("0x25_cross_parent_includes_global", got, err, global.id, sh1.id, sh2.id)
	crossNoGlobal := &MultiView{
		router:     router,
		meta:       metaSnap,
		dataShards: []*shardSnap{sh1Snap, sh2Snap},
		cross:      true,
		byID:       mv.byID,
	}
	if got, err := crossNoGlobal.scanShards(tsAll.Start, tsAll.End); err == nil {
		t.Errorf("scanShards(0x25_cross_missing_global) = %v, want error for missing global shard", got)
	}
	got, err = restricted.scanShards(tsAll.Start, tsAll.End)
	wantIDs("0x25_cross_child_excludes_global", got, err, sh1.id)

	// TenantStats single-tenant, NoTenant, and full spans.
	tsSpan1 := mustSpan(keyspace.TenantStatsSpan(tn1.Scope()))
	got, err = mv.scanShards(tsSpan1.Start, tsSpan1.End)
	wantIDs("0x25_single_tenant1", got, err, sh1.id)
	got, err = restricted.scanShards(tsSpan1.Start, tsSpan1.End)
	wantIDs("0x25_single_tenant1_on_sh1", got, err, sh1.id)
	tsSpan2 := mustSpan(keyspace.TenantStatsSpan(tn2.Scope()))
	got, err = restricted.scanShards(tsSpan2.Start, tsSpan2.End)
	wantIDs("0x25_single_tenant2_on_sh1", got, err)
	tsNoTn := mustSpan(keyspace.TenantStatsSpan(noTn.Scope()))
	got, err = mv.scanShards(tsNoTn.Start, tsNoTn.End)
	wantIDs("0x25_notenant_covers_other_and_cutoff", got, err, global.id, sh1.id, sh2.id)
	got, err = mv.scanShards(tsAll.Start, tsAll.End)
	wantIDs("0x25_all", got, err, global.id, sh1.id, sh2.id)
	if _, single := singleTenantRange(keys.TenantStats, tsSpan1.Start, nil, 0); single {
		t.Error("singleTenantRange(0x25, upper=nil) = true, want false")
	}

	// CompletedEvent single-tenant, bounded NoTenant (0x01..0x03), shard-local, and ConsumerState separation.
	ceSpan1 := mustSpan(consumerkey.CompletedEventSpan(objID, tn1.Scope()))
	got, err = mv.scanShards(ceSpan1.Start, ceSpan1.End)
	wantIDs("0x26_single_tenant1", got, err, sh1.id)
	ceNoTnState := mustSpan(consumerkey.CompletedTenantStateSpan(objID, noTn))
	got, err = mv.scanShards(ceNoTnState.Start, ceNoTnState.End)
	wantIDs("0x26_notenant_state_01_03", got, err, global.id)
	ceNoTnRecords := mustSpan(consumerkey.CompletedRecordsSpan(objID, noTn))
	got, err = mv.scanShards(ceNoTnRecords.Start, ceNoTnRecords.End)
	wantIDs("0x26_notenant_records_02", got, err, global.id)
	ceNoTnTime := mustSpan(consumerkey.CompletedByTimeSpan(objID, noTn))
	got, err = mv.scanShards(ceNoTnTime.Start, ceNoTnTime.End)
	wantIDs("0x26_notenant_time_03", got, err, global.id)
	ceAgeSpan := consumerkey.CompletedBucketAgeSpan(objID)
	got, err = mv.scanShards(ceAgeSpan.Start, ceAgeSpan.End)
	wantIDs("0x26_bucket_age_10", got, err, global.id, sh1.id, sh2.id)
	ceByIDSpan := consumerkey.CompletedBucketByIDSpan(objID)
	got, err = mv.scanShards(ceByIDSpan.Start, ceByIDSpan.End)
	wantIDs("0x26_bucket_by_id_11", got, err, global.id, sh1.id, sh2.id)
	got, err = mv.scanShards(ceShardCounts, ceNoTnState.End)
	wantIDs("0x26_00_to_04", got, err, global.id, sh1.id, sh2.id)
	got, err = mv.scanShards(ceNoTnState.Start, ceAgeSpan.End)
	wantIDs("0x26_01_to_10", got, err, global.id, sh1.id, sh2.id)
	got, err = mv.scanShards(ceNoTnState.Start, nil)
	wantIDs("0x26_unbounded", got, err, global.id, sh1.id, sh2.id)
	csNoTnSpan := mustSpan(consumerkey.ConsumerTenantStateSpan(objID, noTn))
	if noTenantCompletedRange(csNoTnSpan.Start, csNoTnSpan.End) {
		t.Error("noTenantCompletedRange accepted ConsumerState span")
	}
	if noTenantConsumerRange(ceNoTnState.Start, ceNoTnState.End) {
		t.Error("noTenantConsumerRange accepted CompletedEvent span")
	}
	if noTenantCompletedRange(ceSpan1.Start, ceSpan1.End) {
		t.Error("noTenantCompletedRange accepted tenant-bearing span")
	}
	ceTn1State := mustSpan(consumerkey.CompletedTenantStateSpan(objID, tn1))
	if noTenantCompletedRange(ceTn1State.Start, ceTn1State.End) {
		t.Error("noTenantCompletedRange accepted tenant-bearing state span")
	}
}
