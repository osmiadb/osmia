package multiview

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type failingOpenStorage struct {
	snapshots.Storage
	appliedErr error
	viewErr    error
	waitCh     chan struct{}
	views      []*trackedCloseView
}

func (s *failingOpenStorage) Wait(logentry.LSN) <-chan struct{} {
	if s.waitCh != nil {
		return s.waitCh
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (s *failingOpenStorage) Applied() (logentry.LSN, error) {
	return 1, s.appliedErr
}

func (s *failingOpenStorage) View() (snapshots.View, error) {
	if s.viewErr != nil {
		return nil, s.viewErr
	}
	v := &trackedCloseView{}
	s.views = append(s.views, v)
	return v, nil
}

type trackedCloseView struct {
	snapshots.View
	closed bool
}

func (v *trackedCloseView) LSN() logentry.LSN            { return 1 }
func (v *trackedCloseView) CatalogVersion() logentry.LSN { return 1 }
func (v *trackedCloseView) Close() error                 { v.closed = true; return nil }

type openTestJournal struct{ err error }

func (j openTestJournal) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if j.err != nil {
		return 0, j.err
	}
	return 1, ctx.Err()
}

type openTestShard struct {
	id      ids.ShardID
	storage snapshots.Storage
	journal snapshots.Journal
}

func (s openTestShard) ID() ids.ShardID                         { return s.id }
func (s openTestShard) Storage() snapshots.Storage              { return s.storage }
func (s openTestShard) Journal() snapshots.Journal              { return s.journal }
func (s openTestShard) LeaderTime() time.Time                   { return time.Unix(10, 0) }
func (s openTestShard) BeginInFlight() (func(), error)          { return func() {}, nil }
func (s openTestShard) Snapshots() (*snapshots.Registry, bool)  { return nil, false }
func (s openTestShard) WaitAllRefTickets(context.Context) error { return nil }

func TestOpenShardsParallelFirstNonCancelErrorWins(t *testing.T) {
	// sh0 blocks in Wait(lsn) until shard 1 fails and cancels openCtx, so sh0
	// returns context.Canceled while the parent ctx is still live.
	sh0 := openTestShard{
		id:      "shard_0",
		storage: &failingOpenStorage{waitCh: make(chan struct{})},
		journal: openTestJournal{},
	}
	sh1 := openTestShard{
		id:      "shard_1",
		storage: &failingOpenStorage{viewErr: errors.New("storage stopped on shard 1")},
		journal: openTestJournal{},
	}
	snaps, err := openShardsParallel(t.Context(), []Shard{sh0, sh1}, "", 0)
	if snaps != nil {
		t.Fatalf("openShardsParallel returned snapshots on failure: %v", snaps)
	}
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("openShardsParallel = %v, want shard 1 non-cancellation error", err)
	}
	if !errors.Is(err, snapshots.StateStopped()) && err.Error() != snapshots.StateStopped().Error() {
		t.Fatalf("openShardsParallel = %v, want %v", err, snapshots.StateStopped())
	}
}

func TestMultiViewCloseReleasesRootAndShardRegistryEntries(t *testing.T) {
	t0 := time.Unix(10, 0)
	now := func() time.Time { return t0 }
	rootReg := snapshots.NewRegistry(now)
	subReg := snapshots.NewRegistry(now)
	rootEntry := rootReg.Track(1, t0, snapshots.HolderQuery, func(error) {})
	subEntry := subReg.Track(2, t0, snapshots.HolderQuery, func(error) {})
	v := &trackedCloseView{}
	ctx, cancel := context.WithCancel(t.Context())
	mv := &MultiView{
		ctx:          ctx,
		cancel:       cancel,
		snapshots:    rootReg,
		snapEntry:    rootEntry,
		shardEntries: []shardEntry{{snapshots: subReg, entry: subEntry}},
		all:          []*shardSnap{{id: "shard_1", view: v}},
	}
	if rootReg.Len() != 1 || subReg.Len() != 1 {
		t.Fatalf("before Close: root=%d sub=%d, want 1, 1", rootReg.Len(), subReg.Len())
	}
	if err := mv.Close(); err != nil {
		t.Fatalf("mv.Close = %v", err)
	}
	if rootReg.Len() != 0 || subReg.Len() != 0 {
		t.Fatalf("after Close: root=%d sub=%d, want 0, 0", rootReg.Len(), subReg.Len())
	}
	if !v.closed || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("after Close: viewClosed=%t ctxErr=%v, want true, Canceled", v.closed, ctx.Err())
	}
}

func TestTenantStatsViewNeedsGlobalAndDataShardsInCrossTenantMode(t *testing.T) {
	spec := catalog.SystemViewSpecOf(systemviews.TenantStats)
	if spec.Source != catalog.SourceDualPartition {
		t.Fatalf("TenantStats.Source = %v, want SourceDualPartition", spec.Source)
	}
	var needs shardNeeds
	if !viewNeeds(&plan.SystemView{View: systemviews.TenantStats, Mode: catalog.ModeCrossTenant}, &needs) {
		t.Fatal("viewNeeds(TenantStats, ModeCrossTenant) = false, want true")
	}
	if !needs.globalShard || !needs.dataShards {
		t.Fatalf("viewNeeds(TenantStats, ModeCrossTenant) = %+v, want globalShard=true and dataShards=true", needs)
	}
}

func TestSystemJobsViewNeedsAndLookupModes(t *testing.T) {
	// Verify viewNeeds does not open Tenant Shards in Mode 2.
	var m1, m2, m3 shardNeeds
	viewNeeds(&plan.SystemView{View: systemviews.Jobs, Mode: catalog.ModeTenant}, &m1)
	viewNeeds(&plan.SystemView{View: systemviews.Jobs, Mode: catalog.ModeNoTenant}, &m2)
	viewNeeds(&plan.SystemView{View: systemviews.Jobs, Mode: catalog.ModeCrossTenant}, &m3)
	if !m1.dataShards || m1.globalShard || m1.allShards {
		t.Fatalf("ModeTenant needs = %+v, want dataShards only", m1)
	}
	if !m2.globalShard || m2.dataShards || m2.allShards {
		t.Fatalf("ModeNoTenant needs = %+v, want globalShard only (0 tenant shards)", m2)
	}
	if !m3.globalShard || !m3.dataShards {
		t.Fatalf("ModeCrossTenant needs = %+v, want globalShard and dataShards", m3)
	}

	makeSnap := func(id ids.ShardID, val string) *shardSnap {
		return &shardSnap{
			id:   id,
			view: &jobScanView{id: id, val: val},
		}
	}
	meta := stubShard{id: "meta"}
	global := stubShard{id: "global"}
	sh1 := stubShard{id: "shard_1"}
	sh2 := stubShard{id: "shard_2"}
	metaSnap := makeSnap("meta", "m")
	globalSnap := makeSnap("global", "g")
	sh1Snap := makeSnap("shard_1", "1")
	sh2Snap := makeSnap("shard_2", "2")
	router := stubRouter{meta: meta, global: global, data: []Shard{sh1, sh2}}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	mv := &MultiView{
		ctx:        t.Context(),
		acct:       acct,
		router:     router,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{sh1Snap, sh2Snap},
		byID: map[ids.ShardID]*shardSnap{
			"meta":    metaSnap,
			"global":  globalSnap,
			"shard_1": sh1Snap,
			"shard_2": sh2Snap,
		},
	}

	collect := func(mode catalog.QueryMode) []ids.ShardID {
		t.Helper()
		var got []ids.ShardID
		if err := mv.SystemJobsLookup(mode, []byte{0x06}, []byte{0x07}, func(sid ids.ShardID, _, _ []byte) error {
			got = append(got, sid)
			return nil
		}); err != nil {
			t.Fatalf("SystemJobsLookup(%d): %v", mode, err)
		}
		return got
	}

	// Mode 2 must scan Meta and Global ONLY (zero Tenant Shard scans).
	if got := collect(catalog.ModeNoTenant); len(got) != 2 || got[0] != "meta" || got[1] != "global" {
		t.Fatalf("ModeNoTenant scanned %v, want [meta global]", got)
	}
	// Mode 3 must scan Meta, Global, and all Tenant Shards once each.
	if got := collect(catalog.ModeCrossTenant); len(got) != 4 || got[0] != "meta" || got[1] != "global" || got[2] != "shard_1" || got[3] != "shard_2" {
		t.Fatalf("ModeCrossTenant scanned %v, want [meta global shard_1 shard_2]", got)
	}
	// Mode 1 must scan only the single target Tenant Shard.
	mv1 := &MultiView{
		ctx:        t.Context(),
		acct:       acct,
		router:     router,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{sh1Snap},
		byID:       map[ids.ShardID]*shardSnap{"meta": metaSnap, "global": globalSnap, "shard_1": sh1Snap},
	}
	var got1 []ids.ShardID
	if err := mv1.SystemJobsLookup(catalog.ModeTenant, []byte{0x06}, []byte{0x07}, func(sid ids.ShardID, _, _ []byte) error {
		got1 = append(got1, sid)
		return nil
	}); err != nil {
		t.Fatalf("ModeTenant: %v", err)
	}
	if len(got1) != 1 || got1[0] != "shard_1" {
		t.Fatalf("ModeTenant scanned %v, want [shard_1]", got1)
	}

	// Verify Mode 2 fails closed if Global is missing rather than fanning out.
	mvNoGlobal := &MultiView{ctx: t.Context(), acct: acct, router: router, meta: metaSnap}
	if err := mvNoGlobal.SystemJobsLookup(catalog.ModeNoTenant, []byte{0x06}, []byte{0x07}, func(ids.ShardID, []byte, []byte) error { return nil }); err == nil {
		t.Fatal("ModeNoTenant without open Global snapshot succeeded, want error")
	}

	// Verify Mode 3 deduplicates when Global appears in DataShards.
	routerDup := stubRouter{meta: meta, global: global, data: []Shard{global, sh1}}
	mvDup := &MultiView{
		ctx:        t.Context(),
		acct:       acct,
		router:     routerDup,
		meta:       metaSnap,
		global:     globalSnap,
		dataShards: []*shardSnap{globalSnap, sh1Snap},
		byID:       map[ids.ShardID]*shardSnap{"meta": metaSnap, "global": globalSnap, "shard_1": sh1Snap},
	}
	var gotDup []ids.ShardID
	if err := mvDup.SystemJobsLookup(catalog.ModeCrossTenant, []byte{0x06}, []byte{0x07}, func(sid ids.ShardID, _, _ []byte) error {
		gotDup = append(gotDup, sid)
		return nil
	}); err != nil {
		t.Fatalf("ModeCrossTenant dedup: %v", err)
	}
	if len(gotDup) != 3 || gotDup[0] != "meta" || gotDup[1] != "global" || gotDup[2] != "shard_1" {
		t.Fatalf("ModeCrossTenant dedup scanned %v, want [meta global shard_1]", gotDup)
	}
}

type jobScanView struct {
	snapshots.View
	id  ids.ShardID
	val string
}

func (v *jobScanView) Scan(_, _ []byte, fn func(key, value []byte) error) error {
	return fn([]byte{0x06, 1}, []byte(v.val))
}

type bypassTrackingShard struct {
	id             ids.ShardID
	storage        snapshots.Storage
	journal        snapshots.Journal
	inFlightCalled int
	busyInFlight   bool
}

func (s *bypassTrackingShard) ID() ids.ShardID            { return s.id }
func (s *bypassTrackingShard) Storage() snapshots.Storage { return s.storage }
func (s *bypassTrackingShard) Journal() snapshots.Journal { return s.journal }
func (s *bypassTrackingShard) LeaderTime() time.Time      { return time.Unix(10, 0) }
func (s *bypassTrackingShard) Snapshots() (*snapshots.Registry, bool) {
	return nil, false
}
func (s *bypassTrackingShard) WaitAllRefTickets(context.Context) error { return nil }
func (s *bypassTrackingShard) BeginInFlight() (func(), error) {
	s.inFlightCalled++
	if s.busyInFlight {
		return nil, dberr.New(reasons.ServerBusy, "busy")
	}
	return func() {}, nil
}

func TestOpenShardsAcquiresOncePerShardAndPropagatesBusy(t *testing.T) {
	newShard := func(id ids.ShardID, busy bool) *bypassTrackingShard {
		return &bypassTrackingShard{
			id:           id,
			storage:      &failingOpenStorage{},
			journal:      openTestJournal{},
			busyInFlight: busy,
		}
	}
	meta := newShard("meta", false)
	global := newShard("global", false)
	data := newShard("shard_1", false)

	sn, err := openShardSnapshot(t.Context(), meta, 0)
	if err != nil {
		t.Fatalf("openShardSnapshot(meta) = %v, want nil", err)
	}
	sn.CloseView(nil)
	snaps, err := openShardsParallel(t.Context(), []Shard{global, data}, "", 0)
	if err != nil {
		t.Fatalf("openShardsParallel = %v, want nil", err)
	}
	for _, s := range snaps {
		s.CloseView(nil)
	}
	for _, sh := range []*bypassTrackingShard{meta, global, data} {
		if sh.inFlightCalled != 1 {
			t.Errorf("shard %s: inFlight=%d, want 1", sh.id, sh.inFlightCalled)
		}
	}
	busyMeta := newShard("meta", true)
	if _, err := openShardSnapshot(t.Context(), busyMeta, 0); err == nil {
		t.Fatal("openShardSnapshot(busy meta) succeeded")
	} else if dbe, ok := errors.AsType[*dberr.Error](err); !ok || dbe.Reason() != reasons.ServerBusy {
		t.Fatalf("openShardSnapshot(busy meta) = %v, want SERVER_BUSY", err)
	}
	if _, err := openShardsParallel(t.Context(), []Shard{newShard("global", true), newShard("shard_1", true)}, "", 0); err == nil {
		t.Fatal("openShardsParallel(busy) succeeded")
	} else if dbe, ok := errors.AsType[*dberr.Error](err); !ok || dbe.Reason() != reasons.ServerBusy {
		t.Fatalf("openShardsParallel(busy) = %v, want SERVER_BUSY", err)
	}
}
