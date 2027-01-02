package multiview

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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

func (v *trackedCloseView) LSN() logentry.LSN              { return 1 }
func (v *trackedCloseView) CatalogVersion() logentry.LSN   { return 1 }
func (v *trackedCloseView) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }
func (v *trackedCloseView) Close() error                   { v.closed = true; return nil }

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
func (s openTestShard) MonoNow() clock.Mono                     { return clock.MonoFromElapsed(0) }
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
	m0 := clock.MonoFromElapsed(0)
	now := func() clock.Mono { return m0 }
	rootReg := snapshots.NewRegistry(now)
	subReg := snapshots.NewRegistry(now)
	rootEntry := rootReg.Track(1, t0, m0, snapshots.HolderQuery, func(error) {})
	subEntry := subReg.Track(2, t0, m0, snapshots.HolderQuery, func(error) {})
	v := &trackedCloseView{}
	ctx, cancel := context.WithCancelCause(t.Context())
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
	if !v.closed || !errors.Is(ctx.Err(), context.Canceled) || !errors.Is(context.Cause(ctx), errQueryEnded) {
		t.Fatalf("after Close: viewClosed=%t ctxErr=%v cause=%v, want true, Canceled, errQueryEnded", v.closed, ctx.Err(), context.Cause(ctx))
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

	makeSnap := func(sh Shard, val string) *shardSnap {
		return &shardSnap{
			shard: sh,
			id:    sh.ID(),
			view:  &jobScanView{id: sh.ID(), val: val},
		}
	}
	meta := stubShard{id: "meta"}
	global := stubShard{id: "global"}
	sh1 := stubShard{id: "shard_1"}
	sh2 := stubShard{id: "shard_2"}
	metaSnap := makeSnap(meta, "m")
	globalSnap := makeSnap(global, "g")
	sh1Snap := makeSnap(sh1, "1")
	sh2Snap := makeSnap(sh2, "2")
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
		if err := mv.SystemJobsLookup(mode, func(sid ids.ShardID, _ catalog.Scan) error {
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
	if err := mv1.SystemJobsLookup(catalog.ModeTenant, func(sid ids.ShardID, _ catalog.Scan) error {
		got1 = append(got1, sid)
		return nil
	}); err != nil {
		t.Fatalf("ModeTenant: %v", err)
	}
	if len(got1) != 1 || got1[0] != "shard_1" {
		t.Fatalf("ModeTenant scanned %v, want [shard_1]", got1)
	}

	// Verify Mode 2 fails closed if Global is missing rather than fanning out.
	mvNoGlobal := &MultiView{ctx: t.Context(), acct: acct, router: router, meta: metaSnap, byID: map[ids.ShardID]*shardSnap{"meta": metaSnap}}
	if err := mvNoGlobal.SystemJobsLookup(catalog.ModeNoTenant, func(ids.ShardID, catalog.Scan) error { return nil }); err == nil {
		t.Fatal("ModeNoTenant without open Global snapshot succeeded, want error")
	}

	// Verify shared systemJobsTargetShards fails closed if Global is nil.
	routerNilGlobal := stubRouter{meta: meta, global: nil, data: []Shard{sh1}}
	if _, err := systemJobsTargetShards(routerNilGlobal, catalog.ModeNoTenant, nil); err == nil {
		t.Fatal("systemJobsTargetShards(ModeNoTenant) with nil Global succeeded, want error")
	}
	if _, err := systemJobsTargetShards(router, catalog.ModeTenant, nil); err == nil {
		t.Fatal("systemJobsTargetShards(ModeTenant) with nil tenant shard succeeded, want error")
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
	if err := mvDup.SystemJobsLookup(catalog.ModeCrossTenant, func(sid ids.ShardID, _ catalog.Scan) error {
		gotDup = append(gotDup, sid)
		return nil
	}); err != nil {
		t.Fatalf("ModeCrossTenant dedup: %v", err)
	}
	if len(gotDup) != 3 || gotDup[0] != "meta" || gotDup[1] != "global" || gotDup[2] != "shard_1" {
		t.Fatalf("ModeCrossTenant dedup scanned %v, want [meta global shard_1]", gotDup)
	}

	// Verify SystemJobsLookupFunc uses the same mode-to-shards routing for Modes 1, 2, and 3
	// and opens each remote shard snapshot at most once across multiple scans.
	makeFuncShard := func(id ids.ShardID) (openTestShard, *jobTempStorage) {
		st := &jobTempStorage{id: id}
		return openTestShard{
			id:      id,
			storage: st,
			journal: openTestJournal{},
		}, st
	}
	fMeta, stMeta := makeFuncShard("meta")
	fGlobal, _ := makeFuncShard("global")
	fSh1, stSh1 := makeFuncShard("shard_1")
	fSh2, stSh2 := makeFuncShard("shard_2")
	fRouter := stubRouter{
		meta:   fMeta,
		global: fGlobal,
		data:   []Shard{fGlobal, fSh1, fSh2},
		route:  map[string]Shard{"acme": fSh1},
	}
	var localCalls int
	localLook := func(_, _ []byte, fn func([]byte, []byte) error) error {
		localCalls++
		return fn([]byte{0x06, 1}, []byte("local"))
	}
	scanTwice := func(sid ids.ShardID, sc catalog.Scan) error {
		for range 2 {
			if err := sc([]byte{0x06}, []byte{0x07}, func([]byte, []byte) error { return nil }); err != nil {
				return err
			}
		}
		_ = sid
		return nil
	}
	fnM2 := SystemJobsLookupFunc(fRouter, t.Context(), tenant.Key{}, localLook, nil)
	var gotFM2 []ids.ShardID
	if err := fnM2(catalog.ModeNoTenant, func(sid ids.ShardID, sc catalog.Scan) error {
		gotFM2 = append(gotFM2, sid)
		return scanTwice(sid, sc)
	}); err != nil {
		t.Fatalf("SystemJobsLookupFunc(ModeNoTenant): %v", err)
	}
	if len(gotFM2) != 2 || gotFM2[0] != "meta" || gotFM2[1] != "global" || localCalls != 2 || stMeta.views != 1 {
		t.Fatalf("SystemJobsLookupFunc(ModeNoTenant) = (%v, local=%d, metaViews=%d), want ([meta global], 2, 1)", gotFM2, localCalls, stMeta.views)
	}
	localCalls = 0
	stMeta.views, stSh1.views, stSh2.views = 0, 0, 0
	var gotFM3 []ids.ShardID
	if err := fnM2(catalog.ModeCrossTenant, func(sid ids.ShardID, sc catalog.Scan) error {
		gotFM3 = append(gotFM3, sid)
		return scanTwice(sid, sc)
	}); err != nil {
		t.Fatalf("SystemJobsLookupFunc(ModeCrossTenant): %v", err)
	}
	if len(gotFM3) != 4 || gotFM3[0] != "meta" || gotFM3[1] != "global" || gotFM3[2] != "shard_1" || gotFM3[3] != "shard_2" || localCalls != 2 || stMeta.views != 1 || stSh1.views != 1 || stSh2.views != 1 {
		t.Fatalf("SystemJobsLookupFunc(ModeCrossTenant) = (%v, local=%d, views=[%d %d %d]), want ([meta global shard_1 shard_2], 2, [1 1 1])", gotFM3, localCalls, stMeta.views, stSh1.views, stSh2.views)
	}
	localCalls = 0
	tnAcme, err := tenant.Parse(7, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	fnM1 := SystemJobsLookupFunc(fRouter, t.Context(), tnAcme, localLook, nil)
	var gotFM1 []ids.ShardID
	if err := fnM1(catalog.ModeTenant, func(sid ids.ShardID, sc catalog.Scan) error {
		gotFM1 = append(gotFM1, sid)
		return scanTwice(sid, sc)
	}); err != nil {
		t.Fatalf("SystemJobsLookupFunc(ModeTenant): %v", err)
	}
	if len(gotFM1) != 1 || gotFM1[0] != "shard_1" || localCalls != 2 {
		t.Fatalf("SystemJobsLookupFunc(ModeTenant) = (%v, local=%d), want ([shard_1], 2)", gotFM1, localCalls)
	}
}

type jobTempStorage struct {
	snapshots.Storage
	id    ids.ShardID
	views int
	lt    opt.Val[ids.Stamp]
}

func (s *jobTempStorage) Wait(logentry.LSN) <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (s *jobTempStorage) Applied() (logentry.LSN, error) { return 1, nil }

func (s *jobTempStorage) View() (snapshots.View, error) {
	s.views++
	return &jobScanView{id: s.id, val: string(s.id), leaderTime: s.lt}, nil
}

func (v *jobScanView) Close() error                   { return nil }
func (v *jobScanView) LSN() logentry.LSN              { return 1 }
func (v *jobScanView) CatalogVersion() logentry.LSN   { return 1 }
func (v *jobScanView) LeaderTime() opt.Val[ids.Stamp] { return v.leaderTime }

type jobScanView struct {
	snapshots.View
	id         ids.ShardID
	val        string
	leaderTime opt.Val[ids.Stamp]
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
func (s *bypassTrackingShard) MonoNow() clock.Mono        { return clock.MonoFromElapsed(0) }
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

type runningCheckStorage struct {
	failingOpenStorage
	onWait func()
}

func (s *runningCheckStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if s.onWait != nil {
		s.onWait()
	}
	return s.failingOpenStorage.Wait(lsn)
}

func TestScanTempShardYieldsSeat(t *testing.T) {
	noop := func([]byte, []byte) error { return nil }
	t.Run("acct yield releases held seat before opening snapshot", func(t *testing.T) {
		pool := seats.NewPool(clock.Real{}, 1)
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		acct.EnableSeats(pool, seats.NewStatement())
		if err := acct.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatal(err)
		}
		defer acct.ReleaseTurn()
		runningInWait := -1
		sh := openTestShard{
			id:      "remote",
			journal: openTestJournal{},
			storage: &runningCheckStorage{
				failingOpenStorage: failingOpenStorage{appliedErr: errors.New("stop after wait")},
				onWait:             func() { runningInWait = pool.Snapshot().Running },
			},
		}
		_ = scanTempShard(t.Context(), acct, nil, sh, nil, nil, noop)
		if runningInWait != 0 {
			t.Fatalf("seats running inside temp shard Wait = %d, want 0", runningInWait)
		}
	})

	t.Run("explicit yield callback releases held seat before opening snapshot", func(t *testing.T) {
		pool := seats.NewPool(clock.Real{}, 1)
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		acct.EnableSeats(pool, seats.NewStatement())
		if err := acct.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatal(err)
		}
		defer acct.ReleaseTurn()
		runningInWait := -1
		sh := openTestShard{
			id:      "remote",
			journal: openTestJournal{},
			storage: &runningCheckStorage{
				failingOpenStorage: failingOpenStorage{appliedErr: errors.New("stop after wait")},
				onWait:             func() { runningInWait = pool.Snapshot().Running },
			},
		}
		_ = scanTempShard(t.Context(), nil, acct.Yield, sh, nil, nil, noop)
		if runningInWait != 0 {
			t.Fatalf("seats running inside temp shard Wait = %d, want 0", runningInWait)
		}
	})
}

func TestMultiViewCheckExpiredIgnoresWallClockJumps(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	m0 := clock.MonoFromElapsed(0)
	metaMono := m0
	shardMono := m0
	mv := &MultiView{
		all: []*shardSnap{
			{id: "meta", taken: t0, takenMono: m0, monoNow: func() clock.Mono { return metaMono }},
			{id: "shard_1", taken: t0, takenMono: m0, monoNow: func() clock.Mono { return shardMono }},
		},
	}

	// Forward +6 m wall jump (simulated by moving taken back) leaves M at 0, so query stays alive.
	mv.all[0].taken = t0.Add(-6 * time.Minute)
	mv.all[1].taken = t0.Add(-6 * time.Minute)
	if err := mv.checkExpired(); err != nil {
		t.Fatalf("checkExpired after +6m wall jump = %v, want nil", err)
	}

	// Backward -1 h wall jump keeps query alive up to exact HoldMax on M.
	mv.all[0].taken = t0.Add(time.Hour)
	mv.all[1].taken = t0.Add(time.Hour)
	shardMono = m0.Add(snapshots.HoldMax)
	if err := mv.checkExpired(); err != nil {
		t.Fatalf("checkExpired at HoldMax after -1h wall jump = %v, want nil", err)
	}

	// 1 ns past HoldMax on M expires the MultiView with SNAPSHOT_EXPIRED.
	shardMono = m0.Add(snapshots.HoldMax + time.Nanosecond)
	err := mv.checkExpired()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SnapshotExpired {
		t.Fatalf("checkExpired at HoldMax+1ns = %v, want SNAPSHOT_EXPIRED", err)
	}
}

type stubAdminAuthSnap struct {
	authz.Snapshot
	entry authz.TokenEntry
}

func (s stubAdminAuthSnap) AuthEnabled() bool { return true }
func (s stubAdminAuthSnap) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	return s.entry, d == s.entry.Digest
}
func (s stubAdminAuthSnap) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	return s.entry, id == s.entry.ID
}
func (s stubAdminAuthSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (s stubAdminAuthSnap) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool {
	return true
}

func testCrossQueryCap(t *testing.T) auth.QueryCap {
	t.Helper()
	var buf [32]byte
	buf[0] = 9
	raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(buf[:])
	sum := sha256.Sum256([]byte(raw))
	name, err := authz.ParseTokenName("tok_cross")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	snap := stubAdminAuthSnap{entry: authz.TokenEntry{
		ID:         1,
		Name:       name,
		Role:       authz.RoleAdmin(),
		Digest:     authz.NewTokenDigest(sum),
		Generation: 1,
		CreatedAt:  now,
	}}
	p, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(now), snap, nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer: %v", af)
	}
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(now), snap)
	if af != nil {
		t.Fatalf("VerifyLiveCredential: %v", af)
	}
	qc, err := auth.AuthorizeQuery(lp, tenant.Key{})
	if err != nil {
		t.Fatalf("AuthorizeQuery: %v", err)
	}
	return qc
}

func TestCrossTenantScatterIncludesTenantDataShardLeaderTime(t *testing.T) {
	makeShard := func(id ids.ShardID, lt ids.Stamp) openTestShard {
		return openTestShard{
			id:      id,
			storage: &jobTempStorage{id: id, lt: opt.Some(lt)},
			journal: openTestJournal{},
		}
	}
	meta := makeShard(shardmap.MetaID, 100)
	global := makeShard(shardmap.GlobalID, 150)
	sh1 := makeShard("shard_1", 500)
	sh2 := makeShard("shard_2", 300)
	router := stubRouter{meta: meta, global: global, data: []Shard{sh1, sh2}}

	now := func() time.Time { return time.Unix(10, 0) }
	monoNow := func() clock.Mono { return clock.MonoFromElapsed(0) }
	snaps := snapshots.NewRegistry(monoNow)
	cats := catalog.NewVersions()
	role, err := sharedrefs.MetaShard(&writtenOnceRef{})
	if err != nil {
		t.Fatal(err)
	}
	access, ok := sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         snaps,
		Catalogs:          cats,
		Now:               now,
		MonoNow:           monoNow,
		ReadLSN:           nil,
		ConfirmedSnapshot: nil,
		SnapshotAt:        nil,
		CatchUpCatalog:    nil,
		MinCatalogVersion: nil,
	}).CrossRef()
	if !ok {
		t.Fatal("expected CrossRef on Meta coordinator")
	}

	var called bool
	var gotLT opt.Val[ids.Stamp]
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	_, err = Scatter(t.Context(), ScatterDeps{
		Cap:       testCrossQueryCap(t),
		Router:    router,
		Snapshots: snaps,
		Catalogs:  cats,
		MonoNow:   monoNow,
		Lead:      nil,
		Prepare: func(*MetaBindView) (PreparedScatter, error) {
			return PreparedScatter{
				Plan:       &plan.Select{Root: &plan.SystemView{View: systemviews.Jobs, Mode: catalog.ModeCrossTenant}},
				NeedGlobal: false,
				OnGlobal:   nil,
				Stream: func(mv *MultiView, _ *account.Statement, _ exec.Leader) (exec.PageTokens, error) {
					called = true
					gotLT = mv.LeaderTime()
					return exec.PageTokens{}, nil
				},
			}, nil
		},
		NewStatement:         func(*account.Transaction) (*account.Statement, error) { return nil, nil },
		EnableSeats:          nil,
		MinCatalogVersion:    func(context.Context) (logentry.LSN, bool) { return 0, false },
		ReportCatalogVersion: func(context.Context, logentry.LSN) {},
	}, req, CrossScope(access))
	if err != nil {
		t.Fatalf("Scatter: %v", err)
	}
	if !called || gotLT != opt.Some(ids.Stamp(500)) {
		t.Fatalf("CROSS TENANT Scatter = (called=%t leaderTime=%v), want (true, Some(500))", called, gotLT)
	}
}
