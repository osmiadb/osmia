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
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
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

func (s openTestShard) ID() ids.ShardID                                  { return s.id }
func (s openTestShard) Storage() snapshots.Storage                       { return s.storage }
func (s openTestShard) Journal() snapshots.Journal                       { return s.journal }
func (s openTestShard) LeaderTime() time.Time                            { return time.Unix(10, 0) }
func (s openTestShard) BeginInFlight(slotgate.Admission) (func(), error) { return func() {}, nil }
func (s openTestShard) Snapshots() (*snapshots.Registry, bool)           { return nil, false }
func (s openTestShard) WaitAllRefTickets(context.Context) error          { return nil }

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
	snaps, err := openShardsParallel(t.Context(), []Shard{sh0, sh1}, slotgate.Counted)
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

type bypassTrackingShard struct {
	id             ids.ShardID
	storage        snapshots.Storage
	journal        snapshots.Journal
	inFlightCalled int
	bypassCalled   int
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
func (s *bypassTrackingShard) BeginInFlight(mode slotgate.Admission) (func(), error) {
	switch mode {
	case slotgate.Bypass:
		s.bypassCalled++
		return func() {}, nil
	case slotgate.Counted:
		s.inFlightCalled++
		if s.busyInFlight {
			return nil, dberr.New(reasons.ServerBusy, "busy")
		}
		return func() {}, nil
	}
	return nil, dberr.Internal(errors.New("invalid admission mode"))
}

func TestOpenShardsAdmissionOnMetaGlobalAndDataShards(t *testing.T) {
	newShard := func(id ids.ShardID) *bypassTrackingShard {
		return &bypassTrackingShard{
			id:           id,
			storage:      &failingOpenStorage{},
			journal:      openTestJournal{},
			busyInFlight: true,
		}
	}
	meta := newShard("meta")
	global := newShard("global")
	data := newShard("shard_1")

	sn, err := openShardSnapshot(t.Context(), meta, slotgate.Bypass)
	if err != nil {
		t.Fatalf("openShardSnapshot(meta, Bypass) = %v, want nil", err)
	}
	sn.CloseView(nil)
	snaps, err := openShardsParallel(t.Context(), []Shard{global, data}, slotgate.Bypass)
	if err != nil {
		t.Fatalf("openShardsParallel(Bypass) = %v, want nil", err)
	}
	for _, s := range snaps {
		s.CloseView(nil)
	}
	for _, sh := range []*bypassTrackingShard{meta, global, data} {
		if sh.bypassCalled != 1 || sh.inFlightCalled != 0 {
			t.Errorf("shard %s: bypass=%d inFlight=%d, want 1, 0", sh.id, sh.bypassCalled, sh.inFlightCalled)
		}
	}
	if _, err := openShardSnapshot(t.Context(), meta, slotgate.Counted); err == nil {
		t.Fatal("openShardSnapshot(meta, Counted) succeeded with busy shard")
	} else if dbe, ok := errors.AsType[*dberr.Error](err); !ok || dbe.Reason() != reasons.ServerBusy {
		t.Fatalf("openShardSnapshot(meta, Counted) = %v, want SERVER_BUSY", err)
	}
	if _, err := openShardsParallel(t.Context(), []Shard{global, data}, slotgate.Counted); err == nil {
		t.Fatal("openShardsParallel(Counted) succeeded with busy shards")
	} else if dbe, ok := errors.AsType[*dberr.Error](err); !ok || dbe.Reason() != reasons.ServerBusy {
		t.Fatalf("openShardsParallel(Counted) = %v, want SERVER_BUSY", err)
	}
}
