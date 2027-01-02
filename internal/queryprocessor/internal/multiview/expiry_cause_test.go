package multiview

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type hookView struct {
	snapshots.View
	get         func(key []byte) ([]byte, bool, error)
	scan        func(lower, upper []byte, fn func(key, value []byte) error) error
	scanReverse func(lower, upper []byte, fn func(key, value []byte) error) error
}

func (v *hookView) Get(key []byte) ([]byte, bool, error) {
	if v.get != nil {
		return v.get(key)
	}
	return nil, false, nil
}

func (v *hookView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if v.scan != nil {
		return v.scan(lower, upper, fn)
	}
	return nil
}

func (v *hookView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if v.scanReverse != nil {
		return v.scanReverse(lower, upper, fn)
	}
	return nil
}

func (v *hookView) LSN() logentry.LSN              { return 1 }
func (v *hookView) CatalogVersion() logentry.LSN   { return 1 }
func (v *hookView) LeaderTime() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }
func (v *hookView) Close() error                   { return nil }

type hookJournal struct {
	readLSN func(ctx context.Context) (logentry.LSN, error)
}

func (j hookJournal) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	return j.readLSN(ctx)
}

type hookStorage struct {
	snapshots.Storage
	wait func(lsn logentry.LSN) <-chan struct{}
	view func() (snapshots.View, error)
}

func (s *hookStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if s.wait != nil {
		return s.wait(lsn)
	}
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (s *hookStorage) Applied() (logentry.LSN, error) { return 1, nil }

func (s *hookStorage) View() (snapshots.View, error) {
	if s.view != nil {
		return s.view()
	}
	return &hookView{}, nil
}

func closedWaitChan() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func newExpiryMultiView(t *testing.T, parent context.Context, snaps ...*shardSnap) *MultiView {
	t.Helper()
	ctx, cancel := context.WithCancelCause(parent)
	mv := &MultiView{
		ctx:       ctx,
		cancel:    cancel,
		all:       snaps,
		byID:      map[ids.ShardID]*shardSnap{},
		tableType: map[catalog.ObjectID]ids.TenantTypeID{},
	}
	for _, sn := range snaps {
		if sn.monoNow == nil {
			m0 := clock.MonoFromElapsed(0)
			sn.takenMono = m0
			sn.monoNow = func() clock.Mono { return m0 }
		}
		mv.byID[sn.id] = sn
	}
	mv.acct = account.NewRequest(parent, tenant.Key{}, account.User).Transaction(mv.checkExpired)
	t.Cleanup(func() {
		if err := mv.Close(); err != nil {
			t.Errorf("mv.Close = %v", err)
		}
	})
	return mv
}

func assertSnapshotExpired(t *testing.T, label string, err, want error) {
	t.Helper()
	if errors.Is(err, context.Canceled) {
		t.Fatalf("%s = %v (context.Canceled), want SNAPSHOT_EXPIRED", label, err)
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.SnapshotExpired || !errors.Is(err, want) {
		t.Fatalf("%s = %v, want SNAPSHOT_EXPIRED (%v)", label, err, want)
	}
}

func TestForwardSingleShardScanPropagatesExpiryCause(t *testing.T) {
	expired := snapshots.ExpiredError(snapshots.HolderQuery, snapshots.HoldMax+time.Second)

	t.Run("expired before Scan enters while shard lock is held", func(t *testing.T) {
		sn := &shardSnap{id: shardmap.GlobalID, view: &hookView{}}
		mv := newExpiryMultiView(t, t.Context(), sn)
		mv.global = sn

		var sawOpen bool
		err := emitChunks(mv.ctx, mv.acct.Check, sn, nil, nil, func(s *shardSnap) (scanner, error) {
			mv.expire(expired)
			sawOpen = !s.closed
			return s.view, nil
		}, func([]byte, []byte) error { return nil })
		if !sawOpen {
			t.Fatal("expected sn.mu.TryLock in expire to skip closing while sn.read held the lock")
		}
		assertSnapshotExpired(t, "emitChunks(before Scan)", err, expired)
	})

	t.Run("expired mid-Scan inside Visitor via SystemLookup", func(t *testing.T) {
		var mv *MultiView
		var sawOpen bool
		v := &hookView{
			scan: func(_, _ []byte, fn func(key, value []byte) error) error {
				if err := fn([]byte("k1"), []byte("v1")); err != nil {
					return err
				}
				mv.expire(expired)
				sawOpen = !mv.global.closed
				return fn([]byte("k2"), []byte("v2"))
			},
		}
		sn := &shardSnap{id: shardmap.GlobalID, view: v}
		mv = newExpiryMultiView(t, t.Context(), sn)
		mv.global = sn

		err := mv.SystemLookup(&catalog.Table{}, nil, nil, func([]byte, []byte) error { return nil })
		if !sawOpen {
			t.Fatal("expected sn.mu.TryLock in expire to skip closing while sn.read held the lock")
		}
		assertSnapshotExpired(t, "SystemLookup(mid-Scan)", err, expired)
	})

	t.Run("openShardSnapshot Wait returns cancel cause on closed and blocking channels", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			block bool
		}{
			{name: "blocking wait", block: true},
			{name: "already-closed wait", block: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				sh := openTestShard{
					id:      shardmap.DataShardID(1),
					journal: openTestJournal{},
					storage: &hookStorage{
						wait: func(logentry.LSN) <-chan struct{} {
							cancel(expired)
							if tc.block {
								return make(chan struct{})
							}
							return closedWaitChan()
						},
					},
				}
				_, err := openShardSnapshot(ctx, sh, 0)
				assertSnapshotExpired(t, "openShardSnapshot("+tc.name+")", err, expired)
			})
		}
	})
}

func TestReverseSingleShardScanPropagatesExpiryCause(t *testing.T) {
	expired := snapshots.ExpiredError(snapshots.HolderQuery, snapshots.HoldMax+time.Second)

	t.Run("expired before ScanReverse enters while shard lock is held", func(t *testing.T) {
		sn := &shardSnap{id: shardmap.DataShardID(1), view: &hookView{}}
		mv := newExpiryMultiView(t, t.Context(), sn)

		var sawOpen bool
		err := mv.scanSingleReverseWith(sn, nil, nil, func([]byte, []byte) error { return nil }, func(s *shardSnap) (scanner, error) {
			mv.expire(expired)
			sawOpen = !s.closed
			return s.view, nil
		})
		if !sawOpen {
			t.Fatal("expected sn.mu.TryLock in expire to skip closing while sn.read held the lock")
		}
		assertSnapshotExpired(t, "scanSingleReverseWith(before ScanReverse)", err, expired)
	})

	t.Run("expired mid-ScanReverse via SnapshotLookupRangeReverse", func(t *testing.T) {
		const (
			tableID ids.ObjectID     = 11
			typeID  ids.TenantTypeID = 7
		)
		var mv *MultiView
		var sawOpen bool
		v := &hookView{
			scanReverse: func(_, _ []byte, fn func(key, value []byte) error) error {
				if err := fn([]byte("k2"), []byte("v2")); err != nil {
					return err
				}
				mv.expire(expired)
				sawOpen = !mv.dataShards[0].closed
				return fn([]byte("k1"), []byte("v1"))
			},
		}
		sh := stubShard{id: shardmap.DataShardID(1)}
		sn := &shardSnap{id: sh.id, shard: sh, view: v}
		mv = newExpiryMultiView(t, t.Context(), sn)
		mv.router = stubRouter{data: []Shard{sh}, route: map[string]Shard{"t1": sh}}
		mv.dataShards = []*shardSnap{sn}
		mv.tableType[tableID] = typeID

		span, err := tablekey.TableRowSpan(tableID, keyspace.ForTenant(typeID, "t1").Scope())
		if err != nil {
			t.Fatal(err)
		}
		err = mv.SnapshotLookupRangeReverse(span.Start, span.End, func([]byte, []byte) error { return nil })
		if !sawOpen {
			t.Fatal("expected sn.mu.TryLock in expire to skip closing while sn.read held the lock")
		}
		assertSnapshotExpired(t, "SnapshotLookupRangeReverse(mid-ScanReverse)", err, expired)
	})
}

func TestScanTempShardPropagatesExpiryCause(t *testing.T) {
	expired := snapshots.ExpiredError(snapshots.HolderQuery, snapshots.HoldMax+time.Second)
	noop := func([]byte, []byte) error { return nil }

	t.Run("expired during Journal.ReadLSN", func(t *testing.T) {
		mv := newExpiryMultiView(t, t.Context())
		sh := openTestShard{
			id: shardmap.DataShardID(2),
			journal: hookJournal{readLSN: func(ctx context.Context) (logentry.LSN, error) {
				mv.expire(expired)
				return 0, fmt.Errorf("confirm leadership: %w", ctx.Err())
			}},
			storage: &hookStorage{},
		}
		err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop)
		assertSnapshotExpired(t, "scanTempShard(ReadLSN)", err, expired)
	})

	t.Run("expired during Journal.ReadLSN of openShardSnapshot", func(t *testing.T) {
		mv := newExpiryMultiView(t, t.Context())
		sh := openTestShard{
			id: shardmap.DataShardID(2),
			journal: hookJournal{readLSN: func(ctx context.Context) (logentry.LSN, error) {
				mv.expire(expired)
				return 0, fmt.Errorf("confirm leadership: %w", ctx.Err())
			}},
			storage: &hookStorage{},
		}
		_, err := openShardSnapshot(mv.ctx, sh, 0)
		assertSnapshotExpired(t, "openShardSnapshot(ReadLSN)", err, expired)
	})

	t.Run("expired during Storage.Wait blocking channel", func(t *testing.T) {
		mv := newExpiryMultiView(t, t.Context())
		sh := openTestShard{
			id: shardmap.DataShardID(2),
			journal: hookJournal{readLSN: func(context.Context) (logentry.LSN, error) {
				mv.expire(expired)
				return 1, nil
			}},
			storage: &hookStorage{wait: func(logentry.LSN) <-chan struct{} {
				return make(chan struct{})
			}},
		}
		err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop)
		assertSnapshotExpired(t, "scanTempShard(Wait blocking)", err, expired)
	})

	t.Run("expired during Storage.Wait already-closed channel", func(t *testing.T) {
		mv := newExpiryMultiView(t, t.Context())
		sh := openTestShard{
			id:      shardmap.DataShardID(2),
			journal: openTestJournal{},
			storage: &hookStorage{wait: func(logentry.LSN) <-chan struct{} {
				mv.expire(expired)
				return closedWaitChan()
			}},
		}
		err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop)
		assertSnapshotExpired(t, "scanTempShard(Wait closed)", err, expired)
	})

	t.Run("expired mid-Scan on temp shard", func(t *testing.T) {
		mv := newExpiryMultiView(t, t.Context())
		sh := openTestShard{
			id:      shardmap.DataShardID(2),
			journal: openTestJournal{},
			storage: &hookStorage{view: func() (snapshots.View, error) {
				return &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
					if err := fn([]byte("k1"), []byte("v1")); err != nil {
						return err
					}
					mv.expire(expired)
					return fn([]byte("k2"), []byte("v2"))
				}}, nil
			}},
		}
		err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop)
		assertSnapshotExpired(t, "scanTempShard(mid-Scan)", err, expired)
	})
}

func TestScanMergedExpiryAndErrorPriority(t *testing.T) {
	expired := snapshots.ExpiredError(snapshots.HolderQuery, snapshots.HoldMax+time.Second)
	noop := func([]byte, []byte) error { return nil }
	getView := func(s *shardSnap) (scanner, error) { return s.view, nil }

	t.Run("expired during initChunks returns SNAPSHOT_EXPIRED", func(t *testing.T) {
		var mv *MultiView
		sn0 := &shardSnap{
			id: shardmap.DataShardID(1),
			view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
				mv.expire(expired)
				return fn([]byte("a"), []byte("1"))
			}},
		}
		sn1 := &shardSnap{
			id: shardmap.DataShardID(2),
			view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
				return fn([]byte("b"), []byte("2"))
			}},
		}
		mv = newExpiryMultiView(t, t.Context(), sn0, sn1)
		err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
		assertSnapshotExpired(t, "scanMerged(initChunks expire)", err, expired)
	})

	t.Run("expired during advance returns SNAPSHOT_EXPIRED", func(t *testing.T) {
		var mv *MultiView
		calls := 0
		sn0 := &shardSnap{
			id: shardmap.DataShardID(1),
			view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
				calls++
				if calls == 1 {
					for i := range chunkKeys + 1 {
						k := fmt.Appendf(nil, "a%05d", i)
						if err := fn(k, []byte("v")); err != nil {
							return err
						}
					}
					return nil
				}
				mv.expire(expired)
				return fn([]byte("z"), []byte("v"))
			}},
		}
		sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
		mv = newExpiryMultiView(t, t.Context(), sn0, sn1)
		err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
		assertSnapshotExpired(t, "scanMerged(advance expire)", err, expired)
	})

	t.Run("sibling context.Canceled does not shadow real shard error", func(t *testing.T) {
		realErr := errors.New("shard 2 scan failure")
		sn1Entered := make(chan struct{})
		sn0 := &shardSnap{
			id: shardmap.DataShardID(1),
			view: &hookView{scan: func(_, _ []byte, _ func(key, value []byte) error) error {
				<-sn1Entered
				return context.Canceled
			}},
		}
		sn1 := &shardSnap{
			id: shardmap.DataShardID(2),
			view: &hookView{scan: func(_, _ []byte, _ func(key, value []byte) error) error {
				close(sn1Entered)
				return realErr
			}},
		}
		mv := newExpiryMultiView(t, t.Context(), sn0, sn1)
		err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
		if !errors.Is(err, realErr) || errors.Is(err, context.Canceled) {
			t.Fatalf("scanMerged = %v, want %v", err, realErr)
		}
	})

	t.Run("shard and callback errors survive a concurrent expiry", func(t *testing.T) {
		largeVal := bytes.Repeat([]byte("x"), chunkBytes+1)
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "data corrupted", err: diskerr.Corrupted(errors.New("bad checksum"))},
			{name: "write failed", err: diskerr.WriteFailed(errors.New("sync failed"))},
			{name: "defect", err: diskerr.Defect(errors.New("invariant broken"))},
			{name: "stalled", err: vfs.ErrStalled},
			{name: "unmarked", err: errors.New("the key has a wrong form")},
			{name: "unknown mutation", err: &logentry.UnknownMutationError{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Run("initChunks behind a canceled sibling", func(t *testing.T) {
					var mv *MultiView
					sn1Entered := make(chan struct{})
					didExpire := make(chan struct{})
					sn0 := &shardSnap{
						id: shardmap.DataShardID(1),
						view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
							<-sn1Entered
							mv.expire(expired)
							close(didExpire)
							return fn([]byte("a"), []byte("1"))
						}},
					}
					sn1 := &shardSnap{
						id: shardmap.DataShardID(2),
						view: &hookView{scan: func(_, _ []byte, _ func(key, value []byte) error) error {
							close(sn1Entered)
							<-didExpire
							return tc.err
						}},
					}
					mv = newExpiryMultiView(t, t.Context(), sn0, sn1)
					err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
					if !errors.Is(err, tc.err) || errors.Is(err, expired) {
						t.Fatalf("scanMerged = %v, want %v", err, tc.err)
					}
				})

				t.Run("lazy Get", func(t *testing.T) {
					var mv *MultiView
					sn0 := &shardSnap{
						id: shardmap.DataShardID(1),
						view: &hookView{
							scan: func(_, _ []byte, fn func(key, value []byte) error) error {
								return fn([]byte("big"), largeVal)
							},
							get: func([]byte) ([]byte, bool, error) {
								mv.expire(expired)
								return nil, false, tc.err
							},
						},
					}
					sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
					mv = newExpiryMultiView(t, t.Context(), sn0, sn1)
					err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
					if !errors.Is(err, tc.err) || errors.Is(err, expired) {
						t.Fatalf("scanMerged = %v, want %v", err, tc.err)
					}
				})

				t.Run("emit callback", func(t *testing.T) {
					sn0 := &shardSnap{
						id: shardmap.DataShardID(1),
						view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
							return fn([]byte("a"), []byte("1"))
						}},
					}
					sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
					mv := newExpiryMultiView(t, t.Context(), sn0, sn1)
					err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, func([]byte, []byte) error {
						mv.expire(expired)
						return tc.err
					}, getView)
					if !errors.Is(err, tc.err) || errors.Is(err, expired) {
						t.Fatalf("scanMerged = %v, want %v", err, tc.err)
					}
				})

				t.Run("advance", func(t *testing.T) {
					var mv *MultiView
					calls := 0
					sn0 := &shardSnap{
						id: shardmap.DataShardID(1),
						view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
							calls++
							if calls == 1 {
								for i := range chunkKeys + 1 {
									if err := fn(fmt.Appendf(nil, "a%05d", i), []byte("v")); err != nil {
										return err
									}
								}
								return nil
							}
							mv.expire(expired)
							return tc.err
						}},
					}
					sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
					mv = newExpiryMultiView(t, t.Context(), sn0, sn1)
					err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView)
					if !errors.Is(err, tc.err) || errors.Is(err, expired) {
						t.Fatalf("scanMerged = %v, want %v", err, tc.err)
					}
				})
			})
		}
	})
}

func TestFirstExpiryCauseClosesAShardThatWasLocked(t *testing.T) {
	first := snapshots.ExpiredError(snapshots.HolderQuery, snapshots.HoldMax+time.Second)
	sn := &shardSnap{id: shardmap.DataShardID(1), view: &hookView{}}
	mv := newExpiryMultiView(t, t.Context(), sn)

	sn.mu.Lock()
	mv.expire(first)
	sn.mu.Unlock()
	mv.expire(errors.New("second expiry"))

	err := sn.read(func(snapshots.View) error { return nil })
	assertSnapshotExpired(t, "sn.read after two expiries", err, first)
}

func TestParentContextCancellationPreserved(t *testing.T) {
	noop := func([]byte, []byte) error { return nil }

	t.Run("plain WithCancel returns context.Canceled", func(t *testing.T) {
		getView := func(s *shardSnap) (scanner, error) { return s.view, nil }

		t.Run("emitChunks", func(t *testing.T) {
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			sn0 := &shardSnap{
				id: shardmap.DataShardID(1),
				view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
					if err := fn([]byte("k1"), []byte("v1")); err != nil {
						return err
					}
					cancelParent()
					return fn([]byte("k2"), []byte("v2"))
				}},
			}
			mv := newExpiryMultiView(t, parent, sn0)
			if err := emitChunks(mv.ctx, mv.acct.Check, sn0, nil, nil, getView, noop); !errors.Is(err, context.Canceled) {
				t.Fatalf("emitChunks = %v, want context.Canceled", err)
			}
		})

		t.Run("scanSingleReverseWith", func(t *testing.T) {
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			sn0 := &shardSnap{
				id: shardmap.DataShardID(1),
				view: &hookView{scanReverse: func(_, _ []byte, fn func(key, value []byte) error) error {
					cancelParent()
					return fn([]byte("k1"), []byte("v1"))
				}},
			}
			mv := newExpiryMultiView(t, parent, sn0)
			if err := mv.scanSingleReverseWith(sn0, nil, nil, noop, getView); !errors.Is(err, context.Canceled) {
				t.Fatalf("scanSingleReverseWith = %v, want context.Canceled", err)
			}
		})

		t.Run("scanMerged", func(t *testing.T) {
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			sn0 := &shardSnap{
				id: shardmap.DataShardID(1),
				view: &hookView{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
					cancelParent()
					return fn([]byte("k1"), []byte("v1"))
				}},
			}
			sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
			mv := newExpiryMultiView(t, parent, sn0, sn1)
			if err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView); !errors.Is(err, context.Canceled) {
				t.Fatalf("scanMerged = %v, want context.Canceled", err)
			}
		})

		t.Run("scanTempShard", func(t *testing.T) {
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			mv := newExpiryMultiView(t, parent)
			sh := openTestShard{
				id: shardmap.DataShardID(3),
				journal: hookJournal{readLSN: func(ctx context.Context) (logentry.LSN, error) {
					cancelParent()
					return 0, fmt.Errorf("confirm leadership: %w", ctx.Err())
				}},
				storage: &hookStorage{},
			}
			if err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop); !errors.Is(err, context.Canceled) {
				t.Fatalf("scanTempShard = %v, want context.Canceled", err)
			}
		})
	})

	t.Run("WithDeadline returns context.DeadlineExceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			parent, cancelParent := context.WithTimeout(t.Context(), time.Second)
			defer cancelParent()
			<-parent.Done()

			sn0 := &shardSnap{id: shardmap.DataShardID(1), view: &hookView{}}
			sn1 := &shardSnap{id: shardmap.DataShardID(2), view: &hookView{}}
			mv := newExpiryMultiView(t, parent, sn0, sn1)

			getView := func(s *shardSnap) (scanner, error) { return s.view, nil }
			if err := emitChunks(mv.ctx, mv.acct.Check, sn0, nil, nil, getView, noop); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("emitChunks = %v, want context.DeadlineExceeded", err)
			}
			if err := mv.scanSingleReverseWith(sn0, nil, nil, noop, getView); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("scanSingleReverseWith = %v, want context.DeadlineExceeded", err)
			}
			if err := mv.scanMerged([]*shardSnap{sn0, sn1}, nil, nil, noop, getView); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("scanMerged = %v, want context.DeadlineExceeded", err)
			}
			sh := openTestShard{id: shardmap.DataShardID(3), journal: openTestJournal{}, storage: &hookStorage{}}
			if err := scanTempShard(mv.ctx, mv.acct, nil, sh, nil, nil, noop); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("scanTempShard = %v, want context.DeadlineExceeded", err)
			}
			if _, err := openShardSnapshot(mv.ctx, sh, 0); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("openShardSnapshot = %v, want context.DeadlineExceeded", err)
			}
		})
	})
}
