package joblease

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type settlementMeta struct {
	mu           sync.Mutex
	nextEpoch    ids.LeaseEpoch
	leases       map[ids.ObjectID]ids.LeaseEpoch
	syncModes    []SyncMode
	syncCalls    int
	releaseCalls int

	onAcquire func(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error)
	onRelease func(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, ep ids.LeaseEpoch) error
	onSync    func(ctx context.Context, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode SyncMode) error
}

func newSettlementMeta() *settlementMeta {
	return &settlementMeta{leases: map[ids.ObjectID]ids.LeaseEpoch{}}
}

func (m *settlementMeta) ReadBound(context.Context) (ids.LeaseEpoch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.nextEpoch, nil
}

func (m *settlementMeta) Acquire(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error) {
	if m.onAcquire != nil {
		return m.onAcquire(ctx, tableID, shardID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextEpoch++
	ep := m.nextEpoch
	m.leases[tableID] = ep
	return ep, nil
}

func (m *settlementMeta) Release(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, ep ids.LeaseEpoch) error {
	m.mu.Lock()
	m.releaseCalls++
	m.mu.Unlock()
	if m.onRelease != nil {
		return m.onRelease(ctx, tableID, shardID, ep)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.leases[tableID] == ep {
		delete(m.leases, tableID)
	}
	return nil
}

func (m *settlementMeta) Sync(ctx context.Context, _ ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode SyncMode) error {
	m.mu.Lock()
	m.syncCalls++
	m.syncModes = append(m.syncModes, mode)
	hook := m.onSync
	m.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, bound, maps.Clone(active), slices.Clone(protected), mode); err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.applySyncLocked(bound, active, protected)
	return nil
}

func (m *settlementMeta) applySyncLocked(bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID) {
	for id, cur := range m.leases {
		if cur > bound {
			continue
		}
		if ep, ok := active[id]; ok {
			m.leases[id] = ep
			continue
		}
		if slices.Contains(protected, id) {
			continue
		}
		delete(m.leases, id)
	}
	for id, ep := range active {
		if ep > bound {
			continue
		}
		if _, exists := m.leases[id]; !exists {
			m.leases[id] = ep
		}
	}
}

func (m *settlementMeta) storeLease(tableID ids.ObjectID, ep ids.LeaseEpoch) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leases[tableID] = ep
	if ep > m.nextEpoch {
		m.nextEpoch = ep
	}
}

func (m *settlementMeta) hasLease(tableID ids.ObjectID) (ids.LeaseEpoch, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.leases[tableID]
	return ep, ok
}

func (m *settlementMeta) getSyncCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncCalls
}

func TestTrackerCleanOverlapWithDelayedRelease(t *testing.T) {
	for _, tc := range []struct {
		name    string
		syncErr error
	}{
		{name: "sync_a_nil", syncErr: nil},
		{name: "sync_a_error_after_write", syncErr: errors.New("late sync error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const tblID ids.ObjectID = 42
				jid := makeJobID(t, 1)
				meta := newSettlementMeta()
				meta.storeLease(tblID, 1)

				k, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
				if err != nil {
					t.Fatal(err)
				}
				recBytes := encodeActiveDML(t, jid, jobfmt.DMLGlobal{LeaseEpoch: 1}, jobfmt.DMLDelete{}, tblID, 0, 0)

				var viewNum atomic.Int32
				var wakes atomic.Int32
				aInSync := make(chan struct{})
				releaseA := make(chan struct{})

				tr := NewTracker("shard_1", true, meta, func(context.Context) (View, error) {
					if viewNum.Add(1) <= 2 {
						return memView{lsn: 1, data: map[string][]byte{string(k): recBytes}}, nil
					}
					return memView{lsn: 2, data: map[string][]byte{}}, nil
				}, func() { wakes.Add(1) })

				// Start from a completely clean worker state (dirtyGen == settledGen).
				if owed, err := tr.Settle(t.Context()); err != nil || owed {
					t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
				}
				if owed, err := tr.Settle(t.Context()); err != nil || owed {
					t.Fatalf("redundant Settle = (%t, %v), want (false, nil)", owed, err)
				}
				wakes.Store(0)

				var firstSync atomic.Bool
				meta.onSync = func(_ context.Context, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, _ SyncMode) error {
					if firstSync.CompareAndSwap(false, true) {
						close(aInSync)
						<-releaseA
						// Simulate A writing the stale 0x29 key back before returning.
						meta.mu.Lock()
						meta.applySyncLocked(bound, active, protected)
						meta.mu.Unlock()
						return tc.syncErr
					}
					return nil
				}

				// (i) Foreground Reconcile A reads job J and blocks in Sync.
				wa := testworkers.Start(1, func(int) error {
					_, rerr := tr.Reconcile(t.Context())
					return rerr
				})
				<-aInSync

				// (ii)-(iii) J's 0x2a delete applied; foreground Reconcile B sees
				// the new view, removes slot and Meta 0x29 key, and returns.
				if _, err := tr.Reconcile(t.Context()); err != nil {
					close(releaseA)
					_ = wa.Wait()
					t.Fatalf("Reconcile B: %v", err)
				}
				if _, exists := meta.hasLease(tblID); exists {
					close(releaseA)
					_ = wa.Wait()
					t.Fatal("Reconcile B did not remove Meta 0x29 key")
				}

				// (iv) A finishes last, writes 0x29 back, and exits as the last peer.
				close(releaseA)
				errA := wa.Wait()
				if tc.syncErr != nil && !errors.Is(errA, tc.syncErr) {
					t.Fatalf("Reconcile A err = %v, want %v", errA, tc.syncErr)
				}
				if tc.syncErr == nil && errA != nil {
					t.Fatalf("Reconcile A unexpected err: %v", errA)
				}
				if _, exists := meta.hasLease(tblID); !exists {
					t.Fatal("test setup did not resurrect stale 0x29 key on A's late Sync")
				}

				// (v) Delayed ReleaseJob(J) runs with reconciling==0 and no slot.
				relBefore := meta.releaseCalls
				if err := tr.ReleaseJob(t.Context(), jid, []ids.ObjectID{tblID}, nil); err != nil {
					t.Fatalf("delayed ReleaseJob: %v", err)
				}
				if meta.releaseCalls != relBefore {
					t.Fatalf("delayed ReleaseJob issued %d Meta Release calls, want 0", meta.releaseCalls-relBefore)
				}
				if wakes.Load() == 0 {
					t.Fatal("last exiting foreground peer did not wake settlement worker after overlap")
				}

				// Settle must be owed and must delete the resurrected 0x29 key.
				owed, err := tr.Settle(t.Context())
				if err != nil || owed {
					t.Fatalf("post-overlap Settle = (%t, %v), want (false, nil)", owed, err)
				}
				if _, exists := meta.hasLease(tblID); exists {
					t.Fatal("stale 0x29 key survived post-overlap Settle")
				}
			})
		})
	}
}

func TestTrackerAcquireErrorAfterMetaCommitMarksDirty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tblID ids.ObjectID = 77
		meta := newSettlementMeta()
		acqErr := errors.New("acquire response lost after commit")
		meta.onAcquire = func(_ context.Context, id ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
			meta.storeLease(id, 5)
			return 0, acqErr
		}
		var wakes atomic.Int32
		tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
		if owed, err := tr.Settle(t.Context()); err != nil || owed {
			t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
		}
		wakes.Store(0)

		if _, err := tr.BeginRegistration(t.Context(), makeJobID(t, 2), []ids.ObjectID{tblID}); !errors.Is(err, acqErr) {
			t.Fatalf("BeginRegistration err = %v, want %v", err, acqErr)
		}
		if wakes.Load() == 0 {
			t.Fatal("Acquire error did not wake settlement worker")
		}
		if _, exists := meta.hasLease(tblID); !exists {
			t.Fatal("expected fake Acquire to leave committed 0x29 key")
		}
		owed, err := tr.Settle(t.Context())
		if err != nil || owed {
			t.Fatalf("post-Acquire-error Settle = (%t, %v), want (false, nil)", owed, err)
		}
		if _, exists := meta.hasLease(tblID); exists {
			t.Fatal("Settle did not remove 0x29 key left by failed Acquire")
		}
	})
}

func TestTrackerFailedReleaseMarksDirtyAndWakes(t *testing.T) {
	t.Run("resolve_abort_release_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 11
			meta := newSettlementMeta()
			relErr := errors.New("release failed")
			meta.onRelease = func(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
				return relErr
			}
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
			}
			reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 3), []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			wakes.Store(0)
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeAborted{}); !errors.Is(err, relErr) {
				t.Fatalf("Resolve err = %v, want %v", err, relErr)
			}
			if wakes.Load() == 0 {
				t.Fatal("failed Release in Resolve did not wake settlement worker")
			}
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("Settle = (%t, %v), want (false, nil)", owed, err)
			}
			if _, exists := meta.hasLease(tblID); exists {
				t.Fatal("0x29 survived Settle after failed Release")
			}
		})
	})

	t.Run("rollback_abort_table_release_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				t1 ids.ObjectID = 10
				t2 ids.ObjectID = 20
			)
			meta := newSettlementMeta()
			failAcq := errors.New("second acquire failed")
			failRel := errors.New("rollback release failed")
			meta.onAcquire = func(_ context.Context, id ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
				if id == t2 {
					return 0, failAcq
				}
				meta.storeLease(id, 1)
				return 1, nil
			}
			meta.onRelease = func(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
				return failRel
			}
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
			}
			wakes.Store(0)
			if _, err := tr.BeginRegistration(t.Context(), makeJobID(t, 4), []ids.ObjectID{t1, t2}); !errors.Is(err, failAcq) || !errors.Is(err, failRel) {
				t.Fatalf("BeginRegistration err = %v, want join(%v, %v)", err, failAcq, failRel)
			}
			if wakes.Load() == 0 {
				t.Fatal("rollback Release failure did not wake settlement worker")
			}
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("Settle = (%t, %v), want (false, nil)", owed, err)
			}
			if _, exists := meta.hasLease(t1); exists {
				t.Fatal("t1 0x29 survived Settle after rollback release failure")
			}
		})
	})
}

func TestTrackerProtectedRegistrationPurgeAndUndecided(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tblID ids.ObjectID = 50
		jid := makeJobID(t, 5)
		meta := newSettlementMeta()
		var viewLSN atomic.Uint64
		viewLSN.Store(5)
		var wakes atomic.Int32

		tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
			return memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}}, nil
		}, func() { wakes.Add(1) })
		if owed, err := tr.Settle(t.Context()); err != nil || owed {
			t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
		}

		// Hold START registration in-flight while PURGE marks unsettled and runs eager Reconcile.
		reg, err := tr.BeginRegistration(t.Context(), jid, []ids.ObjectID{tblID})
		if err != nil {
			t.Fatal(err)
		}
		tr.NoteUnsettled()
		res, err := tr.Reconcile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, active := res.Active[tblID]; !active {
			t.Fatalf("expected active lease for in-flight registration: %+v", res)
		}
		if _, exists := meta.hasLease(tblID); !exists {
			t.Fatal("eager Reconcile speculatively released in-flight registration")
		}

		// Resolve as OutcomeUnknown with EntryLSN=10 (> viewLSN=5).
		wakes.Store(0)
		dirtyBefore := trackerDirtyGen(tr)
		if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
			t.Fatal(err)
		}
		if got := trackerDirtyGen(tr) - dirtyBefore; got != 1 {
			t.Fatalf("dirtyGen delta for OutcomeUnknown with dirtyGen > startGen = %d, want 1", got)
		}
		if got := wakes.Load(); got != 1 {
			t.Fatalf("wakes for OutcomeUnknown with dirtyGen > startGen = %d, want 1", got)
		}
		// While viewLSN=5 < EntryLSN=10, Settle keeps lease held and returns stillOwed=true.
		owed, err := tr.Settle(t.Context())
		if err != nil || !owed {
			t.Fatalf("Settle before EntryLSN = (%t, %v), want (true, nil)", owed, err)
		}
		if _, exists := meta.hasLease(tblID); !exists {
			t.Fatal("Settle speculatively released undecided job before viewLSN >= EntryLSN")
		}

		// Once viewLSN >= 10, Settle prunes undecidedJobs and removes Meta 0x29.
		viewLSN.Store(10)
		owed, err = tr.Settle(t.Context())
		if err != nil || owed {
			t.Fatalf("Settle after EntryLSN = (%t, %v), want (false, nil)", owed, err)
		}
		if _, exists := meta.hasLease(tblID); exists {
			t.Fatal("Meta 0x29 survived after undecided EntryLSN passed")
		}
		tr.mu.Lock()
		remainingSlots := len(tr.slots)
		tr.mu.Unlock()
		if remainingSlots != 0 {
			t.Fatalf("remaining local slots = %d, want 0", remainingSlots)
		}

		// OutcomeUnknown with None EntryLSN keeps slot held without spinning Settle.
		jid2 := makeJobID(t, 6)
		reg2, err := tr.BeginRegistration(t.Context(), jid2, []ids.ObjectID{tblID})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg2.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.Ticket{})); err != nil {
			t.Fatal(err)
		}
		tr.NoteUnsettled()
		owed, err = tr.Settle(t.Context())
		if err != nil || owed {
			t.Fatalf("Settle with None-LSN undecided job = (%t, %v), want (false, nil)", owed, err)
		}
		if _, exists := meta.hasLease(tblID); !exists {
			t.Fatal("Settle dropped None-LSN undecided job without ReleaseJob")
		}
		tr.NoteJobLeft(jid2, []ids.ObjectID{tblID})
		owed, err = tr.Settle(t.Context())
		if err != nil || owed {
			t.Fatalf("Settle after NoteJobLeft = (%t, %v), want (false, nil)", owed, err)
		}
		if _, exists := meta.hasLease(tblID); exists {
			t.Fatal("Meta 0x29 survived NoteJobLeft + Settle")
		}
	})
}

func TestTrackerPeerCoalescingOverVirtualMinutes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		holdAt    string
		releaseAs string
	}{
		{name: "before_scan_success", holdAt: "view", releaseAs: "ok"},
		{name: "in_sync_success", holdAt: "sync", releaseAs: "ok"},
		{name: "in_sync_error", holdAt: "sync", releaseAs: "err"},
		{name: "in_sync_reset", holdAt: "sync", releaseAs: "reset"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const tblID ids.ObjectID = 88
				meta := newSettlementMeta()
				meta.storeLease(tblID, 3)

				entered := make(chan struct{})
				release := make(chan struct{})
				var heldOnce atomic.Bool
				var wakes atomic.Int32
				relErr := errors.New("foreground sync failed")

				meta.onSync = func(context.Context, ids.LeaseEpoch, map[ids.ObjectID]ids.LeaseEpoch, []ids.ObjectID, SyncMode) error {
					if tc.holdAt == "sync" && heldOnce.CompareAndSwap(false, true) {
						close(entered)
						<-release
						if tc.releaseAs == "err" {
							return relErr
						}
					}
					return nil
				}
				tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
					if tc.holdAt == "view" && heldOnce.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
					return memView{lsn: 1, data: map[string][]byte{}}, nil
				}, func() { wakes.Add(1) })

				fg := testworkers.Start(1, func(int) error {
					_, rerr := tr.Reconcile(t.Context())
					return rerr
				})
				<-entered

				syncsBefore := meta.getSyncCalls()
				clk := clock.NewVirtual(clock.Real{})
				// Repeated Settle calls across 3 virtual minutes coalesce without scanning or calling Meta.
				for range 30 {
					owed, serr := tr.Settle(t.Context())
					if serr != nil || !owed {
						close(release)
						_ = fg.Wait()
						t.Fatalf("coalesced Settle = (%t, %v), want (true, nil)", owed, serr)
					}
					if _, err := clk.Advance(6 * time.Second); err != nil {
						close(release)
						_ = fg.Wait()
						t.Fatalf("clk.Advance: %v", err)
					}
				}
				if got := meta.getSyncCalls(); got != syncsBefore {
					close(release)
					_ = fg.Wait()
					t.Fatalf("worker ran %d redundant Sync calls while activePeers > 0", got-syncsBefore)
				}

				if tc.releaseAs == "reset" {
					tr.Reset()
				} else {
					// Dirty the tracker while foreground peer holds Reconcile so exit wakes worker.
					tr.NoteUnsettled()
				}
				wakes.Store(0)
				close(release)
				fgErr := fg.Wait()
				if tc.releaseAs == "err" && !errors.Is(fgErr, relErr) {
					t.Fatalf("fg err = %v, want %v", fgErr, relErr)
				}
				if tc.releaseAs == "reset" && !errors.Is(fgErr, ErrTrackerReset) {
					t.Fatalf("fg err = %v, want ErrTrackerReset", fgErr)
				}
				if tc.releaseAs != "reset" && wakes.Load() == 0 {
					t.Fatal("last exiting foreground peer did not wake worker when dirtyGen > settledGen")
				}

				owed, serr := tr.Settle(t.Context())
				if serr != nil || owed {
					t.Fatalf("post-release Settle = (%t, %v), want (false, nil)", owed, serr)
				}
				if _, exists := meta.hasLease(tblID); exists {
					t.Fatal("stale 0x29 key survived post-release Settle")
				}
			})
		})
	}
}

func TestTrackerCrossTermMixedErrorAndCooperativeScanCancel(t *testing.T) {
	for _, syncErr := range []error{nil, vfs.ErrStalled} {
		name := "nil_sync"
		if syncErr != nil {
			name = "fatal_sync"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const tblID ids.ObjectID = 91
				meta := newSettlementMeta()
				meta.storeLease(tblID, 1)
				inSync := make(chan struct{})
				release := make(chan struct{})
				var holdFirst atomic.Bool
				var wakes atomic.Int32

				meta.onSync = func(_ context.Context, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, _ SyncMode) error {
					if holdFirst.CompareAndSwap(false, true) {
						close(inSync)
						<-release
						// Simulate term 1 writing stale key after term 2 already settled.
						meta.storeLease(tblID, 1)
						if syncErr != nil {
							return syncErr
						}
						meta.mu.Lock()
						meta.applySyncLocked(bound, active, protected)
						meta.mu.Unlock()
					}
					return nil
				}
				tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
				t1 := testworkers.Start(1, func(int) error {
					_, rerr := tr.Reconcile(t.Context())
					return rerr
				})
				<-inSync

				// Lose and regain leadership: Reset starts term 2, which settles cleanly.
				tr.Reset()
				owed, err := tr.Settle(t.Context())
				if err != nil || owed {
					close(release)
					_ = t1.Wait()
					t.Fatalf("term 2 Settle = (%t, %v), want (false, nil)", owed, err)
				}
				wakes.Store(0)
				close(release)
				err1 := t1.Wait()
				if !errors.Is(err1, ErrTrackerReset) {
					t.Fatalf("term 1 err = %v, want ErrTrackerReset", err1)
				}
				if syncErr != nil && !errors.Is(err1, syncErr) {
					t.Fatalf("term 1 err = %v, want joined %v", err1, syncErr)
				}
				if wakes.Load() == 0 {
					t.Fatal("late cross-term Sync return did not wake term 2 worker")
				}
				owed, err = tr.Settle(t.Context())
				if err != nil || owed {
					t.Fatalf("term 2 re-Settle = (%t, %v), want (false, nil)", owed, err)
				}
				if _, exists := meta.hasLease(tblID); exists {
					t.Fatal("stale 0x29 written by late term 1 Sync survived term 2 re-Settle")
				}
			})
		})
	}

	t.Run("scan_respects_ctx_cancel_and_corrupt_record_carries_job_id", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		jid := makeJobID(t, 9)
		k, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		var rowsSeen int
		cancelingView := func(context.Context) (View, error) {
			return &callbackView{
				scanFn: func(fn func(key, value []byte) error) error {
					rowsSeen++
					if err := fn(k, []byte{0xff}); err != nil {
						return err
					}
					rowsSeen++
					return fn(k, []byte{0xff})
				},
			}, nil
		}
		// Cancel before first row -> ctx.Canceled, never calls CorruptRecordError or Sync.
		cancel()
		meta := newSettlementMeta()
		tr := NewTracker("shard_1", true, meta, cancelingView, nil)
		if _, err := tr.Reconcile(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Reconcile canceled during scan err = %v, want context.Canceled", err)
		}
		if meta.getSyncCalls() != 0 {
			t.Fatalf("canceled scan called Meta.Sync %d times", meta.getSyncCalls())
		}

		// Corrupt value with decoded key -> *CorruptRecordError with JobID matching ErrCorruptRecord.
		tr2 := NewTracker("shard_1", true, meta, cancelingView, nil)
		_, cerr := tr2.Reconcile(t.Context())
		cre, ok := errors.AsType[*CorruptRecordError](cerr)
		if !ok || !errors.Is(cerr, ErrCorruptRecord) {
			t.Fatalf("corrupt 0x2a Reconcile err = %T (%v), want *CorruptRecordError matching ErrCorruptRecord", cerr, cerr)
		}
		gotJob, hasJob := cre.JobID.Get()
		if !hasJob || gotJob != jid {
			t.Fatalf("CorruptRecordError.JobID = (%v, %t), want (%s, true)", gotJob, hasJob, jid)
		}
		_ = rowsSeen
	})
}

type callbackView struct {
	scanFn func(fn func(key, value []byte) error) error
}

func (v *callbackView) LSN() logentry.LSN                                        { return 1 }
func (v *callbackView) Get([]byte) ([]byte, bool, error)                         { return nil, false, nil }
func (v *callbackView) Scan(_, _ []byte, fn func(key, value []byte) error) error { return v.scanFn(fn) }

func TestTrackerCrossTermAcquireErrorAndReleaseErrorMarkDirty(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failAcq   bool
		wantCause error
	}{
		{name: "acquire_error", failAcq: true, wantCause: errors.New("acquire lost after meta commit")},
		{name: "release_error", failAcq: false, wantCause: errors.New("compensating release failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const tblID ids.ObjectID = 93
				meta := newSettlementMeta()
				entered := make(chan struct{})
				release := make(chan struct{})
				var wakes atomic.Int32

				meta.onAcquire = func(_ context.Context, id ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
					close(entered)
					<-release
					// Store key with epoch > term 2's ReadBound (0).
					meta.storeLease(id, 5)
					if tc.failAcq {
						return 0, tc.wantCause
					}
					return 5, nil
				}
				meta.onRelease = func(context.Context, ids.ObjectID, ids.ShardID, ids.LeaseEpoch) error {
					return tc.wantCause
				}

				tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
				if owed, err := tr.Settle(t.Context()); err != nil || owed {
					t.Fatalf("term 1 initial Settle = (%t, %v), want (false, nil)", owed, err)
				}
				regWorker := testworkers.Start(1, func(int) error {
					_, err := tr.BeginRegistration(t.Context(), makeJobID(t, 21), []ids.ObjectID{tblID})
					return err
				})
				<-entered

				// Lose and regain leadership: term 2 settles cleanly before term 1 Acquire returns.
				tr.Reset()
				owed, err := tr.Settle(t.Context())
				if err != nil || owed {
					close(release)
					_ = regWorker.Wait()
					t.Fatalf("term 2 clean Settle = (%t, %v), want (false, nil)", owed, err)
				}
				wakes.Store(0)
				syncsBefore := meta.getSyncCalls()
				close(release)
				regErr := regWorker.Wait()
				if !errors.Is(regErr, ErrTrackerReset) || !errors.Is(regErr, tc.wantCause) {
					t.Fatalf("BeginRegistration err = %v, want join(ErrTrackerReset, %v)", regErr, tc.wantCause)
				}
				if wakes.Load() == 0 {
					t.Fatal("cross-term Acquire/Release error did not wake term 2 worker")
				}
				owed, err = tr.Settle(t.Context())
				if err != nil || owed {
					t.Fatalf("term 2 re-Settle = (%t, %v), want (false, nil)", owed, err)
				}
				if meta.getSyncCalls() != syncsBefore+1 {
					t.Fatalf("term 2 re-Settle syncCalls %d -> %d, want +1", syncsBefore, meta.getSyncCalls())
				}
				if _, exists := meta.hasLease(tblID); exists {
					t.Fatal("stranded 0x29 key survived term 2 re-Settle")
				}
			})
		})
	}
}

func TestTrackerUnresolvedGuardsAcquiringInflightAndTouchDuringScan(t *testing.T) {
	t.Run("acquiring_slot_keeps_settle_owed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 61
			meta := newSettlementMeta()
			acqEntered := make(chan struct{})
			acqRelease := make(chan struct{})
			meta.onAcquire = func(_ context.Context, id ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
				close(acqEntered)
				<-acqRelease
				meta.storeLease(id, 1)
				return 1, nil
			}
			tr := NewTracker("shard_1", false, meta, emptyView, nil)
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
			}
			var reg *Registration
			w := testworkers.Start(1, func(int) error {
				var err error
				reg, err = tr.BeginRegistration(t.Context(), makeJobID(t, 31), []ids.ObjectID{tblID})
				return err
			})
			<-acqEntered
			// Mark unsettled while slot.acquiring is true; Settle must stay owed.
			tr.NoteUnsettled()
			owed, err := tr.Settle(t.Context())
			if err != nil || !owed {
				close(acqRelease)
				_ = w.Wait()
				t.Fatalf("Settle during acquiring = (%t, %v), want (true, nil)", owed, err)
			}
			close(acqRelease)
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
				t.Fatal(err)
			}
			owed, err = tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("post-abort Settle = (%t, %v), want (false, nil)", owed, err)
			}
		})
	})

	t.Run("inflight_slot_keeps_settle_owed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 62
			meta := newSettlementMeta()
			tr := NewTracker("shard_1", false, meta, emptyView, nil)
			reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 32), []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			// Mark unsettled while inflightJobs is held (acquiring is false).
			tr.NoteUnsettled()
			owed, err := tr.Settle(t.Context())
			if err != nil || !owed {
				_ = reg.Resolve(t.Context(), commitrequest.OutcomeAborted{})
				t.Fatalf("Settle during inflightJobs = (%t, %v), want (true, nil)", owed, err)
			}
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
				t.Fatal(err)
			}
			owed, err = tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("post-Resolve Settle = (%t, %v), want (false, nil)", owed, err)
			}
		})
	})

	t.Run("touch_during_scan_keeps_settle_owed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 63
			meta := newSettlementMeta()
			viewEntered := make(chan struct{})
			viewRelease := make(chan struct{})
			var holdOnce atomic.Bool
			var armHold atomic.Bool

			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				if armHold.Load() && holdOnce.CompareAndSwap(false, true) {
					close(viewEntered)
					<-viewRelease
				}
				return memView{lsn: 1, data: map[string][]byte{}}, nil
			}, nil)
			// Establish a cached epoch for tblID so J2 hits slot.epoch without
			// calling Acquire (so dirtyGen stays equal to snapGen).
			reg1, err := tr.BeginRegistration(t.Context(), makeJobID(t, 33), []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := reg1.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
				t.Fatal(err)
			}
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("baseline Settle = (%t, %v), want (false, nil)", owed, err)
			}
			// Mark dirty once so Settle enters openView and pauses during scan.
			tr.NoteUnsettled()
			armHold.Store(true)
			var settleOwed bool
			sw := testworkers.Start(1, func(int) error {
				var serr error
				settleOwed, serr = tr.Settle(t.Context())
				return serr
			})
			<-viewEntered
			// Touch tblID via a cached-epoch registration while Settle scans;
			// neither acquireTable nor Resolve calls markDirtyLocked because
			// dirtyGen == startGen, so only t.touched keeps Settle owed.
			reg2, err := tr.BeginRegistration(t.Context(), makeJobID(t, 34), []ids.ObjectID{tblID})
			if err != nil {
				close(viewRelease)
				_ = sw.Wait()
				t.Fatal(err)
			}
			if err := reg2.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
				close(viewRelease)
				_ = sw.Wait()
				t.Fatal(err)
			}
			close(viewRelease)
			if err := sw.Wait(); err != nil {
				t.Fatal(err)
			}
			if !settleOwed {
				t.Fatal("Settle advanced settledGen despite touch during scan")
			}
			owed, err := tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("follow-up clean Settle = (%t, %v), want (false, nil)", owed, err)
			}
		})
	})
}

func TestResolveCommittedWithDirtyGenPastStartGenWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tblID ids.ObjectID = 71
		meta := newSettlementMeta()
		var wakes atomic.Int32
		tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
		if owed, err := tr.Settle(t.Context()); err != nil || owed {
			t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
		}
		reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 41), []ids.ObjectID{tblID})
		if err != nil {
			t.Fatal(err)
		}
		// Advance dirtyGen strictly past reg.startGen while reg is in flight.
		tr.NoteUnsettled()
		wakes.Store(0)
		dirtyBefore := trackerDirtyGen(tr)
		if err := reg.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
			t.Fatal(err)
		}
		if got := trackerDirtyGen(tr) - dirtyBefore; got != 1 {
			t.Fatalf("dirtyGen delta on committed Resolve with dirtyGen > startGen = %d, want 1", got)
		}
		if got := wakes.Load(); got != 1 {
			t.Fatalf("wakes on committed Resolve with dirtyGen > startGen = %d, want 1", got)
		}
	})
}
