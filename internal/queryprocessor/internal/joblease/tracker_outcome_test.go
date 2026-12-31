package joblease

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type countingView struct {
	View
	scans *atomic.Int64
}

func (v countingView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	v.scans.Add(1)
	return v.View.Scan(lower, upper, fn)
}

func TestUnknownOutcomeThatNeverCommitsAndVariants(t *testing.T) {
	t.Run("absent_at_lsn_10_keeps_at_9_and_deletes_at_10", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 10
			meta := newSettlementMeta()
			var viewLSN atomic.Uint64
			viewLSN.Store(9)
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				return memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}}, nil
			}, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v), want (false, nil)", owed, err)
			}
			wakes.Store(0)
			syncBefore := meta.syncCount()

			reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 1), []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
				t.Fatal(err)
			}
			if got := wakes.Load(); got != 1 {
				t.Fatalf("wakes after OutcomeUnknown = %d, want 1", got)
			}
			owed, err := tr.Settle(t.Context())
			if err != nil || !owed {
				t.Fatalf("Settle at LSN 9 = (%t, %v), want (true, nil)", owed, err)
			}
			if meta.syncCount() != syncBefore+1 {
				t.Fatalf("Settle at LSN 9 did not sync Meta: %d -> %d", syncBefore, meta.syncCount())
			}
			if _, ok := meta.hasLease(tblID); !ok {
				t.Fatal("Settle at LSN 9 deleted lease for undecided entry at LSN 10")
			}

			viewLSN.Store(10)
			owed, err = tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("Settle at LSN 10 = (%t, %v), want (false, nil)", owed, err)
			}
			if _, ok := meta.hasLease(tblID); ok {
				t.Fatal("Settle at LSN 10 kept lease for entry that never committed")
			}
			tr.mu.Lock()
			slots := len(tr.slots)
			tr.mu.Unlock()
			if slots != 0 {
				t.Fatalf("slots left after pruning undecided entry = %d, want 0", slots)
			}
		})
	})

	t.Run("present_at_lsn_10_keeps_lease", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 10
			j := makeJobID(t, 2)
			meta := newSettlementMeta()
			var viewLSN atomic.Uint64
			viewLSN.Store(9)
			var present atomic.Bool
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				if present.Load() {
					return activeDMLViewAt(t, logentry.LSN(viewLSN.Load()), 1, j), nil
				}
				return memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}}, nil
			}, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v)", owed, err)
			}
			wakes.Store(0)

			reg, err := tr.BeginRegistration(t.Context(), j, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			ep, _ := reg.Epoch(tblID)
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
				t.Fatal(err)
			}
			if wakes.Load() != 1 {
				t.Fatalf("wakes = %d, want 1", wakes.Load())
			}
			viewLSN.Store(10)
			present.Store(true)
			owed, err := tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("Settle with job present at LSN 10 = (%t, %v), want (false, nil)", owed, err)
			}
			if got, ok := meta.hasLease(tblID); !ok || got != ep {
				t.Fatalf("lease = (%d, %t), want (%d, true)", got, ok, ep)
			}
		})
	})

	t.Run("two_tables_marks_dirty_once_and_prunes_both", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			meta := newSettlementMeta()
			var viewLSN atomic.Uint64
			viewLSN.Store(9)
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				return memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}}, nil
			}, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v)", owed, err)
			}
			wakes.Store(0)
			dirtyBefore := trackerDirtyGen(tr)

			reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 3), []ids.ObjectID{20, 30})
			if err != nil {
				t.Fatal(err)
			}
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
				t.Fatal(err)
			}
			// Two Acquisitions bumped dirtyGen? No, Acquire does not bump dirtyGen on success;
			// Resolve bumps dirtyGen exactly once for both tables combined.
			if got := trackerDirtyGen(tr) - dirtyBefore; got != 1 {
				t.Fatalf("dirtyGen delta for 2-table OutcomeUnknown = %d, want 1", got)
			}
			if got := wakes.Load(); got != 1 {
				t.Fatalf("wakes for 2-table OutcomeUnknown = %d, want 1", got)
			}
			owed, err := tr.Settle(t.Context())
			if err != nil || !owed {
				t.Fatalf("Settle at LSN 9 = (%t, %v), want (true, nil)", owed, err)
			}
			if _, ok1 := meta.hasLease(20); !ok1 {
				t.Fatal("table 20 lease dropped at LSN 9")
			}
			if _, ok2 := meta.hasLease(30); !ok2 {
				t.Fatal("table 30 lease dropped at LSN 9")
			}
			viewLSN.Store(10)
			owed, err = tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("Settle at LSN 10 = (%t, %v), want (false, nil)", owed, err)
			}
			if _, ok1 := meta.hasLease(20); ok1 {
				t.Fatal("table 20 lease remained at LSN 10")
			}
			if _, ok2 := meta.hasLease(30); ok2 {
				t.Fatal("table 30 lease remained at LSN 10")
			}
		})
	})

	t.Run("sibling_job_of_another_tenant_keeps_lease", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 40
			jSib := makeJobID(t, 4)
			jUnk := makeJobID(t, 5)
			meta := newSettlementMeta()
			var viewLSN atomic.Uint64
			viewLSN.Store(9)
			tnSib := keyspace.ForTenant(1, "tenant_a")
			kSib, err := keyspace.ActiveDmlJobKey(tnSib, jSib)
			if err != nil {
				t.Fatal(err)
			}
			var viewHasSib atomic.Bool
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				if !viewHasSib.Load() {
					return memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}}, nil
				}
				sc := jobfmt.DMLSingleTenant{
					Tenant:                jobfmt.JobTenantRef{TypeID: 1, ID: "tenant_a", TypeName: opt.None[string]()},
					Registration:          jobfmt.DMLRegistrationUnbound{},
					LeaseEpoch:            1,
					CredentialTenantBound: false,
				}
				return memView{
					lsn:  logentry.LSN(viewLSN.Load()),
					data: map[string][]byte{string(kSib): encodeActiveDML(t, jSib, sc, jobfmt.DMLUpdate{}, tblID, 0, 0)},
				}, nil
			}, nil)
			rSib, err := tr.BeginRegistration(t.Context(), jSib, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			viewHasSib.Store(true)
			if err := rSib.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
				t.Fatal(err)
			}
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v)", owed, err)
			}

			rUnk, err := tr.BeginRegistration(t.Context(), jUnk, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			ep, _ := rUnk.Epoch(tblID)
			if err := rUnk.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
				t.Fatal(err)
			}
			// Sibling finishes while jUnk is undecided; lease must stay.
			if err := tr.ReleaseJob(t.Context(), jSib, []ids.ObjectID{tblID}, nil); err != nil {
				t.Fatal(err)
			}
			if got, ok := meta.hasLease(tblID); !ok || got != ep {
				t.Fatalf("lease after sibling release = (%d, %t), want (%d, true)", got, ok, ep)
			}
			// Re-add sibling to view at LSN 10 and confirm jUnk clears while sibling keeps lease.
			viewLSN.Store(10)
			owed, err := tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("Settle at LSN 10 = (%t, %v), want (false, nil)", owed, err)
			}
			if got, ok := meta.hasLease(tblID); !ok || got != ep {
				t.Fatalf("lease with live sibling at LSN 10 = (%d, %t), want (%d, true)", got, ok, ep)
			}
			tr.mu.Lock()
			_, stillUndecided := tr.slots[tblID].undecidedJobs[jUnk]
			_, sibLive := tr.slots[tblID].committedJobs[jSib]
			tr.mu.Unlock()
			if stillUndecided || !sibLive {
				t.Fatalf("after Settle at LSN 10: stillUndecided=%t sibLive=%t, want false/true", stillUndecided, sibLive)
			}
		})
	})

	t.Run("released_before_resolve_does_not_resurrect_and_marks_dirty_once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 45
			j := makeJobID(t, 6)
			meta := newSettlementMeta()
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				return memView{lsn: 9, data: map[string][]byte{}}, nil
			}, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v)", owed, err)
			}
			reg, err := tr.BeginRegistration(t.Context(), j, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := tr.ReleaseJob(t.Context(), j, []ids.ObjectID{tblID}, nil); err != nil {
				t.Fatal(err)
			}
			wakes.Store(0)
			dirtyBefore := trackerDirtyGen(tr)
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
				t.Fatal(err)
			}
			if got := trackerDirtyGen(tr) - dirtyBefore; got != 1 {
				t.Fatalf("dirtyGen delta = %d, want 1", got)
			}
			if got := wakes.Load(); got != 1 {
				t.Fatalf("wakes = %d, want 1", got)
			}
			if _, ok := meta.hasLease(tblID); ok {
				t.Fatal("released-before-Resolve job resurrected lease")
			}
		})
	})

	t.Run("no_lsn_outcome_unknown_lifecycle", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const tblID ids.ObjectID = 10
			jNoLSN := makeJobID(t, 7)
			jSib := makeJobID(t, 8)
			meta := newSettlementMeta()
			var showJob atomic.Bool
			var wakes atomic.Int32
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				if showJob.Load() {
					return activeDMLViewAt(t, 100, 1, jNoLSN), nil
				}
				return memView{lsn: 100, data: map[string][]byte{}}, nil
			}, func() { wakes.Add(1) })
			if owed, err := tr.Settle(t.Context()); err != nil || owed {
				t.Fatalf("initial Settle = (%t, %v)", owed, err)
			}
			wakes.Store(0)

			// 1. No-LSN unknown marks dirty once, Settle runs once and goes idle while keeping lease.
			reg, err := tr.BeginRegistration(t.Context(), jNoLSN, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.Ticket{})); err != nil {
				t.Fatal(err)
			}
			if wakes.Load() != 1 {
				t.Fatalf("no-LSN OutcomeUnknown wakes = %d, want 1", wakes.Load())
			}
			owed, err := tr.Settle(t.Context())
			if err != nil || owed {
				t.Fatalf("no-LSN Settle = (%t, %v), want (false, nil)", owed, err)
			}
			if _, ok := meta.hasLease(tblID); !ok {
				t.Fatal("no-LSN undecided lease was dropped by Settle")
			}

			// 2. Sibling abort/release leaves lease held.
			rSib, err := tr.BeginRegistration(t.Context(), jSib, []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := rSib.Resolve(t.Context(), commitrequest.OutcomeAborted{}); err != nil {
				t.Fatal(err)
			}
			if _, ok := meta.hasLease(tblID); !ok {
				t.Fatal("sibling abort dropped no-LSN undecided lease")
			}

			// 3. Observation in 0x2a moves it from undecidedJobs to committedJobs.
			showJob.Store(true)
			if _, err := tr.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			tr.mu.Lock()
			_, inUndecided := tr.slots[tblID].undecidedJobs[jNoLSN]
			_, inCommitted := tr.slots[tblID].committedJobs[jNoLSN]
			tr.mu.Unlock()
			if inUndecided || !inCommitted {
				t.Fatalf("after observation: undecided=%t committed=%t, want false/true", inUndecided, inCommitted)
			}

			// 4. Explicit ReleaseJob removes lease.
			if err := tr.ReleaseJob(t.Context(), jNoLSN, []ids.ObjectID{tblID}, nil); err != nil {
				t.Fatal(err)
			}
			if _, ok := meta.hasLease(tblID); ok {
				t.Fatal("explicit ReleaseJob left lease")
			}

			// 5. Reset discards no-LSN undecided job.
			showJob.Store(false)
			regReset, err := tr.BeginRegistration(t.Context(), makeJobID(t, 9), []ids.ObjectID{tblID})
			if err != nil {
				t.Fatal(err)
			}
			if err := regReset.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.Ticket{})); err != nil {
				t.Fatal(err)
			}
			tr.Reset()
			tr.mu.Lock()
			slotCount := len(tr.slots)
			tr.mu.Unlock()
			if slotCount != 0 {
				t.Fatalf("slots after Reset = %d, want 0", slotCount)
			}
		})
	})
}

func TestAbortedRegistrationReleaseFailsOnceThenSettleDeletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tblID ids.ObjectID = 77
		meta := newSettlementMeta()
		relErr := errors.New("transient release failure")
		var failedOnce atomic.Bool
		meta.onRelease = func(_ context.Context, id ids.ObjectID, _ ids.ShardID, ep ids.LeaseEpoch) error {
			if failedOnce.CompareAndSwap(false, true) {
				return relErr
			}
			meta.mu.Lock()
			defer meta.mu.Unlock()
			if meta.leases[id] == ep {
				delete(meta.leases, id)
			}
			return nil
		}
		var wakes atomic.Int32
		tr := NewTracker("shard_1", false, meta, emptyView, func() { wakes.Add(1) })
		if owed, err := tr.Settle(t.Context()); err != nil || owed {
			t.Fatalf("initial Settle = (%t, %v)", owed, err)
		}
		wakes.Store(0)
		reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, 12), []ids.ObjectID{tblID})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.Resolve(t.Context(), commitrequest.OutcomeAborted{}); !errors.Is(err, relErr) {
			t.Fatalf("Resolve err = %v, want %v", err, relErr)
		}
		if wakes.Load() != 1 {
			t.Fatalf("wakes after failed Release = %d, want 1", wakes.Load())
		}
		owed, err := tr.Settle(t.Context())
		if err != nil || owed {
			t.Fatalf("Settle after failed Release = (%t, %v), want (false, nil)", owed, err)
		}
		if _, ok := meta.hasLease(tblID); ok {
			t.Fatal("lease survived Settle after single Release failure")
		}
	})
}

func (m *settlementMeta) syncCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncCalls
}

func (m *settlementMeta) resetSyncCount() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncCalls = 0
}

func (m *settlementMeta) leaseCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.leases)
}

func trackerDirtyGen(tr *Tracker) uint64 {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.dirtyGen
}

func TestWorkmeterUndecidedRegistrationBurst(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	workmeter.Check(t, "undecided_burst_view_scans", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		var got uint64
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			meta := newSettlementMeta()
			var (
				viewLSN     atomic.Uint64
				scans       atomic.Int64
				passes      atomic.Int64
				wakeCalls   atomic.Int64
				lastOwed    atomic.Bool
				burstActive atomic.Bool
				wakePending atomic.Bool
				taskPtr     atomic.Pointer[background.Task]
			)
			viewLSN.Store(9)
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				return countingView{
					View:  memView{lsn: logentry.LSN(viewLSN.Load()), data: map[string][]byte{}},
					scans: &scans,
				}, nil
			}, func() {
				wakeCalls.Add(1)
				if burstActive.Load() {
					wakePending.Store(true)
					return
				}
				if tk := taskPtr.Load(); tk != nil {
					tk.Wake()
				}
			})
			task := ex.Register("joblease_settle", background.Maintenance, func(ctx context.Context) (background.Next, error) {
				passes.Add(1)
				owed, err := tr.Settle(ctx)
				if err != nil {
					return background.Idle(), err
				}
				lastOwed.Store(owed)
				if owed {
					return background.After(100 * time.Millisecond), nil
				}
				return background.Idle(), nil
			}, func(err error) {
				t.Errorf("settlement task failed: %v", err)
			})
			t.Cleanup(func() { _ = task.Close() })
			taskPtr.Store(task)

			// Start clean and drain initial discovery before resetting counters.
			task.Wake()
			backgroundtest.RunFor(t, ex, clk, 0)
			if scans.Load() == 0 || meta.syncCount() == 0 || lastOwed.Load() {
				t.Fatalf("initial discovery did not run cleanly: scans=%d syncs=%d owed=%t", scans.Load(), meta.syncCount(), lastOwed.Load())
			}
			scans.Store(0)
			passes.Store(0)
			wakeCalls.Store(0)
			meta.resetSyncCount()

			// Hold worker wake delivery outside Tracker locks until all n registrations complete.
			burstActive.Store(true)
			for i := range n {
				tblID := ids.ObjectID(100 + i)
				reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, byte(i+1)), []ids.ObjectID{tblID})
				if err != nil {
					t.Fatal(err)
				}
				if err := reg.Resolve(t.Context(), commitrequest.OutcomeUnknownOf(logentry.NewTicket(1, 10))); err != nil {
					t.Fatal(err)
				}
			}
			burstActive.Store(false)
			if wakePending.Swap(false) {
				task.Wake()
			}

			// Pass 1 sees lagging viewLSN=9 < entryLSN=10: keep every lease and stay owed.
			backgroundtest.RunFor(t, ex, clk, 0)
			if gotScans, gotSyncs := scans.Load(), meta.syncCount(); gotScans != 1 || gotSyncs != 1 || !lastOwed.Load() {
				t.Fatalf("n=%d pass 1: scans=%d syncs=%d owed=%t, want 1/1/true", n, gotScans, gotSyncs, lastOwed.Load())
			}
			if gotLeases := meta.leaseCount(); gotLeases != n {
				t.Fatalf("n=%d pass 1 leases = %d, want %d", n, gotLeases, n)
			}

			// Advance to covering viewLSN=10 and run the single 100ms retry.
			viewLSN.Store(10)
			backgroundtest.RunFor(t, ex, clk, 100*time.Millisecond)
			if gotScans, gotSyncs := scans.Load(), meta.syncCount(); gotScans != 2 || gotSyncs != 2 || lastOwed.Load() {
				t.Fatalf("n=%d pass 2: scans=%d syncs=%d owed=%t, want 2/2/false", n, gotScans, gotSyncs, lastOwed.Load())
			}
			if gotLeases := meta.leaseCount(); gotLeases != 0 {
				t.Fatalf("n=%d pass 2 leases = %d, want 0", n, gotLeases)
			}
			tr.mu.Lock()
			slotsLeft := len(tr.slots)
			tr.mu.Unlock()
			if slotsLeft != 0 {
				t.Fatalf("n=%d pass 2 slots = %d, want 0", n, slotsLeft)
			}

			// Confirm the worker went idle after pass 2.
			backgroundtest.RunFor(t, ex, clk, 500*time.Millisecond)
			if gotScans, gotSyncs, gotPasses := scans.Load(), meta.syncCount(), passes.Load(); gotScans != 2 || gotSyncs != 2 || gotPasses != 2 {
				t.Fatalf("n=%d after idle: scans=%d syncs=%d passes=%d, want 2/2/2", n, gotScans, gotSyncs, gotPasses)
			}
			got = uint64(scans.Load())
		})
		return got
	})
}

func TestWorkmeterCommittedRegistrationBurst(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	workmeter.Check(t, "committed_burst_passes", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		var got uint64
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			meta := newSettlementMeta()
			var (
				scans     atomic.Int64
				passes    atomic.Int64
				wakeCalls atomic.Int64
				taskPtr   atomic.Pointer[background.Task]
			)
			tr := NewTracker("shard_1", false, meta, func(context.Context) (View, error) {
				return countingView{
					View:  memView{lsn: 10, data: map[string][]byte{}},
					scans: &scans,
				}, nil
			}, func() {
				wakeCalls.Add(1)
				if tk := taskPtr.Load(); tk != nil {
					tk.Wake()
				}
			})
			task := ex.Register("joblease_settle", background.Maintenance, func(ctx context.Context) (background.Next, error) {
				passes.Add(1)
				owed, err := tr.Settle(ctx)
				if err != nil {
					return background.Idle(), err
				}
				if owed {
					return background.After(100 * time.Millisecond), nil
				}
				return background.Idle(), nil
			}, func(err error) {
				t.Errorf("settlement task failed: %v", err)
			})
			t.Cleanup(func() { _ = task.Close() })
			taskPtr.Store(task)

			task.Wake()
			backgroundtest.RunFor(t, ex, clk, 0)
			scans.Store(0)
			passes.Store(0)
			wakeCalls.Store(0)
			meta.resetSyncCount()

			for i := range n {
				tblID := ids.ObjectID(200 + i)
				reg, err := tr.BeginRegistration(t.Context(), makeJobID(t, byte(i+1)), []ids.ObjectID{tblID})
				if err != nil {
					t.Fatal(err)
				}
				if err := reg.Resolve(t.Context(), commitrequest.OutcomeCommitted{}); err != nil {
					t.Fatal(err)
				}
			}
			backgroundtest.RunFor(t, ex, clk, time.Second)
			if passes.Load() != 0 || wakeCalls.Load() != 0 || scans.Load() != 0 || meta.syncCount() != 0 {
				t.Fatalf("n=%d clean commits woke worker: passes=%d wakes=%d scans=%d syncs=%d, want all 0",
					n, passes.Load(), wakeCalls.Load(), scans.Load(), meta.syncCount())
			}
			if gotLeases := meta.leaseCount(); gotLeases != n {
				t.Fatalf("n=%d clean commit leases = %d, want %d", n, gotLeases, n)
			}
			tr.mu.Lock()
			committedTables := 0
			for i := range n {
				tblID := ids.ObjectID(200 + i)
				if sl := tr.slots[tblID]; sl != nil && len(sl.committedJobs) == 1 {
					committedTables++
				}
			}
			tr.mu.Unlock()
			if committedTables != n {
				t.Fatalf("n=%d committed tables = %d, want %d", n, committedTables, n)
			}
			got = uint64(passes.Load())

			// Positive control: dirtying the tracker must wake and run exactly one pass.
			tr.NoteUnsettled()
			backgroundtest.RunFor(t, ex, clk, 0)
			if passes.Load() != 1 || wakeCalls.Load() != 1 || scans.Load() != 1 || meta.syncCount() != 1 {
				t.Fatalf("n=%d positive control: passes=%d wakes=%d scans=%d syncs=%d, want 1/1/1/1",
					n, passes.Load(), wakeCalls.Load(), scans.Load(), meta.syncCount())
			}
		})
		return got
	})
}
