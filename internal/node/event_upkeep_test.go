package node

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

const testNodeTenantType ids.TenantTypeID = 100

func createEvent(t *testing.T, n *Node, name string, def catalog.Event) catalog.ObjectID {
	t.Helper()
	id, err := n.metaAdj.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	def.ID = catalog.ObjectID(id)
	target, err := catalog.EncodeNameTarget(def.Object())
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(&def)
	if err != nil {
		t.Fatal(err)
	}
	changeCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, name), Value: target},
		logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: desc},
	}, []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}})
	return def.ID
}

func testNodeEventEmit(evID ids.ObjectID, idByte byte, lim commitrequest.EventLimits) commitrequest.EventEmit {
	var eid [16]byte
	eid[15] = idByte
	return commitrequest.EventEmit{
		Event:   evID,
		Name:    dberr.IdentOf(testEventIdent("public.ev")),
		Limits:  lim,
		Payload: logentry.StreamEvent{EventID: eid, Payload: logentry.NewEventBytes([]byte("hello"))},
	}
}

type testEventIdent string

func (s testEventIdent) IdentName() string { return string(s) }

func shardEventCount(t *testing.T, sh *shardUnit, evID ids.ObjectID) uint64 {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(eventkey.EventShardStatsKey(evID))
	if err != nil || !found {
		return 0
	}
	st, err := eventkey.DecodeEventShardStats(raw)
	if err != nil {
		t.Fatal(err)
	}
	return st.Count
}

// TestEventIdleShardAlterMaxAgeWithoutSyncAllTo verifies that ALTER EVENT ...
// SET max_age committed on Meta (without calling SyncAllTo and with zero
// subsequent EMITs or reads on the shard) wakes immediately via journal.go
// effects.Events, propagates via catsync.EventVersion and eventupkeep's
// SyncEvents, and expires all old events.
func TestEventIdleShardAlterMaxAgeWithoutSyncAllTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		evID := createEvent(t, n, "idle_ev", catalog.Event{})
		sh := n.global
		adj := shardAdjudicator{termAdjudicator{n: n, sh: sh}}

		ans, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 1, commitrequest.EventLimits{})},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("EventEmit = (%+v, %v)", ans, err)
		}
		adj.Release(ans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
			t.Fatal(err)
		}
		if got := shardEventCount(t, sh, evID); got != 1 {
			t.Fatalf("Event count after emit = %d, want 1", got)
		}

		// Advance wall clock and deletion clock D past 1h, and let the periodic
		// sweep run once and sleep for 1m before ALTER EVENT commits so expiry
		// below depends on journal.go waking eventUpkeep for effects.Events.
		if _, err := clk.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		n.o.Executor.RunUntilQuiet()

		// Commit ALTER EVENT SET max_age = 1h directly on Meta WITHOUT SyncAllTo!
		altered := catalog.NewEvent(evID)
		altered.MaxAge = opt.Some(ids.DurationMicrosOf(time.Hour))
		descRaw, err := catalog.EncodeDescriptor(altered)
		if err != nil {
			t.Fatal(err)
		}
		mv, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		mLSN, mCat := mv.LSN(), mv.CatalogVersion()
		_ = mv.Close()
		mans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           mLSN,
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(evID), Value: descRaw}},
			BaseCatalogVersion: ids.CatalogVersion(mCat),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || mans.Kind != commitrequest.Committed {
			t.Fatalf("Meta ALTER EVENT = (%+v, %v)", mans, err)
		}
		n.metaAdj.Release(mans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), n.meta, mans.LSN); err != nil {
			t.Fatal(err)
		}
		// Let background eventupkeep wake immediately via effects.Events (no clock advance),
		// sync the idle shard via EventVersion, and expire the event.
		n.o.Executor.RunUntilQuiet()
		if got := shardEventCount(t, sh, evID); got != 0 {
			t.Fatalf("idle shard event count after ALTER EVENT max_age = %d, want 0", got)
		}
	})
}

// TestEventSnapshotInstallResetsShard verifies that InstallSnapshot calls
// eventUpkeep.ResetShard so cached eventDefs at the same CatalogVersion are
// invalidated when a snapshot changes an EVENT's max_age.
func TestEventSnapshotInstallResetsShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		src := streamNode(t, clk, nil)
		evID := createEvent(t, src, "snap_ev", catalog.Event{})
		_ = createEvent(t, src, "other_ev", catalog.Event{})
		srcVer, err := src.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := src.syncer.SyncAllTo(t.Context(), srcVer); err != nil {
			t.Fatal(err)
		}
		srcAdj := shardAdjudicator{termAdjudicator{n: src, sh: src.global}}
		// Emit 3 events so src snapshot LSN is strictly greater than dst.global's applied LSN.
		for i := byte(1); i <= 3; i++ {
			ans, err := srcAdj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           src.global.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(src.global.catalogVersion()),
				DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, i, commitrequest.EventLimits{})},
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("src emit %d = (%+v, %v)", i, ans, err)
			}
			srcAdj.Release(ans.Ticket)
			if err := src.waitShardAppliedLSN(t.Context(), src.global, ans.LSN); err != nil {
				t.Fatal(err)
			}
		}
		snap, err := (shardApplier{n: src, sh: src.global}).TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()

		// Warm dst's cached eventDefs at the exact same CatalogVersion with max_age = 1h.
		dst := streamNode(t, clk, nil)
		dstEvID := createEvent(t, dst, "snap_ev", catalog.Event{
			MaxAge: opt.Some(ids.DurationMicrosOf(time.Hour)),
		})
		if dstEvID != evID {
			t.Fatalf("dst evID=%d, want %d", dstEvID, evID)
		}
		_ = createEvent(t, dst, "other_ev", catalog.Event{})
		dstVer, err := dst.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.syncer.SyncAllTo(t.Context(), dstVer); err != nil {
			t.Fatal(err)
		}
		if dst.global.catalogVersion() != src.global.catalogVersion() {
			t.Fatalf("dst catalogVersion=%d, want %d to match src snapshot", dst.global.catalogVersion(), src.global.catalogVersion())
		}
		dst.o.Executor.RunUntilQuiet()

		// Install src's snapshot (max_age = None, same CatalogVersion) onto dst.global.
		// Without ResetShard, dst keeps cached max_age = 1h and attempts EventExpire
		// after +2h, failing against dst's standalone journal (or expiring the events).
		if err := (shardApplier{n: dst, sh: dst.global}).InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if got := shardEventCount(t, dst.global, evID); got != 3 {
			t.Fatalf("after snapshot install on dst, event count = %d, want 3", got)
		}
		if _, err := clk.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		dst.o.Executor.RunUntilQuiet()
		if got := shardEventCount(t, dst.global, evID); got != 3 {
			t.Fatalf("after snapshot install + 2h on dst, event count = %d, want 3", got)
		}
	})
}

// testNodeTenantEmit is an emit of an event of the tenant tn.
func testNodeTenantEmit(evID ids.ObjectID, tn keyspace.Tenant, idByte byte) commitrequest.EventEmit {
	e := testNodeEventEmit(evID, idByte, commitrequest.EventLimits{})
	tid, _ := tn.ID()
	e.Payload.HasTenant = true
	e.Payload.TenantTypeID = tn.TypeID()
	e.Payload.Tenant = tid
	return e
}

// commitShardOps commits ops on sh and waits until sh applies them. It does
// not run the executor of the node. With alone, the commit is a run alone.
func commitShardOps(t *testing.T, n *Node, sh *shardUnit, alone bool, ops ...commitrequest.DomainOp) {
	t.Helper()
	adj := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
	commit := adj.Commit
	if alone {
		run, err := adj.Alone(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer run.End()
		commit = run.Commit
	}
	ans, err := commit(t.Context(), commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		DomainOps:          ops,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("Commit = (%+v, %v)", ans, err)
	}
	adj.Release(ans.Ticket)
	if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

func eventDiffPending(t *testing.T, sh *shardUnit, evID ids.ObjectID) bool {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	_, exists, err := v.Get(eventkey.EventDiffPendingKey(evID))
	if err != nil {
		t.Fatal(err)
	}
	return exists
}

func TestEventTruncateWakesIdleRetirement(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alone bool
	}{
		{name: "commit"},
		{name: "run_alone", alone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n := streamNode(t, clk, nil)
				evID := createEvent(t, n, "retire_ev", catalog.Event{})
				sh := n.global
				tnA := keyspace.ForTenant(testNodeTenantType, "a")
				tnB := keyspace.ForTenant(testNodeTenantType, "b")

				commitShardOps(t, n, sh, false, testNodeTenantEmit(evID, tnA, 1), testNodeTenantEmit(evID, tnB, 2))
				// Let retirement run its initial pass and go Idle (no periodic sweep).
				n.o.Executor.RunUntilQuiet()

				commitShardOps(t, n, sh, tc.alone, commitrequest.EventTruncate{Event: evID, Tenant: tnA})
				counts := n.o.Executor.RunUntilQuiet()
				if counts["event position retirement"] == 0 {
					t.Fatalf("EventTruncate on idle shard did not wake event position retirement: %v", counts)
				}
				if eventDiffPending(t, sh, evID) {
					t.Fatal("EventDiffPending still exists after idle retirement")
				}
				v, err := sh.machine.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = v.Close() }()
				root, ok, err := v.StreamRoot(evID)
				if err != nil || !ok {
					t.Fatalf("StreamRoot = (%+v, %v, %v)", root, ok, err)
				}
				if !root.Deleted.Contains(0) || root.Deleted.Contains(1) {
					t.Fatalf("positions deleted: pos0=%v pos1=%v, want true false", root.Deleted.Contains(0), root.Deleted.Contains(1))
				}
			})
		})
	}
}

// startTermByWatch runs the watch of the leadership of sh until the executor
// of the node is quiet, and stops it. The caller is in a bubble of synctest.
func startTermByWatch(t *testing.T, n *Node, sh *shardUnit) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = n.watchLeadership(ctx, sh)
	})
	synctest.Wait()
	n.o.Executor.RunUntilQuiet()
	cancel()
	wg.Wait()
}

// TestEventTermStartWakesUpkeep verifies that the watch of the leadership
// wakes both passes of eventUpkeep when it starts a term: the passes do no
// work on a shard without a term, and no commit wakes them for what the
// shard holds at the start of one.
func TestEventTermStartWakesUpkeep(t *testing.T) {
	t.Run("retirement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
			evID := createEvent(t, n, "term_retire_ev", catalog.Event{})
			sh := n.global
			tn := keyspace.ForTenant(testNodeTenantType, "a")
			other := keyspace.ForTenant(testNodeTenantType, "b")
			commitShardOps(t, n, sh, false, testNodeTenantEmit(evID, tn, 1), testNodeTenantEmit(evID, other, 2))
			n.o.Executor.RunUntilQuiet()

			// The term ends before retirement runs for the TRUNCATE, so the
			// pass takes the wake of the commit without a term.
			resume := pauseBackgroundTasks(n.o.Executor)
			commitShardOps(t, n, sh, false, commitrequest.EventTruncate{Event: evID, Tenant: tn})
			n.endTerm(sh)
			resume()
			n.o.Executor.RunUntilQuiet()
			if !eventDiffPending(t, sh, evID) {
				t.Fatal("the positions were retired without a term")
			}

			startTermByWatch(t, n, sh)
			if eventDiffPending(t, sh, evID) {
				t.Fatal("term start did not wake event position retirement: EventDiffPending still exists")
			}
		})
	})

	t.Run("expiry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			n := streamNode(t, clk, nil)
			maxAge := opt.Some(ids.DurationMicrosOf(time.Hour))
			evID := createEvent(t, n, "term_expire_ev", catalog.Event{MaxAge: maxAge})
			sh := n.global
			commitShardOps(t, n, sh, false, testNodeEventEmit(evID, 1, commitrequest.EventLimits{MaxAge: maxAge}))
			n.o.Executor.RunUntilQuiet()

			n.endTerm(sh)
			if _, err := clk.Advance(2 * time.Hour); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			n.o.Executor.RunUntilQuiet()
			if got := shardEventCount(t, sh, evID); got != 1 {
				t.Fatalf("event count without a term = %d, want 1", got)
			}

			// The clock does not move from here, so the periodic sweep of the
			// transitions cannot be what expires the event.
			startTermByWatch(t, n, sh)
			if got := shardEventCount(t, sh, evID); got != 0 {
				t.Fatalf("term start did not wake event expiry: event count = %d, want 0", got)
			}
		})
	})
}

func TestEventPauseBackgroundHoldsExpiryUntilResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		evID := createEvent(t, n, "paused_ev", catalog.Event{
			MaxAge: opt.Some(ids.DurationMicrosOf(time.Hour)),
		})
		sh := n.global
		adj := shardAdjudicator{termAdjudicator{n: n, sh: sh}}

		setPaused := func(paused bool) {
			t.Helper()
			st := catalog.ControlState{BackgroundPaused: paused}
			now := ids.EpochMicrosOf(clk.WallNow().Time())
			if paused {
				st.BackgroundPausedAtMicros = opt.Some(now)
			} else {
				st.ScheduleResumeMicros = opt.Some(now)
			}
			raw, err := catalog.EncodeControlState(st)
			if err != nil {
				t.Fatal(err)
			}
			mv, err := n.meta.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			mLSN, mCat := mv.LSN(), mv.CatalogVersion()
			_ = mv.Close()
			mans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           mLSN,
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: raw}},
				BaseCatalogVersion: ids.CatalogVersion(mCat),
				CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if err != nil || mans.Kind != commitrequest.Committed {
				t.Fatalf("setPaused(%v) = (%+v, %v)", paused, mans, err)
			}
			n.metaAdj.Release(mans.Ticket)
			if err := n.waitShardAppliedLSN(t.Context(), n.meta, mans.LSN); err != nil {
				t.Fatal(err)
			}
			n.o.Executor.RunUntilQuiet()
		}

		setPaused(true)
		ans, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 1, commitrequest.EventLimits{MaxAge: opt.Some(ids.DurationMicrosOf(time.Hour))})},
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("EventEmit = (%+v, %v)", ans, err)
		}
		adj.Release(ans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
			t.Fatal(err)
		}

		if _, err := clk.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		n.eventUpkeep.WakeTransitions()
		n.o.Executor.RunUntilQuiet()
		if got := shardEventCount(t, sh, evID); got != 1 {
			t.Fatalf("while background_paused=true, event expired (count=%d, want 1)", got)
		}

		setPaused(false)
		if got := shardEventCount(t, sh, evID); got != 0 {
			t.Fatalf("after resume, event count = %d, want 0", got)
		}
	})
}

func TestEventAtomicTableWriteAndEventEmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		evID := createEvent(t, n, "atomic_ev", catalog.Event{})
		sh := n.global
		adj := shardAdjudicator{termAdjudicator{n: n, sh: sh}}
		tblKey, err := tablekey.TableRowKey(999, keyspace.NoTenant(), []tablekey.Value{tablekey.String("pk1")})
		if err != nil {
			t.Fatal(err)
		}

		// (a) Success: both 0x10 table_row write and EventEmit commit atomically in 1 WAL entry.
		baseLSN := sh.log.CommittedLSN()
		catVer := ids.CatalogVersion(sh.catalogVersion())
		lim := commitrequest.EventLimits{MaxSize: opt.Some[uint64](64)}
		ans, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           baseLSN,
			BaseCatalogVersion: catVer,
			Reads:              []commitrequest.Range{commitrequest.Point(tblKey)},
			Writes:             []commitrequest.Range{commitrequest.Point(tblKey)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: tblKey, Value: []byte("row1")}},
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 1, lim)},
			DiskFullPolicy:     commitrequest.DiskFullRejectClient,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("atomic TABLE + EventEmit = (%+v, %v)", ans, err)
		}
		adj.Release(ans.Ticket)
		if ans.LSN != baseLSN+1 {
			t.Fatalf("atomic commit spanned multiple LSNs: base=%d got=%d", baseLSN, ans.LSN)
		}
		if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
			t.Fatal(err)
		}
		if got := shardEventCount(t, sh, evID); got != 1 {
			t.Fatalf("event count = %d, want 1", got)
		}

		// (b) BufferFull: neither TABLE write nor EventEmit lands.
		tblKey2, err := tablekey.TableRowKey(999, keyspace.NoTenant(), []tablekey.Value{tablekey.String("pk2")})
		if err != nil {
			t.Fatal(err)
		}
		_, err = adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           ans.LSN,
			BaseCatalogVersion: catVer,
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: tblKey2, Value: []byte("row2")}},
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 2, lim)},
			DiskFullPolicy:     commitrequest.DiskFullRejectClient,
		})
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.BufferFull {
			t.Fatalf("full atomic commit err = %v, want BUFFER_FULL", err)
		}
		if got := shardEventCount(t, sh, evID); got != 1 {
			t.Fatalf("after BufferFull event count = %d, want 1", got)
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		_, found, err := v.Get(tblKey2)
		_ = v.Close()
		if err != nil || found {
			t.Fatalf("TABLE row leaked on BufferFull: found=%v err=%v", found, err)
		}

		// (c) OCC conflict on TABLE key: neither TABLE write nor EventEmit lands.
		tblKey3, err := tablekey.TableRowKey(999, keyspace.NoTenant(), []tablekey.Value{tablekey.String("pk3")})
		if err != nil {
			t.Fatal(err)
		}
		abAns, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           baseLSN,
			BaseCatalogVersion: catVer,
			Reads:              []commitrequest.Range{commitrequest.Point(tblKey)},
			Writes:             []commitrequest.Range{commitrequest.Point(tblKey3)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: tblKey3, Value: []byte("row3")}},
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 3, commitrequest.EventLimits{})},
			DiskFullPolicy:     commitrequest.DiskFullRejectClient,
		})
		if err != nil || abAns.Kind != commitrequest.Aborted {
			t.Fatalf("conflicting atomic commit = (%+v, %v), want Aborted", abAns, err)
		}
		if got := shardEventCount(t, sh, evID); got != 1 {
			t.Fatalf("after conflict event count = %d, want 1", got)
		}
	})
}
