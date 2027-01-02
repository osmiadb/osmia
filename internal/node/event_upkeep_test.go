package node

import (
	"errors"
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
// subsequent EMITs or reads on the shard) propagates via catsync.EventVersion
// and eventupkeep's SyncEvents, expiring all old events, and that ResetShard
// refreshes cached event definitions after snapshot install.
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

		// Advance wall clock and deletion clock D past 1h.
		if _, err := clk.Advance(2 * time.Hour); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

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
		// Let background eventupkeep sync the idle shard via EventVersion and expire the event.
		n.o.Executor.RunUntilQuiet()
		if got := shardEventCount(t, sh, evID); got != 0 {
			t.Fatalf("idle shard event count after ALTER EVENT max_age = %d, want 0", got)
		}

		// Emit e2 on n (under max_age = 1h) and install n's global snapshot onto n2.
		// Keep e2 unexpired on n2's clock so n2 does not commit against its shorter
		// standalone journal while still verifying InstallSnapshot invokes ResetShard cleanly.
		ans2, err := adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			DomainOps:          []commitrequest.DomainOp{testNodeEventEmit(evID, 2, commitrequest.EventLimits{MaxAge: opt.Some(ids.DurationMicrosOf(time.Hour))})},
		})
		if err != nil || ans2.Kind != commitrequest.Committed {
			t.Fatalf("second EventEmit = (%+v, %v)", ans2, err)
		}
		adj.Release(ans2.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), sh, ans2.LSN); err != nil {
			t.Fatal(err)
		}
		snap, err := (shardApplier{n: n, sh: sh}).TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()

		n2 := streamNode(t, clk, nil)
		_ = createEvent(t, n2, "idle_ev", catalog.Event{})
		n2.o.Executor.RunUntilQuiet()
		if err := (shardApplier{n: n2, sh: n2.global}).InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		n2.o.Executor.RunUntilQuiet()
		if got := shardEventCount(t, n2.global, evID); got != 1 {
			t.Fatalf("after snapshot install on n2, event count = %d, want 1", got)
		}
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
