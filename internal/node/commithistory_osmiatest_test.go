//go:build osmiatest

package node

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestDataShardDDLSyncPreservesBuildAgainAndNotifiesWatch(t *testing.T) {
	cases := []struct {
		name      string
		ddl       string
		checkName bool
		addIndex  bool
	}{
		{"add_column", "ALTER TABLE orders ADD COLUMN note STRING DEFAULT ''", false, false},
		{"rename_table", "ALTER TABLE orders RENAME TO orders_v2", true, false},
		{"create_index", "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, p := openTestNode(t, clock.Real{})
			tnA, _, shardA, _ := distinctShardTenants(t, p)
			sh := n.byID[ids.ShardID(shardA)]

			mustRun(t, p, tenant.Key{},
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE orders (tn tk_string, id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
			mustRun(t, p, tnA, "INSERT INTO orders (id, qty) VALUES (1, 10)")

			// 1. Interactive DML transaction open while DDL syncs on Data Shard:
			// BuildAgain rebuilds and commits without TX_CONFLICT while
			// CheckWatch reports WatchHistoryChanged for 0x08 (and 0x09 on rename).
			var snapBefore logentry.LSN
			var baseCatalog ids.CatalogVersion
			err := p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tnA, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
				if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT qty FROM orders WHERE id = 1"}); err != nil {
					return queryprocessor.Rollback, err
				}
				if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO orders (id, qty) VALUES (2, 20)"}); err != nil {
					return queryprocessor.Rollback, err
				}
				snapBefore = sh.history.AppliedLSN()
				baseCatalog = ids.CatalogVersion(sh.catalogVersion())
				var syncVer logentry.LSN
				if tc.addIndex {
					// START JOB ALTER TABLE ... ADD INDEX is not implemented on
					// populated tables; commit the equivalent catalog descriptor
					// update on Meta so catsync replicates 0x08 to the Data Shard.
					mv, err := n.meta.machine.Views().View()
					if err != nil {
						return queryprocessor.Rollback, err
					}
					target, found, err := catalog.Get(mv.Get).Name(catalog.PublicID, "orders")
					if err != nil || !found {
						_ = mv.Close()
						t.Fatalf("resolve public.orders: found=%v err=%v", found, err)
					}
					desc, found, err := catalog.Get(mv.Get).Descriptor(target.ID)
					_ = mv.Close()
					if err != nil || !found {
						t.Fatalf("load orders descriptor: found=%v err=%v", found, err)
					}
					tbl := desc.(*catalog.Table)
					var qtyID catalog.ColumnID
					for _, col := range tbl.Columns {
						if col.Name == "qty" {
							qtyID = col.ID
						}
					}
					if _, err := tbl.AddIndex(qtyID); err != nil {
						t.Fatalf("AddIndex(qty): %v", err)
					}
					encoded, err := catalog.EncodeDescriptor(tbl)
					if err != nil {
						return queryprocessor.Rollback, err
					}
					descKey := catalog.DescriptorKey(tbl.ID)
					metaAdj, err := n.meta.leading()
					if err != nil {
						return queryprocessor.Rollback, err
					}
					ans, err := metaAdj.Commit(t.Context(), commitrequest.Request{
						Snapshot:           n.meta.log.CommittedLSN(),
						Writes:             []commitrequest.Range{commitrequest.Point(descKey)},
						Mutations:          []logentry.Mutation{logentry.TablePut{Key: descKey, Value: encoded}},
						BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
						CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
						DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
					})
					if err != nil || ans.Kind != commitrequest.Committed {
						t.Fatalf("Meta descriptor update for create_index: (%+v, %v)", ans, err)
					}
					if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
						return queryprocessor.Rollback, err
					}
					syncVer = ans.LSN
				} else {
					_, meta, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: tc.ddl}}, nil, nil)
					if err != nil {
						return queryprocessor.Rollback, err
					}
					syncVer = meta.CatalogVersion
				}
				if err := n.syncer.SyncShardsTo(t.Context(), syncVer, sh.id); err != nil {
					return queryprocessor.Rollback, err
				}
				return queryprocessor.Commit, nil
			})
			if err != nil {
				t.Fatalf("interactive DML across %s failed: %v, want BuildAgain commit", tc.name, err)
			}
			waitTestShardCatalogApplied(t, sh)
			descSpan := []commitrequest.Range{{Lower: keys.Descriptor.Tag(), Upper: keys.Descriptor.End()}}
			if got := sh.history.CheckWatch(snapBefore, descSpan); got != commithistory.WatchHistoryChanged {
				t.Fatalf("CheckWatch(0x08) after %s = %v, want WatchHistoryChanged", tc.name, got)
			}
			if tc.checkName {
				nameSpan := []commitrequest.Range{{Lower: keys.Name.Tag(), Upper: keys.Name.End()}}
				if got := sh.history.CheckWatch(snapBefore, nameSpan); got != commithistory.WatchHistoryChanged {
					t.Fatalf("CheckWatch(0x09) after %s = %v, want WatchHistoryChanged", tc.name, got)
				}
			}

			// 2. Batch-style commit request reading Descriptor keys at pre-DDL
			// snapshot gets BuildAgain (not TX_CONFLICT) because 0x08 lands in
			// watchOnly only.
			if r, _, ok := sh.history.CheckConflict(0, snapBefore, descSpan); ok {
				t.Fatalf("CheckConflict(0x08) after %s falsely aborted on descriptor keys: %v", tc.name, r)
			}
			adj, err := sh.leading()
			if err != nil {
				t.Fatalf("leading: %v", err)
			}
			rawKey := append(keys.TableRow.Tag(), "synthetic-batch-row"...)
			ans, err := adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           snapBefore,
				Reads:              descSpan,
				Writes:             []commitrequest.Range{commitrequest.Point(rawKey)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: rawKey, Value: []byte("v")}},
				BaseCatalogVersion: baseCatalog,
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if err != nil || ans.Kind != commitrequest.BuildAgain {
				t.Fatalf("batch commit at pre-%s snapshot = (%+v, %v), want BuildAgain", tc.name, ans, err)
			}
		})
	}
}

func TestStreamPromoteMaxAgeDLQMaxAgeTruncateAndPurgeNotifyWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		registerTestTenantType(t, n)
		first, _ := sameShardTenants(t)
		sh := shardOf(n, first)

		def := tenantStream()
		def.MaxAge = opt.Some[ids.DurationMicros](1_000_000)
		def.ID = createStream(t, n, "events", *def)
		cdef := consumerDef()
		cdef.DeadLetterMaxAge = opt.Some[ids.DurationMicros](1_500_000)
		cid := createConsumer(t, n, "w", def, "events", cdef)
		ex.RunUntilQuiet()

		streamSpan := []commitrequest.Range{{Lower: keys.StreamEvent.Tag(), Upper: keys.StreamEvent.End()}}
		dlqSpan := []commitrequest.Range{{Lower: keys.ConsumerState.Tag(), Upper: keys.ConsumerState.End()}}

		// 1. VISIBLE AT promotion triggers CheckWatch.
		nowMicros := ids.EpochMicros(clk.WallNow().Time().UnixMicro())
		var eid [16]byte
		eid[0] = 0x11
		commitOn(t, sh, commitrequest.Request{
			Snapshot: sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream:   logentry.StreamID(def.ID),
				Limits:   consumerupkeep.AdjudicatorLimits(def.Limits()),
				Schedule: commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: nowMicros + 500_000},
				Event:    logentry.StreamEvent{EventID: eid, HasTenant: true, TenantTypeID: testTenantType, Tenant: first, Payload: logentry.NewEventBytes([]byte("p"))},
			}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		})
		ex.RunUntilQuiet()
		snapBeforePromote := sh.history.AppliedLSN()
		advance(t, clk, 600*time.Millisecond)
		ex.RunUntilQuiet()
		if got := sh.history.CheckWatch(snapBeforePromote, streamSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after VISIBLE AT promotion = %v, want WatchHistoryChanged", got)
		}

		// 2. Move event to DLQ via TERM, then verify Stream max_age expiry triggers CheckWatch.
		ds := deliverOn(t, n, sh, def.ID, uint64(cid), 1)
		term(t, n, ds, first, 0)
		ex.RunUntilQuiet()
		snapBeforeMaxAge := sh.history.AppliedLSN()
		advance(t, clk, 1100*time.Millisecond)
		ex.RunUntilQuiet()
		if got := sh.history.CheckWatch(snapBeforeMaxAge, streamSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after Stream max_age expiry = %v, want WatchHistoryChanged", got)
		}

		// 3. DLQ dead_letter_max_age expiry triggers CheckWatch.
		snapBeforeDLQAge := sh.history.AppliedLSN()
		advance(t, clk, 600*time.Millisecond)
		stepUntil(t, ex, func() bool { return deadLettersOn(t, sh, cid) == 0 })
		if got := sh.history.CheckWatch(snapBeforeDLQAge, dlqSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after DLQ dead_letter_max_age expiry = %v, want WatchHistoryChanged", got)
		}

		// 4. TRUNCATE and PURGE TENANT trigger CheckWatch.
		emitFor(t, sh, def.ID, *def, first)
		ex.RunUntilQuiet()
		snapBeforeTruncate := sh.history.AppliedLSN()
		commitOn(t, sh, commitrequest.Request{
			Snapshot: sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamTruncate{
				Stream: logentry.StreamID(def.ID),
				Tenant: keyspace.ForTenant(testTenantType, first),
			}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		})
		ex.RunUntilQuiet()
		if got := sh.history.CheckWatch(snapBeforeTruncate, streamSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after TRUNCATE STREAM = %v, want WatchHistoryChanged", got)
		}

		emitFor(t, sh, def.ID, *def, first)
		ex.RunUntilQuiet()
		snapBeforePurge := sh.history.AppliedLSN()
		commitOn(t, sh, commitrequest.Request{
			Snapshot: sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{commitrequest.StreamPurgeTenant{
				Stream:       logentry.StreamID(def.ID),
				TenantTypeID: testTenantType,
				Tenant:       first,
			}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		})
		ex.RunUntilQuiet()
		if got := sh.history.CheckWatch(snapBeforePurge, streamSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after PURGE TENANT = %v, want WatchHistoryChanged", got)
		}
	})
}

func TestRaftFailoverDropsUnappliedPendingAndPreservesWatchHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 2, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, _, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		sh1 := c.nodes[1].n.byID[ids.ShardID(shardA)]
		g := c.groupOf(shardA)

		snapBeforeLost := sh1.history.AppliedLSN()
		rowSpan := []commitrequest.Range{{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.End()}}

		// Isolate node 1 right before Append so its entry at LSN lost never commits.
		isolate := func() { c.sim.Isolate(1) }
		c.nodes[1].hooks[shardA].beforeAppend.Store(&isolate)
		ctx, cancel := c.within(time.Minute)
		err := execOn(ctx, p1, ta, "INSERT INTO kv (id, v) VALUES (2, 20)")
		cancel()
		if r := reasonOf(err); r != reasons.CommitResultUnknown && r != reasons.LeaderUnavailable {
			t.Fatalf("isolated commit = %v, want COMMIT_RESULT_UNKNOWN or LEADER_UNAVAILABLE", err)
		}
		lost := g.Info(1).LastLSN
		if lost <= g.Info(1).CommittedLSN {
			t.Fatalf("isolated leader committed LSN %d", lost)
		}
		// Unapplied pending append must never leak to CheckWatch.
		if got := sh1.history.CheckWatch(snapBeforeLost, rowSpan); got != commithistory.WatchHistoryClean {
			t.Fatalf("CheckWatch leaked unapplied pending entry: got %v, want WatchHistoryClean", got)
		}

		// Node 2 takes over and commits a different entry at the same LSN.
		p2 := c.lead(2)
		c.mustExec(p2, ta, "INSERT INTO kv (id, v) VALUES (3, 30)")
		if g.Info(2).CommittedLSN < lost {
			t.Fatalf("new leader committed LSN %d < lost LSN %d", g.Info(2).CommittedLSN, lost)
		}

		// Heal node 1: it applies node 2's entry at lost and leads again.
		// Applied watch history from before failover survives endTerm/startTerm.
		c.sim.Heal(1)
		c.caughtUp(1, 2)
		p1 = c.lead(1)
		if got := c.mustInts(p1, ta, "SELECT id FROM kv ORDER BY id"); !slices.Equal(got, []int64{1, 3}) {
			t.Fatalf("recovered leader rows = %v, want [1 3]", got)
		}
		if got := sh1.history.CheckWatch(snapBeforeLost, rowSpan); got != commithistory.WatchHistoryChanged {
			t.Fatalf("CheckWatch after failover replacement = %v, want WatchHistoryChanged", got)
		}
	})
}

// TestDataShardHistoryWiringEndTermAndApplyOrder exercises the four node
// CommitHistory wiring points directly:
//  1. startTerm passes sh.history to adjudicator.Config.History.
//  2. shardApplier.apply invokes sh.history.AddApplied only after Apply
//     publishes the state-machine view and only when Apply succeeds.
//  3. installed resets sh.history's watch floor on snapshot installation.
//  4. endTerm calls sh.history.DropTermPending to clear unapplied pending writes.
func TestDataShardHistoryWiringEndTermAndApplyOrder(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	tnA, _, shardA, _ := distinctShardTenants(t, p)
	sh := n.byID[ids.ShardID(shardA)]

	mustRun(t, p, tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE kv (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE ref_ord (id INT64, v INT64, PRIMARY KEY (id)) SHARED")
	rowSpan := []commitrequest.Range{{Lower: keys.TableRow.Tag(), Upper: keys.TableRow.End()}}

	// 1. startTerm passes History: sh.history, so a committed and applied Data
	// Shard write enters sh.history's conflict lane (not only watchOnly).
	snapBefore := sh.history.AppliedLSN()
	mustRun(t, p, tnA, "INSERT INTO kv (id, v) VALUES (1, 10)")
	if sh.history.AppliedLSN() <= snapBefore {
		t.Fatalf("AppliedLSN did not advance: got %d, before %d", sh.history.AppliedLSN(), snapBefore)
	}
	if r, _, ok := sh.history.CheckConflict(0, snapBefore, rowSpan); !ok || r != commitrequest.Conflict {
		t.Fatalf("CheckConflict after Data Shard INSERT = (%v, %v), want Conflict", r, ok)
	}

	// 2a. shardApplier.apply runs AddApplied after the state-machine apply on
	// the Global Shard (observed via RefKV's before-publish hook inside Apply).
	var mu sync.Mutex
	var hookSawPremature bool
	var hookLSN, hookHistLSN logentry.LSN
	var hookFired bool
	n.ref.SetBeforePublishHook(func(root refkv.Root) {
		histLSN := n.global.history.AppliedLSN()
		mu.Lock()
		defer mu.Unlock()
		hookFired = true
		if histLSN >= root.Published {
			hookSawPremature = true
			hookLSN = root.Published
			hookHistLSN = histLSN
		}
	})
	mustRun(t, p, tenant.Key{}, "INSERT INTO ref_ord (id, v) VALUES (1, 10)")
	n.ref.SetBeforePublishHook(nil)
	mu.Lock()
	fired, premature, hLSN, hHist := hookFired, hookSawPremature, hookLSN, hookHistLSN
	mu.Unlock()
	if !fired {
		t.Fatal("before-publish hook did not run during Global Shard INSERT")
	}
	if premature {
		t.Fatalf("AddApplied ran before machine.Apply: history AppliedLSN=%d >= published LSN=%d", hHist, hLSN)
	}

	// 2b. shardApplier.apply skips AddApplied when sh.machine.Apply fails.
	shApplied := sh.history.AppliedLSN()
	errKey := append(keys.TableRow.Tag(), "apply-error-key"...)
	rawErr, err := logentry.EncodeEntry(logentry.Entry{
		Mutations: []logentry.Mutation{logentry.TablePut{Key: errKey, Value: []byte("v")}},
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	if err := (&shardApplier{n: n, sh: sh}).apply(t.Context(), logentry.NewTicket(1, shApplied+2), rawErr, n.checkpointer, ungatedApply{}); err == nil {
		t.Fatal("out-of-order shardApplier.apply succeeded, want error")
	}
	if got := sh.history.AppliedLSN(); got != shApplied {
		t.Fatalf("AppliedLSN advanced on failed Apply: got %d, want %d", got, shApplied)
	}
	if got := sh.history.CheckWatch(shApplied, []commitrequest.Range{commitrequest.Point(errKey)}); got != commithistory.WatchHistoryClean {
		t.Fatalf("failed Apply leaked write into Watch history: got %v, want WatchHistoryClean", got)
	}

	// 3. installed calls ResetWatchFloor(lsn) on Data Shard snapshot install.
	oldSnap := shApplied - 1
	sh.applyMu.Lock()
	v, err := sh.machine.Views().View()
	if err != nil {
		sh.applyMu.Unlock()
		t.Fatal(err)
	}
	err = n.installed(sh, v)
	sh.applyMu.Unlock()
	vLSN := v.LSN()
	if cerr := v.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatalf("installed Data Shard at LSN %d: %v", vLSN, err)
	}
	if got := sh.history.WatchFloor(); got != vLSN {
		t.Fatalf("WatchFloor after snapshot install = %d, want %d", got, vLSN)
	}
	if got := sh.history.CheckWatch(oldSnap, rowSpan); got != commithistory.WatchHistoryTrimmed {
		t.Fatalf("CheckWatch(%d) after snapshot install at %d = %v, want WatchHistoryTrimmed", oldSnap, vLSN, got)
	}

	// 4. endTerm calls DropTermPending(cur.term), clearing unapplied pending
	// writes and blocking late RecordPending calls for the ended term.
	cur := sh.state.Load()
	if cur == nil {
		t.Fatal("expected live term on Data Shard")
	}
	pendingKey := commitrequest.Point(append(keys.TableRow.Tag(), "endterm-pending"...))
	pendingLSN := cur.adj.AppendedLSN() + 1
	sh.history.RecordPending(logentry.NewTicket(cur.term, pendingLSN), []commitrequest.Range{pendingKey})
	if r, _, ok := sh.history.CheckConflict(vLSN, vLSN, []commitrequest.Range{pendingKey}); !ok || r != commitrequest.Conflict {
		t.Fatalf("pending write missing before endTerm: (%v, %v)", r, ok)
	}
	n.endTerm(sh)
	if r, _, ok := sh.history.CheckConflict(vLSN, vLSN, []commitrequest.Range{pendingKey}); ok {
		t.Fatalf("endTerm left pending write in history: (%v, %v)", r, ok)
	}
	sh.history.RecordPending(logentry.NewTicket(cur.term, pendingLSN+1), []commitrequest.Range{pendingKey})
	if r, _, ok := sh.history.CheckConflict(vLSN, vLSN, []commitrequest.Range{pendingKey}); ok {
		t.Fatalf("late RecordPending after endTerm entered history: (%v, %v)", r, ok)
	}
}

func TestMetaShardHistoryDrainsPendingAndStaysBounded(t *testing.T) {
	n, p := openTestNode(t, clock.Real{})
	if n.meta.history == nil {
		t.Fatal("Meta Shard has nil sh.history; pending writes would never drain")
	}
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE meta_hist_a (id INT64, v INT64, PRIMARY KEY (id)) SHARED")

	rename := func(from, to string) logentry.LSN {
		t.Helper()
		_, meta, err := p.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{{SQL: "ALTER TABLE " + from + " RENAME TO " + to}}, nil, nil)
		if err != nil {
			t.Fatalf("rename %s -> %s: %v", from, to, err)
		}
		waitTestShardApplied(t, n.meta, meta.CatalogVersion)
		return meta.CatalogVersion
	}

	// Warm up both table name keys so every subsequent rename writes the same
	// bounded set of catalog keys.
	rename("meta_hist_a", "meta_hist_b")
	rename("meta_hist_b", "meta_hist_a")
	baseSize := n.meta.history.Size()
	if baseSize == 0 {
		t.Fatal("expected non-zero Meta history size after warmup renames")
	}
	if got := n.meta.history.PendingCount(); got != 0 {
		t.Fatalf("Meta history pending count after warmup = %d, want 0", got)
	}

	const pairs = 30
	for range pairs {
		rename("meta_hist_a", "meta_hist_b")
		rename("meta_hist_b", "meta_hist_a")
	}
	if got := n.meta.history.PendingCount(); got != 0 {
		t.Fatalf("Meta history pending count after %d renames = %d, want 0", 2*pairs, got)
	}
	if got := n.meta.history.Size(); got != baseSize {
		t.Fatalf("Meta history size after %d renames = %d, want bounded %d", 2*pairs, got, baseSize)
	}
}

func historyBytesOf(t *testing.T, reg *metrics.Registry) int64 {
	t.Helper()
	lines := scrapeMetricLines(t, reg)
	line, ok := lines["osmia_tx_history_bytes"]
	if !ok {
		return 0
	}
	_, val, ok := strings.Cut(line, " ")
	if !ok {
		t.Fatalf("malformed osmia_tx_history_bytes line: %q", line)
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		t.Fatalf("parse osmia_tx_history_bytes %q: %v", line, err)
	}
	if float64(int64(f)) != f {
		t.Fatalf("non-integer osmia_tx_history_bytes %q", line)
	}
	return int64(f)
}

func maxHistorySize(n *Node) int64 {
	var best int64
	for _, sh := range n.shards {
		best = max(best, sh.history.Size())
	}
	return best
}

func TestLeaderOnlyHistoryBytesMetricAcrossFailover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimClusterOpt(t, 2, 3, 3, true)
		defer c.close()

		p1 := c.lead(1)
		ta, _, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		for i := range 20 {
			c.mustExec(p1, ta, fmt.Sprintf("INSERT INTO kv (id, v) VALUES (%d, %d)", i+10, i))
		}
		c.caughtUp(1, 1)
		c.caughtUp(2, 1)
		c.caughtUp(3, 1)

		sh1 := c.nodes[1].n.byID[ids.ShardID(shardA)]
		sh2 := c.nodes[2].n.byID[ids.ShardID(shardA)]
		if got, want := historyBytesOf(t, c.nodes[1].reg), maxHistorySize(c.nodes[1].n); got <= 0 || got != want {
			t.Fatalf("leader node 1 osmia_tx_history_bytes = %d, want > 0 and equal to max history size %d", got, want)
		}
		if got := sh1.history.Size(); got <= 0 {
			t.Fatalf("leader node 1 shard %q history size = %d, want > 0", shardA, got)
		}
		if got := historyBytesOf(t, c.nodes[2].reg); got != 0 {
			t.Fatalf("follower node 2 osmia_tx_history_bytes = %d, want 0", got)
		}
		if got := historyBytesOf(t, c.nodes[3].reg); got != 0 {
			t.Fatalf("follower node 3 osmia_tx_history_bytes = %d, want 0", got)
		}

		// Move leadership from node 1 to node 2 and wait until node 1 ends every term.
		sizeBeforeFailover := sh2.history.Size()
		p2 := c.lead(2)
		ctx, cancel := c.within(time.Minute)
		err := c.sim.WaitUntil(ctx, func() bool {
			for _, sh := range c.nodes[1].n.shards {
				if sh.currentAdj() != nil {
					return false
				}
			}
			return true
		})
		cancel()
		if err != nil {
			t.Fatalf("wait for node 1 stepdown: %v", err)
		}
		if got := historyBytesOf(t, c.nodes[1].reg); got != 0 {
			t.Fatalf("ex-leader node 1 osmia_tx_history_bytes after stepdown = %d, want 0", got)
		}

		// Commit 20 more inserts on new leader node 2 and let ex-leader node 1
		// and follower node 3 apply all of them.
		for i := range 20 {
			c.mustExec(p2, ta, fmt.Sprintf("INSERT INTO kv (id, v) VALUES (%d, %d)", i+100, i))
		}
		c.caughtUp(1, 2)
		c.caughtUp(2, 2)
		c.caughtUp(3, 2)

		if got := sh1.history.Size(); got <= sizeBeforeFailover {
			t.Fatalf("ex-leader node 1 did not apply replicated inserts into history: got %d, want > %d", got, sizeBeforeFailover)
		}
		if got := historyBytesOf(t, c.nodes[1].reg); got != 0 {
			t.Fatalf("ex-leader node 1 osmia_tx_history_bytes after replicated inserts = %d, want 0", got)
		}
		if got := historyBytesOf(t, c.nodes[3].reg); got != 0 {
			t.Fatalf("follower node 3 osmia_tx_history_bytes after replicated inserts = %d, want 0", got)
		}
		wantNode2 := maxHistorySize(c.nodes[2].n)
		if got := historyBytesOf(t, c.nodes[2].reg); got <= sizeBeforeFailover || got != wantNode2 {
			t.Fatalf("new leader node 2 osmia_tx_history_bytes = %d, want > %d and equal to max history size %d", got, sizeBeforeFailover, wantNode2)
		}

		// Move leadership back to node 1 and verify its observer re-attaches and
		// immediately publishes its current history size while node 2 retires.
		c.lead(1)
		ctx2, cancel2 := c.within(time.Minute)
		err = c.sim.WaitUntil(ctx2, func() bool {
			for _, sh := range c.nodes[2].n.shards {
				if sh.currentAdj() != nil {
					return false
				}
			}
			return true
		})
		cancel2()
		if err != nil {
			t.Fatalf("wait for node 2 stepdown: %v", err)
		}
		if got, want := historyBytesOf(t, c.nodes[1].reg), maxHistorySize(c.nodes[1].n); got <= 0 || got != want {
			t.Fatalf("re-elected node 1 osmia_tx_history_bytes = %d, want > 0 and equal to %d", got, want)
		}
		if got := historyBytesOf(t, c.nodes[2].reg); got != 0 {
			t.Fatalf("ex-leader node 2 osmia_tx_history_bytes = %d, want 0", got)
		}
	})
}

// waitTestShardCatalogApplied waits until sh has applied its latest
// committed or appended catalog LSN.
func waitTestShardCatalogApplied(t *testing.T, sh *shardUnit) {
	t.Helper()
	target := sh.log.CommittedLSN()
	if adj := sh.currentAdj(); adj != nil {
		target = max(target, adj.CatalogLSN())
	}
	waitTestShardApplied(t, sh, target)
}
