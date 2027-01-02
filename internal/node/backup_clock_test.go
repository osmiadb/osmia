package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// Scenario 2: Start with W 20 days ahead while <data-dir>/uptime persists D
// at day 0, then run retention rounds in the first minutes. Earlier writes must
// remain restorable because D loads from the uptime file rather than starting
// at W.
func TestNodeStartWithClockAheadRespectsPersistedDeletable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := &wallShiftClock{base: clock.Real{}}
		v := clock.NewVirtual(sc)
		mem := vfs.NewMem()
		store := objstore.NewMem()
		h, _, codes := testHalter()
		retention := 14 * 24 * time.Hour

		ex1 := backgroundtest.New(t, v)
		n1, err := Open(Options{
			FS: mem, Dir: "/data", Clock: v, Stop: h.Stop, Executor: ex1,
			SegmentSize: 1,
			Backup:      &backup.Options{Store: store, URL: "mem://dest", Retention: retention},
		})
		if err != nil {
			t.Fatal(err)
		}
		p1, err := n1.Lead(t.Context())
		if err != nil {
			t.Fatal(errors.Join(err, n1.Close(context.Background(), false)))
		}
		mustRun(t, p1, tenant.Key{},
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"INSERT INTO t (id) VALUES (1)",
		)
		tWrite := v.WallNow().Time().UTC()
		backgroundtest.RunFor(t, ex1, v, 5*time.Second)
		if err := n1.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Stat(filepath.Join("/data", uptime.FileName)); err != nil {
			t.Fatalf("missing persisted uptime file: %v", err)
		}

		// Jump W 20 days ahead before restarting; persisted uptime file stays at day 0.
		sc.setOffset(20 * 24 * time.Hour)
		ex2 := backgroundtest.New(t, v)
		n2, err := Open(Options{
			FS: mem, Dir: "/data", Clock: v, Stop: h.Stop, Executor: ex2,
			SegmentSize: 1,
			Backup:      &backup.Options{Store: store, URL: "mem://dest", Retention: retention},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n2.Lead(t.Context()); err != nil {
			t.Fatal(errors.Join(err, n2.Close(context.Background(), false)))
		}
		// Run initial retention round and past gcGrace (1h) plus a second round.
		for range 3 {
			if _, err := v.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			backgroundtest.RunFor(t, ex2, v, 10*time.Second)
		}
		if err := n2.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("node stopped with codes %v", *codes)
		}

		// The day-0 write must still restore cleanly.
		restoredFS := vfs.NewMem()
		if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
			FS: restoredFS, Store: store, DataDir: "/restored",
			ToTime: opt.Some(tWrite.Add(time.Second)), Clock: v,
		}); err != nil {
			t.Fatalf("restore day-0 write after clock-ahead restart: %v", err)
		}
		exR := backgroundtest.New(t, v)
		nR, err := Open(Options{
			FS: restoredFS, Dir: "/restored", Clock: v, Stop: h.Stop, Executor: exR,
			SegmentSize: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		pR, err := nR.Lead(t.Context())
		if err != nil {
			t.Fatal(errors.Join(err, nR.Close(context.Background(), false)))
		}
		got, err := queryInts(t.Context(), pR, tenant.Key{}, "SELECT id FROM t")
		if err := nR.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if err != nil || !slices.Equal(got, []int64{1}) {
			t.Fatalf("restored rows = (%v, %v), want [1]", got, err)
		}
	})
}

type shiftRealClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *shiftRealClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return (clock.Real{}).WallNow().Add(off)
}

func (c *shiftRealClock) MonoNow() clock.Mono { return (clock.Real{}).MonoNow() }

func (c *shiftRealClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

// Scenario 11: Events travel from shard_1 to global via EMIT ASYNC INTO while
// W steps back by 30 minutes. For every second T in the window, each event
// whose row is present at the sender is either in the sender's outbox or at the
// receiver, and no event is at the receiver without its sender row.
func TestCrossShardEmitAsyncRestoreConsistentWhenClockStepsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := &shiftRealClock{}
		t0 := ids.EpochMicrosOf(sc.WallNow().Time()).Time().Truncate(time.Second)
		mem := vfs.NewMem()
		store := objstore.NewMem()
		h, _, codes := testHalter()

		// Free mode schedules After waits on M, so stepping W back does
		// not stall backup or outbox passes.
		ex := background.New(background.Options{Clock: sc})
		defer func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		}()
		n, err := Open(Options{
			FS: mem, Dir: "/data", Clock: sc, Stop: h.Stop, Executor: ex,
			SegmentSize: 1,
			Backup:      &backup.Options{Store: store, URL: "mem://dest", Retention: 24 * time.Hour},
		})
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(errors.Join(err, n.Close(context.Background(), false)))
		}
		mustRun(t, p, tenant.Key{},
			"CREATE TABLE tx_row (id INT64, PRIMARY KEY (id))",
			"CREATE STREAM g_ev (id INT64)",
			"CREATE CONSUMER c_ev ON g_ev",
		)
		advanceAndRun := func(d time.Duration) {
			timer := clock.NewTimer(sc, d)
			<-timer.C()
			ex.RunUntilQuiet()
		}

		// Emit rows 1 and 2 before stepping W back and ensure the archive is
		// already restorable before the backward jump.
		for id := 1; id <= 2; id++ {
			advanceAndRun(2 * time.Second)
			mustRun(t, p, tenant.Key{},
				fmt.Sprintf("INSERT INTO tx_row (id) VALUES (%d)", id),
				fmt.Sprintf("EMIT ASYNC INTO g_ev (id) VALUES (%d)", id),
			)
		}
		advanceAndRun(2 * time.Second)
		r0, err := backup.OpenSnapshotReader(t.Context(), store)
		if err != nil {
			t.Fatalf("backup not restorable before backward step: %v", err)
		}
		if err := r0.Close(); err != nil {
			t.Fatal(err)
		}

		// Step W back by 30 minutes, pause outbox for row 3 so a cut captures
		// a pending outbox item, then resume and emit rows 4..6.
		sc.setOffset(-30 * time.Minute)
		if _, err := p.Control(t.Context(), "PAUSE OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		advanceAndRun(2 * time.Second)
		mustRun(t, p, tenant.Key{},
			"INSERT INTO tx_row (id) VALUES (3)",
			"EMIT ASYNC INTO g_ev (id) VALUES (3)",
		)
		advanceAndRun(2 * time.Second)
		if _, err := p.Control(t.Context(), "RESUME OUTBOX", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		for id := 4; id <= 6; id++ {
			advanceAndRun(2 * time.Second)
			mustRun(t, p, tenant.Key{},
				fmt.Sprintf("INSERT INTO tx_row (id) VALUES (%d)", id),
				fmt.Sprintf("EMIT ASYNC INTO g_ev (id) VALUES (%d)", id),
			)
		}
		advanceAndRun(5 * time.Second)
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("node stopped with codes %v", *codes)
		}

		reader, err := backup.OpenSnapshotReader(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		win := reader.Window()
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		// Check every second across the post-step window up to win.TSafe,
		// skipping duplicate full node opens when two seconds map to the
		// exact same restored stamp.
		tStart := t0.Add(-30*time.Minute - 5*time.Second)
		tEnd := time.Unix(0, int64(win.TSafe)).UTC()
		checked := 0
		var maxRows, maxRecv int
		var maxPending uint64
		verifiedCuts := map[int64]bool{}
		for target := tStart; !target.After(tEnd); target = target.Add(time.Second) {
			rfs := vfs.NewMem()
			res, err := backup.Restore(t.Context(), backup.RestoreOptions{
				FS: rfs, Store: store, DataDir: "/r", ToTime: opt.Some(target), Clock: sc,
			})
			if _, outside := errors.AsType[*backup.RangeError](err); outside {
				continue
			}
			if err != nil {
				t.Fatalf("restore to %s: %v", target, err)
			}
			checked++
			if verifiedCuts[int64(res.CutTime)] {
				continue
			}
			verifiedCuts[int64(res.CutTime)] = true
			rows, recv, pending := checkRestoredEmitConsistency(t, rfs, sc, target)
			maxRows = max(maxRows, rows)
			maxRecv = max(maxRecv, recv)
			maxPending = max(maxPending, pending)
		}
		if checked < 5 || len(verifiedCuts) < 2 {
			t.Fatalf("checked %d seconds (%d distinct cuts) in [%s, %s]", checked, len(verifiedCuts), tStart, tEnd)
		}
		if maxRows != 6 || maxRecv == 0 || maxPending == 0 {
			t.Fatalf("observed maxRows=%d maxRecv=%d maxPending=%d, want 6 rows with both pending and delivered states", maxRows, maxRecv, maxPending)
		}
	})
}

func checkRestoredEmitConsistency(t *testing.T, fsys vfs.FS, clk clock.Clock, target time.Time) (int, int, uint64) {
	t.Helper()
	h, _, _ := testHalter()
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	n, err := Open(Options{
		FS: fsys, Dir: "/r", Clock: clk, Stop: h.Stop, Executor: ex,
		SegmentSize: 1,
	})
	if err != nil {
		t.Fatalf("open restored at %s: %v", target, err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(errors.Join(err, n.Close(context.Background(), false), ex.Close()))
	}
	rows, err := queryInts(t.Context(), p, tenant.Key{}, "SELECT id FROM tx_row")
	if err != nil {
		t.Fatal(errors.Join(err, n.Close(context.Background(), false), ex.Close()))
	}
	rowSet := map[int64]bool{}
	for _, id := range rows {
		rowSet[id] = true
	}
	var pending uint64
	for _, sh := range n.dataShards {
		pending += shardOutboxPending(t, sh)
	}
	if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(errors.Join(err, n.Close(context.Background(), false), ex.Close()))
	}
	recv := readConsumerIDs(t, n, ex)
	for _, id := range recv {
		if !rowSet[id] {
			t.Errorf("at %s: receiver has event id=%d without sender row (rows=%v pending=%d recv=%v)", target, id, rows, pending, recv)
		}
	}
	if len(rows) > len(recv)+int(pending) {
		t.Errorf("at %s: lost event: rows=%v pending=%d recv=%v", target, rows, pending, recv)
	}
	if err := errors.Join(n.Close(context.Background(), true), ex.Close()); err != nil {
		t.Fatal(err)
	}
	return len(rows), len(recv), pending
}

func shardOutboxPending(t *testing.T, sh *shardUnit) uint64 {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	value, found, err := v.Get(outboxkey.OutboxShardStatsKey())
	if err != nil || !found {
		return 0
	}
	s, err := outboxkey.DecodeOutboxStats(value)
	if err != nil {
		t.Fatal(err)
	}
	return s.Count
}

func readConsumerIDs(t *testing.T, n *Node, ex *background.Executor) []int64 {
	t.Helper()
	w, err := n.Delivery().Subscribe(t.Context(), "c_ev", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.AddCredits(100); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	var idsOut []int64
	for {
		ev, ok := tryNextEvent(w)
		if !ok {
			return idsOut
		}
		if len(ev.Values) != 1 {
			t.Fatalf("event values = %v, want 1 column", ev.Values)
		}
		idsOut = append(idsOut, ev.Values[0].AsInt64())
	}
}

func tryNextEvent(w *delivery.Worker) (delivery.Delivered, bool) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ev, err := w.Next(ctx)
	if err != nil {
		return delivery.Delivered{}, false
	}
	return ev, true
}

func TestPlannedStopCloseCutRecordsWallDateWhenClockSteppedBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := &wallShiftClock{base: clock.Real{}}
		v := clock.NewVirtual(sc)
		mem := vfs.NewMem()
		store := objstore.NewMem()
		h, _, codes := testHalter()

		ex := backgroundtest.New(t, v)
		n, err := Open(Options{
			FS: mem, Dir: "/data", Clock: v, Stop: h.Stop, Executor: ex,
			SegmentSize: 1,
			Backup:      &backup.Options{Store: store, URL: "mem://dest", Retention: 24 * time.Hour},
		})
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(errors.Join(err, n.Close(context.Background(), false)))
		}
		mustRun(t, p, tenant.Key{},
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"INSERT INTO t (id) VALUES (1)",
		)
		// Jump W +20 days ahead so the term clock stamp sits 20 days ahead.
		sc.setOffset(20 * 24 * time.Hour)
		mustRun(t, p, tenant.Key{}, "INSERT INTO t (id) VALUES (2)")
		backgroundtest.RunFor(t, ex, v, 5*time.Second)

		// Step W back to real virtual time immediately before planned stop so
		// only closeCutAtStop observes W < cut.
		sc.setOffset(0)
		tBack := v.WallNow().Time().UTC()
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("node stopped with codes %v", *codes)
		}

		rfs := vfs.NewMem()
		res, err := backup.Restore(t.Context(), backup.RestoreOptions{
			FS: rfs, Store: store, DataDir: "/restored", Clock: v,
		})
		if err != nil {
			t.Fatalf("restore after planned stop: %v", err)
		}
		if res.TSafe >= res.CutTime {
			t.Fatalf("TSafe (%s) >= CutTime (%s); stop commit did not record stepped-back CutDate",
				time.Unix(0, int64(res.TSafe)).UTC(), time.Unix(0, int64(res.CutTime)).UTC())
		}
		safeTime := time.Unix(0, int64(res.TSafe)).UTC()
		if safeTime.Before(tBack.Add(-time.Second)) || safeTime.After(tBack.Add(time.Minute)) {
			t.Fatalf("TSafe = %s, want near stepped-back wall time %s", safeTime, tBack)
		}
	})
}

func TestPITRSequentialTwoShardWritesPreserveCausalOrderAcrossClockSkew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := &wallShiftClock{base: clock.Real{}}
		v := clock.NewVirtual(sc)
		mem := vfs.NewMem()
		store := objstore.NewMem()
		h, _, codes := testHalter()

		ex := backgroundtest.New(t, v)
		n, err := Open(Options{
			FS: mem, Dir: "/data", Clock: v, Stop: h.Stop, Executor: ex,
			SegmentSize: 1,
			Backup:      &backup.Options{Store: store, URL: "mem://dest", Retention: 24 * time.Hour},
		})
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(errors.Join(err, n.Close(context.Background(), false)))
		}
		tk, _, shard := oneShardTenants(t, p)
		if ids.ShardID(shard) == shardmap.GlobalID {
			t.Fatalf("expected tenant shard distinct from global, got %q", shard)
		}
		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE src (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE dst (id INT64, PRIMARY KEY (id)) SHARED",
		)
		backgroundtest.RunFor(t, ex, v, 2*time.Second)

		const rounds = 8
		var srcDates [rounds + 1]time.Time
		var dstDates [rounds + 1]time.Time
		advanceAndRun := func(d time.Duration) {
			if _, err := v.Advance(d); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		for r := 1; r <= rounds; r++ {
			if r == 4 {
				sc.setOffset(-30 * time.Minute)
				advanceAndRun(2 * time.Second)
			}
			advanceAndRun(500 * time.Millisecond)
			mustRun(t, p, tk, fmt.Sprintf("INSERT INTO src (id) VALUES (%d)", r))
			srcDates[r] = ids.EpochMicrosOf(v.WallNow().Time()).Time().UTC()

			advanceAndRun(500 * time.Millisecond)
			mustRun(t, p, tenant.Key{}, fmt.Sprintf("INSERT INTO dst (id) VALUES (%d)", r))
			dstDates[r] = ids.EpochMicrosOf(v.WallNow().Time()).Time().UTC()
		}
		advanceAndRun(5 * time.Second)
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("node stopped with codes %v", *codes)
		}

		makeRange := func(n int) []int64 {
			out := make([]int64, n)
			for i := range n {
				out[i] = int64(i + 1)
			}
			return out
		}
		checkCut := func(label string, target time.Time, wantSrc, wantDst []int64) {
			rfs := vfs.NewMem()
			if _, err := backup.Restore(t.Context(), backup.RestoreOptions{
				FS: rfs, Store: store, DataDir: "/r",
				ToTime: opt.Some(target), Clock: v,
			}); err != nil {
				t.Fatalf("%s: restore to %s: %v", label, target, err)
			}
			hr, _, _ := testHalter()
			exR := background.New(background.Options{Clock: v, Stepped: true})
			nR, err := Open(Options{
				FS: rfs, Dir: "/r", Clock: v, Stop: hr.Stop, Executor: exR,
				SegmentSize: 1,
			})
			if err != nil {
				t.Fatal(errors.Join(err, exR.Close()))
			}
			pR, err := nR.Lead(t.Context())
			if err != nil {
				t.Fatal(errors.Join(err, nR.Close(context.Background(), false), exR.Close()))
			}
			gotSrc, srcErr := queryInts(t.Context(), pR, tk, "SELECT id FROM src ORDER BY id")
			gotDst, dstErr := queryInts(t.Context(), pR, tenant.Key{}, "SELECT id FROM dst ORDER BY id")
			closeErr := errors.Join(nR.Close(context.Background(), true), exR.Close())
			if err := errors.Join(srcErr, dstErr, closeErr); err != nil {
				t.Fatalf("%s: query restored state: %v", label, err)
			}
			if !slices.Equal(gotSrc, wantSrc) || !slices.Equal(gotDst, wantDst) {
				t.Fatalf("%s (target=%s): got src=%v dst=%v, want src=%v dst=%v",
					label, target, gotSrc, gotDst, wantSrc, wantDst)
			}
		}

		for r := 4; r <= rounds; r++ {
			checkCut(fmt.Sprintf("round %d src", r), srcDates[r], makeRange(r), makeRange(r-1))
			checkCut(fmt.Sprintf("round %d dst", r), dstDates[r], makeRange(r), makeRange(r))
		}
	})
}
