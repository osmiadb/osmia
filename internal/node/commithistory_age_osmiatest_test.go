//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commithistory"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func openAgeTestNode(t *testing.T) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	n, err := Open(Options{
		FS:       vfs.NewMem(),
		Dir:      "mem",
		Clock:    clock.Real{},
		Executor: ex,
		Stop:     h.Stop,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return n, p
}

// TestNodeIdleShardTrim verifies that Pool's 30 s background trim task empties
// an idle shard's CommitHistory after 390 s without any new writes.
func TestNodeIdleShardTrim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, p := openAgeTestNode(t)
		tnA, _, shardA, _ := distinctShardTenants(t, p)
		shA := n.byID[ids.ShardID(shardA)]

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		mustRun(t, p, tnA, "INSERT INTO items (id, v) VALUES (1, 10)")
		n.o.Executor.RunUntilQuiet()

		if sz := shA.history.Size(); sz == 0 {
			t.Fatalf("expected non-empty history on shard %s after insert", shardA)
		}
		if sz := n.ref.HistorySize(); sz == 0 {
			t.Fatal("expected non-empty RefKV history after DDL")
		}
		appliedBefore := shA.history.AppliedLSN()

		// Leave the node idle for 390 s (> 330 s window + 30 s segment span +
		// 30 s trim period). Periodic stats flushes may commit new entries at
		// t0+390s for the earlier INSERT, so first confirm every entry from
		// t0 was dropped, then wait another 390 s with no stats left to flush
		// and assert both shard and RefKV histories are completely empty.
		<-clock.NewElapsedTimer(390 * time.Second).C()
		n.o.Executor.RunUntilQuiet()
		synctest.Wait()

		cLim, wLim, bLim := shA.history.LimitedLSNs()
		if cLim < appliedBefore || wLim < appliedBefore || bLim < appliedBefore {
			t.Fatalf("idle shard %s limited LSNs after first 390 s = (%d,%d,%d), want all >= %d", shardA, cLim, wLim, bLim, appliedBefore)
		}

		appliedAfterStats := shA.history.AppliedLSN()
		<-clock.NewElapsedTimer(390 * time.Second).C()
		n.o.Executor.RunUntilQuiet()
		synctest.Wait()

		if got := shA.history.AppliedLSN(); got != appliedAfterStats {
			t.Fatalf("expected no writes during idle window: applied went %d -> %d", appliedAfterStats, got)
		}
		if sz := shA.history.Size(); sz != 0 {
			t.Fatalf("idle shard %s history size after idle 390 s = %d, want 0", shardA, sz)
		}
		if sz := n.ref.HistorySize(); sz != 0 {
			t.Fatalf("idle RefKV history size after idle 390 s = %d, want 0", sz)
		}
	})
}

// TestNodeWatchGapCheckAgeDrop verifies that when an unintersecting write on a
// shard ages out and is dropped by the 30 s trim task, reconnecting Watch with
// the earlier watermark returns WATCH_STATE_CHANGED immediately.
func TestNodeWatchGapCheckAgeDrop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, p := openAgeTestNode(t)
		tnA, _, shardA, _ := distinctShardTenants(t, p)
		shA := n.byID[ids.ShardID(shardA)]

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE watched (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE other (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		mustRun(t, p, tnA, "INSERT INTO watched (id, v) VALUES (1, 1)")
		n.o.Executor.RunUntilQuiet()

		// Capture watermark w0 before writing to the unintersecting table.
		var w0 string
		qCtx := queryprocessor.WithWatermarkReport(t.Context(), func(w string) { w0 = w })
		if err := p.Query(qCtx, tnA, "SELECT id, v FROM watched WHERE id = 1", nil, noopWatchRows{}); err != nil {
			t.Fatalf("Query watched: %v", err)
		}
		if w0 == "" {
			t.Fatal("expected non-empty watermark w0")
		}
		w0LSN := shA.machine.AppliedLSN()

		// Commit a write to an unintersecting table on the same shard.
		mustRun(t, p, tnA, "INSERT INTO other (id, v) VALUES (99, 99)")
		n.o.Executor.RunUntilQuiet()

		// Advance until the 30 s trim task drops the segment of that write.
		<-clock.NewElapsedTimer(390 * time.Second).C()
		n.o.Executor.RunUntilQuiet()
		synctest.Wait()

		_, wLim, _ := shA.history.LimitedLSNs()
		if wLim <= w0LSN {
			t.Fatalf("watchOnly limited LSN = %d, want > watermark LSN %d", wLim, w0LSN)
		}

		// Reconnect Watch with after_watermark = w0; it must return
		// WATCH_STATE_CHANGED immediately without entering WATCHING.
		noopAuth := func() (opt.Val[auth.LivePrincipal], error) {
			return opt.None[auth.LivePrincipal](), nil
		}
		var mu sync.Mutex
		var frames []queryprocessor.WatchFrame
		err := queryprocessor.RunWatch(t.Context(), p, nil, queryprocessor.WatchRequest{
			Tenant:         tnA,
			SQL:            "SELECT id, v FROM watched WHERE id = 1",
			AfterWatermark: w0,
			Cap:            internalcap.MintLoopbackQuery(),
			CheckLiveAuth:  noopAuth,
			Send: func(f queryprocessor.WatchFrame) error {
				mu.Lock()
				frames = append(frames, f)
				mu.Unlock()
				if f.State == queryprocessor.WatchStateWatching {
					return errors.New("unexpected WATCH_STATE_WATCHING after history age drop")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("RunWatch after age drop: %v", err)
		}
		if len(frames) != 1 || frames[0].State != queryprocessor.WatchStateChanged || frames[0].Watermark == "" {
			t.Fatalf("RunWatch frames after age drop = %+v, want single WATCH_STATE_CHANGED", frames)
		}
	})
}

type pauseAfterFirstRow struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	count   int
}

func (r *pauseAfterFirstRow) Columns([]exec.Column) error { return nil }

func (r *pauseAfterFirstRow) Row([]types.Value) error {
	r.count++
	if r.count == 1 {
		r.once.Do(func() { close(r.entered) })
		<-r.release
	}
	return nil
}

// TestShortWindowTxConflictAndReadOnlyQuery verifies at the transaction layer
// (while staying well under the 5 min HoldMax) that dropping history by age
// makes a transaction with a read set fail with TX_CONFLICT while a read-only
// query holding the same old snapshot succeeds.
func TestShortWindowTxConflictAndReadOnlyQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, p := openAgeTestNode(t)
		tnA, _, shardA, _ := distinctShardTenants(t, p)
		shA := n.byID[ids.ShardID(shardA)]

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE t1 (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE t2 (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		mustRun(t, p, tnA, "INSERT INTO t1 (id, v) VALUES (1, 100), (2, 200)")
		n.o.Executor.RunUntilQuiet()

		// Install a short-window CommitHistory via constructor options on shA
		// and restart shA's term so its Adjudicator uses the short window.
		now := clock.MonoFromElapsed(0)
		var nowMu sync.Mutex
		readNow := func() clock.Mono {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		}
		advanceHist := func(d time.Duration) {
			nowMu.Lock()
			now = now.Add(d)
			nowMu.Unlock()
		}
		shortHist := commithistory.NewCommitHistory(
			shA.machine.AppliedLSN(),
			commithistory.WithWindow(5*time.Second),
			commithistory.WithSegmentSpan(time.Second),
			commithistory.WithClock(readNow),
		)
		curTerm := shA.state.Load().term
		n.endTerm(shA)
		shA.history = shortHist
		if err := n.startTerm(shA, journal.LeaderState{Term: curTerm, ReadyLSN: shA.machine.AppliedLSN()}); err != nil {
			t.Fatal(err)
		}

		// Hold a read-only Query cursor and an interactive read-write
		// transaction on the same snapshot LSN before the write to t2.
		rows := &pauseAfterFirstRow{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		qWorker := testworkers.Start(1, func(int) error {
			return p.Query(t.Context(), tnA, "SELECT id, v FROM t1 ORDER BY id", nil, rows)
		})
		<-rows.entered

		txErr := p.Transaction(t.Context(), queryprocessor.Begin{
			Tenant: tnA,
			Cap:    internalcap.MintLoopbackDataTx(),
		}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
			if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT v FROM t1 WHERE id = 1"}); err != nil {
				return queryprocessor.Rollback, err
			}
			if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO t1 (id, v) VALUES (3, 300)"}); err != nil {
				return queryprocessor.Rollback, err
			}
			// Commit an unintersecting write to t2, then age out its segment.
			mustRun(t, p, tnA, "INSERT INTO t2 (id, v) VALUES (1, 1)")
			n.o.Executor.RunUntilQuiet()
			advanceHist(10 * time.Second)
			shortHist.Trim()
			return queryprocessor.Commit, nil
		})

		close(rows.release)
		qErr := qWorker.Wait()

		if txErr == nil {
			t.Fatal("expected interactive tx on aged-out snapshot to fail with TX_CONFLICT, got nil")
		}
		dbErr, ok := errors.AsType[*dberr.Error](txErr)
		if !ok || dbErr.Reason() != reasons.TxConflict {
			t.Fatalf("interactive tx err = %v, want TX_CONFLICT", txErr)
		}
		if qErr != nil {
			t.Fatalf("read-only Query on same old snapshot failed after history age drop: %v", qErr)
		}
		if rows.count != 2 {
			t.Fatalf("read-only Query saw %d rows, want 2", rows.count)
		}
	})
}

// TestSnapshotAndCommitHistoryShareMonoClock verifies that snapshots and the
// commit-history Pool share the node's monotonic clock: a transaction stays
// alive across 290 s of virtual advances while other rows commit and commits
// cleanly, then after 400 s more and a Pool.step run the history drops those
// commits and osmia_tx_history_bytes falls.
func TestSnapshotAndCommitHistoryShareMonoClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v})
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:       vfs.NewMem(),
			Dir:      "mem",
			Clock:    v,
			Executor: ex,
			Stop:     h.Stop,
			Metrics:  reg,
		})
		if err != nil {
			_ = ex.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cerr := n.Close(context.Background(), false); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
			if cerr := ex.Close(); cerr != nil {
				t.Errorf("ex.Close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		tnA, _, shardA, _ := distinctShardTenants(t, p)
		shA := n.byID[ids.ShardID(shardA)]

		mustRun(t, p, tenant.Key{},
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE t1 (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE t2 (tn tk_string, id INT64, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
		)
		mustRun(t, p, tnA, "INSERT INTO t1 (id, v) VALUES (1, 100)")
		ex.RunUntilQuiet()

		pad := strings.Repeat("p", 512)
		txErr := p.Transaction(t.Context(), queryprocessor.Begin{
			Tenant: tnA,
			Cap:    internalcap.MintLoopbackDataTx(),
		}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
			if _, err := it.Execute(queryprocessor.Step{SQL: "SELECT v FROM t1 WHERE id = 1"}); err != nil {
				return queryprocessor.Rollback, err
			}
			for i := range 10 {
				if _, err := v.Advance(29 * time.Second); err != nil {
					return queryprocessor.Rollback, err
				}
				mustRun(t, p, tnA, fmt.Sprintf("INSERT INTO t2 (id, pad) VALUES (%d, '%s')", i+1, pad))
			}
			if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO t1 (id, v) VALUES (2, 200)"}); err != nil {
				return queryprocessor.Rollback, err
			}
			return queryprocessor.Commit, nil
		})
		if txErr != nil {
			t.Fatalf("interactive tx across 290 s of advances failed: %v", txErr)
		}
		ex.RunUntilQuiet()
		committedLSN := shA.history.AppliedLSN()

		txHistoryBytes := func() int64 {
			t.Helper()
			line := scrapeMetricLines(t, reg)["osmia_tx_history_bytes"]
			raw, ok := strings.CutPrefix(line, "osmia_tx_history_bytes ")
			if !ok {
				t.Fatalf("missing or malformed osmia_tx_history_bytes line: %q", line)
			}
			val, perr := strconv.ParseInt(raw, 10, 64)
			if perr != nil {
				t.Fatalf("parse osmia_tx_history_bytes %q: %v", line, perr)
			}
			return val
		}
		before := txHistoryBytes()
		if before <= 0 {
			t.Fatalf("osmia_tx_history_bytes before trim = %d, want > 0", before)
		}

		// Advance 400 s more (past the 330 s Window) and run Pool.step via the executor.
		if _, err := v.Advance(400 * time.Second); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		synctest.Wait()

		cLim, _, _ := shA.history.LimitedLSNs()
		if cLim < committedLSN {
			t.Fatalf("conflict limited LSN after +400 s = %d, want >= %d", cLim, committedLSN)
		}
		after := txHistoryBytes()
		if after >= before {
			t.Fatalf("osmia_tx_history_bytes did not fall after +400 s and trim: before=%d after=%d", before, after)
		}
	})
}
