//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func openWALGateNode(t *testing.T, fsys vfs.FS, amount int64) (*Node, *queryprocessor.Processor, *clock.Virtual, *[]int) {
	t.Helper()
	h, _, codes := testHalter()
	clk := clock.NewVirtual(clock.Real{})
	n, err := Open(withExecutor(t, Options{
		FS:               fsys,
		Dir:              "data",
		Clock:            clk,
		Stop:             h.Stop,
		CheckpointAmount: amount,
		SegmentSize:      64 << 20,
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), false); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	return n, lead, clk, codes
}

func fillWALToCap(t *testing.T, lead *queryprocessor.Processor, n *Node, capBytes int64) {
	t.Helper()
	// Keep row bodies strictly below the osmiatest 256-byte large-value threshold
	// so every INSERT writes inline bytes to the WAL.
	body := strings.Repeat("w", 180)
	for i := 0; n.checkpointer.Pending() < capBytes; i++ {
		sql := "INSERT INTO gate_t (id, body) VALUES ($p1, $p2)"
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
			SQL:    sql,
			Params: paramsOf(types.Int64Value(int64(i+1000)), types.StringValue(body)),
		}}, nil, nil); err != nil {
			t.Fatalf("fill INSERT %d: %v", i, err)
		}
		if i > 2000 {
			t.Fatalf("failed to fill WAL gate to %d bytes; stuck at %d", capBytes, n.checkpointer.Pending())
		}
	}
}

func distinctGateTenants(t *testing.T, n *Node, count int) []string {
	t.Helper()
	used := map[ids.ShardID]bool{shardmap.MetaID: true, shardmap.GlobalID: true}
	var out []string
	for i := range 200 {
		name := fmt.Sprintf("tn-%d", i)
		sh := shardOf(n, name)
		if used[sh.id] {
			continue
		}
		used[sh.id] = true
		out = append(out, name)
		if len(out) == count {
			return out
		}
	}
	t.Fatalf("could not find %d tenants on distinct shards", count)
	return nil
}

// Scenario 1: INSERT, queue ACK, and deadline Extend all block at
// journalroom.Append when the WAL gate reaches 3 * CheckpointAmount, while
// already-committed entries continue applying; releasing the checkpoint lets
// all three commit.
func TestWALGateBlocksInsertAckExtendWhileCommittedEntriesApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const amount = 4 << 10
		const capBytes = 3 * amount
		n, lead, _, _ := openWALGateNode(t, vfs.NewMem(), amount)

		runBatch(t, lead,
			queryprocessor.Step{SQL: "CREATE TENANT TYPE tk_string AS STRING"},
			queryprocessor.Step{SQL: "CREATE TABLE gate_t (id INT64, body STRING, PRIMARY KEY (id))"},
			queryprocessor.Step{SQL: "CREATE QUEUE tq (org tk_string, body STRING) TENANT KEY (org)"},
		)
		tns := distinctGateTenants(t, n, 2)
		tkA := tkTenant(t, lead, tns[0])
		tkB := tkTenant(t, lead, tns[1])
		if _, err := executeTx(lead, t.Context(), tkA, []queryprocessor.Step{{SQL: "EMIT INTO tq (body) VALUES ('msg-a')"}}, nil, nil); err != nil {
			t.Fatalf("emit A: %v", err)
		}
		if _, err := executeTx(lead, t.Context(), tkB, []queryprocessor.Step{{SQL: "EMIT INTO tq (body) VALUES ('msg-b')"}}, nil, nil); err != nil {
			t.Fatalf("emit B: %v", err)
		}
		wA, err := n.Delivery().Subscribe(t.Context(), "tq", tkA, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("subscribe A: %v", err)
		}
		defer wA.Close()
		wB, err := n.Delivery().Subscribe(t.Context(), "tq", tkB, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("subscribe B: %v", err)
		}
		defer wB.Close()
		if err := wA.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		if err := wB.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		dA, err := wA.Next(t.Context())
		if err != nil {
			t.Fatalf("next A: %v", err)
		}
		dB, err := wB.Next(t.Context())
		if err != nil {
			t.Fatalf("next B: %v", err)
		}

		// Hold one committed entry before apply on shard_1 while filling the
		// gate, then hold the checkpointer so WAL hits >= 3 * amount.
		releaseCP := n.checkpointer.HoldStage()
		defer releaseCP()

		// Fill WAL to just below cap, commit an entry held before apply, then
		// push past cap.
		shApply := shardOf(n, tns[0])
		holdLSN := shApply.log.CommittedLSN() + 1
		applyEntered := make(chan struct{})
		releaseApply := make(chan struct{})
		var enterOnce, relOnce sync.Once
		endApply := func() { relOnce.Do(func() { close(releaseApply) }) }
		defer endApply()
		beforeHook := func(sh *shardUnit, lsn logentry.LSN) {
			if sh == shApply && lsn == holdLSN {
				enterOnce.Do(func() { close(applyEntered) })
				<-releaseApply
			}
		}
		n.hooks.beforeApply.Store(&beforeHook)
		defer n.hooks.beforeApply.Store(nil)

		entries, _ := sizedEntries(t, 1)
		heldTicket := appendCommittedToShard(t, shApply, entries[0])
		<-applyEntered

		fillWALToCap(t, lead, n, capBytes)

		// Now gate is full on global, shard A, and shard B. Start INSERT, ACK,
		// and Extend concurrently on three distinct shards.
		insDone := make(chan error, 1)
		ackDone := make(chan error, 1)
		extDone := make(chan error, 1)
		w := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
					SQL:    "INSERT INTO gate_t (id, body) VALUES ($p1, $p2)",
					Params: paramsOf(types.Int64Value(9999), types.StringValue("blocked")),
				}}, nil, nil)
				insDone <- err
			case 1:
				_, err := executeTx(lead, t.Context(), tkA, []queryprocessor.Step{{
					SQL:    "ACK ON tq $p1",
					Params: paramsOf(types.StringValue(dA.Receipt)),
				}}, nil, nil)
				ackDone <- err
			case 2:
				extDone <- n.Delivery().Extend(t.Context(), delivery.Extension{
					Kind:    delivery.DeliveryExtension,
					Target:  "tq",
					Tenant:  deliveredTenant(t, dB),
					Receipt: dB.Receipt,
				}, 0, internalcap.MintLoopbackExtend())
			}
			return nil
		})
		synctest.Wait()
		if len(insDone) != 0 || len(ackDone) != 0 || len(extDone) != 0 {
			t.Fatalf("expected INSERT/ACK/Extend all blocked at full gate (ins=%d ack=%d ext=%d)", len(insDone), len(ackDone), len(extDone))
		}

		// Already-committed entry on shApply must finish applying even while
		// the WAL gate is full and the checkpointer is held.
		endApply()
		<-shApply.machine.Views().Wait(heldTicket.LSN())
		synctest.Wait()
		if len(insDone) != 0 || len(ackDone) != 0 || len(extDone) != 0 {
			t.Fatalf("expected INSERT/ACK/Extend still blocked before checkpoint (ins=%d ack=%d ext=%d)", len(insDone), len(ackDone), len(extDone))
		}

		releaseCP()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if err := <-insDone; err != nil {
			t.Fatalf("INSERT after checkpoint release: %v", err)
		}
		if err := <-ackDone; err != nil {
			t.Fatalf("ACK after checkpoint release: %v", err)
		}
		if err := <-extDone; err != nil {
			t.Fatalf("Extend after checkpoint release: %v", err)
		}
	})
}

// Scenario 2 (node integration with real diskmon.Monitor): entering DISK_FULL
// while waiting at the full gate immediately rejects INSERT with DISK_FULL
// while DROP TABLE and ACK keep waiting until checkpoint releases.
func TestWALGateDiskFullWakesRejectedInsertAndKeepsAllowedDropAndAckWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var avail atomic.Uint64
		avail.Store(10 << 30)
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnStatfs: func(vfs.FS, string) (vfs.DiskSpace, error) {
				return vfs.DiskSpace{Avail: avail.Load(), Total: 10 << 30}, nil
			},
		}
		const amount = 4 << 10
		const capBytes = 3 * amount
		n, lead, _, _ := openWALGateNode(t, fsys, amount)

		runBatch(t, lead,
			queryprocessor.Step{SQL: "CREATE TENANT TYPE tk_string AS STRING"},
			queryprocessor.Step{SQL: "CREATE TABLE gate_t (id INT64, body STRING, PRIMARY KEY (id))"},
			queryprocessor.Step{SQL: "CREATE TABLE drop_t (id INT64, PRIMARY KEY (id))"},
			queryprocessor.Step{SQL: "CREATE QUEUE tq (org tk_string, body STRING) TENANT KEY (org)"},
		)
		tns := distinctGateTenants(t, n, 1)
		tkA := tkTenant(t, lead, tns[0])
		if _, err := executeTx(lead, t.Context(), tkA, []queryprocessor.Step{{SQL: "EMIT INTO tq (body) VALUES ('msg-a')"}}, nil, nil); err != nil {
			t.Fatalf("emit A: %v", err)
		}
		wA, err := n.Delivery().Subscribe(t.Context(), "tq", tkA, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatalf("subscribe A: %v", err)
		}
		defer wA.Close()
		if err := wA.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		dA, err := wA.Next(t.Context())
		if err != nil {
			t.Fatalf("next A: %v", err)
		}

		releaseCP := n.checkpointer.HoldStage()
		defer releaseCP()
		fillWALToCap(t, lead, n, capBytes)

		insDone := make(chan error, 1)
		dropDone := make(chan error, 1)
		ackDone := make(chan error, 1)
		w := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
					SQL:    "INSERT INTO gate_t (id, body) VALUES ($p1, $p2)",
					Params: paramsOf(types.Int64Value(8888), types.StringValue("reject-me")),
				}}, nil, nil)
				insDone <- err
			case 1:
				_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
					SQL: "DROP TABLE drop_t",
				}}, nil, nil)
				dropDone <- err
			case 2:
				_, err := executeTx(lead, t.Context(), tkA, []queryprocessor.Step{{
					SQL:    "ACK ON tq $p1",
					Params: paramsOf(types.StringValue(dA.Receipt)),
				}}, nil, nil)
				ackDone <- err
			}
			return nil
		})
		synctest.Wait()
		if len(insDone) != 0 || len(dropDone) != 0 || len(ackDone) != 0 {
			t.Fatalf("expected all ops waiting before DISK_FULL (ins=%d drop=%d ack=%d)", len(insDone), len(dropDone), len(ackDone))
		}

		avail.Store(uint64(n.diskMon.StopBytes()) - 1)
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatalf("RefreshDiskSpace: %v", err)
		}
		if !n.diskMon.IsDiskFull() {
			t.Fatal("expected IsDiskFull() == true at StopBytes - 1")
		}
		synctest.Wait()
		var insErr error
		select {
		case insErr = <-insDone:
		default:
			t.Fatal("INSERT stayed blocked after DISK_FULL transition")
		}
		if de, ok := errors.AsType[*dberr.Error](insErr); !ok || de.Reason() != reasons.DiskFull {
			t.Fatalf("INSERT err on DISK_FULL = %v, want DISK_FULL", insErr)
		}
		if len(dropDone) != 0 || len(ackDone) != 0 {
			t.Fatalf("allowed ops ended early on DISK_FULL (drop=%d ack=%d)", len(dropDone), len(ackDone))
		}

		releaseCP()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if err := <-dropDone; err != nil {
			t.Fatalf("DROP TABLE after checkpoint release: %v", err)
		}
		if err := <-ackDone; err != nil {
			t.Fatalf("ACK after checkpoint release: %v", err)
		}
	})
}

// Scenario 3: with WAL full, DROP TABLE, TRUNCATE TABLE, and KILL QUERY
// targeting a write waiting at the gate all complete cleanly once the
// checkpoint releases (preserving EnterCommit's detach from KILL QUERY).
func TestWALGateDDLAndKillQueryCompleteAfterRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const amount = 4 << 10
		const capBytes = 3 * amount
		n, lead, _, _ := openWALGateNode(t, vfs.NewMem(), amount)

		runBatch(t, lead,
			queryprocessor.Step{SQL: "CREATE TABLE gate_t (id INT64, body STRING, PRIMARY KEY (id))"},
			queryprocessor.Step{SQL: "CREATE TABLE drop_t (id INT64, PRIMARY KEY (id))"},
			queryprocessor.Step{SQL: "CREATE TABLE trunc_t (id INT64, PRIMARY KEY (id))"},
		)
		runBatch(t, lead, queryprocessor.Step{SQL: "INSERT INTO trunc_t (id) VALUES (1)"})

		releaseCP := n.checkpointer.HoldStage()
		defer releaseCP()
		fillWALToCap(t, lead, n, capBytes)

		targetDone := make(chan error, 1)
		dropDone := make(chan error, 1)
		truncDone := make(chan error, 1)
		killDone := make(chan error, 1)

		wTarget := testworkers.Start(1, func(int) error {
			_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
				SQL:    "INSERT INTO gate_t (id, body) VALUES ($p1, $p2)",
				Params: paramsOf(types.Int64Value(7777), types.StringValue("kill-target")),
			}}, nil, nil)
			targetDone <- err
			return nil
		})
		synctest.Wait()

		var targetID ids.QueryID
		for _, sn := range n.inFlight.List() {
			if sn.Kind != 0 {
				targetID = sn.ID
				break
			}
		}
		if targetID == (ids.QueryID{}) {
			t.Fatal("could not find in-flight gated write in inFlight registry")
		}

		wRest := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "DROP TABLE drop_t"}}, nil, nil)
				dropDone <- err
			case 1:
				_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "TRUNCATE TABLE trunc_t"}}, nil, nil)
				truncDone <- err
			case 2:
				_, err := lead.Control(t.Context(), fmt.Sprintf("KILL QUERY '%s'", targetID), nil, internalcap.MintLoopbackControl())
				killDone <- err
			}
			return nil
		})
		synctest.Wait()
		if len(targetDone) != 0 || len(dropDone) != 0 || len(truncDone) != 0 || len(killDone) != 0 {
			t.Fatalf("expected target/DROP/TRUNCATE/KILL waiting before release (target=%d drop=%d trunc=%d kill=%d)",
				len(targetDone), len(dropDone), len(truncDone), len(killDone))
		}

		releaseCP()
		if err := wTarget.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := wRest.Wait(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if err := <-targetDone; err != nil {
			t.Fatalf("target write after release: %v", err)
		}
		if err := <-dropDone; err != nil {
			t.Fatalf("DROP TABLE after release: %v", err)
		}
		if err := <-truncDone; err != nil {
			t.Fatalf("TRUNCATE TABLE after release: %v", err)
		}
		if err := <-killDone; err != nil {
			t.Fatalf("KILL QUERY after release: %v", err)
		}
	})
}

// Scenario 6: ReserveClosedCut waits cleanly behind a gated writer and
// succeeds once the checkpoint releases.
func TestWALGateReserveClosedCutWaitsAndSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const amount = 4 << 10
		const capBytes = 3 * amount
		n, lead, _, _ := openWALGateNode(t, vfs.NewMem(), amount)

		runBatch(t, lead,
			queryprocessor.Step{SQL: "CREATE TABLE gate_t (id INT64, body STRING, PRIMARY KEY (id))"},
		)
		releaseCP := n.checkpointer.HoldStage()
		defer releaseCP()
		fillWALToCap(t, lead, n, capBytes)

		// Start the writer first so it acquires global's serial token and
		// blocks at the full gate before ReserveClosedCut runs.
		writeDone := make(chan error, 1)
		cutDone := make(chan error, 1)
		var closed time.Time
		wWrite := testworkers.Start(1, func(int) error {
			_, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
				SQL:    "INSERT INTO gate_t (id, body) VALUES ($p1, $p2)",
				Params: paramsOf(types.Int64Value(6666), types.StringValue("before-cut")),
			}}, nil, nil)
			writeDone <- err
			return nil
		})
		synctest.Wait()
		if len(writeDone) != 0 {
			t.Fatalf("writer returned early while gate was full: %v", <-writeDone)
		}
		wCut := testworkers.Start(1, func(int) error {
			var err error
			closed, err = n.ReserveClosedCut(t.Context())
			cutDone <- err
			return nil
		})
		synctest.Wait()
		if len(writeDone) != 0 || len(cutDone) != 0 {
			t.Fatalf("expected writer and ReserveClosedCut waiting (write=%d cut=%d)", len(writeDone), len(cutDone))
		}

		releaseCP()
		if err := wWrite.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := wCut.Wait(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if err := <-writeDone; err != nil {
			t.Fatalf("gated writer: %v", err)
		}
		if err := <-cutDone; err != nil {
			t.Fatalf("ReserveClosedCut: %v", err)
		}
		if closed.IsZero() {
			t.Fatal("ReserveClosedCut returned zero time")
		}
	})
}

// Scenario 7: a checkpoint starts with almost no pending bytes, and 3 * amount
// bytes enter and apply after its cut and before turn; a small waiting writer
// stays blocked until the next checkpoint runs without advancing the timer,
// and then commits.
func TestWALGateCheckpointBetweenCutAndTurnStartsNextWithoutTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries, size := sizedEntries(t, 40)
		amount := 4 * size
		capBytes := 3 * amount
		n, _, clk, _ := openWALGateNode(t, vfs.NewMem(), amount)
		// Clear bootstrap entries written by Lead so checkpoint #1 starts near 0.
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("initial Checkpoint: %v", err)
		}
		if got := n.checkpointer.Pending(); got != 0 {
			t.Fatalf("pending after initial Checkpoint = %d, want 0", got)
		}

		// Start with one tiny entry far below amount.
		tk0 := appendCommittedToShard(t, n.global, entries[0])
		<-n.global.machine.Views().Wait(tk0.LSN())
		if n.checkpointer.Pending() >= amount {
			t.Fatalf("initial pending = %d, want < %d", n.checkpointer.Pending(), amount)
		}
		startTime := clk.WallNow().Time()

		var cuts atomic.Int32
		afterCutEntered := make(chan struct{})
		proceedToTurn := make(chan struct{})
		releaseCut2 := make(chan struct{})
		var cut1Once, cut2Once sync.Once
		endCut1 := func() { cut1Once.Do(func() { close(proceedToTurn) }) }
		endCut2 := func() { cut2Once.Do(func() { close(releaseCut2) }) }
		defer endCut1()
		defer endCut2()

		var beforeCut1 int64
		var waitingErr, hookErr error
		n.checkpointer.SetAfterCutHook(func() {
			switch cuts.Add(1) {
			case 1:
				// Between Cut and turn: record pre-existing pending bytes and
				// add >= capBytes more so pending stays >= capBytes even after
				// checkpoint #1 frees entries[0]. Stop below capBytes first,
				// then send one entry that carries the remaining bytes because
				// Gate.Take accepts any single entry while wal < capBytes.
				beforeCut1 = n.checkpointer.Pending()
				var lastLSN logentry.LSN
				entryCost := size + 16
				next := 1
				for next < len(entries) && n.checkpointer.Pending()+entryCost < capBytes {
					tk := appendCommittedToShard(t, n.global, entries[next])
					lastLSN = tk.LSN()
					next++
				}
				if rem := capBytes - (n.checkpointer.Pending() - beforeCut1); rem > 0 {
					fill, err := logentry.EncodeEntry(logentry.Entry{
						LeaderTime: ids.StampOf(time.Unix(1_700_000_050, 0)),
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("cap-fill"), Value: []byte(strings.Repeat("x", int(rem)))}},
					})
					if err != nil {
						hookErr = err
						close(afterCutEntered)
						return
					}
					tk := appendCommittedToShard(t, n.global, fill)
					lastLSN = tk.LSN()
				}
				if lastLSN != 0 {
					<-n.global.machine.Views().Wait(lastLSN)
				}
				close(afterCutEntered)
				<-proceedToTurn
			case 2:
				<-releaseCut2
			}
		})
		defer n.checkpointer.SetAfterCutHook(nil)

		n.checkpointer.TriggerNow()
		<-afterCutEntered
		if hookErr != nil {
			t.Fatal(hookErr)
		}
		if got := n.checkpointer.Pending() - beforeCut1; got < capBytes {
			t.Fatalf("added pending between cut and turn = %d (total=%d before=%d), want >= %d",
				got, n.checkpointer.Pending(), beforeCut1, capBytes)
		}

		// Queue a single small waiting write (< amount) behind the full gate
		// BEFORE checkpoint #1 takes turn, so its own AfterApply cannot start
		// checkpoint #2.
		dec, derr := logentry.DecodeEntry(1, entries[len(entries)-1])
		if derr != nil {
			t.Fatal(derr)
		}
		if n.global.run.isClosed() {
			t.Fatalf("global journalRun exited: %v", n.failureErr())
		}
		writerDone := make(chan struct{})
		waiters := testworkers.Start(1, func(int) error {
			defer close(writerDone)
			ans, err := n.global.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           n.global.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(n.global.catalogVersion()),
				MinCommitTime:      opt.Some(ids.StampOf(time.Unix(1_700_000_100, 0))),
				Mutations:          dec.Mutations,
				DiskFullPolicy:     commitrequest.DiskFullRejectClient,
			})
			if err != nil {
				waitingErr = err
				return nil
			}
			if ans.Kind != commitrequest.Committed || ans.Ticket.LSN() == 0 {
				waitingErr = fmt.Errorf("waiting commit answer = %+v, want Committed", ans)
				return nil
			}
			<-n.global.run.waitPassed(ans.Ticket.LSN())
			return nil
		})
		synctest.Wait()
		select {
		case <-writerDone:
			t.Fatal("waiting writer returned while gate was full before checkpoint #1 took turn")
		default:
		}

		endCut1()
		synctest.Wait()
		if got := cuts.Load(); got < 2 {
			t.Fatalf("cuts = %d without advancing timer (pending=%d amount=%d cap=%d), want >= 2", got, n.checkpointer.Pending(), amount, capBytes)
		}
		select {
		case <-writerDone:
			t.Fatal("waiting writer committed before checkpoint #2 completed")
		default:
		}
		endCut2()

		if err := waiters.Wait(); err != nil {
			t.Fatal(err)
		}
		if waitingErr != nil {
			t.Fatalf("waiting writer err = %v", waitingErr)
		}
		if n.global.run.isClosed() {
			t.Fatalf("global journalRun exited: %v", n.failureErr())
		}
		synctest.Wait()
		n.o.Executor.RunUntilQuiet()
		if !clk.WallNow().Time().Equal(startTime) {
			t.Fatalf("clock moved from %v to %v", startTime, clk.WallNow().Time())
		}
		if got := n.checkpointer.Pending(); got == 0 || got >= amount {
			t.Fatalf("final Pending = %d (amount=%d), want only the small waiting entry in (0, %d)", got, amount, amount)
		}
		if got := cuts.Load(); got != 2 {
			t.Fatalf("cuts = %d, want 2 (small writer must not trigger a third checkpoint)", got)
		}
	})
}

// Press callback wiring: when the gate fills while shard apply is held (so
// AfterApply never calls requestAmount), a gated writer hitting Full invokes
// Gate.Press -> RequestAmount and starts the checkpoint before apply releases.
func TestWALGatePressStartsCheckpointWhileApplyIsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries, size := sizedEntries(t, 40)
		amount := 4 * size
		capBytes := 3 * amount
		n, _, _, _ := openWALGateNode(t, vfs.NewMem(), amount)
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		hold := n.global.log.CommittedLSN() + 1
		applyEntered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce, relOnce sync.Once
		endApply := func() { relOnce.Do(func() { close(release) }) }
		defer endApply()
		before := func(sh *shardUnit, lsn logentry.LSN) {
			if sh == n.global && lsn == hold {
				enterOnce.Do(func() { close(applyEntered) })
				<-release
			}
		}
		n.hooks.beforeApply.Store(&before)
		defer n.hooks.beforeApply.Store(nil)

		var cuts atomic.Int32
		n.checkpointer.SetAfterCutHook(func() { cuts.Add(1) })
		defer n.checkpointer.SetAfterCutHook(nil)

		// Fill walGate to >= capBytes with raw appends while apply is held.
		// Every raw append must be Accepted (never Full), so Gate.Press has
		// not fired yet.
		for i := 0; n.checkpointer.Pending() < capBytes; i++ {
			if i >= len(entries) {
				t.Fatalf("ran out of entries before reaching cap %d (pending=%d)", capBytes, n.checkpointer.Pending())
			}
			res, err := n.global.log.Append(t.Context(), entries[i])
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := res.(logentry.Accepted); !ok {
				t.Fatalf("raw append %d returned %T while filling below cap %d", i, res, capBytes)
			}
			if i == 0 {
				<-applyEntered
			}
		}
		synctest.Wait()
		if got := cuts.Load(); got != 0 {
			t.Fatalf("cuts before gated writer hit Full = %d, want 0", got)
		}

		dec, err := logentry.DecodeEntry(1, entries[len(entries)-1])
		if err != nil {
			t.Fatal(err)
		}
		var commitErr error
		writerDone := make(chan struct{})
		w := testworkers.Start(1, func(int) error {
			defer close(writerDone)
			ans, err := n.global.currentAdj().Commit(t.Context(), commitrequest.Request{
				Snapshot:           n.global.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(n.global.catalogVersion()),
				MinCommitTime:      opt.Some(ids.StampOf(time.Unix(1_700_000_100, 0))),
				Mutations:          dec.Mutations,
				DiskFullPolicy:     commitrequest.DiskFullRejectClient,
			})
			if err != nil {
				commitErr = err
				return nil
			}
			if ans.Kind != commitrequest.Committed || ans.Ticket.LSN() == 0 {
				commitErr = fmt.Errorf("gated commit answer = %+v, want Committed", ans)
				return nil
			}
			<-n.global.run.waitPassed(ans.Ticket.LSN())
			return nil
		})
		synctest.Wait()
		cutsWhileHeld := cuts.Load()
		select {
		case <-writerDone:
			t.Fatal("gated writer returned while apply and checkpoint were held")
		default:
		}
		if cutsWhileHeld != 1 {
			t.Fatalf("cuts while apply was held = %d, want 1 (Gate.Press -> RequestAmount)", cutsWhileHeld)
		}

		endApply()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if commitErr != nil {
			t.Fatalf("gated writer err = %v", commitErr)
		}
		n.o.Executor.RunUntilQuiet()
		if got := n.checkpointer.Pending(); got == 0 || got >= amount {
			t.Fatalf("final Pending = %d, want only the gated writer entry in (0, %d)", got, amount)
		}
	})
}
