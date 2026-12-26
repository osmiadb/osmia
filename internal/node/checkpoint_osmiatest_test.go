//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type snapshotLog struct {
	journal.Log
	committed atomic.Uint64
	installCh chan journal.Snapshot
	installed chan struct{}
	closeOnce sync.Once
}

func (l *snapshotLog) stopInstall() {
	l.closeOnce.Do(func() { close(l.installCh) })
}

func (l *snapshotLog) CommittedLSN() logentry.LSN {
	return logentry.LSN(l.committed.Load())
}

func (l *snapshotLog) Run(ctx context.Context, sm journal.StateMachine) error {
	snap, ok := <-l.installCh
	if !ok {
		return ctx.Err()
	}
	if err := sm.InstallSnapshot(snap); err != nil {
		return err
	}
	l.committed.Store(uint64(max(l.committed.Load(), uint64(snap.LSN()))))
	close(l.installed)
	<-ctx.Done()
	return ctx.Err()
}

func openJournalsWithSnapshot(t *testing.T, target ids.ShardID, committed logentry.LSN) (map[ids.ShardID]journal.Log, *snapshotLog) {
	t.Helper()
	cl := mem.NewCluster(gate.New(gate.Config{}))
	allIDs := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
	logs := make(map[ids.ShardID]journal.Log, len(allIDs))
	var sl *snapshotLog
	for _, id := range allIDs {
		l, err := cl.Shard(id)
		if err != nil {
			t.Fatalf("mem shard %q: %v", id, err)
		}
		if id == target {
			sl = &snapshotLog{
				Log:       l,
				installCh: make(chan journal.Snapshot, 1),
				installed: make(chan struct{}),
			}
			sl.committed.Store(uint64(committed))
			logs[id] = sl
			continue
		}
		logs[id] = l
	}
	return logs, sl
}

type hookDir struct {
	vfs.Dir
	onSync func(vfs.Dir) error
}

func (d hookDir) Sync() error {
	if d.onSync != nil {
		return d.onSync(d.Dir)
	}
	return d.Dir.Sync()
}

// TestTheApplyBoundsTheCommitLogWhenTheTaskDoesNotRun verifies that the apply
// fallback bounds pending WAL bytes at four times Config.Amount both when the
// checkpoint stage is held and when the stage is waiting in step 2 before turn.
func TestTheApplyBoundsTheCommitLogWhenTheTaskDoesNotRun(t *testing.T) {
	t.Run("stage_held", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entries, size := sizedEntries(t, 40)
			s := openSlowCheckpointAt(t, 4*size)
			defer pauseBackgroundTasks(s.n.o.Executor)()
			defer s.n.checkpointer.HoldStage()()
			limit := 4 * 4 * size
			var most int64
			for _, data := range entries[2:] {
				if err := s.apply(t.Context(), data); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				most = max(most, s.n.checkpointer.Pending())
			}
			if most >= limit || most <= limit/2 {
				t.Errorf("the CommitLog held up to %d bytes that wait for a checkpoint, want under the limit of %d and over half of it", most, limit)
			}
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("close the node: %v", err)
			}
		})
	})

	t.Run("stage_waiting_in_step_2", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entries, size := sizedEntries(t, 40)
			s := openSlowCheckpointAt(t, 4*size)
			defer pauseBackgroundTasks(s.n.o.Executor)()

			inStep2 := make(chan struct{})
			releaseStep2 := make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			endStep2 := func() { releaseOnce.Do(func() { close(releaseStep2) }) }
			defer endStep2()
			s.n.checkpointer.SetAfterCutHook(func() {
				enteredOnce.Do(func() {
					close(inStep2)
					<-releaseStep2
				})
			})
			s.n.checkpointer.TriggerNow()
			<-inStep2

			limit := 4 * 4 * size
			var most int64
			for _, data := range entries[2:] {
				if err := s.apply(t.Context(), data); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				most = max(most, s.n.checkpointer.Pending())
			}
			if most >= limit || most <= limit/2 {
				t.Errorf("the CommitLog held up to %d bytes while stage waited in step 2, want under the limit of %d and over half of it", most, limit)
			}
			endStep2()
			s.n.checkpointer.SetAfterCutHook(nil)
			s.n.o.Executor.RunUntilQuiet()
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("close the node: %v", err)
			}
		})
	})
}

// TestApplyCompletesWhileCommitLogUnlinkSyncBlocks verifies that Checkpointed
// runs outside applyMu so a CommitLog unlink/dirsync stall does not block
// shard Apply.
func TestApplyCompletesWhileCommitLogUnlinkSyncBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		var armRemove atomic.Bool
		var removedWAL atomic.Bool
		var holdNextDirSync atomic.Bool
		var applyHeld atomic.Bool
		dirSyncEntered := make(chan struct{})
		releaseDirSync := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		endHold := func() { releaseOnce.Do(func() { close(releaseDirSync) }) }
		defer endHold()

		var n *Node
		walPrefix := filepath.ToSlash(filepath.Join("data", WALDir))
		hfs := &vfstest.HookFS{
			Base: mem,
			OnRemove: func(base vfs.FS, name string) error {
				if armRemove.Load() && strings.HasPrefix(filepath.ToSlash(name), walPrefix+"/") && strings.HasSuffix(name, ".wal") {
					if n.global.applyMu.TryLock() {
						n.global.applyMu.Unlock()
					} else {
						applyHeld.Store(true)
					}
					removedWAL.Store(true)
					holdNextDirSync.Store(true)
				}
				return base.Remove(name)
			},
			OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
				d, err := base.OpenDir(name)
				if err != nil {
					return nil, err
				}
				if filepath.ToSlash(name) != walPrefix {
					return d, nil
				}
				return hookDir{
					Dir: d,
					onSync: func(baseDir vfs.Dir) error {
						if holdNextDirSync.Swap(false) {
							if n.global.applyMu.TryLock() {
								n.global.applyMu.Unlock()
							} else {
								applyHeld.Store(true)
							}
							enterOnce.Do(func() { close(dirSyncEntered) })
							<-releaseDirSync
						}
						return baseDir.Sync()
					},
				}, nil
			},
		}

		h, _, _ := testHalter()
		var err error
		n, err = Open(withExecutor(t, Options{
			FS:               hfs,
			Dir:              "data",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			SegmentSize:      64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		entries, _ := sizedEntries(t, 4)
		applyEach(t, n, entries[:2])
		synctest.Wait()

		armRemove.Store(true)
		cpErr := make(chan error, 1)
		applied := make(chan struct{})
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				cpErr <- n.checkpointer.Checkpoint()
				return nil
			}
			<-dirSyncEntered
			res, err := n.global.log.Append(t.Context(), entries[2])
			if err != nil {
				return err
			}
			acc, ok := res.(logentry.Accepted)
			if !ok {
				return fmt.Errorf("Append returned %T, want logentry.Accepted", res)
			}
			ticket := acc.Ticket
			if err := n.global.log.WaitCommitted(t.Context(), ticket); err != nil {
				return err
			}
			<-n.global.machine.Views().Wait(ticket.LSN())
			close(applied)
			return nil
		})
		<-dirSyncEntered
		synctest.Wait()
		ok := returned(applied)
		endHold()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-cpErr; err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if !removedWAL.Load() {
			t.Fatal("checkpoint did not unlink any WAL segment")
		}
		if applyHeld.Load() {
			t.Fatal("applyMu was held across CommitLog unlink or directory fsync")
		}
		if !ok {
			t.Fatal("Apply stalled while CommitLog directory fsync after unlink was blocked")
		}
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// TestStageCheckpointLeavesOneEmptyActiveSegment writes across multiple WAL
// segments, runs a single checkpoint on the background stage, and asserts that
// only one empty active segment remains.
func TestStageCheckpointLeavesOneEmptyActiveSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:               mem,
			Dir:              "data",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			SegmentSize:      1,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		entries, _ := sizedEntries(t, 4)
		applyEach(t, n, entries)
		walDir := filepath.Join("data", WALDir)
		listWAL := func() []string {
			names, err := mem.List(walDir)
			if err != nil {
				t.Fatalf("mem.List(%s): %v", walDir, err)
			}
			var out []string
			for _, name := range names {
				if strings.HasSuffix(name, ".wal") {
					out = append(out, name)
				}
			}
			return out
		}
		before := listWAL()
		if len(before) < 2 {
			_ = n.Close(t.Context(), false)
			t.Fatalf("expected >= 2 WAL segments before checkpoint, got %v", before)
		}

		n.checkpointer.TriggerNow()
		n.o.Executor.RunUntilQuiet()

		after := listWAL()
		pending := n.checkpointer.Pending()
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("Close(false): %v", err)
		}
		if len(after) != 1 {
			t.Fatalf("after one stage checkpoint, WAL segments = %v, want 1 empty active segment", after)
		}
		if pending != 0 {
			t.Fatalf("PendingBytes after one stage checkpoint = %d, want 0", pending)
		}
		cl, err := commitlog.Open(mem, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatalf("commitlog.Open: %v", err)
		}
		frames := 0
		if err := cl.ScanFrames(t.Context(), func([]commitlog.FrameEntry) error {
			frames++
			return nil
		}); err != nil {
			t.Fatalf("ScanFrames: %v", err)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("commitlog.Close: %v", err)
		}
		if frames != 0 {
			t.Fatalf("surviving segment holds %d frame(s), want 0", frames)
		}
	})
}

// TestInstallSnapshotWhileStageWaitsForApply verifies that InstallSnapshot on
// the apply goroutine acquires turn and unblocks the checkpoint stage waiting
// in step 2 without deadlocking.
func TestInstallSnapshotWhileStageWaitsForApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries, _ := sizedEntries(t, 4)
		h, _, _ := testHalter()
		src, err := Open(withExecutor(t, Options{
			FS:               vfs.NewMem(),
			Dir:              "src",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open src: %v", err)
		}
		applyEach(t, src, entries)
		snap, err := shardApplier{n: src, sh: src.global}.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot: %v", err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
			if err := src.Close(context.Background(), false); err != nil {
				t.Error(err)
			}
		}()

		logs, sl := openJournalsWithSnapshot(t, shardmap.GlobalID, 3)
		dst, err := Open(withExecutor(t, Options{
			FS:               vfs.NewMem(),
			Dir:              "dst",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			Journals:         logs,
		}))
		if err != nil {
			t.Fatalf("Open dst: %v", err)
		}
		defer func() {
			sl.stopInstall()
			dst.checkpointer.SetAfterCutHook(nil)
			if err := dst.Close(t.Context(), true); err != nil {
				t.Fatalf("Close dst: %v", err)
			}
		}()

		afterCut := make(chan struct{})
		var cutOnce sync.Once
		dst.checkpointer.SetAfterCutHook(func() {
			cutOnce.Do(func() { close(afterCut) })
		})
		dst.checkpointer.TriggerNow()
		<-afterCut
		synctest.Wait()

		// Stage is now blocked in step 2 waiting for waitPassed(3). Trigger
		// InstallSnapshot (LSN 4) on the apply goroutine; it must acquire turn
		// and unblock waitPassed(3) without deadlocking.
		sl.installCh <- snap
		synctest.Wait()
		if !returned(sl.installed) {
			t.Fatal("InstallSnapshot blocked while checkpoint stage waited in step 2")
		}
		dst.checkpointer.SetAfterCutHook(nil)
		dst.o.Executor.RunUntilQuiet()
		if got := dst.global.machine.AppliedLSN(); got < snap.LSN() {
			t.Fatalf("dst AppliedLSN = %d, want >= %d", got, snap.LSN())
		}
	})
}

func appendCommittedToShard(t *testing.T, sh *shardUnit, data []byte) logentry.Ticket {
	t.Helper()
	ticket := journaltest.MustAppend(t, t.Context(), sh.log, data)
	if err := sh.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatalf("WaitCommitted(%s, %d): %v", sh.id, ticket.LSN(), err)
	}
	return ticket
}

// TestAfterApplyFallbackAndStageFinishTogether covers a held apply where the
// stage waits for that ticket while pending bytes grow to 4x Config.Amount,
// both for one shard and for two shards entering the fallback concurrently.
func TestAfterApplyFallbackAndStageFinishTogether(t *testing.T) {
	t.Run("single_shard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entries, size := sizedEntries(t, 24)
			amount := 4 * size
			s := openSlowCheckpointAt(t, amount)
			applyEntered := make(chan struct{})
			releaseApply := make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			endApply := func() { releaseOnce.Do(func() { close(releaseApply) }) }
			defer endApply()
			beforeHook := func(sh *shardUnit, lsn logentry.LSN) {
				if sh == s.n.global && lsn == 3 {
					enterOnce.Do(func() { close(applyEntered) })
					<-releaseApply
				}
			}
			s.n.hooks.beforeApply.Store(&beforeHook)
			defer s.n.hooks.beforeApply.Store(nil)

			appendCommittedToShard(t, s.n.global, entries[2])
			<-applyEntered

			afterCut := make(chan struct{})
			var cutOnce sync.Once
			s.n.checkpointer.SetAfterCutHook(func() {
				cutOnce.Do(func() { close(afterCut) })
			})
			s.n.checkpointer.TriggerNow()
			<-afterCut
			synctest.Wait()

			// Raise pending bytes past 4 * amount while entry 3 is held.
			for _, data := range entries[3:] {
				appendCommittedToShard(t, s.n.global, data)
			}
			if got := s.n.checkpointer.Pending(); got < 4*amount {
				t.Fatalf("pending = %d, want >= %d", got, 4*amount)
			}
			endApply()
			s.n.checkpointer.SetAfterCutHook(nil)
			s.n.o.Executor.RunUntilQuiet()
			if got := s.n.checkpointer.Pending(); got != 0 {
				t.Fatalf("PendingBytes after fallback and stage finished = %d, want 0", got)
			}
			if err := s.n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})

	t.Run("two_shards", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entries, size := sizedEntries(t, 24)
			amount := 4 * size
			h, _, _ := testHalter()
			n, err := Open(withExecutor(t, Options{
				FS:               vfs.NewMem(),
				Dir:              "data",
				Clock:            clock.NewVirtual(clock.Real{}),
				Stop:             h.Stop,
				CheckpointAmount: amount,
				SegmentSize:      64 << 20,
			}))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			sh1 := n.byID[ids.ShardID("shard_1")]
			if sh1 == nil {
				t.Fatal("missing shard_1")
			}
			enteredGlobal := make(chan struct{})
			enteredSh1 := make(chan struct{})
			release := make(chan struct{})
			var gOnce, sOnce, rOnce sync.Once
			endHold := func() { rOnce.Do(func() { close(release) }) }
			defer endHold()
			beforeHook := func(sh *shardUnit, lsn logentry.LSN) {
				if sh == n.global && lsn == 1 {
					gOnce.Do(func() { close(enteredGlobal) })
					<-release
				}
				if sh == sh1 && lsn == 1 {
					sOnce.Do(func() { close(enteredSh1) })
					<-release
				}
			}
			n.hooks.beforeApply.Store(&beforeHook)
			defer n.hooks.beforeApply.Store(nil)

			appendCommittedToShard(t, n.global, entries[0])
			appendCommittedToShard(t, sh1, entries[0])
			<-enteredGlobal
			<-enteredSh1

			afterCut := make(chan struct{})
			var cutOnce sync.Once
			n.checkpointer.SetAfterCutHook(func() {
				cutOnce.Do(func() { close(afterCut) })
			})
			n.checkpointer.TriggerNow()
			<-afterCut
			synctest.Wait()

			for _, data := range entries[1:] {
				appendCommittedToShard(t, n.global, data)
				appendCommittedToShard(t, sh1, data)
			}
			if got := n.checkpointer.Pending(); got < 4*amount {
				t.Fatalf("pending = %d, want >= %d", got, 4*amount)
			}
			endHold()
			n.checkpointer.SetAfterCutHook(nil)
			n.o.Executor.RunUntilQuiet()
			if got := n.checkpointer.Pending(); got != 0 {
				t.Fatalf("PendingBytes after concurrent two-shard fallback and stage = %d, want 0", got)
			}
			if err := n.Close(t.Context(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})
}

// TestColbuildCheckpointAndInstallSnapshotWithUnappliedEntry verifies that a
// direct Checkpoint called while holding columnar.AcquireShard finishes even
// when an entry before the cut is not applied and InstallSnapshot waits for
// that shard's columnar turn.
func TestColbuildCheckpointAndInstallSnapshotWithUnappliedEntry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries, _ := sizedEntries(t, 4)
		shID := ids.ShardID("shard_1")
		h, _, _ := testHalter()
		src, err := Open(withExecutor(t, Options{
			FS:               vfs.NewMem(),
			Dir:              "src",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open src: %v", err)
		}
		srcSh := src.byID[shID]
		for _, data := range entries[:2] {
			tk := appendCommittedToShard(t, srcSh, data)
			<-srcSh.machine.Views().Wait(tk.LSN())
		}
		snap, err := shardApplier{n: src, sh: srcSh}.TakeSnapshot()
		if err != nil {
			t.Fatalf("TakeSnapshot: %v", err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
			if err := src.Close(context.Background(), false); err != nil {
				t.Error(err)
			}
		}()

		logs, sl := openJournalsWithSnapshot(t, shID, 1)
		dst, err := Open(withExecutor(t, Options{
			FS:               vfs.NewMem(),
			Dir:              "dst",
			Clock:            clock.NewVirtual(clock.Real{}),
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			Journals:         logs,
		}))
		if err != nil {
			t.Fatalf("Open dst: %v", err)
		}
		defer func() {
			sl.stopInstall()
			if err := dst.Close(t.Context(), true); err != nil {
				t.Fatalf("Close dst: %v", err)
			}
		}()
		dstSh := dst.byID[shID]

		// Hold shard_1's columnar turn like colbuild does on disk full while
		// InstallSnapshot runs on shard_1's apply goroutine with LSN 1
		// committed and unapplied.
		releaseCol := dst.columnar.AcquireShard(shID)
		sl.installCh <- snap
		synctest.Wait()
		if returned(sl.installed) {
			t.Fatal("InstallSnapshot did not wait on AcquireShard")
		}
		// Direct Checkpoint must not wait for unapplied LSN 1.
		if err := dst.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("direct Checkpoint: %v", err)
		}
		if dstSh.saved != 0 {
			t.Fatalf("direct Checkpoint saved LSN %d past unapplied entry 1", dstSh.saved)
		}
		releaseCol()
		synctest.Wait()
		if !returned(sl.installed) {
			t.Fatal("InstallSnapshot did not finish after AcquireShard was released")
		}
		dst.o.Executor.RunUntilQuiet()
	})
}

// TestCleanRestartWithCheckpointLSNRunsStartupCheckpoint verifies that a clean
// restart with CheckpointLSN > 0 runs its startup checkpoint without panicking
// on a nil journalRun and without data races under -race.
func TestCleanRestartWithCheckpointLSNRunsStartupCheckpoint(t *testing.T) {
	mem := vfs.NewMem()
	h, _, _ := testHalter()
	opts := Options{
		FS:               mem,
		Dir:              "data",
		Clock:            clock.Real{},
		Stop:             h.Stop,
		CheckpointAmount: 64 << 20,
	}
	n, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	entries, _ := sizedEntries(t, 4)
	applyEach(t, n, entries)
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	n2, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	cp, err := n2.global.machine.CheckpointLSN()
	if err != nil || cp == 0 {
		t.Fatalf("global CheckpointLSN on restart = (%d, %v), want > 0", cp, err)
	}
	n2.o.Executor.RunUntilQuiet()
	if got := n2.checkpointer.Pending(); got != 0 {
		t.Fatalf("PendingBytes after startup checkpoint = %d, want 0", got)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
}

// TestCheckpointRequestBetweenCutAndTurnStartsNextWithoutTimer verifies that
// a checkpoint request arriving after Cut and before turn triggers a second
// checkpoint immediately without advancing the timer.
func TestCheckpointRequestBetweenCutAndTurnStartsNextWithoutTimer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger func(t *testing.T, n *Node, extra [][]byte) error
	}{
		{
			name: "trigger_now",
			trigger: func(_ *testing.T, n *Node, _ [][]byte) error {
				n.checkpointer.TriggerNow()
				return nil
			},
		},
		{
			name: "after_apply_amount",
			trigger: func(t *testing.T, n *Node, extra [][]byte) error {
				for _, data := range extra {
					appendCommittedToShard(t, n.global, data)
				}
				pendingBefore := n.checkpointer.Pending()
				return n.checkpointer.AfterApply(n.global.id, 4, pendingBefore)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				entries, size := sizedEntries(t, 8)
				amount := 4 * size
				vc := clock.NewVirtual(clock.Real{})
				vc.Freeze()
				h, _, _ := testHalter()
				n, err := Open(withExecutor(t, Options{
					FS:               vfs.NewMem(),
					Dir:              "data",
					Clock:            vc,
					Stop:             h.Stop,
					CheckpointAmount: amount,
					SegmentSize:      64 << 20,
				}))
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				releaseApply := make(chan struct{})
				var releaseApplyOnce sync.Once
				endApply := func() { releaseApplyOnce.Do(func() { close(releaseApply) }) }
				defer func() {
					endApply()
					n.hooks.beforeApply.Store(nil)
					n.checkpointer.SetAfterCutHook(nil)
					if err := n.Close(t.Context(), true); err != nil {
						t.Errorf("Close: %v", err)
					}
				}()
				if tc.name == "after_apply_amount" {
					beforeHook := func(sh *shardUnit, lsn logentry.LSN) {
						if sh == n.global && lsn == 5 {
							<-releaseApply
						}
					}
					n.hooks.beforeApply.Store(&beforeHook)
				}
				releaseHold := n.checkpointer.HoldStage()
				applyEach(t, n, entries[:4])
				if got := n.checkpointer.Pending(); got < amount {
					t.Fatalf("pending = %d, want >= %d", got, amount)
				}

				var cuts atomic.Int32
				var hookErr error
				n.checkpointer.SetAfterCutHook(func() {
					switch cuts.Add(1) {
					case 1:
						if err := tc.trigger(t, n, entries[4:]); err != nil {
							hookErr = err
						}
					case 2:
						endApply()
					}
				})
				releaseHold()
				n.o.Executor.RunUntilQuiet()
				endApply()
				n.checkpointer.SetAfterCutHook(nil)
				if hookErr != nil {
					t.Fatalf("hook trigger: %v", hookErr)
				}
				if got := cuts.Load(); got != 2 {
					t.Fatalf("stage ran %d checkpoint(s) without advancing timer, want 2", got)
				}
			})
		})
	}
}

// TestAfterCutPutAndDeleteLeaveWALWithinOneHour verifies that entries applied
// after Cut and before Freeze are reclaimed from the WAL on the next
// checkpoint's Cut within one hour even when no subsequent write arrives.
func TestAfterCutPutAndDeleteLeaveWALWithinOneHour(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		vc := clock.NewVirtual(clock.Real{})
		vc.Freeze()
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:               mem,
			Dir:              "data",
			Clock:            vc,
			Stop:             h.Stop,
			CheckpointAmount: 64 << 20,
			SegmentSize:      64 << 20,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			n.checkpointer.SetAfterCutHook(nil)
			if err := n.Close(t.Context(), true); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		walDir := filepath.Join("data", WALDir)
		walContains := func(needle []byte) bool {
			t.Helper()
			names, err := mem.List(walDir)
			if err != nil {
				t.Fatalf("mem.List(%s): %v", walDir, err)
			}
			for _, name := range names {
				if !strings.HasSuffix(name, ".wal") {
					continue
				}
				data, err := vfs.ReadFile(mem, filepath.Join(walDir, name))
				if err != nil {
					t.Fatalf("ReadFile(%s): %v", name, err)
				}
				if bytes.Contains(data, needle) {
					return true
				}
			}
			return false
		}

		firstEntry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: vc.Now(),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("initial-key"), Value: []byte("initial-value")}},
		})
		if err != nil {
			t.Fatalf("encode initial entry: %v", err)
		}
		applyEach(t, n, [][]byte{firstEntry})
		// Wait until AfterApply returns for entry 1 before clearing its due
		// deadline via the stage checkpoint.
		<-n.global.run.waitPassed(1)

		marker := []byte("deleted-after-cut-sentinel-0123456789")
		key := []byte("ephemeral-after-cut-key")
		putEntry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: vc.Now(),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: key, Value: marker}},
		})
		if err != nil {
			t.Fatalf("encode put entry: %v", err)
		}
		delEntry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: vc.Now(),
			Mutations:  []logentry.Mutation{logentry.TableDeleteRange{Lower: key, Upper: append(bytes.Clone(key), 0)}},
		})
		if err != nil {
			t.Fatalf("encode delete entry: %v", err)
		}

		var cuts atomic.Int32
		n.checkpointer.SetAfterCutHook(func() {
			if cuts.Add(1) != 1 {
				return
			}
			appendCommittedToShard(t, n.global, putEntry)
			delTicket := appendCommittedToShard(t, n.global, delEntry)
			<-n.global.run.waitPassed(delTicket.LSN())
		})
		n.checkpointer.TriggerNow()
		n.o.Executor.RunUntilQuiet()

		if !walContains(marker) {
			t.Fatal("expected deleted marker to sit in the active WAL segment right after checkpoint 1")
		}
		if got := n.checkpointer.Pending(); got != 0 {
			t.Fatalf("PendingBytes after checkpoint 1 = %d, want 0", got)
		}

		// Advance 1h with no subsequent writes; checkpoint 2's Cut seals and
		// must reclaim the segment holding the already-checkpointed delete.
		backgroundtest.RunFor(t, n.o.Executor, vc, time.Hour)
		n.checkpointer.SetAfterCutHook(nil)
		if got := cuts.Load(); got < 2 {
			t.Fatalf("expected timer checkpoint within 1h, got %d cut(s)", got)
		}
		if walContains(marker) {
			t.Fatal("deleted bytes remained in WAL after 1h")
		}
	})
}
